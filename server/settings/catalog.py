"""Every Loom setting, in one place.

Each setting is one field below, in the section for its area: its name is the
`LOOM_<NAME>` environment variable in lowercase, its default is the value it ships with,
and the comment above it says what it controls; `docs/reference/configuration.md` and
`schemas/loom-settings.schema.json` are generated from this file. `Annotated[T, LIVE]`
marks a field a deployment can change while Loom runs (`loom settings set`). The
sections compose into one flat `Settings` (`server/settings/__init__.py`), which also
holds where a value comes from: a live override, the environment, the dotenv file, the
settings file, the default.
"""

from __future__ import annotations

import functools
import ipaddress
import itertools
import json
import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from email.message import EmailMessage
from email.utils import getaddresses
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit

import httpx
import idna
from pydantic import (
    AfterValidator,
    BaseModel,
    Field,
    PrivateAttr,
    ValidationInfo,
    field_validator,
    model_validator,
)

from server.core import org_patterns
from server.core.document_formats import route_key
from server.core.embedding_space import inferred_provider
from server.core.numbers import parse_budget_value
from server.core.ttl_cache import parse_entries as parse_cache_entries
from server.settings._env import (
    DEV_JWT_SECRET,
    CaseFolded,
    JsonArray,
    JsonObject,
    RoutePrior,
    decode_json_or_b64,
    json_map_items,
)
from server.settings._live import LIVE

# Validation context of a check of values already loaded (`Settings.validated`): what a
# load said about them is not said again.
RECHECK = "recheck"

# ===== Assistant ==============================================================


class AssistantSettings(BaseModel):
    """Native assistant admission, tool and model budgets."""

    # Serve the assistant with its explicitly configured provider; false refuses chat.
    assistant_enabled: bool = False
    # Model turns, including the final answer; tool calls share a separate total bound.
    assistant_max_steps: int = Field(default=8, ge=1, le=32)
    # Total host-context and model-selected tool calls allowed in one answer.
    assistant_max_tool_calls: int = Field(default=16, ge=1, le=64)
    # UTF-8 bytes of the complete context, tools and messages included.
    assistant_max_context_bytes: int = Field(default=100000, ge=4096, le=1000000)
    # Characters allowed in one tool result; oversize results refuse.
    assistant_max_tool_result_chars: int = Field(default=20000, ge=1000, le=100000)
    # Characters of provisional answer text allowed across all model turns.
    assistant_max_output_chars: int = Field(default=20000, ge=1000, le=100000)
    # Output tokens requested from one model turn.
    assistant_max_output_tokens: int = Field(default=2048, ge=64, le=16384)
    # Total reported input and output tokens allowed across all turns.
    assistant_max_tokens: int = Field(default=100000, ge=1024, le=1000000)
    # Seconds one assistant answer may run, and how long its delegated token lives.
    assistant_answer_ttl_s: int = Field(default=600, ge=60, le=3600)
    # The share of a namespace's daily model cost cap the assistant may spend, so
    # questions cannot spend what the capped workers and request steps need.
    assistant_budget_share: float = Field(default=0.5, gt=0, le=1)
    # Answers one web process runs at once per namespace (a replica runs its web
    # workers' count times this); bounds how far answers that each passed the cap check
    # can overshoot it.
    assistant_concurrent_answers: int = Field(default=2, ge=1, le=50)
    # USD reservation ceiling per answer. Unknown usage retains the reserved cost
    # as an estimate; real unpriced models are refused before a send. Zero refuses calls.
    assistant_answer_ceiling_usd: float = Field(default=0.10, ge=0, le=10)


# ===== Auth ===================================================================


@functools.lru_cache(maxsize=4)
def _end_user_issuers(raw: str) -> dict[str, EndUserIssuer]:
    """Decoded once per raw value: every token check reads it."""
    if not raw:
        return {}
    parsed = decode_json_or_b64(raw, "jwt_end_user_issuers_json")
    if not isinstance(parsed, dict):
        raise ValueError("jwt_end_user_issuers_json must map issuer to its orgs and keys")
    return {str(issuer): EndUserIssuer.parse(str(issuer), spec) for issuer, spec in parsed.items()}


def _public_numbers(pem: str) -> object:
    """A PEM public key's numbers, to tell one key under two kids; None when it
    does not load (it then verifies nothing)."""
    from cryptography.hazmat.primitives.serialization import load_pem_public_key

    try:
        return load_pem_public_key(pem.encode()).public_numbers()  # type: ignore[union-attr]
    except Exception:  # noqa: BLE001 — a key that does not load matches none
        return None


@dataclass(frozen=True)
class EndUserIssuer:
    """One end-user issuer: the orgs its tokens may name and where its keys are."""

    orgs: tuple[str, ...]
    jwks_url: str = ""
    keys: dict[str, str] = dataclass_field(default_factory=dict)

    @classmethod
    def parse(cls, issuer: str, spec: object) -> EndUserIssuer:
        if not isinstance(spec, dict):
            raise ValueError(f"end-user issuer {issuer!r}: expected {{orgs, jwks_url, keys}}")
        orgs = spec.get("orgs")
        if (
            not isinstance(orgs, list)
            or not orgs
            or not all(isinstance(o, str) and o for o in orgs)
        ):
            raise ValueError(f"end-user issuer {issuer!r}: `orgs` lists the orgs it may sign for")
        if any(o.strip() in ("*", "") for o in orgs):
            raise ValueError(f"end-user issuer {issuer!r}: name its orgs, not every org (`*`)")
        jwks_url = str(spec.get("jwks_url") or "")
        if jwks_url and not jwks_url.startswith("https://"):
            raise ValueError(f"end-user issuer {issuer!r}: `jwks_url` is https")
        keys = spec.get("keys") or {}
        if not isinstance(keys, dict):
            raise ValueError(f"end-user issuer {issuer!r}: `keys` maps kid to a public PEM")
        if not jwks_url and not keys:
            raise ValueError(f"end-user issuer {issuer!r}: give `jwks_url` or `keys`")
        unknown = sorted(set(spec) - {"orgs", "jwks_url", "keys"})
        if unknown:
            raise ValueError(f"end-user issuer {issuer!r}: unknown fields {unknown}")
        return cls(
            orgs=tuple(o.strip() for o in orgs),
            jwks_url=jwks_url,
            keys={str(k): str(v) for k, v in keys.items()},
        )

    def signs_for(self, org: str) -> bool:
        """Whether this issuer's tokens may name `org`: listed, or under a `prefix*`."""
        return any(org_patterns.matches(o, org) for o in self.orgs)


def _one_mailbox(raw: str) -> str:
    """`raw` when an email's From header and its SMTP envelope both read it as the same
    one address with a domain: an unquoted `,` or `;` in a display name makes two. The
    address in ASCII, which a relay without SMTPUTF8 takes."""
    if raw:
        header = EmailMessage()
        header["From"] = raw  # refuses a line break
        boxes = [a.addr_spec for a in header["From"].addresses]
        if (
            len(boxes) != 1
            or "@" not in boxes[0]
            or not boxes[0].isascii()
            or [a for _, a in getaddresses([raw])] != boxes
        ):
            raise ValueError(
                "name one ASCII address, as `Loom <loom@example.com>` (an international "
                "domain in its xn-- form); quote a display name that holds `,` or `;`"
            )
    return raw


def _mail_server(raw: str) -> str:
    """`raw` when a send can connect to it: `smtps://` or `smtp://`, a host and, if one is
    given, a port from 1 to 65535."""
    if raw:
        try:
            u = urlsplit(raw)
            port_ok = u.port is None or u.port > 0
            ok = u.scheme in ("smtp", "smtps") and bool(u.hostname) and port_ok
        except ValueError:
            ok = False  # urllib's message quotes the netloc, which can hold the password
        if not ok:
            raise ValueError("name a mail server, as `smtps://user:password@host:465`")
    return raw


class AuthSettings(BaseModel):
    """Authentication, tokens and identity providers."""

    # Comma-separated login handles and emails promoted to platform_admin: a
    # person listed reads, writes and administers every standard namespace of
    # every org (not restricted namespaces, nor repository writes) with no grant
    # there, and passes the platform-admin routes (the cell automation routes take
    # only a cell's key-proof bot). A handle matches a password account's subject; an
    # email matches only an IdP-verified (OIDC) email, never the unverified
    # self-signup address. Empty names nobody here; `oidc_platform_admin_group`
    # also confers the role.
    platform_admins: str = ""

    @property
    def platform_admins_set(self) -> set[str]:
        return {s.strip().lower() for s in (self.platform_admins or "").split(",") if s.strip()}

    # True: every operation requires a valid bearer JWT. False (laptop demos
    # only): missing tokens are not rejected, a call without one acts as the
    # single user, and so does the dashboard. identity_provider=single-user
    # forces auth off regardless.
    auth_required: bool = True
    # Where an auth-off call that names no namespace lands, and the namespace the
    # dashboard opens by default (provisioned at boot). Ignored when auth is
    # required; `personal-*` and a mirror's or code store's name (`acl-` or `crs-`
    # and 24 hex digits) are reserved and rejected.
    default_namespace: str = "local"

    @field_validator("default_namespace")
    @classmethod
    def _normalise_default_namespace(cls, v: str) -> str:
        """Empty normalises to `local` so an explicitly-blank env var behaves
        like an unset one. Shape validation happens in the model validator
        below, where the auth mode is known."""
        return (v or "").strip() or "local"

    @model_validator(mode="after")
    def _check_default_namespace(self, info: ValidationInfo) -> AuthSettings:
        """Reject unusable names before any data is written under one — but
        only in the mode that reads the setting.

        The value is inserted into `loom.namespaces` and baked into the SPA
        identity, so it must satisfy the shared namespace-name shape
        (`server.core.naming.validate_namespace_name` — the same rule set
        `namespace.register` and the create dialog accept). `personal-*` is
        additionally reserved for per-subject auto-provisioning: reusing it
        collides with that scheme and skews the `NOT LIKE 'personal-%'`
        analytics split in the dashboard. A mirror's or a code store's name (`acl-` or
        `crs-` and 24 hex digits) is refused too: the gate refuses every request that
        names one.

        Auth-ON deployments never read the setting, so a stale value left in
        a shared .env must not crash-loop the server/CLI/migrations for a
        mode that ignores it — warn and carry on instead.
        """
        from server.core.naming import is_reserved_name, validate_namespace_name

        v = self.default_namespace
        error: str | None = None
        if v.startswith("personal-"):
            error = (
                f"LOOM_DEFAULT_NAMESPACE={v!r} uses the reserved 'personal-' "
                "prefix, which belongs to per-subject auto-provisioning. "
                "Pick a name that doesn't start with 'personal-'."
            )
        elif is_reserved_name(v):
            error = (
                f"LOOM_DEFAULT_NAMESPACE={v!r} has the form 'acl-' or 'crs-' and 24 hex "
                "digits, which is reserved for mirrors and code stores and refused on every "
                "request. Pick another name."
            )
        else:
            try:
                self.default_namespace = validate_namespace_name(v)
            except ValueError as e:
                error = f"LOOM_DEFAULT_NAMESPACE: {e}"
        if error is None:
            return self
        if not self.auth_actually_required():
            raise ValueError(error)
        if (info.context or {}).get(RECHECK):
            return self  # the load warned
        logging.getLogger(__name__).warning(
            "%s — ignored because auth is enabled (the setting only steers "
            "auth-disabled deployments); fix or remove it from the env.",
            error,
        )
        return self

    # MCP one-click connect: dynamic client registration and /oauth/authorize
    # on top of the sign-in routes (device grant, token, revoke) every
    # auth-on deployment serves. Opt-in: anyone can register a client.
    oauth_enabled: bool = False
    # Public base URL used in OAuth discovery and redirects; empty derives it from each request.
    # Required when `oauth_login_provider` is "oidc" (the IdP callback URL is built from it).
    oauth_issuer: str = ""
    # How people sign in (dashboard, `loom login`, MCP connect): "password"
    # (Loom's own form) or "oidc" (the external IdP; loom maps the verified
    # email to an account and still mints its own token). "oidc" closes
    # password sign-in and self-signup, and requires `oauth_issuer` and the
    # three oidc_* values.
    oauth_login_provider: Literal["password", "oidc"] = "password"
    # Lifetime of an OAuth access token, in seconds; at most a day, which bounds access
    # after the IdP deactivates someone (only a refresh asks it).
    oauth_access_token_ttl_seconds: int = Field(default=3600, ge=60, le=86400)
    # Seconds a password set-up link stays valid, at most a week (it sets a password once).
    password_link_ttl_seconds: int = Field(default=86400, ge=300, le=7 * 86400)
    # Seconds between passes of the always-on sweep that drops sign-in state
    # (loom.oauth_signin_state keys) past its credential's expiry.
    oauth_signin_state_sweep_interval_seconds: int = Field(default=300, ge=1)
    # External IdP issuer URL; its `/.well-known/openid-configuration` must name the same issuer.
    oidc_issuer: str = ""
    # Client id registered at the IdP; also the audience each id_token must carry.
    oidc_client_id: str = ""
    # Client secret sent to the IdP token endpoint when exchanging the sign-in code.
    oidc_client_secret: str = ""
    # Origin used for server-side sign-in calls to the issuer, sending the issuer's Host and its
    # scheme and host (with its port, when the issuer URL has one) as X-Forwarded-Proto and
    # X-Forwarded-Host.
    # Empty uses the issuer directly; browser redirects and bot-trust key fetches are unchanged.
    oidc_backchannel_base_url: str = ""
    # JIT provisioning: a first OIDC sign-in with no account creates a personal
    # namespace in oidc_jit_org instead of being rejected. Off = fail closed.
    # oidc_jit_email_domains (comma-separated) restricts it; empty admits any
    # verified email the IdP authenticates.
    oidc_jit_provision: bool = False
    # Org that JIT-provisioned accounts are created in; required when `oidc_jit_provision` is on.
    oidc_jit_org: str = ""
    # Comma-separated email domains JIT provisioning admits; empty admits any verified email.
    oidc_jit_email_domains: str = ""
    # Where a first platform sign-in lands: `fixed` in oidc_jit_org (with oidc_jit_provision
    # on); `personal` in the org of the email's account, else in a new org of the person's
    # own, found through the router's email-to-org index (docs/architecture/cells.md,
    # "Platform sign-in"). `personal` needs LOOM_CELL, LOOM_CELL_ROUTER_URL,
    # LOOM_ORG_REGISTRY_REQUIRED and LOOM_OAUTH_LOGIN_PROVIDER=oidc.
    oidc_jit_org_mode: Literal["fixed", "personal"] = "fixed"
    # Under `personal`, when the deployment's IdP is trusted for an email's domain, so a first
    # sign-in joins the org that verified that domain (org.domain.verify): `hd` when the ID
    # token's `hd` claim is the email's domain; `issuer` always (the IdP signs only addresses
    # of domains it administers); `off` never.
    oidc_domain_authority: Literal["hd", "issuer", "off"] = "hd"
    # Comma-separated mail domains that no org may verify, beside the built-in public ones
    # (gmail.com and the like): domains whose addresses unrelated people hold.
    platform_public_email_domains: Annotated[str, LIVE] = ""
    # Seconds the identity_index_reconcile worker waits, instead of its day, after a pass
    # that stopped at its budget with orgs of the round left (1 to 3600).
    identity_index_reconcile_behind_interval_seconds: int = Field(default=60, ge=1, le=3600)
    # IdP group (exact `groups` entry of the verified ID token, or of its UserInfo when the
    # token has none) whose members sign in as platform_admin, with the reach
    # `platform_admins` describes; a refresh keeps the role while listed, never adds it.
    # Empty = none.
    oidc_platform_admin_group: str = ""
    # Seconds one call to an identity provider may take: OIDC discovery, the token, revocation
    # and UserInfo endpoints, its signing keys, a machine issuer's discovery, and an end-user
    # issuer's JWKS fetch, for the deployment's own sign-in and issuers and an org's own.
    identity_provider_timeout_s: Annotated[float, LIVE] = Field(default=10.0, gt=0)
    # Seconds an issuer's signing keys keep verifying after their last successful fetch
    # while its JWKS cannot be fetched; past it that issuer's tokens answer 503.
    identity_provider_keys_stale_s: Annotated[float, LIVE] = Field(default=86400.0, ge=60)
    # Seconds a process keeps an org's sign-in connection rows and token issuer rows, and the
    # sets of orgs that have an enabled one, before it reads them again (Postgres authority
    # only); a change made anywhere takes effect everywhere within it.
    org_identity_cache_s: Annotated[float, LIVE] = Field(default=30.0, ge=1, le=120)
    # Orgs whose sign-in connection rows, and orgs whose token issuer rows, a process keeps
    # at once, none included; also how many identity providers' discovery documents and
    # signing key sets it keeps.
    org_identity_cache_orgs: int = Field(default=10000, ge=1)
    # Bearer tokens (comma-separated, any one accepted) an identity provider presents to
    # deactivate and reactivate people over SCIM 2.0 (/scim/v2). Empty = off; needs auth on, oidc.
    # With LOOM_CELL set, at most two entries, named for that cell; only the observed first
    # cell also accepts unnamed tokens. Generate one with `loom cell scim-token new --cell NAME`.
    # Enforced cells also require active provisioning for every nonexempt person.
    scim_token: str = ""

    @property
    def oidc_jit_email_domains_set(self) -> set[str]:
        return {
            s.strip().lower() for s in (self.oidc_jit_email_domains or "").split(",") if s.strip()
        }

    @model_validator(mode="after")
    def _check_oidc_backchannel(self) -> AuthSettings:
        """A mistyped back-channel base fails at load, not at the first sign-in. The
        error never echoes the value: a refused one may carry a credential."""
        value = self.oidc_backchannel_base_url
        if not value:
            return self
        parts = urlsplit(value)
        try:
            numeric_port = parts.port is None or parts.port >= 0
        except ValueError:  # a port that is not a number, or out of range
            numeric_port = False
        if (
            not numeric_port
            or parts.scheme not in ("http", "https")
            or not parts.hostname
            or "@" in parts.netloc
            or parts.path not in ("", "/")
            or parts.query
            or parts.fragment
        ):
            raise ValueError(
                "LOOM_OIDC_BACKCHANNEL_BASE_URL must be an http(s) URL of a host and an "
                "optional port, with no user, path, query or fragment"
            )
        return self

    # The root secret, and the one secret a deployment carries: it signs tokens
    # as kid `default` and seals every stored credential and every signing key
    # in loom.signing_keys (`loom signing-key rotate` adds those). Required when
    # auth is on. The default is the checked-in DEV secret anyone can mint
    # with: a deployment with auth on refuses to start with it, except the
    # `make dev` stack (`loom doctor` warns everywhere else). A non-loopback bind
    # refuses an HMAC secret under 32 bytes or an RSA key under 2048 bits.
    jwt_secret: str = DEV_JWT_SECRET
    # The root secret LOOM_JWT_SECRET replaced, while a rotation is under way:
    # credentials and signing keys sealed under it still open (tokens it signed
    # as kid `default` do not verify: a leaked root mints nothing). `loom
    # secrets reseal` rewrites the stored ones under the new root; then remove
    # this. "" = none.
    jwt_secret_previous: str = ""
    # Seconds between re-reads of loom.signing_keys in every process (at least
    # 1); `loom signing-key rotate` waits out two of the slowest process's.
    jwt_keyring_refresh_seconds: float = Field(default=30.0, ge=1.0)
    # This cell's name (1 to 32 of a-z, 0-9, '-') behind a router, "" = not a cell; set,
    # the process serves only while its cell's rows accept it (docs/architecture/cells.md).
    cell: str = ""
    # The port of the probe listener, which answers the deployment id and the values under
    # `loom cell prepare`'s nonce keys (docs/architecture/cells.md); 0 = off.
    cell_probe_port: int = Field(default=0, ge=0, le=65535)
    # The router's base URL a cell calls to place a new org, and the `loom cell` commands'
    # default router; "" = none: in `enforced`, a new org answers 503. With LOOM_CELL set, a
    # value other than an http(s) URL with a host, a port at most 65535 and no '?' or '#'
    # refuses the boot.
    cell_router_url: str = ""
    # The credential a cell calls the router with: `lcr_` then `openssl rand -hex 64`
    # (never the length of a SHA-256); any other form is refused at boot. "" = none.
    cell_router_token: Annotated[str, Field(pattern=r"^(?:lcr_[0-9a-f]{128})?$")] = ""
    # Seconds a whole call to the router may take: a placement call, after which the request
    # answers 503, and a cell's state read, which is also the margin past its read period
    # before that read's answer counts as late.
    cell_router_timeout_s: float = Field(default=5.0, gt=0)
    # Seconds (at least 1) between reads of the cell state rows once the first read landed
    # (every second until then), in every process that reads them under the Postgres
    # authority, and before an org read as not held is read again; also the most a first
    # cell's server process waits between reads of the router's state route (with
    # LOOM_INSTANCE_HEARTBEAT_SECONDS) and the window of a process that reads it on demand.
    # LOOM_JWT_REVOCATION_MAX_STALE_SECONDS must be at least three times this.
    tenancy_mode_cache_s: float = Field(default=5.0, ge=1.0)
    # Make this cell's org registry required: once every live process runs its gate and
    # the router's org directory holds every org placed here, an org with no registry row
    # answers 404 ORG_NOT_FOUND. Needs LOOM_CELL; never undone once set on the cell.
    org_registry_required: Annotated[bool, LIVE] = False
    # Comma-separated org names reserved beside the built-in list (www, api, admin, ...),
    # with a router or without one. Sign-up and a cell's newly configured orgs refuse one; a
    # platform admin's org.create may take one, and an org that comes any other way, such as
    # a first sign-in, `loom cell place` or a token's claim, keeps its name. A reserved name
    # has no org host under LOOM_ORG_HOST_SUFFIX, so adding one takes that org's host away
    # (docs/architecture/cells.md, "The name rule"). "" = the built-in list alone.
    org_reserved_names: Annotated[str, LIVE] = ""
    # The parent host of org hosts (`orgs.example.com`): a request to `<org>.orgs.example.com`
    # acts in that org alone. The router sends it to the cell the org is placed on, once that
    # cell's fingerprint carries the same suffix; a server with no router takes the org from
    # the host. Needs auth on every transport and LOOM_PUBLIC_BASE_URL outside the suffix.
    # "" = no org hosts.
    org_host_suffix: str = ""
    # The router's directory, its own Postgres database (`loom router serve` and
    # `loom router migrate`); "" = none. Never a cell's memory authority database.
    router_pg_dsn: str = ""
    # Placement calls one cell may make in a minute, and apart from them its placement
    # reads, counted by each router replica.
    router_placements_per_minute: int = Field(default=60, ge=1)
    # Seconds (at least 1) a router replica keeps the cells' credential hashes, a placed
    # org's lookup answer and the first cell's state-route answer before reading again; a
    # new credential or host works within this. A cell's processes carry the router's value:
    # 401s from the state route last this long before the heartbeat's `router` turns false.
    router_directory_cache_s: float = Field(default=5.0, ge=1.0)
    # Org lookups one client address may make in a minute, counted by each router
    # replica (`GET /cells/lookup`).
    router_lookups_per_minute: int = Field(default=60, ge=1)
    # The deployment's shared host (`loom.example.com`) the router serves by rules 2 to 4,
    # beside the first cell's own host and aliases; "" = no cell registers (registration
    # tells the first cell by this host), and once one has, only its own host and aliases.
    router_shared_host: str = ""
    # Where the router forwards the shared host until a first cell registers, which copies
    # it into its row; "" = 503 there and no first cell registers.
    router_upstream_url: str = ""
    # The probe listener address of the deployment behind the shared host, at which the
    # first cell's registration is checked; "" = no first cell can be registered.
    router_upstream_probe_url: str = ""
    # SHA-256 (64 lowercase hex) of the router's operator credential, which `loom cell
    # limit`, `loom cell credential` and `loom cell prepare` call its operator API with;
    # "" = that API refuses.
    router_operator_sha256: Annotated[str, Field(pattern=r"^(?:[0-9a-f]{64})?$")] = ""
    # The operator credential itself, for the CLI that calls the router's operator API:
    # `lco_` then `openssl rand -hex 64` (`loom cell credential new --operator`). "" = none.
    router_operator_token: Annotated[str, Field(pattern=r"^(?:lco_[0-9a-f]{128})?$")] = ""
    # JSON {key id: key}: the router's keys of the email-to-org index, which stores an HMAC
    # of each email under the highest id and reads under every id. Ids are 1 to 32767, keys
    # at least 32 characters (`openssl rand -hex 32`). To rotate, add a key, run `loom
    # identity reindex` on every cell, check `loom router identity check-key <old id>`
    # and remove it. "" = no index: platform sign-ins under `personal` answer 503.
    router_identity_lookup_keys: Annotated[str, JsonObject] = ""

    @field_validator("router_identity_lookup_keys")
    @classmethod
    def _check_identity_keys(cls, value: str) -> str:
        """Ids that fit the index's smallint and keys long enough for an HMAC. The error
        never echoes a key."""
        entries = json.loads(value) if value.strip() else {}
        for key_id, key in entries.items():
            if not (key_id.isascii() and key_id.isdigit() and 1 <= int(key_id) <= 32767):
                raise ValueError("a key id is a whole number from 1 to 32767")
            if not isinstance(key, str) or len(key) < 32:
                raise ValueError(f"key {key_id} is not text of at least 32 characters")
        return value

    def jwt_secret_is_dev_default(self) -> bool:
        """Whether the root secret is the checked-in dev default — the value
        anyone who can read this repo can mint tokens with (`loom mint-token`
        warns, `loom doctor` grades WARN)."""
        return self.jwt_secret == DEV_JWT_SECRET

    # The `iss` Loom stamps on every token it mints; a verified token carries it or one
    # of `jwt_trusted_issuers`.
    jwt_issuer: str = "loom"
    # The `aud` claim stamped on minted tokens and required on every verified token.
    jwt_audience: str = "loom-platform"
    # Extra accepted `iss` values, for a gateway minting Loom-shaped JWTs with a
    # key in `jwt_public_keys_json`. Loom's own tokens (iss = jwt_issuer) pass.
    jwt_trusted_issuers: str = ""

    def trusted_issuers(self) -> set[str]:
        """The `iss` values a token Loom verifies may carry: Loom's own issuer
        plus the federated issuers in `jwt_trusted_issuers`."""
        extra = (i.strip() for i in self.jwt_trusted_issuers.split(","))
        return {self.jwt_issuer, *(i for i in extra if i)}

    # JSON (or base64 JSON) map kid → PEM public key of a gateway whose RS256
    # tokens this deployment accepts (a non-loopback bind refuses an RSA key under 2048
    # bits). Loom's own keys live in loom.signing_keys.
    jwt_public_keys_json: str = ""
    # Clock-skew tolerance on iat/exp of Loom's tokens and the identity provider's ID
    # tokens, seconds; at most 300; an ended session's revocation is sized for this cap.
    jwt_leeway_seconds: int = Field(default=30, le=300)

    # Seconds the `loom.revoked_tokens` snapshot is cached; verify checks both
    # jti and sub against it, so a revocation takes effect on other processes
    # within this TTL (at once on the one that wrote it).
    jwt_revocation_cache_ttl_seconds: float = 30.0
    # Oldest revocation snapshot a process still trusts, seconds. Past it
    # (refreshes keep failing) every bearer is refused with a retryable 503.
    # A subject's cached grants are trusted as long when a re-read fails.
    jwt_revocation_max_stale_seconds: float = 600.0
    # Seconds a subject's grant rows are cached for the namespace gate, which
    # caps a token's claim at the grant it holds there. The backstop: a grant
    # change reaches other processes through the per-org grant watermark
    # (acl_watermark_poll_seconds), and this bounds one whose watermark row was
    # never written. SCIM and bot final decisions use this TTL from read start.
    # A complete enforced-cell SCIM check has a separate 30-second ceiling, so
    # its cross-process observation bound is the larger of this TTL and that
    # check's budget; a smaller positive read timeout reduces the latter.
    grant_cache_ttl_seconds: float = 10.0
    # Seconds between each process's reads of the per-org grant watermark
    # (loom.acl_versions): a revoke on one replica is enforced on every other
    # within about this long.
    acl_watermark_poll_seconds: float = Field(default=1.0, ge=0.1)
    # Oldest grant watermark a process still trusts, seconds. Past it (polls keep
    # failing) cached grants are not served and every request reads its own.
    acl_watermark_max_stale_seconds: float = Field(default=10.0, gt=0)

    # Sign-ins, sign-ups and workload-token exchanges one process counts at once
    # (each costs ClickHouse statements, a sign-in a password hash); past it a
    # caller waits up to a second, then gets 429 (an exchange 503), so a burst
    # cannot take the shared connection pool.
    auth_attempts_concurrency: int = Field(default=8, ge=1)
    # Workload-token exchanges (RFC 8693) one trust may make in 10 minutes,
    # deployment-wide; past it /oauth/token answers 429 until older ones age out.
    workload_exchanges_per_trust: int = Field(default=50000, ge=1)
    # Workload-token exchanges one agent of a trust (a token with an agent claim) may
    # make in 10 minutes, so one agent's loop cannot spend the trust's. A trust without
    # agents has only `workload_exchanges_per_trust`.
    workload_exchanges_per_agent: int = Field(default=300, ge=1)

    # Browser self-signup: "off" (endpoint 404s) or "open"
    # (/v1/auth/self-signup mints JWTs scoped to the requested namespace).
    # A non-loopback bind refuses "open" unless identity_provider is "trust-network",
    # allow_insecure is set, or oauth_login_provider is "oidc" (which closes sign-up).
    self_signup: Literal["off", "open"] = "off"
    # Default org for self-signed tokens.
    self_signup_org: str = "dev"
    # Self-service org sign-up (POST /v1/auth/org-signup): a person names an org and an
    # email, and the verified link creates the org with an owner claim. Off: its routes
    # answer 404 ORG_SIGNUP_DISABLED. Needs mail (LOOM_SMTP_URL), and under the Postgres
    # authority LOOM_CELL, where it runs on the router's first cell. With no router, a
    # sign-up can take the name of an org that exists only in minted tokens that have
    # written nothing: register such an org with org.create before turning this on.
    self_signup_new_org: Annotated[bool, LIVE] = False
    # Orgs one mailbox may sign up for in 24 hours, at most 1,000; 0 = no limit. A mailbox
    # is the address without a +tag, and without dots where its provider ignores them.
    self_signup_orgs_per_identity: Annotated[int, LIVE] = Field(default=5, ge=0, le=1000)
    # Orgs one mail domain may sign up for in 24 hours, at most 10,000; 0 = no limit. Not
    # applied to LOOM_SELF_SIGNUP_SHARED_EMAIL_DOMAINS, whose mailboxes are counted apart.
    self_signup_orgs_per_domain: Annotated[int, LIVE] = Field(default=20, ge=0, le=10000)
    # Comma-separated mail domains many unrelated people share, which the per-domain org
    # sign-up limit does not count.
    self_signup_shared_email_domains: Annotated[str, LIVE] = (
        "gmail.com,googlemail.com,outlook.com,hotmail.com,live.com,yahoo.com,icloud.com,"
        "me.com,aol.com,proton.me,protonmail.com,gmx.com,mail.com,yandex.com,zoho.com"
    )
    # Hours an org's owner claim stays redeemable, from 1 to 720 (30 days); a platform
    # admin reissues an expired one (org.update reissue_owner_claim).
    org_owner_claim_ttl_hours: Annotated[int, LIVE] = Field(default=72, ge=1, le=720)
    # Live memories one org may hold under the Postgres memory authority; 0 = no limit. A
    # per-org limit set through /v1/admin/tenant_quota.set replaces it. Org sign-up there
    # needs this and the next one set.
    org_default_max_memories: Annotated[int, LIVE] = Field(default=0, ge=0)
    # Live knowledge sources one org may hold under the Postgres memory authority, each at
    # most knowledge_ingest_max_chunks chunks; 0 = no limit. A per-org limit set through
    # /v1/admin/tenant_quota.set replaces it.
    org_default_max_documents: Annotated[int, LIVE] = Field(default=0, ge=0)
    # Seconds between recounts of an org's live memories and sources under the Postgres
    # authority, which correct its usage counters; at least 3600. An org is first counted
    # once it changes what it holds, and its limit is checked from then on.
    org_usage_recount_interval_s: int = Field(default=604_800, ge=3600)
    # Seconds one org's recount may run, 10 to 300: its snapshot holds back the Postgres
    # vacuum horizon meanwhile. `loom org-usage recount` counts a larger org with none.
    org_usage_recount_timeout_s: int = Field(default=120, ge=10, le=300)

    # The mail server Loom's emails go through (invitations, notices, and join requests to a
    # namespace's admins): `smtps://user:password@host:465`, or `smtp://` on 587 with STARTTLS.
    # Empty: no email; the inviter passes the link on, and a join request waits in the dashboard.
    smtp_url: Annotated[str, AfterValidator(_mail_server)] = ""
    # The From address of Loom's emails, e.g. `Loom <loom@example.com>`: one ASCII address
    # (quote a display name with `,` or `;`), else refused at load. Empty sends none.
    mail_from: Annotated[str, AfterValidator(_one_mailbox)] = ""
    # Seconds one email's whole send may take, from when it is queued, at most 30; past it the
    # email is reported not sent (an invitation's link is shown to pass on, a join request
    # waits in the dashboard), inside the dashboard's 60 s request.
    smtp_timeout_seconds: float = Field(default=10.0, gt=0, le=30)
    # Seconds an invitation link stays valid, from one hour to 30 days: it admits whoever
    # opens it.
    invite_ttl_seconds: int = Field(default=7 * 86400, ge=3600, le=30 * 86400)

    # How callers authenticate: "single-user" (no auth, one anonymous identity),
    # "trust-network" (self-signup, first claim wins) or "gateway" (an upstream proxy
    # mints short-lived Loom JWTs with the shared HS256 secret; Loom only validates).
    # Empty = inferred from auth_required and self_signup at boot.
    identity_provider: Literal["", "single-user", "trust-network", "gateway"] = ""

    # When set, a dashboard page load redirects (302) here instead of serving the SPA (Loom
    # behind an aggregator). Deployment-specific; never hardcode.
    dashboard_redirect_url: str = ""

    # Comma-separated subjects allowed to send `X-Loom-On-Behalf-Of` (a trusted
    # aggregator passing each end-user's identity under one service token).
    # Empty disables the header.
    trusted_callers: str = ""

    @property
    def trusted_callers_set(self) -> set[str]:
        return {s.strip() for s in self.trusted_callers.split(",") if s.strip()}

    # The services that sign a short-lived token per end user (a chat app in
    # front of Loom): JSON (or base64 JSON) {issuer: {"orgs": [...], "jwks_url":
    # "https://…", "keys": {kid: RS256 public PEM}}}. `orgs` lists the orgs its
    # tokens may name (exact names, or `prefix*`); its keys come from `jwks_url`
    # (fetched on first use, again past `jwt_end_user_jwks_refresh_seconds`) and/or
    # `keys`. A key here verifies only its own issuer's tokens, and only as an end user
    # (`sub: user:<id>`, one listed `org`, an optional `agent: agent:<id>`),
    # never any other token. Under the Postgres authority an org's admin also registers the
    # org's own issuers with org.issuers.set. Empty: no end-user tokens of the deployment's
    # issuers. A non-loopback bind refuses an inline RSA key under 2048 bits; a fetched
    # symmetric key, or RSA key under 2048 bits, is dropped.
    jwt_end_user_issuers_json: str = ""
    # The longest an end-user token may live, from its `iat` to its `exp`.
    jwt_end_user_max_ttl_seconds: int = Field(default=300, ge=60, le=3600)
    # Seconds after which a process fetches an issuer's JWKS again at its next use: the
    # deployment's sign-in, an org's connection, a machine trust and an end-user issuer.
    jwt_end_user_jwks_refresh_seconds: float = Field(default=300.0, ge=10.0)

    def end_user_issuers(self) -> dict[str, EndUserIssuer]:
        """issuer → what it may sign. Empty when none set."""
        return _end_user_issuers(self.jwt_end_user_issuers_json.strip())

    @model_validator(mode="after")
    def _end_user_issuers_stand_apart(self) -> AuthSettings:
        issuers = self.end_user_issuers()
        # A token's `iss` picks the end-user path, so an issuer is one or the other.
        both = sorted(set(issuers) & self.trusted_issuers())
        if both:
            raise ValueError(
                f"{both} are both end-user and trusted issuers (LOOM_JWT_ISSUER, "
                "LOOM_JWT_TRUSTED_ISSUERS)"
            )
        # A federated key verifies any token of a trusted `iss`, Loom-shaped ones
        # included, so an end-user service's key is never one.
        federated = self.federated_key_numbers()
        for issuer, spec in issuers.items():
            same = sorted(k for k, pem in spec.keys.items() if _public_numbers(pem) in federated)
            if same:
                raise ValueError(f"end-user issuer {issuer!r}: keys {same} are federated keys")
        # `user:<id>` names one person per org, so one issuer alone signs for an org.
        for (a, spec_a), (b, spec_b) in itertools.combinations(issuers.items(), 2):
            shared = [
                (x, y) for x in spec_a.orgs for y in spec_b.orgs if org_patterns.overlap(x, y)
            ]
            if shared:
                raise ValueError(f"end-user issuers {a!r} and {b!r} both sign for {shared[0]}")
        return self

    def self_signup_served(self) -> bool:
        """Whether the sign-up gate lets self-signup and agent sign-up through:
        "open", and sign-in not delegated to OIDC (which closes them)."""
        return self.self_signup == "open" and self.oauth_login_provider != "oidc"

    def signup_open_without_trust_network(self) -> bool:
        """Self-signup is served but identity_provider does not name trust-network."""
        return self.self_signup_served() and self.identity_provider != "trust-network"

    def auth_actually_required(self) -> bool:
        """Whether the HTTP transport should require a bearer.

        single-user mode is "no auth at all" by definition and must override
        auth_required=True (common in prod-derived dev configs), or the SPA
        breaks.
        """
        if self.effective_identity_provider() == "single-user":
            return False
        return self.auth_required

    def effective_identity_provider(self) -> str:
        """Resolve identity_provider, inferring from auth_required +
        self_signup when unset: auth-off → single-user; auth-on + signup-open
        → trust-network; auth-on + signup-off → gateway."""
        if self.identity_provider:
            return self.identity_provider
        if not self.auth_required:
            return "single-user"
        if self.self_signup == "open":
            return "trust-network"
        return "gateway"

    @model_validator(mode="after")
    def _check_gateway_keys(self) -> AuthSettings:
        """A malformed gateway key map fails here, not on the first RS256 token."""
        self.jwt_public_key_map()
        return self

    @model_validator(mode="after")
    def _check_watermark_staleness(self) -> AuthSettings:
        """A watermark is polled every interval, so a stale limit at or under it
        reads grants on every request between two polls."""
        if self.acl_watermark_max_stale_seconds <= self.acl_watermark_poll_seconds:
            raise ValueError(
                "LOOM_ACL_WATERMARK_MAX_STALE_SECONDS must be larger than "
                "LOOM_ACL_WATERMARK_POLL_SECONDS"
            )
        return self

    @model_validator(mode="after")
    def _check_revocation_staleness(self) -> AuthSettings:
        """A snapshot is refreshed every cache TTL, so a stale limit at or under
        it refuses every bearer between two refreshes."""
        if self.jwt_revocation_max_stale_seconds <= self.jwt_revocation_cache_ttl_seconds:
            raise ValueError(
                "LOOM_JWT_REVOCATION_MAX_STALE_SECONDS must be larger than "
                "LOOM_JWT_REVOCATION_CACHE_TTL_SECONDS"
            )
        # The keyring goes stale at the same limit: a failed read, and the next
        # one landing a little after its interval, must not trip it.
        if self.jwt_revocation_max_stale_seconds < 3 * self.jwt_keyring_refresh_seconds:
            raise ValueError(
                "LOOM_JWT_REVOCATION_MAX_STALE_SECONDS must be at least three times "
                "LOOM_JWT_KEYRING_REFRESH_SECONDS"
            )
        # A cell's rows go stale at the same limit, so the same margin (a cell only).
        if self.cell and self.jwt_revocation_max_stale_seconds < 3 * self.tenancy_mode_cache_s:
            raise ValueError(
                "LOOM_JWT_REVOCATION_MAX_STALE_SECONDS must be at least three times "
                "LOOM_TENANCY_MODE_CACHE_S"
            )
        return self

    def federated_key_numbers(self) -> set[object]:
        """The public numbers of every federated key that loads: a key is told
        apart by these, whatever kid it goes under."""
        return {_public_numbers(pem) for pem in self.jwt_public_key_map().values()} - {None}

    def jwt_public_key_map(self) -> dict[str, str]:
        """For RS256 verifiers: kid → PEM public key. Empty when none set."""
        raw = self.jwt_public_keys_json.strip()
        if not raw:
            return {}
        return dict(json_map_items(raw, "jwt_public_keys_json"))

    # Kill switch for restricted namespaces. True requires a token naming the
    # namespace and a live direct grant, except registered-repository viewer reads
    # by a token that wields platform_admin (docs/architecture/security.md, who
    # wields platform_admin). False refuses every restricted read while ingest continues.
    restricted_serve: bool = True
    # Wait for the `namespace.restricted_access` audit row of each admitted restricted read
    # before answering; false writes it beside the answer, lost if the process dies first.
    restricted_audit_inline: bool = True
    # Comma-separated origin list. "*" allows all (acceptable when
    # auth_required=True). Empty disables CORS entirely.
    cors_origins: str = ""
    # Global request-body cap, bytes, enforced by ASGI middleware before parsing
    # (413 PAYLOAD_TOO_LARGE). 0 disables the global cap; fixed cell administration caps remain.
    max_request_bytes: int = 32 * 1024 * 1024
    # Requests in flight in one process that are not held calls or uploads; past it a
    # request gets 429 SERVER_BUSY (server/core/admission.py). 0 = no limit.
    max_in_flight_requests: Annotated[int, LIVE] = Field(default=512, ge=0)
    # Held calls in flight: task.watch, assistant answers, knowledge.download and
    # task.pull / task.updates long-polls; a long-poll past it waits as a request. 0 = no
    # limit.
    max_in_flight_held: Annotated[int, LIVE] = Field(default=1024, ge=0)
    # Bytes of JSON request bodies in memory at once, counted at their parsed size; one
    # body that needs more gets 413. 0 = no limit.
    max_in_flight_body_bytes: Annotated[int, LIVE] = Field(default=192 * 1024 * 1024, ge=0)
    # Bytes of knowledge.upload bodies in memory at once, counted at their peak, 5x their
    # size. 0 = one knowledge_upload_max_bytes file's peak.
    max_in_flight_upload_bytes: Annotated[int, LIVE] = Field(default=0, ge=0)
    # knowledge.upload calls reading or storing their body at once; 0 = no limit.
    max_in_flight_uploads: Annotated[int, LIVE] = Field(default=4, ge=0)
    # Strict-Transport-Security max-age, seconds; browsers ignore it over plain HTTP.
    # 0 sends no header.
    hsts_max_age_seconds: int = Field(default=31_536_000, ge=0)

    # History policy over the agent trace: "off" reads/writes nothing;
    # "shadow" records verdicts in loom.policy_decisions without blocking;
    # "enforce" denies (403 POLICY_FORBIDDEN) and records them too. In
    # enforce, writes fail closed on evaluation errors; reads never do.
    policy_mode: Literal["off", "shadow", "enforce"] = "off"
    # Cap on any rule's look-back window, in seconds.
    policy_max_window_seconds: int = 86_400
    # Per-(org, namespace) rule cache TTL, seconds; other replicas see a rule
    # change within it.
    policy_cache_ttl_seconds: int = 30
    # Seconds before a process recounts a namespace's live rows (a breadth fraction's
    # denominator); the old count is served up to twice this while the recount runs.
    policy_namespace_rows_ttl_seconds: Annotated[int, LIVE] = Field(default=300, gt=0)

    # ---- timeouts, budgets and caches ----
    # Seconds a machine issuer's discovery document (its JWKS URL) is cached.
    auth_machine_discovery_ttl_s: Annotated[int, LIVE] = Field(default=3600, gt=0)
    # Seconds the identity provider's OpenID configuration is cached.
    auth_oidc_discovery_ttl_s: Annotated[float, LIVE] = Field(default=3600.0, gt=0)


# ===== ClickHouse =============================================================

# A database name Loom writes into statements and KeeperMap paths unescaped.
_DATABASE_NAME = r"^[A-Za-z_][A-Za-z0-9_-]*$"
# Databases a ClickHouse server or other applications on it own.
_SHARED_DATABASES = frozenset({"default", "system", "information_schema"})


class ClickHouseSettings(BaseModel):
    """ClickHouse connection, query shaping and vector storage."""

    # Where the ClickHouse engine runs: `clickhouse` connects to a server (`ch_host` and
    # the rest); `chdb` runs it inside the Loom process with its data in `chdb_path`
    # (Loom Lite, `loom lite`), and the connection settings are not read.
    storage: Literal["clickhouse", "chdb"] = "clickhouse"
    # The directory chDB keeps Loom's data in with `storage=chdb`; one process opens it.
    chdb_path: str = "~/.loom/lite"
    # Host name of the ClickHouse server Loom stores everything in.
    ch_host: str = "localhost"
    # ClickHouse HTTP port; 8443 (the Cloud HTTPS port) turns TLS on when `ch_secure` is unset.
    ch_port: int = 8123
    # User name the server connects to ClickHouse as.
    ch_user: str = "loom"
    # Password for `ch_user`; the default only suits a local development server.
    ch_password: str = "loomdev"
    # The database Loom's schema lives in: every table, view and the migrations ledger,
    # and the connection's default database. Statements are written against `loom`
    # and name this database where they reach ClickHouse (server/core/ch_names.py);
    # KeeperMap paths move with it. Set it before the first migration: while a schema is
    # in `loom`, a server pointed at a name that does not exist, or holds tables but no
    # Loom ledger, refuses to start (create it empty to start a second schema). A letter
    # or `_`, then letters, digits, `_` and `-`; never `default`, `system`,
    # `information_schema`, or a table or alias name the schema uses. Read once at startup.
    ch_database: Annotated[str, Field(pattern=_DATABASE_NAME)] = "loom"
    # The database the telemetry Loom derives from its own tables lives in
    # (`sli_minute`), outside the schema so a reader can be granted it alone. A schema
    # outside `loom` names its own: two schemas never share one.
    ch_telemetry_database: Annotated[str, Field(pattern=_DATABASE_NAME)] = "loom_telemetry"
    # The cluster `clusterAllReplicas` reads to find a stopped Loom process's
    # queries on every node (`default` on ClickHouse Cloud). A server without
    # it answers for itself; '' reads only the connected server.
    ch_cluster: Annotated[str, Field(pattern=r"^[A-Za-z0-9_.-]*$")] = "default"
    # Connect over HTTPS. Unset infers TLS from the port (8443 on, anything else off).
    ch_secure: bool | None = None
    # Set to true for replicated MergeTree tables. Create both databases as `Replicated` first.
    # When unset, follow the `_migrations` engine or use the original DDL on a fresh install.
    ch_replicated_mergetree: bool | None = None
    # Append `sql:<shape12> <first 200 chars>` of each statement to its
    # `log_comment` ("<op> <request_id>"), so query_log rows group by shape.
    # A statement that carries a secret, or one run as the analyst, gets its
    # shape alone. Off by default: readers that split log_comment on spaces
    # gain tokens.
    ch_log_comment_statement_digest: bool = False
    # Append `seq@<module.function>` to the `log_comment` of a sequentially consistent
    # read: the code that asked for it, which entered its innermost sequential scope or
    # set the setting on the statement. For CI's statement-shape test; off in production.
    ch_log_comment_seq_site: bool = False
    # A file path: append one JSON line (`digest`, `sql`) per executed statement, to
    # collect the shapes an acceptance run executes for the analyzer corpus. '' = off;
    # never set it in production.
    ch_capture_statements: str = ""
    # HTTP connection pool size: request concurrency plus 3 x the batched-insert bound
    # (inserts a second x wait / 1000; docs/architecture/clickhouse.md#batched-inserts).
    ch_pool_maxsize: int = 64
    # Keys a fenced writer takes or releases at once (1–256), capped by a bounded HTTP
    # connection pool; when none is held, they are taken in one insert and released in
    # one delete.
    ch_write_fence_concurrency: int = Field(default=16, ge=1, le=256)
    # Memory rows per ClickHouse namespace-restore insert (1–1000).
    # Smaller batches leave more lease budget for slow Keeper calls.
    ch_restore_batch_rows: int = Field(default=1000, ge=1, le=1000)
    # Seconds an idle pooled connection is kept. Must stay BELOW the Cloud load
    # balancer's idle cutoff (8 s) so loom closes first: a peer-closed pooled
    # TLS connection is never reaped under uvloop (`LOOM_UVICORN_LOOP=uvloop`).
    ch_keepalive_timeout: float = 5.0
    # A point lookup that MISSES right after a write (get after set, verify,
    # update_by_id, delete) re-reads once with select_sequential_consistency=1.
    # Costs only on a miss; a no-op on single-node MergeTree.
    ch_read_your_writes: bool = True
    # Seconds a namespace counts as just written: on ClickHouse alone, searches of it read
    # with select_sequential_consistency and a hit this recent re-reads; in both storage
    # modes, facts.traverse and identity decisions read that way. Under Postgres a search
    # reads no window: its barrier decides from the owed deliveries and unconfirmed markers.
    # 0 turns the window off; the empty-pool retry stays. See
    # docs/architecture/clickhouse.md#read-your-writes.
    ch_read_your_writes_window_s: float = 20.0
    # Deadline, seconds, for read statements, applied as `max_execution_time` and as a
    # client-side bound that frees the pool slot. 0 = no general read bound.
    # Enforced-cell SCIM decisions still have a complete 30-second ceiling,
    # reduced by a smaller positive value.
    ch_timeout_read_s: float = 30.0
    # Deadline, seconds, for INSERT and UPDATE statements; 0 = no bound.
    ch_timeout_write_s: float = 60.0
    # Deadline, seconds, for DDL statements (CREATE, ALTER, DROP); 0 = no bound.
    ch_timeout_ddl_s: float = 300.0
    # Batch the inserts written on every request into shared parts; false commits them, and the
    # waited async inserts keep their bounds (docs/architecture/clickhouse.md#batched-inserts).
    ch_batched_inserts: Annotated[bool, LIVE] = True
    # Shortest wait, ms, of a batched or waited async insert: what a lone insert waits when
    # writes are sparse; capped at ch_batched_insert_wait_max_ms (or the background bound).
    ch_batched_insert_wait_min_ms: Annotated[int, LIVE] = Field(default=10, gt=0, le=1000)
    # Longest wait, ms, of a batched or waited async insert a request waits on; it holds a
    # pooled connection meanwhile.
    ch_batched_insert_wait_max_ms: Annotated[int, LIVE] = Field(default=50, gt=0, le=1000)
    # Longest wait, ms, of the usage-event flusher's ticks and shutdown drain, the
    # write-mark timer's flush and the read-receipt sender's inserts, which no request
    # waits on, except run.retract_credit while a tick is already sending.
    ch_batched_insert_background_wait_max_ms: Annotated[int, LIVE] = Field(
        default=200, gt=0, le=5000
    )
    # Max wait, ms, for a pool slot before failing fast with 503 OVERLOADED.
    # 0 = no slot gate.
    ch_pool_wait_ms: int = 500
    # Fresh connections a statement tries after a replica-bound error (a replica that
    # lost its Keeper session, a replica's read-only table). Behind a load balancer one
    # reconnect can land on the replica that just failed, so a single retry is not enough.
    ch_replica_bound_retries: int = Field(default=2, ge=1, le=5)
    # Ceilings for the reads a caller shapes (code.grep, code.search with a
    # pattern or globs, memory.aggregate, memory.record.query, run.reliance,
    # run.revision_runs, run.compare_revisions). A ceiling only lowers the statement's
    # own value, so no request can widen it; 0 = none.
    # The shipped loom_reader profile (nlp_user_settings.xml) caps these three at
    # their defaults, with a floor no statement can go under (time: 0.05 s,
    # code.grep's statement floor), so none can be set to 0 even in the SQL.
    # Raising a setting above its cap needs the profile raised too; a 0 sends
    # no ceiling, so the profile's cap applies (code.grep's deadline is then
    # clamped to ch_timeout_read_s, which the profile's cap matches).
    # --- caller-shaped read ceilings ---
    # Seconds one caller-shaped read may run (the read class default); 0 = no
    # ceiling, so the loom_reader profile's cap applies.
    ch_caller_shaped_max_execution_s: float = 30.0
    # Bytes of memory one caller-shaped read may use; 0 = no ceiling, so the
    # loom_reader profile's cap applies.
    ch_caller_shaped_max_memory_bytes: int = 4_000_000_000
    # Rows one caller-shaped read may scan; past it the read fails (422), never a
    # partial answer. 0 = no ceiling, so the loom_reader profile's cap applies.
    ch_caller_shaped_max_rows_to_read: int = 500_000_000
    # ClickHouse user the caller-shaped reads run as, with `ch_password`; the
    # shipped config defines `loom_reader` (SELECT only). Empty = `ch_user`.
    ch_reader_user: str = ""

    # Caps and pacing for insights.query. The statement caps are pinned as a MAX in
    # the loom_analyst user's caps profile so no statement can raise them; a boot
    # whose ClickHouse user has access management writes that profile when one changed.
    # Elsewhere `loom ch-setup --apply-analyst-sql` applies a change, run in a server's
    # environment with LOOM_CH_USER and LOOM_CH_PASSWORD set to a user with access
    # management: no finding says the profile differs.
    # --- analysis statements (insights.query) ---
    # Seconds one insights.query statement may run.
    ch_analysis_max_execution_s: float = Field(default=10.0, ge=0.1, le=300.0)
    # Rows one statement may scan; past it the statement fails (422), never a partial answer.
    ch_analysis_max_rows_to_read: int = Field(default=200_000_000, ge=1)
    # Bytes of memory one statement may use.
    ch_analysis_max_memory_bytes: int = Field(default=2_000_000_000, ge=1)
    # Rows one statement returns at most; a longer result comes back cut, marked truncated.
    ch_analysis_max_result_rows: int = Field(default=500, ge=1, le=10_000)
    # Bytes of result one statement may return; past it the statement fails (422).
    ch_analysis_max_result_bytes: int = Field(default=4_000_000, ge=1)
    # Statements the analyst user runs at once across every org and replica.
    ch_analysis_max_concurrent: int = Field(default=8, ge=1, le=256)
    # Threads one statement may use (pinned as a MAX, so a statement cannot take the host).
    ch_analysis_max_threads: int = Field(default=4, ge=1, le=64)
    # Statements one org runs at once on one replica; past it a call answers RATE_LIMITED.
    ch_analysis_max_concurrent_per_org: int = Field(default=2, ge=1, le=64)
    # Seconds between two probes of the analyst user in each web process; a problem
    # an admin fixes, or a repair a write makes, shows within one interval.
    ch_analysis_probe_interval_s: Annotated[float, LIVE] = Field(default=60.0, ge=5, le=3600)

    # --- traffic classes ---
    # JSON map {traffic class: ClickHouse settings} applied by
    # `server.core.ch.statement_settings` to every read (an explicit per-call
    # setting wins). `priority`: 1 served first, larger waits, 0 opts out;
    # `max_threads` caps CPU per statement. Neither changes the rows returned.
    # `background` (workers, operator CLIs) bypasses the filesystem cache on
    # a miss so a backfill scan does not evict interactive data.
    ch_settings_by_traffic_class: Annotated[str, JsonObject] = (
        '{"production": {"priority": 1}, "interactive": {"priority": 2}, '
        '"bench": {"priority": 10, "max_threads": 4}, '
        '"background": {"priority": 5, "max_threads": 3, '
        '"read_from_filesystem_cache_if_exists_otherwise_bypass_cache": 1}}'
    )
    # --- migrations ---
    # Apply pending migrations at boot. Set False for any server started from
    # a branch against a shared service, or it applies unmerged migrations.
    boot_migrate: bool = True
    # Seconds after which the boot migration lease's holder, once it stops renewing,
    # is replaced.
    boot_migrate_lease_ttl_s: int = 300
    # Seconds a contender waits for the holder before boot fails (exit 1, the
    # container restarts); also how long a booting process or `loom migrate`
    # waits for the provider configuration lock (a rebuild step may hold it).
    boot_migrate_lease_wait_s: float = 900.0
    # Seconds a migration file waits for the mutations it started (MATERIALIZE,
    # UPDATE, a column type change) to finish on every replica; past it the
    # file fails unrecorded.
    migrate_mutation_wait_s: int = 600
    # Seconds a migration that changes a refreshable view's query waits, with the
    # view stopped, for a refresh still running on any replica; past it the file
    # fails unrecorded and the view stays stopped until a retry.
    migrate_view_drain_timeout_s: int = 900

    # --- vector search ---
    # Send `vector_search_use_quantized_codes = 1` on vector-ranked reads whose
    # column has a `Quantized(...)` codec and whose table has no patch parts:
    # a codes-first scan plus full-precision rescore. A replica that rejects
    # the setting (code 115) drops the fragment and retries.
    vector_search_quantized_codes: bool = True
    # Refuse a `loom migrate` run, and so the boot migration, while new vector tables
    # would be created plain: a plain table is coded only by a rebuild with every writer
    # stopped. Off, they are created plain where the Quantized codec cannot be on.
    vector_codec_required: bool = False
    # Over-fetch for the codes-first read: stage 1 keeps LIMIT × this by code
    # distance, stage 2 rescores. Only read when the codes setting is sent.
    vector_search_quantized_fetch_multiplier: float = 3.0
    # Fewest rows a codes-first read rescores when LIMIT × multiplier is fewer; 0 = no
    # floor. At most 1000, ClickHouse's largest multiplier, which a LIMIT 1 read needs.
    vector_search_quantized_min_shortlist: Annotated[int, LIVE] = Field(default=90, ge=0, le=1000)
    # Seconds between re-reads of which vector columns are coded and which
    # coded tables carry patch parts. A write that embeds reads again on its own
    # when the reading is older than a few seconds (codes_state.FRESH_READING_S).
    vector_codes_state_probe_seconds: int = 60

    # ---- timeouts, budgets and caches ----
    # Seconds the schema status (applied against shipped migrations) is cached for the
    # health probe.
    schema_status_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)

    @model_validator(mode="after")
    def _check_databases(self) -> ClickHouseSettings:
        """Statements name `loom` and `loom_telemetry` and are mapped to these two:
        neither is a database the server or another application owns, they differ, a
        database named after the other alias would be mapped twice, and a schema outside
        `loom` names its own telemetry database."""
        for field in ("ch_database", "ch_telemetry_database"):
            if getattr(self, field).lower() in _SHARED_DATABASES:
                raise ValueError(
                    f"LOOM_{field.upper()} must not be {getattr(self, field)!r}: a database "
                    "the server or other applications use. If Loom's schema is in `loom`, "
                    "unset it"
                )
        if self.ch_database == self.ch_telemetry_database:
            raise ValueError("LOOM_CH_DATABASE and LOOM_CH_TELEMETRY_DATABASE must differ")
        if self.ch_database == "loom_telemetry" or self.ch_telemetry_database == "loom":
            raise ValueError(
                "LOOM_CH_DATABASE must not be 'loom_telemetry', nor "
                "LOOM_CH_TELEMETRY_DATABASE 'loom'"
            )
        # A second schema on the service would read and roll up into the first's.
        if self.ch_database != "loom" and self.ch_telemetry_database == "loom_telemetry":
            raise ValueError(
                "LOOM_CH_DATABASE names a schema outside `loom` (if Loom's schema is in "
                "`loom`, unset it): name its LOOM_CH_TELEMETRY_DATABASE too"
            )
        return self


# ===== Code ===================================================================


class CodeSettings(BaseModel):
    """The code plane: ingest, indexes, search, ask, review."""

    # --- switch, test gate and code.ask ---
    # Master kill switch, checked at the top of every code.* handler but the
    # retirement (code.repo.remove), which only deletes.
    code_intel_enabled: bool = True

    # Attempts of a head-stable build (code.map, orientation context packs, code.read scope
    # bundles) when the indexed head advances during it; at least 1. Exhaustion returns a
    # retryable overload.
    code_map_render_attempts: int = Field(default=3, ge=1)

    # code.test_gate run recipes (LOOM_CODE_TEST_GATE_RUN_TEMPLATES): JSON list of
    # {"pattern": <regex over the repo-relative test path>, "run": <template>},
    # tried before the built-ins. Templates may use {path} {dir} {stem} {name}
    # {parent}. A path no recipe matches is reported run_unknown, never guessed.
    code_test_gate_run_templates: Annotated[str, JsonArray] = ""

    # Maximum neighboring test files examined for links to changed definitions.
    # Between 1 and 4294967295; larger values consider more files before ranking.
    code_test_neighbor_rows: int = Field(default=200, ge=1, le=2**32 - 1)

    # Retrieval context (tokens) code.ask hands to synthesis when the caller
    # passes no token_budget; 0 means unlimited.
    code_ask_token_budget: int = Field(default=0, ge=0)
    # The code.ask answer cache's hit cosine. 0 = the per-embedding-model table
    # in code/app/answers_entry.py; a value in (0, 1] pins one threshold for
    # every model.
    code_ask_cache_threshold: float = Field(default=0.0, ge=0.0, le=1.0)
    # A cached code.ask answer older than this many days is a miss (checked
    # and tombstoned at read time; no table TTL). 0 = no bound.
    code_ask_cache_max_age_days: int = Field(default=14, ge=0)
    # Seconds an abstain stays cached for its exact normalised question under
    # the index head it abstained at. 0 = off.
    code_ask_negative_cache_ttl_s: int = Field(default=3600, ge=0)
    # code.ask's pre-synthesis LLM calls (identifier proposal, HyDE, concept
    # legs) read the per-namespace exact-prompt response cache; no_cache or a
    # traffic class with llm_cache off bypasses it.
    code_ask_llm_cache: bool = True
    # One code namespace indexes one repository. No repository is configured by
    # default: set LOOM_CODE_REPO / ORG / NAMESPACE (or LOOM_CODE_REPOS_JSON, or add
    # one from the Repositories page) before anything is indexed. The index-building
    # workers (ingest, SCIP, PR history, graph stats, cards, embed recovery) default off
    # and no-op on a namespace without a git_head watermark or pending work.
    # --- repositories ---
    # The scalar repository entry's loom org; empty is never a default for a code.*
    # request, which then must name its own.
    code_org: str = ""
    # The scalar entry's code namespace, used by a code.* request or `loom code` command
    # that names none; empty = the request must name one.
    code_namespace: str = ""
    # The scalar entry's GitHub `owner/name`; empty = no scalar entry, so nothing is
    # indexed until a repository is configured.
    code_repo: str = ""

    # --- code.ask memory enrichment ---
    # The memory namespace code.ask fuses decision/rationale memories (the
    # "why") from into its answer; empty = no enrichment, never guessed.
    code_ask_memory_namespace: str = ""
    # The org of `code_ask_memory_namespace`; empty = `code_org`.
    code_ask_memory_org: str = ""
    # --- memories on code results ---
    # Whether the code ops that return files carry `lessons`, the readable memories about
    # their top files.
    code_result_lessons: Annotated[bool, LIVE] = True
    # Estimated-token cap on file or symbol `lessons`, counted on serialized rows at
    # 4 characters a token; 0 means unlimited. Rows are whole or left out.
    code_result_lessons_tokens: Annotated[int, LIVE] = Field(default=0, ge=0)
    # How many of an answer's files, in rank order, its `lessons` are read for.
    code_result_lessons_paths: Annotated[int, LIVE] = Field(default=3, ge=1, le=10)
    # Maximum metadata rows per read when reordering source results by linked lessons.
    # If a read exceeds this bound, the source results keep their original order.
    code_result_path_hint_rows: Annotated[int, LIVE] = Field(default=512, ge=1, le=2**32 - 2)
    # --- repository access ---
    # True lets every authenticated principal of the org read every configured
    # standard (not restricted) code namespace (right for public or org-internal
    # repos); false leaves reads to the namespace's own visibility and grants.
    # Writes stay grant-driven. Per-entry "org_readable" in LOOM_CODE_REPOS_JSON.
    code_org_readable: bool = False
    # The scalar repo entry is public: its namespace registers join_policy=open
    # and discoverable. Per-entry `"public": true` does the same.
    code_repo_public: bool = False
    # --- checks and conventions ---
    # Positive-control symbol code.test_home / code.coverage_claim grep for (one
    # every test suite of the repository names); empty makes every claim
    # `unknown`.
    code_coverage_control_symbol: str = ""
    # The setting code.setting_facts must find before it claims
    # `not_a_setting` for any other name; empty = it never claims it.
    code_setting_control: str = ""
    # Max bytes of a PR patch code.conventions reads from the mirror; a longer
    # patch is cut at a file boundary and flagged `diff_truncated`.
    code_conventions_diff_max_bytes: int = 1_500_000
    # A touched function is "widely called" when its hop-1 callers span more
    # than this many `src/<dir>` directories (rule wide_callers_untested).
    code_conventions_wide_caller_dirs: int = 5
    # --- code.branch.diff ---
    # Files one side's manifest may hold under the path prefix before the call asks for
    # a narrower `path_prefix` (the largest indexed repository holds about 40 thousand).
    code_branch_diff_max_manifest_files: int = Field(default=200_000, ge=1)
    # Differing paths whose definitions are read; the rest are counted and the answer
    # says `definitions_complete: false`.
    code_branch_diff_max_definition_paths: int = Field(default=2_000, ge=1)
    # Readable sibling namespaces `overlaps` compares; the rest are named `over_cap`.
    code_branch_diff_max_overlap_namespaces: int = Field(default=16, ge=1)
    # Seconds each git read of `divergence` (the merge-base and the ahead/behind
    # count) may take before the answer is `unknown`.
    code_branch_diff_divergence_timeout_s: float = Field(default=2.0, gt=0)
    # --- multi-repo and self-service ---
    # Multi-repo: JSON array of repo configs (code/domain/index/repos.py); an
    # empty array configures no entry and is no error, while unset reads the
    # scalar single-repo settings. Missing per-entry fields fall back to the
    # scalars.
    code_repos_json: Annotated[str, JsonArray] = ""
    # Repositories added from the Repositories page (loom.code_repos) merge with the
    # configured entries (`code_repos_json` and the scalar entry); a configured entry
    # for a namespace a member added from the page is skipped.
    # Off = the operator's JSON is the only source.
    code_self_service_enabled: bool = True
    # True leaves code.repo.remote_branches, code.repo.add and code.repo.add_branch to
    # a token that wields platform_admin (docs/architecture/security.md, who wields
    # platform_admin). False: each op's own role decides.
    code_self_service_platform_admin_only: bool = False
    # Where the code ingest worker clones a self-service entry's bare mirror (one per
    # GitHub repository, shared by its branches).
    code_repos_root: str = "var/code_repos/self"
    # Numeric gid of the prepared var/code_repos: mirror and checkout directories in it 2770,
    # locks 0660, server and `loom code` umask 007. Unset: 0700, 0600, the caller's umask.
    code_repos_shared_gid: int | None = Field(default=None, ge=0)
    # Active self-service entries per org (branches count); past it the add
    # refuses with a message.
    code_self_service_max_repos: int = 20
    # Files indexed per pass while a new entry's initial index builds; the
    # cursor persists in code_index_state (400 ≈ 1 min at the live rate).
    code_bootstrap_files_per_pass: int = 400
    # Seconds between re-reads of loom.code_repos.
    code_repos_refresh_seconds: int = 30
    # Seconds a bare clone may take before the worker gives up for the pass
    # and retries next pass.
    code_bootstrap_clone_timeout_s: float = 1800.0
    # --- git history and mirrors ---
    # Whether a history read (blame_range, bisect, first_build, lesson checks) on a
    # host without a repository's mirror clones it there in the background. On:
    # every serving host keeps its own full copy of every mirror it is asked about.
    # Off: such a host answers `no_git_mirror` and only the worker's host clones.
    code_history_clone_on_read: bool = True
    # Where git-history reads (blame, citation commit checks, PR history, commit
    # coverage) come from. local = this host's mirrors; none = an edge host with
    # no mirrors: those reads answer without history.
    git_history: Literal["local", "none"] = "local"
    # Every serving process clones the configured entries' mirrors it lacks at boot,
    # in the background (code/app/index/mirrors.py): a history read answers
    # `no_git_mirror: cloning <entry>` until its mirror is there. A full bare clone per
    # host, again on every new disk: keep code_repos_root on a volume that outlives a
    # rollout. Off: a mirror is cloned only when a read asks for it.
    code_mirror_warmup: bool = True
    # Clones the warm-up runs at once on one host (each after a random wait), so N
    # replicas starting together do not all clone from the remote at once.
    code_mirror_warmup_concurrency: int = 2
    # Seconds between this host's fetches of its mirrors and sweeps of the mirrors,
    # checkouts and lock files no active entry names. A round fetches only the branch tips,
    # open PR heads and ledger merges the ingest pass recorded in ClickHouse that the mirror
    # lacks: nothing when it is current. 0 = no fetch loop and no sweep.
    code_mirror_fetch_interval_s: float = 300.0
    # Seconds one git command on a mirror may run (log, show, rev-parse).
    code_git_timeout_s: Annotated[float, LIVE] = Field(default=120.0, gt=0)
    # Seconds one fetch, full-tree `ls-tree`, forced checkout or whole-range diff may
    # run; the first fetch after a shallow clone of a large repository can exceed ten
    # minutes.
    code_git_fetch_timeout_s: Annotated[float, LIVE] = Field(default=3600.0, gt=0)
    # Hours between `git gc` runs of each mirror on this host (low CPU and IO
    # priority, only with room for a second copy plus `code_mirror_gc_margin_gb`).
    # 0 = never.
    code_mirror_gc_interval_h: float = 168.0
    # Free disk, in GB, a mirror's gc must leave beyond the mirror's own size; without
    # it the gc waits another interval.
    code_mirror_gc_margin_gb: float = 5.0
    # Packs a mirror or compiler-tier checkout may hold between gcs before a geometric
    # repack merges the small ones, under the same room check. Every mirror fetch
    # writes a pack and a shared checkout's sandboxed job mounts each one it links (a
    # few thousand overflow its argv); each repack makes every shared checkout run a
    # full gc, so it stays far above git's own limit of 50.
    code_mirror_gc_pack_limit: int = 500
    # Hard-link each compiler-tier checkout's packs to its mirror's, so a tier costs its
    # working tree, not a second copy. An older build's git jobs could write the shared
    # packs: turn it on only once no older replica serves, and off before a rollback.
    code_compiler_share_mirror_packs: bool = False
    # CSV of environment variable names the compiler tiers copy from the worker's own
    # environment into the harness and dependency install of an operator entry
    # (LOOM_CODE_REPOS_JSON; a registry token a repository's .npmrc reads, say). A
    # self-registered repository gets none. A name the tier sets itself keeps the tier's
    # value. A forwarded value is masked in the job's output, as printed and URL- or
    # base64-encoded; one of one or two bytes, which base64 text can hold unmasked,
    # withholds that output whole. Name only credentials: a named flag or port masks its
    # characters everywhere in that output. Empty = none.
    code_tier_env_passthrough: str = ""
    # Resource limits (rlimits) for each process of a sandboxed repository job
    # (clone, fetch, dependency install, compiler-tier harness;
    # code/app/index/sandbox.py). They bound each process, not a job's total
    # (`code_sandbox_max_pids` aside): there is no cgroup.
    # --- repository job sandbox ---
    # CPU seconds one process of a sandboxed repository job may use.
    code_sandbox_cpu_seconds: int = 7200
    # Data memory (heap and private mappings, RLIMIT_DATA) one process of a sandboxed
    # repository job may use, in MiB. Not address space: node reserves far more of
    # that than it uses. Linux only: macOS refuses to lower the limit.
    code_sandbox_memory_mb: int = 16384
    # Processes and threads one job may run at once (RLIMIT_NPROC, set inside
    # the job's user namespace, so other jobs and the server do not count;
    # Linux 5.14+, older kernels count the uid's tasks host-wide). macOS: processes
    # beyond those the uid runs when the job starts, at most half of what its limit
    # (the server's soft RLIMIT_NPROC, no higher than kern.maxprocperuid) leaves; a job
    # is refused when its share is under 64 (or under this value, when it is lower).
    code_sandbox_max_pids: int = 2048
    # Set by deployments that ship the sandbox profiles: a repository job
    # refuses to run rather than run unsandboxed, and /v1/health reports the
    # missing sandbox as an error. False: without the sandbox, jobs fall back
    # to plain processes as "Without the sandbox" in code-index-operations.md says.
    code_sandbox_required: bool = False
    # True lets a host without the sandbox add and fetch a self-service entry with a
    # network remote: its git jobs (ls-remote, clone, fetch) run as plain processes and
    # it gets no compiler tier. Refused at load without
    # code_self_service_platform_admin_only, where a request can carry no principal
    # (auth off, or mcp_auth_mode open), and with code_sandbox_required. False: such an
    # entry needs the sandbox.
    code_self_service_git_unsandboxed: bool = False
    # Largest file one process of a sandboxed repository job may write, in MiB (a
    # pack or index.scip).
    code_sandbox_max_file_mb: int = 32768
    # --- mirror fetch ---
    # Bare clone the ingest worker fetches into (created by `loom code init`). Empty =
    # derived from code_repo: `var/code_repos/<name>.git`.
    code_git_dir: str = ""
    # The scalar entry's fetch remote; empty = `https://github.com/<owner>/<name>.git`.
    code_git_remote: str = ""
    # The scalar entry's branch: the one the ingest worker fetches and indexes.
    code_git_branch: str = "main"
    # Comma-separated fnmatch globs of extra remote branches the mirror
    # fetches besides the configured one (`release/*` = release branches,
    # `backport/*` = backport staging). Refs are never pruned. Empty = the
    # configured branch only.
    code_git_extra_branches: str = ""
    # Fetch ledger merge commits no branch reaches by sha and pin them under
    # refs/loom/merges/<sha>: one ledger page and at most
    # `code_git_ledger_merge_batch` shas per entry per pass; the cursor wraps. Off = branches only.
    code_git_fetch_ledger_merges: bool = True
    # Ledger merge rows checked for a missing sha per entry per pass.
    code_git_ledger_merge_page: int = 500
    # Missing ledger merge shas fetched per entry per pass (40 take about 8.5 s).
    code_git_ledger_merge_batch: int = 40
    # The mirror carries `refs/pull/N/head` for every PR the ledger holds OPEN
    # (refetched when the tip moves, never pruned), so pre-merge reads diff the
    # PR's own head. Only open heads: fetching every PR head is too costly.
    # Per-entry `git_fetch_pr_heads` overrides. Off = the overlay reports
    # `head_not_in_mirror`.
    code_git_fetch_pr_heads: bool = True
    # Max PR heads fetched per shared mirror per ingest pass.
    code_git_pr_head_batch: int = 200
    # PEM bundle git verifies https remotes with, in place of its default roots (a server
    # under a private authority); under /etc/ssl, which the job sandbox mounts. The
    # Forgejo REST client verifies a Forgejo host against it too.
    # code_git_proxy_ca_file takes its place through the proxy. Empty = default roots.
    code_git_ca_file: str = ""
    # The code index's network git (clone, fetch, ls-remote, submodule update) through
    # an operator's forward proxy (code/app/index/git_proxy.py). With the proxy set, such
    # a git job connects through it or is refused: never directly.
    # --- git through a forward proxy ---
    # The proxy: `http://host:port` or `https://host:port`, the port named, with no
    # credentials, path or query. Empty = git connects directly.
    code_git_proxy_url: str = ""
    # File holding the proxy password, read again for every git job. Empty = no password;
    # a file that cannot be read or is empty refuses the job. Needs code_git_proxy_url.
    code_git_proxy_token_file: str = ""
    # PEM bundle git verifies TLS with through the proxy, in place of its default roots
    # (a proxy that terminates TLS under its own authority). Needs code_git_proxy_url.
    code_git_proxy_ca_file: str = ""
    # PEM bundle git verifies the proxy's own certificate with, in place of its default
    # roots, when code_git_proxy_url is `https://`. Not code_git_proxy_ca_file: that one
    # is for the remote, behind a proxy that terminates TLS under its own authority; this
    # one is for the TLS connection to the proxy. Needs an `https://` code_git_proxy_url.
    code_git_proxy_tls_ca_file: str = ""
    # The proxy user of an entry that names no `git_proxy_identity`: letters, digits and
    # `. _ ~ @ -`, at most 128. Empty = such an entry's git jobs are refused. Needs
    # code_git_proxy_url.
    code_git_proxy_identity: str = ""

    @model_validator(mode="after")
    def _check_git_proxy(self) -> CodeSettings:
        """A proxy URL git cannot use, or a proxy setting without the proxy, fails at
        load, not at the first fetch. The URL holds no credentials, so it is not a secret."""
        url = self.code_git_proxy_url
        if url:
            parts = urlsplit(url)
            if not is_http_url(url) or "@" in parts.netloc or parts.path not in ("", "/"):
                raise ValueError(
                    "LOOM_CODE_GIT_PROXY_URL must be http://host:port or https://host:port, "
                    "with no credentials, path or query"
                )
            if parts.port is None:
                # git's HTTP library would otherwise assume 1080 for an http proxy.
                raise ValueError("LOOM_CODE_GIT_PROXY_URL must name the proxy's port")
        identity = self.code_git_proxy_identity
        needs_url = {
            "LOOM_CODE_GIT_PROXY_TOKEN_FILE": self.code_git_proxy_token_file,
            "LOOM_CODE_GIT_PROXY_CA_FILE": self.code_git_proxy_ca_file,
            "LOOM_CODE_GIT_PROXY_TLS_CA_FILE": self.code_git_proxy_tls_ca_file,
            "LOOM_CODE_GIT_PROXY_IDENTITY": identity,
        }
        for variable, value in needs_url.items():
            if value and not url:
                raise ValueError(f"{variable} needs LOOM_CODE_GIT_PROXY_URL")
        if self.code_git_proxy_tls_ca_file and urlsplit(url).scheme != "https":
            raise ValueError(
                "LOOM_CODE_GIT_PROXY_TLS_CA_FILE needs an https:// LOOM_CODE_GIT_PROXY_URL: "
                "an http:// proxy has no TLS of its own to verify"
            )
        if identity and not GIT_PROXY_IDENTITY.fullmatch(identity):
            raise ValueError(
                "LOOM_CODE_GIT_PROXY_IDENTITY takes letters, digits and . _ ~ @ - only, "
                "at most 128 characters"
            )
        return self

    # --- open-PR fill ---
    # Open-PR rows per pass whose head_sha / base_sha / files the PR-history
    # worker fills from the mirror; rows the mirror lacks fall back to GitHub
    # (`code_gh_items_head_github_batch`).
    code_gh_items_head_fill_batch: int = 200
    # GitHub `GET /pulls/N` calls per pass for open PRs the mirror lacks;
    # 0 = the mirror path only.
    code_gh_items_head_github_batch: int = 20
    # --- ingest ---
    # CSV path prefixes of the scalar entry that are indexed; everything else
    # is skipped. Empty = the whole tree (the ingest denylist still applies).
    code_path_prefixes: str = ""
    # GitHub token for the default repository: git fetches of a private
    # remote, the PR-history and issue mirrors, and fork lookups. Empty = the
    # REST calls go anonymously (60 requests/h per IP, public repos only; one
    # warning) and the issue mirror is skipped.
    code_github_token: str = ""
    # code.repos asks GitHub whether a remote the request names on github.com is a
    # fork, to answer with its parent's index. False: it asks about no remote.
    code_fork_upstream_lookup_enabled: bool = True
    # Per-merge fast tier: git-poll → diff → re-chunk/re-embed changed files →
    # tree-sitter symbols/edges → context pack → advance watermark. It polls every
    # configured repository; False = nothing polls, and `code.refresh` is the only trigger.
    code_ingest_enabled: bool = True
    # Seconds between fast-tier ingest passes; extra-branch fetches of a shared mirror
    # are spaced by 0.9 of it (at least 30 s).
    code_ingest_interval_seconds: int = 120
    # Seconds an ingesting process caches the namespace's live path set (the
    # import-resolution oracle); files it writes join at once.
    code_ingest_live_paths_ttl_s: float = 60.0
    # --- JIT risk model ---
    # Seconds after which the weekly pass refits the jit-risk model.
    code_jit_risk_refit_interval_s: int = 7 * 24 * 3600
    # Months of merged PRs the JIT risk model's fit reads.
    code_jit_risk_window_months: int = 12
    # Days after which a fit is served as `scored_stale` / `fit_stale`.
    code_jit_risk_max_age_days: int = 183
    # --- staleness (as_of.stale) ---
    # as_of.stale is true when the fast tier is more than this many
    # first-parent commits behind the fetched branch tip (60 s cache).
    code_stale_after_commits: int = 5
    # as_of.stale is also true when the mirror has not fetched for this many
    # seconds (lag is counted against the local mirror). 0 = off.
    code_fetch_stale_after_seconds: int = 3600
    # A code-index tier failing this many passes in a row is a `code_tier_failing`
    # health problem (warn); fewer is a transient failure the next pass retries.
    code_tier_failing_warn_passes: Annotated[int, LIVE] = Field(default=3, ge=1)
    # A code-index tier failing for this many hours is a `code_tier_failing` health
    # problem (warn), however few passes ran in that time.
    code_tier_failing_warn_hours: Annotated[float, LIVE] = Field(default=3.0, gt=0)
    # A `code_tier_failing` health problem is an error when the failing tier is also
    # this many commits behind the fetched tip; the fetch tier, whose lag is unknown,
    # stays a warn.
    code_tier_failing_error_lag_commits: Annotated[int, LIVE] = Field(default=100, ge=1)
    # --- code.callers ---
    # code.callers/callees: a bare name with more distinct definitions than
    # this returns `ambiguous` + candidates instead of walking them all.
    code_callers_max_distinct_seeds: int = 5
    # The floor below which a declined site code.callers / code.callees return
    # is counted, not returned; a request may pass `candidate_min_confidence`.
    code_callers_candidate_min_confidence: float = 0.2
    # --- ingest pass budget ---
    # Commits past the watermark one pass reads; later ones wait for the next pass.
    code_ingest_max_commits_per_pass: int = 20
    # Prior ingest cost per changed file (seconds), refined by observation. A
    # commit predicted to overrun the pass deadline is not started unless it
    # is the first of its pass.
    code_ingest_seconds_per_file: float = 2.5
    # Changed files indexed per commit; past it the rest are skipped with a warning
    # and heal on the next backfill.
    code_ingest_max_files_per_commit: int = 500
    # CPU seconds a tree-sitter parse may take, a tenth of them at a stretch between reads or
    # after the last; a PR overlay waits up to this long past its window.
    code_parse_timeout_s: Annotated[float, LIVE] = Field(
        default=3.0, gt=0, le=3600, allow_inf_nan=False
    )
    # Address space (MB) one tree-sitter parse may take; one runs at a time per server process,
    # which holds up to this plus about 170 MB for it. Past it the file is chunks without symbols.
    code_parse_memory_mb: Annotated[int, LIVE] = Field(default=256, ge=128, le=65536)
    # The ingest pass's own deadline (seconds), kept at the supervisor's cap;
    # `code_ingest_pass_budget_fraction` keeps a pass under it.
    code_ingest_max_pass_seconds: int = 900
    # Share of the commit phase one oversized commit may take per pass while
    # other entries wait (it is sliced across passes).
    code_ingest_slice_share: float = Field(default=0.5, ge=0.05, le=1.0)
    # Fraction of the deadline after which the pass stops STARTING units,
    # finishes the in-flight round, saves cursors and returns `partial: true`.
    code_ingest_pass_budget_fraction: float = 0.75
    # Share of the ingest pass budget (`code_ingest_pass_budget_fraction` of the
    # deadline) the commit phase leaves to the walk (reconcile heal,
    # extractor re-chunk). 0 = commits may take it all.
    code_ingest_walk_budget_share: float = 0.3
    # Files per round in the walk, the bootstrap slice and a commit's file
    # list; a round prefetches its per-file resolution reads in two
    # statements. 0 = per-file reads.
    code_ingest_round_files: int = 25
    # Entries whose commits ingest side by side in the commit phase. Each
    # entry's own commits stay one at a time, oldest first (the watermark
    # contract); a lane waits on ClickHouse round trips, not on its capacity,
    # so lanes add throughput. 1 = one commit at a time across all entries.
    code_ingest_lanes: int = Field(default=1, ge=1, le=8)
    # Worker processes of a `loom code backfill` index phase that passes no
    # `--workers`. 0 = sized from the host's CPUs and free memory and the run's files.
    code_backfill_workers: int = Field(default=0, ge=0)
    # --- vector table compaction ---
    # A bulk `loom code` pass that wrote at least this many chunk rows ends by
    # compacting the prefix/twin vector tables past code_compact_min_ratio.
    # 0 = off; loom.code_chunks is compacted only by the CLI.
    code_compact_after_bulk_rows: int = 10_000
    # Copies per key (active rows / distinct keys) at which a code vector table
    # is OPTIMIZE ... FINAL'd.
    code_compact_min_ratio: float = Field(default=1.5, gt=0.0)
    # --- compiler-tier indexes (SCIP) ---
    # SCIP delta apply (compiler-grade tier uploaded via code.scip_ingest).
    code_scip_apply_enabled: bool = False
    # Seconds between SCIP apply passes.
    code_scip_apply_interval_seconds: int = 60
    # Max bytes of one code.scip_ingest payload part; a larger part is refused.
    code_scip_max_part_bytes: int = 8 * 1024 * 1024
    # Max `total_parts` of one code.scip_ingest upload; more is refused.
    code_scip_max_parts: int = 512
    # C++ compiler-tier per-merge deltas: scip-clang over changed TUs when
    # git_head outruns scip_commit. Needs the configured checkout and a
    # scip-clang binary; CPU-heavy in bursts.
    code_scip_delta_enabled: bool = True
    # Seconds between C++ delta passes.
    code_scip_delta_interval_seconds: int = 300
    # The scalar entry's working tree the compiler tiers index; other entries default to a
    # sibling named after their namespace, and an entry's `scip_checkout_dir` wins.
    code_scip_checkout_dir: str = "var/code_repos/checkout"
    # The scip-clang binary: a name looked up on PATH, or a path. The image
    # carries it on amd64 only (upstream builds no arm64 Linux binary).
    code_scip_clang_path: str = "scip-clang"
    # scip-clang's parallel jobs in a delta or full run; 0 = half the CPUs the
    # host shows (a container sees the node's). Each job holds a translation
    # unit's AST: a few GiB for a large C++ tree.
    code_scip_clang_jobs: int = 0
    # Where the C++ harness writes its index and delta (several GB for a full
    # run of a large tree); "" = the system temp dir.
    code_scip_work_dir: str = ""
    # GiB a code-index job leaves free on the filesystems it writes: the C/C++ full
    # index stops at or below it. Positive; sampled, not reserved.
    code_min_free_disk_gb: Annotated[float, LIVE] = Field(default=5.0, gt=0, allow_inf_nan=False)
    # Seconds between free-space samples of the code_min_free_disk_gb reserve while a
    # job runs, 0.05 to 60; a longer period lets a fast writer pass the reserve between
    # two samples.
    code_disk_check_interval_s: Annotated[float, LIVE] = Field(default=0.5, ge=0.05, le=60)
    # Max translation units one delta indexes; past it only the changed `.cpp` files are
    # indexed and the header fan-out heals on the next full run.
    code_scip_delta_max_tus: int = 200
    # Seconds the C++ delta harness may run before it is killed.
    code_scip_delta_timeout_seconds: int = 3600
    # Largest compiler-tier delta file the server reads, in MiB; a larger one fails the
    # entry's pass. It bounds the work of an entry's pass and the path text kept
    # (code-index-operations.md).
    code_scip_delta_file_max_mb: Annotated[int, LIVE] = Field(default=180, ge=1)
    # Most `{`, `[` and `,` bytes a compiler-tier delta may hold, counted before it is
    # parsed; more fails the entry's pass (sizing: code-index-operations.md).
    code_scip_delta_max_nodes: Annotated[int, LIVE] = Field(default=6_000_000, ge=1)
    # Most `{`, `[` and `,` bytes one apply round of a compiler-tier delta parses: its
    # memory bound; one value over it fails the pass (code-index-operations.md).
    code_scip_delta_round_max_nodes: Annotated[int, LIVE] = Field(default=3_000_000, ge=1)
    # True fails the compiler-tier pass on a document that fails to parse or convert;
    # false skips and logs it, and its file's compiler rows stay, marked stale. Either
    # way a document whose path is not UTF-8 is dropped with a warning.
    code_scip_stop_on_failed_document: bool = False
    # C++ full re-index: seeds an entry the delta has no watermark for, and
    # re-indexes each entry every `code_scip_full_every_hours` (heals deltas
    # that hit the TU cap). One entry per pass, under its entry lock.
    code_scip_full_enabled: bool = True
    # Seconds between the C++ full re-index's checks for an entry that is due.
    code_scip_full_interval_seconds: int = 900
    # Hours between full re-indexes of one entry.
    code_scip_full_every_hours: int = 168
    # Seconds the full re-index harness (CMake configure, scip-clang, convert)
    # may run; the checkout move and the apply get 6 h more in the pass deadline.
    code_scip_full_timeout_seconds: int = 8 * 3600
    # SQL <-> C++ crossref (code_test_map from registrations and test queries)
    # for each C++ entry whose git_head moved since its last run.
    code_crossref_enabled: bool = True
    # Seconds between crossref passes.
    code_crossref_interval_seconds: int = 1800
    # Directory of the per-entry lock files the C/C++ code_scip_full and
    # code_scip_delta passes on this host take (`scip.<org>.<namespace>.lock`): a
    # full re-index and a delta never work on one entry at once; different
    # entries run side by side.
    # `loom code entry-lock` takes the same lock.
    code_scip_lock_dir: str = "var/cron/locks"
    # Seconds a compiler-tier pass (the four delta tiers and the C/C++ full re-index)
    # waits, instead of its interval, after it ended before an entry whose last run
    # would not fit the time the pass had left; the next pass starts at that entry
    # (1 to 300).
    code_tier_behind_interval_seconds: int = Field(default=5, ge=1, le=300)
    # Postgres mode, with workers pods: seconds a workers pod stays a member of the code
    # entry shards after its last presence renewal, longer than a restart, so a restart
    # moves no entry; a pod gone longer owns nothing and its entries move to the others,
    # and a pod removes a mirror it has neither kept nor run for this long (60 to 3600).
    code_shard_grace_s: int = Field(default=600, ge=60, le=3600)
    # Postgres mode, with workers pods: seconds after the first workers pod of a cell with
    # no shard member joins (a stop longer than code_shard_grace_s, a restore, a scale from
    # zero) during which the pods starting with it join before their mirror warm-up and
    # wait, running no entry, so each clones only its share; set it above the pods' start
    # spread (scheduling, image pulls, added nodes). A pod starting later warms up first.
    # 0 = every pod warms up before it joins, as a single workers pod should; the chart sets
    # 0 with workers.replicaCount 1 (0 to 3600).
    code_shard_forming_s: int = Field(default=300, ge=0, le=3600)
    # TypeScript compiler-tier deltas: scip-typescript over an entry with
    # `scip_producer` "typescript" when git_head outruns scip_commit_ts. The
    # worker prepares dependencies with lifecycle scripts disabled; needs Node
    # 22+ and the toolchain from scripts/install-code-toolchains.sh (in the image).
    code_scip_ts_delta_enabled: bool = True
    # Seconds between TypeScript delta passes.
    code_scip_ts_delta_interval_seconds: int = 600
    # The scip-typescript binary: a name looked up on PATH, or a path.
    code_scip_typescript_path: str = "scip-typescript"
    # Seconds the TypeScript delta harness may run before it is killed.
    code_scip_ts_delta_timeout_seconds: int = 3600
    # Rewrite consumers' tsconfig `paths` from workspace `exports` before
    # indexing an unbuilt checkout; off for a built checkout.
    code_scip_ts_paths: bool = True
    # Node heap size (MiB) given to scip-typescript.
    code_scip_ts_node_heap_mb: int = 8192
    # Python compiler-tier deltas: scip-python over an entry with
    # `scip_producer` "python", over the files the window touched (a first run
    # indexes the tree). Needs node and scip-python.
    code_scip_py_delta_enabled: bool = True
    # Seconds between Python delta passes.
    code_scip_py_delta_interval_seconds: int = 600
    # The scip-python binary: a name looked up on PATH, or a path.
    code_scip_python_path: str = "scip-python"
    # Seconds the Python delta harness may run before it is killed.
    code_scip_py_delta_timeout_seconds: int = 3600
    # Node heap size (MiB) given to scip-python; Pyright dies silently at 8 GB.
    code_scip_py_heap_mb: int = 16384
    # Go compiler-tier deltas: scip-go per touched module of an entry with
    # `scip_producer` "go". Needs the Go toolchain and scip-go
    # (`go install github.com/scip-code/scip-go/cmd/scip-go@v0.2.7`, the image's version).
    code_scip_go_delta_enabled: bool = True
    # Seconds between Go delta passes.
    code_scip_go_delta_interval_seconds: int = 900
    # The scip-go binary, looked up on PATH or in `code_scip_go_bin_dir`.
    code_scip_go_path: str = "scip-go"
    # Directory holding `go` and scip-go when they are not on PATH; empty = PATH only.
    code_scip_go_bin_dir: str = ""
    # Seconds the Go delta harness may run before it is killed; also the
    # pass deadline.
    code_scip_go_delta_timeout_seconds: int = 7200
    # Go modules the delta harness builds in parallel (about 4 GB of memory each).
    code_scip_go_jobs: int = 2
    # Root of the Go module caches kept across passes: one per entry beneath it
    # (<root>/<org>/<namespace>), never shared between repositories.
    code_scip_go_modcache: str = "var/gocache"
    # GOPRIVATE and GONOSUMDB for the Go delta harness: module paths fetched directly,
    # without the proxy or checksum database (a vanity import host). Empty = none.
    code_scip_go_private: str = ""

    # --- PR history ---
    # Merged-PR history sync (GitHub REST, or the REST API of a Forgejo host;
    # cursor-resumable).
    code_pr_history_enabled: bool = False
    # Seconds between PR-history sync passes.
    code_pr_history_interval_seconds: int = 900

    # --- the set-wide backport report ----------------------------------------
    # Nightly pass: runs `code.backport_gap(exact, history)` for every trunk PR of the
    # last `code_backport_gaps_days` labelled for backport and writes one row per
    # release branch into loom.code_backport_gaps. Paced one fix per
    # `code_backport_gaps_pace_s`, at most `code_backport_gaps_prs_per_pass` a night,
    # stalest first, stopping at `code_backport_gaps_budget_s`; settled fixes are
    # skipped. Off = nothing written; the read op serves the table.
    code_backport_gaps_enabled: bool = True
    # Seconds between backport-gaps passes; the read op reports the table stale past
    # twice this.
    code_backport_gaps_interval_seconds: float = 86400.0
    # Days back of backport-labelled trunk PRs a backport-gaps pass considers.
    code_backport_gaps_days: int = 90
    # Max fixes a backport-gaps pass checks, stalest first.
    code_backport_gaps_prs_per_pass: int = 300
    # Seconds a backport-gaps pass pauses between two fixes.
    code_backport_gaps_pace_s: float = 1.0
    # Seconds after which a backport-gaps pass stops starting fixes.
    code_backport_gaps_budget_s: float = 1800.0
    # A backport-gaps pass's hard deadline (seconds) under the worker supervisor.
    code_backport_gaps_max_pass_seconds: float = 3600.0
    # --- coverage watches -----------------------------------------------------
    # Coverage watches: post one code.coverage.ready event on the watcher's task
    # inbox once every index tier covers a watched commit. A pass with no
    # pending watch is one read of an empty table.
    code_coverage_notify_enabled: bool = True
    # Seconds between coverage-notify passes while watches are pending.
    code_coverage_notify_interval_seconds: int = 60
    # Seconds between coverage-notify passes that found no pending watch.
    code_coverage_notify_idle_interval_seconds: int = 120
    # --- bisect ---------------------------------------------------------------
    # Days of the repo's own PR history bisect reads back from the window's
    # end when there is no tracker (or no changed files) and no `after`.
    code_bisect_history_days: int = Field(90, ge=1, le=3650)
    # Minor releases searched below the failing one when the report names no
    # clean one.
    code_bisect_lookback_minors: int = Field(6, ge=1, le=24)
    # Merge-time window (days) for a report naming no release.
    code_bisect_window_days: int = Field(90, ge=7, le=730)
    # The rerank's wall budget (seconds); a timeout keeps the fused order.
    code_bisect_rerank_timeout_s: float = Field(6.0, ge=1.0, le=30.0)
    # The wide read's merge-time window (days) with no release named.
    code_bisect_wide_days: int = Field(180, ge=30, le=730)
    # The dupcheck's budget inside a bisect, from the call's
    # start; it runs beside the resolve, the scan and the fusion reads and is
    # awaited only before the ranking stages. Past it the bisect answers
    # without it (`dupcheck_fix.status: timeout`).
    code_bisect_dupcheck_timeout_s: float = Field(4.0, ge=0.5, le=30.0)
    # --- PR review comments ---------------------------------------------------
    # Also fetch each merged PR's inline review comments into
    # loom.code_pr_reviews (one request per PR; skipped without a GitHub token).
    code_pr_reviews_enabled: bool = True
    # --- GitHub issues and PRs mirror -----------------------------------------
    # Keep loom.code_gh_items current: every issue and PR updated since the
    # last pass via /issues; the first pass reaches back backfill_days.
    # Skipped anonymously.
    code_gh_items_enabled: bool = True
    # Days back the first mirror pass (and `loom code` with no start date) reads.
    code_gh_items_backfill_days: int = 730
    # --- code.pr_check -------------------------------------------------------
    # Verdict: `duplicate_of` when a candidate's heuristic score reaches the
    # duplicate line (a closed-unmerged PR caps at related), `related` at the
    # related line, else `none`. A title alone never reaches duplicate.
    code_pr_check_duplicate_threshold: float = 0.55
    # Score at or above which a candidate is `related`.
    code_pr_check_related_threshold: float = 0.2
    # Days back code.pr_check reads merged PRs; older ones do not vote as duplicates.
    code_pr_check_merged_days: int = 365
    # Days back code.pr_check reads PRs closed without a merge.
    code_pr_check_closed_days: int = 180
    # Files above which a code.pr_check candidate is a mass change, whose files do not
    # vote.
    code_pr_check_mass_files: int = 200
    # --- merged-PR backfill ---------------------------------------------------
    # Months of merged-PR history the code_pr_history worker and `loom code backfill-prs`
    # read back to; matches the churn window in code/app/risk.py.
    code_pr_backfill_months: int = 12
    # Merged PRs an hour the code_pr_history worker walks back through for GitHub entries
    # (two or three requests each); 0 leaves the window to `loom code backfill-prs`.
    code_pr_backfill_prs_per_hour: int = Field(default=800, ge=0)
    # --- embedding recovery ---------------------------------------------------
    # Embedding recovery for code_chunks/code_summaries stubs (dim=0).
    code_embed_recovery_enabled: bool = False
    # Seconds between recovery passes while stubs are pending.
    code_embed_recovery_interval_seconds: int = 30
    # Sleep after a code embed-recovery pass that found no pending stub;
    # `code_embed_recovery_interval_seconds` resumes once a pass writes a row.
    code_embed_recovery_idle_interval_seconds: int = 120
    # The pending scan reads above a version watermark; once per this many
    # seconds it scans from version 0 to catch late rows. 0 = always from 0.
    # Also the longest an org whose key the provider refused (401, Gemini's 400 for a
    # bad key) waits before it is asked again (its default when this is 0).
    code_embed_recovery_full_scan_seconds: int = 1800
    # Embed attempts per stub before it is poisoned (`embed_failed_at` set) and skipped.
    code_embed_max_attempts: int = 8
    # Stub keys the recovery scan takes per repo per pass (also texts per
    # embed call); raise it to onboard large repositories faster.
    code_embed_recovery_batch: int = 100
    # Share of embeddable chunks that must carry a vector before a repo is
    # `ready`; below it code.search says "lexical only". Poisoned rows count
    # against it; rows unembedded by design (reference fixtures, `code_embed_exclude`) do not.
    code_ready_embed_coverage: float = 0.95
    # --- ingest limits and denylist -------------------------------------------
    # Files above this size are recorded (index_error) and not chunked, and an open PR's
    # overlay does not parse them. 0 = no cap.
    code_ingest_max_file_bytes: int = 1_000_000
    # True applies the built-in generated, minified and vendored ingest rules
    # (code/app/index/denylist.py), which match 0.19% of rows. The `exclude` globs
    # (CSV here, a list per repo entry) and the repo-local ignore file are always
    # honoured.
    code_ingest_denylist_builtin: bool = False
    # CSV of path globs never indexed (the scalar entry's `exclude`).
    code_ingest_exclude: str = ""
    # CSV of path globs indexed but never described or embedded (the scalar entry's
    # `embed_exclude`; not self-service entries); chunks already written keep their state.
    code_embed_exclude: str = ""
    # Name of the repo-local ignore file whose patterns are never indexed.
    code_ingest_ignore_file: str = ".loomignore"
    # --- reconciliation and re-chunking ---------------------------------------
    # Content-based reconciliation (code/app/index/reconcile.py): each
    # interval, compare every path's chunk commit with the branch head and
    # re-ingest up to `code_reconcile_heal_per_pass` stale paths.
    code_reconcile_enabled: bool = True
    # Seconds between reconciliation runs per namespace, and between the retirement scans
    # of the paths an entry's rules refuse, which run with reconciliation on or off.
    code_reconcile_interval_seconds: int = 3600
    # Stale paths re-ingested per run; also the rows a retirement scan reads a page and the
    # refused paths one ingest pass retires, with reconciliation on or off.
    code_reconcile_heal_per_pass: int = 200
    # Share of `code_reconcile_heal_per_pass` a run keeps for its heal while paths are stale,
    # missing or gone, up to the count owed; the queued dependents drain takes the rest.
    # 0 = the drain may take the whole budget.
    code_reconcile_heal_reserve_share: float = Field(default=0.5, ge=0.0, le=1.0)
    # Max distinct chunk commits a run compares; past it the stale set is a floor
    # (`truncated`).
    code_reconcile_max_commits: int = 1000
    # When the recorded parser/chunker/grammar stamp differs from the running
    # process, re-chunk the namespace in paced batches per ingest pass. A first
    # observation is recorded, never acted on.
    code_extractor_rechunk_enabled: bool = True
    # Live paths re-chunked per ingest pass while the stamp differs.
    code_extractor_rechunk_per_pass: int = 200
    # Files a re-chunk re-derives at once. A re-derive is mostly CPU work in one
    # interpreter, so raising this barely shortens a heal (32 at once healed at
    # about the rate 4 does) and adds that much concurrent load on the cluster.
    code_extractor_rechunk_concurrency: int = 4
    # --- document anchors (the code_doc_anchors worker) -----------------------
    # Follow the code that documents' anchors name and mark the sections it changed. Off
    # stops both anchor passes; document writes still close and open the marks they cause.
    code_doc_anchors_enabled: bool = True
    # Seconds between anchor passes (the follow pass and, separately, the reconcile pass).
    code_doc_anchors_interval_seconds: int = 60
    # Seconds a follow pass may run: following every repository with a new commit or new
    # anchors, then their owed baselines and catch-up.
    code_doc_anchors_max_pass_seconds: float = Field(default=120.0, gt=0)
    # Repositories the follow pass checks at once in the process that runs it (in Postgres
    # mode, each workers pod over the repositories it owns); raise it when workers.status
    # shows repositories trailing for lack of time.
    code_doc_anchors_follow_concurrency: int = Field(default=4, ge=1, le=32)
    # Documents the reconcile pass re-parses at once (index reads overlap; parsing shares
    # one core with the follow pass).
    code_doc_anchors_reconcile_concurrency: int = Field(default=8, ge=1, le=32)
    # Documents one reconcile page reads (re-parsing only those whose parse is behind).
    code_doc_anchors_reconcile_batch: int = Field(default=2000, ge=100, le=20000)
    # Seconds an org's reconcile rests after a full cycle that re-parsed nothing; a
    # crash-repair probe still runs every 10 minutes while it rests.
    code_doc_anchors_reconcile_cycle_seconds: int = Field(default=21600, ge=600, le=604800)
    # --- dependents, closure repair and call guards ---------------------------
    # After a commit, re-extract edges only on untouched files whose call
    # sites or edges reference symbols it added, removed or tombstoned (or,
    # opt-in, that include a touched header). Capped per commit; overflow
    # drains through reconcile. A replay closed every gap at 20% of the ingest
    # wall.
    code_ingest_dependents_enabled: bool = True
    # Dependent files re-extracted per commit; the overflow queues for reconcile.
    code_ingest_dependents_max_files: int = 200
    # Dependents re-extracted at once; the batch is bound by ClickHouse read
    # throughput, so more is not faster.
    code_ingest_dependents_concurrency: int = Field(default=4, ge=1, le=64)
    # Size cap of the dependents re-extraction overflow queue; paths past it are dropped
    # and counted.
    code_ingest_dependents_pending_max: int = 5000
    # Closure repair: a bare function name the commit added with exactly ONE
    # live definition repo-wide binds its `unresolved` sites at 0.6 without
    # re-parsing; several definitions leave them declined. Capped per commit.
    code_closure_repair_enabled: bool = True
    # Added and removed names per commit closure repair considers; the rest are skipped.
    code_closure_repair_max_names: int = 500
    # Unresolved call sites closure repair reads per commit for the names it binds.
    code_closure_repair_max_sites: int = 2000
    # --- graph and symbol statistics ------------------------------------------
    # Weekly graph statistics: PageRank, degrees, test_map rebuild.
    code_graph_stats_enabled: bool = False
    # Seconds between graph-statistics passes.
    code_graph_stats_interval_seconds: int = 7 * 24 * 3600
    # A graph-statistics pass's deadline (seconds); a pass past it is cancelled and
    # counted a failure.
    code_graph_stats_max_pass_seconds: int = 3600
    # Seconds from the start of a graph-statistics pass during which its unit-risk
    # leg may schedule rounds; past it the pass succeeds with `unit_risk_partial: true` and the
    # next resumes. Must stay under `code_graph_stats_max_pass_seconds`.
    code_graph_stats_unit_risk_budget_s: int = 2400
    # Fan-in at or above which the `uses` block says `skipped: hub` instead of
    # listing sites, and a review brief marks a touched function `hub` and reads its
    # history after the others'. 0 = never.
    code_symbol_uses_hub_fan_in: int = 200
    # --- summary cards --------------------------------------------------------
    # Weekly LLM file/module summary cards (inputs_hash-gated).
    code_summary_enabled: bool = False
    # Seconds between card passes.
    code_summary_interval_seconds: int = 7 * 24 * 3600
    # Cards written per pass across every repository, shared out evenly (a
    # share one repository does not use rolls to the next).
    code_summary_max_scopes_per_pass: int = 200
    # Cards in flight per pass; 1 = sequential.
    code_summary_concurrency: int = 1
    # Days of merged PRs the summary cards' churn order counts: a bounded card pass
    # considers files by merged-PR count per path over these days (source tree), then
    # by include-graph rank.
    code_summary_churn_days: int = 365
    # CSV path prefixes the summary cards' churn order may propose; empty = any.
    code_summary_churn_prefixes: str = ""
    # CSV of path prefixes the summary cards' churn order never proposes, at any depth
    # (vendored trees).
    code_summary_churn_exclude: str = ""
    # CSV of summary models whose cards are rewritten when code_summary_model
    # differs, even for an unchanged file. Empty = an unchanged file keeps its
    # card.
    code_summary_upgrade_from_models: str = ""
    # --- chunking and language lanes ------------------------------------------
    # Chunking: whole AST units; functions larger than this split at top-level
    # statement boundaries, each piece re-prefixed with the signature header.
    code_chunk_max_chars: int = 6000
    # SQL tests as statement records: one `statement` symbol per record,
    # chunks packed by whole statements, facet rows in loom.code_test_facets.
    # Off = line-window chunks for `.sql`. Existing namespaces need `loom code
    # backfill --paths-file` (outside the extractor stamp).
    code_sql_statement_records: bool = False
    # Statement packing target (chars); a larger single statement splits at
    # lines at `code_chunk_max_chars`.
    code_sql_chunk_target_chars: int = Field(default=2000, ge=1)
    # SQL a Python file runs (database-client call arguments and SQL-looking
    # literals) becomes `statement` symbols, facets (confidence 0.7 with a
    # format hole) and table edges. Off = functions only. Needs a
    # `--paths-file` backfill of the Python tree.
    code_py_sql_islands: bool = False
    # Column-level SQL lineage: `<table>.<column>` symbols, `column_read` /
    # `column_write` facets and statement → column edges, for `.sql` and
    # Python SQL islands. Off = table-level lineage. Needs a
    # `--paths-file` backfill.
    code_sql_column_lineage: bool = False
    # A shell test's SQL strings (`$CLICKHOUSE_CLIENT -q`, heredocs, `echo |`)
    # become `statement` symbols with facets; leftover chunks coalesce up to
    # `code_shell_chunk_target_chars`, never across a function. Needs a `--paths-file`
    # backfill.
    code_shell_islands: bool = False
    # Leftover coalescing target in chars for shell files.
    code_shell_chunk_target_chars: int = Field(default=2000, ge=1)
    # Shell inside CI/build files (Actions `run:`, GitLab `script:`,
    # Dockerfile `RUN`, Makefile recipes, Jenkinsfile `sh`) is parsed for
    # facets, script `includes` edges and SQL; jobs, targets and stages become
    # symbols, and extensionless Dockerfile / Makefile / Jenkinsfile index as
    # config. Needs a `--paths-file` backfill.
    code_host_islands: bool = False
    # --- chunk descriptions and ingest rounds ---------------------------------
    # Contextual-embedding one-liner per chunk, inline on the per-merge path;
    # falls back to structural-only on any LLM failure.
    code_context_description_enabled: bool = True
    # Shape of the embedded chunk description: `oneliner` (what the code does)
    # or `questions` (file card + chunk → what it does and the questions it
    # answers). Changing it re-texts new rows only.
    code_context_description_prompt: Literal["oneliner", "questions"] = "oneliner"
    # A file's chunk descriptions in flight at once; 1 = serial.
    code_describe_concurrency: int = Field(default=8, ge=1, le=64)
    # Model calls one round runs at once.
    code_ingest_round_model_concurrency: int = Field(default=16, ge=1, le=128)
    # Buffered rows at which an ingest round writes a table early. A round writes one
    # INSERT per table, flushed when a read could see the rows, at this row count, or
    # at round end. Also the most vectors a backfill round reads at once from the
    # namespace it copies them from; a round with more reads them per file.
    code_ingest_round_write_rows: int = Field(default=2000, ge=1, le=100_000)
    # --- bot authors -----------------------------------------------------------
    # Comma-separated GitHub logins of autonomous agents that author pull requests
    # or issues in the indexed repositories, beyond the generic bots (dependabot,
    # github-actions, …). They are never suggested as owners, their names are not
    # tracker entities, and bisect ignores the lines they sign.
    code_bot_authors: str = ""
    # --- search ranking, legs and caches (code.search) ------------------------
    # Fire-and-forget code_search_trace/code_search_outcome telemetry.
    code_trace_log_enabled: bool = True
    # Post-fusion rank priors in code.search (path-noise penalty, query↔path
    # stem affinity, file coherence), applied after RRF and before the outcome
    # boost. Kill switch.
    code_fusion_signals: bool = True
    # Long-question trim: past this many lexemes the question is treated as an
    # issue body (template headings stripped, the rarest 32 tokens gate, the
    # first 512 cleaned words embed, a test or documentation word asks for
    # tests or docs only among the first 16 lexemes, the functions_first kind
    # prior ranks functions first, and a name that a report with a pasted block
    # writes without an owner places no class, struct or Java record and no
    # member function named after one). Under the cap nothing changes. 0 = off.
    code_search_query_max_tokens: int = 48
    # Search an issue body (a question past code_search_query_max_tokens) by its
    # prose, without the code blocks, indented code and form lines it pastes, when
    # the prose is itself past that cap and asks for tests and documentation as
    # the question does. The definitions the body names are read from all of it
    # either way. false = the body is searched as sent.
    code_search_report_prose: bool = False
    # Per-file saturation: the 2nd, 3rd... unit from one path is multiplied by
    # decay^excess before the cut; a file's best unit never decays. 0 = off.
    # Skipped under path_prefix, symbol routes and test intent.
    code_search_file_saturation: float = 0.5
    # CSV of vector-model specs a request may name as `vector_model` (e.g.
    # "prefix:512:text-embedding-3-large"); only the vector leg switches. Empty = the
    # override is refused.
    code_search_vector_models: str = ""
    # JSON {label: {"table": "loom.x", "dim": 256}}: where a label's chunk
    # rows live (the coded vector column is fixed-width).
    # Absent label = loom.code_chunks. Inserts and the vector leg route by it.
    code_vector_tables: Annotated[str, JsonObject] = ""
    # With a vector_model set and this > 0, the second model's top-N ids are
    # rescored by exact cosine on the served vectors. 0 = its own distances
    # rank. Per-request CodeSearchInput.vector_shortlist.
    code_search_vector_shortlist: int = 0
    # Over-fetch multiplier of the file-card leg's codes shortlist once
    # loom.code_summaries carries the codec.
    code_search_cards_fetch_multiplier: float = 10.0
    # Default vector-leg shortlist label (`prefix:<dim>:<served model>`, listed
    # in code_search_vector_models and code_vector_tables), rescored by the
    # served vectors. Needs code_search_vector_shortlist > 0; an empty
    # shortlist falls back to the full scan. Empty = off.
    code_search_vector_model_default: str = ""
    # Per-result risk annotations (churn/amp/tested) and one-hop callee
    # context on code.search results; reserves part of the token budget.
    # Kill switch.
    code_risk_annotations: bool = True
    # Age (seconds) past which a risk row is stale and annotated live; must
    # exceed the weekly pass interval.
    code_unit_risk_max_age_s: int = 10 * 24 * 3600
    # code.search `bodies` when the request omits it: "auto" fills bodies into
    # the budget; "none" serves handles only.
    code_search_bodies_default: Literal["auto", "none"] = "auto"
    # code.search response budget in tokens when the request omits token_budget;
    # 0 = unlimited. An explicit request budget overrides this default.
    code_search_token_budget: int = Field(default=0, ge=0)
    # Token target for MCP search places when the request omits token_budget.
    # A lone place or cursor page can exceed it. 0 = unlimited.
    code_search_places_token_budget: int = Field(default=600, ge=0)
    # Maximum lines in the full body of the leading search place.
    # 0 = omit the full body.
    code_search_places_source_max_lines: int = Field(default=30, ge=0)
    # Maximum distinct query words used to select matching lines in search places.
    code_search_places_query_max_words: int = Field(default=32, ge=1)
    # Memoise served code.search responses per (org, namespace, request shape)
    # in loom.code_search_memo and replay within the TTL (route "+memo");
    # `fresh=true` bypasses it.
    code_search_memo_enabled: bool = True
    # Seconds a memoised response, and a cursor's stored pool, stay replayable.
    code_search_memo_ttl_s: int = Field(default=1800, ge=1)
    # Max bytes of a response the memo stores, and of a per-commit payload
    # loom.code_commit_cache stores; a larger one is not stored there (a per-commit
    # payload stays in the process cache). 0 = no cap.
    code_search_memo_max_payload_bytes: int = 200_000
    # Seconds the BM25 corpus statistics (term df, chunk count, mean length)
    # are cached per process; 0 = no cache. Bounded by
    # `code_corpus_stats_max_terms`, least recently read out.
    code_corpus_stats_ttl_s: int = 300
    # Max terms whose df the per-process cache holds, at least 1; the least recently read
    # goes first.
    code_corpus_stats_max_terms: int = Field(default=50_000, ge=1)
    # A computed code.search / code.grep stores its ranked pool (no bodies)
    # in loom.code_search_memo and issues `next_cursor`; the next page is a
    # point read. The pool size is `code_search_cursor_pool`.
    code_search_cursor_enabled: bool = True
    # Units kept in a cursor's ranked pool; capped at 200.
    code_search_cursor_pool: int = Field(default=100, ge=1)
    # Wall deadline (ms) of a search or presence check over several namespaces, the wait
    # for a turn included, or the request's `deadline_ms` when that is shorter; a late
    # namespace is named in `fanout.dropped` (search) or answers `unknown` with reason
    # `deadline` (presence).
    code_search_fanout_timeout_ms: int = 3000
    # Max namespaces a `namespaces` list may name, and how many namespaces one request
    # reads at once (a repository group's up to 16 members take turns); can only lower
    # the wire cap of 8.
    code_search_fanout_max_namespaces: int = 8
    # A `pattern` admitting more files than this is refused with
    # `pattern_too_broad` and the count (1,500 = 5% of a large namespace's files).
    code_search_pattern_max_files: int = 1500
    # The card leg: file cards are searched by cosine and the top files' chunks
    # join fusion as a capped RRF list (the history leg's shape). No per-request
    # override.
    code_search_card_leg: bool = False
    # Files the card leg votes for.
    code_search_card_leg_files: int = 15
    # Skeleton chunks per voted file (the history leg's shape).
    code_search_card_leg_units_per_file: int = 2
    # What a voted file contributes: `skeleton` (its class skeletons) or
    # `best_chunk` (its source chunks nearest the query by exact cosine).
    code_search_card_leg_mode: Annotated[Literal["skeleton", "best_chunk"], CaseFolded] = "skeleton"
    # Max share of the best two-leg RRF score a card row contributes.
    code_search_card_leg_cap: float = 1.0
    # CSV of prose question kinds the card leg votes on; `any` = all.
    code_search_card_leg_kinds: str = "responsibility"
    # Reranker code.search and code.ask use when the request names none (same
    # values as the per-request `rerank`: a builtin or a name in
    # LOOM_RERANK_ENDPOINTS_JSON; rerank="none" turns it off). Empty = no default rerank.
    code_search_rerank_default: str = ""
    # Prose question kinds the default rerank applies to (`any` = all);
    # symbol-shaped or constrained searches are never default-reranked.
    code_search_rerank_kinds: str = "responsibility"
    # How many fused units the default rerank reads.
    code_search_rerank_top: int = 20
    # Characters of each candidate shown to the default rerank (path and
    # signature first, then the body head).
    code_search_rerank_excerpt_chars: int = 300
    # Fusion multiplier for settings-catalogue units (Settings.cpp and kin) on the
    # question kinds `code_search_catalogue_kinds` names; 1.0 = off.
    code_search_catalogue_penalty: float = 1.0
    # Fusion multiplier for prose files (documentation, release notes, changelogs)
    # unless the query asks for documentation or the search is constrained to paths;
    # 1.0 = off.
    code_search_prose_penalty: float = 0.25
    # Fusion multiplier for generated files (the path shapes code.symbol ranks last, such
    # as `*.pb.go`, `*_pb2.py` and `generated/`, plus code_search_generated_globs) unless
    # the search is constrained to paths or is a symbol lookup; 1.0 = off.
    code_search_generated_penalty: float = Field(default=1.0, ge=0.0, le=1.0)
    # CSV of rg-style globs (`clients/**`, `**/openapi.json`) naming more generated files
    # for code_search_generated_penalty; a comma inside `{...}` stays in its glob
    # (`clients/{web,mobile}/api.py`); empty = the built-in path shapes only.
    code_search_generated_globs: str = ""
    # Chunk-kind ranking prior when the request names none: structural boosts the
    # kind named by the question; flat/default apply fixed tables; functions_first
    # applies flat's and ranks an issue body functions first; off disables it.
    code_search_kind_prior: Literal["off", "default", "flat", "structural", "functions_first"] = (
        "flat"
    )
    # The question kinds `code_search_catalogue_penalty` applies to.
    code_search_catalogue_kinds: str = "responsibility"
    # Cap of code.search's fan-in rank prior:
    # score *= 1 + cap * log1p(fan_in) / log1p(max fan_in in the pool);
    # skipped under test intent and on noise paths; inert without the stats.
    # 0 = off.
    code_fan_in_prior_cap: float = 0.25
    # Lexical list's RRF weight for a responsibility question (vector = 1.0).
    # 1.0 = equal weights.
    code_search_rrf_lexical_weight_responsibility: float = 1.0
    # A prose question whose nearest file card's cosine is below this
    # abstains `off_domain`; independent of the card leg. 0 = off.
    code_search_abstain_card_below: float = 0.0
    # The abstain score below which a code.search result is flagged
    # `low_calibrated_confidence` (still returned). The score is not
    # `retrieval_confidence`: it blends the top cosine, its margin over the second
    # hit, route agreement and the pool size. The deployment sets 0.30.
    code_search_abstain_confidence_below: float = 0.35
    # Probes `code.calibrate` samples from a namespace's documented functions, three embeddings
    # each (four uncached) and no LLM call; under 20 usable probes it uses the fixed corpus.
    code_calibrate_probes: int = Field(default=200, ge=20, le=1000)
    # The `retrieval_confidence` from which a code.search result reads
    # `retrieval_risk` "medium"; below it the result reads "high". In the measurement
    # behind the default about half of the prompts sent to another repository's index
    # scored under it.
    code_search_medium_risk_from: float = 0.35
    # The `retrieval_confidence` from which a code.search result reads `retrieval_risk`
    # "low": the best cosine is close to that of a confident hit. A prompt about other
    # code usually scores lower, but about one in five sent to another repository's
    # index still read low. With `LOOM_PROMPT_PACK_MIN_CONF` unset the coding-agent
    # plugins send their prompt pointers from it and, for a bug report, below it the
    # first pick of an answer the pick model words `high` or `medium`.
    code_search_low_risk_from: float = 0.70
    # The question kinds the hypothetical answer votes on.
    code_search_hyde_kinds: str = "responsibility"
    # Cap on the hypothetical-answer (HyDE) leg's candidate list, as a multiple of the
    # two-leg top (the history rule).
    code_search_hyde_cap: float = 1.0
    # Tokens the hypothetical-answer (HyDE) passage may run to.
    code_search_hyde_max_tokens: int = 220
    # Default code.search request budget (ms) when the request sets no
    # `deadline_ms`; what it cuts (late legs, rerank) makes the answer
    # `partial`. 0 = none.
    code_search_deadline_ms: int = 0
    # Ms a model-backed leg (HyDE) may run past the last plain leg before it
    # is dropped. 0 = no bound.
    code_search_llm_leg_grace_ms: int = 0
    # Default `llm_legs`: `auto` runs the configured model-backed legs; `none`
    # skips them.
    code_search_llm_legs_default: Annotated[Literal["auto", "none"], CaseFolded] = "auto"
    # Max share of the best two-leg RRF score a concept unit contributes.
    code_search_concept_expand_cap: float = 0.5
    # Identifiers + phrases code.search's concept expansion keeps from the model's answer.
    code_search_concept_expand_max_terms: int = 8
    # CSV of prose question kinds the concept leg expands; `any` = all.
    code_search_concept_expand_kinds: str = "responsibility"
    # Expansion tokens below this BM25 idf are dropped (2.0 ≈ in more than an
    # eighth of chunks).
    code_search_concept_expand_min_idf: float = 2.0
    # History leg: merged-PR text scored lexically votes for the files each PR
    # touched, as a third RRF list. "off" | "issue" (issue-shaped queries) |
    # "always".
    code_search_pr_leg: Literal["off", "issue", "always"] = "issue"
    # PRs code.search's PR leg reads per query.
    code_search_pr_leg_pool: int = 30
    # Files of the PRs code.search's PR leg reads that may vote per query.
    code_search_pr_leg_max_files: int = 10
    # Chunk units a file voted by code.search's PR leg contributes.
    code_search_pr_leg_units_per_file: int = 2
    # A namespace with fewer live voting PRs than this skips code.search's PR leg.
    code_search_pr_leg_min_prs: int = 500
    # Per-unit cap on code.search's PR leg contribution, as a fraction of the top
    # two-leg fusion score.
    code_search_pr_leg_cap: float = 0.5
    # Only files under these prefixes (CSV) receive votes from code.search's PR leg;
    # "" = every file.
    code_search_pr_leg_path_prefixes: str = ""
    # History intent: a question about a change is answered from the PR plane
    # as a `history` section. "off" | "number" (explicit issue/PR numbers,
    # point reads) | "on" (also why/when/who-changed phrasings).
    code_search_history_route: Literal["off", "number", "on"] = "number"
    # PR rows served in code.search's `history` section (no bodies; inside the token
    # budget).
    code_search_history_max_prs: int = 3
    # Max PR files of a number intent that anchor the ranking (present files
    # stay, absent ones insert at rank 1); a phrase intent never anchors.
    code_search_history_anchor_max_files: int = 5

    # --- measured coverage ---------------------------------------------------
    # Import per-test line coverage from an instrumented CI run into the test
    # map (`method='coverage'`) and the per-file executed lines
    # (`code_coverage_files`). Off by default; `loom code coverage-import`
    # runs one import by hand whatever this says.
    code_coverage_import_enabled: bool = False
    # ClickHouse HTTP endpoint holding the coverage tables
    # (`checks_coverage_lines`, `checks`); "" = no source, the import is a no-op.
    code_coverage_source_url: str = ""
    # User the coverage import signs in to the source endpoint as.
    code_coverage_source_user: str = ""
    # Password of `code_coverage_source_user`.
    code_coverage_source_password: str = ""
    # Database of the coverage source's tables.
    code_coverage_source_database: str = "default"
    # Namespaces (CSV) whose repository the source's runs cover; every other
    # namespace is skipped.
    code_coverage_namespaces: str = ""
    # The run's coverage is read in this many slices by file hash, two
    # statements per slice. One slice must fit the source server's per-query
    # memory, and a source with a per-statement-shape hourly quota (a public
    # playground allows 100) must take a whole import plus a retry: a nightly
    # run read in 16 slices is 16 statements of each shape.
    code_coverage_shards: int = Field(default=16, ge=1, le=4096)
    # A line executed by more tests than this names none of them (shared
    # plumbing every query runs); a test-map row needs a line under the cap.
    code_coverage_specific_max_tests: int = Field(default=200, ge=1)
    # Seconds one source query may take before the import stops (no rows
    # are tombstoned by an import that did not finish).
    code_coverage_source_timeout_s: float = 300.0
    # Seconds the coverage import waits to connect to the source endpoint.
    code_coverage_source_connect_timeout_s: float = Field(default=10.0, gt=0)
    # Check names (a LIKE pattern) whose runs carry per-test coverage.
    code_coverage_check_pattern: str = "%per_test_coverage%"
    # Jobs of one run start within this many hours of its newest job.
    code_coverage_run_window_hours: int = Field(default=6, ge=1)
    # Seconds between coverage import passes.
    code_coverage_import_interval_seconds: float = 86400.0
    # Seconds one coverage import pass may run before the supervisor abandons it.
    code_coverage_import_max_pass_seconds: float = 7200.0

    def code_coverage_namespace_set(self) -> frozenset[str]:
        """`code_coverage_namespaces` as a set."""
        return frozenset(n.strip() for n in self.code_coverage_namespaces.split(",") if n.strip())

    def code_bot_author_names(self) -> frozenset[str]:
        """`code_bot_authors` as a set of lower-cased logins."""
        return frozenset(a.strip().lower() for a in self.code_bot_authors.split(",") if a.strip())

    # ---- timeouts, budgets and caches ----
    # Seconds a code-table compaction waits for its OPTIMIZE to finish.
    code_compaction_timeout_s: Annotated[float, LIVE] = Field(default=900.0, gt=0)
    # Seconds one (org, namespace)'s index status serves every caller before it is
    # computed again.
    code_status_ttl_s: Annotated[float, LIVE] = Field(default=30.0, gt=0)
    # Seconds an entry's symbol statistics are cached for its status.
    code_status_symbol_stats_ttl_s: Annotated[float, LIVE] = Field(default=600.0, gt=0)
    # Seconds code.blame_range keeps a blame text, a window graph or a branch point per
    # key.
    code_blame_cache_ttl_s: Annotated[float, LIVE] = Field(default=600.0, gt=0)
    # Seconds a repository's known fork upstreams are cached.
    code_fork_upstream_cache_ttl_s: Annotated[float, LIVE] = Field(default=24 * 3600.0, gt=0)
    # Seconds the ingest keeps a sibling-text answer (a manifest, a listing, a config, a
    # barrel).
    code_ingest_sibling_text_ttl_s: Annotated[float, LIVE] = Field(default=600.0, gt=0)
    # Seconds a PR overlay (the PR's changed files over its base) is cached; one that
    # left changed files unreached is not.
    code_pr_overlay_cache_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds one PR file's parse is kept, so a push that changes one file re-parses
    # that file alone; a PR's next review follows its next push.
    code_pr_overlay_file_ttl_s: Annotated[float, LIVE] = Field(default=3600.0, gt=0)
    # Seconds after a PR overlay begins, or code.impact's parse of a diff's new side at
    # `new_side_sha`, past which it starts no parse; the files it did not reach are
    # counted in `overlay_note` (`new_side_failed` on the new side) and read by a later
    # request.
    code_pr_overlay_parse_window_s: Annotated[float, LIVE] = Field(default=10.0, gt=0)
    # Seconds code.repos keeps the worker-ledger answer every repository's status
    # shares.
    code_status_ledger_passes_ttl_s: Annotated[float, LIVE] = Field(default=15.0, gt=0)
    # Seconds a repository's recent-commits listing for code.repos is cached.
    code_status_recent_commits_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds a repository's error-code table is cached for message search.
    code_message_grep_error_codes_ttl_s: Annotated[float, LIVE] = Field(default=600.0, gt=0)
    # Seconds the fix-blame stage of code.bisect_candidates may run.
    code_bisect_fix_blame_budget_s: Annotated[float, LIVE] = Field(default=8.0, gt=0)
    # Seconds the commit-graph read of code.blame_range may run.
    code_blame_graph_timeout_s: Annotated[float, LIVE] = Field(default=5.0, gt=0)
    # Seconds one `git diff` of the introduced-by test may run.
    code_blame_introduced_diff_timeout_s: Annotated[float, LIVE] = Field(default=5.0, gt=0)
    # Most commits code.blame_range's window graph reads; a longer history is a caller
    # asking for everything, which blame cannot rank.
    code_blame_max_graph_commits: Annotated[int, LIVE] = Field(default=200000, ge=1)
    # Seconds one `git blame` of code.blame_range may run.
    code_blame_timeout_s: Annotated[float, LIVE] = Field(default=5.0, gt=0)
    # Longest wait, in seconds, before a mirror fetches again for a commit no fetch has
    # brought.
    code_bootstrap_backoff_max_s: Annotated[float, LIVE] = Field(default=3600.0, gt=0)
    # Seconds of git time code.verify_citations may spend per request.
    code_citations_git_budget_s: Annotated[float, LIVE] = Field(default=5.0, gt=0)
    # Seconds one git call of code.verify_citations may run, within its request budget.
    code_citations_git_call_timeout_s: Annotated[float, LIVE] = Field(default=3.0, gt=0)
    # Seconds the git diff behind code.conventions may run.
    code_conventions_diff_timeout_s: Annotated[float, LIVE] = Field(default=25.0, gt=0)
    # Files a `diff` code.edit_context takes, and the definitions and the runs in no
    # definition it answers per call; 8 to 64, the most the `diff_batch` budget prices.
    code_edit_context_diff_reads: Annotated[int, LIVE] = Field(default=64, ge=8, le=64)
    # Seconds a repository job's egress tunnel waits to connect to its upstream host.
    code_egress_connect_timeout_s: Annotated[float, LIVE] = Field(default=15.0, gt=0)
    # Seconds one enrichment of a code result may take before it is left empty. A code.grep
    # that reads lessons holds it back from its `lead` budget (1 s, scaled by
    # LOOM_LATENCY_BUDGET_MULTIPLIER and overrides), so a value near that serves such a call
    # no `lead` block.
    code_enrich_timeout_s: Annotated[float, LIVE] = Field(default=0.5, gt=0)
    # Incoming call sites read before ranking usage examples. The coverage lookup
    # accepts up to 50 paths.
    code_enrich_example_candidate_limit: int = Field(default=50, ge=1, le=50)
    # Indirect test callers ranked as backups. The edge query reads up to twice
    # this many call sites, within its 60-site work limit.
    code_enrich_indirect_test_caller_limit: int = Field(default=30, ge=1, le=30)
    # A full pass waits this long for a delta on its entry (past any delta's harness
    # timeout).
    code_entry_lock_wait_s: Annotated[float, LIVE] = Field(default=4 * 3600.0, gt=0)
    # Seconds a failed fork-upstream lookup is remembered as "not a known fork".
    code_fork_upstream_miss_ttl_s: Annotated[float, LIVE] = Field(default=600.0, gt=0)
    # Seconds the mirror's git log may run when it searches for merge commits.
    code_merge_shas_log_timeout_s: Annotated[float, LIVE] = Field(default=8.0, gt=0)
    # Most commits the mirror's git log prints when it searches for merge commits.
    code_merge_shas_max_log_commits: Annotated[int, LIVE] = Field(default=5000, ge=1)
    # The longest a history read waits for a clone it started; less when its op's budget
    # is.
    code_mirror_clone_wait_s: Annotated[float, LIVE] = Field(default=10.0, gt=0)
    # Seconds one `git gc` of a mirror may run.
    code_mirror_gc_timeout_s: Annotated[float, LIVE] = Field(default=4 * 3600.0, gt=0)
    # Seconds before a failed compiler-tier full re-index of an entry is tried again.
    code_scip_full_retry_s: Annotated[int, LIVE] = Field(default=6 * 3600, gt=0)
    # Seconds an entry's chunk counts are cached while it is still building: they move
    # then without a watermark moving.
    code_status_building_counts_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds an indexed entry's chunk counts are cached once it is no longer building.
    code_status_steady_counts_ttl_s: Annotated[float, LIVE] = Field(default=600.0, gt=0)
    # Milliseconds the history stage of the backport-gap check may run: one grep per
    # path and a few `-S` reads per undecided branch.
    code_backport_history_budget_ms: Annotated[int, LIVE] = Field(default=8000, gt=0)
    # Milliseconds the hunk-level stage of the backport-gap check may run: one chunk
    # read per branch, all at once.
    code_backport_patch_budget_ms: Annotated[int, LIVE] = Field(default=1000, gt=0)
    # Milliseconds the presence stage of the backport-gap check may run.
    code_backport_presence_budget_ms: Annotated[int, LIVE] = Field(default=1200, gt=0)
    # Most candidates the introduced-by diff test checks per request, blamed ones first,
    # then ledger-only ones by recency.
    code_blame_introduced_max_diff_calls: Annotated[int, LIVE] = Field(default=10, ge=1)
    # After a slice in which the provider answered nothing, the next slices store stubs
    # (the recovery worker fills them) rather than pay a timeout per file; the breaker
    # closes by itself after the hold.
    code_bootstrap_embed_breaker_hold_s: float = Field(default=600.0, gt=0)
    # Seconds after a successful mirror fetch before another read may start one.
    code_bootstrap_mirror_refresh_s: Annotated[float, LIVE] = Field(default=5.0, gt=0)
    # Seconds after a failed mirror clone or fetch before it is tried again; a commit no
    # fetch has brought waits this, doubled per fetch.
    code_bootstrap_mirror_retry_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Most git subprocesses code.verify_citations may start per request.
    code_citations_git_call_cap: Annotated[int, LIVE] = Field(default=20, ge=1)
    # Seconds the coverage control's answer is kept per (org, namespace). The control is
    # one read per namespace, not one per claim. The brief builder makes a
    # claim per touched function, and each would re-run the same `arrayJoin` grep over the
    # tests tree (176 MB a statement on the ClickHouse namespace). Its answer — is the
    # tests corpus measurable from here — holds for a namespace across a brief, so it is
    # kept, in this process only.
    code_coverage_control_ttl_s: Annotated[float, LIVE] = Field(default=300.0, gt=0)
    # Seconds a repository job's egress tunnel may move no byte after its client's EOF
    # before it is closed; while bytes still wait for the client, the idle timeout applies.
    code_egress_half_close_timeout_s: Annotated[float, LIVE] = Field(default=10.0, gt=0)
    # Seconds a repository job's egress tunnel may move no byte before it is closed.
    code_egress_idle_timeout_s: Annotated[float, LIVE] = Field(default=300.0, gt=0)
    # Seconds a repository job's connection waits for a free egress tunnel slot.
    code_egress_slot_wait_s: Annotated[float, LIVE] = Field(default=5.0, gt=0)
    # Seconds one embed-recovery pass may spend chaining scans before it stops for the
    # next pass.
    code_embed_recovery_chain_budget_s: Annotated[float, LIVE] = Field(default=20.0, gt=0)
    # Seconds the lookup of a repository's fork upstream may take.
    code_fork_upstream_budget_s: Annotated[float, LIVE] = Field(default=1.5, gt=0)
    # Seconds before a failed warm-up clone of a mirror is tried again.
    code_mirror_warmup_retry_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds before the review brief reads a mirror again for an object it did not have
    # (the mirror may have fetched it); a hit is kept.
    code_review_brief_mirror_miss_ttl_s: Annotated[float, LIVE] = Field(default=600.0, gt=0)
    # Changed paths the `rationale` section reads, source paths first; paths past it make
    # `rationale` say `unknown` (`paths_not_read`).
    code_review_brief_rationale_paths: Annotated[int, LIVE] = Field(default=10, ge=1, le=50)
    # Decision and constraint rows the `rationale` section serves in `rows`. It caps the
    # linked runs' decisions in `run_rows` separately, so a section can cite twice as many.
    code_review_brief_rationale_rows: Annotated[int, LIVE] = Field(default=8, ge=1, le=50)
    # The `rationale` section's own token budget; 0 means unlimited.
    code_review_brief_rationale_tokens: Annotated[int, LIVE] = Field(default=0, ge=0)


# ===== Context ================================================================


class ContextSettings(BaseModel):
    """context.pack, context offload, session briefs and the mentor's hints."""

    # context.offload: largest single parked tool result, in bytes.
    context_offload_max_bytes: Annotated[int, LIVE] = 8_000_000
    # session.brief_save. `session_brief_llm` off = every brief comes from the
    # deterministic builder (goal, status, files, errors, rules, pointers; no
    # decisions or dead ends), except under an operator's extraction policy,
    # where a save of events alone with no model to call writes nothing. The
    # model is the deployment's LLM when `session_brief_llm_model` has no key.
    # A save condenses its events into windows of `session_brief_window_chars`
    # (≈6k tokens each) and revises the brief once per window, at most
    # `session_brief_max_windows` calls per save (the last window takes the
    # remainder, condensed harder).
    session_brief_llm: Annotated[bool, LIVE] = True
    # Condensed size, characters, of one brief window (floor 2000); a window holds about three
    # times this much raw event text before it is condensed.
    session_brief_window_chars: Annotated[int, LIVE] = Field(default=24_000, ge=2000)
    # Most windows (and model revision calls) per brief save; the last window takes the rest.
    session_brief_max_windows: Annotated[int, LIVE] = 4
    # Seconds a per-process (org, namespace, agent) mentor profile is cached
    # (a failed read ≤ 300 s). 0 disables the mentor everywhere (no pack
    # section, no call hints, empty mentor.brief).
    mentor_ttl_seconds: Annotated[int, LIVE] = 3600
    # At most this many hints per session, each code once.
    mentor_max_hints_per_session: Annotated[int, LIVE] = 6


# ===== Erasure ================================================================


class ErasureSettings(BaseModel):
    """Erasure: saga recovery, reclaim, purge and the external backends it cascades to."""

    # ---- saga recovery and reclaim ----
    # Replay erasure sagas stuck `in_progress` past a heartbeat from
    # `steps_completed`.
    erasure_recovery_enabled: bool = True
    # Seconds between passes of the erasure recovery worker.
    erasure_recovery_interval_seconds: int = 60
    # Physically remove purged rows: a purge of a wide table only masks its
    # rows (lightweight DELETE), and large settled parts rarely merge, so the
    # bytes stay. The erasure reclaim worker gives the purge table with the
    # most dead bytes one `APPLY DELETED MASK` per pass. False = the masked
    # rows wait for merges.
    erasure_reclaim_enabled: bool = True
    # Seconds between passes of the erasure reclaim worker.
    erasure_reclaim_interval_seconds: int = 3600
    # A table is reclaimed once this share of its rows on disk are purged rows.
    erasure_reclaim_min_dead_fraction: float = 0.3
    # Least bytes the deleted rows must hold before the erasure reclaim compacts a
    # table (default 1 GiB).
    erasure_reclaim_min_dead_bytes: int = 1073741824
    # Seconds one erasure step waits for its mutation (submitted with
    # mutations_sync=0, polled in system.mutations); past it the saga fails
    # naming the mutation.
    erasure_mutation_wait_s: int = 3600
    # Seconds erasure waits for this replica's buffered events before deleting them;
    # a timeout leaves the saga retryable. Must be positive and finite.
    erasure_event_drain_timeout_s: float = Field(default=5.0, gt=0, allow_inf_nan=False)
    # Bytes of conversation text after which `erasure.export` stops its `conversations`
    # section, marked `truncated`; a page holds up to this plus the turn that crosses it.
    erasure_export_conversation_max_bytes: Annotated[int, LIVE] = Field(default=67108864, ge=1)
    # Days `loom.erasure_ledger` keeps each completed erasure under the Postgres authority:
    # the oldest backup's age plus the longest an erasure runs (at most 89, as ClickHouse's
    # ledger reads). An unfinished one (running or abandoned) is kept 90 days, as long as
    # ClickHouse's ledger keeps it: the erasure fences hold on it.
    erasure_ledger_days: Annotated[int, LIVE] = Field(default=89, ge=1, le=89)

    # ---- org deletion ----
    # Days after an org's suspension before org.delete may delete it; `immediate` with a
    # reason deletes it sooner. 0 = no grace.
    org_delete_grace_days: Annotated[int, LIVE] = Field(default=30, ge=0)
    # Seconds between passes of the org_delete job, which erases the rows of orgs being
    # deleted; at least 600.
    org_delete_interval_seconds: int = Field(default=3600, ge=600)
    # Rows one Postgres transaction of the org_delete job deletes, 100 to 10,000.
    org_delete_batch_rows: Annotated[int, LIVE] = Field(default=10000, ge=100, le=10000)

    # ---- external erasure backends ----
    # The database ClickStack's OTel tables (HyperDX's) live in, on the same ClickHouse
    # service: where `otel_exporter = "ch"` writes spans, logs and metrics, and where
    # the erasure cascade deletes a user's rows with ALTER TABLE DELETE. "" = the
    # `default` database for the exporter, and no erasure cascade.
    clickstack_database: Annotated[str, Field(pattern=r"^(?:[A-Za-z_][A-Za-z0-9_-]*)?$")] = ""
    # Comma-separated OTel Map attribute keys holding user_id, ORed in the delete.
    clickstack_user_id_keys: str = "user_id,user.id,enduser.id,loom.user_id,langfuse.user.id"
    # Per-request seconds for external trace/chat backend lookups and deletes
    # during erasure.
    external_erasure_timeout_s: float = 30.0


# ===== Extraction =============================================================


class ExtractionSettings(BaseModel):
    """Fact extraction from messages and observed events."""

    # Value-update supersession on the extraction write path (memory.app.value_updates):
    # a fresh memory restating an existing one with a different value token marks the
    # older one superseded. Costs one ANN lookup per written row; a per-request
    # `detect_updates` overrides it.
    memory_extract_value_updates: Annotated[bool, LIVE] = False
    # Least cosine similarity a neighbour needs to be checked as the older value of a
    # fresh memory; set below `conflict_threshold`.
    memory_extract_value_updates_min_cosine: Annotated[float, LIVE] = Field(
        default=0.75, gt=0.0, le=1.0
    )

    # The observation date a write is anchored to when the caller sends
    # none. "request_time" = today's UTC date, so valid_at is never NULL for a live
    # agent; "none" = undated.
    memory_extract_observation_date_default: Annotated[
        Literal["request_time", "none"], CaseFolded, LIVE
    ] = "request_time"

    # Capture long / structured / enumerated assistant answers whole (not clipped at
    # EXCERPT_LIMIT) so a positional follow-up resolves: at write time the prompt gains
    # a structured-answer block and assistant-answer facts get a higher content_excerpt
    # ceiling. The value column is untouched; takes effect only on (re-)ingest.
    memory_capture_structured_answers: Annotated[bool, LIVE] = True
    # Whether extraction files an assistant's rules about itself as learnings to review; a request
    # can only turn it off. Turn on once every replica's build erases loom.learnings_supporters.
    memory_extract_agent_learnings: Annotated[bool, LIVE] = False
    # Whether memory.set_from_messages takes a declared `source_class` downgrade (`imported`);
    # false refuses it. Turn on once every replica and worker runs a build that takes it.
    memory_extract_declared_source_class: Annotated[bool, LIVE] = False
    # Whether a model reads a coding plugin's session capture (a `source:` tag). false: such a
    # capture makes no model call, so no model extracts a fact from its turns (the lowest cost).
    memory_extract_session_captures: Annotated[bool, LIVE] = True
    # Whether session captures that declare it (the coding plugins) record user corrections;
    # false records none anywhere, whatever a namespace's `user_corrections` switch says.
    memory_user_corrections_enabled: Annotated[bool, LIVE] = True
    # Current messages totalling at most this many characters are
    # extracted with the compact system prompt (every rule, the schema anchors a short
    # statement can match, no structured-answer block); longer ones keep the full
    # prompt. 0 turns it off.
    memory_extract_compact_prompt_max_chars: Annotated[int, LIVE] = 1200
    # Existing memories (fact rows only) an extraction in the compact-prompt tier
    # (`memory_extract_compact_prompt_max_chars`) sees for
    # update detection (sized on an extraction eval); 0 lets it see the caller's full
    # limit. A longer transcript sees none: shown the namespace's facts, the extractor
    # links later details to them instead of writing them.
    memory_extract_existing_short_limit: Annotated[int, LIVE] = 8
    # Seconds one durability-check call (`memory_extract_verify_models`) may take; a
    # timeout keeps every fact.
    memory_extract_verify_timeout_s: Annotated[float, LIVE] = 45.0
    # The coverage sweep gives the turns an extraction's first pass cited nowhere a
    # second reading of their own (one more call), when the namespace or the call turns
    # it on or its `memory_extract_coverage_sweep_auto_min_statements` /
    # `memory_extract_coverage_sweep_auto_min_uncovered` gates fire.
    # --- coverage sweep ---
    # Shortest turn, in characters, the coverage sweep reads; shorter "thanks!"-sized
    # turns are skipped.
    memory_extract_coverage_sweep_min_chars: Annotated[int, LIVE] = Field(default=40, ge=1)
    # Most uncovered turns one coverage sweep call reads; later ones are left out.
    # 0 = no cap.
    memory_extract_coverage_sweep_max_turns: Annotated[int, LIVE] = 60
    # Inside a turn the first pass cited, the individual statements no fact covers are
    # swept too (a fact list, a long update), at most this many.
    memory_extract_coverage_sweep_max_sentences: Annotated[int, LIVE] = Field(default=60, ge=1)
    # With the namespace and the call silent, the coverage
    # sweep still runs when the ingest is statement-dense — some turn holds
    # at least this many statements (a fact list, a long update). 0 = never.
    # Chatty conversation (one to four sentences a turn) never reaches it.
    memory_extract_coverage_sweep_auto_min_statements: Annotated[int, LIVE] = 10
    # With the namespace and the call silent and no list-shaped
    # turn, a conversation ingest still gets the coverage sweep when the first pass left at least
    # this many statements without a memory (lexical, LLM-free). 0 = never: on
    # conversation the gate fires on nearly every session, so enabling it is the
    # operator's token trade.
    memory_extract_coverage_sweep_auto_min_uncovered: Annotated[int, LIVE] = 0
    # The coverage sweep reads its listed turns and sentences in groups of this
    # many items, one concurrent call each (more recall for more tokens). 0 = one call.
    memory_extract_coverage_sweep_batch_items: Annotated[int, LIVE] = 0
    # A trajectory replay keeps the coverage sweep's density / uncovered
    # auto-gates only with at least this many user turns (on short sessions the
    # sweep's output is mostly junk); a plugin's session capture never takes them.
    # 0 = always keep. An explicit namespace / per-call switch wins either way.
    memory_extract_coding_sweep_min_user_turns: Annotated[int, LIVE] = 4

    # --- size segments ---
    # Size segments: a session longer than this many messages is extracted in fixed
    # windows of `memory_extract_size_segment_turns` turns (a turn = one user message +
    # the assistant replies that follow). 0 disables. One call per window, concurrently.
    memory_extract_size_segment_messages: Annotated[int, LIVE] = 60
    # Turns per size segment window (a window never splits a turn).
    memory_extract_size_segment_turns: Annotated[int, LIVE] = Field(default=20, ge=1)
    # Most size segment windows per session; past it the last window takes the remainder
    # (windows grow past `memory_extract_size_segment_turns` turns first).
    memory_extract_size_segment_max: Annotated[int, LIVE] = Field(default=16, ge=1)
    # Size segment windows also start past this many characters of message content,
    # whatever the message count; a window closes early once its turns carry this much
    # (an agent transcript with tool results runs ~190K chars a session at the median).
    # 0 disables the character budget (turn budget only).
    memory_extract_size_segment_chars: Annotated[int, LIVE] = 60000
    # --- transcript export import ---
    # Maximum characters kept per imported turn from a Claude or ChatGPT data export
    # after client-side secret redaction.
    transcript_export_max_content_chars: int = Field(default=8000, ge=1)
    # --- observed events ---
    # Buffer threshold: a session whose un-distilled
    # observations reach this many characters is distilled even without an
    # explicit observe.crystallize, like a short-term buffer that flushes when
    # full. 0 disables; the READY tag still works either way.
    observe_extract_buffer_chars: Annotated[int, LIVE] = 0
    # Observations a session needs before the buffer threshold can fire (at least 1);
    # a per-namespace value wins.
    observe_extract_buffer_min_observations: Annotated[int, LIVE] = Field(default=8, ge=1)
    # A session's procedure and hint (observe notes) are mined
    # only once the session holds this many non-trivial observations. 0 = any.
    observe_extract_notes_min_observations: Annotated[int, LIVE] = 15
    # Deferred-extraction worker for the observe plane: distills READY rows
    # (observe.record/crystallize) into durable memories through the
    # memory.set_from_messages pipeline. Off by default (makes LLM calls).
    observe_extract_enabled: bool = False
    # Seconds between observe-extraction worker passes.
    observe_extract_interval_seconds: int = 300
    # Seconds an observe-extract pass may run before the supervisor abandons it.
    observe_extract_max_pass_seconds: float = Field(default=900.0, gt=0)
    # Most transition events written per distilled session.
    observe_extract_max_events_per_session: Annotated[int, LIVE] = 12
    # Tool names (case-insensitive globs, comma-separated) whose
    # observations are stored content-less and already distilled: loom's own MCP tools
    # (observing one copies a memory outside the key the user can delete) and the
    # harness's meta tools, which say nothing about the task. "" disables the skip.
    observe_skip_tools: Annotated[str, LIVE] = (
        # Claude Code names this plugin's tools `mcp__plugin_clickhouse-loom_loom__*`.
        # `mcp__plugin_loom*` still skips `mcp__plugin_loom_loom__*` (the Codex
        # plugin, and a Claude Code install recorded as loom@loom).
        "mcp__loom__*,mcp__plugin_clickhouse-loom*,mcp__plugin_loom*,loom_memory_*,loom_knowledge_*,loom_search,loom_observe*,"
        "loom_procedure_*,loom_context_*,loom_ask,"
        "ToolSearch,ListAgents,ListMcpResourcesTool,ReadMcpResourceTool,"
        "ReadMcpResourceDirTool,AskUserQuestion,TodoWrite,Skill,EnterPlanMode,"
        "ExitPlanMode,EnterWorktree,ExitWorktree"
    )
    # --- extraction queue ---
    # Deferred set_from_messages replay. On by default: `defer`
    # is opt-in per call, and an empty queue costs one SELECT per interval.
    extraction_queue_enabled: bool = True
    # Agents whose set_from_messages runs deferred without the flag:
    # comma-separated agent names, "*" = every service-account
    # caller, "" = nobody. A call that sets `record_schema` is never deferred by this
    # list (it reads `written` back), and an explicit defer=false still wins.
    extraction_defer_agents: Annotated[str, LIVE] = ""
    # Seconds between deferred-extraction queue passes.
    extraction_queue_interval_seconds: int = 15
    # Seconds a deferred-extraction pass (up to `extraction_queue_max_batches_per_pass`
    # replays) may run before the supervisor cancels it; 0 = four intervals, kept
    # between 60 and 900 s.
    extraction_queue_max_pass_seconds: float = Field(default=0.0, ge=0)
    # Most queued batches one pass claims.
    extraction_queue_max_batches_per_pass: Annotated[int, LIVE] = Field(default=8, ge=0)
    # Seconds a claimed batch stays leased to one worker before another may claim it; at
    # least a minute. A lease shorter than the pass deadline plus a minute is raised to
    # that, so an overlapping worker never claims a batch still waiting in the pass.
    extraction_queue_lease_seconds: Annotated[int, LIVE] = Field(default=600, ge=60)
    # Attempts before a failing batch stops returning to `pending` and is marked failed;
    # each failure waits 15 s, 1, 5, then 30 minutes before the next. A model provider or
    # gateway that cannot be reached, or a held call, spends none; on a `local` provider a
    # read timeout from that model server and a cancelled replay (pass deadline,
    # shutdown) spend one.
    extraction_queue_max_attempts: Annotated[int, LIVE] = Field(default=8, ge=0)
    # Namespaces replayed concurrently per pass; batches inside one namespace
    # stay serial in session-date order. At least 1: none would hang the pass.
    extraction_queue_namespace_concurrency: Annotated[int, LIVE] = Field(default=4, ge=1)
    # Cache lifetime a replay asks for its system prompt, on the `anthropic` provider only: `1h`
    # (a write costs 2x input) when the same prompt recurs 5 to 60 minutes apart, else `5m` (1.25x).
    extraction_queue_prompt_cache_ttl: Annotated[Literal["1h", "5m"], LIVE] = "1h"
    # --- operator extraction policy ---
    # Most namespaces of one org that may hold their own extraction policy;
    # `extraction_policy.set` with scope `namespace` refuses one more.
    extraction_policy_max_namespaces: Annotated[int, LIVE] = Field(default=1000, ge=1)


# ===== Knowledge ==============================================================

# The shortest window a retired chunk version is kept for, when one is set.
_RETIRED_PURGE_MIN_SECONDS = 3600  # not a setting: the purge worker's cadence


def _retired_purge_window(seconds: int) -> int:
    if 0 < seconds < _RETIRED_PURGE_MIN_SECONDS:
        raise ValueError(
            f"must be 0 (keep forever) or at least {_RETIRED_PURGE_MIN_SECONDS} seconds"
        )
    return seconds


class KnowledgeSettings(BaseModel):
    """Knowledge documents and conversations: chunking, search floor, thread titles."""

    # ---- conversations ----
    # conversation.search cosine floor; without it the top_k nearest threads
    # return however far. Stricter than memory recall: chat excerpts are noisy.
    conversation_search_min_similarity: Annotated[float, LIVE] = 0.30
    # Characters of a turn a conversation search hit or a saved-message listing shows,
    # centred on the first match in a search hit; it changes no stored row. A saved-message
    # listing reads this many characters and a fixed margin past them, and checks them
    # all for a high shape before it cuts the excerpt.
    conversation_search_excerpt_chars: Annotated[int, LIVE] = Field(default=200, ge=1, le=2048)
    # The most turns one words ranking of conversation.search scores. When the word
    # statistics count more matches, the newest months are scored and the answer sets
    # `lexical_truncated`.
    conversation_search_max_candidates: Annotated[int, LIVE] = Field(
        default=50_000, ge=1_000, le=5_000_000
    )

    # LLM-title untitled threads in namespaces with conversation_logging_enabled
    # (the Record conversations switch on the dashboard's Conversations page is the
    # off-switch).
    # Skipped with the fake LLM.
    conversation_titler_enabled: bool = True
    # Seconds between titler passes.
    conversation_titler_interval_seconds: int = 1800
    # Only threads with a turn in the last this-many hours are titled.
    conversation_titler_window_hours: int = 168
    # Threads one pass titles at most.
    conversation_titler_max_threads_per_pass: int = 10
    # Turns a thread needs before it is titled.
    conversation_titler_min_turns: int = 4

    # ---- search ----
    # Namespaces an all_mine knowledge.search reads besides the addressed one,
    # at most; the rest come back in `namespaces_skipped`. Each search leg is
    # one statement over all of them (measured 110 ms at 10,000 collections).
    knowledge_search_max_namespaces: Annotated[int, LIVE] = Field(default=10_000, ge=1)
    # Namespace kinds an all_mine knowledge.search spans (comma list over
    # loom.namespaces.kind): the memory fan-out's, and the caller's collections.
    knowledge_search_fanout_kinds: Annotated[str, LIVE] = "memory,collection,personal"
    # True: noise sections rank below the knowledge hits close to the query and stay
    # out of context.pack and memory.stack. False: they are served like any section.
    knowledge_noise_filter: Annotated[bool, LIVE] = True
    # Reranker knowledge.search uses when the request names none (same values as the
    # per-request `rerank`: a builtin or a name in LOOM_RERANK_ENDPOINTS_JSON;
    # rerank="none" turns it off for a call). Empty = no default rerank.
    knowledge_search_rerank_default: Annotated[str, LIVE] = ""
    # How many fused hits a rerank reads (the legs fetch at least this many).
    knowledge_search_rerank_top: Annotated[int, LIVE] = Field(default=30, ge=2, le=100)
    # Characters of each hit a reranker reads: its context (title, description,
    # breadcrumb; at most half), then the chunk text. builtin:cohere reads at most 1024.
    knowledge_search_rerank_excerpt_chars: Annotated[int, LIVE] = Field(
        default=800, ge=100, le=4000
    )
    # Seconds a knowledge.search waits on its reranker before it keeps the fused order.
    knowledge_search_rerank_timeout_s: Annotated[float, LIVE] = Field(default=8.0, gt=0)
    # Namespaces of one org whose document vector search method may be `hnsw`. 0 turns
    # the HNSW index off for the deployment: no search uses an index and the index
    # worker drops every partition. Set 0 and wait for loom.chunk_vectors to empty
    # before a rollback to a build without the index.
    knowledge_vector_index_max_namespaces_per_org: Annotated[int, LIVE] = Field(default=4, ge=0)
    # Live chunks a namespace must hold before knowledge.vector_search_set accepts
    # `hnsw`: below it brute force is as fast.
    knowledge_vector_index_min_chunks: Annotated[int, LIVE] = Field(default=200_000, ge=0)
    # Seconds a replaced chunk version of a document of class `imported` is kept before
    # knowledge_retired_purge deletes it (a deleted one's, at least 90 days after the
    # delete); 0 keeps every version, 1 to 3599 is refused. Other classes keep every version.
    knowledge_retired_version_purge_seconds: Annotated[
        int, LIVE, AfterValidator(_retired_purge_window)
    ] = Field(default=604_800, ge=0)
    # Seconds knowledge_retired_purge waits, instead of its 3600, after a pass that
    # stopped at its 16 lists of versions or at its time budget (1 to 3600).
    knowledge_retired_purge_behind_interval_seconds: int = Field(default=300, ge=1, le=3600)
    # Seconds knowledge_document_purge waits, instead of its 600, after a pass that left
    # due records: 16 batches done, the page cut, or the deadline share reached (1 to 600).
    knowledge_document_purge_behind_interval_seconds: int = Field(default=30, ge=1, le=600)
    # Seconds knowledge_chunk_terms waits, instead of its 60, after a pass that stopped
    # at its budget with postings left to write (1 to 60).
    knowledge_chunk_terms_behind_interval_seconds: int = Field(default=10, ge=1, le=60)
    # Namespaces of one org whose memory search vectors get an HNSW index in
    # loom.memory_vectors, the largest first. 0 turns the memory index off: no write
    # copies a vector into it and the index worker drops every partition. Set 0 and
    # wait for loom.memory_vectors to empty before a rollback to a build without the
    # index.
    memory_vector_index_max_namespaces_per_org: Annotated[int, LIVE] = Field(default=0, ge=0)
    # loom.memory_embeddings rows a namespace must hold before its memory vectors are
    # indexed: past the largest read set the exact scan was measured at. An indexed
    # namespace keeps its index until it holds fewer than half as many.
    memory_vector_index_min_rows: Annotated[int, LIVE] = Field(default=600_000, ge=0)

    # ---- decision lineage ----
    # Runs the cascade of decision_cascade: decisions mined from a document that left every
    # read are retired (a restorable removal), deleted (a privacy removal) or kept (a person
    # stood behind them). False stops it in an incident: no row is retired, deleted or kept
    # while off, edges stay as they are, and the next pass after it is turned on resumes.
    decision_cascade_enabled: Annotated[bool, LIVE] = True
    # Seconds decision_cascade waits, instead of its 300, after a pass that left work it can
    # do at once: a namespace's candidate page cut at 2,000 rows, or the pass stopped at 80%
    # of its deadline. A pass whose only leftovers are purges waiting on a mutation waits 300.
    decision_cascade_behind_interval_seconds: int = Field(default=30, ge=1, le=300)

    # ---- knowledge gaps ----
    # Record searches that found nothing and group them daily into knowledge.gaps.list
    # (docs/architecture/knowledge-gaps.md).
    # Off by default: a miss stores the query text, so it is an operator opt-in, and a
    # miss is recorded only where the namespace's capture level is not `off`.
    knowledge_gaps_enabled: bool = False
    # Seconds between knowledge_gaps passes (each groups up to knowledge_gaps_max_namespaces
    # namespaces). At most 3 days, with the pass deadline at most 6 hours, so two of each
    # (a restart can add an interval) fit in a build's 7-day life.
    knowledge_gaps_interval_seconds: int = Field(default=86_400, ge=3600, le=3 * 86_400)
    # One pass's deadline, at most 6 hours: up to knowledge_gaps_max_namespaces namespaces,
    # each one embed.
    knowledge_gaps_max_pass_seconds: int = Field(default=3600, ge=60, le=6 * 3600)
    # Distinct users a query needs, in that form, before a gap shows it: one person's
    # question is never shown as a gap.
    knowledge_gaps_min_askers: Annotated[int, LIVE] = Field(default=3, ge=3)
    # Most asked query groups a pass embeds and merges per namespace.
    knowledge_gaps_max_groups: Annotated[int, LIVE] = Field(default=200, ge=1, le=1000)
    # Cosine similarity at which two query groups are one gap.
    knowledge_gaps_merge_similarity: Annotated[float, LIVE] = Field(default=0.85, gt=0, le=1)
    # Distinct askers a pass holds per query group, at most, never below
    # knowledge_gaps_min_askers; past it a gap's count reads as the cap. Askers are held in
    # memory for the pass and never stored.
    knowledge_gaps_max_askers_per_group: Annotated[int, LIVE] = Field(default=10_000, ge=3)
    # Miss recordings in flight in one process, at most; past it a miss is dropped
    # and counted, so a burst of abstentions cannot pile up background reads.
    knowledge_gaps_max_in_flight: Annotated[int, LIVE] = Field(default=256, ge=1)
    # Namespaces one pass groups, at most. The ones that qualify (at least
    # knowledge_gaps_min_askers distinct askers in the window, or a live gap) come first,
    # in the order of their last turn, so when more than this qualify, each still gets a
    # turn. Each is rebuilt once every ceil(qualifying / this) passes: keep that many
    # intervals and pass deadlines, plus one of each (a restart can add an interval),
    # within a build's 7-day life (a pass's `waiting` counts the ones it left for later).
    knowledge_gaps_max_namespaces: Annotated[int, LIVE] = Field(default=500, ge=1)

    # ---- query-history definitions ----
    # Permit opt-in ClickHouse query-history sources to queue definition drafts.
    knowledge_query_history_enabled: bool = False
    # Distinct initial ClickHouse accounts required before drafting a query group.
    knowledge_query_history_min_users: Annotated[int, LIVE] = Field(default=3, ge=3)
    # Drafts one source may queue in a worker turn, at most.
    knowledge_query_history_max_drafts: Annotated[int, LIVE] = Field(default=20, ge=1, le=100)
    # Most-used query groups inspected per source turn before skipping existing drafts.
    knowledge_query_history_max_groups: Annotated[int, LIVE] = Field(default=200, ge=1, le=1000)
    # Days of finished SELECT query history a turn groups.
    knowledge_query_history_window_days: Annotated[int, LIVE] = Field(default=7, ge=1, le=30)
    # Seconds allowed for one query-history source read.
    knowledge_query_history_read_timeout_s: Annotated[float, LIVE] = Field(default=30, gt=0, le=120)
    # Deadline of one query-history pass; it starts no new group after half this budget.
    knowledge_query_history_max_pass_seconds: float = Field(default=120.0, ge=30.0, le=600.0)
    # Seconds between query-history passes.
    knowledge_query_history_interval_seconds: int = Field(default=3600, ge=300)
    # Sources one pass reads, at most; each turn is separately time bounded.
    knowledge_query_history_max_sources: Annotated[int, LIVE] = Field(default=100, ge=1, le=1000)

    # Query-history circuit states kept per process, at most; the source read least recently
    # goes first.
    knowledge_query_history_max_breakers: int = Field(default=1000, ge=1, le=100000)

    # ---- chunking ----
    # Sliding-window chunking on knowledge.add/upsert, in characters.
    # chunk_size 0 = one chunk per doc (hurts long-form retrieval). Smaller
    # chunks mean more embed calls; 1500/1230 stays well under the
    # text-embedding-3 context.
    knowledge_chunk_size: Annotated[int, LIVE] = 1500
    # Characters between chunk starts: below chunk_size the chunks overlap; above it
    # the step is chunk_size, so no text falls between chunks.
    knowledge_chunk_stride: Annotated[int, LIVE] = 1230
    # Seconds a no-row source's chunks must have aged before a delete retires them (a first
    # write's are younger); never less than an ingest pass plus 5 minutes of clock skew.
    knowledge_orphan_chunk_min_age_seconds: int = Field(default=3600, ge=60)

    # ---- server-side ingestion (knowledge.upload, knowledge.ingest) ----
    # Largest file POST /v1/knowledge.upload accepts, in bytes; a larger body is
    # refused with 413 before any of it is stored.
    knowledge_upload_max_bytes: Annotated[int, LIVE] = Field(default=64 * 1024 * 1024, ge=1)
    # Seconds an upload stays ingestible; the originals sweep keeps its bytes
    # until then, and knowledge.ingest refuses it after.
    knowledge_upload_ttl_seconds: int = Field(default=86_400, ge=60)
    # The worker that runs ingestion jobs: extract, chunk, embed, publish.
    knowledge_ingest_enabled: bool = True
    # Seconds between ingestion passes while jobs wait; 0 takes the next job as soon
    # as one ends, so the queue drains at the speed of its jobs.
    knowledge_ingest_interval_seconds: int = 0
    # Seconds between passes when the last one found nothing to do.
    knowledge_ingest_idle_interval_seconds: int = 15
    # Seconds one pass, which runs one job, may take before it is cancelled:
    # the extractor's timeout plus embedding the largest source. A job cut off
    # runs again from its start and counts toward its attempts.
    knowledge_ingest_max_pass_seconds: int = Field(default=900, ge=60)
    # Attempts a job gets after a transient failure (a provider or store
    # outage) before it fails for good.
    knowledge_ingest_max_attempts: int = Field(default=5, ge=1)
    # Most chunks one source may publish; a larger extraction fails with
    # `too_large` rather than flood the embedder.
    knowledge_ingest_max_chunks: Annotated[int, LIVE] = Field(default=20_000, ge=1)
    # Confidence (0 to 1) below which an uploaded transcript's words or turns are reported as
    # low confidence beside the text; marks are made when the transcript is stored.
    knowledge_transcript_low_confidence: Annotated[float, LIVE] = Field(default=0.6, ge=0.0, le=1.0)

    # ---- timeouts, budgets and caches ----
    # Seconds the repository-docs read for a brief may take.
    knowledge_repo_docs_timeout_s: Annotated[float, LIVE] = Field(default=1.5, gt=0)
    # Seconds the BM25 corpus statistics of a knowledge namespace are cached.
    knowledge_bm25_corpus_ttl_s: Annotated[float, LIVE] = Field(default=300.0, gt=0)
    # Seconds a repository's document list is cached for the docs section of a brief.
    knowledge_repo_docs_list_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)

    # ---- document extraction ----
    # The extractor service a format goes to unless LOOM_DOCUMENT_EXTRACTORS_JSON routes
    # it elsewhere, an http(s) base URL. Empty and unrouted: the format is not extracted.
    document_extractor_url: str = ""
    # JSON {format or media type: http(s) base URL}: per-format extractor services, over
    # LOOM_DOCUMENT_EXTRACTOR_URL; docs/reference/extractor-contract.md has the routing.
    document_extractors_json: Annotated[str, JsonObject] = "{}"
    # The bearer token the server sends an extractor service, which checks it, unless
    # LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON holds one for that service's URL.
    document_extractor_token: str = ""
    # JSON {base URL: bearer token}: each extractor service's own token, so none holds
    # another's. Each URL must be one an extractor URL setting names.
    document_extractor_tokens_json: Annotated[str, JsonObject] = "{}"
    # Seconds one call to an extractor may take as a whole: reading its capabilities, or
    # sending the original and reading its artifact.
    document_extractor_timeout_s: float = Field(default=180.0, gt=0)
    # Bytes of an extractor's response the server reads; a larger artifact is refused.
    document_extractor_max_artifact_bytes: int = Field(default=64 * 1024 * 1024, ge=1024)

    # ---- document sources ----
    # OAuth client id for personal Drive connections; empty disables the provider.
    connect_gdrive_client_id: str = ""
    # Secret of that Drive OAuth registration; kept outside source rows.
    connect_gdrive_client_secret: str = ""
    # Public-integration client id for personal page-store connections; empty disables it.
    connect_notion_client_id: str = ""
    # Secret of that page-store registration; kept outside source rows.
    connect_notion_client_secret: str = ""
    # OAuth client id for personal project-tracker connections; empty disables it.
    connect_linear_client_id: str = ""
    # Secret of that project-tracker registration; kept outside source rows.
    connect_linear_client_secret: str = ""
    # The operator has restricted the public integration to read-content capability.
    # Its token response cannot prove this registration setting; false disables it.
    connect_notion_read_content_only: bool = False
    # Seconds for the whole optional live-search leg, including final membership checks.
    # At most five; provider credential deadlines may shorten it further.
    knowledge_live_search_timeout_s: float = Field(default=5.0, gt=0, le=5.0)
    # Connected registrations searched per live-search request, from one to three.
    knowledge_live_search_max_sources: int = Field(default=3, ge=1, le=3)
    # Live hits across all registrations, and the per-provider page bound, from one to ten.
    knowledge_live_search_max_hits: int = Field(default=10, ge=1, le=10)
    # Bytes read from one live-search provider response, at most 256 KiB.
    # The document-source download limit may shorten this bound further.
    knowledge_live_search_response_max_bytes: int = Field(default=256 * 1024, ge=1, le=256 * 1024)
    # Registered Drive items or Linear projects searched per source, from one to four.
    knowledge_live_search_max_items: int = Field(default=4, ge=1, le=4)
    # Native parent lookups per Notion membership check, from zero to three.
    # Zero accepts directly registered pages and database membership without parent fetches.
    knowledge_live_search_max_ancestors: int = Field(default=3, ge=0, le=3)
    # Seconds for each bounded step of local connected-account cleanup; provider
    # revocation has its own bound (knowledge_connected_revoke_timeout_s).
    knowledge_connected_stop_timeout_s: float = Field(default=20.0, gt=0)
    # Seconds for best-effort provider revocation after every local stop has committed.
    knowledge_connected_revoke_timeout_s: float = Field(default=5.0, gt=0)
    # Seconds the renewed account-generation lease lives. Source leases follow it;
    # provider requests hold neither.
    knowledge_connected_lease_ttl_s: float = Field(default=60.0, gt=0)
    # Seconds a connection change waits for another holder's account-generation lease.
    knowledge_connected_lease_wait_s: float = Field(default=5.0, ge=0)
    # Maximum complete owner scan; exceeding it refuses instead of stopping a subset.
    knowledge_connected_registry_scan_limit: int = Field(default=4096, ge=1)
    # Registrations per page during root-secret resealing.
    knowledge_connected_registry_page_size: int = Field(default=256, ge=1, le=4096)
    # Bytes read from one delegated Directory or OAuth response; larger responses refuse.
    knowledge_crawl_directory_max_response_bytes: int = Field(default=1024 * 1024, ge=1024)
    # Directory membership pages across the entire expansion, including nested groups.
    knowledge_crawl_directory_max_pages: int = Field(default=256, ge=1)
    # Groups across one complete crawl expansion; the total-person ceiling stays fixed.
    knowledge_crawl_max_groups: int = Field(default=2000, ge=1)
    # Distinct files across every person's complete listing; a larger union publishes nothing.
    knowledge_crawl_max_files: int = Field(default=10000, ge=1)
    # Crawl registry rows a reseal or restore reads per org and in all; a larger set
    # refuses instead of doing partial work.
    knowledge_crawl_registry_scan_limit: int = Field(default=4096, ge=1)
    # Crawl sources per root-secret reseal page.
    knowledge_crawl_registry_page_size: int = Field(default=256, ge=1, le=4096)
    # Seconds one connected-account OAuth request may take, including its response.
    # The caller's remaining deadline can shorten this bound.
    knowledge_connected_oauth_timeout_s: float = Field(default=30.0, gt=0)
    # Bytes read from a connected-account token or identity response; larger metadata
    # replies are refused before parsing.
    knowledge_connected_oauth_response_max_bytes: int = Field(default=64 * 1024, ge=1024)
    # Active shared and crawl document sources (knowledge.source.add) one namespace may
    # register; an add past it is refused with SOURCE_QUOTA.
    knowledge_sources_max_per_namespace: Annotated[int, LIVE] = Field(default=8, ge=1)
    # Active connected and worker sources per namespace, separate from the shared/crawl
    # quota.
    knowledge_connected_sources_max_per_namespace: Annotated[int, LIVE] = Field(default=64, ge=1)
    # Active connected and worker sources one canonical person may register in one
    # namespace.
    knowledge_connected_sources_max_per_person: Annotated[int, LIVE] = Field(default=8, ge=1)
    # Seconds a document source's probe (add, update, check, rotate) or tracker short-id
    # lookup may take in all; past it add, update and rotate answer SOURCE_UNREACHABLE
    # and check answers reachable: false; on a crawl source each of them answers
    # BACKEND_UNAVAILABLE.
    knowledge_source_probe_timeout_s: Annotated[float, LIVE] = Field(default=20.0, gt=0, le=25.0)
    # The knowledge_source_sync worker: pulls each registered document source's changed
    # files into its namespace's documents. Off by default: it needs each source's
    # credential, spends embedding calls on every changed document and model calls
    # mining it for decisions.
    knowledge_source_sync_enabled: bool = False
    # Off refuses knowledge.source.add and rotate (SELF_SERVICE_OFF). Connected-account OAuth
    # is separate: it stays on for each provider whose connect_*_client_id is set.
    knowledge_source_self_service_enabled: Annotated[bool, LIVE] = True
    # Require protected automatic session capture and persist deployment privacy state.
    # Off does not lift protection while the deployment latch remains set.
    knowledge_mirrored_sources_enabled: bool = False

    # Path to the operator's source worker routes file. Empty disables the worker directory.
    # Ignored, with a startup warning, unless LOOM_STORAGE_AUTHORITY is postgres.
    knowledge_source_worker_routes_file: str = ""
    # Seconds a live read may spend on authority checks and its worker request. At most 8,
    # the default: a value can only shorten it.
    knowledge_source_worker_live_timeout_s: float = Field(default=8.0, gt=0, le=8.0)
    # Seconds reserved after a live read for accounting and delivery. At most 2, the
    # default: a value can only shorten it.
    knowledge_source_worker_publication_timeout_s: float = Field(default=2.0, gt=0, le=2.0)
    # Seconds one response frame may spend acquiring authority locks and sending. At most
    # 1, the default; the remaining publication deadline can shorten it further.
    knowledge_source_worker_frame_timeout_s: float = Field(default=1.0, gt=0, le=1.0)
    # Serve owner-only `snapshot` and `selected_refresh` worker sources from a private copy
    # in the collection's mirror. Turn it on only once every replica runs a build that has it.
    knowledge_source_worker_copies_enabled: bool = False
    # Let a writer share a live worker source with the collection, and its members link their
    # own accounts to it and read it; off, every team read is refused at its next check.
    # Turn it on only once every replica runs a build that has it.
    knowledge_source_worker_team_reads_enabled: bool = False
    # Copies and access checks a process's copy turn sends at once; 1 sends one at a time. Raise
    # it only with each worker's `concurrent_per_org` at least this times
    # `knowledge_source_worker_turn_concurrency` plus room for live reads.
    knowledge_source_worker_copy_concurrency: int = Field(default=1, ge=1, le=16)
    # Worker sources whose copy turns a process runs at once in the mirrored phase; 1 runs
    # them one at a time. Up to this times the copy concurrency requests reach one worker.
    knowledge_source_worker_turn_concurrency: int = Field(default=1, ge=1, le=16)
    # Mirrored reads require a complete listing and group observation within this
    # many seconds; missing or older evidence admits nobody.
    knowledge_source_acl_stale_seconds: int = Field(default=3600, ge=1)
    # Maximum team and member rows read for one project's complete permission list.
    # A larger list refuses publication rather than granting from a partial page.
    knowledge_source_acl_max_entries: int = Field(default=10000, ge=1)
    # Enable optional source push setup, callbacks and Drive renewal; false keeps polling only.
    knowledge_source_push_enabled: bool = False
    # Seconds between bounded channel-renewal pages; channels renew a day before expiry.
    knowledge_source_push_interval_seconds: int = Field(default=300, ge=60)
    # Seconds one push setup or Drive renewal may spend on provider work, before cleanup.
    knowledge_source_push_provider_timeout_s: float = Field(default=40.0, gt=0)
    # Seconds allowed to stop one superseded or unpublished Drive channel.
    knowledge_source_push_stop_timeout_s: float = Field(default=2.0, gt=0)
    # Seconds allowed for the whole Drive channel cleanup; at least the per-channel wait.
    knowledge_source_push_cleanup_timeout_s: float = Field(default=5.0, gt=0)
    # Seconds a renewal pass may run; reserve one provider attempt and two cleanup windows.
    knowledge_source_push_max_pass_seconds: float = Field(default=120.0, gt=0)
    # Seconds between sync passes while there are sources. Also the hold: a turn a sync
    # request started that wrote and retired nothing keeps a change notification from
    # starting the source's next turn for this long.
    knowledge_source_sync_interval_seconds: int = Field(default=900, ge=60)
    # Seconds between passes that found no source to sync; one idle sleep plus one
    # pass stays under three intervals, so the worker never reads as stalled.
    knowledge_source_sync_idle_interval_seconds: int = Field(default=1800, ge=60)
    # Seconds one sync pass may run before it is cancelled; it stops starting sources
    # at three quarters of it. At least 180: 90 for the sync, then 60 of read time for
    # one document's extraction and 30 for its writes before the deadline.
    knowledge_source_sync_max_pass_seconds: int = Field(default=600, ge=180)
    # Seconds the source governance worker waits after a pass that left work it could do
    # at once (what a released legal hold let go beyond one pass's share); a pass with
    # nothing left waits the worker's 900 s interval.
    knowledge_source_governance_behind_interval_seconds: int = Field(default=30, ge=1)
    # Documents one pass fetches, writes, retires or mines for decisions across the
    # namespace sources; the rest wait for the next pass. Also the documents the turns a
    # sync request starts may fetch, write or retire in one sync interval, all of them
    # together.
    knowledge_source_sync_documents_per_pass: Annotated[int, LIVE] = Field(default=40, ge=1)
    # Seconds after a source's turn finished before a sync request may start its next
    # one; a request made sooner starts when they have passed. A change notification's
    # request also waits out a hold (`knowledge_source_sync_interval_seconds`).
    knowledge_source_sync_request_gap_seconds: Annotated[int, LIVE] = Field(default=120, ge=15)
    # Documents one pass fetches, writes and retires for the mirrored sources, apart from
    # the namespace sources' per-pass bound, so a mirror's size never takes their share.
    knowledge_source_mirror_documents_per_pass: Annotated[int, LIVE] = Field(default=40, ge=1)
    # Documents of stopped mirrored sources retired per cleanup pass, independently of
    # the content-sync budget. Cleanup continues while syncing is switched off. Also the
    # documents one commit of a worker's turn may report as removed, 500 at most.
    knowledge_source_retire_documents_per_pass: Annotated[int, LIVE] = Field(default=40, ge=1)
    # The share of the copies of a source assigned to a worker subject that one full turn may
    # retire because its listing no longer names them. A turn that finds more absent retires none
    # of them until `knowledge.source.sync_now` with `accept_absent` accepts the loss. A source
    # of fewer than 20 copies is not held; 1 never holds.
    knowledge_source_absent_share_max: Annotated[float, LIVE] = Field(default=0.10, ge=0.0, le=1.0)
    # Seconds a source assigned to a worker subject keeps its copies after its last turn with no
    # error (`sync.verified_at`). Keep it above `knowledge_source_sync_full_interval_seconds` plus a
    # turn's bound and one sweep. Lowering it retires the copies of sources not verified within it.
    knowledge_source_worker_copy_max_age_seconds: Annotated[int, LIVE] = Field(
        default=604800, ge=3600
    )
    # Seconds after which the copies of a source assigned to a worker subject stop being served
    # when its last turn with no error (`sync.verified_at`) is older. They are served again when
    # a turn ends with no error, and nothing is deleted. The smaller of this and
    # `knowledge_source_worker_copy_max_age_seconds` applies. Keep it above
    # `knowledge_source_sync_full_interval_seconds` plus a turn: at 36 hours a source that lists
    # everything once a day and misses one turn is still served.
    knowledge_source_worker_copy_withhold_seconds: Annotated[int, LIVE] = Field(
        default=129600, ge=3600
    )
    # Documents one source holds: its stored ones plus the new ones a turn writes. At it a
    # turn tries no new file, notes how many as `too_many_documents`, and still updates
    # and retires. At most 200,000: each read of the stored copies grows with its square.
    knowledge_source_max_documents: Annotated[int, LIVE] = Field(default=50_000, ge=1, le=200_000)
    # Seconds after which a source's next pass lists every file, not only those
    # changed since the last one: what finds a file trashed or moved out of a folder.
    knowledge_source_sync_full_interval_seconds: Annotated[int, LIVE] = Field(default=86400, ge=900)
    # Bytes of one file a sync downloads or exports; a larger file is not ingested.
    knowledge_source_sync_max_file_bytes: Annotated[int, LIVE] = Field(
        default=64 * 1024 * 1024, ge=1024 * 1024
    )
    # The share of a namespace's daily LLM cost cap the sync may spend mining changed
    # documents for decisions, counted over its own calls; the rest stays for requests.
    knowledge_source_sync_cap_share: Annotated[float, LIVE] = Field(default=0.25, gt=0.0, le=1.0)

    def document_extractor_routes(self) -> dict[str, str]:
        """The operator's per-format extractor URLs, format or media type → URL;
        a media type without its parameters and lowercased, as routing reads it."""
        raw = self.document_extractors_json.strip()
        if not raw:
            return {}
        items = json_map_items(raw, "document_extractors_json", strings_only=True)
        return {route_key(key): url for key, url in items}

    def document_extractor_token_map(self) -> dict[str, str]:
        """Each extractor service's own token, base URL (no trailing `/`) → token."""
        raw = self.document_extractor_tokens_json.strip()
        if not raw:
            return {}
        items = json_map_items(raw, "document_extractor_tokens_json", strings_only=True)
        return {url.rstrip("/"): token for url, token in items}

    @model_validator(mode="after")
    def _check_source_push_budgets(self) -> KnowledgeSettings:
        provider = self.knowledge_source_push_provider_timeout_s
        cleanup = self.knowledge_source_push_cleanup_timeout_s
        if self.knowledge_source_push_stop_timeout_s > cleanup:
            raise ValueError(
                "LOOM_KNOWLEDGE_SOURCE_PUSH_STOP_TIMEOUT_S must not exceed "
                "LOOM_KNOWLEDGE_SOURCE_PUSH_CLEANUP_TIMEOUT_S"
            )
        # holding() permits work for 40% of renew_drive's 120-second lease.
        # Keep this window in sync with leases.work_left; the regression checks both.
        if provider + cleanup >= 48:
            raise ValueError(
                "LOOM_KNOWLEDGE_SOURCE_PUSH_PROVIDER_TIMEOUT_S plus "
                "LOOM_KNOWLEDGE_SOURCE_PUSH_CLEANUP_TIMEOUT_S must stay below the "
                "48-second renewal work window"
            )
        if provider + 2 * cleanup >= self.knowledge_source_push_max_pass_seconds:
            raise ValueError(
                "LOOM_KNOWLEDGE_SOURCE_PUSH_MAX_PASS_SECONDS must exceed "
                "LOOM_KNOWLEDGE_SOURCE_PUSH_PROVIDER_TIMEOUT_S plus twice "
                "LOOM_KNOWLEDGE_SOURCE_PUSH_CLEANUP_TIMEOUT_S"
            )
        return self

    @model_validator(mode="after")
    def _check_document_extractors(self) -> KnowledgeSettings:
        """Every extractor URL is http(s) with a host. The error names the entry,
        never the URL (it can carry a credential)."""
        raw = self.document_extractors_json.strip()
        seen: set[str] = set()
        for key, _ in json_map_items(raw, "document_extractors_json") if raw else ():
            routed = route_key(key)
            if not routed:  # a typo would leave the format on the default URL
                raise ValueError(
                    f"LOOM_DOCUMENT_EXTRACTORS_JSON {key[:64]!r} is neither a document format "
                    "nor a media type that names one"
                )
            if routed in seen:  # two spellings of one media type: one would be dropped
                raise ValueError(
                    f"LOOM_DOCUMENT_EXTRACTORS_JSON {key[:64]!r} routes {routed!r} again"
                )
            seen.add(routed)
        routes = self.document_extractor_routes()
        urls = {"LOOM_DOCUMENT_EXTRACTOR_URL": self.document_extractor_url} | {
            f"LOOM_DOCUMENT_EXTRACTORS_JSON {key[:64]!r}": url for key, url in routes.items()
        }
        for name, url in urls.items():
            if url and not is_http_url(url):
                raise ValueError(f"{name} is not an http(s) URL")
        # A token for a URL no route names would leave that service on the shared
        # token without a word: refused, as is a token that is not a string.
        configured = {url.rstrip("/") for url in urls.values() if url}
        raw = self.document_extractor_tokens_json.strip()
        items = (
            json_map_items(raw, "document_extractor_tokens_json", strings_only=True) if raw else ()
        )
        token_urls = [url.rstrip("/") for url, _ in items]
        for i, url in enumerate(token_urls):
            if url in token_urls[:i]:  # `http://x` and `http://x/`: one token would be dropped
                raise ValueError(
                    f"LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON entry {i + 1} names the URL of an "
                    "earlier entry again"
                )
            if url not in configured:
                raise ValueError(
                    f"LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON entry {i + 1} names no configured "
                    "extractor URL (LOOM_DOCUMENT_EXTRACTOR_URL or LOOM_DOCUMENT_EXTRACTORS_JSON)"
                )
        return self


# ===== Mcp ====================================================================


class McpSettings(BaseModel):
    """The MCP transport: tool listing, lean results, session runs."""

    # loom_search drops knowledge hits below this cosine similarity (the
    # conversation leg's floor, applied to the knowledge leg).
    mcp_loom_search_knowledge_min_similarity: float = 0.30
    # loom_search's profile leg: sections the words missed pass by cosine
    # against `label\nvalue` at this hard floor. 0 = lexical only.
    mcp_loom_search_profile_min_similarity: float = 0.38
    # Cosine floor of loom_search's profile leg for a question about the user only (the
    # soft tier).
    mcp_loom_search_profile_soft_similarity: float = 0.30
    # Lead a profile section must have over the namespace's runner-up to pass loom_search's
    # soft tier.
    mcp_loom_search_profile_margin: float = 0.08
    # Seconds loom_search's tracker leg (similar issues and PRs) may take before
    # the answer goes without it.
    mcp_loom_search_tracker_timeout_s: Annotated[float, LIVE] = Field(default=3.0, gt=0)

    # Sub-floor rows in loom_search: "drop" serves only what clears the floor;
    # "readmit" (the memory.search default) pads top_k with below-threshold
    # rows the reader is told to ignore; "ids_only" pads with empty bodies.
    mcp_loom_search_floor_mode: Literal["drop", "readmit", "ids_only"] = "drop"
    # Precision floor for loom_search memory hits. Negative = auto (midpoint
    # of the embedder's calibrated noise floor and question→fact p25);
    # 0 disables.
    mcp_loom_search_precision_floor: float = -1.0
    # Extra margin over the precision floor for hits from another namespace.
    mcp_loom_search_foreign_margin: float = 0.08
    # MCP transport auth mode (the endpoint exposes one tool per wire op, so an
    # anonymous prober could otherwise enumerate every tool):
    #   "required"        — every JSON-RPC method requires a bearer.
    #   "discovery_only"  — initialize/tools/list/ping open; tools/call needs auth.
    #   "open"            — no auth on any method; a non-loopback bind refuses it.
    # Any other value fails at load: a mistyped mode must not boot as some mode.
    mcp_auth_mode: Literal["required", "discovery_only", "open"] = "required"

    # Which tools `tools/list` shows when a connection names no `?toolset=` (a request that
    # names one gets that one instead). Rosters are the frozensets in
    # server/operations/toolsets.py plus loom_search, loom_activate and loom_op (none on
    # "assistant", nor where "coding" lists the code tools alone); on every toolset but
    # "assistant" this is visibility only and every op stays callable by name over MCP and
    # /v1/*, except that loom_op on "readonly" routes read ops only.
    #   "core"      — (default) _MCP_CORE_OPS (+ _MCP_CODE_CORE_OPS when
    #                 mcp_code_tools is on).
    #   "coding"    — _MCP_CODING_OPS + _MCP_CODE_CORE_OPS; the plugin selects it
    #                 per request with `?toolset=coding`. A connection bound to a
    #                 repository lists the code tools alone when its URL carries
    #                 `schema_profile=compact`.
    #   "tracker", "tasks" — the tracker plane and the task inbox rosters.
    #   "atomic"    — CRUD + scratchpad + run ledger (_MCP_ATOMIC_OPS),
    #                 policy-shaped descriptions.
    #   "readonly"  — the "all" listing without the tools whose readOnlyHint is false;
    #                 loom_op routes read ops only.
    #   "assistant" — MCP_ASSISTANT_OPS only, and only those are callable on a connection
    #                 that resolves to it. Not a server-wide read-only switch: a request
    #                 naming another toolset gets it, and the token is the boundary.
    #   "all"       — the stable ops plus the experimental ops the core or atomic
    #                 roster lists; the other experimental ops stay callable by name,
    #                 and _MCP_HIDDEN_OPS are never listed, the two upload ops under
    #                 mcp_code_upload_tools aside.
    # An unknown value is "core".
    mcp_toolset: str = "core"
    # tools/list schema profile: "standard" (curated prose + inputSchema),
    # "full" (+ outputSchema) or "compact" (first paragraph, argument tree).
    # Per request: `?schema_profile=`.
    mcp_schema_profile: Annotated[Literal["standard", "full", "compact"], CaseFolded] = "standard"
    # "auto" loads source lookups upfront for the coding toolset. A comma-separated
    # list overrides the toolset defaults. Empty leaves loading to the host.
    mcp_always_load_tools: str = "auto"
    # Seconds without a tool call after which the mcp_session_run_sweep worker
    # closes an MCP session's implicit run (one per token and `Mcp-Session-Id`,
    # begun on the first run-scoped tool call); with no background workers
    # anywhere, idle runs stay open. At least 60: each web process re-checks its
    # cached run once a minute (mcp_runs.CHECK_INTERVAL_S), so a shorter window
    # would close runs a process still treats as open.
    mcp_session_run_idle_seconds: int = Field(default=1800, ge=60)
    # Seconds without a request naming it after which the mcp_session_run_sweep worker
    # closes a run a client opened with `run.begin` and never completed (outcome `none`,
    # its memories kept); 0 never closes one. Longer than `mcp_session_run_idle_seconds`:
    # a closed session run re-opens on its next call, a client's does not.
    run_idle_close_seconds: int = Field(default=14400, ge=0)
    # A rate-limited tool call waits out its Retry-After once and re-checks
    # before returning RATE_LIMITED (MCP clients don't retry). This is the
    # longest Retry-After, seconds, that one retry waits out; a longer hint is
    # refused at once, and 0 refuses every limited call at once.
    mcp_ratelimit_retry_max_wait_s: float = 2.0

    # List code.* tools on the MCP surface (core toolset union). Off = code
    # ops are HTTP/SDK-only.
    mcp_code_tools: bool = False
    # Serve the compiler-tier upload ops (code.scip_ingest, code.scip_status) over MCP, which
    # hides both when off. On, an upload is accepted, on every transport, only for a
    # namespace that has a repository entry.
    mcp_code_upload_tools: bool = False
    # Serve Loom's memory and code skills over MCP (the `io.modelcontextprotocol/skills`
    # extension) to a client that declares it, each on a connection that lists the tool
    # the skill routes to; never on the Claude Code plugin's connection. Off: the
    # extension is not declared and `skills/list` and `skills/get` are unknown methods.
    mcp_skills_enabled: bool = True


# ===== Memory =================================================================


class MemorySettings(BaseModel):
    """The memory plane outside search/ask/extraction: writes, conflicts, lifecycle, workers."""

    # ---- governed definitions ----
    # Most shared definitions a namespace holds; a promotion past it is refused. Also how
    # many definitions memory.definitions.disputes compares, the first by key
    # (docs/concepts/identities-and-namespaces.md).
    memory_shared_definitions_max: Annotated[int, LIVE] = Field(default=500, ge=1)
    # How much longer memory.search waits for its term leg once the other legs are done,
    # and knowledge.search for its `glossary` match once its ordinary search is done; past
    # it nothing is added (docs/concepts/identities-and-namespaces.md).
    memory_term_leg_wait_ms: Annotated[int, LIVE] = Field(default=100, ge=1)

    # ---- prompt safety and search priors ----
    # Cap on memory.search's metadata priors (confidence, soft tag/category) so
    # they break ties instead of re-ranking. 0.0 = uncapped; a request's
    # `prior_cap` overrides it.
    memory_prior_cap: float = 0.08
    # Memory bodies in every synthesis and extraction prompt sit between
    # nonce-carrying data markers (server/memory/domain/prompt_fence.py).
    # Key for the fence nonce, HMAC(secret, prompt): an identical prompt renders
    # identically (the response cache keys on it) while a memory author cannot
    # predict the closing marker. "" = derive from jwt_secret.
    prompt_fence_secret: str = ""

    # ---- scratchpad ----
    # Characters each injected working-memory block renders before it is cut with "(truncated)".
    memory_scratchpad_max_chars: int = Field(default=2000, ge=1)
    # Seconds a working_memory.set, append, replace or delete waits for another write to the
    # same block to finish; past it the write answers 503 and writes nothing.
    working_memory_lease_wait_s: Annotated[float, LIVE] = Field(default=1.0, gt=0)

    # ---- pre-edit block ----
    # Tokens (4 characters each) memory.for_file gives its decision and constraint rows, which
    # print whole outside token_budget; a row past it is left out and named.
    memory_for_file_whole_tokens: Annotated[int, LIVE] = Field(default=1500, ge=50, le=4000)

    # ---- scoped memories ----
    # Seconds with no run open in a session lineage after which its session-only memories
    # have ended (labelled, listed by applies="ended", counted weekly); at least an hour.
    memory_session_scope_idle_seconds: int = Field(default=86400, ge=3600)

    # ---- instruction files ----
    # Rows of loom.memory one locate statement of memory.instructions_sync may read; past it
    # the ids it looks up stay unmatched and the answer notes locate_too_broad.
    memory_instructions_locate_max_rows_to_read: Annotated[int, LIVE] = Field(
        default=10_000_000, ge=1
    )

    # ---- deployment-specific names the fact filters recognise ----
    # Comma-separated names of the people whose sessions this deployment records
    # ("jane,jane doe"). The junk-fact filters read "Jane ran a command …" like
    # "The user ran a command …". Empty = only the generic actors (user, assistant,
    # Claude, the agent).
    memory_quality_actor_names: str = ""
    # Regex (case-insensitive) matching the host name of another agent session on
    # this deployment ("build-[0-9]+"); a fact whose subject is such a peer is
    # coordination chatter, not a durable fact. Empty = no host pattern.
    memory_quality_peer_host_pattern: str = ""

    # ---- write-path contracts and reinforcement ----
    # Negative memory.outcome signals after which a memory is quarantined
    # (status 'rejected', excluded from search). 0 = off: negatives stay
    # audit-only.
    memory_negative_demote_threshold: int = 0
    # Recall-equivalents one `used` event (run.complete memories_used,
    # memory.outcome "used") adds to search-side reinforcement; the boost
    # follows use, not exposure. 0 = recorded, not reinforcing.
    memory_used_reinforcement_weight: int = 2
    # Recall-equivalents one `harm` event (a relied-on row in a run that ended
    # badly) subtracts. Floored at the write-time base: harm cancels earned
    # reinforcement, never ranks below cosine and never deletes. None = the
    # `used` weight; 0 = counted in memory.health, not charged.
    memory_harm_reinforcement_weight: int | None = None
    # Recall-equivalents one `used_cited` event (memory.ask crediting the keys
    # its answer cited) adds; `used` stays for labels an agent wrote. None =
    # the `used` weight; 0 = recorded, not ranking.
    memory_used_cited_reinforcement_weight: int | None = None
    # Days a consumer's closer keeps its run-less reads credited.
    memory_reinforcement_closer_window_days: int = 14
    # Seconds one (org, consumer) closer answer is cached per worker.
    memory_reinforcement_closer_cache_seconds: int = 300
    # memory.list rows per call for a token below writer on the namespace; it
    # pages with `offset` (wire cap stays 1000). 0 = no viewer cap.
    memory_list_viewer_limit: int = 100
    # Whether an answer for another time reports where the namespace's retained history
    # starts (`coverage.kinds[].retained_from`). On, each such read computes the oldest
    # version of the namespace, which reads the namespace's whole version range; off, the
    # read only checks that the history reaches the time asked.
    past_time_retained_from: bool = False
    # Characters of complete source facts included in an extractive session digest;
    # 0 = the built-in 3000. Facts are never clipped to fit.
    memory_session_digest_max_input_chars: int = 3000
    # Raw digest candidates per query while filling listing, outline and export rows.
    memory_digest_listing_page_size: int = Field(default=256, ge=1, le=2000)
    # Queries allowed to find enough proven digests; exhaustion answers BACKEND_UNAVAILABLE.
    memory_digest_listing_max_pages: int = Field(default=256, ge=1)
    # content_excerpt ceiling for answer-bearing facts (question_topic set)
    # when memory_capture_structured_answers is on, so an enumerated answer
    # is not clipped mid-list; every other fact keeps EXCERPT_LIMIT (1,200 chars).
    memory_structured_answer_excerpt_limit: int = 4096
    # A searchable memory.set value serializing longer than this many chars
    # gets one advisory line (the write still lands): only the first
    # EXCERPT_LIMIT chars are embedded, and past the embedder's 8,191-token cap
    # nothing is. 30,000 chars ≈ 8k tokens. 0 disables.
    memory_value_advisory_chars: int = 30_000

    # ---- conflict detection ----
    # memory.set flags a write `conflicted` when an active peer in the same
    # (org, namespace, memory_type) sits at cosine ≥ this. Tuned
    # for text-embedding-3-*; 1.0 disables. Per-namespace override:
    # loom.namespaces.conflict_threshold.
    conflict_threshold: float = 0.85
    # The conflict resolver: a leader-only worker that judges each write marked for it
    # (a live peer of its type at cosine >= memory_conflict_resolver_min_similarity, or
    # flagged `conflicted`) against its nearest peers in one LLM call, then retires,
    # flags or clears. Unset, it is resolved at load: off when the LLM provider or
    # conflict_resolver_model's provider is `fake`, else on (without the key, writes are
    # marked and judged once it is set); true / false force it. ~$0.005 per judged write
    # on gpt-6.1-sol.
    memory_conflict_resolver_enabled: bool = False
    # Peers down to this cosine (same memory_type) mark a write for the resolver and
    # join the cluster it is judged in. The cosine `conflicted` flag stays at the
    # conflict threshold. A peer at this cosine or above can be an update of the row;
    # below it, almost never.
    memory_conflict_resolver_min_similarity: float = Field(default=0.60, gt=0.0, le=1.0)
    # Most peers judged with a row in one call, nearest first.
    memory_conflict_resolver_max_peers: Annotated[int, LIVE] = Field(default=8, ge=1, le=8)
    # An update at or above this confidence retires the older row (auto_reinforce, newest_wins);
    # one between the flag confidence and this is flagged for review.
    memory_conflict_resolver_retire_confidence: float = Field(default=0.98, ge=0.0, le=1.0)
    # An update or a contradiction at or above this confidence acts: it flags the pair for
    # review, or retires where the retire confidence and the policy allow; below it, it
    # changes nothing. Between the clear confidence and the retire confidence.
    memory_conflict_resolver_flag_confidence: float = Field(default=0.95, ge=0.0, le=1.0)
    # Below this confidence a verdict changes nothing. At or above it a compatible
    # verdict clears the pair's flag.
    memory_conflict_resolver_clear_confidence: float = Field(default=0.90, ge=0.0, le=1.0)
    # Marked rows read per batch; a full batch with no errors is followed at once by the
    # next, for up to memory_conflict_resolver_burst_seconds of a pass.
    memory_conflict_resolver_batch: Annotated[int, LIVE] = Field(default=40, ge=1)
    # Rows already `conflicted` that no resolver judged (a cosine flag, or an older build's
    # judge) re-checked per pass, after the marked rows. 0 = no re-check.
    memory_conflict_resolver_recheck_batch: Annotated[int, LIVE] = Field(default=8, ge=0)
    # The share of a namespace's daily LLM cost cap the conflict resolver may spend,
    # counted over its own calls; the rest stays for the requests.
    memory_conflict_resolver_cap_share: Annotated[float, LIVE] = Field(default=0.25, gt=0.0, le=1.0)
    # Days a write stays owed a judgement: an owed row older than this is no longer judged,
    # and stays as it was written.
    memory_conflict_resolver_max_owed_age_days: Annotated[int, LIVE] = Field(default=30, ge=1)
    # Rows of a pass judged at once (LLM calls in flight). 1 judges them one at a time;
    # doubling it roughly doubles the rows judged a minute, up to the provider's rate limit.
    memory_conflict_resolver_concurrency: int = Field(default=8, ge=1)
    # Seconds the resolver waits after a pass before the next one; at least 1.
    memory_conflict_resolver_interval_seconds: float = Field(default=10.0, ge=1.0)
    # Seconds a conflict-resolver pass may run before the supervisor abandons it.
    memory_conflict_resolver_max_pass_seconds: float = Field(default=600.0, gt=0)
    # Seconds a pass whose owed read came back full keeps reading the next batch at once; a
    # short read ends it. 0 = one batch a pass. At most half of
    # memory_conflict_resolver_max_pass_seconds, so a pass ends before its deadline.
    memory_conflict_resolver_burst_seconds: float = Field(default=300.0, ge=0)
    # Times a row is judged and left owed (a flagged peer the answer leaves out, an error
    # after the call) before it is stamped, errored: each is a paid call.
    memory_conflict_resolver_max_attempts: Annotated[int, LIVE] = Field(default=3, ge=1)
    # Seconds the resolver waits after a pass the model, the locks or a provider outage
    # stopped, and a namespace whose rows got the same refusal row after row waits alone.
    memory_conflict_resolver_pause_after_stop_seconds: Annotated[float, LIVE] = Field(
        default=300.0, ge=0
    )
    # Seconds before the re-check of unjudged `conflicted` rows runs again once its read
    # came back short; the read scans every `conflicted` row.
    memory_conflict_resolver_recheck_idle_seconds: Annotated[float, LIVE] = Field(
        default=300.0, ge=0
    )
    # Entries per bulk call that get the conflict check; later entries are written unchecked
    # and counted. 0 = none are checked. memory.import checks every entry whatever this says.
    bulk_conflict_check_max_entries: int = 200
    # Supersession pairs one bulk write follows on the triple plane in the request; the
    # rest are recorded for the projection repair to follow. 0 = the repair follows all.
    memory_bulk_follow_max_pairs: Annotated[int, LIVE] = Field(default=1024, ge=0)
    # Similarity reads one request runs at once (at least 1): a bulk write's conflict
    # checks and value-update peer reads, and a coding capture's reads of the stored
    # memories nearest its facts.
    bulk_conflict_check_concurrency: int = Field(default=8, ge=1)

    # Cosine ≥ this with a canonical-form mismatch marks a write 'duplicate'
    # with a duplicate_of pointer instead of 'conflicted'. Per-namespace
    # override: loom.namespaces.duplicate_threshold.
    duplicate_threshold: float = 0.97

    # ---- blacklist cache ----
    # Blacklist cache invalidation: in-process invalidate_cache(), a one-row
    # CH version watermark (loom.blacklist_version) polled at most every check
    # interval (bounds cross-replica lag), and a hard TTL backstop. No Redis.
    blacklist_version_check_interval_seconds: float = 2.0
    # Seconds after which the blacklist cache reloads regardless of the version watermark.
    blacklist_cache_ttl_seconds: int = 300

    # ---- workers ----
    # Periodically re-run the embedder calibration probe so thresholds follow a
    # silently revised embedder. Fake providers skip.
    recalibration_enabled: bool = True
    # Seconds between embedder calibration probes.
    recalibration_interval_seconds: int = 7 * 24 * 3600
    # Calibrate a code namespace once it is embedded and has no calibration under the
    # served embedder (a first embed, or an embedder change), or holds one recorded as
    # taken from the fixed corpus that its chunks have outgrown (a new chunk-stage stamp);
    # a row from before the record is kept. One namespace a pass.
    code_calibration_enabled: bool = False
    # Seconds between code calibration passes.
    code_calibration_interval_seconds: int = 3600

    # Rows of loom.memory one step of a repair walk reads: the embedding worker's orphan
    # scan, the entity extractor's backlog read and the integrity census walk every org's
    # memories in slices of this many rows of the sort key, one slice a pass or step.
    repair_slice_rows: Annotated[int, LIVE] = Field(default=50_000, ge=1)
    # Seconds from the start of one repair walk to the start of the next. A walk over a
    # small table ends within a few passes and the next waits out the rest; a longer walk
    # starts the next at once. 0 = at once.
    repair_walk_interval_seconds: Annotated[int, LIVE] = Field(default=1800, ge=0)

    # Seconds between the entity extractor's mirror divergence heal, a
    # FINAL-to-FINAL join of loom.memory and loom.memory_embeddings (343 GB/day
    # if run every pass). Divergence arrives a few rows a day.
    entity_heal_interval_seconds: int = 900

    # Retry best-effort projections (chunks, evidence links, graph side tables)
    # that failed after the primary write. Bounded and idempotent; unsupported
    # ones stay in ops.projection_failures.list.
    projection_repair_enabled: bool = True
    # Seconds between projection repair passes.
    projection_repair_interval_seconds: int = 300
    # Recorded projection failures one pass retries (at least 1).
    projection_repair_max_failures_per_pass: int = Field(default=25, ge=1)

    # Fold loom.memory_usage_totals onto the search reinforcement boost and, under
    # the Postgres authority, the usage counter rows, which memory.get,
    # memory.bulk_get and memory.list by score serve; off, those freeze at their last
    # fold. Other reads of the usage counters take the totals.
    usage_fold_enabled: bool = True
    # Seconds between usage-fold passes; under the Postgres authority, how far the
    # usage counters of memory.get, memory.bulk_get and memory.list by score can lag
    # the totals.
    usage_fold_interval_seconds: int = Field(default=300, ge=1)
    # Seconds between usage-fold passes while the last one stopped at its time budget
    # with rows left, instead of `usage_fold_interval_seconds`.
    usage_fold_behind_interval_seconds: int = Field(default=10, ge=1)
    # Seconds the usage fold keeps re-reading behind the earliest read of its last pass:
    # a usage event a replica shows later than this after it was stamped is folded only
    # by its memory's next event (under the Postgres authority, by the reconcile walk).
    # 1 re-reads the boundary second alone.
    usage_fold_visibility_lag_seconds: Annotated[int, LIVE] = Field(default=120, ge=1)
    # Seconds from the start of one usage reconcile walk to the start of the next, under
    # the Postgres authority.
    usage_reconcile_interval_seconds: Annotated[int, LIVE] = Field(default=86400, ge=3600)
    # Rows of loom.memory_usage_totals' sort key one step of the usage reconcile walk
    # reads.
    usage_reconcile_slice_rows: Annotated[int, LIVE] = Field(default=100_000, ge=1)

    # Seconds between sweeps of the graph relink worker, which links each fact a memory
    # holds by its key's link alone to the memory's row, and gives a row link written
    # without its row's sort key that key (at least 60).
    graph_relink_interval_s: int = Field(default=3600, ge=60)

    # Re-emit, with a tombstone, vector rows still live after their loom.memory
    # row was tombstoned or erased, so search stops offering them. Bounded per
    # pass; loom.integrity.orphan_vectors should read 0 between passes.
    orphan_vector_reconcile_enabled: bool = True
    # Seconds between orphan vector reconcile passes.
    orphan_vector_reconcile_interval_seconds: int = 600
    # Orphaned keys one pass re-emits tombstones for (at least 1).
    orphan_vector_reconcile_max_keys_per_pass: int = Field(default=500, ge=1)
    # Seconds a write's memory row and embedding row may land apart before a repair
    # takes one without the other for broken. Two workers read it: the orphan vector
    # reconcile leaves a younger unmatched embedding alone (not a deletion), and the
    # embedding worker's orphan scan leaves alone a younger memory whose key holds no
    # embedding row, or one of other text (not a failed write).
    orphan_vector_reconcile_grace_seconds: int = 600

    # ---- procedures ----
    # `procedure.evolve` quarantines a procedure whose trace log ends in this
    # many consecutive failed runs (out of procedure.match and the pack until a
    # run succeeds). 0 = off.
    procedure_strike_limit: int = 3

    # ---- consolidation ----
    # Clusters merged concurrently by memory.consolidate; 1 = sequential.
    consolidation_merge_concurrency: int = 4

    # Fold a user's durable preference/decision memories into a versioned
    # profile section (memory_type='profile') for profile.render /
    # context.pack; skipped when refreshed within the cooldown. LLM calls;
    # namespace opt-in via consolidation_enabled.
    profile_consolidation_enabled: bool = False
    # Seconds between profile fold passes.
    profile_consolidation_interval_seconds: int = 6 * 3600
    # Users (org, namespace, user_id) one pass folds, most preference/decision rows first.
    profile_consolidation_max_identities_per_pass: int = 10
    # Live preference/decision memories a user needs before a profile is folded.
    profile_consolidation_min_memories: int = 5
    # Memories read into one fold, highest confidence then newest first.
    profile_consolidation_memory_limit: int = 100
    # Seconds after a profile section is written before it is folded again.
    profile_consolidation_cooldown_seconds: int = 24 * 3600
    # `memory_key` of the folded profile row.
    profile_consolidation_label: str = "consolidated_profile"

    # ---- structured profiles ----
    # Run the worker that builds each user's structured profile in the namespace's
    # schema (LLM calls, only where `profile_schema.set` set one).
    structured_profile_enabled: bool = True
    # Seconds between structured profile passes. Above 0.
    structured_profile_interval_seconds: int = Field(default=120, gt=0)
    # Seconds the structured profile worker waits after a pass that reached every
    # namespace with a schema and took no user. Above 0.
    structured_profile_idle_interval_seconds: int = Field(default=600, gt=0)
    # Seconds one namespace's scan for users behind their structured profile may run;
    # past it the scan fails and the namespace backs off. Above 0.
    structured_profile_scan_timeout_seconds: Annotated[int, LIVE] = Field(default=60, gt=0)
    # Bytes of memory one namespace's structured profile scan may use (ClickHouse
    # max_memory_usage). At least 1 MiB.
    structured_profile_scan_max_memory_bytes: Annotated[int, LIVE] = Field(
        default=4 * 1024**3, ge=1024**2
    )
    # Structured profiles one pass builds; the namespaces in each page the pass reads
    # share it equally, and the pass reads on while budget is left. At least 1.
    structured_profile_max_users_per_pass: Annotated[int, LIVE] = Field(default=20, ge=1)
    # Seconds a structured profile pass may run before the supervisor abandons it;
    # it takes no user in the second half. Above 0.
    structured_profile_max_pass_seconds: float = Field(default=600.0, gt=0)
    # Memories read into one structured profile build, highest confidence then newest
    # first. At least 1.
    structured_profile_memory_limit: Annotated[int, LIVE] = Field(default=100, ge=1)
    # Seconds after a structured profile is built before new memories rebuild it; a
    # schema change or a deleted source skips this wait. 0 rebuilds on the next pass.
    structured_profile_cooldown_seconds: Annotated[int, LIVE] = Field(default=600, ge=0)
    # Seconds a user or namespace whose structured profile build failed waits before
    # the first retry; each further failure doubles it. Above 0.
    structured_profile_backoff_base_seconds: Annotated[int, LIVE] = Field(default=300, gt=0)
    # Longest wait, in seconds, of a user or namespace whose structured profile build
    # keeps failing. Above 0.
    structured_profile_backoff_cap_seconds: Annotated[int, LIVE] = Field(default=6 * 3600, gt=0)
    # Seconds a refused or cut-off structured profile build waits before it is tried
    # again with nothing changed. Above 0.
    structured_profile_refusal_retry_seconds: Annotated[int, LIVE] = Field(default=6 * 3600, gt=0)
    # Seconds a namespace's scan for users behind their structured profile serves
    # later passes before it is run again. Above 0.
    structured_profile_scan_max_age_seconds: Annotated[int, LIVE] = Field(default=600, gt=0)
    # `memory_key` of the structured profile row.
    structured_profile_label: str = "structured_profile"

    # ---- reflection distillation ----
    # Reflection distillation: label recent sessions that carry no outcome
    # (positive / negative / unclear into loom.session_outcomes_by_user), pair each
    # confidently failed session with its nearest successful one and distil
    # the difference into one hidden `reflection` memory. LLM calls; sessions
    # labelled through run.complete are not re-judged.
    reflection_distill_enabled: bool = False
    # Seconds between reflection distillation passes.
    reflection_distill_interval_seconds: int = 3600
    # Days back a pass looks for unlabelled sessions and for failed sessions to contrast.
    reflection_distill_lookback_days: int = 14
    # Sessions one pass sends to the outcome labeller.
    reflection_distill_max_judged_per_pass: int = 40
    # Failed sessions one pass tries to pair and distil.
    reflection_distill_max_contrasts_per_pass: int = 10
    # A judged label below this confidence neither pairs nor is paired with.
    reflection_distill_min_confidence: float = 0.7
    # Cosine floor between the failed and the successful summary; below it the
    # sessions were not about the same thing.
    reflection_distill_min_pair_similarity: float = 0.55
    # Hours the labeller waits on a session whose run is still active, so the label reads
    # how the run ended; a run active longer is judged as it stands, and 0 never waits.
    reflection_distill_active_run_wait_hours: int = Field(default=24, ge=0)
    # Pages of `reflection_distill_max_judged_per_pass` unlabelled sessions one pass reads at
    # most; a session waiting on its run is read but takes no judged slot.
    reflection_distill_max_pages_per_pass: int = Field(default=5, ge=1)

    # ---- entity extraction ----
    # Async LLM entity tagging of memory rows (fills `entities` for search's
    # entity match); off the memory.set hot path.
    entity_extract_enabled: bool = True
    # Seconds between entity extraction passes that found work.
    entity_extract_interval_seconds: int = 60
    # Sleep after an entity extraction pass that found no unentitied row.
    entity_extract_idle_interval_seconds: int = 300
    # Window, seconds, of recent memories each pass reads for untagged rows; older ones
    # are found by the walk over every memory (`repair_slice_rows`). 0 = no windowed read.
    entity_extract_recent_seconds: int = 7200
    # Rows one entity extraction pass works on: the recent rows first, then backlog keys.
    entity_extract_pass_rows: Annotated[int, LIVE] = Field(default=40, ge=1)
    # Values one entity extraction model call carries at most, all of one namespace, user
    # and session.
    entity_extract_call_rows: Annotated[int, LIVE] = Field(default=20, ge=1)
    # Entity extraction model calls one pass has in flight at once.
    entity_extract_call_concurrency: Annotated[int, LIVE] = Field(default=1, ge=1)
    # Seconds an entity extraction pass may run before the supervisor cancels it; it sends
    # no new group of values to the model in the second half and cuts the calls still
    # running at three quarters. 0 = four intervals, kept between 60 and 900 s.
    entity_extract_max_pass_seconds: float = Field(default=0.0, ge=0)

    # ---- dedup and expiry ----
    # Bulk-path exact dedup. "session" = a byte-identical value is skipped only
    # under the same key in the same session. "identity" = a live row anywhere
    # in (org, namespace, agent, user_id) with the same content_sha256 is the
    # fact; the entry becomes an `evidence` reinforcement of it, named in
    # `identity_duplicates`.
    memory_bulk_dedup_scope: Literal["session", "identity"] = "identity"

    # Apply each expired row's `on_expire` (tombstone | demote | anonymize) as a
    # version row. Reads already hide expired rows; the sweep records it.
    memory_expiry_sweep_enabled: bool = True
    # Seconds between expiry sweep passes.
    memory_expiry_sweep_interval_seconds: int = 300
    # Expired rows one sweep pass applies.
    memory_expiry_sweep_batch_size: int = 500
    # `demote` multiplies confidence by this factor, never below
    # `memory_expiry_demote_floor`.
    memory_expiry_demote_factor: float = 0.5
    # Lowest confidence a `demote` (expiry or run.complete) leaves on a row.
    memory_expiry_demote_floor: float = 0.05

    # ---- classify endpoint ----
    # Seconds a namespace's classify_endpoint may take to answer a write's
    # classification; past it the write keeps the caller's memory_type.
    memory_classify_timeout_s: Annotated[float, LIVE] = Field(default=8.0, gt=0)
    # Comma-separated hostnames or IP literals, no port, a classify_endpoint may reach on a
    # private address and over http, on any port: list only a host that serves nothing else.
    memory_classify_private_hosts: str = ""

    def memory_classify_private_host_set(self) -> frozenset[str]:
        return ascii_host_set(self.memory_classify_private_hosts)

    @model_validator(mode="after")
    def _check_classify_private_hosts(self) -> MemorySettings:
        refusal = host_list_refusal(
            "LOOM_MEMORY_CLASSIFY_PRIVATE_HOSTS", self.memory_classify_private_hosts
        )
        if refusal:
            raise ValueError(refusal)
        return self

    # ---- delete-version checks ----
    # Run the delete_version_check worker, which finishes the memory.delete_version checks a
    # 503 left owed (False: only a retry of the delete finishes them).
    delete_version_check_enabled: bool = True
    # Seconds between delete_version_check passes while checks are owed.
    delete_version_check_interval_seconds: int = Field(default=60, gt=0)
    # Seconds between delete_version_check passes that found none.
    delete_version_check_idle_interval_seconds: int = Field(default=300, gt=0)
    # Seconds a delete-version check is left to the delete that owes it before a pass runs it.
    delete_version_check_grace_seconds: int = Field(default=60, ge=0)
    # Delete-version checks one delete_version_check pass runs.
    delete_version_check_batch_size: int = Field(default=200, ge=1)

    # ---- namespace health, knowledge graph, communities ----
    # Seconds after which a namespace's health summary is re-audited in the background (after
    # a failed lookup, at most `memory_namespace_health_failure_ttl_s`); the cached summary
    # serves the pack meanwhile, up to twice that age. 0 disables the summary and
    # its pack section.
    namespace_health_ttl_seconds: int = 3600
    # Vector rows past which a namespace's writes note `namespace_over_scan_ceiling` on
    # `degraded` and namespace.audit flags it; 0 = off.
    namespace_scan_ceiling_rows: Annotated[int, LIVE] = Field(default=1_000_000, ge=0)
    # Vector rows (every memory_embeddings row of the namespace, about two a memory) past
    # which a memory.search or memory.search_trace that reads the whole namespace answers
    # 422 SCOPE_TOO_LARGE and a search with namespace_scope taken_up that reads its
    # namespaces whole leaves a taken-up namespace unread; 0 = off. Separate from
    # `namespace_scan_ceiling_rows`, which only flags writes and may be set lower.
    search_scope_ceiling_rows: Annotated[int, LIVE] = Field(default=1_000_000, ge=0)
    # Seconds each process keeps a namespace's vector row count for the
    # `namespace_scan_ceiling_rows` flag and the `search_scope_ceiling_rows` bound before
    # counting again.
    namespace_scan_size_ttl_s: Annotated[int, LIVE] = Field(default=300, gt=0)
    # Namespaces whose vector row count each process keeps for the
    # `namespace_scan_ceiling_rows` flag and the `search_scope_ceiling_rows` bound; past it
    # the count read least recently goes.
    namespace_scan_size_max_namespaces: Annotated[int, LIVE] = Field(default=4096, gt=0)
    # Vector row counts for the `namespace_scan_ceiling_rows` flag and the
    # `search_scope_ceiling_rows` bound running at once per process; a write or search that
    # finds this many skips its refresh.
    namespace_scan_size_max_counts: Annotated[int, LIVE] = Field(default=8, gt=0)
    # Label-propagation communities over the entity co-occurrence graph, per
    # namespace, into loom.entity_communities (read by namespace.taxonomy and
    # graph-mode expansion). A CPU pass over every namespace's edges.
    entity_communities_enabled: bool = False
    # Seconds between walks of the namespaces: the wait after the pass that reaches the end.
    entity_communities_interval_seconds: int = 6 * 3600
    # Seconds between community passes while a walk of the namespaces is unfinished (a
    # pass stops at three quarters of its deadline), instead of
    # `entity_communities_interval_seconds`.
    entity_communities_behind_interval_seconds: int = Field(default=60, ge=1)
    # Entity pairs read per namespace, strongest first; past it the rest are dropped and
    # the namespace is reported truncated.
    entity_communities_max_edges: int = 200_000
    # A pass covers the namespaces with consolidation_enabled plus those whose
    # graph was walked (facts.traverse / related / path, namespace.taxonomy)
    # within this many days; 0 = the opted-in set only.
    entity_communities_walked_days: int = 14
    # Leave the top fraction of entities by degree out of the partition, so
    # generic tokens cannot fuse the graph into one community. A graph under 500
    # entities drops none.
    # 0 = keep every entity.
    entity_communities_hub_drop_fraction: float = 0.002
    # When one community holds more than this share of a namespace's entities,
    # double `entity_communities_hub_drop_fraction` and re-partition, up to
    # `entity_communities_hub_drop_max_fraction`
    # (a code corpus parted at 0.016, 2.9%). 0 = fixed fraction.
    entity_communities_giant_share: float = 0.5
    # Largest `entity_communities_hub_drop_fraction` the re-partition doubles up to (four
    # doublings from its default); a graph still fused here is written as is and counted
    # in the pass outcome.
    entity_communities_hub_drop_max_fraction: float = 0.032
    # Co-occurrence count an entity pair needs to count as an edge.
    entity_communities_min_co_occur: int = 1
    # ---- bulk contextualization ----
    # memory.bulk_set honours contextualize=true (embed a chunk with its
    # context) only when allowed; `memory_bulk_contextualize_concurrency` bounds the
    # per-entry model calls, `memory_bulk_contextualize_max_entries` caps one call's spend.
    memory_bulk_contextualize_allowed: bool = True
    # Context model calls one bulk_set runs at once.
    memory_bulk_contextualize_concurrency: int = Field(default=8, ge=1)
    # A bulk_set with more pending entries than this is not contextualized at all.
    memory_bulk_contextualize_max_entries: int = Field(default=200, ge=1)
    # ---- graph walks (facts.traverse) ----
    # Relative hub rule: hold a reached node when the edge that reached it is at
    # most this share of the node's degree (via_co_occur / degree). Scale-free.
    # 0 = off; a request's `hub_share` overrides it.
    facts_traverse_hub_share: float = 0.01
    # What facts.traverse's per-hop trim ranks by: `co_occur` (most
    # co-mentioned pairs), `specificity` (via_co_occur / degree; request option
    # only, it fills hop 1 with singletons) or `cosine` (via_co_occur /
    # sqrt(degree)).
    facts_traverse_rank_by: Annotated[Literal["co_occur", "specificity", "cosine"], CaseFolded] = (
        "cosine"
    )

    # ---- sensitivity and provenance ----
    # With no explicit `sensitivity`, detect it from the value with regexes:
    # credential shapes, card numbers, SSNs and stated PINs -> 'high' (never
    # embedded, key-only reads, audited); email/phone/IBAN -> 'medium' (embedded,
    # labelled). Off = every row stays ''.
    memory_sensitivity_autodetect: bool = True
    # `medium`/`high` rows get expires_at = now + N days on the set and bulk
    # paths (a shorter caller expiry wins) and, if the caller set none, this
    # on_expire. 0 = off.
    memory_sensitive_retention_days: int = 0
    # `on_expire` given to a sensitive row whose caller set none.
    memory_sensitive_on_expire: Literal["tombstone", "demote", "anonymize"] = "anonymize"
    # Daily sweep: re-label live rows written `sensitivity = ''` by a path that
    # skipped the detector, as a new version per row; `high` rows' embeddings
    # are tombstoned, never ALTER UPDATE. Covers the trailing window; the
    # backlog is `loom sensitivity-sweep --apply`.
    sensitivity_sweep_enabled: bool = True
    # Seconds between sensitivity sweep passes.
    sensitivity_sweep_interval_seconds: int = 86400
    # Days back the sensitivity sweep re-labels rows created in.
    sensitivity_sweep_window_days: int = 2
    # Rows one sensitivity sweep pass re-labels, and the keys per page it reads
    # (at least 1).
    sensitivity_sweep_max_rows_per_pass: int = Field(default=500, ge=1)
    # Pages one sensitivity sweep pass reads at most, each of
    # `sensitivity_sweep_max_rows_per_pass` keys (1 to 1000).
    sensitivity_sweep_pages_per_pass: Annotated[int, LIVE] = Field(default=10, ge=1, le=1000)
    # Shapes the sensitivity sweep applies (comma-separated: credential, email, phone,
    # other); every high row is `credential`; `phone` and `other` (IBAN-only rows) are
    # left to the operator's `loom sensitivity-sweep --apply`.
    sensitivity_sweep_shapes: str = "credential,email"
    # Tag rows mentioning a protected attribute or common proxy with
    # `attribute:<class>` at write time (gender, religion, health, age, family,
    # income, ethnicity, sexuality, politics). A label, never a gate; the
    # profile fold leaves such rows out.
    memory_attribute_tagging: bool = True
    # ---- copy rules ----
    # Scheduled and requested runs of copy rules: a run made with nobody signed in, on
    # the authority of the rule's owner. Off: the schedule's worker runs no rule from
    # its next pass on, and a service account's `memory.copy_rule.run` is refused; an
    # owner's consent to a schedule is still stored, and the owner still runs the rule
    # by hand.
    copy_rule_runs_enabled: Annotated[bool, LIVE] = True
    # Most scheduled runs one pass of the copy rule schedule worker makes (1 to 1000);
    # the rules left are due at its next pass, the longest due first.
    copy_rule_runs_max_runs_per_pass: Annotated[int, LIVE] = Field(default=50, ge=1, le=1000)
    # Seconds after which a pass of the copy rule schedule worker starts no further run
    # (1 to 600). A run in flight ends inside its claim, so the pass ends inside its
    # deadline.
    copy_rule_runs_pass_seconds: Annotated[int, LIVE] = Field(default=60, ge=1, le=600)
    # Seconds the copy rule schedule worker waits, instead of its 900, after a pass that
    # stopped at a bound with due rules left and moved them (1 to 900).
    copy_rule_runs_behind_interval_seconds: int = Field(default=60, ge=1, le=900)
    # ---- code-linked memories ----
    # Link memories to the code they name (symbols and files of the repository
    # their `repo:` tag or code namespace names) and keep the links current as the
    # code changes; the namespace's `code_change_policy` decides how reads treat a
    # memory whose code is removed or changed. Off stops linking and rechecks; reads
    # still show the stored states but no longer hide a memory, as nothing keeps them
    # current.
    memory_code_links_enabled: bool = True
    # Seconds between link passes.
    memory_code_links_interval_seconds: int = 60
    # Seconds a code-links pass may run before the supervisor abandons it.
    memory_code_links_max_pass_seconds: float = Field(default=600.0, gt=0)
    # Rows per page of memory writes to link or pending links to recheck (at least 1).
    memory_code_links_batch: int = Field(default=500, ge=1)
    # Seconds the memory code-link pass stays behind the newest queued memory write, so
    # inserts running at the same moment are visible before the cursor passes them (at
    # least 10). A write visible later than this is passed and stays unlinked until a
    # backfill reads it; a longer wait makes that rarer and links every write that much
    # later.
    memory_code_links_settle_seconds: int = Field(default=60, ge=10)
    # Days to retry a code-shaped name absent from trunk, measured when each pending scan starts.
    memory_code_links_pending_days: int = Field(default=14, ge=1)
    # Changed claims one pass re-checks with the LLM under the `revise` policy.
    memory_code_links_revise_per_pass: int = Field(default=20, ge=0)
    # Changed files that may hold a lost link's name (its callers count) for the mirror's
    # answer to be used; from this many on, the code index alone decides.
    memory_code_links_mirror_naming_files: int = Field(default=200, ge=1)
    # Files under the entry's prefixes a lost link's commit range may change for the
    # mirror to be searched, for its name and, in a range of more than 32 files, for
    # its lines (at most 20,000: each is an argument to git); past it, the code index
    # alone decides.
    memory_code_links_mirror_changed_files: int = Field(default=5000, ge=1, le=20000)

    # ---- curator ----
    # The deployment's switch for the curator's scheduled pass, which records what
    # curator.status counts in each namespace whose curator mode is not `off`. Off, no
    # namespace's mode runs a pass.
    curator_enabled: bool = False
    # Seconds between two passes of one namespace (at least 3600). The worker checks every
    # 300 s which namespaces are due.
    curator_cadence_seconds: Annotated[int, LIVE] = Field(default=86400, ge=3600)
    # The share of a namespace's daily LLM cost cap the curator may spend on the model
    # calls of a pass in `assist` mode, counted over its own calls; the rest stays for
    # the requests.
    curator_cap_share: Annotated[float, LIVE] = Field(default=0.25, gt=0.0, le=1.0)

    # ---- memory chunks ----
    # Max ~800-char verbatim chunks one set_from_messages call writes (512 ≈
    # 400K chars; agent transcripts run ~190K chars a session at the median).
    # Text past the cap is recorded in loom.memory_drops as
    # chunk.split/truncated.
    memory_chunks_max_per_call: int = 512
    # Max chunks per memory.set value (48 ≈ 34 KB); the tail is recorded in
    # loom.memory_drops as chunk.split/truncated.
    memory_set_chunk_max_chunks: int = 48
    # ---- decision extraction (loom decisions extract) ----
    # Decisions already recorded from a document that a re-run lists and judges against the
    # text; one past this many is never flagged or retired. 0 = none.
    memory_decision_extract_known_max: Annotated[int, LIVE] = Field(default=30, ge=0)
    # Characters one extraction read takes: a shorter document is read whole, a longer one in
    # windows of whole sections. Sized so a dense window's reply fits the decision_extract cap.
    memory_decision_extract_window_chars: Annotated[int, LIVE] = Field(default=24000, ge=500)
    # Closest decision keys a candidate is checked against for a pinned or attested restatement
    # under another key (cosine only); the fetch caps at 500 rows.
    memory_decision_extract_restatement_top_k: Annotated[int, LIVE] = Field(default=20, ge=1)
    # ---- fact-leg reads of memory_embeddings ----
    # Seconds a process caches its count of patch parts on
    # loom.memory_embeddings (server/core/vectors/patch_parts.py); the fact leg
    # reads quantized codes only while the count is zero.
    memory_embeddings_patch_parts_probe_seconds: int = 60

    # ---- timeouts, budgets and caches ----
    # Seconds the BM25 corpus statistics (document count, mean length) of a namespace
    # are cached.
    memory_bm25_cache_ttl_s: Annotated[float, LIVE] = Field(default=300.0, gt=0)
    # Most memories one blacklist sweep takes from ClickHouse's match (under the Postgres
    # authority it also reads the heads ClickHouse keeps refusing, this many at a time).
    memory_blacklist_sweep_limit: Annotated[int, LIVE] = Field(default=5000, ge=1)
    # Most memories one usage-fold pass folds.
    memory_usage_fold_max_memories_per_pass: int = Field(default=1000, ge=1)
    # Seconds one usage-fold pass may run before it stops and leaves the rest to the
    # next.
    memory_usage_fold_pass_time_budget_s: float = Field(default=120.0, gt=0)
    # Seconds a namespace's open-conflict count is cached between reads.
    memory_conflicts_count_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds a namespace's coverage-sweep override is cached.
    memory_coverage_sweep_gate_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds a facts.traverse result is reused for the same walk.
    memory_facts_traverse_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds a namespace's retrieval defaults are cached; a change reaches search
    # within it.
    memory_namespace_retrieval_defaults_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # The most observations a session's notes read: the notes prompt is bounded by
    # characters anyway; this bounds the read.
    memory_observe_extract_session_context_limit: Annotated[int, LIVE] = Field(default=400, ge=1)
    # Seconds the pending-extraction count a read discloses is cached.
    memory_pending_disclosure_ttl_s: Annotated[float, LIVE] = Field(default=5.0, gt=0)
    # Attempts a profile write makes when a concurrent write moved the profile under it.
    memory_profile_cas_max_retries: Annotated[int, LIVE] = Field(default=3, ge=1)
    # Seconds a namespace's proposal policy is cached; a change applies within it.
    memory_proposals_policy_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # A listing reads at most this many proposals before `only` / `limit` — the graded
    # counts are read for all of them; a namespace holding more on trial than this is a
    # queue nobody is deciding, not a page. A decision whose keys hold more pending
    # proposals than this is refused with a 422.
    memory_proposals_scan_cap: Annotated[int, LIVE] = Field(default=2000, ge=1)
    # Days a session memory waiting for its writer's review (capture review) is kept once it
    # has been offered to them; older offered ones are rejected as `expired` at the writer's
    # next capture. A deployment setting, not a namespace one.
    memory_capture_proposal_ttl_days: Annotated[int, LIVE] = Field(default=14, ge=1, le=365)
    # Offered session memories one writer keeps waiting in a namespace: past it the oldest
    # are rejected as `backlog` at the next capture, and past three times it the oldest of
    # all waiting ones. A deployment setting, not a namespace one.
    memory_capture_proposal_cap: Annotated[int, LIVE] = Field(default=30, ge=1, le=1000)
    # Seconds the entity vocabulary of a namespace's summaries is cached for the summary
    # read leg.
    memory_summary_entity_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds a namespace with no calibration row (or a failed read) is remembered as
    # having none.
    memory_calibration_namespace_miss_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds a namespace's calibration row is cached, so a row written on another
    # replica serves here within it.
    memory_calibration_namespace_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds between the starts of two cycles of the code-links sweep through the link
    # table.
    memory_code_links_sweep_interval_s: Annotated[int, LIVE] = Field(default=3600, gt=0)
    # Seconds a branch's own read and parse of a code lesson may take (waiting behind another
    # parse in the process included), a share of the code plane's enrichment bound; past it
    # the lesson is served as trunk last checked it.
    memory_code_plane_parse_timeout_s: Annotated[float, LIVE] = Field(default=0.2, gt=0)
    # One call judges at most this many facts; a longer capture is judged in slices
    # (groups never span slices — a missed fold only keeps a paraphrase).
    memory_durability_verifier_max_facts_per_call: Annotated[int, LIVE] = Field(default=60, ge=1)
    # Consecutive unparseable model replies for one memory before the entity extractor
    # stamps it failed and moves on.
    memory_entity_extract_parse_fail_max: Annotated[int, LIVE] = Field(default=3, ge=1)
    # Seconds facts.traverse waits, when it starts, for the graph projections of its
    # namespace still in flight in this process and the others.
    memory_facts_projection_wait_s: Annotated[float, LIVE] = Field(default=3.0, gt=0)
    # Seconds after which a failed namespace-health lookup is retried (never later than
    # namespace_health_ttl_seconds), so the context pack does not re-run failing reads on
    # every call. Meanwhile the pack serves the health it was to replace, if there was one.
    memory_namespace_health_failure_ttl_s: Annotated[int, LIVE] = Field(default=300, gt=0)
    # The most sections one search embeds on the fly.
    memory_profile_search_embed_cap: Annotated[int, LIVE] = Field(default=8, ge=1)
    # Retries of a vector read that ClickHouse answers with an empty-block error (code
    # 10 on a part still being written) before the search fails.
    memory_retrieval_empty_block_retries: int = Field(default=3, ge=0)
    # Seconds before the first retry of an empty retrieval block
    # (`memory_retrieval_empty_block_retries`); each later one waits one more step of it.
    memory_retrieval_empty_block_retry_sleep_s: float = Field(default=0.2, ge=0)
    # Most acted pairs one usage-fold pass reads; a full page moves the watermark to the
    # second before its last write, past that second when one second fills the page (its
    # pairs beyond the limit go uncredited), never past the write lag behind the pass clock.
    memory_usage_fold_acted_max_rows_per_pass: int = Field(default=5000, ge=1)

    # ===== MemoryAsk ==============================================================

    @model_validator(mode="after")
    def _check_resolver_settings(self) -> MemorySettings:
        """Retiring takes more confidence than flagging, and flagging than clearing: the
        band between the flag and the retire confidence is the one that goes to review. A
        pass's burst ends before the supervisor's deadline would cut its bookkeeping."""
        if not (
            self.memory_conflict_resolver_clear_confidence
            <= self.memory_conflict_resolver_flag_confidence
            <= self.memory_conflict_resolver_retire_confidence
        ):
            raise ValueError(
                "LOOM_MEMORY_CONFLICT_RESOLVER_FLAG_CONFIDENCE must lie between "
                "LOOM_MEMORY_CONFLICT_RESOLVER_CLEAR_CONFIDENCE and "
                "LOOM_MEMORY_CONFLICT_RESOLVER_RETIRE_CONFIDENCE"
            )
        if (
            self.memory_conflict_resolver_burst_seconds
            > self.memory_conflict_resolver_max_pass_seconds / 2
        ):
            raise ValueError(
                "LOOM_MEMORY_CONFLICT_RESOLVER_BURST_SECONDS must be at most half of "
                "LOOM_MEMORY_CONFLICT_RESOLVER_MAX_PASS_SECONDS"
            )
        return self


class MemoryAskSettings(BaseModel):
    """memory.ask: evidence assembly and answer synthesis."""

    # memory.ask only: re-rank the synthesis window by similarity + weight * recency,
    # recency = 1/(1 + age_days/14), so the freshest copy of a fact reaches synthesis. 0.0 =
    # cosine only.
    memory_ask_recency_weight: Annotated[float, LIVE] = 0.2

    # Fraction of the namespace's daily cost cap at which the cascade routes every ask cheap,
    # with no escalation. 0 = off.
    memory_ask_synth_budget_cheap_ratio: Annotated[float, LIVE] = 0.7
    # Adaptive synthesis output budget: max(window rule, ratio * evidence tokens), capped at
    # memory_ask_synth_max_tokens_ceiling. The window rule (600 tokens at <= 15 memories,
    # 900 past 15) is the floor; 0 = the window rule alone.
    memory_ask_synth_budget_ratio: Annotated[float, LIVE] = 0.75
    # Upper bound on the adaptive budget (a cost and p99 guard, not a target); the
    # provider's own maximum still applies.
    memory_ask_synth_max_tokens_ceiling: Annotated[int, LIVE] = Field(default=8000, ge=1)
    # Fixed synthesis output-token budget; 0 = adaptive.
    memory_ask_synth_max_tokens: Annotated[int, LIVE] = 0
    # The cheap tier answers only when the synthesis window holds at most this many evidence
    # tokens (chars/4); above it the ask routes strong (cheap losses averaged 5.9k tokens).
    # 0 = off.
    memory_ask_synth_cheap_max_evidence_tokens: Annotated[int, LIVE] = 2500
    # Routing prior from the consistency judge's contradicted rate per route. '' = rule-only
    # router; "measured" = synth_policy.MEASURED_ROUTE_PRIOR; or a JSON object route ->
    # rate. A strong-routed ask whose route rate is <=
    # memory_ask_synth_route_prior_max_cheap goes cheap (reason "<rule>:prior_cheap"); hard
    # stops (identifier, breadth, rich evidence, as_of, ungrounded) never move.
    memory_ask_synth_route_prior: Annotated[str, RoutePrior, LIVE] = ""
    # Route contradicted rate at or below which the routing prior sends a strong-routed ask cheap.
    memory_ask_synth_route_prior_max_cheap: Annotated[float, LIVE] = 0.10
    # Which strong-routed reasons go to the mid tier: "uncertain", "off", or a comma list of
    # reason tokens.
    memory_ask_synth_mid_routes: Annotated[str, LIVE] = "uncertain"

    # How many top memories the synthesizer sees, independent of the caller's top_k; also
    # sizes the fetch pool and, above 15, the answer-token budget. Raise it only with a
    # strong memory_ask_synth_model, since a weak one dilutes over more items.
    memory_ask_context_memories: Annotated[int, LIVE] = Field(default=15, ge=1)
    # Deep-evidence pass: a selector picks up to memory_ask_deep_evidence_max_memories
    # ranked candidates, their source turns are read (loom.memory_evidence via
    # loom.memory_belief_sources, scoped rows first) and synthesis reruns with the raw
    # turns. Runs on depth="raw" and temporal questions. This field: how many candidates
    # the selector sees (30 = the whole 2x top_k pool).
    memory_ask_deep_evidence_pool: Annotated[int, LIVE] = Field(default=30, ge=1)
    # Who picks the memories to open: "llm" = one selection call over the pool; "top" = the
    # top-ranked memories, no LLM call. A request's deep_select overrides.
    memory_ask_deep_evidence_select: Annotated[Literal["llm", "top"], CaseFolded, LIVE] = "llm"
    # At most this many memories are opened per ask.
    memory_ask_deep_evidence_max_memories: Annotated[int, LIVE] = Field(default=5, ge=1)
    # Source-text characters deep evidence may open per memory, so a window-linked
    # memory cannot expand into its whole conversation.
    memory_ask_deep_evidence_max_chars_per_memory: Annotated[int, LIVE] = Field(default=2500, ge=1)
    # Total source-text characters deep evidence may open across all memories of one ask.
    memory_ask_deep_evidence_max_chars: Annotated[int, LIVE] = Field(default=8000, ge=1)

    # Default answer length in characters for asks that pass max_answer_chars=0, except
    # breadth questions and structured count/preference/affect answers. 0 = unbounded
    # (synthesis is 88% of ask median latency).
    memory_ask_default_answer_chars: Annotated[int, LIVE] = 0
    # Selector the temporal trigger uses: "llm" (one selection call, about +3 s p50 on
    # temporal asks only) or "top" (no model call). Per-request deep_select overrides.
    memory_ask_temporal_deep_select: Annotated[Literal["llm", "top"], LIVE] = "llm"
    # Client for the deep selector: "cheap" = the cascade's cheap client when configured,
    # else the routed client; "routed" = the client that synthesizes the answer.
    memory_ask_deep_select_tier: Annotated[Literal["cheap", "routed"], LIVE] = "cheap"

    # When a query names an identifier (PR/issue number, @handle) that recall missed, inject
    # the memories citing it (exact substring) into the synthesis pool. The lexical leg
    # indexes only alpha tokens >= 3 chars, so bare numbers are otherwise unretrievable.
    # Additive.
    memory_ask_identifier_injection: Annotated[bool, LIVE] = True
    # After injection, follow identifier-shaped tokens the injected memories name (a value
    # that is a key, a PR naming a commit) for up to this many more exact-substring reads,
    # adding at most memory_ask_identifier_chase_cap rows. 0 = off. Runs only when the
    # question named an identifier.
    memory_ask_identifier_chase_hops: Annotated[int, LIVE] = 3
    # Identifier injection also reads up to this many verbatim chunks (loom.memory_chunks),
    # ranked by cosine to the question; 0 = facts only.
    memory_ask_identifier_inject_chunks: Annotated[int, LIVE] = 0
    # A set-shaped question about an identifier reads this many fact rows (and twice as many
    # chunks) from the exact fetch instead of eight.
    memory_ask_identifier_inject_set_facts: Annotated[int, LIVE] = 24
    # For a bug / error / flaky question, read this many verbatim chunks that cite the
    # identifier and carry fix-or-cause vocabulary (root cause, Closes #, backtrace ...)
    # into the pool ahead of the window. 0 = off.
    memory_ask_decisive_chunks: Annotated[int, LIVE] = 6
    # For a disposition / premise / classification question, read this many newest facts and
    # chunks citing the identifier into the pool, and tell the synthesizer the later-dated
    # memory is current when memories on one subject disagree. 0 = off.
    memory_ask_identifier_inject_recent: Annotated[int, LIVE] = 4
    # A question about what was mentioned at a time reads up to this many verbatim chunks
    # whose session date falls in the resolved window (±1 day), cosine-ranked; facts carry
    # the event date, not the mention date. 0 = off.
    memory_ask_mention_window_chunks: Annotated[int, LIVE] = 4
    # Fact rows the identifier chase (identifiers named by the rows the question's
    # identifier reached) may add across all its hops.
    memory_ask_identifier_chase_cap: Annotated[int, LIVE] = 8
    # Verbatim chunks the chase may add, counted apart from memory_ask_identifier_chase_cap.
    # 0 = facts only.
    memory_ask_identifier_chase_chunk_cap: Annotated[int, LIVE] = 8

    # Facet completion: a count question pulls every memory in scope whose key shares the hit
    # keys' attribute facet (user_maya_age -> _age), widening the window to
    # memory_ask_aggregational_window. At most this many rows.
    memory_ask_facet_completion_max: Annotated[int, LIVE] = 60
    # Bridge completion: the other attributes of the entities the top hits name (key-prefix
    # siblings) join the pool, so a question that names an entity by one attribute can
    # answer with another. This is the number of top hits whose entities it reads.
    memory_ask_bridge_completion_top_hits: Annotated[int, LIVE] = 12
    # Most rows bridge completion adds to the pool.
    memory_ask_bridge_completion_max: Annotated[int, LIVE] = 48
    # Most rows bridge completion adds per entity key prefix.
    memory_ask_bridge_completion_per_prefix: Annotated[int, LIVE] = Field(default=6, ge=1)
    # Hops over the rows — the
    # proper-noun objects of the top hits and their bridged siblings bridge
    # again, twice at most, so a multi-hop question is answered from rows when
    # the triple plane has no path.
    memory_ask_bridge_row_hops: Annotated[int, LIVE] = 2
    # Count questions: the raw turns naming the question's literal (a place, a number) join
    # the pool, at most this many — a fact the extractor dropped is still a turn.
    memory_ask_literal_completion_max: Annotated[int, LIVE] = 40
    # The synthesis window a count question widens to when facet or literal completion
    # adds rows (never narrower than the window it had).
    memory_ask_aggregational_window: Annotated[int, LIVE] = 40
    # Question decomposition (request `decompose`, off when unset): most
    # sub-questions a decomposed question splits into.
    memory_ask_decompose_max_parts: Annotated[int, LIVE] = 4
    # Rows retrieved for each decomposed sub-question.
    memory_ask_decompose_part_top_k: Annotated[int, LIVE] = 8
    # memory.ask general-knowledge bridging: forbid (default)
    # keeps the synthesizer memory-only; allow lets it combine a memory fact
    # with widely known public facts, marking each bridged sentence, and the
    # output's `grounding` says whether it did. Per-request `world_knowledge`
    # overrides. Agents that must never answer beyond the store keep forbid.
    memory_ask_world_knowledge: Annotated[Literal["forbid", "allow"], CaseFolded, LIVE] = "forbid"
    # The fewest synthesis rows memory.ask's relevance gate (a cut at the knee of the
    # rows' similarity curve) may leave.
    memory_ask_relevance_gate_min_keep: Annotated[int, LIVE] = 3
    # Synthesis window for count-shaped questions ("how many X", op=count), whose answer set
    # is scattered across sessions (a missed item sat at rank 18). 0 = no widening.
    memory_ask_count_window: Annotated[int, LIVE] = 30

    # Kill-switch for code-plane enrichment: when a query names code-shaped identifiers (a
    # symbol, a File.cpp, a snake_case setting), fuse the bound code index's file:line,
    # symbol and recent PRs into the grounding pool. Additive and fail-open. The opt-in is
    # the code namespace binding (_resolve_code_target): with no per-request override and no
    # memory_ask_code_namespace, enrichment is skipped, hence default on.
    memory_ask_code_enrichment: Annotated[bool, LIVE] = True
    # Symbols the retrieved window names (not only the question) are looked up in the bound
    # code index too, up to this many, one code.symbol definition each, appended after the
    # question's own grounding rows. 0 = off.
    memory_ask_code_hop_symbols: Annotated[int, LIVE] = 4
    # Token budget of the code.symbol read that grounds a code-entity question in the
    # code plane; 0 means unlimited.
    memory_ask_code_symbol_token_budget: Annotated[int, LIVE] = Field(default=0, ge=0)
    # Token budget of the grounding code.search read; 0 means unlimited.
    memory_ask_code_search_token_budget: Annotated[int, LIVE] = Field(default=0, ge=0)

    # For each PR the query or grounding references, inject its authoritative
    # code_pr_history record (author, merged_at, title) as a high-trust grounding fact; the
    # synthesizer prefers it over a memory's older claim (_PR_RECORD_NOTE). Gated by the
    # code binding (_resolve_code_target); additive, fail-open, as-of aware. See
    # _inject_pr_facts.
    # A judged arm shows fewer control regressions with it on than off.
    memory_ask_pr_grounding: Annotated[bool, LIVE] = True

    # For an as_of query, drop grounding memories that cite a PR opened after the anchor (an
    # under-dated bulk ingest can name a later PR). Open dates come from
    # code_pr_history.opened_at; a no-op without as_of or a bound code index; a PR with an
    # unknown open date is never gated. See _gate_future_prs.
    memory_ask_pr_temporal_gate: Annotated[bool, LIVE] = True

    # Check the code locations a retrieved memory asserts against the live index and flag
    # rotted ones (symbol moved or renamed) so synthesis prefers the current site.
    # Read-time, additive, gated by the code binding; ambiguous symbols are skipped
    # (code_anchor), never false-flagged.
    memory_ask_code_staleness: Annotated[bool, LIVE] = True

    # Code namespace enrichment reads when the request sets none (a per-request override
    # wins). '' = enrichment skipped: with many repos and branches indexed as separate
    # namespaces there is no safe global default. Pair with memory_ask_code_org when the org
    # differs.
    memory_ask_code_namespace: Annotated[str, LIVE] = ""

    # An ordering question with a time cue of up to this many days reads the user's turns
    # from that window with the first synthesis, so a member the extractor left as an aside
    # is listed.
    memory_ask_order_window_max_days: Annotated[int, LIVE] = 95
    # How many user turns dated inside the question's short time window ("a couple of days
    # ago") the not-recorded second reading adds, whatever words they carry.
    memory_ask_cue_window_turns_top_k: Annotated[int, LIVE] = Field(default=24, ge=1)
    # Dated raw turns the not-recorded second reading recalls.
    memory_ask_when_evidence_top_k: Annotated[int, LIVE] = Field(default=6, ge=1)
    # Org of memory_ask_code_namespace; "" = code_org, then the ask's own org.
    memory_ask_code_org: Annotated[str, LIVE] = ""

    # After synthesis one judge call (the cheap client when the cascade is on, else the
    # synth client) labels the answer entailed / neutral / contradicted against the memories
    # it cites (consistency, consistency_score, consistency_note). Off: one extra LLM call
    # per synthesized ask.
    memory_ask_consistency_check: Annotated[bool, LIVE] = False
    # Where the judge runs. "inline" awaits it and returns the verdict on the wire.
    # "deferred" answers first, leaves the wire fields empty, and writes the verdict as a
    # memory.ask.consistency ledger row (kind='verdict', joined by request_id) plus the
    # contradicted usage event; a precedent is stored only once the verdict
    # is in. A request's consistency field pins either; benches that read the label pin
    # "inline".
    memory_ask_consistency_mode: Annotated[Literal["inline", "deferred"], LIVE] = "deferred"
    # When the window holds a pinned or human-verified memory, one judge call asks whether
    # the question presupposes something it contradicts; if so the synthesizer holds the
    # trusted fact and corrects the premise (premise_conflict / premise_note on the wire).
    # One read per ask; an LLM call only with trusted rows in the window.
    memory_ask_premise_check: Annotated[bool, LIVE] = False
    # Synthesis window for a set question ("what books has she read"), like a count's, since
    # its items sit one per session. 0 = off. MemoryAskInput.set_window overrides.
    memory_ask_set_window: Annotated[int, LIVE] = 40
    # A count or set question reads up to this many rows (window and search pool) instead of
    # the 40-row pool; 0 = off. Such an ask costs about four times a plain one.
    memory_ask_set_full_scan: Annotated[int, LIVE] = 300
    # When the whole-set scan widens the pool, cap its chunk share so it is mostly fact
    # rows. 0 = uncapped.
    memory_ask_set_full_scan_chunk_share: Annotated[float, LIVE] = 0.15
    # A chain question ("the citizenship of the CEO of X") follows the first hop's answer
    # entity into one more retrieval per bridge entity; this is the most entities it follows.
    memory_ask_entity_follow_max: Annotated[int, LIVE] = 3
    # Rows retrieved for each followed bridge entity.
    memory_ask_entity_follow_top_k: Annotated[int, LIVE] = 6
    # Passages the knowledge.search leg appends to the synthesis window.
    memory_ask_knowledge_top_k: Annotated[int, LIVE] = Field(default=5, ge=1)

    # memory.ask keeps declared-external, unattested rows out of the synthesis
    # pool (they still surface as hits). Off = they are synthesized like any other row.
    memory_ask_exclude_unverified_external: Annotated[bool, LIVE] = True

    # Serve the earlier synthesized answer to the same question and shape, with no LLM call,
    # when the synthesis window is byte-identical (same keys, same content_sha256 per key);
    # otherwise synthesize and store. A per-request precedents field overrides.
    memory_ask_precedents: Annotated[bool, LIVE] = False
    # Hours a stored precedent stays servable; 0 = no age bound, the evidence alone decides.
    memory_ask_precedents_max_age_hours: Annotated[int, LIVE] = 0
    # Comma-separated fnmatch globs the precedent flag applies to; '' = every namespace.
    # Scope it to namespaces whose traffic is real repeats (e.g. "support-*"): on a shared
    # server a paired A/B would answer its second arm from the first.
    memory_ask_precedents_namespaces: Annotated[str, LIVE] = ""
    # With precedents on, an eligible precedent is served before retrieval when no plane its
    # namespaces read was written since (loom.namespace_write_marks), the blacklist is
    # unchanged and every cited row is live with the same hash; never under the Postgres
    # authority, whose heads ClickHouse's marks can trail. Hours a precedent stays
    # servable on that fast path (a bound on rank drift, not staleness); 0 = no bound.
    memory_ask_precedents_fast_max_age_hours: Annotated[int, LIVE] = 1

    # Exact-prompt LLM response cache for every memory.ask synthesis-path call, keyed by
    # sha256(org, system, user, max_tokens, response_format) per model in
    # loom.llm_response_cache; a miss writes fire-and-forget. The evidence is in the key, so
    # a changed memory misses. `memory_ask_llm_cache_namespaces` scopes the default; a
    # per-request llm_cache wins (benches measuring synthesis send false).
    memory_ask_llm_cache_default: Annotated[bool, LIVE] = True
    # Comma-separated fnmatch namespace globs the LLM cache default applies to; '' = all.
    memory_ask_llm_cache_namespaces: Annotated[str, LIVE] = ""

    # memory.ask pending evidence: the turns of in-flight deferred batches that share words
    # with the question join the synthesis window as raw rows (source="pending").
    # Most pending turns read into the synthesis window per ask.
    memory_ask_pending_evidence_turns: Annotated[int, LIVE] = Field(default=5, ge=1)
    # Newest in-flight deferred batches the pending-evidence read scans.
    memory_ask_pending_evidence_batches: Annotated[int, LIVE] = Field(default=20, ge=1)

    # A summary-shaped question ("summarize the report") routes to knowledge.synthesize over
    # the documents the knowledge search concentrates on, falling through to the memory
    # path when none concentrates. Documents that route may synthesize over at most.
    memory_ask_synthesize_route_max_docs: Annotated[int, LIVE] = Field(default=3, ge=1)
    # Characters of one knowledge passage in the answer's context block; longer
    # ones are cut and marked.
    memory_ask_knowledge_passage_max_chars: Annotated[int, LIVE] = Field(default=800, ge=100)
    # Characters of the whole knowledge block; the lowest-ranked passages go first.
    memory_ask_knowledge_block_max_chars: Annotated[int, LIVE] = Field(default=6000, ge=100)
    # Conversation turns the recent-turns block carries at most, newest last.
    memory_ask_recent_max_turns: Annotated[int, LIVE] = Field(default=40, ge=1)
    # Characters of one turn in memory.ask's recent-turns block; longer ones are cut and
    # marked.
    memory_ask_recent_turn_max_chars: Annotated[int, LIVE] = Field(default=1500, ge=100)
    # Characters of the whole recent-turns block; the oldest turns go first.
    memory_ask_recent_block_max_chars: Annotated[int, LIVE] = Field(default=12000, ge=100)


# ===== MemorySearch ===========================================================


class MemorySearchSettings(BaseModel):
    """memory.search: legs, fusion, ranking and gates."""

    # Default `namespace_scope` when a request leaves it unset. "this" reads
    # the addressed namespace only; "all_mine" also reads the caller's own
    # namespaces (the MCP loom_search asks for it by name), see
    # docs/concepts/identities-and-namespaces.md#reading-several-namespaces.
    # memory.for_file follows it for a request that names its repository: under
    # "all_mine" it also serves the rows the caller wrote in their other namespaces.
    memory_search_default_namespace_scope: Annotated[Literal["this", "all_mine"], LIVE] = "this"
    # Namespace kinds an all_mine fan-out spans (memory.search,
    # conversation.search, MCP loom_search; knowledge.search reads
    # knowledge_search_fanout_kinds): comma list over loom.namespaces.kind; a
    # namespace with no kind row stays; "" = every kind. Code and QA indexes
    # are reached by name or their own tools (measured sweep of 24 namespaces: 6.2 s).
    memory_search_fanout_kinds: Annotated[str, LIVE] = "memory"
    # Upper bound on how many of the caller's namespaces an all_mine fan-out
    # reads besides the addressed one; a search names the rest in
    # `namespaces_skipped`. Every memory leg issues at least one statement per
    # namespace. A guard, not a tuning knob: set well above what one person
    # holds, so it bounds a runaway sweep rather than trimming normal ones.
    memory_search_fanout_max_namespaces: Annotated[int, LIVE] = Field(default=32, ge=1)
    # Seconds memory.search's reranker (a named endpoint of rerank_endpoints_json,
    # builtin:cohere or builtin:openai) may take to answer, connect included; past it the
    # search keeps its input order and says so in `degraded`.
    memory_search_rerank_timeout_s: Annotated[float, LIVE] = Field(default=8.0, gt=0)
    # Places a memory or knowledge search hit moves down within the served results when
    # its linked code (or a knowledge hit's section's described code) changed, was not
    # found again or is gone, and a memory hit when a memory it rests on changed after it
    # was written or last confirmed (0 moves nothing).
    memory_search_code_changed_places: Annotated[int, LIVE] = Field(default=3, ge=0)
    # Key-embedding axis on the fact leg: "on" scores least(value_dist,
    # key_dist) and reads both vector columns (measured 399 vs 203 MB/query on
    # a 30k-row namespace); "off" reads the value vector only; "auto" turns it
    # on per namespace when its key-reuse share is at or above
    # memory_search_key_axis_auto_reuse_share (re-read in the background once
    # memory_search_key_axis_auto_ttl_seconds old; a failed first probe reads as off).
    # A per-request `key_axis` wins.
    memory_search_key_axis: Annotated[Literal["auto", "on", "off"], CaseFolded, LIVE] = "auto"
    # "auto" key-axis threshold: share of a namespace's keys written more than
    # once. 0.05 sits between product namespaces and chat namespaces.
    memory_search_key_axis_auto_reuse_share: Annotated[float, LIVE] = Field(
        default=0.05, ge=0.0, le=1.0
    )
    # Seconds after which a namespace's "auto" key-axis probe is re-read in the background;
    # the cached result decides searches until the new one lands.
    memory_search_key_axis_auto_ttl_seconds: Annotated[int, LIVE] = Field(default=600, ge=1)
    # No-probe fallback for the query-rewrite gate the calibration reports
    # (calibration.get's scalar row): ≈ question→fact P10 for
    # text-embedding-3-small.
    memory_search_query_rewrite_threshold: float = 0.38

    # Recursive rounds the fallback cascade (iterative-judge retry) may run; it stops at
    # this or `memory_search_fallback_max_wall_ms`, whichever trips first. The first-pass
    # retrieve always runs.
    memory_search_fallback_max_rounds: Annotated[int, LIVE] = 1
    # Wall-clock ms the fallback cascade may spend across all rounds before it stops.
    memory_search_fallback_max_wall_ms: Annotated[int, LIVE] = 4000
    # LLM calls one fallback round may spend before further ones are denied.
    memory_search_fallback_max_llm_calls: Annotated[int, LIVE] = 2
    # Vector queries one fallback round may issue before further ones are denied.
    memory_search_fallback_max_vector_queries: Annotated[int, LIVE] = 12

    # First-stage pool = top_k × multiplier, per retrieval profile, capped at
    # memory_search_max_pool_top_k (all_mine searches multiply by namespace
    # and sub-query count).
    memory_search_pool_multiplier_standard: Annotated[int, LIVE] = 3
    # Rerank gets the widest pool: a reranker only reorders what the first
    # stage surfaced (measured: items it should promote sat at rank 11-30).
    # Affects rerank-enabled searches only.
    memory_search_pool_multiplier_rerank: Annotated[int, LIVE] = 6
    # A deep-budget search's pool multiplier (the budget class `deep`).
    memory_search_pool_multiplier_deep: Annotated[int, LIVE] = 5
    # Upper bound on the first-stage pool size; a caller's top_k above it raises the bound to
    # top_k.
    memory_search_max_pool_top_k: Annotated[int, LIVE] = 150
    # Pool widening factor for a quality-filtered search (loom_search, context.pack) and
    # for a `reviewed_only` search, applied before junk or unreviewed rows are dropped.
    memory_search_quality_pool_multiplier: Annotated[int, LIVE] = 3

    # Boost for any preference-typed/tagged row on any query; 0.0 makes it
    # intent-gated (only a query naming the attribute earns +0.3).
    memory_search_preference_fallback: Annotated[float, LIVE] = 0.15
    # Comma list of source_class values whose rows may earn the user-derived
    # rank terms (preference, prior group, reinforcement); "" = every row.
    # Leaving out "extracted" keeps an inference from outranking a statement
    # by its priors.
    memory_search_source_class_boost_eligible: Annotated[str, LIVE] = ""
    # Top-hit similarity below which a search abstains (weak abstention): the
    # scalar gate for fake embedders or LOOM_ADAPTIVE_THRESHOLDS=false; a
    # calibrated namespace or embedder derives its own.
    memory_search_abstain_threshold: float = 0.30

    # Identifier-grounding abstain: when the query carries a salient
    # identifier (PR/issue number, test id, @handle) and no returned hit
    # contains any of them, abstain with abstain_code "entity_absent"
    # regardless of the top cosine — catches the on-topic but wrong neighbour
    # the cosine gate cannot.
    memory_search_identifier_grounding: Annotated[bool, LIVE] = True
    # The grounding leg applies only to queries of at most this many
    # whitespace tokens; longer inputs (a PR body, a path list) carry
    # incidental numbers. 0 = no cap.
    memory_search_identifier_grounding_max_tokens: Annotated[int, LIVE] = 32

    # Recency-intent searches ("latest", "current …") re-rank the fused pool
    # by date: the newest dated hit gains this much, the oldest and undated
    # hits nothing. 0.0 = off. A namespace can set its own in
    # retrieval_defaults.
    memory_search_recency_pool_weight: Annotated[float, LIVE] = 0.0

    # No-probe fallback for the question→fact P25 gate (≈ P25 for
    # text-embedding-3-small): the loom_search precision floor and
    # calibration.get's scalar row read it.
    memory_search_hyde_fallback_threshold: float = Field(default=0.45, gt=0.0, le=1.0)
    # Seconds the HyDE model call may take before the search embeds the query itself.
    memory_search_hyde_timeout_s: Annotated[float, LIVE] = Field(default=6.0, gt=0)
    # search_mode used when the caller sets neither search_mode nor a recipe.
    # The wire default stays "rrf"; planner shape rules still apply on top.
    memory_search_default_mode: Annotated[
        Literal[
            "semantic", "lexical", "hybrid", "bm25_hybrid", "related", "graph", "rrf", "temporal"
        ],
        CaseFolded,
        LIVE,
    ] = "semantic"
    # Weight of the decayed-reinforcement rank term (recalls and positive
    # memory.outcome signals, fading with time since last reinforcement).
    # 0 disables; the term is capped below relevance.
    memory_search_reinforcement_weight: Annotated[float, LIVE] = 0.15
    # Additive penalty on rows tagged `sensitivity:medium|high` unless the
    # query has contact intent. 0.0 disables.
    memory_search_sensitivity_demote: Annotated[float, LIVE] = 0.1
    # Days after which a use's reinforcement weighs half: the base half-life, which
    # grows with a row's use count.
    memory_search_reinforcement_half_life_days: Annotated[float, LIVE] = 90.0
    # Per-query recall telemetry into loom.search_trace_log (query, returned
    # keys+scores, abstain, latency), fire-and-forget. Off by default: query
    # text is logged, so it is an operator opt-in.
    search_trace_log_enabled: Annotated[bool, LIVE] = False
    # Past queries as nodes: one loom.query_nodes row per memory.search
    # (normalised text, embedding, returned keys), gated on the namespace's
    # capture consent; the erasure saga deletes the table.
    memory_query_nodes_enabled: Annotated[bool, LIVE] = False
    # Set-expansion instance legs (collective nouns -> "has a sister"): each
    # phrase runs as a narrow sub-query leg of this many rows; a row joins only above
    # `memory_search_set_expansion_min_similarity`, at most
    # `memory_search_set_expansion_max_added` per search, never above the main leg's best
    # row.
    memory_search_set_expansion_leg_top_k: Annotated[int, LIVE] = 2
    # Similarity a set-expansion leg's row must exceed to join the pool.
    memory_search_set_expansion_min_similarity: Annotated[float, LIVE] = 0.5
    # Most rows the set-expansion legs add to one search.
    memory_search_set_expansion_max_added: Annotated[int, LIVE] = 5
    # Read-side exposure ledger in loom.memory_exposures: one row per read
    # (token subject, returned keys, query digest never the text, scope) plus
    # an hourly per-actor roll-up. Carries no user content.
    memory_exposure_ledger_enabled: Annotated[bool, LIVE] = True
    # Read receipts in loom.read_receipts: one row per memory row, document chunk or
    # namespace's skill a read's answer carried, with the revision the read held (version
    # and hash, never content or query text). Off stops new rows; stored ones expire by
    # the table's TTL.
    read_receipts_enabled: Annotated[bool, LIVE] = True
    # Cosine floor: hits below it are dropped as noise (ANN always returns
    # top_k). The backstop when rerank is bypassed or fails.
    memory_search_min_similarity: float = 0.22
    # Sub-floor handling when the caller sets top_k: "readmit" (fill k, tag
    # below_floor), "ids_only" (fill k with empty bodies), "drop". A request's
    # floor_mode overrides.
    memory_search_floor_mode: Annotated[
        Literal["readmit", "ids_only", "drop"], CaseFolded, LIVE
    ] = "readmit"
    # Per-attempt bound (seconds) on every embed a memory search makes and on a knowledge
    # search's query embed. After the retries a query embed answers 503 EMBED_TIMEOUT
    # (memory.ask drops its knowledge read), a side leg's embed (sub-query, set-expansion
    # phrase, date-difference operand) drops its leg, and an entity's embed drops that
    # entity's boost. 0 = unbounded.
    memory_search_embed_bound_s: Annotated[float, LIVE] = 2.5
    # Retries of a search's embed after a timed-out first attempt, each bounded by
    # `memory_search_embed_bound_s`.
    memory_search_embed_bound_retries: Annotated[int, LIVE] = 1
    # A query of at most this many words embeds each all-lowercase word of 4+
    # letters in the identifier spelling the caller's rows in the addressed
    # namespace use most ("datalakecatalog" -> "DataLakeCatalog"; never
    # "what" -> "What"). One read beside the embed, reused for a minute: of the
    # spelling roll-up by key for a whole-namespace caller, of the caller's own rows
    # for a narrowed one; fail-open. 0 = off.
    memory_search_query_spelling_max_words: Annotated[int, LIVE] = Field(default=6, ge=0)
    # Body length (chars) for bodies="excerpt" (the MCP search default); a decision or
    # constraint row keeps its stored excerpt.
    memory_search_excerpt_chars: Annotated[int, LIVE] = Field(default=200, ge=1)
    # Above this top_k a search that pinned no `bodies` serves excerpts, and
    # per-hit explanation / score_components ride only under `explain: true`.
    # Keys, order and scores are unchanged. 0 = never.
    memory_search_excerpt_bodies_k: Annotated[int, LIVE] = 15
    # Seconds loom_search's read of the scoped repository's decisions may take; a slower
    # read adds nothing and the memory section serves the home search alone.
    memory_repo_decisions_timeout_s: Annotated[float, LIVE] = Field(default=1.5, gt=0)

    # Visibility-ordered private-first fallback (non-scoped tokens): the best
    # private-namespace similarity that skips the public pass. "Private" is
    # namespace visibility, not the caller's role; scoped tokens use their
    # priority order instead.
    memory_search_private_first_stop_similarity: Annotated[float, LIVE] = 0.30
    # An org's requests scanning memory vectors past which a new one answers 429, across the
    # deployment (each process takes its share). Under the Postgres authority, the org's own
    # scan slots, counted across the cell, which every statement of its searches holds
    # (server/core/scan_slots.py). 0 = no cap.
    memory_search_org_vector_slots: Annotated[int, LIVE] = Field(default=128, ge=0)
    # Under the Postgres authority, the cell's pool of scan slots that an org claims once
    # its own are all held. 0 = no pool.
    memory_search_cell_pool_slots: Annotated[int, LIVE] = Field(default=0, ge=0)
    # Under the Postgres authority, milliseconds a request keeps its scan slot after its
    # last statement ends, so a statement that starts meanwhile sends no claim. 0 = none.
    memory_search_slot_linger_ms: Annotated[int, LIVE] = Field(default=25, ge=0)
    # Under the Postgres authority, statements of one request that run at once under its
    # scan slot. 0 = no limit.
    memory_search_slot_statements: Annotated[int, LIVE] = Field(default=0, ge=0)

    # Tier waterfall stop: a per-tier best similarity at or above this stops
    # the search before lower-priority tiers. A control cutoff, not a return
    # filter (memory_search_min_similarity still gates rows); keep it above
    # the noise band (~0.10-0.25) or a middling hit hides a stronger one.
    memory_search_tier_stop_similarity: Annotated[float, LIVE] = 0.40

    # A key matches when it covers at least this share of the query's
    # idf-weighted stems (idf over the namespace's own keys).
    memory_search_key_match_min_strength: Annotated[float, LIVE] = 0.5
    # Boost (cosine units) of a full-strength key match: a tie-break inside
    # the pool's band, not a lever over it (a 0.5 scale lifted wrong rows
    # over gold).
    memory_search_key_match_boost_scale: Annotated[float, LIVE] = 0.03
    # Tie-break boost (cosine units) for a hand-asserted fact row (source_class
    # 'asserted', not a hint:/procedure/summary:/obs: row) against derived
    # rows; never a lever over a stronger match. 0 disables.
    memory_search_asserted_boost_scale: Annotated[float, LIVE] = 0.03
    # When the key-match arm runs: "always" (every search; measured 585-781 ms
    # p50 on live namespaces), "gated" (only when an added row could reach the
    # served window: rrf/rerank pool, pool short of top_k, an under-covered
    # identifier, or a pooled key already matching), "off".
    memory_search_key_match_mode: Annotated[Literal["always", "gated", "off"], LIVE] = "gated"
    # Rows of one memory_key kept by the final block, key-match and the entity follow (0 = no cap;
    # the first two keep all for aggregational/temporal_diff), and one-per-key callers' over-fetch.
    # Above 1, the newest of a key's ranked rows takes the last place the block keeps for the key
    # when rank alone leaves it out; top_k can end before that place.
    memory_search_per_key_cap: Annotated[int, LIVE] = 3
    # How many of a writer's served rows of one key, those with the newest vectors, a pooled
    # memory.set chunk is matched against, by value, to find the row it was cut from.
    memory_search_set_chunk_rows: Annotated[int, LIVE] = Field(default=64, ge=1)
    # How memory.search dates a chunk: "session" by its conversation's digest, "parent" by
    # the session's first fact anchor.
    memory_search_chunk_date_source: Annotated[Literal["session", "parent"], LIVE] = "session"
    # Top session digests in the pool that digest descent expands: a digest among them
    # adds its session's top facts as candidates (+300 ms ask p50);
    # MemorySearchInput.digest_descent overrides.
    memory_search_digest_descent_top_m: Annotated[int, LIVE] = Field(default=3, ge=1)
    # Facts digest descent adds as candidates from each expanded session.
    memory_search_digest_descent_k: Annotated[int, LIVE] = Field(default=5, ge=1)
    # What seeds memory.search's graph leg: "query", "recent" or "both". Under recent or
    # both, the entities of the identity's newest memories
    # (`memory_search_graph_seed_recent_memories`) join the query's seeds.
    memory_search_graph_seed: Annotated[Literal["query", "recent", "both"], LIVE] = "query"
    # Newest memories of the identity whose entities seed the graph under recent/both.
    memory_search_graph_seed_recent_memories: Annotated[int, LIVE] = Field(default=5, ge=1)
    # Most recent-memory entities added to the graph seeds under recent/both.
    memory_search_graph_seed_recent_max: Annotated[int, LIVE] = Field(default=8, ge=1)
    # bm25_hybrid merges the once-a-minute BM25 roll-ups with a live aggregate
    # over rows newer than their mark, so df and corpus size are exact. Off =
    # roll-ups alone (up to ~70 s behind a write).
    memory_search_bm25_live_tail: Annotated[bool, LIVE] = True
    # Seconds a parked page (a `paging=true` search's tail) stays fetchable
    # before the TTL merge reclaims it.
    memory_search_page_ttl_s: Annotated[int, LIVE] = Field(default=1800, ge=1)

    # Entity-boost candidate shape (server/memory/app/search/ann_entity_boosts.py).
    # loom.entity_vectors holds one row per (entity, memory_key) edge, so the
    # lookup ranks distinct entities first, then expands to edges (a flat
    # LIMIT surfaced as few as 1 distinct entity). Distinct entities the lookup keeps;
    # `memory_search_entity_boost_max_pairs` bounds the edge expansion (a hub can carry
    # hundreds), which bounds work rather than results.
    memory_search_entity_boost_top_entities: Annotated[int, LIVE] = 20
    # Most (entity, memory_key) edges the entity-boost lookup expands to.
    memory_search_entity_boost_max_pairs: Annotated[int, LIVE] = 400
    # Weight on the provenance term (source_class + verified); 0 = off, a
    # strict no-op in every mode.
    memory_search_trust_weight: Annotated[float, LIVE] = 0.0
    # Prepend the extractor's `question_topic` to the embedded text of
    # assistant-direct-answer facts, so a topic-only follow-up matches them.
    # The stored value is untouched; takes effect on (re-)ingest.
    memory_embed_answer_topic: Annotated[bool, LIVE] = True
    # Pre-built entity summaries memory.search's entity-summary leg fetches per namespace.
    memory_search_entity_summaries_top_n: Annotated[int, LIVE] = 5

    # Per-token top_k ceiling by the token's role on the namespace: viewer and
    # writer each have one, admin and above are uncapped. 0 = no ceiling. The
    # applied ceiling rides the response as `top_k_ceiling` and the ledger as
    # `out_top_k_ceiling`.
    memory_search_top_k_ceiling_viewer: Annotated[int, LIVE] = 0
    # top_k ceiling for a writer token on the namespace; 0 = no ceiling.
    memory_search_top_k_ceiling_writer: Annotated[int, LIVE] = 0

    # RRF adaptive lexical weight: code/path-shaped queries (CamelCase,
    # extensions, separators, digit runs) down-weight the lexical leg so
    # fusion leans semantic; prose keeps full weight.
    # Shape at/below which w_lex == 1.0 (prose).
    memory_rrf_code_shape_lo: Annotated[float, LIVE] = 0.20
    # Shape at/above which w_lex == memory_rrf_lexical_weight_floor (code).
    memory_rrf_code_shape_hi: Annotated[float, LIVE] = 0.30
    # Least weight the RRF adaptive lexical weight gives the lexical leg on a code-shaped
    # query, so it is never fully zeroed.
    memory_rrf_lexical_weight_floor: Annotated[float, LIVE] = 0.1

    # Smallest window share verbatim chunks keep when the pool has them.
    # 0.0 = off.
    memory_search_chunk_min_share: Annotated[float, LIVE] = 0.0
    # Which cosine the abstain gate reads: "first" = the fused rank-1 row,
    # "window" = the best cosine among returned rows.
    memory_search_abstain_top_sim_scope: Annotated[str, LIVE] = "first"
    # Codes-first main fact leg (`vector_search_use_quantized_codes = 1`),
    # safe only while loom.memory_embeddings has no patch part (ClickHouse
    # skips the lazy rescore under patch parts). "auto" follows a 60 s
    # system.parts probe (gauge loom.memory_embeddings.patch_parts); "on" /
    # "off" pin it. The setting ships only where
    # the replica probe finds it.
    memory_search_fact_codes_first: Annotated[Literal["auto", "on", "off"], CaseFolded, LIVE] = (
        "auto"
    )
    # Over-fetch of the codes pass on the main leg; x1 is too low (it changes the
    # top-10 on a quarter of queries).
    memory_search_fact_codes_fetch_multiplier: Annotated[float, LIVE] = 3.0
    # `max_threads` of the main fact statement and, under the Postgres authority, of every
    # statement under a scan slot. 0 = no pin (threads follow the marks); unpinned costs
    # more CPU and peak memory per statement.
    memory_search_scan_max_threads: Annotated[int, LIVE] = Field(default=0, ge=0)

    # ---- timeouts, budgets and caches ----
    # Seconds the query-spelling lookup may take; it overlaps the embed on a cache miss.
    # A whole-namespace lookup reads the spelling roll-up by key; a narrowed one reads
    # the caller's own rows.
    memory_search_spelling_lookup_timeout_s: Annotated[float, LIVE] = Field(default=0.4, gt=0)


# ===== MemoryWebhook ==========================================================


def parse_backoff_steps(raw: str) -> tuple[float, ...]:
    """`memory_webhook_backoff_steps_seconds` as seconds, in order; ValueError when a
    step is not a number over 0 or there is no step."""
    steps = tuple(float(step) for step in raw.split(",") if step.strip())
    if not steps or not all(step > 0 for step in steps):
        raise ValueError("memory webhook backoff steps: one or more numbers over 0 seconds")
    return steps


def _backoff_steps(raw: str) -> str:
    parse_backoff_steps(raw)
    return raw


# Startup and the settings file refuse an unusable backoff schedule.
BackoffSteps = AfterValidator(_backoff_steps)


class MemoryWebhookSettings(BaseModel):
    """Memory webhooks: their delivery worker and the URLs they may reach."""

    # Deliver the signed memory-change events of loom.memory_webhook_outbox to
    # each namespace's registered webhooks (the memory_webhook_deliver worker).
    memory_webhook_deliver_enabled: bool = True
    # Seconds between memory webhook delivery passes while events are going out.
    memory_webhook_deliver_interval_seconds: int = Field(default=5, ge=1)
    # Seconds between memory webhook delivery passes that found nothing due.
    memory_webhook_deliver_idle_interval_seconds: int = Field(default=30, ge=1)
    # Seconds a memory webhook delivery pass may run before the supervisor abandons it
    # (at least 30).
    memory_webhook_deliver_max_pass_seconds: float = Field(default=120.0, ge=30)
    # Seconds before the pass deadline a memory webhook delivery pass stops its POSTs, kept
    # for the insert after them; less than memory_webhook_deliver_max_pass_seconds.
    memory_webhook_deliver_reserve_seconds: float = Field(default=20.0, gt=0)
    # Seconds past memory_webhook_deliver_max_pass_seconds a memory webhook event a pass
    # leased stays passed over by other passes, so a crashed pass's events come back after it.
    memory_webhook_lease_margin_seconds: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Leases (max pass plus lease margin each) after a webhook.remove in which delivery
    # passes still mark the removed memory webhook's events dead.
    memory_webhook_removal_window_leases: Annotated[int, LIVE] = Field(default=10, ge=1)
    # Due memory webhook events one delivery pass POSTs at most; the rest go next pass.
    memory_webhook_max_posts_per_pass: Annotated[int, LIVE] = Field(default=40, ge=1)
    # Events of one memory webhook a delivery pass POSTs at most, so every webhook with
    # work gets its turn.
    memory_webhook_posts_per_webhook: Annotated[int, LIVE] = Field(default=10, ge=1)
    # Memory webhook POSTs one delivery pass has in flight at once (one per webhook at most).
    memory_webhook_deliver_concurrency: Annotated[int, LIVE] = Field(default=4, ge=1)
    # Seconds a memory webhook receiver has to answer a POST (the name lookup, the connection
    # and the status line) before it counts as failed; also the registration's lookup limit.
    memory_webhook_ack_timeout_seconds: Annotated[float, LIVE] = Field(default=10.0, gt=0)
    # Comma-separated seconds a failed memory webhook event waits before each retry, one
    # step per failed attempt; every step over 0.
    memory_webhook_backoff_steps_seconds: Annotated[str, LIVE, BackoffSteps] = "5,30,120,600,1800"
    # Seconds a failed memory webhook event waits at most: caps each backoff step and is
    # the wait after the last.
    memory_webhook_max_backoff_seconds: Annotated[float, LIVE] = Field(default=3600.0, gt=0)
    # POSTs per memory webhook event before it is marked dead; the 2.75-day delivery
    # deadline marks it dead sooner whatever this is.
    memory_webhook_max_attempts: Annotated[int, LIVE] = Field(default=60, ge=1)
    # Failed POSTs in a row after which the delivery worker passes a memory webhook over
    # for a cooldown (kept per process; a 2xx resets it).
    memory_webhook_failures_before_cooldown: Annotated[int, LIVE] = Field(default=5, ge=1)
    # Seconds of a memory webhook's first cooldown; each one after it doubles, up to
    # memory_webhook_max_cooldown_seconds.
    memory_webhook_cooldown_seconds: Annotated[int, LIVE] = Field(default=60, ge=1)
    # Seconds a memory webhook's cooldown grows to at most.
    memory_webhook_max_cooldown_seconds: Annotated[int, LIVE] = Field(default=3600, ge=1)
    # Seconds between each process's reads of the registered memory webhooks; a webhook
    # registered or removed on another process applies to writes here within it.
    memory_webhook_refresh_seconds: Annotated[float, LIVE] = Field(default=10.0, gt=0)
    # Live memory webhooks a namespace may hold: every memory write inserts one outbox row
    # per webhook that takes its event.
    memory_webhook_max_per_namespace: Annotated[int, LIVE] = Field(default=10, ge=1)
    # True lets a memory webhook use plain http (a local receiver in development);
    # false: https only.
    memory_webhook_allow_http: bool = False
    # Comma-separated hostnames or IP literals, no port (exact, any case; an IDN in either
    # spelling) a memory webhook may reach although they resolve to a private, loopback or
    # link-local address; "" = none.
    memory_webhook_private_hosts: str = ""

    @model_validator(mode="after")
    def _check_delivery_reserve(self) -> MemoryWebhookSettings:
        """A reserve at or over the pass deadline leaves a pass no time to POST."""
        if (
            self.memory_webhook_deliver_reserve_seconds
            >= self.memory_webhook_deliver_max_pass_seconds
        ):
            raise ValueError(
                "LOOM_MEMORY_WEBHOOK_DELIVER_RESERVE_SECONDS must be less than "
                "LOOM_MEMORY_WEBHOOK_DELIVER_MAX_PASS_SECONDS"
            )
        return self

    def memory_webhook_private_host_set(self) -> frozenset[str]:
        return ascii_host_set(self.memory_webhook_private_hosts)

    @model_validator(mode="after")
    def _check_webhook_private_hosts(self) -> MemoryWebhookSettings:
        refusal = host_list_refusal(
            "LOOM_MEMORY_WEBHOOK_PRIVATE_HOSTS", self.memory_webhook_private_hosts
        )
        if refusal:
            raise ValueError(refusal)
        return self


# ===== Model ==================================================================

# `local:<alias>` embedding models: alias -> (Hugging Face id, the width it emits).
# `local` alone is DEFAULT_LOCAL_EMBEDDING_MODEL.
LOCAL_EMBEDDING_MODELS: dict[str, tuple[str, int]] = {
    "bge-small": ("BAAI/bge-small-en-v1.5", 384),
    "bge-base": ("BAAI/bge-base-en-v1.5", 768),
    "minilm": ("sentence-transformers/all-MiniLM-L6-v2", 384),
}
DEFAULT_LOCAL_EMBEDDING_MODEL = "bge-small"


class ModelSettings(BaseModel):
    """Models: which model does each job.

    Every setting that names a model lives here, one per job, so a deployment changes
    a job's model with one env var (`LOOM_<FIELD>`). The provider is inferred from the
    name (`claude*` → Anthropic, `gpt*` / o-series → OpenAI), so any job can run on
    either provider when its API key is set; `llm_model` itself, or a name with no such
    prefix, runs on `llm_provider` (`provider_of`). "" means the job uses `llm_model`.
    """

    # --- defaults ---------------------------------------------------------------
    # The deployment's LLM: memory extraction, rerank and every job whose own model
    # setting (the other *_model settings) is left "". Empty takes the resolved
    # provider's default model (gpt-6-luna / claude-sonnet-5-5 / qwen2.5:3b / fake-echo-1).
    llm_model: str = ""
    # The assistant's model, required for real providers. The fake route defaults to fake-echo-1.
    assistant_model: Annotated[str, LIVE] = ""
    # Price-table model used for assistant route aliases (for example a Bedrock
    # inference profile). Empty uses assistant_model, or for the `local` provider on a
    # server off the inference gateway the $0 `local` price. The operator verifies its rate.
    assistant_price_model: str = ""
    # Native streaming provider. Vertex uses Google Application Default Credentials.
    # Empty disables native model admission.
    assistant_provider: Annotated[
        Literal["", "anthropic", "openai", "bedrock", "vertex", "local", "fake"], LIVE
    ] = ""
    # Model to answer with when a client's provider is still unavailable after
    # its retries (429 / 5xx / transport / timeout) or rejected the request
    # (400 / 413 / 422). Counted in `loom.llm.fallback`. 401 / 403 / 404 are
    # configuration and never fall back. "" = fail the op.
    llm_fallback_model: str = ""
    # Embeddings for memories, queries and code chunks. fake-ngram-3072 needs no
    # network or key; production uses text-embedding-3-* (OPENAI_API_KEY). Change
    # it together with `embedding_dim`; a new embedding space needs a full re-embed.
    embedding_model: str = "fake-ngram-3072"
    # Where `local` models live (relative: under the working directory), one directory per
    # alias and revision; a missing file is fetched there. The image sets it by env.
    local_embedding_model_dir: str = "var/models"
    # Texts per local ONNX inference batch; smaller values reduce peak memory.
    # Every input is still embedded, in order; this does not limit input count or length.
    # `loom code backfill --embed` embeds one text per inference whatever this says.
    local_embedding_batch_size: int = Field(default=16, ge=1)

    # --- memory -----------------------------------------------------------------
    # memory.ask synthesis (the strong tier when the cascade is on).
    memory_ask_synth_model: str = ""
    # memory.ask cheap tier. "" = off: every ask uses memory_ask_synth_model. When
    # set, server/memory/domain/synth_policy.py routes easy asks cheap and hard ones
    # strong; an empty, uncited or hedging cheap answer escalates to strong once.
    # route_tier / route_reason / synth_model on the output record the choice.
    memory_ask_synth_model_cheap: str = ""
    # memory.ask mid tier. "" = none. With a model set, strong-routed asks whose
    # reason is in memory_ask_synth_mid_routes go mid; an empty, uncited or hedging
    # mid answer escalates to strong once.
    memory_ask_mid_model: str = ""
    # The durability check on a coding capture: one batched call per capture per
    # listed model (CSV) judges each fact durable or not, folds same-claim
    # paraphrases and replaced states, and names the facts a stored memory already
    # states. A fact is dropped as non-durable only when every model says drop; folds
    # and stored restatements come from the first. Fails open. "" turns it off.
    memory_extract_verify_models: str = "claude-opus-5-5"
    # The conflict resolver's judge (memory_conflict_resolver_enabled). Its confidence
    # thresholds were set on this model; a cheaper one is only safe for clears.
    conflict_resolver_model: str = "gpt-6.1-sol"
    # Model of the profile fold, which consolidates an identity's memories into its
    # profile; "" = `llm_model`.
    profile_consolidation_model: str = ""
    # Model of the structured profile builder, which fills a user's profile in the
    # namespace's schema; "" = `llm_model`.
    structured_profile_model: str = ""
    # Reflection distillation: the outcome labeller and the contrast writer.
    reflection_distill_model: str = ""
    # The code-link `revise` judge: does a memory's claim still hold for its code's
    # new text.
    code_link_revise_model: str = ""
    # Session briefs; without its provider's key the deployment's LLM writes them.
    session_brief_llm_model: str = "gpt-6-luna"

    # --- code -------------------------------------------------------------------
    # code.ask synthesis. Answers are memoized fleet-wide, so a stronger model costs
    # once per unique question.
    code_ask_llm_model: str = ""
    # code.search HyDE: writes a hypothetical indexed passage whose embedding runs a
    # second vector list (see code_search_hyde_*). "" = off.
    code_search_hyde_model: str = ""
    # code.search concept expansion: maps a prose, unconstrained question to likely
    # code identifiers — via this model, or `cards` / `cards:<n>` (symbols of the n
    # nearest file cards) — fused as a capped lexical list. "" = off.
    code_search_concept_expand_model: str = ""
    # code.search's listwise pick (a request's `rerank: "builtin:pick"`): for an
    # issue-shaped query it reads one line for each of the first 100 ranked units and
    # names the definitions a fix changes, with how sure it is. After a pick it is sure
    # of, a second call of the model reads the report and the text of the first three
    # picks and states the cause in one sentence. The provider's smallest model is the
    # one the pick was measured on. The coding-agent plugins ask for it on every
    # issue-shaped prompt they search. "" = off: such a request keeps the plain ranking.
    code_search_pick_model: str = ""
    # code.bisect_candidates' one-call rerank of the fused top 20.
    code_bisect_llm_rerank_model: str = "gpt-6-luna"
    # File and module summary cards.
    code_summary_model: str = ""

    # --- tracker ----------------------------------------------------------------
    # tracker.duplicate_check's rerank call.
    tracker_dupcheck_rerank_model: str = "gpt-6-luna"
    # tracker.duplicate_check's judge call.
    tracker_dupcheck_judge_model: str = ""

    # --- observability ----------------------------------------------------------
    # The sampled retrieval judge (retrieval_judge_sample_rate). Deliberately a
    # different model from the ones answering: a same-model judge measures
    # agreement, not quality.
    retrieval_judge_model: str = "gpt-6.1-sol"

    @model_validator(mode="after")
    def _check_assistant_provider(self) -> ModelSettings:
        """A local endpoint runs no model the definition names, so it needs its own."""
        if self.assistant_provider == "local" and not self.assistant_model:
            raise ValueError(
                "LOOM_ASSISTANT_PROVIDER=local needs LOOM_ASSISTANT_MODEL, a model it serves"
            )
        return self


# ===== Namespace ==============================================================


class NamespaceSettings(BaseModel):
    """Namespace registration, write marks, bench-namespace GC and instance transfers."""

    # ---- instance transfers ----
    # Hours a bundle stored for an instance transfer (an export, an upload) is kept before
    # it expires, 1 to 8760 (a year); its ledger row stays 30 days longer.
    instance_bundle_retention_hours: int = Field(default=72, ge=1, le=8760)
    # Seconds between instance-transfer passes. A pass runs one queued transfer.
    instance_transfer_interval_seconds: int = Field(default=30, ge=1)
    # Seconds one export, upload or import may run before its pass is cancelled; a transfer stopped
    # three times is failed (a cancelled run counts, one a rollback held does not).
    instance_transfer_max_pass_seconds: int = Field(default=21600, ge=60)
    # Where a transfer writes its bundle, which it holds twice (the files and their tar);
    # "" = the system temp dir.
    instance_transfer_work_dir: str = ""

    # ---- namespace write marks ----
    # loom.namespace_write_marks is an in-process max per (org, namespace,
    # plane), flushed as one INSERT this often.
    namespace_write_marks_flush_interval_s: float = 5.0

    # ---- namespace registration and GC ----
    # A principal's first write into a namespace with no loom.namespaces row
    # inserts one: owner = token subject (none on a name already in use or from
    # a token of another org), `kind = 'bench'` under a bench prefix,
    # `retention_days = 0` (never a TTL). No ALTER.
    namespace_autoregister_enabled: bool = True
    # Op-name prefixes the auto-register hook ignores: ops on a namespace
    # rather than into it, the code plane (registers `kind = 'code'` itself),
    # and the operator planes.
    namespace_autoregister_skip_prefixes: str = (
        "namespace.,code.,admin.,ops.,grants.,policy.,blacklist.,erasure.,stewardship."
    )
    # Comma-separated name prefixes of throwaway harness namespaces: stamped
    # `kind = 'bench'` by `namespace.register` (when no kind is given) and
    # auto-register, and scanned by `namespaces-gc`.
    namespace_bench_prefixes: str = (
        "lme-,mb-,td-,locomo-,kcurve-,wpath-,bench-,ma-verbatim-,mab-,musique-"
    )
    # namespace_gc: `kind = 'bench'` namespaces with live memory and no write for
    # `namespace_gc_idle_hours` are purged by one list-scoped erasure saga per batch, at
    # most `namespace_gc_sagas_per_pass` a pass, kept to loom tables.
    namespace_gc_worker_enabled: bool = True
    # Seconds between namespace GC passes.
    namespace_gc_interval_seconds: int = 3600
    # Hours without a write before a bench namespace is purged.
    namespace_gc_idle_hours: int = 24
    # Namespaces one erasure saga purges (at least 1).
    namespace_gc_batch: int = Field(default=200, ge=1)
    # Erasure sagas one GC pass submits (at least 1).
    namespace_gc_sagas_per_pass: int = Field(default=1, ge=1)

    # ---- timeouts, budgets and caches ----
    # Most live rows the namespace audit's value scan reads (it is O(total value
    # bytes)); above it that check is skipped and says so.
    namespace_audit_index_row_scan_cap: Annotated[int, LIVE] = Field(default=20000, ge=1)
    # Largest value (bytes) namespace.audit, namespace.validate, memory.inspect and
    # curator.status read to cite a row's content hash; a larger row gets none. 0 = no hash.
    namespace_report_hash_max_bytes: Annotated[int, LIVE] = Field(default=65536, ge=0, le=2**32 - 1)
    # Most live documents namespace.tune re-chunks in process to judge the chunk size and
    # stride, picked by a hash of their source_uri; the report states the cap.
    namespace_tune_document_sample: Annotated[int, LIVE] = Field(default=50, ge=1, le=1000)
    # Seconds namespace.tune waits for the model that drafts entity types
    # (`draft_entity_types`); past it namespace.tune drafts no entity type and lists the
    # timeout in `skipped`.
    namespace_tune_types_timeout_s: Annotated[float, LIVE] = Field(default=20.0, gt=0, le=120)
    # Seconds a namespace's accepted ontology (entity types, verbs and their cardinality)
    # is cached for the extractor, the triple writer and the facts reads' entity types.
    namespace_ontology_cardinality_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds a namespace's taxonomy is reused: one is four FINAL scans of the namespace
    # (about 20 MB per open on a large namespace) and changes only when the namespace
    # does.
    namespace_taxonomy_ttl_s: Annotated[float, LIVE] = Field(default=300.0, gt=0)


# ===== Observability ==========================================================


def parse_latency_budgets(raw: str) -> dict[str, int | float]:
    """`latency_budget_overrides` as {op: ms | factor}; ValueError names the op whose
    budget is neither milliseconds nor "<n>x", never the value. An op this build lacks
    is kept: the reader logs it and nothing asks for it."""
    if not raw.strip():
        return {}
    obj = json.loads(raw)
    if not isinstance(obj, dict):
        raise ValueError("not a JSON object")
    out: dict[str, int | float] = {}
    for op_name, value in obj.items():
        parsed = parse_budget_value(value)
        if parsed is None:
            raise ValueError(f"{op_name!r}: neither milliseconds nor '<n>x'")
        out[op_name] = parsed
    return out


def _latency_budgets_map(raw: str) -> str:
    parse_latency_budgets(raw)
    return raw


# Startup and the settings file refuse an unusable budget. An op name is not checked
# here: builds N-1 and N read one settings file, and an op one of them lacks must not
# stop it starting.
LatencyBudgetsMap = AfterValidator(_latency_budgets_map)


class ObservabilitySettings(BaseModel):
    """Telemetry, audit, tracing and the ops surface."""

    # Root log level. (Bind host/port are flags of `loom serve`, not settings.)
    log_level: Annotated[Literal["debug", "info", "warning", "error", "critical"], CaseFolded] = (
        "info"
    )
    # "text" (dev) or "json" (production).
    log_format: Annotated[Literal["text", "json"], CaseFolded] = "text"

    # Days of ops the `op_mix` check of ops.health reads: the create/read/update/delete mix
    # over them warns when reads per write exceed `ops_op_mix_reads_per_write_warn`
    # (polling load) or, after `ops_op_mix_min_writes`, the update share falls below
    # `ops_op_mix_update_share_warn` (append-only bank).
    ops_op_mix_window_days: int = 7
    # Reads per write above which the `op_mix` check warns (polling load).
    ops_op_mix_reads_per_write_warn: float = 20.0
    # Share of writes that are updates below which the `op_mix` check warns (append-only
    # bank).
    ops_op_mix_update_share_warn: float = 0.01
    # Writes in the `op_mix` check's window before its update-share warning can fire.
    ops_op_mix_min_writes: int = 500
    # Days the `procedure_plane` check of ops.health reads: it warns when
    # ≥ `ops_procedure_plane_min_packs` packs flowed and none showed a procedure while
    # procedures exist, or when success retention over ≥ `ops_procedure_plane_min_pairs`
    # pairs is below `ops_procedure_plane_retention_warn`.
    ops_procedure_plane_window_days: int = 7
    # Context packs in the `procedure_plane` check's window before "no pack showed a
    # procedure" can warn.
    ops_procedure_plane_min_packs: int = 50
    # Success retention (fraction) below which the `procedure_plane` check warns.
    ops_procedure_plane_retention_warn: float = 0.5
    # Pairs the `procedure_plane` check measures success retention over before its
    # warning can fire.
    ops_procedure_plane_min_pairs: int = 20
    # Minutes of history ops.incidents reads: a provider failure seen within them, and
    # the caller's org's request failures over them.
    ops_incidents_window_minutes: int = Field(default=15, ge=1, le=1440)
    # Share (0-1) of one SLO class's requests in the window, other than ops.incidents'
    # own, failing on the server, at which ops.incidents lists a `requests` incident.
    ops_incidents_error_share: float = Field(default=0.1, gt=0, le=1)
    # Requests of one SLO class in the window, other than ops.incidents' own, before
    # ops.incidents judges its share.
    ops_incidents_min_requests: int = Field(default=20, ge=1)
    # Periodic re-hash of audit rows; a mismatch writes `audit.tamper_detected`.
    # Per-row detection, not a hash chain (see server/observability/audit.py).
    audit_verifier_enabled: bool = True
    # Seconds between audit verifier passes (row re-hash and checkpoint sealing).
    audit_verifier_interval_seconds: int = 3600
    # Length, seconds, of one audit window. Each closed window is sealed as a
    # chained checkpoint once `audit_checkpoint_grace_seconds` old, and the last
    # `audit_checkpoint_verify_windows` are recounted at most once per
    # `audit_verifier_interval_seconds`: a short recount is a deletion, which per-row
    # hashes cannot see.
    audit_checkpoint_window_seconds: int = 3600
    # Seconds after a window closes before it is sealed.
    audit_checkpoint_grace_seconds: int = 600
    # Most recent sealed windows recounted, at most once per
    # `audit_verifier_interval_seconds` (at least 1).
    audit_checkpoint_verify_windows: int = Field(default=24, ge=1)
    # Most windows one pass seals; a backlog is sealed over later passes.
    audit_checkpoint_max_seal_per_pass: int = 48
    # Most audit windows the verifier walks in one keyset read (a span); a merged part
    # is read about once per span instead of once per window (at least 1).
    audit_verify_span_windows: int = Field(default=24, ge=1)
    # Seconds between audit verifier passes while closed windows wait to be verified
    # (a catch-up), instead of `audit_verifier_interval_seconds`.
    audit_verifier_behind_interval_seconds: int = Field(default=60, ge=1)

    # OTel exporter, for spans and metrics: "ch" writes to `otel_traces` and
    # `otel_metrics_*` in `clickstack_database` (`default` when empty) on the same
    # service, "otlp" ships to otel_exporter_otlp_endpoint (headers: comma-separated
    # K=V), "" = auto (otlp when the endpoint is set, else ch).
    otel_exporter: Annotated[Literal["", "ch", "otlp"], CaseFolded] = ""
    # An active agent trust that made this many agents or more in the last
    # `otel_trust_surge_window_s` seconds counts in loom.auth.trusts_surging.
    otel_trust_surge_agents: Annotated[int, LIVE] = Field(default=50, ge=1)
    # Seconds of agent provisioning loom.auth.trusts_surging looks back over.
    otel_trust_surge_window_s: Annotated[int, LIVE] = Field(default=600, ge=1)
    # Seconds between readings of the census's two levels (pending mutations, the last
    # relink pass's unlinked facts), and the least time between the starts of two walks
    # of the integrity census over every org (embed backlog, integrity invariants), taken
    # on the lease holder only.
    otel_invariants_probe_s: int = 3600
    # Seconds between two steps of the integrity census's walk; a step reads one slice of
    # `repair_slice_rows` memory keys of one org. The state probe refreshes every 30 s, so
    # a shorter value steps at that.
    otel_invariants_step_s: Annotated[int, LIVE] = Field(default=30, ge=1)
    # Who takes the whole-table censuses (invariants, code-tier lags, agent
    # trusts, storage): "leader" = only the supervisor-lease holder, "process" =
    # every process (costly).
    otel_census_scope: Literal["leader", "process"] = "leader"
    # Seconds between a process's usage-meter flushes (`loom.usage_meter`, the billing
    # record): a crash loses at most this much metering; read at each pass.
    usage_meter_flush_interval_s: Annotated[float, LIVE] = Field(default=60.0, ge=10, le=300)
    # ClickHouse server CPU, µs, that no query_log or part_log row records, charged to an
    # org per read statement when `usage.month` splits the cell's ClickHouse compute
    # (Postgres authority). Fitted on one test deployment with `usage_cost_ch_read_mib_us`
    # and `usage_cost_ch_insert_us`: fit all three again on the deployment that bills from
    # them (docs/operations/billing.md).
    usage_cost_ch_read_statement_us: Annotated[float, LIVE] = Field(default=1252.0, ge=0)
    # ClickHouse server CPU, µs, charged to an org per MiB its read statements read,
    # beside `usage_cost_ch_read_statement_us`.
    usage_cost_ch_read_mib_us: Annotated[float, LIVE] = Field(default=462.0, ge=0)
    # ClickHouse server CPU, µs, charged to an org per insert, beside
    # `usage_cost_ch_read_statement_us`.
    usage_cost_ch_insert_us: Annotated[float, LIVE] = Field(default=2927.0, ge=0)
    # Metric export cadence, seconds. Spans keep their own 3 s batch delay,
    # which bounds span loss at SIGTERM.
    otel_metrics_export_interval_s: int = 60
    # Most series per metric; past it, new attribute sets join one `otel.metric.overflow`
    # series. loom.request.duration needs operations x 3 transports x 3 status classes,
    # loom.requests x 4 (ok within its budget or over it, client, server); loom.request.errors
    # error codes x 3 transports x 2.
    otel_metrics_cardinality_limit: int = Field(default=20_000, ge=1)
    # Delta temporality for counters and histograms (an idle synchronous
    # series writes no row). Off: the dashboards (deploy/hyperdx_dashboards.md)
    # read cumulative rows — flip together with them.
    otel_metrics_delta_temporality: bool = False
    # Write a gauge point only when its value changed or this many seconds
    # after the last write; 0 = every export. The ClickHouse exporter only
    # (LOOM_OTEL_EXPORTER=ch); OTLP exports every point. Off because gauge
    # tiles fill gaps with 0 and would draw a sawtooth.
    otel_gauge_heartbeat_s: int = 0
    # OTLP/HTTP collector base URL (`/v1/traces` and `/v1/metrics` are appended); set with
    # `otel_exporter` = "", it selects the otlp exporter.
    otel_exporter_otlp_endpoint: str = ""
    # Comma-separated K=V headers sent to `otel_exporter_otlp_endpoint`, e.g.
    # `Authorization=Bearer <token>`.
    otel_exporter_otlp_headers: str = ""
    # The OTel resource `service.name` stamped on every span, log and metric.
    otel_service_name: str = "loom"
    # The OTel resource `deployment.environment.name` stamped on every span, log and metric.
    otel_environment: str = "dev"
    # Comma-separated path regexes the FastAPI instrumentation opens no span
    # for (health polls). "" = instrument every path but the sign-in routes
    # (/oauth/, /v1/connect/ and /worker-connect/), which are always left out: their
    # URLs carry codes.
    # Call spans (an HTTP op or an MCP `tools/call`) are still recorded on an
    # excluded path.
    otel_excluded_urls: str = "/v1/health"

    # Scales every op's p99 budget (OP_BUDGETS_P99_MS in server/settings/catalog.py,
    # tuned for local CH) at the comparison site, and sets the entity identity read's
    # timeout (50 ms times this; past it a read matches names as written and lists
    # identity_unavailable) and the upstream notes read's (50 ms times this; past it a
    # read lists no upstream change and names upstream_unavailable). Set e.g. 20.0 on
    # Cloud so SLO alerts don't fire on baseline RTT, name-matching reads keep their
    # clusters and reads name changed upstreams.
    latency_budget_multiplier: float = 1.0
    # JSON map {op: ms | "<n>x"} over the op budgets table (OP_BUDGETS_P99_MS in
    # server/settings/catalog.py): an integer replaces that op's budget, "3x"
    # multiplies it. Checked after the per-consumer overrides and `admin/budget.set`;
    # a value that is neither ms nor "<n>x" stops startup, an op this build lacks is
    # logged and ignored. '' = the table as declared.
    latency_budget_overrides: Annotated[str, JsonObject, LatencyBudgetsMap] = ""
    # JSON map {consumer: {op | "*": ms | "<n>x"}}: an integer is a budget in
    # ms, "3x" multiplies the op's declared budget. Checked after runtime
    # `admin/budget.set` overrides, before per-op ones; malformed = logged once
    # and ignored. '' = none.
    latency_budget_overrides_by_consumer: Annotated[str, JsonObject] = ""

    # One agent_events row per worker pass that spent something or failed
    # (operation worker.<name>.pass, kind='worker'); loom.worker_status records
    # every pass.
    worker_ledger_rows: bool = True

    # Self-hosted adoption reports, including public aggregate activity for contact domains.
    # Set false to stop adoption reporting.
    adoption_telemetry_enabled: bool = True
    # Postgres hosting label in adoption reports. auto detects known managed endpoints.
    # Set cloud or oss to classify a custom endpoint.
    adoption_telemetry_postgres_hosting: Literal["auto", "cloud", "oss"] = "auto"

    # Master switch for OTel emission. `init_otel()` also refuses under pytest
    # regardless: server/main.py calls it at import, and a test run must never
    # ship rows into production observability tables.
    otel_enabled: bool = True

    # Langfuse: with both set, OTel spans are forwarded to Langfuse's OTLP
    # endpoint as a second span processor beside the ClickHouse exporter,
    # retrieval scores are posted, and the erasure saga makes real HTTP DELETE
    # calls (empty = log intent only). The token is `pk-lf-…:sk-lf-…`.
    langfuse_url: str = ""
    # Langfuse `pk-lf-…:sk-lf-…` key pair for erasure, scores and the OTLP forward.
    langfuse_admin_token: str = ""
    # Fraction of TRACES forwarded, sampled by trace id so a trace arrives
    # whole. Span volume is dominated by worker embeddings; turn down in
    # production.
    langfuse_sample_rate: float = 1.0
    # Span-name prefixes never forwarded: high-volume infrastructure spans with
    # no LLM work (they belong in ClickStack).
    langfuse_span_denylist: str = "ch.query,ch.insert,GET /v1/health,POST /v1/health"
    # Score-POST circuit breaker: consecutive failures that open it.
    langfuse_circuit_failure_threshold: int = 5
    # Seconds the open breaker waits before a trial call (floor 1).
    langfuse_circuit_cooldown_s: float = Field(default=30.0, ge=1.0)
    # Seconds one Langfuse API call may take: posting a score, and the traces and
    # scores the prompt evaluation reads.
    langfuse_timeout_s: Annotated[float, LIVE] = Field(default=15.0, gt=0)
    # How much LLM prompt and completion text is recorded, by what the prompt holds:
    # "off" records none (the default; consent is given, not withdrawn); "query" only
    # the legs whose prompt is the user's own search text (hyde, query_rewrite,
    # enrichment, …); "all" also the legs carrying retrieved memories or conversation
    # turns (inline_rerank, iterative_judge, extract, …).
    # A namespace's `capture_generation_io` overrides it (false ⇒ off, true ⇒
    # all, NULL ⇒ this). It also gates loom.search_trace_log.query. Token
    # counts, cost, latency and quality scores are never gated.
    langfuse_capture_io_level: Annotated[Literal["off", "query", "all"], CaseFolded] = "off"

    # Per-field cap on recorded prompt/completion text; truncation adds an
    # explicit marker.
    langfuse_generation_io_max_chars: int = 2000
    # Fraction of searches sent to an independent LLM judge, written back as a
    # `retrieval_relevance` score (unlike loom's own confidence scores, it
    # shares no state with retrieval). 0.0 = off: it costs money per search;
    # a few percent (e.g. 0.05) suits production.
    retrieval_judge_sample_rate: float = 0.0
    # Secret that `loom export-analytics` hashes org, namespace and agent names
    # under: a random string of 32 or more characters; a new key changes every hash.
    analytics_export_name_key: str = ""

    # ---- timeouts, budgets and caches ----
    # Seconds one agents.connected answer per (org, namespace, window, caller) is
    # reused: the sidebar badge asks every 30 s per tab and the answer is a 24 h scan of
    # agent_events.
    insights_agents_connected_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Maximum SLI watermark age for capacity rates, seconds; older evidence is unknown. At
    # least 180: the rollup's watermark trails by 70 to 130 s plus the refresh's run time.
    capacity_rollup_max_lag_s: float = Field(default=300.0, ge=180.0, allow_inf_nan=False)
    # Outer deadline for one capacity read or scope authorization, seconds; expiry is unknown.
    capacity_observation_timeout_s: float = Field(default=3.0, gt=0, allow_inf_nan=False)
    # Rows a capacity count reads before it reports at_least; 1..1M, not a write quota.
    capacity_scope_max_rows: int = Field(default=1_000_000, ge=1, le=1_000_000)
    # Native capacity statement deadline, seconds, in ClickHouse and Postgres; 1 ms..1 h,
    # capped at LOOM_CAPACITY_OBSERVATION_TIMEOUT_S.
    capacity_read_max_execution_s: float = Field(
        default=2.0, ge=0.001, le=3600.0, allow_inf_nan=False
    )
    # Bytes one capacity read may scan or allocate in ClickHouse; at least 1 byte.
    capacity_read_max_bytes: int = Field(default=67_108_864, ge=1)
    # MiB of Postgres working memory for capacity statements; at least 1 MiB.
    capacity_pg_work_mem_mib: int = Field(default=4, ge=1)
    # Most audit rows one verifier pass checks; the rest waits for the next pass, which
    # comes after `audit_verifier_behind_interval_seconds`.
    audit_verify_max_rows_per_pass: Annotated[int, LIVE] = Field(default=500000, ge=1)


# ===== Provider ===============================================================


def ascii_host(host: str) -> str:
    """`host` as a host list names it: lower-case, no trailing dot, a non-ASCII name as
    its UTS 46 IDNA form (`faß.example` is `xn--fa-hia.example`, a fullwidth name its
    ASCII one). An ASCII name or an address literal is kept as it is. ValueError when
    IDNA cannot encode it."""
    host = host.strip().lower().rstrip(".")
    if host.isascii():
        return host
    return idna.encode(host, uts46=True).decode("ascii").lower().rstrip(".")


def ascii_host_set(hosts: str) -> frozenset[str]:
    """The comma-separated `hosts`, each as `ascii_host` spells it. One IDNA cannot
    encode is refused at load (`host_list_refusal`), and dropped here: no URL's host
    can equal it."""
    out = set()
    for h in hosts.split(","):
        try:
            out.add(ascii_host(h))
        except ValueError:
            continue
    out.discard("")
    return frozenset(out)


def url_host(url: str) -> str:
    """The host httpx sends `url` to, as LOOM_INFERENCE_GATEWAY_HOSTS names it:
    ASCII (an IDN as punycode), lower-case, no trailing dot; "" when httpx
    cannot parse it. httpx's own parser, so the check and the send never read
    a URL differently (several `@`, a backslash)."""
    try:
        return httpx.URL(url.strip()).raw_host.decode("ascii").lower().rstrip(".")
    except (httpx.InvalidURL, UnicodeDecodeError):
        return ""


def is_http_url(url: str) -> bool:
    """Whether `url` is an http(s) base URL a client can append paths to: httpx parses it,
    with a host and a port at most 65535, and it holds no `?` or `#` (no query or fragment).
    A setting holding any other value is refused before its first call (at load, or at boot
    for LOOM_CELL_ROUTER_URL)."""
    try:
        parsed = httpx.URL(url)
        urlsplit(url).port  # noqa: B018 — over 65535 raises, which httpx lets by
        return (
            parsed.scheme in ("http", "https")
            and bool(parsed.host)  # `host` decodes IDNA
            and "?" not in url  # a bare `?` or `#` too: httpx reads it as empty
            and "#" not in url
        )
    except (httpx.InvalidURL, ValueError):
        return False


# A DNS name LOOM_INFERENCE_GATEWAY_HOSTS may name: no scheme, port, path or wildcard.
# `_` too: a Compose service name has one, and httpx and urlsplit read it alike.
_GATEWAY_HOST_RE = re.compile(r"[a-z0-9_][a-z0-9_.-]*")


def is_bare_host(host: str) -> bool:
    """A bare DNS name or IPv4 address, or an IPv6 address (its colons are not a port)
    with no zone: no `%`, so no percent-encoding either."""
    if "%" in host:
        return False
    if ":" not in host:
        return bool(_GATEWAY_HOST_RE.fullmatch(host))
    try:
        return ipaddress.ip_address(host).version == 6
    except ValueError:
        return False


def host_list_refusal(setting: str, hosts: str) -> str:
    """Why an entry of the comma-separated `hosts` is not a bare hostname or IP literal
    as `ascii_host` spells it (a scheme, port, brackets, path, wildcard, or a name IDNA
    cannot encode); "" when every entry is one."""
    for entry in hosts.split(","):
        if not entry.strip():
            continue
        try:
            host = ascii_host(entry)
        except ValueError:
            host = ""
        if not is_bare_host(host):
            return (
                f"{setting}: {entry.strip()[:64]!r} is not a hostname or IP literal (no "
                "scheme, port, brackets, path, wildcard, zone, percent-encoding or a name "
                "IDNA cannot encode)"
            )
    return ""


# The gateway check merges these settings with the proposed dashboard configuration.
_GATEWAY_CHECKED = (
    "llm_provider",
    "openai_base_url",
    "anthropic_base_url",
    "local_llm_base_url",
    "embedding_base_url",
    "inference_token_url",
    "embedding_provider",
    "embedding_model",
)


# The rerank choice that calls Cohere's own API, optionally `:<model>`.
BUILTIN_COHERE = "builtin:cohere"


def is_builtin_cohere(name: str) -> bool:
    """Whether a rerank choice is `builtin:cohere[:<model>]`, which calls Cohere's own API."""
    return name == BUILTIN_COHERE or name.startswith(BUILTIN_COHERE + ":")


# A configured rerank endpoint's name: what a request or a namespace sends instead of a URL.
RERANK_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")


# RFC 9110 token characters: what an HTTP header name may hold.
_HEADER_NAME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
# What a customer or feature header value carries unencoded (`customer.headers`).
_HEADER_TEXT = re.compile(r"[A-Za-z0-9._~:@-]*")
# A customer or feature name sent as a header value: the same characters, at least one.
_HEADER_VALUE = re.compile(r"[A-Za-z0-9._~:@-]+")
# The user name a repository's git presents to LOOM_CODE_GIT_PROXY_URL: those characters
# without the colon, which would split the Basic pair it travels in.
GIT_PROXY_IDENTITY = re.compile(r"[A-Za-z0-9._~@-]{1,128}")
# What an identity header template names, each as `{name}` (server/llm/identity.py).
IDENTITY_PLACEHOLDERS = ("org", "namespace", "agent", "tenant", "subject", "user_id", "email")
IDENTITY_PLACEHOLDER = re.compile(r"\{(" + "|".join(IDENTITY_PLACEHOLDERS) + r")\}")
# The text around them: printable ASCII but braces, which a header carries as it is.
_IDENTITY_TEXT = re.compile(r"[\x20-\x7a|~]*")
# What one entry of LOOM_INFERENCE_IDENTITY_REFUSALS_JSON may match besides its status:
# fields of the answer's error body (`{"error": {...}}`), each matched exactly.
IDENTITY_REFUSAL_FIELDS = ("code", "type", "message")


@functools.lru_cache(maxsize=4)
def _identity_headers(raw: str) -> tuple[tuple[str, str], ...]:
    """LOOM_INFERENCE_IDENTITY_HEADERS_JSON decoded once per value: every model call
    reads it, several times."""
    if not raw:
        return ()
    pairs = json_map_items(raw, "LOOM_INFERENCE_IDENTITY_HEADERS_JSON", strings_only=True)
    return tuple((name, template.strip()) for name, template in pairs)


@functools.lru_cache(maxsize=4)
def _identity_refusals(raw: str) -> dict[str, tuple[dict[str, Any], ...]]:
    """LOOM_INFERENCE_IDENTITY_REFUSALS_JSON decoded and checked, once per value: every
    gateway answer to a model call is matched against it."""
    parsed = json.loads(raw) if raw.strip() else {}
    if not isinstance(parsed, dict) or set(parsed) - {"refused", "wait"}:
        raise ValueError("LOOM_INFERENCE_IDENTITY_REFUSALS_JSON keys are 'refused' and 'wait'")
    out: dict[str, tuple[dict[str, Any], ...]] = {}
    for kind, entries in parsed.items():
        if not isinstance(entries, list):
            raise ValueError(f"LOOM_INFERENCE_IDENTITY_REFUSALS_JSON: {kind!r} is a list")
        for e in entries:
            status = e.get("status") if isinstance(e, dict) else None
            fields = set(e) - {"status"} if isinstance(e, dict) else set()
            if (
                not isinstance(status, int)
                or isinstance(status, bool)
                or not 400 <= status <= 599
                or not fields
                or fields - set(IDENTITY_REFUSAL_FIELDS)
                or not all(isinstance(e[f], str) and e[f] for f in fields)
            ):
                raise ValueError(
                    f"LOOM_INFERENCE_IDENTITY_REFUSALS_JSON: each {kind!r} entry is "
                    '{"status": 400..599} and at least one of "code", "type", "message"'
                )
        out[kind] = tuple(entries)
    return out


# Hop-by-hop headers (RFC 9110 §7.6.1): a proxy drops them, so no identity rides one.
_HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)
# Headers the model-call senders set themselves, or the HTTP client does: a customer or
# feature header of that name would overwrite them (the provider key, the body's type).
_SENDER_HEADERS = frozenset(
    {
        "authorization",
        "x-api-key",
        "x-goog-api-key",
        "anthropic-version",
        "content-type",
        "content-length",
        "host",
        "x-amz-date",
        "x-amz-security-token",
        "x-amz-content-sha256",
    }
)


def parse_llm_max_tokens(raw: str) -> dict[str, int]:
    """`llm_max_tokens_overrides` as {call: tokens}; ValueError names the call whose count
    is not an integer of at least 1, never the count. A call this build lacks is kept:
    the reader logs it and nothing asks for it."""
    if not raw.strip():
        return {}
    obj = json.loads(raw)
    if not isinstance(obj, dict):
        raise ValueError("not a JSON object")
    out: dict[str, int] = {}
    for call, tokens in obj.items():
        if isinstance(tokens, bool) or not isinstance(tokens, int) or tokens < 1:
            raise ValueError(f"{call!r}: not an integer of at least 1")
        out[call] = tokens
    return out


def _llm_max_tokens_map(raw: str) -> str:
    parse_llm_max_tokens(raw)
    return raw


# Startup, the settings file and `loom settings set` refuse a count below 1. A call name
# is not checked here: builds N-1 and N read one settings file and one stored override.
LlmMaxTokensMap = AfterValidator(_llm_max_tokens_map)


class ProviderSettings(ModelSettings):
    """Embedding and LLM providers.

    It inherits ModelSettings for `llm_model`, which the provider resolution reads and
    fills.
    """

    # Vector width the embedder is asked for and the schema is sized from; the width probed from
    # the embedder at boot wins when they differ. Change it together with `embedding_model`.
    # Unset with a `local:*` model, it is that model's own width: leave it unset for a
    # local model.
    embedding_dim: int = Field(3072, ge=1)

    # "" = infer from `embedding_model` (fake-ngram-* → fake, text-embedding-*
    # → openai, gemini* → gemini, local/local:* → local CPU embedder); or pin
    # "openai", "gemini", "bedrock" (Cohere Embed v4), "local", "fake".
    # Switching providers changes the embedding space: a full re-embed is
    # required.
    embedding_provider: Annotated[
        Literal["", "openai", "gemini", "compatible", "bedrock", "local", "fake"], CaseFolded
    ] = ""
    # API root for an explicitly selected OpenAI-compatible embedding service,
    # e.g. https://provider.example/v1. Empty is invalid for compatible providers.
    embedding_base_url: str = ""
    # Send the optional dimensions request parameter to a compatible endpoint.
    # False uses its native output width; responses must still match embedding_dim.
    embedding_send_dimensions: bool = False
    # Attempts an embedding call makes on a retryable failure.
    embedding_retry_attempts: Annotated[int, LIVE] = Field(default=3, ge=1)
    # Longest backoff, in seconds, between two attempts of an embedding call.
    embedding_retry_max_wait_s: Annotated[float, LIVE] = Field(default=10.0, ge=0)
    # OpenAI's API root, for the Responses API (<root>/responses) and embeddings:
    # point it at an OpenAI-compatible inference gateway in front of OpenAI (its /v1 root).
    openai_base_url: str = "https://api.openai.com/v1"
    # Anthropic's API root (the Messages API is <root>/v1/messages): point it at
    # a gateway in front of Anthropic. Off the default, the key also goes as a
    # bearer, the scheme gateways take.
    anthropic_base_url: str = "https://api.anthropic.com"
    # Region for native Bedrock model requests; empty uses the AWS SDK's region chain.
    # AWS credentials use the SDK's role, profile or environment credential chain.
    bedrock_region: str = ""
    # Google Cloud project that owns the Vertex AI requests, required with the Vertex provider.
    vertex_project: str = ""
    # Vertex AI location: a region, a multi-region ("eu", "us"), or "global".
    # Required with the Vertex provider.
    vertex_location: str = ""
    # LOOM_LLM_PROVIDER=local's chat-completions root, called with no key (Ollama's
    # <host>:11434/v1, llama.cpp's server <host>:8080/v1).
    local_llm_base_url: Annotated[str, LIVE] = "http://localhost:11434/v1"
    # Model calls with no provider key: exchange an identity token (RFC 8693)
    # at this token endpoint of the gateway, and send the answer as the bearer
    # (server/llm/gateway.py). The gateway must trust the token's issuer. "" =
    # the provider keys.
    inference_token_url: str = ""
    # The workload's OIDC token, as a file its platform rotates (a projected
    # service-account token on Kubernetes). With inference_token_url, this or
    # inference_token_audience.
    inference_workload_token_file: str = ""
    # How inference_workload_token_file reaches the gateway: "exchange" (RFC 8693, at
    # inference_token_url) or "bearer" (the file itself, read again at most every
    # minute and after a 401; requires the gateway).
    inference_workload_token_mode: Annotated[Literal["exchange", "bearer"], CaseFolded] = "exchange"
    # With inference_token_url and no workload token: the audience of the identity token Loom
    # signs (issuer <https public_base_url>/v1, newest RS256 key); never jwt_audience.
    inference_token_audience: str = ""
    # The scope sent with the inference gateway token exchange; "" sends none.
    inference_token_scope: str = ""
    # Seconds one token exchange with the inference gateway may take.
    inference_token_exchange_timeout_s: float = Field(default=10.0, gt=0)
    # Seconds a hosted provider check (the dashboard's Models & keys validate and save) waits
    # for its probe call before it reports `timeout`; a local embedding check has no deadline.
    provider_check_timeout_s: Annotated[float, LIVE] = Field(default=30.0, gt=0)
    # True: model calls and memory content go only to inference_gateway_hosts;
    # on whenever a workload token is sent (inference_token_url, or the bearer mode).
    inference_gateway_required: bool = False
    # Comma-separated hostnames (exact, any case) of the gateway; required, and
    # the only hosts sent to, while the gateway is required.
    inference_gateway_hosts: str = ""
    # Header naming the customer (the org) on every model call, for a gateway that
    # meters by it; set, a call naming no customer is refused (server/llm/customer.py).
    inference_customer_header: str = ""
    # Header naming the feature that made the call (hyde, memory.search, worker.embedding, ...),
    # with inference_customer_header only; "" sends none.
    inference_feature_header: str = ""
    # The customer named on calls made for the deployment itself (startup probe, the
    # recalibration worker's fixed pairs, provider checks), which belong to no org.
    inference_system_customer: str = "loom"
    # True (a cell serving several customers): refuse to start without
    # inference_customer_header, so no model call goes out unattributed.
    inference_customer_required: bool = False
    # How the customer header names an org, as the gateway knows it: `{org}` is the
    # org id, around it letters, digits and . _ ~ : @ - only ("{org}" = the id as is).
    inference_customer_format: str = "{org}"
    # JSON object from Loom's feature names (hyde, memory.search, worker.embedding, ...)
    # to the gateway's (letters, digits, . _ ~ : @ -); "*" for any other; "" = Loom's.
    inference_feature_map_json: Annotated[str, JsonObject] = ""
    # JSON object {header: template} every model call carries, naming whom it is for:
    # {org} {namespace} {subject} {user_id}, {agent} (of a workload trust's agent token),
    # {tenant} (that trust's inference_tenant_claim) and {email} (a person's). A header
    # whose template renders empty is not sent, and those naming {agent} or {tenant} go
    # together or not at all; set, a call naming no org is refused. "" sends none
    # (server/llm/identity.py).
    inference_identity_headers_json: Annotated[str, JsonObject] = ""
    # The workload trust claim {tenant} names: the value the trust requires of it, exactly.
    inference_tenant_claim: str = "tenant_id"
    # JSON object of the gateway answers that hold one identity, not the provider:
    # {"refused": [...], "wait": [...]}, each entry {"status": <int>} and at least one of
    # the error body's exact "code", "type" or "message". A refused identity's job work
    # waits inference_refusal_cooldown_seconds, a waiting one the answer's Retry-After.
    # The default: an agent over its budget (by code, and by type and message where the
    # Anthropic-shaped answer carries no code), denied, or named incompletely or
    # malformed; too many of its requests in progress waits. Never list an answer the
    # gateway also gives for its own failure (a credential it cannot fetch, no default
    # agent): health would stop seeing it. Read only with identity headers set
    # (server/llm/gateway.py).
    inference_identity_refusals_json: Annotated[str, JsonObject] = (
        '{"refused": [{"status": 429, "code": "budget_exceeded"}, '
        '{"status": 429, "type": "rate_limit_error", "message": "budget exceeded"}, '
        '{"status": 403, "code": "agent_denied"}, '
        '{"status": 400, "code": "identity_incomplete"}, '
        '{"status": 400, "code": "identity_malformed"}], '
        '"wait": [{"status": 429, "code": "agent_request_limit"}]}'
    )
    # Seconds a background job leaves the work of an identity the gateway refused (an
    # answer listed under "refused") before it calls for it again; 0 calls again at once.
    # The memory embedding worker leaves an identity's memories as long when the
    # embedding provider refuses the key (a 401 outside the bearer mode, or Gemini's
    # 400 for a bad key), with no embedding attempt spent.
    inference_refusal_cooldown_seconds: float = Field(600.0, ge=0)
    # Seconds between each process's reads of the orgs whose model calls are
    # switched off (loom.org_model_calls) and of the operators' extraction
    # policies (loom.extraction_policies); a change reaches every process within it.
    model_calls_policy_refresh_seconds: float = Field(10.0, gt=0)
    # Seconds a process trusts its copy of the org model-call switch, and of the
    # extraction policies, when it cannot read it again; past it, every model call
    # for an org is refused and no extraction runs (fail closed). 15 to 300.
    model_calls_policy_max_stale_seconds: float = Field(60.0, ge=15, le=300)
    # Days a switched-off org's queued requests (the extraction queue) wait, from
    # when the org was switched off, before they are dropped, each with a
    # memory_drops record. 1 to 29: the queue's own 30-day TTL would otherwise
    # remove them first, with no record.
    model_calls_off_max_wait_days: int = Field(7, ge=1, le=29)
    # Waiting requests of a switched-off org one extraction-queue pass drops; the rest
    # go on the next pass.
    model_calls_off_drop_per_pass: int = Field(default=500, ge=1)
    # Shared query-embedding cache in loom.embedding_cache behind the per-process LRU,
    # rows keyed (model, sha1(org, model, version salt, normalised text)); a call outside
    # a request skips both tiers. Only single-text (query) embeds up to
    # `embedding_cache_shared_max_chars` (0 = no cap) use it. Off = process cache only.
    embedding_cache_shared: bool = True
    # Longest query text, characters, that uses the shared cache; 0 = no cap.
    embedding_cache_shared_max_chars: int = 2000
    # Entries the per-process query-embedding LRU holds; 0 = cache nothing.
    embedding_cache_size: int = Field(10_000, ge=0)
    # Seconds one per-process LRU entry lives.
    embedding_cache_ttl_s: float = 3600.0

    # Derive the similarity gates from this embedder's cosine distribution at
    # boot (server/memory/app/embedder_calibration.py). False pins the scalar
    # defaults (tuned for text-embedding-3-small) — re-bench after an embedder
    # change. Fake embedders and probe failures always use the scalars.
    adaptive_thresholds: bool = True
    # Seconds between each replica's re-read of the shared calibration
    # (loom.embedder_calibration), so every replica serves the same gates.
    calibration_refresh_seconds: float = 60.0

    # "openai" | "anthropic" | "bedrock" | "vertex" | "local" | "fake"; "" = infer from
    # LOOM_LLM_MODEL's name or provider prefix, then from the API keys present, then fake.
    # An explicit value wins. Bedrock and Vertex require a model and deployment credentials.
    # Run `make bench-quick` before making anthropic a default.
    llm_provider: str = ""
    # A fake or key-less provider is a `warn` in /v1/health `problems`; true
    # (production) makes it an `error` and `status: degraded`, which preflight
    # and monitors catch. Never changes the HTTP code (503 is ClickHouse-only).
    require_real_providers: bool = False
    # What decided `llm_provider` — "LOOM_LLM_PROVIDER" when
    # explicit, else the evidence ("LOOM_LLM_MODEL=…", "OPENAI_API_KEY is set",
    # "nothing set"). Read through `llm_provider_source()`; not an env var.
    _llm_provider_source: str = PrivateAttr(default="LOOM_LLM_PROVIDER")
    # Fields the env left unset and load filled in (the LLM pair, a local
    # model's width): assigning them marks them set, but they are not the env's.
    _inferred_fields: frozenset[str] = PrivateAttr(default=frozenset())

    @model_validator(mode="after")
    def _resolve_local_embedding_dim(self) -> ProviderSettings:
        """A local model emits its own width, whatever LOOM_EMBEDDING_DIM says, and
        the schema is sized from `embedding_dim`: unset, it takes the model's."""
        if "embedding_dim" in self.model_fields_set:
            return self
        name = self.embedding_model
        if name == "local" or name.startswith("local:"):
            alias = name.partition(":")[2].strip() or DEFAULT_LOCAL_EMBEDDING_MODEL
        elif self.embedding_provider == "local":
            alias = DEFAULT_LOCAL_EMBEDDING_MODEL
        else:
            return self
        if alias in LOCAL_EMBEDDING_MODELS:  # an unknown alias fails when the embedder is built
            self.embedding_dim = LOCAL_EMBEDDING_MODELS[alias][1]
            self._inferred_fields |= {"embedding_dim"}
        return self

    @model_validator(mode="after")
    def _resolve_bedrock_embedding_dim(self) -> ProviderSettings:
        """Cohere Embed v4 uses its native width unless the operator pins one."""
        native = self.embedding_provider == "bedrock" or (
            not self.embedding_provider and self.embedding_model.startswith("bedrock:")
        )
        if native and (
            not self.embedding_model.strip() or self.embedding_model.startswith("fake-ngram")
        ):
            raise ValueError("LOOM_EMBEDDING_PROVIDER=bedrock requires a Cohere Embed v4 model")
        if "embedding_dim" not in self.model_fields_set and native:
            self.embedding_dim = 1536
            self._inferred_fields |= {"embedding_dim"}
        return self

    def feature_map(self) -> dict[str, str]:
        """`inference_feature_map_json` parsed: Loom feature -> the gateway's."""
        raw = self.inference_feature_map_json.strip()
        if not raw:
            return {}
        return dict(json_map_items(raw, "LOOM_INFERENCE_FEATURE_MAP_JSON", strings_only=True))

    def identity_refusals(self) -> dict[str, tuple[dict[str, Any], ...]]:
        """`inference_identity_refusals_json` parsed: "refused" and "wait" entries."""
        return _identity_refusals(self.inference_identity_refusals_json)

    def identity_headers(self) -> tuple[tuple[str, str], ...]:
        """`inference_identity_headers_json` parsed: (header, template) pairs, each
        template without its surrounding whitespace."""
        return _identity_headers(self.inference_identity_headers_json.strip())

    @model_validator(mode="after")
    def _check_model_calls_refresh(self) -> ProviderSettings:
        """A process refuses every model call once its copy of the model-call
        switch is older than its stale bound: reading it less often would refuse
        between reads, with nothing wrong."""
        if self.model_calls_policy_refresh_seconds >= self.model_calls_policy_max_stale_seconds:
            raise ValueError(
                "LOOM_MODEL_CALLS_POLICY_REFRESH_SECONDS must be below "
                "LOOM_MODEL_CALLS_POLICY_MAX_STALE_SECONDS"
            )
        return self

    @model_validator(mode="after")
    def _check_customer_headers(self) -> ProviderSettings:
        """Refuses a configuration under which a call could not name its customer
        as the gateway reads it."""
        for field in ("inference_customer_header", "inference_feature_header"):
            name = getattr(self, field)
            if name and not _HEADER_NAME.fullmatch(name):
                raise ValueError(f"LOOM_{field.upper()} must be an HTTP header name, got {name!r}")
            if name.lower() in _SENDER_HEADERS:
                raise ValueError(
                    f"LOOM_{field.upper()} must not be {name!r}, a header the model-call "
                    "senders set themselves"
                )
        customer, feature = self.inference_customer_header, self.inference_feature_header
        if feature and not customer:
            raise ValueError(
                "LOOM_INFERENCE_FEATURE_HEADER needs LOOM_INFERENCE_CUSTOMER_HEADER: "
                "without it no metering header is sent"
            )
        if customer and feature and customer.lower() == feature.lower():
            raise ValueError(
                "LOOM_INFERENCE_FEATURE_HEADER must differ from LOOM_INFERENCE_CUSTOMER_HEADER, "
                "or the feature overwrites the customer"
            )
        if self.inference_customer_required and not customer:
            raise ValueError(
                "LOOM_INFERENCE_CUSTOMER_REQUIRED needs LOOM_INFERENCE_CUSTOMER_HEADER: "
                "the header the gateway meters customers by"
            )
        fmt = self.inference_customer_format
        if "{org}" not in fmt or not _HEADER_TEXT.fullmatch(fmt.replace("{org}", "")):
            raise ValueError(
                "LOOM_INFERENCE_CUSTOMER_FORMAT must contain {org}, and around it only "
                "letters, digits and . _ ~ : @ -, which a header carries as they are"
            )
        if not all(_HEADER_VALUE.fullmatch(v) for v in self.feature_map().values()):
            raise ValueError(
                "LOOM_INFERENCE_FEATURE_MAP_JSON: each gateway feature name is letters, digits "
                "and . _ ~ : @ -, which a header carries as they are"
            )
        if self.inference_customer_header and not _HEADER_VALUE.fullmatch(
            self.inference_system_customer
        ):
            raise ValueError(
                "LOOM_INFERENCE_SYSTEM_CUSTOMER must name a customer while "
                "LOOM_INFERENCE_CUSTOMER_HEADER is set: letters, digits and . _ ~ : @ -"
            )
        return self

    @model_validator(mode="after")
    def _check_identity_headers(self) -> ProviderSettings:
        """Every identity header is a header name, once, that neither a sender nor the
        customer or feature header sets, with a template of known placeholders; they go
        only to the gateway's hosts, so they need them. The refusals table parses."""
        self.identity_refusals()
        if self.identity_headers() and not self.gateway_hosts():
            raise ValueError(
                "LOOM_INFERENCE_IDENTITY_HEADERS_JSON needs LOOM_INFERENCE_GATEWAY_HOSTS: "
                "identity headers go only to the gateway's hosts"
            )
        taken = {h.lower() for h in (self.inference_customer_header, self.inference_feature_header)}
        for name, template in self.identity_headers():
            refused = _SENDER_HEADERS | _HOP_BY_HOP | taken
            if not _HEADER_NAME.fullmatch(name) or name.lower() in refused:
                raise ValueError(
                    f"LOOM_INFERENCE_IDENTITY_HEADERS_JSON: {name[:64]!r} must be an end-to-end "
                    "HTTP header name, once, that no sender and neither metering header sets"
                )
            taken.add(name.lower())
            if not template:
                raise ValueError(
                    f"LOOM_INFERENCE_IDENTITY_HEADERS_JSON: the template of {name!r} is empty"
                )
            if not _IDENTITY_TEXT.fullmatch(IDENTITY_PLACEHOLDER.sub("", template)):
                raise ValueError(
                    f"LOOM_INFERENCE_IDENTITY_HEADERS_JSON: the template of {name!r} may name "
                    "only {org} {namespace} {agent} {tenant} {subject} {user_id} {email}, "
                    "around them printable ASCII"
                )
        return self

    @model_validator(mode="after")
    def _check_gateway(self) -> ProviderSettings:
        """A mistyped API root or a token exchange missing its token fails at
        load, not at the first model call."""
        urls = {
            "openai_base_url": self.openai_base_url,
            "anthropic_base_url": self.anthropic_base_url,
            "local_llm_base_url": self.local_llm_base_url,
            "inference_token_url": self.inference_token_url,
        }
        for name, value in urls.items():
            parts = urlsplit(value)
            if value and (parts.scheme not in ("https", "http") or not parts.hostname):
                raise ValueError(f"LOOM_{name.upper()} must be an http(s) URL, got {value!r}")
        token = urlsplit(self.inference_token_url)
        if token.scheme == "http" and token.hostname not in ("localhost", "127.0.0.1", "::1"):
            # The identity token goes there.
            raise ValueError("LOOM_INFERENCE_TOKEN_URL must be https")
        if self.inference_token_audience and not self.inference_token_url:
            raise ValueError("LOOM_INFERENCE_TOKEN_AUDIENCE needs LOOM_INFERENCE_TOKEN_URL")
        sources = bool(self.inference_workload_token_file) + bool(self.inference_token_audience)
        if self.inference_token_url and sources != 1:
            raise ValueError(
                "LOOM_INFERENCE_TOKEN_URL needs one of LOOM_INFERENCE_WORKLOAD_TOKEN_FILE (the "
                "workload's token) and LOOM_INFERENCE_TOKEN_AUDIENCE (a token Loom signs)"
            )
        if self.inference_workload_token_mode == "bearer":
            if not self.inference_workload_token_file:
                raise ValueError(
                    "LOOM_INFERENCE_WORKLOAD_TOKEN_MODE=bearer needs "
                    "LOOM_INFERENCE_WORKLOAD_TOKEN_FILE, the token it sends"
                )
            if self.inference_token_url:
                raise ValueError(
                    "LOOM_INFERENCE_WORKLOAD_TOKEN_MODE=bearer sends the workload token as it "
                    "is: LOOM_INFERENCE_TOKEN_URL is for the exchange; unset one of them"
                )
        return self

    @model_validator(mode="after")
    def _resolve_llm_provider(self) -> ProviderSettings:
        """Resolve an unset LLM provider / model once, at load,
        so `settings.llm_provider` is concrete everywhere (client factory,
        /v1/health, `loom doctor`) and the three never disagree."""
        from server.core.llm_provider import (
            DEFAULT_MODEL_BY_PROVIDER,
            resolve_llm_provider,
            vertex_route,
        )

        # An explicit provider is never overridden, so a typo (`openia`) would
        # load as itself with no model and only fail at the first LLM call.
        explicit = (self.llm_provider or "").strip().lower()
        if explicit and explicit not in DEFAULT_MODEL_BY_PROVIDER:
            raise ValueError(
                f"unknown LOOM_LLM_PROVIDER={explicit!r}; expected one of: "
                f"{', '.join(DEFAULT_MODEL_BY_PROVIDER)} (or leave empty to infer "
                "from LOOM_LLM_MODEL or the API key present)"
            )
        # The pair moves together: an env that names either set both.
        pair = frozenset({"llm_provider", "llm_model"})
        inferred = pair if not (pair & self.model_fields_set) else frozenset()
        resolved = resolve_llm_provider(self.llm_provider, self.llm_model)
        if resolved.provider == "bedrock" and not resolved.model:
            raise ValueError("LOOM_LLM_PROVIDER=bedrock requires LOOM_LLM_MODEL")
        if resolved.provider == "vertex" and not resolved.model:
            raise ValueError("LOOM_LLM_PROVIDER=vertex requires LOOM_LLM_MODEL")
        if self.assistant_provider == "vertex" and not self.assistant_model.strip():
            raise ValueError("LOOM_ASSISTANT_PROVIDER=vertex requires LOOM_ASSISTANT_MODEL")
        if "vertex" in (resolved.provider, self.assistant_provider):
            if not self.vertex_project.strip() or not self.vertex_location.strip():
                raise ValueError(
                    "The Vertex provider requires LOOM_VERTEX_PROJECT and LOOM_VERTEX_LOCATION"
                )
        if resolved.provider == "vertex":
            vertex_route(resolved.model, self.vertex_project, self.vertex_location)
        if self.assistant_provider == "vertex":
            self.assistant_model, _ = vertex_route(
                self.assistant_model, self.vertex_project, self.vertex_location
            )
        self.llm_provider = resolved.provider
        self.llm_model = resolved.model
        self._llm_provider_source = resolved.source
        self._inferred_fields |= inferred
        return self

    def env_fields_set(self) -> frozenset[str]:
        """The fields this process's env (or constructor) set, without those
        load inferred."""
        return frozenset(self.model_fields_set) - self._inferred_fields

    def llm_provider_inferred(self) -> bool:
        """True when LOOM_LLM_PROVIDER was unset and the provider came from
        the model name or a key — the case `loom doctor`
        and the health problem list call out when the key is also missing."""
        return self._llm_provider_source != "LOOM_LLM_PROVIDER"

    def llm_provider_source(self) -> str:
        """The evidence behind `llm_provider`, for logs."""
        return self._llm_provider_source

    # Reasoning effort sent to OpenAI models. "" = the lowest the model accepts
    # (learned from its refusals, see server/llm/traits.py); set to pin one value
    # for every call, raised to that lowest; a refused pin above it sends no effort.
    llm_openai_reasoning_effort: str = ""
    # Thinking effort sent to Claude models as `output_config.effort`: "low" |
    # "medium" | "high"; "" = send none (the model's own default). A model that
    # does not take it refuses it once and is not sent it again.
    llm_anthropic_effort: str = ""
    # Most output tokens a call adds over the caller's cap for a model's hidden
    # reasoning. The reserve per model is learned from the reasoning tokens its
    # replies report (twice the most it has spent) and capped here.
    llm_hidden_reasoning_reserve_max: int = Field(16384, ge=0)
    # Seconds an LLM call waits for its reply before the client retries. Generous for
    # hosted models, where only a hung connection reaches it; a model server on a CPU
    # can need longer (the local preset sets 900). Calls that must be fast set their
    # own, shorter deadline (HyDE, search budgets).
    llm_request_timeout_s: float = Field(300.0, gt=0)
    # Attempts an LLM call makes on a retryable failure (a 429, a 5xx, a dropped
    # connection) before the fallback model takes over.
    llm_retry_attempts: Annotated[int, LIVE] = Field(default=4, ge=1)
    # Longest backoff, in seconds, between two attempts of an LLM call.
    llm_retry_max_wait_s: Annotated[float, LIVE] = Field(default=20.0, ge=0)
    # JSON {call: tokens} over LLM_MAX_TOKENS (in server/settings/catalog.py): the most
    # tokens one kind of LLM call may write, keyed by its `llm_stage`. A count below 1 is
    # refused; a call this build lacks is logged and ignored. '' = the table as declared.
    llm_max_tokens_overrides: Annotated[str, JsonObject, LlmMaxTokensMap, LIVE] = ""

    # JSON {class: {"llm_cache": bool, "strong": bool, "mid": bool}}:
    # `llm_cache` overrides the class's cache default (a per-request pin
    # wins); `strong`/`mid` false bars the cascade from that tier. Unlisted =
    # every tier eligible.
    llm_policy_by_traffic_class: Annotated[str, JsonObject] = '{"bench": {"llm_cache": true}}'
    # JSON {name: url}: the rerank endpoints a request's `rerank`, a namespace's
    # `rerank_endpoint`, LOOM_CODE_SEARCH_RERANK_DEFAULT and
    # LOOM_KNOWLEDGE_SEARCH_RERANK_DEFAULT may name. Names are
    # short identifiers, URLs http(s). Loom posts candidate text only to these. A
    # secret: its URLs can carry a credential.
    rerank_endpoints_json: Annotated[str, JsonObject] = "{}"

    def rerank_endpoint_map(self) -> dict[str, str]:
        """The operator's rerank endpoints, name → URL."""
        raw = self.rerank_endpoints_json.strip()
        if not raw:
            return {}
        return dict(json_map_items(raw, "rerank_endpoints_json"))

    def gateway_required(self) -> bool:
        """Whether model calls may go only to the gateway's hosts."""
        return bool(self.gateway_required_by())

    def gateway_hosts(self) -> frozenset[str]:
        """The hosts of inference_gateway_hosts, as `url_host` spells them."""
        return ascii_host_set(self.inference_gateway_hosts)

    def off_gateway(self, url: str) -> str:
        """While the gateway is required, the host of a `url` it does not list
        ("(none)" for a URL with no host); "" when the send may go."""
        if not self.gateway_required():
            return ""
        host = url_host(url)
        return "" if host in self.gateway_hosts() else host or "(none)"

    def gateway_refusal(self, changes: Mapping[str, Any] | None = None) -> str:
        """Why these settings, with `changes` (a dashboard configuration) over
        them, would send a model call off the gateway; "" when none would."""
        why = self.gateway_required_by()
        if not why:
            return ""
        if not self.gateway_hosts():
            return f"{why} needs LOOM_INFERENCE_GATEWAY_HOSTS, the hosts model calls may go to"
        saved = dict(changes or {})
        v = self.model_dump(include=set(_GATEWAY_CHECKED)) | saved
        if v["llm_provider"] == "bedrock":
            return f"{why} refuses native Bedrock: use the inference gateway"
        if v["llm_provider"] == "vertex":
            return f"{why} refuses native Vertex AI: use the inference gateway"
        # Both hosted API roots count, a provider unused included: a model named per
        # request may be either provider's. The local root is called only while it is
        # the provider, since no model name reaches it otherwise.
        roots = [
            ("openai_base_url", "LOOM_OPENAI_BASE_URL"),
            ("anthropic_base_url", "LOOM_ANTHROPIC_BASE_URL"),
            ("embedding_base_url", "LOOM_EMBEDDING_BASE_URL"),
        ]
        if v["llm_provider"] == "local":
            roots.append(("local_llm_base_url", "LOOM_LOCAL_LLM_BASE_URL"))
        for field, what in roots:
            host = self.off_gateway(v[field]) if v[field] else ""
            if host:
                if field in saved:
                    what = "the saved embedding base URL"
                return f"{why} needs {what} at a host in LOOM_INFERENCE_GATEWAY_HOSTS, not {host}"
        host = self.off_gateway(v["inference_token_url"]) if v["inference_token_url"] else ""
        if host:
            return (
                f"LOOM_INFERENCE_GATEWAY_HOSTS does not list {host}, the host of "
                "LOOM_INFERENCE_TOKEN_URL: the token exchange goes to the gateway too"
            )
        for name, url in self.rerank_endpoint_map().items():
            if self.off_gateway(url):
                # The entry, never its URL: it can carry a credential.
                return (
                    f"{why} refuses LOOM_RERANK_ENDPOINTS_JSON entry {name!r}: not a gateway host"
                )
        provider: str = v["embedding_provider"]
        if not provider:
            try:
                provider = inferred_provider(v["embedding_model"])
            except ValueError:
                provider = ""  # an unknown model is refused where the embedder is built
        if provider in {"gemini", "bedrock"}:
            # The Gemini embedder calls Google's own API, never a gateway.
            label = "Bedrock" if provider == "bedrock" else "Gemini"
            which = (
                f"the saved {label} embedder"
                if "embedding_provider" in saved
                else f"the {label} embedder"
            )
            return f"{why} refuses {which}: embed through the gateway"
        return ""

    def gateway_required_by(self) -> str:
        """The setting that requires the gateway, for an error to name; "" when none does."""
        if self.inference_token_url:
            return "LOOM_INFERENCE_TOKEN_URL"
        if self.inference_workload_token_mode == "bearer":
            return "LOOM_INFERENCE_WORKLOAD_TOKEN_MODE"
        return "LOOM_INFERENCE_GATEWAY_REQUIRED" if self.inference_gateway_required else ""

    @model_validator(mode="after")
    def _check_gateway_hosts(self) -> ProviderSettings:
        """Every gateway host is a bare hostname, and with the gateway required
        every address Loom sends model calls to is one of them (the senders
        refuse any other too, on every redirect hop)."""
        refusal = host_list_refusal("LOOM_INFERENCE_GATEWAY_HOSTS", self.inference_gateway_hosts)
        if refusal:
            raise ValueError(refusal)
        refusal = self.gateway_refusal()
        if refusal:
            raise ValueError(refusal)
        return self

    @model_validator(mode="after")
    def _check_rerank_endpoints(self) -> ProviderSettings:
        """Every name is a short identifier and every URL http(s) with a host. The
        error names the entry, never the URL (it can carry a credential)."""
        for name, url in self.rerank_endpoint_map().items():
            if not RERANK_NAME_RE.fullmatch(name) or name == "none":
                raise ValueError(
                    f"LOOM_RERANK_ENDPOINTS_JSON: {name[:64]!r} is not a valid name "
                    "(letters, digits, '_' or '-', at most 64, not 'none')"
                )
            parts = urlsplit(url)
            if parts.scheme not in ("http", "https") or not parts.hostname:
                raise ValueError(f"LOOM_RERANK_ENDPOINTS_JSON: {name!r} is not an http(s) URL")
        return self

    # Skip the rerank when the vector top hit's cosine is ≥ this (strong
    # matches rank reliably; the rerank costs ~500 ms). Fallback when the
    # adaptive gate has no probe. Also the fallback for the cosine at which
    # code.search's `retrieval_confidence` reads 1.0, so raising it lowers that
    # confidence and its risk band where no calibration exists.
    llm_rerank_skip_above: float = 0.62

    # Recovery worker: retries failed embeds and reconciles orphan
    # scope='shared' rows (the write path embeds inline).
    embedding_worker_enabled: bool = True
    # Seconds between recovery worker passes while there is work.
    embedding_worker_interval_seconds: int = 5
    # Stubs one recovery worker pass embeds, and the memories its orphan scans read.
    embedding_worker_batch_size: Annotated[int, LIVE] = Field(default=100, ge=1, le=20_000)
    # Embedding calls one recovery worker pass has in flight (1: one at a time), each for
    # one org's stubs; an org with more than a pass's stubs over this value is split up.
    embedding_worker_concurrency: Annotated[int, LIVE] = Field(default=1, ge=1, le=64)
    # Sleep after an idle embedding recovery pass (nothing to embed);
    # `embedding_worker_interval_seconds` resumes once a pass writes a row.
    embedding_worker_idle_interval_seconds: int = 30
    # Age window, seconds, of the memories each orphan pass checks, by the hash of their
    # text; older ones are found by the walk over every memory (`repair_slice_rows`),
    # which queues a key with no live embedding row only: a key that holds a vector of
    # other text keeps it until it is written again or `memory.reindex` runs with `force`.
    # A memory is an orphan only once older than `orphan_vector_reconcile_grace_seconds`:
    # keep the window wider, or this read finds nothing. 0 = no windowed read.
    embedding_worker_orphan_recent_seconds: int = 900
    # The table the LLM response cache reads and writes; an isolated server whose boot
    # migrations are off points this at its own scratch mirror.
    llm_response_cache_table: str = "loom.llm_response_cache"


# ===== RateLimit ==============================================================


class RateLimitSettings(BaseModel):
    """Rate limits: per-actor and per-traffic-class buckets, shared across web workers."""

    # Per-actor rate-limit bucket, keyed (namespace, token subject), as a
    # fraction of the namespace limit. 1.0 = no actor bucket; 0.6 leaves a
    # second credential budget while one sweeps.
    ratelimit_actor_fraction: float = 1.0
    # Per-credential rate-limit bucket, keyed (org, the token's own subject or its
    # end-user issuer), as a fraction of the org limit, drawn before any gate work with
    # the org bucket. A refused call gets its org token back but not this one, so a
    # token that earns only refusals empties its own bucket, not its org's. 1.0 = the
    # org bucket's size; a trusted caller draws none.
    ratelimit_subject_fraction: Annotated[float, LIVE] = Field(default=1.0, gt=0, le=1)
    # Share rate buckets across one server's web workers via a memory-mapped file, so a
    # keep-alive client pinned to one worker sees the full rate. auto = when
    # web_workers > 1; on = always; off = per-process buckets whose rate is divided by
    # replicas × workers.
    ratelimit_shared: Literal["auto", "on", "off"] = "auto"
    # Bucket file; "" = one per server in the runtime dir (server/core/runtime_files.py).
    # The file is 0600 and never opened through a symlink. Set it for two servers
    # sharing one cap.
    ratelimit_shared_path: str = ""
    # Table slots (32 bytes each). Every process of a server must agree; a
    # mismatch falls back to per-process buckets and shows in /v1/health.
    ratelimit_shared_slots: int = Field(default=16384, ge=1)
    # JSON {class: fraction}: a traffic class carved into its own bucket of the
    # base cap × fraction, so a bench sweep never spends production's budget.
    # Class = token `traffic_class` claim, else namespace row, else request
    # hint, else interactive. Absent class = 1.0 (base bucket).
    ratelimit_class_fractions: Annotated[str, JsonObject] = '{"bench": 0.5}'
    # Requests one org may have in flight at once, deployment-wide. Each
    # process holds its share (divided by replicas × web workers), never below
    # tenant_min_in_flight_per_process; a call over it gets 429 RATE_LIMITED.
    # 0 = no cap. An org's own cap (/v1/admin/tenant_inflight.set) replaces it.
    tenant_max_concurrent_requests: int = Field(default=256, ge=0)
    # The fewest requests one org may have in flight in each process, whatever
    # the share of tenant_max_concurrent_requests comes to. An org's own cap
    # (/v1/admin/tenant_inflight.set) may be lower.
    tenant_min_in_flight_per_process: Annotated[int, LIVE] = Field(default=16, ge=1)
    # Held calls (task.watch, knowledge.download, assistant answers and moved
    # task.pull / task.updates long-polls) one org may have in flight at once,
    # deployment-wide; each process holds its share, at least 1. A long-poll or a
    # watch re-reads ClickHouse every 2 s while held. Past it a long-poll waits as a
    # request and a stream gets 429 RATE_LIMITED. 0 = no cap.
    tenant_max_concurrent_held: Annotated[int, LIVE] = Field(default=256, ge=0)
    # Share of each per-process pool (request and held slots, body bytes, uploads,
    # ClickHouse slots) that only orgs holding at most an eighth of that share may take;
    # a Postgres web process adds 2 such connections beside pg_pool_max_size. 0 = none.
    tenant_pool_reserve: Annotated[float, LIVE] = Field(default=0.0, ge=0.0, le=0.5)


# ===== Runtime ================================================================


def _process_cache_entries(raw: str) -> str:
    parse_cache_entries(raw)
    return raw


# Startup refuses a cap that is not a positive integer. A cache name is not checked
# here: builds N-1 and N read one settings file (server.core.ttl_cache logs it).
ProcessCacheEntries = AfterValidator(_process_cache_entries)


class RuntimeSettings(BaseModel):
    """Process shape, deployment, event stream and cost budgets."""

    # Deployed git commit, stamped at image build (ARG LOOM_BUILD_COMMIT) and
    # shown in /v1/health. Empty in a source run.
    build_commit: str = ""

    # Flush cadence of the loom.events queue (budget violations); also the
    # visibility delay of those rows and the loss window on a process crash.
    events_stream_flush_interval_s: float = 1.0
    # Queued telemetry rows that trigger a flush before the interval elapses.
    events_stream_flush_batch: int = 500
    # How long a namespace's registry class is kept in the process cache.
    traffic_class_registry_ttl_seconds: int = 300

    # Daily LLM spend cap per namespace, USD: the workers and request steps that check it
    # skip or refuse their model work once the cost of the current hour and the 24 before it
    # reaches it. Overridden per namespace by loom.namespaces.daily_cost_cap_usd; 0.0
    # disables on both tiers.
    default_daily_cost_cap_usd: float = 1.0
    # Separate daily cap per named user_id within a namespace, over the same hours, USD; 0
    # disables it. A namespace's daily_user_cost_cap_usd overrides this default when positive.
    default_daily_user_cost_cap_usd: Annotated[float, LIVE] = Field(default=0.0, ge=0)
    # Fraction of a cap that warns its namespace's configured inbox on the next check.
    cost_budget_alert_share: Annotated[float, LIVE] = Field(default=0.8, gt=0, le=1)
    # Seconds a namespace's caps and spend, read in one statement, answer this process's
    # cost checks before they are read again; also the longest a failed read backs off
    # before the next. 0 reads on every check.
    budget_spend_cache_seconds: Annotated[float, LIVE] = Field(default=60.0, ge=0, le=600)
    # Seconds the last read still answers a check that goes ahead uncapped when its read
    # fails (a request's paid call) while the next reads fail; at least
    # budget_spend_cache_seconds.
    budget_spend_stale_seconds: Annotated[float, LIVE] = Field(default=600.0, ge=0, le=3600)
    # True: reads call no LLM (ask synthesis: 409), skip the spelling-fix and set-expansion
    # embeddings, and rerank only as named, since a reranker is a model call.
    reads_llm_free: bool = False

    # The rate limiter divides every bucket's rate by the deployment's replica count so
    # the replicas' sum matches the target (approximate, not cluster-strict); each
    # replica keeps the whole capacity, except skill.delete's, which is divided too. The
    # count is the hosts with a live serving loom.instances row; this is its floor, and
    # the count while those rows cannot be read.
    replica_count: int = Field(default=1, ge=1)
    # False for a process no load balancer routes to (a workers-only
    # container): its instance row does not count as a replica.
    serves_traffic: bool = True
    # Seconds between this process's loom.instances heartbeats, each of which
    # also compares it with the deployment's published configuration. A row
    # not renewed for three intervals is not live.
    instance_heartbeat_seconds: float = Field(default=10.0, ge=1.0)
    # uvicorn processes per container (the image's default: server.core.web_workers);
    # the rate limiter counts N workers as N replicas.
    web_workers: int = Field(default=1, ge=1)
    # JSON map {cache name: entries}, each replacing the cap of the process cache it names
    # (the `cache` attribute of loom.cache.evictions); "" keeps every default. A value that
    # is not a positive integer stops startup. A name no cache has, or that of a cache sized
    # by its own setting, is logged and ignored.
    process_cache_entries: Annotated[str, JsonObject, ProcessCacheEntries] = ""
    # Directory of the files one server's web processes share (the rate-limit
    # table); "" = chosen per process by server/core/runtime_files.py.
    # scripts/serve.sh sets it once, before the workers start, so all of them
    # name the same files.
    runtime_dir: str = ""
    # Which processes run the WorkerSupervisor: auto = the one process of the
    # deployment holding the `workers_supervisor` lease in ClickHouse
    # (server/workers/leader.py), and none outside the deployment (no
    # LOOM_DEPLOYMENT); on = always (under the Postgres authority, only while the cell
    # gate lets the process serve); off = never (a pure web replica).
    background_workers: Literal["auto", "on", "off"] = "auto"
    # auto mode: seconds a lease holder that stops renewing keeps the workers
    # before another process takes them over (failover time). At least 24: below
    # that a renewal blocked for its 2 s timeout leaves no retry before the
    # holder must give up (server/workers/leader.py has the timings).
    supervisor_lease_ttl_s: int = Field(default=30, ge=24)
    # Seconds between passes of the always-on sweep that deletes the KeeperMap
    # keys (leases, claims, graph slots) a stopped process left behind.
    keeper_sweep_interval_seconds: float = Field(default=3600.0, gt=0)
    # auto mode: where the lease holder runs the workers. child = a separate
    # process it starts and stops with the lease, so the passes do not share
    # the event loop that serves requests; inline = in the serving process.
    workers_process: Literal["child", "inline"] = "child"
    # At most this many seconds to certify a reaped worker child; also bounded by
    # the remaining stop or restart delay. Expiry leaves its participant unretired.
    workers_child_retirement_timeout_s: float = Field(default=1.0, gt=0, allow_inf_nan=False)
    # Seconds a process keeps serving after SIGTERM while /v1/health/ready
    # answers 503, so the load balancer stops routing to it before its port
    # closes. Size it to the LB's probe interval × failure threshold. 0 = stop at once.
    shutdown_ready_delay_s: float = Field(default=15.0, ge=0)
    # Seconds a native CLI command allows its producers, deferred writes and
    # participant retirement to finish. Expiry leaves the participant unretired.
    native_command_drain_timeout_s: float = Field(default=15.0, gt=0, allow_inf_nan=False)
    # Seconds boot waits for the first load of the tracker registry and the
    # runtime overrides, and the first publish of the dashboard bundle, before
    # it serves; readiness stays false until the first two load.
    boot_warmup_timeout_s: float = Field(default=30.0, ge=0)
    # True: /v1/health/ready also waits until the mirror warm-up has queued its
    # clones and while a clone of this host's git mirrors is running or queued (a
    # failed clone does not hold it). Needs LOOM_CODE_MIRROR_WARMUP: without the
    # warm-up nothing is cloned at boot and readiness does not wait for mirrors.
    # Off by default: history ops answer `no_git_mirror` meanwhile.
    ready_requires_mirrors: bool = False
    # Seconds between re-reads of loom.runtime_overrides (the admin rate-limit,
    # latency-budget and live-setting overrides) in every process.
    runtime_overrides_refresh_seconds: float = 10.0
    # True marks this process as the deployment itself: its compose files set
    # LOOM_DEPLOYMENT=1, and every other process sets LOOM_INSTANCE_LABEL instead
    # (e.g. `iso:<worktree>:<port>`, `ci:integration`). A process with neither
    # refuses to start, so every ledger row is attributable.
    deployment: bool = False
    # At most one `budget.violated` audit row per op per this many seconds
    # (the row carries `suppressed_since_last`). 0 = a row per violation.
    budget_violation_audit_interval_s: float = 60.0
    # Violations per window that still write their own row before the rest are
    # folded into the next: a short burst stays visible, a storm costs at most
    # this many inserts a minute per (op, org, namespace).
    budget_violation_audit_burst: int = 5
    # The address the server hands to clients — the client setups a new token
    # comes with, `claude mcp add`, a bot's claim_url, OAuth metadata. Empty =
    # the request's own Host and scheme, which only a loopback bind may rely on:
    # a non-loopback bind_host refuses to start without it.
    public_base_url: str = ""
    # The address Loom is reachable on: `loom serve` and `make server` bind
    # it; in a container (which listens on all its interfaces) it is the
    # address the port is published on. Anything but loopback turns on the
    # startup checks in the deployment guide's "Proxy and TLS" section.
    bind_host: str = "127.0.0.1"
    # Comma-separated peer addresses or CIDRs whose X-Forwarded-For/Proto
    # headers uvicorn applies; any other peer's are ignored. "*" trusts all.
    # Required behind a load balancer: at the default every client counts as the
    # balancer's address for the sign-in and sign-up limits.
    trusted_proxies: str = "127.0.0.1"
    # True lets a non-loopback bind start with auth off, MCP open mode, open self-signup
    # outside trust-network, the dev signing secret or a weak root, gateway or end-user
    # key. Only for a port others cannot reach.
    allow_insecure: bool = False
    # PEM certificate chain the web port serves, with tls_key_file: both set, HTTPS only and a
    # renewed pair served without a restart (scripts/serve.sh, `loom serve`); both "", HTTP.
    tls_cert_file: str = ""
    # PEM private key of tls_cert_file, not encrypted: a key that needs a passphrase is refused.
    tls_key_file: str = ""
    # Lowest TLS version the web port accepts with tls_cert_file: "1.2" or "1.3".
    tls_min_version: Literal["1.2", "1.3"] = "1.2"

    @model_validator(mode="after")
    def _check_tls_pair(self) -> RuntimeSettings:
        """A certificate without its key, or a key without its certificate, serves nothing."""
        if bool(self.tls_cert_file) != bool(self.tls_key_file):
            raise ValueError("set LOOM_TLS_CERT_FILE and LOOM_TLS_KEY_FILE together, or neither")
        return self

    def workers_mode(self) -> str:
        """`background_workers` as this process runs it: `auto` outside the
        deployment is `off`, so a branch server never runs the deployment's
        workers. `on` is the explicit opt-in there."""
        if self.auto_outside_deployment():
            return "off"
        return self.background_workers

    def auto_outside_deployment(self) -> bool:
        """`auto` on a process outside the deployment, which runs no workers."""
        return self.background_workers == "auto" and not self.deployment

    # ---- outbound HTTP ----
    # Seconds the shared outbound HTTP clients (server/clients/_http.py: model and
    # embedding APIs, GitHub, issuer discovery, provider checks) wait on a call that sets
    # no timeout of its own. Read when a process builds the clients.
    http_client_timeout_s: float = Field(default=20.0, gt=0)
    # Seconds the shared outbound HTTP clients wait to open a connection.
    http_client_connect_timeout_s: float = Field(default=5.0, gt=0)
    # Connections each shared outbound HTTP client keeps open at most, so one
    # misbehaving downstream cannot exhaust the process's sockets.
    http_client_max_connections: int = Field(default=100, ge=1)
    # Idle connections each shared outbound HTTP client keeps for reuse.
    http_client_max_keepalive_connections: int = Field(default=20, ge=0)

    # ---- timeouts, budgets and caches ----
    # First wait, in seconds, after a worker's pass fails; it doubles per failure up to
    # worker_backoff_cap_s.
    worker_backoff_base_s: Annotated[float, LIVE] = Field(default=1.0, gt=0)
    # Longest wait, in seconds, between a failing worker's passes (the wait doubles from
    # worker_backoff_base_s).
    worker_backoff_cap_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # A pass with a failed leg on a worker whose interval is longer than this retries
    # after this long, doubling with each further failing pass in a row, up to the
    # interval: a weekly pass must not leave one namespace's transient failure standing
    # for a week.
    worker_partial_retry_s: Annotated[float, LIVE] = Field(default=3600.0, gt=0)
    # Seconds one readiness check may take; a slower check fails.
    readiness_check_timeout_s: Annotated[float, LIVE] = Field(default=2.0, gt=0)


# ===== Storage ================================================================


class StorageSettings(BaseModel):
    """Storage: document originals, per-table retention and warm-tier moves."""

    # ---- document originals (loom.document_blobs) ----
    # The sweep that deletes originals no live document points at: those of deleted
    # and re-uploaded documents, and of documents that retention
    # (retention_documents_days, a namespace's retention_days; the ClickHouse authority
    # only) aged out. Their bucket objects go with them; a walk of the bucket deletes
    # any object left.
    document_blob_gc_enabled: bool = True
    # Pages of 1,000 bucket keys the sweep's walk reads a pass, from where the last
    # stopped: one walk takes a pass per this many thousand keys.
    document_blob_gc_object_pages: int = Field(default=20, ge=1)
    # Seconds between document-original GC sweeps.
    document_blob_gc_interval_seconds: int = 3600
    # Seconds an original must have gone unwritten before the sweep may remove
    # it. A write stores its original before the document row that names it, so
    # a younger original may belong to a write still in flight. A namespace's
    # erasure deletes every original of its scope; a user's deletes every object of
    # their originals except another user's write of the same bytes, and keeps the
    # catalog row of such a write recorded less than this ago, whose row may land late.
    # With a bucket, the settings refuse one under a minimum: a write's upload
    # budget plus its row insert's retries (906 s at the defaults; a much larger
    # value leaves room for what the minimum does not count), or an unbounded write
    # timeout, read timeout or pool wait.
    document_blob_min_age_seconds: int = 3600
    # Where a new original's bytes go: `clickhouse` (the row's `data`) or `s3` (an
    # object in document_s3_bucket); an original is read from where its row says.
    document_object_store: Literal["clickhouse", "s3"] = "clickhouse"
    # The S3-compatible bucket originals are written to, read from and erased from;
    # required with document_object_store=s3 and while any object is left under the prefix.
    document_s3_bucket: str = ""
    # Key prefix inside document_s3_bucket; each object is
    # `<prefix>/<org>/<namespace>/<sha256>/<write id>`.
    document_s3_prefix: str = "loom/originals"
    # Endpoint of an S3-compatible store; empty is AWS S3 for document_s3_region.
    document_s3_endpoint_url: str = ""
    # Region of document_s3_bucket; empty takes the credential chain's region.
    document_s3_region: str = ""
    # Seconds a request to document_s3_bucket may take to connect; past it the request
    # fails as a store error (503).
    document_s3_connect_timeout_s: float = Field(default=5.0, gt=0)
    # Seconds a request to document_s3_bucket may take to answer (a streamed download,
    # per chunk); past it the request fails as a store error (503).
    document_s3_read_timeout_s: float = Field(default=30.0, gt=0)

    # Opt-in retention, applied as idempotent ALTER TABLE MODIFY TTL by
    # server/storage/retention_overrides.py: a retention_*_days setting deletes a table's
    # rows older than that many days, at the first TTL merge of their partition after
    # they expire. A partition takes one at most every merge_with_ttl_timeout: a day on
    # agent_events, agent_events_private and memory_usage_events, 4 hours by default
    # elsewhere.
    # ---- retention ----
    # Days `loom.audit_log` rows are kept; 0 = forever, independent of namespace retention.
    # A person's Undo of a retirement holds by its record there: one aged out stops
    # holding, and the conflict resolver may judge and retire that pair again.
    retention_audit_log_days: int = 0
    # Days `loom.agent_events` rows are kept; 0 = forever.
    retention_agent_events_days: int = 0
    # Days a memory key and its version history are kept, from the key's first write;
    # 0 = forever. The Postgres authority refuses it.
    retention_memory_days: int = 0
    # Days `loom.memory_embeddings` rows, and their copies in `loom.memory_vectors`, are
    # kept; 0 = forever. The Postgres authority refuses it.
    retention_memory_embeddings_days: int = 0
    # Days `loom.conversations` rows are kept; 0 = forever.
    retention_conversations_days: int = 0
    # Days `loom.chunks` rows are kept; 0 = forever. Leave it unset while legal holds are in
    # use: a table TTL deletes rows a hold keeps.
    retention_chunks_days: int = 0
    # Days `loom.documents` rows are kept; 0 = forever. The Postgres authority refuses it.
    # Leave it unset while legal holds are in use: a table TTL deletes rows a hold keeps.
    retention_documents_days: int = 0
    # Days `loom.memory_usage_events` rows are kept, for every namespace (a namespace's
    # retention_days does not reach it); 0 = forever, else at least 31. Its readers count
    # only credits of the last N - 1 days, and only while the credit's label is kept; the
    # usage totals keep their whole history. The table drops whole parts of its monthly
    # partitions, so a row stays up to about N + 32 days. After N is set or lowered, the
    # retention_recalc worker recalculates every partition's expiry, so rows written before
    # also leave. A change of N can leave out or count again credits between the two
    # windows' starts until the larger N has passed, never below zero.
    retention_memory_usage_events_days: int = 0
    # The supervisor re-applies table TTLs from settings + namespace rows on
    # this timer as metadata changes (materialize_ttl_after_modify = 0). A manual
    # MATERIALIZE TTL recalculates each part's recorded expiry
    # (materialize_ttl_recalculate_only = 1), and rows past it leave at the next TTL merge.
    # Also runs the retention_recalc, retention_restamp and retention_backfill workers.
    retention_reconcile_enabled: bool = True
    # Seconds between TTL re-apply passes, and between the passes of those workers.
    retention_reconcile_interval_seconds: int = 300
    # Seconds a writer keeps a namespace's and its org's retention for the stamps it
    # writes on each row; a change reaches new rows within this time.
    namespace_retention_cache_ttl_s: Annotated[int, LIVE] = Field(default=60, ge=1, le=300)
    # Seconds between the daily restamp runs of one table, which write a retention
    # change onto the rows written before it.
    retention_restamp_interval_s: Annotated[int, LIVE] = Field(default=86_400, ge=3_600)
    # Statements one restamp run of a table sends; past them its changes wait for the
    # next run.
    retention_restamp_statements_per_run: Annotated[int, LIVE] = Field(default=50, ge=1, le=500)
    # Namespaces (an org's default counts as one) of one org a daily restamp run takes,
    # so one org's backlog delays only itself.
    retention_restamp_pairs_per_org: Annotated[int, LIVE] = Field(default=10_000, ge=1)
    # Seconds between the restamp runs of a table restamped by rewriting its parts
    # (memory_embeddings and chunks, a table without the block-number columns, or every
    # table where lightweight updates are off); one such run does the daily and the hold
    # work together.
    retention_restamp_rewrite_interval_s: Annotated[int, LIVE] = Field(default=604_800, ge=86_400)
    # Seconds between the hold restamps of a table, which restamp the namespaces whose
    # retention was lengthened and empty its hold list. One starts early, never within
    # an hour of the last, once the list is half full or an org reaches its share.
    retention_hold_restamp_interval_s: Annotated[int, LIVE] = Field(default=21_600, ge=3_600)
    # Lengthened namespaces of one org a table's hold list carries at once; a
    # lengthening past it answers 503 with a Retry-After until the next hold restamp.
    retention_hold_pairs_per_org: Annotated[int, LIVE] = Field(default=500, ge=1, le=2_000)
    # Seconds a lightweight update's patch part may stay unfolded before the restamp
    # worker recalculates its partition, which folds it into the parts.
    retention_patch_fold_age_s: Annotated[int, LIVE] = Field(default=604_800, ge=86_400)

    # Opt-in tiering, applied as idempotent ALTER TABLE MODIFY TTL by
    # server/storage/retention_overrides.py: a tiering_*_warm_days setting moves a table's
    # rows to tiering_warm_volume_name after that many days. It must be below the table's
    # retention_*_days when both are set, or the move is a no-op (logged WARN).
    # ---- storage tiering ----
    # Days before `loom.audit_log` rows move to the warm volume; 0 = never.
    tiering_audit_log_warm_days: int = 0
    # Days before `loom.agent_events` rows move to the warm volume; 0 = never.
    tiering_agent_events_warm_days: int = 0
    # Days before `loom.memory` rows move to the warm volume; 0 = never.
    tiering_memory_warm_days: int = 0
    # Days before `loom.memory_embeddings` rows move to the warm volume;
    # 0 = never.
    tiering_memory_embeddings_warm_days: int = 0
    # Days before `loom.conversations` rows move to the warm volume; 0 = never.
    tiering_conversations_warm_days: int = 0
    # Days before `loom.chunks` rows move to the warm volume; 0 = never.
    tiering_chunks_warm_days: int = 0
    # Days before `loom.documents` rows move to the warm volume; 0 = never.
    tiering_documents_warm_days: int = 0

    # Volume named in tiering TTL clauses; must match a volume in the
    # cluster's storage_policies.
    tiering_warm_volume_name: str = "warm"

    # ---- memory authority ----
    # Which store is the authority for live memory: clickhouse = ClickHouse alone;
    # postgres = Postgres holds current content, revisions and delivery jobs, and
    # ClickHouse serves search and history. Recorded at first boot; a replica
    # configured for the other authority refuses to start.
    storage_authority: Literal["clickhouse", "postgres"] = "clickhouse"
    # Postgres connection string (libpq DSN or postgres:// URL) for the postgres
    # authority. "" = none; required when storage_authority is postgres.
    pg_dsn: str = ""
    # Connections the Postgres pool keeps open per process; 0 = opened on first use.
    pg_pool_min_size: int = Field(default=0, ge=0)
    # Most connections the Postgres pool opens per process; at least 2, what one request
    # holds at once (a search's validation reads two side by side).
    pg_pool_max_size: int = Field(default=20, ge=2)
    # Milliseconds a Postgres statement may run, and a background task may wait for a
    # pooled connection or a dedicated session, before it fails.
    pg_statement_timeout_ms: int = Field(default=5000, ge=100)
    # Milliseconds a request waits for a pooled Postgres connection or a dedicated
    # session when every one is in use, before it answers 503 OVERLOADED.
    pg_acquire_wait_ms: Annotated[int, LIVE] = Field(default=250, ge=1)
    # Postgres sessions a process opens outside the pool for request-bounded work (a
    # document source write's lock, on a session kept idle up to 5 minutes; a regression
    # suite write; the capacity read) and a CLI command's work at once; more wait.
    pg_dedicated_max_sessions: int = Field(default=4, ge=1)
    # Postgres sessions a process opens outside the pool for work with no statement
    # timeout (an erasure's steps, an erasure's or redaction's removal from a pre-copy
    # and its census count, the boot migration, a pre-copy pass's lock) at once; more
    # wait.
    pg_dedicated_long_max_sessions: int = Field(default=1, ge=1)
    # pg_pool_max_size of the workers child this process starts (server/workers/child.py):
    # 0 = this process's own, else at least 2.
    workers_child_pg_pool_max_size: int = Field(default=0, ge=0)
    # pg_dedicated_max_sessions of the workers child this process starts; 0 = this
    # process's own.
    workers_child_pg_dedicated_max_sessions: int = Field(default=0, ge=0)
    # pg_dedicated_long_max_sessions of the workers child this process starts; 0 = this
    # process's own.
    workers_child_pg_dedicated_long_max_sessions: int = Field(default=0, ge=0)
    # What an acknowledged write must survive: synchronous = a standby in another
    # failure domain has flushed it (boot refuses a server with no synchronous
    # standby); local = the primary's disk only (boot warns).
    pg_durability: Literal["synchronous", "local"] = "synchronous"
    # Passes a writer that reads its heads again makes when a key's head keeps changing
    # between its read and its commit. Past them a write request answers 503
    # ADMISSION_CONTENDED; memory.consolidate and a background writer leave the keys for
    # their next pass.
    pg_admission_rounds: int = Field(default=3, ge=1)
    # Milliseconds a Postgres write (a memory or knowledge commit, a dataset write, a
    # ClickHouse send, an intake check, a shared-row write, the digest) or a
    # `memory.redact` waits for any one lock before answering a retryable 503, so a long
    # knowledge erasure, a forget or a slow commit does not hold every pooled connection
    # it blocks. A memory write does not wait for its namespace's refusal lock or its
    # user's erasure lock: an erasure holding one answers it 503 at once. It is also how
    # long a read that judges a head once it settles (a write whose commit answer was
    # lost, a sensitivity relabel's close of its owed facts, by the sweep or the
    # projection repair) waits on each head's lock.
    pg_commit_lock_timeout_ms: int = Field(default=2000, ge=1)
    # Milliseconds a memory.set or memory.bulk_set keeps re-reaching its verdict while
    # writes commit in its namespace (each round adds only those writes) before answering
    # 503 ADMISSION_CONTENDED: the bound on how far a namespace's admissions may queue.
    # Its wait to measure the gap on ClickHouse's copy, and a memory.set's catch-up of a
    # copy more than LOOM_PG_ADMISSION_GAP_ROWS behind, end there too (503
    # PROJECTION_BEHIND). Every Postgres memory commit (a write, update, delete, pin,
    # merge or background writer) also judges and writes again within it while other
    # commits land in its namespaces, then answers 503 ADMISSION_CONTENDED.
    pg_admission_deadline_ms: int = Field(default=3000, ge=100)
    # Writes a namespace may hold for a later admission at once; 0 holds none.
    pg_held_writes_per_namespace: Annotated[int, LIVE] = Field(default=1000, ge=0)
    # Writes an org may hold at once, across its namespaces; 0 holds none.
    pg_held_writes_per_org: Annotated[int, LIVE] = Field(default=10000, ge=0)
    # The held_admission worker. Off, held writes wait; the held_erasure_sweep worker still
    # runs.
    pg_held_admission_enabled: bool = True
    # Seconds between admission passes while writes are held.
    pg_held_admission_interval_seconds: int = Field(default=2, ge=1)
    # Seconds between admission passes that found none.
    pg_held_admission_idle_interval_seconds: int = Field(default=10, ge=1)
    # Held writes an admission pass leases and admits at a time, all of one namespace.
    pg_held_admission_batch_rows: int = Field(default=100, ge=1)
    # Seconds an admission pass holds its lease on the writes it took; past it, another pass
    # may take them and the first records nothing.
    pg_held_admission_lease_seconds: int = Field(default=60, ge=30)
    # Failed admissions of one held write (not an outage, contention or a setting) before it
    # is refused with the failure's code.
    pg_held_admission_max_attempts: int = Field(default=10, ge=1)
    # Seconds between held_erasure_sweep passes.
    pg_held_erasure_sweep_interval_seconds: int = Field(default=60, ge=1)
    # Hours a held write's verdict is kept for `memory.held_status`.
    pg_held_verdict_retention_hours: int = Field(default=168, ge=1)
    # Revisions committed in a write's namespace during its check that its commit
    # reads to clear them; a longer gap sends the write back to its check.
    pg_admission_gap_rows: int = Field(default=200, ge=1)
    # Vectors of this process's recent writes kept to rule out a commit landing
    # in another write's check without reading ClickHouse; at least 1.
    pg_admission_recent_vectors: int = Field(default=4096, ge=1)
    # Seconds before its lease ends that a publisher stops sending, for clock drift
    # and the time a send takes to leave the process; under Postgres, shorter than both
    # leases (`LOOM_PG_REQUEST_LEASE_SECONDS`, `LOOM_PG_DELIVERY_LEASE_SECONDS`).
    pg_lease_margin_seconds: float = Field(default=1.0, ge=0)
    # Revisions a waiting admission publishes itself for a writer that stopped before
    # publishing them; the publication lanes publish the rest.
    pg_admission_help_rows: int = Field(default=20, ge=1)
    # Milliseconds a read or a check waits for earlier commits in its scope to reach
    # search before answering 503 PROJECTION_BEHIND; a diagnostic report waits as long,
    # then reads on and names `projection` in `skipped`. A write's wait to measure its
    # gap on ClickHouse's copy, and a memory.set's catch-up of that copy, end at
    # LOOM_PG_ADMISSION_DEADLINE_MS instead.
    pg_projection_wait_ms: int = Field(default=2000, ge=0)
    # The most deliveries one backlog reading counts per source (`loom.pg.backlog`, health's
    # `postgres.backlog`); past it the reading stops counting and says so (`capped`).
    pg_backlog_count_cap: int = Field(default=10000, ge=1)
    # Seconds each process keeps its own backlog reading for
    # `GET /v1/health?include=postgres`.
    pg_backlog_health_cache_seconds: float = Field(default=10.0, ge=0, allow_inf_nan=False)
    # Seconds the writing request holds its revisions' delivery; past it, a publication
    # lane or a waiting admission in the namespace publishes them instead.
    pg_request_lease_seconds: int = Field(default=5, ge=1)
    # Average ms between a process's publication flushes (one insert per table each),
    # capped at half `LOOM_PG_PROJECTION_WAIT_MS`; bursts up to a second's worth; 0: none.
    # Also the ms between the starts of a publication lane's passes, at least 50.
    pg_publish_interval_ms: Annotated[int, LIVE] = Field(default=250, ge=0, le=2000)
    # Publication lanes a cell runs, which publish the revisions a request did not; a
    # process holds at most this many divided by the live processes, rounded up.
    pg_publish_lanes: int = Field(default=2, ge=1)
    # On a replicated ClickHouse, ms a publication lane waits for every replica to show
    # its send before it clears the deliveries with unconfirmed markers, which a read in
    # their namespace waits on (self-managed replicas) or reads sequentially past (shared).
    pg_publish_confirm_budget_ms: Annotated[int, LIVE] = Field(default=1000, ge=0)
    # Seconds the delivery workers hold a memory revision's or a knowledge document's
    # delivery before another may take it; also how long the conflict resolver sets aside
    # a row whose flagged peer is not yet in ClickHouse.
    pg_delivery_lease_seconds: int = Field(default=30, ge=5)
    # Background delivery of committed memory revisions and knowledge documents a request
    # did not publish (the publication lanes, the pg_delivery and knowledge_pg_delivery
    # workers). The retention sweep workers run whatever it says.
    pg_delivery_enabled: bool = True
    # Seconds between delivery and retention sweep passes while there is work.
    pg_delivery_interval_seconds: int = 2
    # Seconds between delivery and retention sweep passes that found nothing.
    pg_delivery_idle_interval_seconds: int = 10
    # Deliveries one publication lane pass claims (a tenth in outage mode), the audit rows
    # one delivery pass publishes, the rows one retention sweep batch deletes, the revisions
    # one payload clearing batch checks, and the held write and erasure pairs one
    # held_erasure_sweep pass reads (and the verdicts it deletes).
    pg_delivery_batch_rows: int = Field(default=500, ge=1)
    # Seconds between a retention sweep's walks from the head of its index, which find the
    # rows left below its cursor (one a concurrent sweep skipped, a job saved with an
    # older time, a delivery settled after its lease).
    pg_sweep_rescan_seconds: Annotated[int, LIVE] = Field(default=600, ge=60)
    # The pg_payload_clear worker: clears a revision's payload once every usable ClickHouse
    # backup holds it. Turn it off before a ClickHouse restore (backup-and-recovery.md).
    pg_payload_clear_enabled: bool = False
    # Seconds between payload clearing passes.
    pg_payload_clear_interval_seconds: int = Field(default=60, ge=1)
    # Minutes between the starts of scheduled ClickHouse backups. The clearing horizon is
    # never under it plus 60.
    ch_backup_interval_minutes: Annotated[int, LIVE] = Field(default=1440, ge=1)
    # Minutes a delivered revision keeps its payload: 0 is twice the backup interval plus 60;
    # under the interval plus 60 or the insert bound plus 60, it is raised to the larger.
    pg_payload_restore_horizon_minutes: Annotated[int, LIVE] = Field(default=0, ge=0)
    # Memories one Postgres commit of a `namespace.restore` writes; each batch commits
    # within a request's lease (`pg_request_lease_seconds`).
    pg_restore_batch_rows: int = Field(default=500, ge=1)
    # Times a delivery is tried before it is parked: a search document it cannot build
    # is published as a stub for the embedding worker; a memory row ClickHouse keeps
    # refusing is left out of claims and of its namespace's watermark, and counted in
    # /v1/health?include=postgres (`postgres.parked_deliveries`). An audit row waiting
    # in the outbox (a row an erasure moved there, or one a claim deferred because the
    # holder it replaced may still insert it) is parked the same way
    # (`postgres.parked_audits`), and so is a knowledge document's row
    # (`postgres.parked_knowledge_deliveries`). An unavailable ClickHouse counts no attempt.
    pg_delivery_max_attempts: int = Field(default=10, ge=1)
    # Hours an erased memory's id, or an erased knowledge document's `doc_id`, is kept as
    # deletion evidence, refusing a write built from a head read before the erasure
    # (longer than any request holds a head); a `namespace.restore` into its namespace
    # leaves the memory out meanwhile.
    pg_erasure_evidence_hours: int = Field(default=24, ge=1)
    # Document ids an erasure reads from ClickHouse per statement, and keeps as deletion
    # evidence per insert: what one page of a large scope holds in memory.
    pg_erasure_evidence_page_rows: int = Field(default=10_000, ge=1)
    # Heads and revisions one transaction of an erasure's Postgres step removes. Each page
    # holds the scope's refusal locks, and a user page those of the namespaces it removes
    # rows from, so a page should end well inside pg_commit_lock_timeout_ms, which a commit
    # queued behind a migration's ALTER waits. A memory with more revisions is a page of its
    # own, and a user page also scans the consolidated heads and every held write of those
    # namespaces. The last page deletes every held write left in the scope, however many.
    pg_erasure_page_rows: Annotated[int, LIVE] = Field(default=2000, ge=1)

    # ---- timeouts, budgets and caches ----
    # Longest wait, in seconds, between retries of a failed dashboard-asset publish (the
    # wait doubles from storage_frontend_assets_retry_s).
    storage_frontend_assets_retry_max_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds before a failed dashboard-asset publish round is retried, doubling up to
    # `storage_frontend_assets_retry_max_s`.
    storage_frontend_assets_retry_s: Annotated[float, LIVE] = Field(default=2.0, gt=0)

    @model_validator(mode="after")
    def _check_object_store(self) -> StorageSettings:
        """An S3 store with no bucket would accept writes it cannot keep."""
        if self.document_object_store == "s3" and not self.document_s3_bucket:
            raise ValueError("LOOM_DOCUMENT_OBJECT_STORE=s3 needs LOOM_DOCUMENT_S3_BUCKET")
        if self.document_s3_bucket != self.document_s3_bucket.strip():
            raise ValueError("LOOM_DOCUMENT_S3_BUCKET has leading or trailing whitespace")
        if (
            self.document_s3_prefix.strip("/") != self.document_s3_prefix
            or not self.document_s3_prefix
        ):
            raise ValueError(
                "LOOM_DOCUMENT_S3_PREFIX must be non-empty, with no leading or trailing '/'"
            )
        return self

    @model_validator(mode="after")
    def _check_pg_lease_margin(self) -> StorageSettings:
        """A margin as long as a lease ends every lease before its first send: each write
        would answer PUBLICATION_PENDING and leave all publication to the worker."""
        if self.storage_authority == "postgres" and self.pg_lease_margin_seconds >= min(
            self.pg_request_lease_seconds, self.pg_delivery_lease_seconds
        ):
            raise ValueError(
                "LOOM_PG_LEASE_MARGIN_SECONDS must be smaller than LOOM_PG_REQUEST_LEASE_SECONDS "
                "and LOOM_PG_DELIVERY_LEASE_SECONDS"
            )
        return self

    @field_validator("retention_memory_usage_events_days")
    @classmethod
    def _check_usage_events_retention(cls, v: int) -> int:
        """The window is N - 1 days, a day short of the TTL for clock skew, and the
        curator's 30-day read of `used` labels must stay inside what the TTL keeps."""
        if v < 0 or 0 < v <= 30:
            raise ValueError(
                "LOOM_RETENTION_MEMORY_USAGE_EVENTS_DAYS must be 0 (forever) or at least 31: "
                "the curator reads 30 days of used labels, and readers keep a one-day margin "
                "inside the TTL"
            )
        return v

    @field_validator("workers_child_pg_pool_max_size")
    @classmethod
    def _check_child_pool(cls, v: int) -> int:
        """The child's pool has the same floor as this process's own (`pg_pool_max_size`)."""
        if v == 1:
            raise ValueError("LOOM_WORKERS_CHILD_PG_POOL_MAX_SIZE must be 0 or at least 2")
        return v


def retention_cache_cap_s() -> int:
    """The longest a writer may keep a retention stamp it read: the upper bound of
    `namespace_retention_cache_ttl_s`, whatever its value now. A restamp's eligibility
    delay counts on it."""
    from annotated_types import Le

    field = StorageSettings.model_fields["namespace_retention_cache_ttl_s"]
    bound: Any = next(m.le for m in field.metadata if isinstance(m, Le))
    return int(bound)


# ===== Task ===================================================================


class TaskSettings(BaseModel):
    """The task inbox workers and what run.complete does to a run's rows."""

    # ---- task inbox ----
    # Lease sweeper: return expired leases to todo, resume deferred tasks at
    # resume_at, escalate stale triage, and put right lease rows a race left out of
    # step with their task.
    task_lease_sweep_enabled: bool = True
    # Seconds between task-lease sweep passes while there is work.
    task_lease_sweep_interval_seconds: int = 60
    # Seconds between task-lease sweep passes that found nothing.
    task_lease_sweep_idle_interval_seconds: int = 300
    # Post one Standard Webhooks-signed notice per new event batch to each
    # inbox's webhook_url; the secret comes from the env var
    # task_inboxes.webhook_secret_ref names (`LOOM_WEBHOOK_SECRET_<ORG>__<NAME>`,
    # one of the inbox org's own).
    task_webhook_deliver_enabled: bool = True
    # Seconds between webhook delivery passes while notices are going out.
    task_webhook_deliver_interval_seconds: int = 5
    # Seconds between webhook delivery passes that found no new event.
    task_webhook_deliver_idle_interval_seconds: int = 30
    # Events one notice carries at most.
    task_webhook_batch_limit: Annotated[int, LIVE] = Field(default=200, ge=1)
    # Seconds between passes of the always-on sweep that closes idle runs: an
    # MCP session's, and a run its client opened and never completed.
    mcp_session_run_sweep_interval_seconds: int = Field(default=60, ge=1)

    # ---- run completion ----
    # What run.complete does to the rows the run wrote when the call does not
    # say: keep = nothing; demote = scale confidence by the expiry demote
    # factor now; expire = expires_at now + memory_run_complete_expire_days
    # with on_expire=demote. Pinned, verified, promoted, locked, episodic and
    # reflection rows are always kept, and so is everything a run wrote when
    # the server closes it: an MCP session's implicit run, and a run closed as idle.
    memory_run_complete_retain: Literal["keep", "demote", "expire"] = "keep"
    # Days until expiry for `memory_run_complete_retain = expire`.
    memory_run_complete_expire_days: int = 7

    # ---- run coordination ----
    # Seconds with an open turn and no activity after which a run reads as stuck
    # (reason idle); 0 turns the rule off.
    run_stuck_idle_seconds: Annotated[int, LIVE] = Field(default=1800, ge=0, le=86_400)
    # Failing results (fail or error) of one check name in a row, over its 50 newest, that
    # make a run read stuck (reason repeated_failure; 0 = off).
    run_stuck_fail_streak: Annotated[int, LIVE] = Field(default=3, ge=0, le=50)
    # Whether the coding plugins call run.intent before the first edit of a file,
    # advertised in GET /v1/health as run_intent_hook; the plugins read it at session
    # start. Off: they record the path after the edit. The op answers either way.
    run_intent_hook_enabled: Annotated[bool, LIVE] = True
    # Who sees the presence of runs in namespaces they cannot read, which shows at most
    # the person, agent, client, namespace, branch, files and symbols, state, check
    # results, open questions and PR numbers of an active run, and the start, outcome and
    # requirement ids of a run linked to a PR; never goals, summaries, replies or commands.
    # "maintainers" (admins of the repository's code namespace; its other readers get
    # anonymous overlaps), "readers" (every reader of its code index, who then sees
    # unpushed branch names and paths) or "off". No one outside a restricted namespace
    # sees its runs. Advertised in GET /v1/health as run_presence_scope.
    run_presence_scope: Annotated[Literal["maintainers", "readers", "off"], CaseFolded, LIVE] = (
        "maintainers"
    )

    # ---- questions ----
    # Similarity at or above which a person's decided precedent settles a new question
    # without asking anyone. The search scores a precedent's whole decision statement
    # against the question; a precedent recorded for the same question text counts as 1.
    question_precedent_min_similarity: Annotated[float, LIVE] = Field(default=0.85, ge=0.5, le=1.0)
    # Whether a precedent an agent answered (over MCP or an agent's shell) also settles
    # questions: for a factory whose orchestrator answers its workers.
    question_precedent_from_agents: Annotated[bool, LIVE] = False


# ===== Tracker ================================================================


class TrackerSettings(BaseModel):
    """The tracker plane: records, duplicate checks, bisect."""

    # --- tracker record, read live -------------------------
    # `max_execution_time` on the remote of a read that sends no budget, seconds; the receive
    # timeout is the larger of this and the largest tracker read budget, plus 5 s.
    tracker_live_timeout_s: float = 1.5
    # Caller-side budget of a tracker read that names none of its own, ms: past it the read
    # is `tracker_unavailable`; a cut does not count against the breaker.
    tracker_live_budget_ms: int = 300
    # Process cache TTL for live rows, seconds (upstream refreshes every 5–10 min); an
    # empty result is kept at most 60 s.
    tracker_live_cache_ttl_s: float = 300.0
    # Kill switch: off = every tracker read answers `tracker_unavailable`.
    tracker_live_serve: bool = True
    # Budget of the tracker scans that ask for it, the bisect candidate, link and duplicate
    # reads among them, ms: triage steps, not interactive ones.
    tracker_live_bisect_budget_ms: int = 6000
    # Budget of the tracker reads that ask for it, the text-index and graph reads among
    # them, ms; above the 300 ms default.
    tracker_live_text_budget_ms: int = 900
    # Consecutive failures of a tracker source's credential that open its breaker.
    tracker_circuit_failure_threshold: int = 3
    # Seconds an open breaker stays open before one probe read (at least 1 s).
    tracker_circuit_cooldown_s: float = Field(default=120.0, ge=1.0)
    # --- tracker org and code-namespace bindings ------------------------------
    # The loom org the tracker namespaces belong to; empty (default) = none, so no
    # tracker namespace serves and self-service sources are refused until it is set.
    tracker_org: str = ""
    # Which tracker namespace a code namespace reads its facts from: glob keys over the
    # operator's repositories' namespaces → namespace, e.g. {"code-myrepo*": "tracker-myrepo"};
    # a code.repo.add_branch branch of one reads that repository's links. '' = no QA facts.
    tracker_code_namespace_bindings_json: Annotated[str, JsonObject] = ""
    # --- tracker sources and the record contract ------------------------------
    # Every tracker source and the namespaces that read them:
    # {"sources": {"<name>": {"host": "x.clickhouse.cloud", "port": 8443,
    #   "secure": true, "database": "loom_tracker"}},
    #  "namespaces": {"qa-<team>": {"source": "<name>", "repos": ["Org/repo"],
    #   "restricted": false}}}. A namespace naming an unknown source does not serve (one
    # error line, never a guess).
    tracker_sources_json: Annotated[str, JsonObject] = ""
    # Seconds tracker.source_check waits for a source's contract check.
    tracker_source_check_timeout_s: Annotated[float, LIVE] = Field(default=8.0, gt=0)
    # Seconds Loom waits to connect to a tracker source's ClickHouse. Read when a source's
    # client is built, which is kept per credential.
    tracker_source_connect_timeout_s: float = Field(default=5.0, gt=0)
    # The repositories whose numbers name a restricted namespace's escalations and core
    # incidents, as `Org/repo`: {"escalation": "Org/escalations", "incident":
    # "Org/incidents"}. `escalation_context` / `incident_context` read the record
    # `Org/repo#<number>`; a kind with no repository here reads no record by number.
    tracker_restricted_repos_json: Annotated[str, JsonObject] = ""
    # Credentials per tracker source, kept apart from `tracker_sources_json`:
    # {"<name>": {"user": "...", "password": "..."}}.
    tracker_credentials_json: Annotated[str, JsonObject] = ""
    # A source serves only while its schema meets the record contract
    # (docs/features/tracker/record-contract.md), checked through its own credential once per
    # this many seconds (at least 1 s); a failed check retries after 60 s.
    tracker_contract_ttl_s: float = Field(default=3600.0, ge=1.0)
    # --- self-service tracker sources -----------------------------------------
    # Self-service tracker sources: any signed-in org member registers
    # one (`tracker.source.add`); credential and schema are checked before any write.
    # Off = only the operator's map serves; loom.qa_sources rows are
    # ignored.
    tracker_self_service_enabled: bool = True
    # At most this many self-service sources an org may register; a further
    # `tracker.source.add` is refused.
    tracker_self_service_max_sources: int = 10
    # A registered host must resolve to a public address (no loopback, RFC 1918,
    # link-local, CGNAT 100.64/10 or multicast); True lets a dev stack point
    # at a local ClickHouse.
    tracker_self_service_allow_private_hosts: bool = False
    # How often a process re-reads loom.qa_sources (seconds); a write in this
    # process refreshes at once.
    tracker_sources_refresh_seconds: float = 60.0
    # --- similar items (tracker.similar) --------------------------------------
    # Whether tracker.similar's vector leg (over
    # loom.qa_item_embeddings, filled by the `tracker_embed` pass) is in the default
    # leg set; a caller naming `vector` in `legs` runs it regardless. The leg only adds
    # candidates, after the ranked legs (`tracker_similar_agreement_weight` aside).
    tracker_similar_vector_leg: bool = True
    # The agreement boost: a tracker.similar candidate found by a ranked leg AND the
    # vector leg gains the vector leg's RRF contribution times this weight (1.0 = counts
    # like a ranked leg, 0.5 = a tie-breaker) and the ranked set is re-sorted;
    # vector-only candidates stay appended.
    tracker_similar_agreement_weight: float = 1.0
    # The deepest vector-leg rank that may boost a ranked candidate; 0 = any rank.
    tracker_similar_agreement_max_rank: int = 5
    # Ms the vector leg waits for its query-time catch-up (embedding the
    # items changed since the tracker_embed pass's cursor), run beside the cosine scan. Past it the
    # call answers from the table (`query.fresh_pending = true`) and the embedding
    # finishes in the background for the next call.
    tracker_similar_catch_up_budget_ms: int = 300
    # --- the tracker_embed pass --------------------------------------------------
    # Every interval (seconds), for each configured tracker namespace, the issues and
    # PRs open or closed within `tracker_embed_closed_days` and changed since the last
    # pass are embedded (`title + "\n" + left(body, tracker_embed_body_chars)`,
    # `tracker_embed_batch` a call) into loom.qa_item_embeddings; an unchanged text
    # (sha256) is skipped, an item that left the window is tombstoned. Off = nothing is
    # written; the leg serves the table plus its query-time catch-up. The interval
    # bounds only that catch-up, never what a query can find.
    tracker_embed_enabled: bool = True
    # Seconds between `tracker_embed` passes.
    tracker_embed_interval_seconds: float = 1800.0
    # Seconds a tracker-embed pass may run before the supervisor abandons it.
    tracker_embed_max_pass_seconds: float = Field(default=900.0, gt=0)
    # The embedding window for PRs, days: a PR closed longer ago is not embedded
    # and one that leaves the window is tombstoned.
    tracker_embed_closed_days: int = 365
    # The window for ISSUES, days (3650 = every closed issue the record holds):
    # labelled duplicate targets are often closed long before the draft. PRs keep
    # `tracker_embed_closed_days`.
    tracker_embed_issue_closed_days: int = 3650
    # Body characters embedded per item. Must stay under the
    # embedder's 8,191-token input limit (a stack trace runs ~2 chars a token; one
    # oversized text fails the whole batch). A change needs a re-embed
    # (`loom tracker-embed-reset`, then the pass).
    tracker_embed_body_chars: int = 8000
    # Items sent to the embedder in one call (at least 1).
    tracker_embed_batch: int = Field(default=200, ge=1)
    # The nearest read's codes-shortlist over-fetch on
    # loom.qa_item_embeddings (x10's misses are BFloat16 rounding only).
    tracker_embed_fetch_multiplier: float = 10.0
    # Seconds the issue corpus's per-token document frequency (for
    # BM25F) is cached per process; the upstream index cannot count it inside a budget.
    tracker_similar_idf_ttl_s: float = 3600.0
    # --- an issue names the PRs that probably fixed it -----------------------
    # A daily pass ranks, for every issue opened in the last `tracker_links_issue_days`, the merged
    # trunk PRs of the `tracker_links_window_days` after it (from a week before) by BM25F over title
    # and body, the issue's stack frames in the PR's diff, the closing mention and the
    # component, and writes each issue's top `tracker_links_per_issue` into
    # loom.qa_link_candidates. Off = nothing is written; `tracker.links` serves the table.
    tracker_links_enabled: bool = True
    # Seconds between `tracker_links` passes.
    tracker_links_interval_seconds: float = 86400.0
    # Seconds a tracker-links pass may run before the supervisor abandons it.
    tracker_links_max_pass_seconds: float = Field(default=3600.0, gt=0)
    # Issues opened within this many days are ranked each pass.
    tracker_links_issue_days: int = 90
    # Days after an issue opened in which a merged trunk PR is a fix candidate.
    tracker_links_window_days: int = 90
    # The top candidates written per issue into loom.qa_link_candidates.
    tracker_links_per_issue: int = 20
    # Score = bm25_norm (the pair's BM25F as a share of the issue's best)
    # + weight_mention × (1 closing keyword, 0.5 bare mention) + 0.05 × component_match.
    # The stack-frames-in-diff features ride the row unscored.
    tracker_links_weight_mention: float = 1.5
    # A consumer (code.backport_gap's issue path, the bisect's fix candidate) takes the
    # top candidate as the fix only above this score AND when a closing keyword names
    # the issue. tracker.links serves every row with its score.
    tracker_links_min_score: float = 1.0
    # --- tracker.duplicate_check -------------------------------------------------
    # A draft's verdict: `duplicate_of` when the top candidate's calibrated confidence
    # reaches this, `related` when any candidate reaches the related threshold, else
    # `none` with no items. Both are probabilities from a logistic fit on labelled
    # duplicate pairs, so they survive a refit; the scale is compressed. Measured `none`
    # on 99% of negatives at 0.25.
    tracker_dupcheck_duplicate_threshold: float = 0.25
    # Calibrated confidence from which tracker.duplicate_check answers `related`
    # (below `tracker_dupcheck_duplicate_threshold`).
    tracker_dupcheck_related_threshold: float = 0.05
    # The fix-in-flight leg reads PRs from the last this many days.
    tracker_dupcheck_fix_path_days: int = 365
    # At most this many PRs the fix-in-flight leg reads per draft.
    tracker_dupcheck_fix_path_prs: int = 20
    # A leg whose read failed for a transient reason (a timeout, a connection
    # error, an upstream 5xx) is run once more inside the op budget; one that still
    # fails leaves the answer `epistemic: degraded` and `leg_status` names it with its
    # reason. The pause before that retry, ms (at most 200).
    tracker_dupcheck_leg_retry_delay_ms: int = Field(default=50, ge=0, le=200)
    # What the retry leaves of the op budget for the steps after the legs
    # (hydrate, fit, judge), ms.
    tracker_dupcheck_leg_retry_reserve_ms: int = 300
    # The shortest retry worth starting, ms: with less left the retry is skipped
    # and `leg_status` says `retry_skipped_budget`.
    tracker_dupcheck_leg_retry_min_ms: int = 200
    # How many tracker namespaces a duplicate check addressed to a code
    # namespace (or its bound tracker namespace) reads when no `namespaces` list is
    # given: every readable tracker record, the bound one first. 1 = the bound one only.
    tracker_dupcheck_fanout_namespaces: int = Field(default=4, ge=1)
    # Bounds the fitted duplicate threshold is clamped into, so one odd fit
    # cannot make every candidate (or none) a duplicate.
    tracker_dupcheck_duplicate_threshold_min: float = 0.15
    # Upper bound of the fitted duplicate threshold.
    tracker_dupcheck_duplicate_threshold_max: float = 0.5
    # The fit (coefficients, curve, holdout) is JSON in loom.code_index_state under the
    # tracker namespace, refitted by the tracker_links pass once older than
    # `tracker_dupcheck_refit_interval_s` by replaying every gold query at its filing
    # time. Off = the stored fit keeps serving;
    # with none stored the op answers `uncalibrated`.
    tracker_dupcheck_refit_enabled: bool = True
    # Seconds after which the tracker_links pass refits the duplicate-check calibration
    # (7 days).
    tracker_dupcheck_refit_interval_s: float = 604800.0
    # Non-duplicate pairs sampled (by hash) per duplicate-check calibration fit.
    tracker_dupcheck_fit_negatives: int = 400
    # The judge stage. On a `related` answer one model call reads
    # the draft against the top `tracker_dupcheck_judge_top_k` issue candidates' title +
    # body head (`tracker_dupcheck_judge_body_chars`) and may promote a same-defect one to
    # `duplicate` (never demotes; a recorded related_to never promotes).
    # `tracker_dupcheck_judge_model` "" = default client.
    # Benched on a labelled duplicate set.
    tracker_dupcheck_judge_enabled: bool = True
    # Issue candidates the judge reads (at least 1).
    tracker_dupcheck_judge_top_k: int = Field(default=5, ge=1)
    # Body characters per candidate the judge reads.
    tracker_dupcheck_judge_body_chars: int = 1500
    # The rerank stage. One model call reads the draft against a pool of
    # each leg's own head (`tracker_dupcheck_rerank_per_leg` rows a leg) plus the issues the tracker
    # graph links to the leading candidates; its same/related picks lead `nearest`, the
    # verdict stays the fit's. Fails open.
    tracker_dupcheck_rerank_enabled: bool = True
    # Rows each leg contributes to the rerank pool; also deepens the rows kept
    # per leg when it exceeds the default head.
    tracker_dupcheck_rerank_per_leg: int = Field(default=50, ge=1)
    # The candidates one rerank call reads (0 = dup_rerank.POOL_CAP,
    # 40); 200 lets a 50-per-leg pool through a fan-out's namespaces.
    tracker_dupcheck_rerank_pool_cap: int = 200
    # At most this many candidates the rerank pool holds for one namespace's
    # legs (after dedup, the legs taking turns).
    tracker_dupcheck_rerank_ns_cap: int = Field(default=60, ge=1)
    # A rerank `same` row at or above this is offered as a lead
    # ("nearest reported: … — may be related, check it"), never as the verdict.
    tracker_dupcheck_lead_min: float = Field(0.9, ge=0.0, le=1.0)
    # Body characters per candidate the rerank call reads.
    tracker_dupcheck_rerank_body_chars: int = 200
    # Seconds the rerank call may take; past it the rerank reports
    # error="timeout" and the verdict stands without it.
    tracker_dupcheck_rerank_timeout_s: float = Field(default=4.0, gt=0.0)
    # --- bisect without a stack frame ----------------------------------------
    # When no frame resolves to a file, code.bisect_candidates(issue_number) scans the
    # release window only for PRs whose diff carries one of this many of the issue's
    # rarest patterns (IDF over the issue corpus). 0 turns the leg off.
    tracker_bisect_scope_patterns: int = 6
    # The issue's component widens the scan to at most this many `src/` directories its
    # PRs touch, each with `tracker_bisect_component_min_lift` × the share every trunk PR
    # has (a hub directory says nothing); the aggregate is cached per component for
    # `tracker_bisect_component_ttl_s`.
    tracker_bisect_component_dirs: int = 8
    # A component directory counts only when its share of the component's PRs
    # is at least this multiple of its share of every trunk PR.
    tracker_bisect_component_min_lift: float = 1.5
    # Seconds the per-component directory aggregate is cached.
    tracker_bisect_component_ttl_s: float = 3600.0
    # --- a failing test is read against its own CI history -------------------
    # The FROM clause of the checks reads; '' = none. A tracker names
    # its own (`checks` table, or its source entry's `checks.from`); this is the
    # deployment-wide fallback. Name the table function, not a view over it: a view's
    # filter runs on the QA side, so a hot test's read hits play's 1 GB result cap.
    # ClickHouse's public CI (the `play` user is public) is
    # "remoteSecure('play.clickhouse.com', 'default', 'checks', 'play', '')".
    tracker_checks_from: str = ""
    # The repository whose CI `tracker_checks_from` is; '' = the namespace's only
    # repository.
    tracker_checks_repo: str = ""
    # Budget of the CI-checks reads behind the test signal (a test's history, the fail-hour
    # baseline, its co-failure hours), ms: far past the 300 ms default.
    tracker_live_checks_budget_ms: int = 8000
    # Window of the test-signal history read, days.
    tracker_test_signal_window_days: int = 30
    # Churn window of the ledger leg, days (at least 1).
    tracker_test_signal_churn_days: int = Field(default=54, ge=1)
    # Runs of a test the history must hold before the test signal gives a verdict.
    tracker_test_signal_min_runs: int = 5
    # Status-change rate between consecutive runs of one PR/check sequence at
    # or above which a test reads as flaky.
    tracker_test_signal_flip_rate: float = 0.02
    # Floor of K, the other failing tests an hour needs to be a storm hour.
    tracker_test_signal_cofail_k: int = 100
    # K, the other failing tests an hour needs to be a storm hour, is at least this
    # multiple of the window's median failing tests per hour.
    tracker_test_signal_cofail_multiple: float = 5.0
    # A storm hour spans at least this many PRs; a test failing on this many
    # PRs in one hour is a shared cause by itself.
    tracker_test_signal_cofail_prs: int = 3
    # Share of the test's failing hours that must be storm hours for
    # `infra_candidate`.
    tracker_test_signal_cofail_share: float = 0.5
    # --- the per-test daily roll-up and the CI prior read from it -------------
    # The tracker_test_daily worker rolls the CI table into loom.qa_test_daily once per
    # day per test, so tracker.test_signal reads a key range here and the remote only
    # for hours no roll-up covers. Off = the tables stop filling; the op falls back to
    # the live read of the whole window.
    tracker_test_daily_enabled: bool = True
    # Pass interval, seconds; today (and yesterday inside the settle lag) is re-rolled
    # every pass as a partial day, so the live tail the op reads is at most one
    # interval plus the current hour.
    tracker_test_daily_interval_seconds: int = 1800
    # Seconds a tracker test-daily pass may run before the supervisor abandons it.
    tracker_test_daily_max_pass_seconds: float = Field(default=900.0, gt=0)
    # How far back a cold worker rolls, in days (the op's largest window is 90).
    tracker_test_daily_backfill_days: int = 30
    # Days one test-daily pass rolls up: the shared `play` user is metered at 100
    # statements of one shape per hour, and the op's live reads share that quota.
    tracker_test_daily_max_days_per_pass: int = 6
    # Seconds paused between remote statements of a pass; 0 = no pause.
    tracker_test_daily_pace_s: float = 5.0
    # Hours after a day ends before its roll is final: a check's row lands
    # when the check finishes, not when it starts.
    tracker_test_daily_lag_hours: float = 3.0
    # Budget of one roll-up statement, ms.
    tracker_test_daily_budget_ms: int = 60000
    # --- the static smell leg -------------------------------------------------
    # The static smell leg reads at most this many chunks of the test's home
    # file(s) from the code plane (flaky-test smell tokens per category, counted).
    tracker_test_signal_smell_chunks: int = 6

    # ---- timeouts, budgets and caches ----
    # Seconds one git call of the patch-history check may run.
    tracker_patch_line_timeout_s: Annotated[float, LIVE] = Field(default=3.0, gt=0)
    # Seconds a tracker source's status snapshot is reused.
    tracker_snapshot_ttl_s: Annotated[float, LIVE] = Field(default=60.0, gt=0)
    # Seconds the tracker source contract check may take when a listing reports it.
    tracker_contract_check_budget_s: Annotated[float, LIVE] = Field(default=3.0, gt=0)
    # Seconds a namespace's stored duplicate-check fit is cached.
    tracker_dupcheck_fit_ttl_s: Annotated[float, LIVE] = Field(default=300.0, gt=0)
    # Seconds the duplicate check's links and release reads may take together (measured
    # p50 about 0.3 s).
    tracker_dupcheck_links_budget_s: Annotated[float, LIVE] = Field(default=1.5, gt=0)
    # Seconds the duplicate check waits for its related-PR search, which starts with the
    # checks, once they finish.
    tracker_dupcheck_pr_wait_s: Annotated[float, LIVE] = Field(default=3.0, gt=0)
    # Seconds a duplicate-check answer is served again to the same caller for the same
    # question.
    tracker_dupcheck_recent_ttl_s: Annotated[float, LIVE] = Field(default=1800.0, gt=0)
    # Seconds a namespace's error-name to code map is cached.
    tracker_error_names_ttl_s: Annotated[float, LIVE] = Field(default=6 * 3600.0, gt=0)
    # Seconds the item-count read behind a tracker source's freshness may take.
    tracker_freshness_budget_s: Annotated[float, LIVE] = Field(default=2.0, gt=0)
    # Seconds the test-signal candidate read may take; it never holds up the answer.
    tracker_test_candidates_timeout_s: Annotated[float, LIVE] = Field(default=3.0, gt=0)


# ===== Operation latency budgets ===============================================
#
# Each operation's p99 latency target in milliseconds, keyed by op name, in Loom time: the
# request's time from the outermost ASGI layer to its handler's return, less its waits on
# model providers (embedders, LLMs, rerankers, a namespace's classifier), which count in its
# `latency_ms` but not against its op (`budgets.loom_ms`). The local embedder runs in Loom's
# own process, so its inference is Loom time. A request whose Loom time runs longer emits a
# `budget.violated` event, which `/v1/admin/budget.violations` reads. An entry whose comment
# prices model calls (LLM turns, embeddings, reranks) includes their time, which Loom time
# leaves out: it is headroom until the entry is re-priced in Loom time. Every registered op
# has an entry (tests/unit/test_op_budgets.py). A deployment tunes them without editing this
# table: `latency_budget_overrides` (one op, in ms or "<n>x"),
# `latency_budget_overrides_by_consumer` (one consumer), `latency_budget_multiplier` (all of
# them), and `POST /v1/admin/budget.set` while Loom runs. Each batched or waited async
# insert an op awaits adds up to `ch_batched_insert_wait_max_ms`; the budgets assume its
# default. A budget is raised where one such wait is a large share of it ("+ ... wait" below
# names those waits); budgets of 400 ms or more absorb it. A wait the op's usual call does
# not make is priced as a shape in OP_SHAPE_BUDGETS_P99_MS. A gate's wait that depends on
# the caller or the namespace rather than on the op is measured instead: the MCP rate tier's
# retry sleep, the restricted-access audit row, the first-write namespace registration, the
# history policy's reads and, for a call that sends an idempotency key, the claim and the
# replay read. The budget a request is judged by gains their time
# (`budgets.judged_budget_ms`), so they count in its `latency_ms` but not against its op.

OP_BUDGETS_P99_MS: dict[str, int] = {
    # Own connection listing rechecks current identity and provider registration;
    # disconnect includes bounded local retirement followed by best-effort revocation.
    "connection.list": 1000,
    "connection.disconnect": 30000,
    "admin.users": 300,
    "agents.connected": 120,
    # One agent answer: a model turn per tool call (measured p95 10.7 s, at most 15 s
    # over the deployed qualification).
    "assistant.ask": 30000,
    "audit.list": 200,
    "blacklist.add": 50,
    "blacklist.list": 80,
    "blacklist.remove": 80,
    "blacklist.sweep": 5000,
    "calibration.get": 60,
    # The scope's activity read, then one grouped read of the sessions on 4 threads, cut at
    # what is left of this budget (422 SCOPE_TOO_LARGE).
    "code.agent_sessions": 2000,
    # The scope's activity read, then 7 to 9 report statements at once on 4 threads each,
    # cut at what is left of this budget (422 SCOPE_TOO_LARGE); a cache hit is ~ms.
    "code.agent_use": 3000,
    # Cache hits are ~ms; a synthesis miss pays retrieval + one LLM call.
    "code.ask": 8000,
    # two bounded tracker reads + ≤ 9 ledger reads gathered, then ≤ 8 presence
    # fan-outs over ≤ 8 branch namespaces under a 1.2 s wall; `history` (on request)
    # adds git reads on the mirror under an 8 s wall — the nightly worker's shape,
    # not the default's
    "code.backport_gap": 1500,
    # one range read on loom's own table plus one stats read
    "code.backport_gaps": 500,
    # ≤12 symbol lookups gathered + two bounded tracker reads (300 ms each)
    "code.bisect_candidates": 1500,
    # window refs (≤4 cheap git reads + ≤2 state reads), then one blame
    # (≤400 lines, 5 s cap, cached 10 min) beside one rev-list and two
    # ledger reads, gathered; optional bounded tracker reads
    "code.blame_range": 6000,
    # two keyed manifest reads (one row per file, ~40k on the largest index), then per
    # side, gathered, the symbol rows of the differing paths (≤ 2000, rounds of 100) and
    # their chunk fingerprints (one statement per 500 paths); `overlaps` repeats the
    # manifest (≤ 4 statements), symbol and fingerprint reads per sibling namespace (≤ 16),
    # gathered; beside the manifests, two git reads of the shared mirror (2 s cap
    # each) for the divergence. A design target, not measured on a large index.
    "code.branch.diff": 3000,
    # At the default probe count, five ClickHouse reads, two writes and the sampling. A
    # remote embedder's probe calls are provider waits, which the budget does not judge;
    # the local embedder runs in process, so under it raise `latency_budget_overrides`
    # for code.calibrate.
    "code.calibrate": 30000,
    "code.callees": 400,
    "code.callers": 400,
    # The caller's position (one key range of read_receipts) beside the scope's files,
    # then one ledger read of at most 201 PRs; then at once, cut at the budget: the stored
    # briefs (one statement), the linked runs with their checks and decisions, one
    # `memory.for_file` read per file for at most 20 files, and the ledger horizon (cached
    # 10 min). With `remember`, one waited receipt insert. The runs are one link read and
    # one statement per run slice, then per namespace, side by side, three reads in turn:
    # the keys and the records of at most 200 decisions, and their writers' rows (under
    # FINAL, or the Postgres heads). A decision under the extractor's identity adds the
    # trust read: its edges beside its cited documents' reach and facts. The answer keeps
    # a run decision's key, scenario and outcome. The extractor records no run, so 40 PRs,
    # each with one run of 5 decisions under its identity with a located meeting quote, in
    # one namespace, is the worst case: timed in process on a local server, p95 340 ms;
    # the runs 152 ms, of which the writers' rows 48 ms and the trust read 31 ms.
    "code.catch_up": 3000,
    # one cat-file and one diff --name-only on this host's mirror; cached per commit pair
    "code.changed_paths": 1500,
    # A task briefing is one code.search plus four bounded reads —
    # 0.7-1.5 s cold; the PR and map paths stay ~0.2 s
    "code.context_pack": 2000,
    "code.context_packs": 300,
    # one ledger point read + one bounded `git diff` on the mirror, then
    # one gathered round: history chunks (cached), ≤4 docs greps, ≤30
    # file reads, two code_files reads, ≤3 census reads (cached), and
    # the wide-caller leg (functions, one edge read, ≤5 coverage greps)
    "code.conventions": 4000,
    "code.coverage": 1500,
    "code.coverage.unwatch": 500,
    # an inbox read, a state read, a few git calls and up to three writes
    "code.coverage.watch": 1500,
    "code.coverage_claim": 1200,
    # a miss: the tree read (code_files), then the edge read (code_edges) and the callee
    # path read (code_symbols) together (module), or the callers and callees walks
    # gathered (calls); a hit: all_state, then the process cache, else one keyed
    # code_commit_cache read. A service diagram's miss: the group's authorization, one
    # state read of every member (two when the reply is kept), then the provider read and
    # the consumer read of the contract edges, each two statements side by side, with the
    # fold of the provider keys between them. 300 uncached calls on a 16-member group at
    # the reads' row bounds (3,000 routes and 3,000 IDL definitions a member, 5,000
    # consumer counts a statement) measured p99 1,142 ms, about 600 ms of it the key fold,
    # and each statement's p99 at most 82 ms, reading at most 96,256 rows. A change
    # diagram is the "change" shape below.
    "code.diagram": 2500,
    # <=200 locations -> <=10 batched symbol-table reads
    "code.enclosing": 800,
    "code.examples": 500,
    # one keyed read over code_files (~10k rows per namespace)
    "code.files": 400,
    # one ledger point read beside two cheap git reads, then two bounded
    # tracker reads gathered (900 ms each, cached), then ≤ 10 is-ancestor calls
    "code.first_build": 2500,
    # Priced per mode (the handler notes the shape) with bench/code_grep_handler.py,
    # real calls through handle_code_grep in process, caches warm and cold (the
    # replica-restart worst case). `message` also ranks templates in Python.
    "code.grep": 600,
    # the ledger read beside the review read, then one link read and one run read for the
    # page's PRs (at most 50)
    "code.history": 400,
    # <= 200 events checked in memory + the hook-events insert wait
    "code.hook_events": 300,
    # Two edge hops + test map + PR co-change.
    "code.impact": 1500,
    "code.index_errors": 400,
    "code.index_status": 200,
    "code.map": 300,
    "code.outcome": 150,
    # one symbol-table read served by the path bloom index + as_of
    "code.outline": 300,
    "code.read": 800,
    # the verify(reaches) BFS (depth<=4) plus one keyed read of the
    # guards of every hop and, on a miss, one namespace probe
    "code.path_guards": 1500,
    "code.pr_check": 600,
    "code.recent_commits": 800,
    # Fire-and-forget default returns immediately; wait=True is bounded
    # by its own timeout, not this budget.
    "code.refresh": 1000,
    "code.reindex": 500,
    # a mirror grep, the candidates' blobs and a 2.5 s parse window; the grep and the
    # parses stop by 4 s (rename/limits.py BUILD_DEADLINE_S), while the follow and text
    # reads and the pure pass have no build deadline. A cached plan's page is one blob read
    "code.rename_plan": 5000,
    "code.repo.add": 30000,
    "code.repo.add_branch": 30000,
    "code.repo.remote_branches": 30000,
    "code.repo.remove": 30000,
    # one retirement per branch the caller administers
    "code.repo.remove_all": 120000,
    "code.repo.set_access": 5000,
    "code.repo.set_documents": 3000,
    "code.repo.set_source": 3000,
    # One sequentially consistent read of the org's groups (at most 201 rows), one
    # directory read and the admin checks of the members of the groups the caller reads
    # whole.
    "code.repo_group.list": 500,
    # One fresh read, at most 32 admin checks, a gate read, one insert under a claim;
    # a create adds the org's count read.
    "code.repo_group.set": 1000,
    "code.repo_group.delete": 1000,
    "code.repos": 800,
    # one FINAL point read on the brief's sort-key prefix; a miss builds
    # the brief (one impact read seeding ≤ 20 bounded op reads, gathered)
    # and stores it — the build path is the ingest's, not the read's
    "code.review_brief": 8000,
    "code.scip_ingest": 2000,
    "code.scip_status": 150,
    # Priced per shape with bench/code_search_stage_latency.py (`live --handler`, the
    # whole op in process with the real embedder): a shape's budget is its sampled
    # max x ~1.6. The base covers the exact symbol route and every answer before the
    # legs; `hybrid` runs the legs without a model call, `hybrid_hyde` with one.
    "code.search": 400,
    # The session's namespaces, its events and calls side by side, then its unattributed
    # calls; a compare reads the other session's three as well. A later page is cut from
    # the 30 s cache.
    "code.session_timeline": 2000,
    # two regex greps over src/, one whole-file read (cached 10 min),
    # one excerpt read, one grep count — gathered
    "code.setting_facts": 1200,
    "code.symbol": 250,
    # The definition's body and its examples and lessons, then its owning type and test
    # links side by side; each enrichment read stops at `code_enrich_timeout_s` (0.5 s).
    # Measured in process on a large C++ repository with `include_lessons=false`, two runs
    # of 77 calls naming one `path:line` as `name`: p50 359-407 ms, p99 938-972 ms. Calls
    # with lessons, names that are not a `path:line`, `at_commit` calls and calls located
    # by `clues` (the `declaration_batch` shape included) take this budget unmeasured.
    "code.edit_context": 1000,
    # symbol resolve + two loom reads gathered + items + up to three
    # bounded tracker reads (300 ms each, two gathered)
    "code.symbol_history": 1800,
    # Up to three edge hops + test map; same ceiling as code.impact.
    "code.test_gate": 1500,
    # up to ~30 prefix-scoped grep_files reads run together + the test map
    "code.test_home": 1500,
    # one keyed range read over code_test_facets per (kind, name) prefix
    "code.tests_for": 400,
    # Frame parse is local; one batched symbol resolve per frame set.
    "code.trace": 800,
    # calls/reaches run a bounded BFS (depth<=6, <=2000 nodes).
    "code.verify": 1500,
    # keyed reads: file rows + symbol spans + chunk spans per cited path
    # (batched), items by number, one name lookup per qualified name
    # (<=8 gathered); the optional mirror leg is capped at 20 calls / 5 s
    "code.verify_citations": 1500,
    # The ledger's oldest merge (cached 10 min) beside an `at_commit` placement, then one
    # code.blame_range in process for the lines alone, no tracker facts or release points
    # (its blame bounded at 6 s, warm p50 about 1 s), then the linked runs and the file's
    # decisions at once.
    "code.why": 7000,
    "collection.budget_set": 80,
    "collection.create": 80,
    # It runs the purging erasure inline, as `erasure.request` does.
    "collection.delete": 2000,
    # A rules write: the fleet's schema versions, the rules lease and one waited insert,
    # as namespace.register's `document_rules` shape. Not measured.
    "collection.document_rules_set": 150,
    "collection.list": 80,
    "collection.move": 80,
    "conflicts.allowlist_list": 80,
    "conflicts.allowlist_remove": 80,
    "conflicts.list": 80,
    "conflicts.propose_revision": 120,
    # Fans ALTER UPDATE across all peers.
    "conflicts.resolve": 500,
    # Per-item current-revision and audit checks, bounded to 100 suggestions.
    "conflicts.bulk_accept": 5000,
    "consolidations.list": 200,
    "context.fetch": 150,
    "context.offload": 300,
    "context.pack": 600,
    # ~30 ms of writes + message and embedding-row waits.
    "conversation.append": 130,
    "conversation.import": 130,
    # Dominated by the LLM round-trip.
    "conversation.compact": 3500,
    "conversation.create": 30,
    # Runs the session's purging erasure inline, like erasure.request.
    "conversation.delete": 2000,
    "conversation.get": 100,
    "conversation.list": 80,
    "conversation.list_saved_messages": 150,
    # + the embedding-row wait of a save that embeds the turn.
    "conversation.save_message": 300,
    "conversation.saved_status": 100,
    "conversation.search": 120,
    "conversation.search_saved_messages": 200,
    # ALTER UPDATE mutation.
    "conversation.set_logging": 200,
    "conversation.threads": 120,
    # Up to 10 threads: two embedding reconciles each, then one mutations_sync=2 UPDATE for
    # the page.
    "conversation.undo_import": 3000,
    "conversation.unsave_message": 250,
    "conversation.update": 50,
    "cost.agent_summary": 250,
    "cost.budget_status": 120,
    "cost.record_turns": 150,
    "cost.summary": 200,
    # One read of the cell's month of meters, about 5 s at a full cell, once a month.
    "usage.month": 10000,
    # Side by side, the eight prerequisites of a request; then the namespace's newest
    # request row; the guide; the chosen rows; and, side by side, the two lookback
    # ranges of the stored opinions and the cut texts. Filing adds the namespace's
    # lease, two sequential reads, one insert and the audit row.
    "curator.opinions_request": 1000,
    # Up to twenty-five reads, and one more for each further slice of a list of ids or
    # keys. Side by side: the three proposal counts; a GROUP BY over the namespace's
    # usage totals and one over its failed runs with the rows they name; the stale links
    # and a tag read over the namespace's rows, beside the namespace-wide facts that cite
    # a document, then the documents their stored citations name and the heads of those
    # documents; a GROUP BY over the served days of the
    # last 7 days beside one over the namespace's memory receipts of those days, refused
    # past 4,000,000 rows or 1 second, then the rows under the keys it returned, which
    # of the ids are not pinned and the served days of the facts listed for their
    # readers; the pinned rows, the lengths of their values,
    # the guide, the usage probe and the pins' `used` labels of the last 30 days. Then
    # the revisions and hashed values of the facts the lists show, beside the newest
    # correction on each listed report when a reported fact is listed. In every mode, three
    # more: the namespace's last 100 pass rows and its last 100 request rows, which hold
    # the stored opinions, and one count over the namespace's decided drafts; a
    # namespace with stored opinions adds one read of the audit log for each slice of
    # their proposals' ids. For a namespace in `assist` mode, three more: the mode, the
    # pending proposals without their values and the guide.
    "curator.status": 1500,
    "decision.chain": 500,
    "decision.outcome": 1500,
    "decision.precedents": 800,
    "decision.record": 1500,
    # A strict identity read of the names (150 ms), the preview counts in the 150 ms
    # left; a commit adds the audit row, the identity key and the decision's rows.
    "entity.decide": 300,
    # The cluster's identity read, then its decisions by name; namespace-wide, one page
    # of each list the call answers.
    "entity.history": 150,
    # Multi-table scan; not on hot path.
    "erasure.export": 2000,
    "erasure.list": 150,
    # Multiple ALTER UPDATEs are slow; tolerated for compliance.
    "erasure.request": 2000,
    "erasure.status": 25,
    # A point read, a sync insert when the scope holds a policy, the audit row, then two
    # point reads, or for scope org one point read and the org's namespace policies.
    "extraction_policy.clear": 100,
    # Two point reads, or for scope org one point read and the org's namespace policies.
    "extraction_policy.get": 50,
    # Cap check (a point read and a FINAL count), a sync insert and its audit row, then
    # the reads extraction_policy.get makes.
    "extraction_policy.set": 150,
    "facts.expire_by_adapter": 500,
    "facts.list": 80,
    # One frontier query per hop, at most max_hops of them.
    "facts.path": 250,
    "facts.related": 60,
    # One frontier query per hop, up to max_hops.
    "facts.traverse": 200,
    "grants.accept_invite": 150,
    "grants.approve": 80,
    "grants.cancel_invite": 80,
    "grants.create": 50,
    # A mail server's round trip when an invitation or notice is emailed.
    "grants.invite": 3000,
    "grants.list": 80,
    "grants.list_invites": 80,
    "grants.pending_for_me": 150,
    "grants.revoke": 80,
    "grants.share_agent": 80,
    "grants.unshare_agent": 80,
    # BM25 over the shipped docs' in-process index. A process's first call also reads
    # and indexes the docs (about a second, off the event loop): over budget by design.
    "help.get": 20,
    "help.search": 50,
    "inbox.list": 800,
    "inbox.policy_list": 800,
    "inbox.policy_set": 800,
    "inbox.principals": 1500,
    "inbox.register": 800,
    "insights.catalog": 20,
    "insights.query": 2000,
    # Three bounded reads: the org's restricted rows, the scope rows that cover the
    # namespace and the listed users' grants.
    "insights.sql_access": 300,
    # A ledger row or two, a part one 4 MiB insert or read; a delete adds a lease and two
    # lightweight DELETEs. An import parses its map and reads the orgs its keys name, in a
    # thread (about 1.2 s at the 1,000,000-character cap).
    "instance.export": 200,
    "instance.import": 2000,
    "instance.transfer.get": 50,
    "instance.transfer.list": 100,
    "instance.transfer.delete": 200,
    "instance.bundle.put_part": 2000,
    "instance.bundle.get_part": 2000,
    # The source's claim (three Keeper round trips) and the head read again under it add
    # about 30 ms, 65 ms at p99, on a single-node ClickHouse
    # (tests/integration/test_source_claim_cost.py); the same holds for upsert and delete.
    "knowledge.add": 115,
    "knowledge.bulk_add": 2000,
    "knowledge.bulk_delete": 500,
    # The usual call: one namespace, and at most one document's bound of text (512 KiB)
    # compared. Under the ClickHouse authority that is an identifier read and a text read,
    # each with sequential consistency (about 10 ms of Keeper round trip each on a
    # replicated store), then the compared form of the text in a thread; under the
    # Postgres authority each read also reads the namespace's heads, so two statements
    # more. A reference into a restricted namespace other than the request's own adds
    # that namespace's audit-row wait, which this handler makes, not the transport's
    # gate; the budget absorbs it. Priced with bench/knowledge_citations_cost.py; the
    # larger call is the `bulk` shape below.
    "knowledge.citations.check": 300,
    # The live document and the catalog rows, and with sample_rows the first rows of the
    # first 20 datasets: three reads, the last about 20 ms (a key range a dataset).
    "knowledge.dataset_get": 80,
    # A retype reads the stored artifact and types its rows again (up to 100,000 a
    # table, in batches); an approval of the inferred types is four reads and a write.
    "knowledge.dataset_approve": 30000,
    "knowledge.dedup_list": 400,
    "knowledge.dedup_resolve": 400,
    # + the source's claim, as knowledge.add's.
    "knowledge.delete": 165,
    # A reject: the document's claim, the draft, the head and the document's drafts read
    # under it, the audit row (synchronous) and one insert, as knowledge.upsert's.
    "knowledge.draft_decide": 165,
    # At most 50 documents, four at a time, in server/knowledge/app/move.py: the clock once
    # a call, then per document about 30 statements (the erasure ledger for both namespaces
    # twice, its claim in both namespaces, not waited for, its rows by (org, namespace,
    # source_uri), its chunks and tables copied inside ClickHouse, its row, its delete, its
    # tables' cleanup), its original copied inside ClickHouse or read and stored again. 50
    # documents took 3.7-3.9 s on a development ClickHouse.
    "knowledge.move": 8000,
    # Each answers a hold's coverage: a few reads of the namespace's documents.
    "knowledge.legal_hold.place": 3000,
    "knowledge.legal_hold.update": 3000,
    "knowledge.legal_hold.release": 3000,
    "knowledge.legal_hold.list": 1500,
    "knowledge.legal_hold.get": 2000,
    # The reads and writes in server/knowledge/app/restore.py: the document's rows by (org,
    # namespace, source_uri) (the chunk and supersession reads range over the namespace's key
    # prefix), the erasure ledger twice (every namespace list of the org's last 90 days is
    # read and parsed, so their count is not bounded), the source's claim, the bucket's two
    # locates, a few lightweight DELETEs and row inserts.
    "knowledge.restore": 200,
    # The configured extractors' capabilities, each cached a minute; a cold read waits at
    # most the listing's 5 s bound, and a service it could not read is not waited for
    # again for a minute.
    "knowledge.formats": 5500,
    "knowledge.gaps.draft": 30000,
    "knowledge.query_history.add": 30000,
    "knowledge.query_history.list": 250,
    "knowledge.query_history.remove": 1000,
    # The fleet read twice, the namespace's lease, the registration, one head, the
    # target's newest row, the namespace's attached checks for a new target, the erasure
    # ledger and one waited insert under the writer lease: about twelve statements.
    "knowledge.schema_checks.set": 800,
    # The source read's default deadline of 30 s plus the two seconds a healthy run of
    # 20 tables takes; a deployment that raises the read timeout raises this with
    # `latency_budget_overrides`.
    "knowledge.schema_checks.run": 32000,
    # The target's newest definition row, one head and a page of the target's results.
    "knowledge.schema_checks.get": 300,
    # One aggregate over the namespace's rows and the heads of up to 500 targets.
    "knowledge.schema_checks.list": 1500,
    # server/knowledge/app/vector_search_option.py: the namespace's state, its live
    # chunk count, the declared index, the fleet, the replicas' versions, the org's
    # state rows, the other graphs and the index cache; for an indexed namespace also
    # its parts and the search's own plan. A set that changes the method reads them
    # twice, around two waited state inserts.
    "knowledge.vector_search_status": 1500,
    "knowledge.vector_search_set": 3500,
    "knowledge.gaps.list": 300,
    # server/knowledge/app/reports.py: a write takes the report's claim (Keeper round trips),
    # reads it with FINAL and inserts synchronously; submit and get add the target's read
    # (a memory point lookup or the document's get), list a FINAL read and its documents'.
    "knowledge.reports.submit": 400,
    "knowledge.reports.get": 100,
    "knowledge.reports.list": 200,
    "knowledge.reports.update": 300,
    "knowledge.reports.evidence": 300,
    # server/knowledge/app/corrections.py: an open takes the claim on its inputs (Keeper
    # round trips), reads the newest attempt with FINAL, reads each of up to ten inputs and
    # inserts synchronously; a get is one FINAL point read, and for a reader other than the
    # opener the inputs' reads; a list is one FINAL read of a page of the namespace's key
    # range with no JSON column; a cancel is two point reads, the claim and one insert.
    "knowledge.corrections.open": 400,
    "knowledge.corrections.get": 150,
    "knowledge.corrections.list": 200,
    "knowledge.corrections.cancel": 300,
    "knowledge.corrections.checkpoint": 400,
    "knowledge.corrections.close": 400,
    # server/knowledge/app/corrections_apply.py: an accept holds the correction's claim for
    # a strong head read of each of up to ten items, one quote check of at most 50
    # citations, and for each item one memory write and one synchronous insert of the
    # correction's next version. The bound is under the work share of the claim's
    # lifetime, past which the accept is cut off. Not measured.
    "knowledge.corrections.apply": 45000,
    # A publish takes the claim on the namespace's suites, reads every suite's current
    # selection and this suite's cases, and inserts one row; a read is one aggregate over
    # the namespace's rows, and a get also checks its cases' origin runs in one read.
    "knowledge.suites.publish": 800,
    "knowledge.suites.get": 400,
    "knowledge.suites.list": 400,
    # A submit reads one suite's current selection and case ids and inserts one row; a
    # results read is the namespace's suite heads and one aggregate over the sets of
    # one memory key.
    "knowledge.suites.submit_results": 800,
    "knowledge.suites.results": 400,
    # A draft reads what the namespace's suites cover and one suite's pending count and
    # inserts one row; a dismissal reads which of the named ids are pending and inserts
    # one row for each.
    "knowledge.suites.add_draft": 400,
    "knowledge.suites.dismiss_drafts": 400,
    # The row read, with the document's open marks and parse record read beside it; a
    # document with an open code mark then reads its repositories' code reads and check
    # states, never its tracking sections. A meeting or chat document's read is the
    # `discussion` or `turns` shape.
    "knowledge.get": 30,
    # One read of the anchors on a path's point ranges, then four keyed reads of the page.
    "knowledge.covering": 150,
    # A page: key and text reads of up to 512 MiB, none started after 2 s, and a line scan
    # of at most 64 MiB of matching text.
    "knowledge.grep": 3000,
    "knowledge.ingest": 60,
    "knowledge.ingest_cancel": 60,
    "knowledge.ingest_status": 40,
    # Thirteen reads: eight of the documents, chunks and retired ingestions (one a join), one
    # of the extractions' coverage, three of the knowledge.ingest jobs (each a GROUP BY
    # source over the namespace's job rows, which reads its cancels, joined to its document
    # rows) and one of the decision rows; then namespace.audit in process (sample_limit 0)
    # for its memory findings.
    "knowledge.inspect": 4000,
    "knowledge.list": 150,
    "knowledge.outline": 80,
    # Each source's live document and each dataset's catalog row read twice (before and
    # after), then one scan of up to four snapshots, held to the caller-shaped ceilings.
    "knowledge.query": 1500,
    "knowledge.reads": 500,
    "knowledge.search": 250,
    # add: a short-id resolve and a probe, each under knowledge_source_probe_timeout_s;
    # update: at most two such bounds (the added items and, on an `include` change, the
    # kept file items, or a short-id resolve and a probe); rotate: one probe; each op
    # then waits up to 5 s once for the namespace's lease and makes a few reads and
    # inserts; check: the probe alone, writing nothing. parse_links reads no store,
    # only the links it is sent.
    "knowledge.source.add": 60000,
    "knowledge.source.check": 30000,
    # One read of the named copies, the list's row and one knowledge.bulk_delete of
    # at most 100 documents. Not measured.
    "knowledge.source.exclude": 5000,
    "knowledge.source.inspect": 400,
    "knowledge.source.list": 300,
    "knowledge.source.live": 8000,
    # The caller's rows and states in two reads; then, for each due source until one
    # starts a turn, the retirement read, a lease attempt, the state read under the
    # lease, and a count of the source's copies when that read shows the source is due
    # or a release when it shows it is not.
    "knowledge.source.worker.claim": 800,
    # Up to 5 s once for the namespace's lease, three reads, one insert and a release;
    # with observations one read and one bulk delete of at most 40 documents more. A
    # commit that reports revoked access is the shape `revoked`.
    "knowledge.source.worker.commit": 1000,
    # The turn's proof (three reads), the address read, a count for a new address, then
    # one upsert: an embedding call for the document's chunks and two inserts. A put
    # that changes the source's record of held puts adds up to 1 s once for the
    # namespace's lease, the turn's proof again (two reads), one read of the state and
    # one insert; a put a required suite holds embeds and stores nothing.
    "knowledge.source.worker.put": 3000,
    # The turn's proof, then two reads of one page of the source's key range, 500 rows
    # at most: the page's addresses, and the copies with the chunks of that page.
    "knowledge.source.worker.stored": 800,
    "knowledge.source.worker_accounts": 400,
    # A few reads, then up to 5 s once for the namespace's lease and one insert.
    "knowledge.source.worker_assign": 1000,
    # The assignment's reads, with no lease and no insert.
    "knowledge.source.worker_assign_preview": 400,
    "knowledge.source.worker_approve": 400,
    # One worker call under the live deadline.
    "knowledge.source.worker_capabilities": 8000,
    # One transaction of up to 32 locked revocations, then the worker loop, which ends
    # after 10 s at most and far sooner on a worker that answers.
    "knowledge.source.worker_disconnect": 5000,
    "knowledge.source.worker_enroll": 5000,
    # The caller checks and the owner's standing, then one transaction: three locked reads,
    # the link read and one write.
    "knowledge.source.worker_link": 1000,
    "knowledge.source.worker_preview": 60000,
    "knowledge.source.worker_profiles": 400,
    "knowledge.source.worker_register": 1000,
    # One worker call under the live read's deadline.
    "knowledge.source.worker_resources": 8000,
    "knowledge.source.worker_unlink": 400,
    "knowledge.source.parse_links": 50,
    "knowledge.source.remove": 400,
    "knowledge.source.rotate": 30000,
    "knowledge.source.sync_now": 300,
    "knowledge.source.push_configure": 60000,
    "knowledge.source.push_status": 1000,
    "knowledge.source.push_confirm": 1000,
    "knowledge.source.update": 60000,
    # One LLM call per window plus the reduce; bounded by max_windows.
    "knowledge.synthesize": 60000,
    # A read, the source's claim (its lease statements, waiting up to 10 s for another
    # write), the document read again under it and an insert; an ingested document's edit
    # also reads its datasets' catalog (FINAL) and inserts their rows at the new version.
    "knowledge.update_metadata": 400,
    # + the source's claim and the head read under it, as knowledge.add's.
    "knowledge.upsert": 165,
    "learnings.list": 80,
    "learnings.quality": 120,
    "learnings.review": 150,
    "memory.agents_list": 80,
    # One JSONExtract query over loom.memory FINAL; budget covers large group-by
    # cardinality.
    "memory.aggregate": 250,
    # A revision's reads and checks and one insert of two rows, with no embedding call.
    "memory.amend": 170,
    # Fresh episodic rows: one Postgres commit, publication and the hash-only audit.
    "memory.append_batch": 300,
    "memory.apply": 3000,
    # memory.update_by_id's revision, after a history read for an undo.
    "memory.apply_everywhere": 250,
    # Retrieval (memory.search's own budget) plus at most one LLM synthesis
    # call; a retrieval_only / abstained call pays no LLM latency.
    "memory.ask": 8000,
    "memory.assign_category": 60,
    # One audit_log page of the namespace's auto_supersede records, as audit.list reads.
    "memory.auto_retirements": 200,
    "memory.backlinks": 200,
    "memory.brief": 4000,
    "memory.bulk_get": 80,
    # One CH insert + N embeds; the audit-row wait runs beside the graph legs.
    "memory.bulk_set": 300,
    # 6 ALTER UPDATEs against bounded scopes.
    "memory.clear": 600,
    "memory.consolidate": 15000,
    # At most 50 clusters, each a candidate read, one embedding, one summary and its
    # members' tombstones; no cluster starts after 30 s and the last one started ends.
    "memory.consolidate_apply": 35000,
    # A save is a claim, three point reads and one insert, four reads for a new rule,
    # which also counts the namespace's live rules; a list one FINAL read of at most 100
    # rows on the full sort-key prefix.
    "memory.copy_rule.delete": 400,
    "memory.copy_rule.list": 300,
    # Four reads: the rule, the source rows its conditions select, the destination's
    # rows at their keys and the copies the rule's runs proposed. Each memory read covers
    # its namespace's whole (org, namespace) range, less what a sort-key column or a skip
    # index leaves out: the sort and filter columns of every row there, whole rows for
    # the 1001 returned while ClickHouse's lazy materialization applies (whole rows for
    # the range without it), and two rows a key from the destination. A run that writes
    # adds a claim on the rule and four statements a proposal (the source, the head, the
    # fenced insert and the audit row), for at most 25 proposals.
    "memory.copy_rule.run": 8000,
    "memory.copy_rule.set": 400,
    "memory.copy_to": 400,
    "memory.cross_promote": 400,
    # Two keyed reads + one wide mirror read over ≤ `limit` keys; the re-emit
    # is one insert.
    "memory.dedup_collapse": 2000,
    # GROUP BY scan + per-cluster canonical lookup, bounded by `limit`.
    "memory.dedup_list": 300,
    # 1-2 ALTER UPDATEs; mutations_sync=2.
    "memory.dedup_resolve": 400,
    # A namespace at four times the ceiling of 500 definitions of 4 KB: one locate over
    # key columns and the names of the first 501, then the heads of those that share a
    # name (p99 498 ms on one busy server; 933 ms when each definition holds 64 KB).
    "memory.definitions.disputes": 500,
    # A namespace at the ceiling of 500 definitions: one shared read, one bulk head read
    # and a grade of each value (p95 225 ms on one server).
    "memory.definitions.list": 400,
    "memory.delete": 30,
    # memory.delete's work plus two committed check inserts and the read after the
    # tombstone: about 2.6x memory.delete's p99 on one server.
    "memory.delete_version": 80,
    "memory.demonstrate": 400,
    "memory.demote": 100,
    "memory.digests": 120,
    "memory.evidence": 150,
    "memory.export_evidence": 800,
    "memory.exposure_summary": 300,
    # Status read, the system.mutations lookup, the model-call switch and one
    # asynchronous update of the observed failed versions.
    "memory.extraction_retry_mine": 150,
    "memory.extraction_status": 80,
    # One read of at most 20 batches by id.
    "memory.extraction_status_mine": 80,
    # One FINAL scan filtered by array predicates;
    # it sits on the PreToolUse path, so the hook bounds it at 3 s anyway.
    "memory.for_file": 150,
    # One aggregation over the versions of a page's keys, and one over the whole window
    # on the first page of a read (measured by tests/integration/test_memory_changes.py).
    "memory.changes": 1500,
    "memory.get": 25,
    "memory.get_by_id": 50,
    "memory.held_status": 50,
    "memory.health": 400,
    "memory.history": 80,
    # Up to 200 items in one embed batch, each conflict-checked, then the insert, as for
    # memory.import_curated: a whole import, not a point write.
    "memory.import": 30000,
    # ~50 sections × per-section memory.set; embed-on-write dominates.
    "memory.import_curated": 30000,
    # one embed_many over ≤256 chunks + two synchronous inserts
    "memory.import_evidence": 30000,
    # Eight reads per view (two of them the citation read, by sort key), the ledger and
    # the namespace's retention, plus the guide, the categories, the access check and,
    # for a caller who reads it, the extraction policy: about 27 statements.
    "memory.inspect": 3000,
    # The refs of one repository (a key-prefix read under FINAL), at most one locate of
    # the markers no ref knows and one head read, then one insert.
    "memory.instructions_sync": 500,
    # One locate of the repository's keys, the refs, one served-days read and one head
    # read, then one embedding call of up to 430 short texts (3 s timeout).
    "memory.instructions_plan": 4000,
    # Bounded by namespace size.
    "memory.keys": 2000,
    # Bounded queries: shared point-lookup, audit by request_id, learnings_queue
    # match, and for a bot's rule its supporter count (one candidate's rows).
    "memory.lineage": 150,
    # One insert + the edge row's wait.
    "memory.link": 110,
    # Covers both recency (ORDER BY memory_key) and the wider score path.
    "memory.list": 150,
    "memory.lock": 40,
    # One memory.set (its budget is 200) plus the redirect version, its mirror
    # restamp and the chunk tombstones.
    "memory.move": 400,
    "memory.outcome": 200,
    "memory.outcome_run": 500,
    "memory.outline": 250,
    "memory.owner_report": 800,
    # memory.set's write path (handle_memory_set).
    "memory.pin": 200,
    "memory.promote": 100,
    "memory.proposal_decide": 800,
    "memory.proposals": 400,
    "memory.provenance": 100,
    "memory.recall": 400,
    "memory.record.conflicts": 150,
    "memory.record.history": 150,
    "memory.record.query": 150,
    "memory.record.write": 150,
    # ALTER UPDATE mutation; not on hot path.
    "memory.redact": 500,
    "memory.reindex": 5000,
    "memory.reject": 150,
    # Two point-lookups + one bounded arrayIntersect scan (entities bloom index).
    "memory.related": 120,
    "memory.resolve_orphan_duplicates": 5000,
    "memory.restore": 80,
    # Covers semantic / hybrid / all_mine fan-out (auto_touch is async, no
    # contribution). Reranker hop is EXCLUDED — the operator endpoint owns its
    # own latency. Rerank usage surfaces as `loom.search.assist{kind="rerank"}`
    # (read off `retrieval_work.inline_rerank_used` / `external_rerank_used`);
    # there is no `loom.rerank_ms` metric.
    "memory.search": 200,
    "memory.search_trace": 200,
    "memory.search_trace_log": 200,
    # Version inserts + conflict/dedup reads + audit, outbox and graph-insert waits
    # (the graph legs run concurrently; each waits for its row links, then its edges
    # or triples).
    "memory.set": 250,
    # LLM extraction (~7K-token prompt) + bulk_set (~200 ms) + ~4 batched-insert waits.
    "memory.set_from_messages": 2700,
    # Profile + pinned + score-ordered recall (+ optional knowledge.search),
    # each identity-scoped point-lookups.
    "memory.stack": 200,
    "memory.statuses": 80,
    "memory.sweep_expired": 2000,
    "memory.timeline": 120,
    "memory.touch": 40,
    "memory.unlock": 40,
    "memory.unpin": 40,
    # + the audit-row wait each revision makes.
    "memory.update": 170,
    "memory.update_by_id": 130,
    "memory.user_corrections.list": 300,
    "memory.user_corrections.dismiss": 200,
    "memory.user_corrections.accept": 400,
    "memory.user_corrections.decline": 200,
    "memory.user_corrections.undecline": 200,
    "memory.verify": 80,
    "memory_schema.approve": 120,
    "memory_schema.list": 120,
    "memory_schema.propose": 120,
    "memory_schema.register": 120,
    # One bounded ledger scan on the (org, namespace, agent)
    # sort key, a handful of FINAL-scoped counts over the namespace, three of
    # the audit's shape checks, and two adoption reads — cached an hour.
    "mentor.brief": 3000,
    "mentor.guide": 20,
    # Three summary reads, ten FINAL-scoped aggregates over
    # the namespace and one Python scan of up to 20k (key, clipped value)
    # rows for the hand-rolled index check. Namespace-sized; the ledger
    # reads are bounded by window_seconds.
    "namespace.audit": 3000,
    # The audit, then three reads of the namespace's rows (agents, plain tags, key
    # prefixes), the categories, guide and policy, two reads for the extraction draft
    # (its writers, and which cited rows it wrote), one of the drafted tags' spellings,
    # and three per category draft (`max_category_proposals`, default 5). Then the
    # ontology list, the relation-verb aggregate and its sampled rows' identities, one
    # read of cited rows per verb draft (`max_ontology_proposals`, default 5) and, when
    # there is a draft, one of extraction's writers; the `model` shape adds the
    # entity-type call. Then the document drafts: four document reads (counts, writers,
    # the sample, the per-format coverage) and the per-source job read, one artifact
    # read per sampled ingested document (`namespace_tune_document_sample`, default 50),
    # the sample (at most 8 Mi characters of text and artifact in all) cut in process up
    # to six times, and, when a format fails, every extractor's capabilities read at once
    # (5 s in all, cached for a minute).
    "namespace.tune": 8000,
    # Four reads (plain tags, categories, guide, key prefixes), then at most 20 writes,
    # a category write with its embedding call.
    "namespace.tune_apply": 5000,
    "namespace.browse": 120,
    "namespace.cancel_request": 80,
    "namespace.delete": 60,
    # One FINAL read of the namespace's stored days: at most 91 rows of one key prefix.
    "namespace.findings_history": 300,
    "namespace.get": 30,
    "namespace.guide_get": 40,
    "namespace.guide_history": 60,
    # A claim on the guide (two KeeperMap writes), one point read, one insert.
    "namespace.guide_set": 250,
    # One minimum over the namespace's version range for an instant (measured by
    # tests/integration/test_history_coverage.py); a period is the "period" shape.
    "namespace.history_coverage": 500,
    # Nine concurrent namespace-sized aggregates, the widest a GROUP BY over live memory;
    # a collection's members leg reads the cached tree first.
    "namespace.inventory": 800,
    "namespace.join": 80,
    "namespace.leave": 80,
    "namespace.list": 80,
    "namespace.list_categories": 80,
    "namespace.list_mine": 120,
    "namespace.list_ontology": 60,
    "namespace.mark_seen": 50,
    "namespace.register": 30,
    "namespace.register_category": 400,
    "namespace.register_ontology": 80,
    "namespace.restore": 3000,
    # Bounded by max_keys; one FULL OUTER JOIN + batched inserts.
    "namespace.rollback": 10000,
    "namespace.search_categories": 150,
    # Bounded by namespace size.
    "namespace.snapshot": 2000,
    "namespace.summary": 300,
    "namespace.taxonomy": 120,
    # Ten FINAL-scoped aggregates plus two identity joins; namespace-sized,
    # not cluster-sized.
    "namespace.validate": 1500,
    # Two FINAL reads of the namespace's rows without their values (the waiting rows,
    # the served copies) joined to the window's served rows, the read receipts of the
    # listed keys in the window with at most 50 run rows a key, and the stewardship
    # derivation over at most 500 items (their heads and their stewards' grants);
    # namespace-sized.
    "namespace.worklist": 3000,
    "observe.crystallize": 2000,
    # Hot path: single insert, no LLM/embedding.
    "observe.record": 150,
    "ops.capabilities": 100,
    "ops.health": 500,
    "ops.incidents": 250,
    "ops.projection_failures.list": 300,
    "ops.projection_failures.resolve": 500,
    "ops.projection_failures.retry": 3000,
    # One router call: a create, an update or a delete is one directory transaction under
    # the name lock, a get or a list one read.
    "org.create": 300,
    "org.delete": 300,
    "org.get": 100,
    # add: an HMAC; list, remove: one router call; verify: a TXT lookup and a router call.
    "org.domain.add": 50,
    "org.domain.list": 400,
    "org.domain.remove": 400,
    "org.domain.verify": 1500,
    # A Postgres read or one-row write; a set with a jwks_url resolves its host once to vet it.
    "org.issuers.delete": 200,
    "org.issuers.get": 100,
    "org.issuers.set": 1000,
    "org.list": 200,
    "org.update": 300,
    "org.model_calls": 50,
    "org.retention": 50,
    "org.set_model_calls": 100,
    # The backfill markers, the live builds, a claim on the org's row, its read and
    # insert, and on a change the hold lists and the restamp estimate's reads.
    "org.set_retention": 400,
    # A Postgres read or one-row write; a set resolves the issuer's host once to vet it.
    "org.sso.delete": 200,
    "org.sso.get": 100,
    "org.sso.set": 1000,
    "policy.check": 500,
    "policy.decisions": 300,
    "policy.delete": 400,
    "policy.list": 200,
    "policy.set": 400,
    # memory.set's write path (handle_memory_set).
    "procedure.add": 200,
    "procedure.evolve": 200,
    "procedure.fork": 400,
    "procedure.list": 100,
    "procedure.locate": 150,
    "procedure.match": 150,
    "procedure.record_run": 150,
    "procedure.revise": 300,
    "profile.activity": 80,
    # memory.get, then memory.set's write path (handle_memory_set).
    "profile.append": 225,
    "profile.render": 60,
    # memory.get, then memory.set's write path (handle_memory_set).
    "profile.replace": 225,
    # memory.set's write path (handle_memory_set).
    "profile.set": 200,
    # The schema, the profile row and one user's digest aggregate.
    "profile.structured": 60,
    # A point read, then one synchronous insert.
    "profile_schema.clear": 100,
    # One point read by (org, namespace).
    "profile_schema.get": 50,
    # One synchronous insert.
    "profile_schema.set": 100,
    # The question's load, a lease, its re-read, then decision.record's write and the
    # task's close.
    "question.answer": 2500,
    # The run, its person, three or four reads side by side (among them a precedent
    # search, which embeds the question), the blacklist check, then the task's insert.
    "question.ask": 1500,
    # One read of the live state of up to 5,000 runs by the namespaces' key prefix, then
    # two pairs reads side by side, four slices at a time: the run rows, and the check
    # summaries folded in SQL (one row a run and check name). With 5,000 active runs
    # and 500 listed, 170 ms at p50 and 210 ms at most.
    "run.active": 400,
    # For a sent run id, its Keeper claim and the run row's read; then the run row's insert
    # beside its live state's write, then the claim's release. For a run that exists, that
    # write reads the live state (sequentially consistent), then, concurrently, a new Loom
    # task id's task (org-wide, sequentially consistent) and a new repository's registry
    # entry, then inserts. A re-begin naming a new task: p99 136 to 213 ms on a replicated
    # table.
    "run.begin": 250,
    # Two grouped reads of one item's range of the receipts, pruned by the window, then
    # one join of the two revisions' run labels to the run rows of the namespaces read.
    "run.compare_revisions": 800,
    "run.complete": 800,
    # The run row; then its live state and then its intents (by the run_id bloom index
    # inside the repository), its checks (one grouped read of the run's key prefix and one
    # of its newest 200 rows), its decisions and the reads of what it wrote, observed and
    # recalled, concurrent; then its cost.
    "run.get": 400,
    "run.grade": 800,
    # Two point reads with sequential consistency (the run row and its live state), one
    # batched insert, then two concurrent overlap reads with sequential consistency over
    # the repository's leading key and the live state of the runs holding rows on those
    # keys; the code-index reads stop at their own 0.38 s deadline.
    "run.intent": 400,
    "run.list": 200,
    # Two point reads with sequential consistency (the run row and its live state,
    # concurrent; two Keeper transactions each); with checks, one count of the run's check
    # ids over its key prefix; then the batched inserts, concurrent. With every table
    # replicated and its own Keeper, p99 was 127 ms at 50 reports a second on one namespace
    # and 361 ms at 250 a second over ten (bench/run_coordination_seed.py --progress-rate).
    "run.progress": 400,
    # Without `include_content`: one point read, one keyed read of whether receipts were
    # kept when the run began, and one grouped read by the run_id index over the run's
    # namespace and the others the call names (up to 101). A call with `include_content`
    # also reads the served text: this budget does not price it, and it can emit
    # `budget.violated`.
    "run.reliance": 300,
    # Reads before the claim, a drain that can wait for an in-flight flush, then under the
    # claim one grouped read (a run's by the run_id index, a window's by the credited_at
    # and actor indexes) and one fenced insert.
    "run.retract_credit": 800,
    # Two grouped reads of one item's range of the receipts, pruned by the window, then
    # one join of the item's run labels to the run rows of the namespaces read, and the
    # rows of the runs listed, read by id.
    "run.revision_runs": 500,
    # The tracker leg is bounded at 3 s; the memory legs run beside it.
    "search.query": 3500,
    # One read and one insert + the tombstone row's wait.
    "session.brief_delete": 250,
    "session.brief_get": 200,
    "session.brief_list": 200,
    # The deterministic builder and an agent-written overlay are one read and
    # one insert; the `model` shape is up to `session_brief_max_windows`
    # sequential model calls (about 47 s for four haiku windows).
    "session.brief_save": 800,
    # No statement: the content rules read at most 400,000 bytes of text (a package over a
    # size limit is refused without them), off the event loop.
    "skill.check": 150,
    # The claim on the namespace's skills, one read of the name's rows without text, for
    # a publish one sequential read of the caller's aliases, one waited audit insert and
    # one waited insert.
    "skill.decide": 600,
    # The claim on the namespace's skills, one read of the name's rows without text, one
    # waited audit insert, one waited insert, and a mutation that is queued, not waited
    # for, behind one read of the mutation queue.
    "skill.delete": 600,
    # A save's cost, and before the claim two sequential reads of the original (its
    # rows without text, then the served revision's text) and a second pass of the
    # namespace rule over the files.
    "skill.fork": 800,
    # The built-in skills are files of the image, read once per process. A namespace's
    # skill is one read of its rows without text and one of a revision's text, each
    # sequential for every reader, so each waits for a Keeper round trip; a listing is
    # one read of the fan-out's rows without text.
    "skill.get": 300,
    "skill.list": 200,
    # The package check (at most 400,000 bytes of text, off the event loop), the claim
    # on the namespace's skills, two reads and one waited insert.
    "skill.save": 600,
    # One read of the namespace's skill rows without text, one of its retention, and one
    # grouped read of the request ledger's `skill.get` rows of the window, by the ledger's
    # key prefix: it reads the namespace's ledger rows of the window, 3,000,000 of them in
    # about 125 ms on a local ClickHouse.
    "skill.usage": 1000,
    # The fleet read, the target's rows, then for an item put under stewardship the
    # namespace's state and one head, the steward's grant, one insert and the read back:
    # about ten statements.
    "stewardship.assign": 800,
    # The target's rows, one head, the steward's grant.
    "stewardship.get": 300,
    # The namespace's state in one statement, then the head of every item (two FINAL
    # reads that probe each listed key in every part, the second hashing every value)
    # and one grant read. At 500 items (`MAX_ITEMS`) of 1 KiB the four statements took
    # about 100 ms in ClickHouse; a value may be 16 KiB.
    "stewardship.list": 1500,
    # The fleet read, the target's rows, one head (two FINAL reads), one strong read of
    # the memory, the verify handler's read and insert for a confirm or a revoke, one
    # insert and the read back: about a dozen statements, as an assign.
    "stewardship.review": 1000,
    "task.accept": 1500,
    "task.block": 1500,
    "task.cancel": 1500,
    "task.claim": 1500,
    "task.complete": 1500,
    "task.counts": 800,
    "task.create": 1500,
    "task.defer": 1500,
    "task.fail": 1500,
    "task.get": 500,
    "task.heartbeat": 1000,
    "task.history": 800,
    "task.list": 800,
    "task.progress": 1000,
    # A long poll holds up to MAX_WAIT_SECONDS (30 s, models_task.py) by design; the
    # budget is that plus 3 s (test_op_budgets.py ties the two).
    "task.pull": 33000,
    "task.reassign": 2000,
    "task.reopen": 1500,
    "task.resume": 1500,
    "task.unblock": 1500,
    "task.update": 1500,
    # A long poll holds up to MAX_WAIT_SECONDS (30 s, models_task.py) by design; the
    # budget is that plus 3 s (test_op_budgets.py ties the two).
    "task.updates": 33000,
    "task.wont_do": 1500,
    "tracker.answer": 1200,
    "tracker.binding": 50,
    "tracker.component": 300,
    "tracker.contract": 50,
    "tracker.duplicate_check": 2000,
    "tracker.flaky": 300,
    "tracker.item": 300,
    "tracker.links": 300,
    "tracker.release": 300,
    "tracker.similar": 600,
    "tracker.source.add": 30000,
    "tracker.source.check": 10000,
    "tracker.source.inspect": 30000,
    "tracker.source.list": 4000,
    "tracker.source.remove": 30000,
    "tracker.source.rotate": 30000,
    "tracker.source.set_mapping": 30000,
    "tracker.test_signal": 8000,
    "ui.vitals": 50,
    # The namespace's events and an attempts scan, 62 ms at 1M events.
    "webhook.deliveries": 400,
    # One registry read of the namespace.
    "webhook.list": 200,
    # The URL's name lookup, then a registry read and one insert.
    "webhook.register": 800,
    # A registry read of the namespace and one insert.
    "webhook.remove": 400,
    # A working-memory write (set, append, replace, delete): the block's lease (three Keeper
    # statements), a sequential head read, a clock read and one guarded insert; uncontended
    # p99 115-125 ms on a local server.
    "working_memory.append": 160,
    "working_memory.delete": 160,
    "working_memory.get": 40,
    "working_memory.render": 60,
    "working_memory.replace": 160,
    "working_memory.set": 160,
}

# Budgets for the request shapes an op prices separately: a handler that notes a
# shape (`server.observability.budget_shape`) is held to that shape's budget.
OP_SHAPE_BUDGETS_P99_MS: dict[str, dict[str, int]] = {
    # "change": a change diagram, which reads a merged PR's diff, drift and lines since the
    # merge on the mirror, or an open PR's overlay, then the touched rows, two one-hop walks
    # and the coverage reads. Three cold-process runs each on an index of 11,557 files: a
    # merged PR's miss 1.3-2.1 s; an open PR's miss with a cold overlay 3.6-3.9 s (83
    # files) and 10.6-10.7 s (33 files, among them generated SDK files of up to 3 MB, whose
    # parse `code_pr_overlay_parse_window_s` bounds at 10 s); the same miss on a warm
    # overlay under 1 s; a hit under 0.6 s.
    "code.diagram": {"change": 12000},
    # "named_batch": up to eight `names` read side by side, names that reach the same
    # definition the same way reading it once; four runs of 40 batches of a merged pull
    # request's changed `path:line` lines, with `include_lessons=false`, measured p50
    # 750-925 ms, p99 1,307-1,534 ms. Batches of other names and `at_commit` batches take it
    # unmeasured. "diff_batch": a `diff`'s batch, every run of up to
    # `code_edit_context_diff_reads` files with up to that many definitions and that many
    # runs in no definition answered, read eight at a time: about 2 x the 9.9 s maximum
    # measured with the setting at its largest (64), `at_commit` and lessons.
    "code.edit_context": {"diff_batch": 19200, "named_batch": 1600},
    # "group": code.callers and code.impact given `repo_group`: the group's authorization,
    # then the walk beside the cross-repository leg (two facet reads, one match and one
    # chunk read, and up to three chunk reads for a handler registered by name), which is
    # cut at 1.5 s (`cross_repo.CROSS_REPO_DEADLINE_S`) and then answers `deadline`.
    # 200 warm calls on the acceptance fixture measured p99 164 ms for code.callers and
    # 86 ms for code.impact, the leg's own p99 51 and 75 ms, and each leg statement's p99
    # at most 15 ms. The fixture's statements read at most 52 rows, so each shape is the
    # op's own budget plus 500 ms for the leg over a larger group.
    "code.callers": {"group": 900},
    # "lead": the answer with its `lead` block (docs/features/code-index/operations.md).
    # Not measured; a leg past it reads `unread: deadline`. Raise it with a multiplier in
    # `latency_budget_overrides` (`{"code.symbol": "2x"}`), which scales every shape.
    # "group": a read given `repo_group`, its up to 16 members run
    # `code_search_fanout_max_namespaces` at once: the 3,000 ms fan-out deadline
    # (`code_search_fanout_timeout_ms`) plus the group's authorization. Not measured.
    "code.grep": {
        "files": 600,
        "group": 3500,
        "lead": 1000,
        "message": 2000,
    },
    # "group": as code.callers' above.
    "code.impact": {"group": 2000},
    # "prefix_bundle": a scope bundle the request built on a miss in the per-commit cache:
    # the files, their outlines (one read per 200 files), up to ten caller counts four at a
    # time and one `git cat-file` of up to 8 MB. A 2,000-file directory of a 25,000-file
    # namespace (500,000 declarations, 2.5 million call edges) without a mirror measured
    # p50 1,080 ms, p99 1,149 ms; reading 8 MB of blobs adds up to 220 ms and the exact
    # pass over them about 140 ms, so about 1,500 ms in all, and the rest covers a remote
    # store's round trips. A `count_only` read, one aggregate over the scope's file rows
    # (p99 113 ms), takes the base budget.
    "code.read": {"prefix_bundle": 2000},
    # "reading": a brief served in call order (`order: reading`). Its reads (the touched
    # files' functions, then the calls among them, and one `code.conventions` call cut at
    # 1.5 s) run beside the rationale's memory read, after the point read or, on a miss,
    # after the build the base prices: the shape is the base plus that cut. On a three-file
    # fixture, a stored brief read in call order measured p99 103 ms (94 ms in the trivial
    # tier, which has no rationale read of its own) against 100 ms (20 ms) in the stored
    # order; the fixture's conventions call had no mirror to read. A miss was not measured.
    "code.review_brief": {"reading": 9500},
    "code.search": {
        "group": 3500,
        "hybrid": 1500,
        "hybrid_hyde": 6000,
    },
    # A lookup ranked by the change at hand (near_paths / pr_number) reads the
    # PR's files and the candidates' neighbourhoods; the compact uses block adds a
    # mention leg. Each is priced from its served p99; `lead` and `group` are described
    # above.
    "code.symbol": {
        "group": 3500,
        "lead": 600,
        "ranked": 3000,
        "uses_brief": 1500,
    },
    # "document_rules": a child of a collection holding document rules, which copies them
    # under the rules lease with one waited insert. Not measured.
    "collection.create": {"document_rules": 150},
    # The batched-insert shapes below (audited, webhook, undo, rewrite) are the base +
    # the default ch_batched_insert_wait_max_ms (50 ms), not a measured p99.
    # "audited": a high-sensitivity row was read, + its audit-row wait.
    # "webhook": a webhook took the event (announce sent outbox rows), + its outbox-row wait.
    # "undo": memory.restore's Undo, + its audit-record wait.
    # "rewrite": deduplication dropped the saved turn, + the rewritten row's wait.
    "conversation.import": {"rewrite": 180},
    "conversation.save_message": {"rewrite": 350},
    # "namespaces": precedents of named namespaces too, one more search a namespace, run
    # side by side. Not measured.
    "decision.precedents": {"namespaces": 1200},
    # "anchored": a write whose anchors were resolved on a repository's code index: the
    # parse, the reads of the parse record, the stored anchors and the index, and one
    # insert per table, on top of the write. Not measured.
    "knowledge.add": {"anchored": 145},
    # "bulk": references that name more than one namespace (two statements each under the
    # ClickHouse authority, four under the Postgres authority, for up to four namespaces),
    # or more text compared than one document may hold, up to 2 MiB. Priced at those
    # bounds with bench/knowledge_citations_cost.py.
    "knowledge.citations.check": {"bulk": 750},
    # "plan": an answer that serves a change plan, which adds one quote check of at most
    # 50 citations under the caller's token and a read of each item's target row: a get,
    # a cancel that rejects a plan, an open that resumes a correction holding one and a
    # repeated checkpoint of one. A close that submits a plan makes that one check too,
    # and adds a read of each supporting and conflicting reference (at most 200) and a
    # dry run of each item's write (at most 10). Not measured.
    # An accept always answers the correction with its plan: the accept's own quote check
    # serves it, and the answer adds a read of each item's target row.
    "knowledge.corrections.apply": {"plan": 45800},
    "knowledge.corrections.cancel": {"plan": 800},
    "knowledge.corrections.checkpoint": {"plan": 800},
    "knowledge.corrections.close": {"plan": 800},
    "knowledge.corrections.get": {"plan": 800},
    "knowledge.corrections.open": {"plan": 800},
    # "discussion": a meeting or chat document read without `include_turns`. Once its row
    # is read, it reads its turn map's header (one row of under 1 KB) with the row read's
    # sequential consistency, so on a replicated store a second Keeper round trip (about
    # 10 ms) follows the row read's. Fifteen runs of 300 warm calls of a 600-turn hour on
    # a local server, where that consistency costs nothing, measured p99 21-29 ms in
    # fourteen and 41 ms in one, against 15-22 ms for the same text as a plain document.
    # "turns": the same read with `include_turns`, a page of up to 200 turns: the map read
    # takes the turn arrays too (one row, about 40 KB for a 600-turn hour) and the page is
    # served beside the text. Fifteen such runs measured p99 30-39 ms, the map read's own
    # p99 6-8 ms; a replicated store adds the same round trip. Any other document's read
    # keeps the op's budget, `include_turns` or not.
    "knowledge.get": {"discussion": 50, "turns": 60},
    # "directory": a folder (`delimiter`): one aggregation over the keys under the prefix,
    # then up to 500 keyed rows and their chunk counts. Not measured.
    # "deleted": a page of deleted documents (`deleted_only`): the page, its removal
    # records, its edges, the removal events, and for a page with source copies the
    # active sources, their exclusion lists and the retirement rows, each on its table's
    # sort key. Not measured.
    "knowledge.list": {"directory": 300, "deleted": 400},
    # "decisions": a restore that also restores up to 200 decisions, 8 at a time:
    # memory.restore's 80 ms each plus the edge, head and writer-record reads. Not
    # measured.
    "knowledge.restore": {"decisions": 3000},
    # "assigned": a source assigned to a worker subject, whose copies the request retires
    # before it answers: up to 20 s of pages of knowledge.bulk_delete, then the page in
    # hand and one count. Not measured.
    "knowledge.source.remove": {"assigned": 25000},
    # "revoked": a last commit that reports revoked access, which retires the source's
    # copies before it answers: the commit itself, one count more, up to 10 s of pages
    # of knowledge.bulk_delete, then the page in hand and one count. Not measured.
    "knowledge.source.worker.commit": {"revoked": 12000},
    # "anchored": as knowledge.add's.
    "knowledge.upsert": {"anchored": 195},
    # "publish": the draft text embedded and written through knowledge.upsert's path, with
    # its anchors and marks; skill.decide's figure. Not measured.
    "knowledge.draft_decide": {"publish": 600},
    # "rewrite": a curator draft's rewrite, which holds one `memory.set` of the reviewer's
    # text: that op's 250 ms on the review's 150 ms. Not measured.
    "learnings.review": {"rewrite": 400},
    "memory.bulk_get": {"audited": 130},
    # "own_namespaces": the caller's other namespaces were read too, beside the base scan
    # and within their own 500 ms bound (a deployment whose default scope is all_mine).
    # "documents": the covering sections were read beside the memory reads, within their
    # own 120 ms bound (`include_documents`); "own_namespaces" wins when both ran.
    "memory.for_file": {"own_namespaces": 550, "documents": 200},
    "memory.append_batch": {"webhook": 350},
    "memory.apply_everywhere": {"webhook": 300},
    "memory.bulk_set": {"webhook": 350},
    "memory.delete": {"webhook": 80},
    "memory.delete_version": {"webhook": 130},
    # "definition": the namespace's claim around a definition's strong read and writes.
    "memory.demote": {"definition": 150},
    "memory.evidence": {"audited": 200},
    # "decision": the row is a decision and its trust fields were read: its review records
    # and, for one the extractor mined, the row's edges and the cited document's facts
    # (two statements), side by side. 200 calls against a local server, timed over HTTP
    # after 20 warm-up calls, on a namespace of 1,000 decisions (500 mined from 50
    # transcripts, each with an edge holding a located quote) measured p99 53 ms for
    # memory.get and 71 ms for memory.get_by_id before the review read joined them.
    # "audited_decision": both, the audit-row wait and the trust read: the "audited"
    # figure plus what "decision" adds to the base budget. Not measured.
    # "decision_reviews": `include_reviews` on a decision: the trust read, the caller's
    # role on the namespace, and for a correction the versions it names and their
    # history guards (four statements). 200 calls against a local server after 20
    # warm-up calls, on a decision with two records, measured p99 71 ms for
    # memory.get_by_id with it and 84 ms without; a correction's version read is not in
    # that figure.
    "memory.get": {
        "audited": 75,
        "decision": 60,
        "audited_decision": 110,
        "decision_reviews": 150,
    },
    "memory.get_by_id": {
        "audited": 100,
        "decision": 90,
        "audited_decision": 140,
        "decision_reviews": 150,
    },
    "memory.history": {"audited": 130},
    # "past_time": a page at another time, read from the version history (measured by
    # tests/integration/test_past_time_list_scale.py).
    "memory.list": {"past_time": 1500},
    # "definition": the namespace's claim around the name check and the writes.
    "memory.promote": {"definition": 150},
    # "citations": a page whose proposals cite documents, which adds one quote check of at
    # most 50 stored tokens under the caller's token: the listing's 400 ms and the
    # check's 300 ms.
    "memory.proposals": {"citations": 700},
    "memory.restore": {"undo": 130, "webhook": 130},
    "memory.update": {"webhook": 220},
    "memory.update_by_id": {"webhook": 180},
    # "decision": a decision's verify, under its review lease (take and release): the fleet
    # check, its review records, the record insert and the attestation write. 200 repeats
    # by one person against a local server, after 20 warm-up calls, measured p99 309 ms,
    # where 100 verifies of a semantic row on the same server measured p99 231 ms: the
    # decision's share is about a third over the base budget's work.
    "memory.verify": {"decision": 180},
    # "period": the two blocks and the counts pass of memory.changes over the whole
    # window, held to that op's budget.
    "namespace.history_coverage": {"period": 1500},
    # "mail": the request read its admins' mail limits and sent any email they allowed, a
    # mail server's round trip. grants.invite's figure, not a measured p99.
    "namespace.join": {"mail": 3000},
    # "review_counts": `include_review_counts`, which counts the open document drafts and
    # the open marks of the namespaces the caller publishes in, one grouped read each,
    # side by side. The drafts count first reads the namespaces' copy stamps, their
    # assigned sources and read states, kept 30 s. Not measured.
    "namespace.list_mine": {"review_counts": 180},
    # "document_rules": a call that sets the namespace's document rules, which takes the
    # rules lease, reads the stored rules, waits for its insert to be committed and
    # queues a reconcile focus item. "review_policy": a call that changes the namespace's
    # review rule, which reads the fleet's schema versions and waits for its insert to be
    # committed. Neither is measured.
    "namespace.register": {"document_rules": 150, "review_policy": 150},
    # "model": `draft_entity_types` waited for the model, up to
    # `namespace_tune_types_timeout_s` (default 20 s), on top of the op's 8 s.
    "namespace.tune": {"model": 28000},
    # "wait": a poll that waited for the answer, up to MAX_WAIT_SECONDS (30 s,
    # models_task.py) by design; the budget is that plus 3 s (test_op_budgets.py ties the
    # two).
    "question.ask": {"wait": 33000},
    # "presence": the runs of other namespaces in the repositories asked for (`repos`,
    # `my_repos`): the caller's audience on each (two grant checks a repository), one
    # read of up to 2,000 live-state rows of the org through the `repo_id` bloom index,
    # the grant check of each of their namespaces, and a third pairs read of their run
    # rows. With 5,000 active runs over 10 repositories, the read scans 27,000 rows in
    # 35 ms at p50 and the call takes 300 ms at p50, 340 ms at p95.
    # "intents": `with_intents`, with or without presence: the listed runs' paths, two
    # grouped reads of the contested intent keys of their repositories since the oldest
    # live run began, beside one of their path counts, then the live state of the other
    # runs on those keys. With a million intent rows a repository and 500 listed
    # runs, the call reads 0.5 to 0.8 million rows when every live run began today and 13
    # to 18 million when the oldest began 20 or 25 days ago; it takes 820 to 900 ms at
    # p50 and 1,020 ms at most with 5,000 active runs, 380 to 470 ms at p50 with 1,000.
    "run.active": {"presence": 800, "intents": 1500},
    "session.brief_save": {
        "model": 90000,
    },
}


# ===== LLM output budgets ======================================================
#
# The most tokens each LLM call may write, keyed by what the call does (its
# `llm_stage` where it has one, the series the cost ledger reports spend under).
# A call with a fixed cap reads it through `server.settings.budgets.llm_max_tokens`;
# `llm_max_tokens_overrides` changes one while Loom runs. A test fails on a literal
# `max_tokens` at a call site and on a key no call uses. Caps that are settings of
# their own keep their names (`memory_ask_synth_max_tokens` and its ceiling,
# `code_search_query_max_tokens`, `code_search_hyde_max_tokens`,
# `memory_search_identifier_grounding_max_tokens`), and a cap that scales with its
# input stays a formula at its call.

LLM_MAX_TOKENS: dict[str, int] = {
    # The private metric definition drafted from eligible gap or query-history evidence.
    "definition_draft": 1600,
    # namespace.tune's entity types: at most 8, each a name, a sentence and up to 12
    # members.
    "namespace_tune_types": 1500,
    # code.ask: the synthesized answer; part of its cached answers' version, so a change
    # marks them stale.
    "code_answer_synth": 900,
    # The ceiling a truncated extraction's one retry doubles its budget up to: bounds a
    # pathological transcript while clearing the long-session case.
    "extract_truncation_retry": 8192,
    # session.brief: one window's revision (about 600-1,500 tokens); a cut-off answer is
    # salvaged key by key.
    "session_brief_revision": 3000,
    # memory.ask: the judge of an answer against its evidence.
    "ask_consistency": 200,
    # memory.ask: the split of a question into sub-questions.
    "ask_decompose": 200,
    # memory.ask deep mode: the pick of memories to open.
    "ask_deep_select": 120,
    # memory.ask: the per-memory check of a question's premise.
    "ask_premise": 200,
    # code.ask: the identifiers a question names, proposed for lookup.
    "code_answer_identifiers": 60,
    # code.bisect_candidates: the rerank over the fused top candidates.
    "code_bisect_rerank": 700,
    # code.search's cause sentence after a confident pick: one sentence, asked for in 30
    # words, with room for a longer one; an answer cut here is served as none.
    "code_cause": 150,
    # code.search's listwise pick: at most 8 candidate numbers and a confidence word, with
    # room for a small model's reasoning before its reserve is learned.
    "code_pick": 800,
    # code.ask: the concept leg's expansion of the question into code vocabulary.
    "code_query_expand": 160,
    # the code-summary worker: one file's summary.
    "code_summary": 200,
    # consolidation: the merge of one cluster of memories.
    "consolidate_merge": 256,
    # conversation.compact: the summary of a thread's oldest turns.
    "conversation_compact": 600,
    # the curator's `assist` pass: one proposal's verdict and reason, two codes as JSON.
    "curator_advice": 60,
    # the curator's `assist` pass: one drafted answer as JSON, a value of at most 600
    # characters and up to five quotes of at most 300 characters each.
    "curator_answer": 900,
    # the curator's `assist` pass: one proposed text of a reported fact as JSON, a value
    # of at most 2,000 characters and up to five quotes of at most 300 characters each.
    # The largest answer is about 920 tokens at four characters a token, and one cut short
    # is no JSON.
    "curator_correction": 1500,
    # loom decisions extract: one window's decisions as JSON (a whole document's, up to
    # memory_decision_extract_window_chars), each claim with its quotes.
    "decision_extract": 12000,
    # loom decisions extract: the support check's verdict on each claim of one window and
    # on each stored decision.
    "decision_support": 8000,
    # the entity extractor: one memory's entities.
    "entity_extract": 160,
    # memory.search HyDE: the hypothetical answer embedded in place of the query.
    "hyde": 128,
    # knowledge.synthesize with datasets: the knowledge.query plan proposed as JSON.
    "knowledge_synthesize_plan": 1200,
    # observe: one transition pair's semantic memory.
    "observe_extract.event": 300,
    # observe: one session's procedure and hint.
    "observe_extract.notes": 900,
    # the period digest: one period's summary.
    "period_digest": 420,
    # profile consolidation: one identity's folded profile.
    "profile_fold": 320,
    # structured profile: the object around its properties, added to answer_tokens(props).
    "structured_profile": 32,
    # the reachability probe a provider configuration change runs.
    "provider_validation": 128,
    # the retrieval judge: one result's relevance grade.
    "retrieval_judge": 120,
    # memory.search: a derived-answer query's aggregate intent.
    "search_derived_intent": 160,
    # memory.search: the judge of whether the excerpts answer the query.
    "search_judge": 128,
    # memory.search: the (subject, verb, object) triples of a query.
    "search_query_triples": 128,
    # memory.search: a verb's synonym set.
    "search_verb_synonyms": 96,
    # session outcomes: the contrast between good and bad sessions.
    "session_contrast": 400,
    # session outcomes: one session's outcome label.
    "session_judge": 160,
    # the conversation titler: one thread's title.
    "title": 30,
    # tracker.duplicate_check: the rerank of the candidate pool.
    "tracker_dup_rerank": 90,
    # typed extraction: which schema fields the source supports (and its one retry).
    "typed_extract_fields": 256,
    # typed extraction: whether the record is present (and its one retry).
    "typed_extract_object": 128,
}
