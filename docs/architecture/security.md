# Security

Loom separates tenants by columns: every row carries the identity tuple, and every read
filters on it. The transports authenticate and set the request's `AuthInfo`; the shared
gate and the handlers authorize; nothing downstream reads a raw credential. To report a
vulnerability, and for the deployment hardening checklist, see
[SECURITY.md](../../SECURITY.md).

HTTP and MCP pass the authorized target to the handler. An omitted optional
namespace takes that target; a read-only operation also takes its omitted
optional organization, including a code read authorized by its verified token.
Writes keep their validated organization for stable idempotency hashes across
builds. Explicit identities and required fields remain unchanged; a code read
never takes the caller's memory namespace. A `"-"`, empty or blank namespace is an
omitted one on both transports (`gates.with_resolved_org`, before validation): the
gate checks the caller's role across the org for a call that names no namespace, so
the handler must not run on that literal namespace, which no claim or grant names.
An operation that requires a namespace answers `VALIDATION_FAILED` naming it; one where
it is optional runs without it, except a `code.*` op, which takes the code namespace.

## Threat model

| Threat                                                                | Boundary                                                                                                                                                                                                                                                                                                                                                                                                 | Enforced by                                                                                                                       |
| --------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| An unauthenticated caller reads or writes data                        | Bearer token on every op; 401 before the body is read                                                                                                                                                                                                                                                                                                                                                    | `server/transport/http.py` (`_extract_auth`), `server/auth/jwt.py`                                                                |
| A forged or tampered token                                            | Signature, algorithm allow-list, `kid`, issuer, audience, time claims                                                                                                                                                                                                                                                                                                                                    | `server/auth/jwt.py` (`verify_token`)                                                                                             |
| A revoked token keeps working                                         | Per-process revocation snapshot, fail closed until loaded                                                                                                                                                                                                                                                                                                                                                | `server/auth/revocation.py`                                                                                                       |
| Tenant A reads tenant B's rows                                        | Org + namespace check on every call; row-scoped ops check the row's scope                                                                                                                                                                                                                                                                                                                                | `server/auth/authz.py` (`check_authorized`, `row_reach`, `row_in_scope`)                                                          |
| A refusal confirms that an id or namespace exists                     | An answer as for a missing row, or a generic "cannot access", never a 403 naming another tenant's target                                                                                                                                                                                                                                                                                                 | Row-scoped handlers; the restricted gate                                                                                          |
| One caller exhausts shared capacity                                   | Token buckets per namespace, org and actor                                                                                                                                                                                                                                                                                                                                                               | `server/core/ratelimit.py`                                                                                                        |
| An agent is induced to echo or enumerate memory                       | `read_scope` ceilings, exposure ledger, breadth budgets, prompt fencing                                                                                                                                                                                                                                                                                                                                  | `server/identity/domain/read_scope.py`, `server/identity/app/policy_gate.py`, `server/memory/domain/prompt_fence.py`              |
| Stored text carries instructions into a later prompt                  | Recalled memory is fenced with a per-prompt nonce                                                                                                                                                                                                                                                                                                                                                        | `server/memory/domain/prompt_fence.py`                                                                                            |
| Secrets written as memory are embedded and served                     | Sensitivity detection; `high` rows, and chunks, digests and turns that read as high, are never embedded                                                                                                                                                                                                                                                                                                  | `server/memory/domain/sensitivity.py`, `sensitivity_sweep` worker                                                                 |
| Audit rows are edited or deleted                                      | Per-row hashes plus a hash-chained checkpoint per window                                                                                                                                                                                                                                                                                                                                                 | `server/observability/audit.py`, `audit_verifier` worker                                                                          |
| Erasure leaves residue                                                | Checkpointed saga ending in a residue census                                                                                                                                                                                                                                                                                                                                                             | `server/erasure/app/saga.py`, `server/erasure/store/census.py`                                                                    |
| A service signs beyond its end users                                  | A platform issuer signs for its listed orgs alone, no two for one org, and an org's own issuer for that org alone; a token names one user and agent, never a group or a role                                                                                                                                                                                                                             | `server/auth/jwt.py` (`_verify_end_user`), `server/settings/catalog.py` (`EndUserIssuer`)                                         |
| A collection is read without a grant                                  | Only grants of the request's principals, inherited down the tree, open one                                                                                                                                                                                                                                                                                                                               | `server/auth/sharing.py`, `server/auth/authz.py` (`check_authorized`)                                                             |
| A hostile document takes over a parser                                | Parsing runs in the extractor service, never the server: each extraction in a child with no token, no environment, no socket (seccomp) while extractions run one at a time (the default), no new process and bounded memory and CPU; the server checks what it returns as untrusted                                                                                                                      | `extractor/loom_extractor/child.py`, `server/knowledge/domain/extract/validate.py`, [document extraction](document-extraction.md) |
| A hostile repository file stalls a code parser or exhausts its memory | Every tree-sitter parse runs first in a child process (resource limits, not a sandbox) under `code_parse_timeout_s` and `code_parse_memory_mb`, and is parsed in the server, one parse at a time and off the event loop, only when it finished there within both; a PR overlay starts no overlay job later than one parse deadline past its window. The bounds and their overhead are in `bounded_parse` | `server/code/domain/extract/bounded_parse.py`, `server/code/domain/extract/parse_child.py`, `server/code/app/index/pr_overlay.py` |

Out of scope: an attacker who already operates the ClickHouse database, vulnerabilities
in ClickHouse or the integrated backends, and third-party MCP clients.

## Tokens

Credentials are JWTs. `loom mint-token`, the dashboard, self-signup, OIDC login, the
OAuth server and a gateway all produce the same claim shape. Minting and the claim table
are in [tokens and grants](../guides/tokens-and-grants.md).

**Verification** (`verify_token` in `server/auth/jwt.py`):

- Algorithms are an allow-list: `HS256` and `RS256`. `alg=none` and every other
  algorithm are refused.
- The key is picked by the header's `kid` and `alg` (`server/auth/keyring.py`): a key in
  `loom.signing_keys`, the root secret (kid `default`, HS256), or a gateway's RS256 public
  key in `LOOM_JWT_PUBLIC_KEYS_JSON`. A missing `kid` means `default`; an RS256 token of
  `default` verifies with a PEM RSA root secret (which signs as `default`) and with the
  gateway map's `default`. A `kid` with no key under the token's algorithm is refused,
  and so is a retired one, unless the gateway map still lists it with a key this
  deployment never retired: a retire stops Loom's keys under every kid, and a gateway
  kid verifies until it leaves the map.
- `iss` must be `LOOM_JWT_ISSUER` or in `LOOM_JWT_TRUSTED_ISSUERS`; `aud` must be
  `LOOM_JWT_AUDIENCE`. `iat`, `sub`, `iss` and `aud` are required. `exp` is enforced when
  present, with `LOOM_JWT_LEEWAY_SECONDS` (30) of skew.
- A Loom claim of the wrong shape (non-string `org`, non-list `namespaces`, unknown role)
  refuses the token, and so do a `sub` that is empty or blank or starts or ends with
  whitespace, and an `ns_roles` that is neither left out nor null and is not an object
  with at least one entry.
- `verify_bearer` (`server/auth/bearer.py`) parses the bearer for routes outside the
  operation transport: 401 `AUTH_INVALID` for a missing, foreign-scheme or failing token;
  503 `AUTH_UNAVAILABLE` with `Retry-After` while revocation or the keyring is not loaded.

**Mirrored reader identity.** `server/auth/reader_identity.py` selects the person a
credential may read document permission lists as. A primary sign-in token with `sid`
and no `creator` reads as its own subject. A delegated token reads as its creator only
with the signed Boolean `reads_as_creator` claim. Missing means false; a non-Boolean
claim refuses the token. An on-behalf request, an end-user identity and auth-off mode
name nobody. A subject spelling proves neither a verified email nor a hosted domain.

`POST /v1/me/personal_tokens.create` sets this claim only from a person's primary
first-party sign-in session. It rejects service accounts, delegated tokens,
third-party sessions and on-behalf headers before saving anything. Its grant ceilings,
restricted grants, expiry and revocation follow the service-account mint; its saved
row has `kind=personal_agent`. Row kind grants no access. The general
`service_accounts.create` route ignores any body-supplied reader claim. Ordinary
delegation never copies it. The assistant sets it explicitly for one answer only when
its caller names the same person as the delegated creator; an answer's child loses it.
Mirrored source registration remains unavailable while the document-access and session
protections are incomplete ([document sources](document-sources.md#who-may-read)).

The same rule names the person behind a credential for raw sessions
(`server/auth/own_namespace.py`, `person_behind`): a sign-in, a personal token, or a root
token that is not a service account and acts for nobody else (`loom mint-token --subject
<email> --user-token`). A general service-account token (a Standard or capture dashboard
token, `loom mint-token` without `--user-token`), an admin-minted token and every child
token name nobody, so each is its own writer ([session reach](#session-reach)).

**Signing keys.** `LOOM_JWT_SECRET` is the root secret: it signs as kid `default` and
seals the private half of every other key in `loom.signing_keys`, so a database reader
without it cannot mint tokens. Every process loads the keyring at boot and every
`LOOM_JWT_KEYRING_REFRESH_SECONDS` (30 s); the newest active key signs, else the root
secret (HS256, or RS256 for a PEM RSA one; any other PEM signs nothing and sign-ins answer
503 `NO_SIGNING_KEY`). A keyring last read longer ago than
`LOOM_JWT_REVOCATION_MAX_STALE_SECONDS` (at least three refresh intervals) verifies
nothing (503 `AUTH_UNAVAILABLE`) and signs nothing (503 `BACKEND_UNAVAILABLE`) until a read
lands: a retire since may be unseen. The public keys of RS256 keys are served at
`GET /v1/.well-known/jwks.json`. With `LOOM_INFERENCE_TOKEN_AUDIENCE` the newest RS256 key
also signs the identity token Loom exchanges at an inference gateway; that gateway trusts
those keys, so Loom refuses the settings when the token's audience is `LOOM_JWT_AUDIENCE` or
its issuer one Loom's verifier accepts, and a retire may not leave no RS256 key active. The `default` row holds `HMAC(root, label)`, written by
the workers leader or a keyring command (never a replica's first boot, which would trust a
mistyped secret); a process whose root does not match it reports
`keyring_root_mismatch`, and the keyring commands and `loom mint-token` refuse there.

**Model calls behind the gateway.** While the gateway is required
(`LOOM_INFERENCE_GATEWAY_REQUIRED`, a token exchange, or the workload token sent as the
bearer), model calls and the memory
content posted to classifiers and rerankers go only to the hosts
`LOOM_INFERENCE_GATEWAY_HOSTS` lists, matched exactly (`Settings.off_gateway`); an
allow-list, so a cloud's own endpoint, an IP address or a look-alike name is refused as a
provider's API is. The settings refuse to load with no hosts, or with an API root, the
token endpoint or a rerank endpoint elsewhere, or the Gemini embedder (`gateway_refusal`),
and with a `builtin:cohere` code-search or knowledge-search default
(`_check_rerank_defaults_behind_the_gateway`).
Model calls go through their own client, `server/clients/_http.py::get_model_client`,
whose request hook (`_on_request`) refuses every other host on every hop, redirects
included; GitHub and an issuer's discovery document use the other client, which has no
such hook. The rerank and classify senders, on their own clients, check each URL. Every
check reads the host as httpx sends it (`url_host`: httpx's parser, an IDN as punycode),
so a URL with several `@` or a backslash cannot pass the check for one host and be sent to
another. `namespace.register` refuses a `classify_endpoint` that is not https at the
default port of a listed host (422), and one stored before is never called: a namespace
admin can neither send memory content off the gateway nor reach another port or service
with it. A dashboard configuration goes through the same check: refused at save (422), and
a stored one that fails is not applied, its serving vector settings included
(`provider_runtime.load_active_configuration`), and `/v1/health` reports
`model_configuration_refused`. The check reads only the embedding, so a refused one always
differs from the one in force and the vector tables may hold that other space; it fails
closed: every data-plane request on that server answers 503 `GATEWAY_REQUIRED` with no
`Retry-After` (the gate's `refusal`, which the maintenance middleware reads) and readiness
fails, until a configuration the check accepts, or a reset to the environment, replaces
it; the transition that replaces it takes the hold over. A rolling restart stops at such a
server until then. A refusal (`GATEWAY_REQUIRED`) is a setting to fix, and neither SDK
retries it.

**Rotation.** `loom signing-key rotate [--algorithm HS256|RS256] [--activate-in 300]`
writes a key whose `activate_at` lies `--activate-in` seconds ahead on the ClickHouse
server's clock; it must exceed two of the slowest process's refresh intervals (each
process records its own in `loom.keyring_readers` hourly), so every process verifies the
key before any token carries it. Until a process has read the keyring once,
it refuses tokens with a retryable 503 and signs none. Tokens signed under an older `kid` verify until
`loom signing-key retire <kid>`, which invalidates them all within a refresh interval.
`default` can be retired too, for an RS256-only deployment; a retire that would leave no
key to sign with is refused. One retire runs at a time across the deployment (a cluster
claim, `server.core.leases.holding`), and it reads the keyring with sequential
consistency, so two retires at once cannot each leave the other's key as the last signer. Changing `LOOM_JWT_SECRET`
re-keys everything: keyring keys and stored credentials sealed with the old value no
longer open.

**Expiry.** Tokens have no `exp` unless minted with a TTL (`--ttl-days`). Every token
Loom mints carries a `jti`; an outside token without one is identified by its digest.

**Revocation** (`server/auth/revocation.py`). `loom.revoked_tokens` holds revoked `jti` or
`sub` values, optionally with an issued-before cutoff. An end user's tokens are revoked by
subject under their org, `<org>/user:<id>`
(`server.core.principals.end_user_revocation_subject`), since `user:<id>` names one person
per org. Each process loads a snapshot at boot and refreshes it on its own loop every
`LOOM_JWT_REVOCATION_CACHE_TTL_SECONDS` (30 s).

Operator cutoffs only advance. Every cutoff writer holds the same subject lease while
reading and writing the cutoff. Revoking an account records every directory spelling
before token-list housekeeping, so a busy token name cannot leave its login subject active.
Token lists mark only permanent revocations; temporary suspensions leave their rows intact.
Historical cutoffs require every server to run this build: older cutoff writers do not
share the subject lease. During a rolling upgrade, use outright revocation or a cutoff
at the current time; wait until the rollout completes before submitting a past cutoff.

- Until the first load succeeds, every token gets 503 `AUTH_UNAVAILABLE`.
- After that, a ClickHouse outage keeps the last good snapshot for at most
  `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS` (600 s, and it must be larger than the refresh
  interval); past it every token gets 503 again until a refresh lands.
- `/v1/health` reports `revocation_not_loaded` (error), `revocation_stale` (warning,
  once older than `max(300 s, 10 × the refresh interval)`) and `revocation_too_stale`
  (error, past the max-stale bound).

**Why fail closed.** Admitting tokens before the list is loaded would accept a revoked
token on every fresh process, which is when an operator restarts the fleet after
revoking a leaked token. The cost is a short 503 window at boot.

**A claim goes no further than the grant.** A token names namespaces, and a flat token's
claim on one would otherwise admit it with the token's own role. Where the subject holds a
grant row on the namespace, of any status, the claim is capped at that grant instead
(`authz.claim_cap`): a revoked or lowered grant ends every older token's claim there, a
pending or rejected request caps it at no access, and a scoped token keeps its own role
there capped at the live grant. A namespace the subject never held a grant on (a `loom
mint-token` claim) keeps the claim; grant rows are never deleted, so a revocation is never
forgotten. A `*` claim names no namespace, so no grant caps it, and a platform
administrator's own authority on a namespace that is not a repository is not capped
either: neither comes from a grant.

- The subject's rows, under every spelling the directory ties to it, are read in one
  statement per (org, subject) into a per-process cache (`server/core/grant_cache.py`) kept
  for `grant_cache_ttl_seconds` (10 s). A grant write in this process drops at once the
  entries whose read covered the spelling it wrote, and any read in flight; a write to the
  accounts that tie a person's spellings, or to the links that verify an account's email
  (`loom.sso_links`), drops the org's.
- Every other process, on this server or another, drops the org's entries within
  `acl_watermark_poll_seconds` (1 s). The write adds one change for its org to
  `loom.acl_versions` (a `SummingMergeTree`, counted per org and kind of change), and each
  process reads `sum(changes)` per org and kind with sequential consistency; an entry read
  before its count moved is not served. A sum only grows, so neither a merge nor a writer's
  clock can hide a change. A process whose last good poll is older than
  `acl_watermark_max_stale_seconds` (10 s) serves no cached grant and reads per request. The
  TTL bounds a change whose watermark row was never written, and a change made by a build
  that predates the table.
- A failed re-read serves the cached entry while it is younger than
  `jwt_revocation_max_stale_seconds`, the bound a token check already lives with, and
  answers a retryable 503 past it.

**One exchange per credential.** `/oauth/token` spends a code or refresh token by
compare-and-set in Keeper, so of two concurrent presenters exactly one wins; see "Each
credential is spent exactly once" below. A read that fails answers a retryable 503 and
leaves the credential usable.

Every token an OAuth exchange mints takes its issue time before it reads the subject's
revocations from ClickHouse, so a `revoke-token --subject` that landed while it ran still
postdates the token.

## Authorization

### Roles

`Role` (`server/operations/base.py`) is ascending:

```text
VIEWER < WRITER < ADMIN < ORG_ADMIN < PLATFORM_ADMIN
```

Each op declares `required_role`.

- Grants, a scoped token's `ns_roles` and `loom mint-token --roles` hold only `viewer`,
  `writer` or `admin`. An `ns_roles` entry naming anything else confers nothing.
- A flat `roles` claim may name any role, so a gateway can sign `org_admin`. Loom assigns
  it only to a subject whose org's owner claim it redeemed, at sign-in and while its
  `loom.org_admins` row is live, on a cell and with no router alike
  ([owner claims](cells.md#owner-claims)). Removing it ends that org's `org_admin` tokens of
  the subject, never the same name's tokens in another org. No new account takes a name
  holding a live `loom.org_admins` row: self-signup refuses it as a taken name and JIT
  sign-in passes to the next name, so a row a failed redeem left live makes nobody an org
  admin.
- Self-signup and agent sign-up make the name the account's subject, so they refuse a
  trusted caller's subject, a platform-admin handle and any subject holding an unrevoked
  grant (a pending join request included), a namespace, an unrevoked token, a task inbox's
  owner or poster, a poster rule or a task's poster in the org, answering as for a taken
  name, and their tokens carry `writer` only. A grant reserves its subject's name whoever
  wrote it, since a grant to someone who has not signed up yet is the power a stranger
  typing that name would take. A namespace admin can therefore reserve names by granting
  them, a self-signup account on its own namespace included, so the names one account
  holds back are bounded by the op rate limit on its grant and inbox writes (an inbox
  lists up to 200 posters), not by the sign-up rate; each row names its `granted_by`, and
  revoking the grant frees the name, as removing an inbox poster or a poster rule does; a
  task's poster stays reserved while the task row exists, a deleted one included. Any
  other row that names a subject reserves nothing, so name an email subject in it. The
  reservation covers the rows that exist when the sign-up reads them; one written to a
  name while its sign-up runs lands on the new account.
- `platform_admin` is written into the token at login for entries of
  `LOOM_PLATFORM_ADMINS` (`platform_roles` in `server/auth/login.py`). A handle matches a
  password account; an email matches only an OIDC-verified sign-in. Self-signup emails are
  unverified and never confer a role, and self-signup refuses a listed handle as a name, so
  a handle promotes only an account that existed before it was listed. An OAuth refresh
  re-derives the role and never promotes.
  An OIDC sign-in whose verified ID token, completed from UserInfo where it lacks the claim
  (the OIDC and OAuth paragraph of [identity modes](#identity-modes)), lists
  `LOOM_OIDC_PLATFORM_ADMIN_GROUP` in its `groups` claim gets the role too
  (`oidc.in_platform_admin_group`): whoever manages that group at the provider decides who
  administers the platform. A refresh keeps a role so conferred only while the ID token the
  provider issues with it verifies and, completed from UserInfo as at sign-in, names the
  same verified email and still lists the group (`_still_in_admin_group` in
  `server/auth/oauth.py`); that ID token is checked without a nonce, since it answers
  Loom's own back-channel token request.
  While discovery or the provider's keys cannot be fetched, or its UserInfo endpoint is
  unreachable or answers a 5xx or 429, the refresh answers 503 and puts its token back, so
  an outage ends no role; a key the cache lacks is fetched at once (`oidc.signing_key`), so
  a key rotation ends none either.
  A bot registered `--platform-admin` gets it in every machine token, as a flat token over
  every namespace (`_machine_tokens` in `server/auth/oauth.py`); such a bot names no
  namespace, tells no agents apart and, as a trust, matches every claim exactly.
  Only a person signed in as a platform admin, or an operator on the host, registers one:
  `/v1/admin/bots.create` refuses the flag to every service account's token, so a token
  holding the role cannot mint itself a lasting successor, and a third-party client's
  session reaches no admin route ([who wields the role](#who-wields-platform_admin)).
  `loom mint-token --platform-admin` mints it only for a non-agent `sa:` subject, for at
  most 90 days, and audits each mint.
  Both token issuance paths require a fresh fleet view with every replica protecting
  human credentials, including processes outside the deployment on the same ClickHouse;
  an older replica could accept the token on an unprotected SSO route. Both checks read
  ClickHouse directly and leave the kind-filtered replica cache unchanged.
  Before a rollback starts an older replica, disable admin bots and revoke standalone
  CLI-minted admin subjects or tokens.

#### Who wields platform_admin

`platform_admin` spans every org, so it counts on a token only where its principal wields it
itself (`AuthorizationClaims.wielded_roles` in `server/auth/jwt.py`): the token has no
`ns_roles`, acts for no other subject (`X-Loom-On-Behalf-Of`), was made from no other
token (no `creator` or `parents`), and was minted outside a sign-in session or in one of
Loom's own (`first_party`: the dashboard, and the device grant `loom login` uses). An
operator's `loom mint-token --platform-admin`, a platform-admin bot's machine token and
a password sign-in's token qualify. On any other token the role counts as `writer`, the
role a sign-in carries without it: a third-party client's OAuth session
(`oauth.issue_tokens` gives it the grant's roles with `first_party` false), a scoped or
delegated token, and a subject a trusted caller acts for.

`has_role` reads `wielded_roles`, so every check that admits `platform_admin`, or a role
below it such as `org_admin`, applies this one rule: the gate and its org check
(`authz.may_act_in_org`), the repository read authority, the `/v1/admin` routes
(`namespace.adopt` and `bots.create` included), the collection gate (`sharing.check`),
the org-wide rollups (`context.reads_every_namespace`), the erasure handlers and a
blacklist pattern of `org` or `global` scope. The checks that read the token's own role
read `wielded_roles` too: the delegation ceiling (`delegation.ceiling_role`), the search
`top_k` ceiling, the restricted gate's own-role factor and a collection's claim limit.
`/v1/whoami` lists the roles as minted in `roles` and the flat roles the checks count
in `wielded_roles` (a token with `ns_roles` acts by those), which the dashboard's role
checks read, so a token that holds `platform_admin` without wielding it is offered no
platform page. A refusal that turns on the role says it counts as `writer` and why. One
rule decides where (`authz.wielding_admits`): the token
holds the role without wielding it, and the role wielded would admit the call; a token
that wields the role or never held it gets no note. Where no namespace binds the check
(an org-level role, another org, a check `platform_admin` passes anywhere) the role
alone decides, and so it does on a namespace the token's claim covers, where only the
role is short. Otherwise the namespace must be a tenant org's (not blank, `-` or `*`)
and no mirror's or code store's name, and what kind it is decides: platform reach covers
any but a repository, at writer or above only inside the token's `ns_write` claim
(`authz._reach_covers`, the shape `_platform_covers` asks with the registry's answer),
and the repository read authority adds a repository's read.

No refusal tells what a namespace is to a caller that cannot read it, except the
restricted gate's note (below). The gate's other refusals decide the note on the kind,
which their join hint tells anyway on any but a closed repository (`_access_hint`, after
the note where both apply). A handler that takes a yes or no from `authz.row_in_scope`
and refuses in its own words (`authz.scope_refusal`), and the MCP refusal of a code or
tracker index, which replaces the gate's message, decide it on the kind only where the
caller reads the namespace (`authz.wielding_admits_read`); over MCP that is the gate's
own note (`authz.UnwieldedRefusal`), as HTTP gives it. Elsewhere a read's refusal has the
note from the token and the name alone, the same for a restricted namespace and a missing
one, and a refusal above a read has none; the MCP namespace screen, which refuses any
call on a namespace the caller cannot read, follows the call's role the same way.

A closed namespace takes no join, and to a caller with no grant or request there
`namespace.join` answers it as a name that does not exist; `code.repos` and
`namespace.browse` leave it out, but for a flat admin (the adopt path). So a closed
repository's refusals carry no join hint, and a token whose claim does not cover it is
refused in a missing name's words; only the note, for a token holding `platform_admin`
without wielding it, still tells the two apart, as the restricted gate's does. A scoped
token's grant hint stays where its claim names the repository, since a grant admits
there. The gate reads the rule from the org's classification snapshot, read before the
refusal, which notes each closed row (`directory().may_be_closed`); with no snapshot
held, no repository's refusal has the join hint. The MCP namespace screen keeps a closed
namespace from such a caller as it keeps a restricted one, unless the token's claim names
it, which the gate's refusal answers (`namespace_resolve.kept_from`): a near name or a
branch spelling resolves past it. A missing name's suggestions leave a closed or
restricted namespace out unless the claim names it, for its members too, who find it in
`code.repos` (`namespace_resolve.suggestable`). A code call that names no namespace,
where the deployment sets no default one, is refused naming the code namespaces the
caller reads in the org the call acts in: the entries `code.repos` lists to it as
readable (`repos.readable_namespaces`), never one it lists request-only or leaves out.
The directory is read for that org's entries alone: no statement of the lookup names
another org's. A call that names no namespace draws no rate-limit bucket, so the lookup
draws `code.repos`' buckets itself before it reads anything, from a slot of its own per
token subject and in that org (`gates.code_names_rate_limit`). With those empty, or the
limiter failing, nothing is read: the refusal points to `code.repos` and carries no
`namespaces`, where an empty list says the caller reads none.

So no refusal offers a remedy that would not admit the call, with two windows. The note
and the join hint read a namespace's kind from this process's snapshot
(`_is_code_namespace`), while the gate reads a repository from the registry
(`directory().is_repository`). A repository registered since the snapshot last refreshed
is refused as a repository at writer or above, and that refusal can carry the note and no
join hint until the snapshot holds it. And the join hint reads the closed rule from the
classification snapshot, which refreshes on its TTL while reads succeed and stays the
last good one while they fail: a repository closed since it was read can still get the
hint, though the join answers it as a missing name, and one opened since then gets none.

A restricted namespace's note is its gate's (`_check_restricted`): on a repository read,
which a token wielding the role reads on its own authority whether or not the claim
names the repository, and on the own-role factor when the direct grant reaches the role;
any other restricted namespace the claim does not name refuses without it, and an update
of a restricted namespace reads the gate's answer (`authz.restricted_refusal`). The
gate's message is a missing name's for a token whose claim does not cover the
namespace, and the generic line for one whose claim covers it (by name or `*`), so its
note is the one thing that tells a token holding the role whether a restricted
namespace it cannot read is a repository. A delegated token refused on its creator's
grant gets none, and a namespace-scoped token (one with `ns_roles`) refused on its role
for a namespace gets none: no scoped token wields the role, and the refusal names the
token to mint. Neither transport adds it to a
refused subject (`ActedForRefused`), and the error envelope adds it to no 403: one the
role does not decide (a restricted namespace made public, a poster an inbox's policy
denies, `TASK_POSTER_DENIED`) would name a remedy that does not exist, and
`memory.apply` carries a row's refusal in its answer.

The refusals that carry it (`tests/unit/test_platform_authority.py` lists each function
that decides it):

- the gate's;
- a route's refusal of another org (`admin_routes.refuse_foreign_org`,
  `tenancy.refused_because`, `task.watch`), and the MCP org check;
- the MCP refusals of a namespace, collection, code or tracker index the token may not
  read (`mcp_auth._not_accessible_result`, `access_refusal.refusal`);
- the update of an existing namespace (`registration.not_admin_error`) and, on the
  restricted gate's own-role factor only, of a restricted one;
- a shared document source, a tracker source's rotation or removal, an inbox's owner or
  admin side, a post to an inbox and a task watch;
- a copy, a copy rule's save, run or deletion, a cross-promotion, a procedure fork, a
  coverage watch, a code fan-out, an owner report and a verification;
- the `/v1/admin` gate, the collection gate and an instance transfer;
- the erasure refusals of a mirror, of a scope the token does not administer and of an
  export of a user or a namespace list without the org-wide view;
- a blacklist scope, an assigned source's removal, the self-service repository rule and
  a git proxy identity.

Every other refusal gives its own reason only. The `namespace.restricted_access` audit
row of a token holding the role without wielding it records the counted roles beside the
minted ones (`wielded_roles`).

A trusted caller holding the role acts for subjects of its own org only, unless its
token is org-wide (`*`), and there holds `writer` on its claim plus the subject's grants.

A third-party client's session keeps the person's claim, at `writer`, and their grants:
through it the person reads and writes their own namespaces and administers the standard
namespaces their grants let them administer. In a restricted namespace the own-role
factor counts that `writer`, so an admin grant there admits no admin op through the
session, as through any sign-in that carries `writer`. An admin reach over every org
would let a client the person approved for their own memory grant lasting access
anywhere, adopt an orphaned namespace or erase another org's data.

### The gate

`check_authorized(auth, role, org, namespace)` (`server/auth/authz.py`) runs on every
authenticated call, from `gates.authorize` in both transports:

1. A token acts in its own org only (or `*`, or wielding `platform_admin`): the gate's
   first check (`check_acted_for`, `_check_provisioning`), before any grant read, with
   the SCIM check and, for a subject a trusted caller acts for, its revocation check.
2. A scoped token (with `ns_roles`) on a request missing its org or namespace gets 400
   `IDENTITY_INCOMPLETE`, unless the op is `deployment_scoped` or `row_scoped`; those pass
   on the token's best namespace role in its own org.
3. A delegated token (a `creator` claim, minted by `server/auth/delegation.py`) is refused
   when its creator's account is disabled, on an op with no namespace that writes unless the
   creator holds that role somewhere in the org, and on a namespace needs its own claim to reach
   the role (for a write, its namespaces and the write claim it inherits both) and the
   creator's live grant to reach it too (`_check_delegated`; restricted namespaces also take
   the restricted gate). A viewer read of a standard repository needs no claim: one that is
   org-readable admits the token in its own org, and on any other the creator's grant alone
   admits it, as the join is the read. Nothing below applies to it.
4. A restricted namespace goes to the restricted gate, including its repository read
   exception below.
5. A token that wields `platform_admin` ([above](#who-wields-platform_admin)) reads every
   configured or registered repository, including closed and restricted entries. Deployment
   tenancy still applies. This authority admits no repository write.
6. A viewer read of an org-readable code namespace (`LOOM_CODE_ORG_READABLE` or the
   entry's `org_readable`) passes for any principal of that org.
7. A scoped token's `ns_roles` decide for the namespaces they name, in the token's org
   only. Grants are not consulted for them, except viewer reads of a code namespace.
8. A flat token's roles apply to every namespace its claims cover. A token that wields
   `platform_admin` covers every namespace of every org that reaches this step but a
   repository, whatever its claims name, as a `*` claim covers its own org's; an
   `ns_write` claim still bounds its checks at writer or above.
   For a viewer check, a repository is an entry this process's configuration or registry
   snapshot holds (`NamespaceDirectory.code_entry`). At writer or above (a write, or a
   read's admin check), it is also a namespace with an active registry row that is not a
   maintainer's access row, read at the check (`NamespaceDirectory.is_repository`), so
   one another replica added a moment ago is one. `learnings.quality` with no namespace
   and `skill.list` read an org's repositories in one statement at their first check in
   that org when they ask about two or more namespaces
   (`directory.repositories_read_once`), so their registry reads do not grow with the
   number of namespaces they ask about. A call about one namespace reads its row at each
   check. A registry that cannot be read covers nothing there: unless a grant admits the
   check, it answers 503 to retry (who sees unapproved drafts, say, as well as a write),
   as a grant map past its stale window does, so a default pick or a listing that asks
   the gate never passes the namespace over as refused. A directory row's `kind` makes no
   repository.
   Where neither the claims nor platform authority cover the namespace, a live grant in
   `loom.namespace_grants` decides: unrevoked and `active` (`grant_sql.LIVE_GRANT`); a
   `pending` join request grants nothing. A service account with no grant reads its
   creator's. A grant raises a flat token's role, never lowers it. A failed read of
   the grant map serves a cached entry younger than
   `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS` (600 s, [above](#tokens)) that no grant
   change has superseded, and otherwise answers 503; the single grant lookup
   (`authz.grant_role_for`) counts a failed read as no grant.

Both transports call the gate through `authorize_op` (`server/code/app/member_writes.py`),
which may admit a call the gate refused for its role. An agent of a workload trust calls
an owner's op (`agents.OWNER_OPS`: `conflicts.resolve`) on its own namespace: it holds the
owner's `admin` grant there, and its token names the namespace as a writer's. The rule
(`agents.owns`) admits it while that grant is live and the gate passes it as a writer,
so another org, an ended trust and a token that may not write there are refused as on
any write. It never applies to a [restricted namespace](#restricted-namespaces), and
it reaches no namespace the agent was lent or granted and no other admin op.
`conflicts.resolve` refuses to retire a locked row (423 `LOCKED`), whoever calls it,
so the rule gives the agent no way past a lock that `memory.delete` refuses it. The op
also records that two definitions of one name both apply
([definitions that differ](../concepts/identities-and-namespaces.md#definitions-that-differ)),
which settles no conflict: that branch (`server/memory/app/definition_allow.py`) checks
`admin` on the token itself, so the agent gets `resolved: false` there and records
nothing.

The `all_mine` fan-out and the org-wide rollups use the same predicate, so they never
exceed the gate.

**Why platform authority covers every namespace but a repository.** The role spans every
org: the platform-admin routes, the org-wide rollups (`context.reads_every_namespace`)
and the collection gate (`sharing.check`) admit it whatever its claims name. A person's
sign-in claim names only their own namespaces (`login._identity_from_rows`), and a bot's
or a minted token's claim is `*`, which covers only the token's own org. A gate that
read the role only through the claim would refuse the person the namespace ops the role
stands for, and refuse every platform administrator another org's namespaces. Covering
by authority gives the person, the bot and the minted token the same platform reach; a
`*` claim still adds what it covers as a claim, its own org's repositories at the
token's role. Scoped, delegated and impersonated tokens and third-party clients'
sessions keep their claims: their authority is what a principal handed on, not the
principal's own ([who wields the role](#who-wields-platform_admin)). A restricted
namespace (step 4), a repository's writes, a collection and a mirror or code store keep
their own rules, which run before step 8 or exclude it. Every other namespace is in
reach, a tracker namespace and its sources' administration included, as they are for a
`*` claim in its own org.

A first-party session (the dashboard, `loom login`) keeps the reach whichever program
sends its token, a coding agent included. Loom tells callers apart only by credential,
and any process a person runs can read the credentials on their machine
(`~/.loom/credentials`, `~/.loom/config.json`, `~/.loom/token`) and send them over
HTTP, so a narrower reach on MCP alone would bound nothing. A person who wants an agent
to act with less gives it a token of its own (`LOOM_API_KEY`, or the plugin's token
option, which outranks a saved token), bounded by that token's claims and role. A
third-party client's session token stays with the client the person approved, apart
from their own credentials, so refusing its reach takes nothing from them.

`code.repo.add` names no namespace, so no grant is read for it (a grant is per
namespace, and step 8 has none to read) and the token's own role decides. It asks for
`writer`: the op makes a namespace, its caller's admin grant there and an indexing job
that clones, stores and embeds a repository and can run its build code. A sign-in
(password, OIDC, the device grant) and a sign-up (self-signup, agent sign-up) mint
`writer`, or `platform_admin` for a name in `LOOM_PLATFORM_ADMINS` or a member of
`LOOM_OIDC_PLATFORM_ADMIN_GROUP`, so any signed-in member adds a repository. A token
whose own role is `viewer` does not, and neither does a token scoped to namespaces
(step 2). The ops on an existing index (`code.repo.add_branch`,
`code.repo.set_access`, `code.repo.set_source`, `code.repo.remove`,
`code.repo.remove_all`) ask for `admin` of its namespace, and `code.repo.remove_all`
checks `admin` again on each branch it retires. The server cannot tell a coding agent
that runs on a member's token from the member, so the role keeps an agent from adding a
repository only where the agent holds a read-only token;
`LOOM_CODE_SELF_SERVICE_PLATFORM_ADMIN_ONLY` leaves adding to platform admins
([repositories](../features/code-index/repositories.md#self-service-repositories)).

The tracker source writes name no namespace either (`tracker.source.add`,
`tracker.source.set_mapping`, `tracker.source.rotate`, `tracker.source.remove`) and ask
for `writer` the same way: `add` stores a credential and makes the source's namespaces
and its caller's admin grant on them, and the other three change what every namespace of
the source reads. A token whose own role is `viewer` is refused at the gate, whatever
grants its subject holds, and so is a token scoped to namespaces (step 2). Their
handlers decide the rest while `LOOM_TRACKER_SELF_SERVICE_ENABLED` is on: `add` takes
any such principal of the org, and the other three take an admin of every namespace of
the source.

### Row-scoped operations

An op addressed by an org-wide id alone (a `memory_id`, `erasure_id` or blacklist
`pattern_id`), such as `memory.get_by_id`, gets no namespace check from the transport.
It declares `row_scoped=True` on its `Operation`, and the transport admits a flat token
on its own role and a namespace-scoped token on its best namespace role in the org.
The handler authorizes the caller on the scope that holds the row, on one of two paths:

- **Before the read.** `memory.get_by_id`, `memory.update_by_id` and `memory.verify`
  (by id) resolve the id to the namespaces that hold it (`id_namespace.namespace_for_id`),
  keep the ones the caller reaches (`authz.row_reach`), and read the row only when
  exactly one remains.
- **After the read.** `memory.redact`, `erasure.status` and `blacklist.remove` fetch the
  row and then check the caller on its scope: `authz.row_in_scope` for a row held in a
  namespace. An erasure saga of a user needs the org-wide view, and a saga over several
  namespaces needs flat membership of the org. An org blacklist pattern of the caller's
  own org needs `ORG_ADMIN` and a global pattern needs `PLATFORM_ADMIN`.

Every refusal on these two paths answers as a missing row does, except those two
blacklist cases, which refuse with 403 since neither pattern belongs to another tenant.

`extraction_policy.get` and `memory.verify` carry a `namespace` field the transport
cannot authorize, because a transport may fill it from the caller's session. Both declare
`skip_namespace_authz=True` and `row_scoped=True`, and the handler authorizes the
namespace:

- `extraction_policy.get` reads its `scope` field, not `namespace`, to tell whether the
  org's row or a namespace's is meant. Its handler authorizes the namespace the scope
  names ([extraction policy](#extraction-policy)) and answers every refused caller with
  the same 403, which is the answer a namespace that does not exist gets.
- `memory.verify` is addressed by `memory_id`, or by `namespace` and `memory_key`, and
  ignores a `namespace` beside a `memory_id`. By key, its handler refuses a caller
  without writer on the named namespace with 403 `FORBIDDEN` before the lookup, the same
  answer whether or not the key exists. By id, it takes the first path above.

`audit.list` and `erasure.list` list rows of every namespace the caller reads, so the
transport has no one namespace to check. Both declare `skip_namespace_authz=True` and
`row_scoped=True`. `audit.list` authorizes a namespace the call names, and both scope the
read that names none. A namespace-scoped token reads the namespaces its claim names that the
gate admits at viewer, and never the org-wide view, whatever its flat roles. A namespace it
cannot read answers as an empty one. `-`, under which a row of no namespace is filed, is no
namespace a claim names, so such a token reads no row filed under it.

The first-write registration of a namespace follows the transport's namespace check: the
transport registers the namespace it authorized, so an op that skips the check registers
no namespace there.

**Why not 403.** A 403 confirms the id exists in another tenant. "Not found" makes a
foreign row and a missing row look the same.

**CI gates.**

| Test                                                     | Checks                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| -------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `tests/integration/test_cross_principal_leakage.py`      | Seeds canary nonces into one tenant's memories, facts, knowledge, blacklist reasons, grants, erasure requests and session briefs, then calls every read op of the covered groups as another namespace's writer and viewer, as a token scoped to another namespace whose subject holds a grant on the canaries' namespace, and as another org. Any nonce in a response, or a status outside `{200, 403, 404}`, fails. The one exception is by name: the read ops the gate answers a scoped token 400 `IDENTITY_INCOMPLETE` (step 2 of the gate) are listed in the file, held equal to the registry, and must answer that token exactly that. New read ops in a covered group are picked up automatically. |
| `tests/integration/test_restricted_namespace_leakage.py` | The same for restricted code namespaces.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `tests/unit/test_op_inputs_after_gate.py`                | No input model answers 422 before the gate runs.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `tests/unit/test_op_scope_fields.py`                     | A declaration list it keeps complete: every input field naming another namespace, org or inbox (`namespaces`, `to_namespace`, `inbox`, ...) is listed with the function meant to check it, and that function exists; that the handler calls it is a review matter. The gate checks only `org` and `namespace`.                                                                                                                                                                                                                                                                                                                                                                                           |

The leakage suite keeps a core list of reads it must exercise with a well-formed body: a
core read whose body it cannot build, or that answers 422, fails the suite. Among them are
four reads on the assistant's roster, `namespace.inventory`, `namespace.audit`,
`mentor.brief` and `facts.path`, and `curator.status`, which the Review queue's Curator
tab reads. Each of the five has a positive control: an administrator of the seeded
namespace reads the writing agent, the sampled key, the fact reported as harmful and the
middle entity of a path, through the body the suite sends as another tenant, so an empty
answer never passes. `curator.` is a covered group: `curator.status` needs the admin role,
so it is not a read-only op, and the group is what brings it into the walk.

### Presence across namespaces

`run.active` and `run.intent` are the reads that cross namespaces by repository: they
answer a run of a namespace the caller does not read when its person chose presence and
`run_presence_scope` is not `off`. The audience is the grant on the repository's trunk
code namespace (`row_reach` at admin for a maintainer, at viewer for a reader), asked
once per request. A maintainer reads the run's presence fields, allow-listed in
`server/tasks/domain/run_visibility.py`; another reader of the code index reads an
overlap naming only its own path or symbol, or the run's presence under
`run_presence_scope=readers`; anyone else reads nothing, not even a count. A run of a
[restricted namespace](#restricted-namespaces) is shown to no one who cannot read the
namespace, and an unverifiable grant, an unreadable classification or an unread code
registry shows nothing ([who sees a run](run-coordination.md#who-sees-a-run)).

### Confirming a marked section

A confirm (`knowledge.update_metadata` `confirm`) closes a stale mark in the caller's
name, so it needs more than writer on the document's namespace: the caller must read
every repository of the mark's open parts (`authz.row_reach` with viewer on each trunk
code namespace). A refusal answers 403 `cannot_read_change` and names no repository; a
repository the registry does not know answers the same, so the refusal tells nothing of
a repository the caller cannot see. A grant that could not be read answers 503 and writes
nothing: an unverified refusal is never taken as a grant. An agent must say why in
`note`.

The close records the actor (`provenance.acting_actor`), its kind and the client
channel. The channel is a label for people reading history, never an authority, and the
transport decides it before the request does: `invocation.call_transport()` reads the
binding `http_call` and `mcp_call` make around each call, so every MCP call records
`mcp` whatever its `client_channel` states (the field is hidden from MCP tools), a call
outside any request records `worker`, and only an HTTP call's stated `dashboard`, `cli`,
`cli_unattended` or `http` is recorded as sent.

### Session reach

Every raw turn records its writer: a `loom.conversations` row, its `loom.conversation_embeddings`
row and a `loom.memory_evidence` row carry `writer`, set to `session_owner()`
(`server/memory/app/provenance.py`). That is `human:<subject>` for the person behind the
credential (`person_behind`), else the token's own actor (`process:sa:...`). A deferred
extraction stores the owner when it is queued and stamps it on replay. A row with no writer
(`''`, written before writers were recorded or by the previous build) is nobody's.

`conversation.search`, `conversation.search_saved_messages` (both legs), `conversation.get`,
`conversation.list`, `conversation.threads` and `memory.recall` read inside the caller's
session reach (`server/knowledge/app/session_reach.py`):

- In a namespace that is the caller's own, or whose Record conversations switch is on, the
  caller reads every session.
- Elsewhere the caller reads only turns whose `writer` is in its writer list, and never a turn
  with no writer.
- A turn older than its namespace's retention window (the namespace's days, else the org's,
  else the deployment's) is left out of search before the sweep removes it.
- A thread is listed, counted and opened only from its turns in reach. Its thread row records
  no writer, and the titler writes its title from the opening turns, so where the caller reads
  only their own sessions `conversation.get` answers a thread with none of their turns as
  missing rather than serve its title.
- `memory.provenance` reports a conversation live (`thread_exists`, with its title), and
  `memory.proposals` calls a conversation source readable, only from the thread's turns in
  reach (`knowledge.app.conversations.readable_threads`). A namespace directory or thread
  read that fails makes no thread live instead of refusing the read: `memory.provenance`
  names `thread_unread` in `degraded`, and `memory.proposals` leaves the source with no
  state.
- `memory.evidence` links an item to its session and turn only from turns in reach
  (`knowledge.app.conversations.readable_turns`). A namespace directory or a turn read that
  fails links nothing instead of refusing the read.

`conversation.delete` (writer role) applies the same writer list to whole sessions
(`delete_verdict`, `server/knowledge/domain/session_reach.py`). It reads every writer of
the session, its recorded, embedded and kept turns, live or deleted, in one statement
(`session_lexical.session_writers`): retention expires a turn's row but not its embedding,
which keeps part of the turn's text. An admin of the namespace may delete any session. Any
other caller may delete only a session whose writers are all in its list. A caller who
wrote none of it is answered 404, as for a missing session, so the answer never confirms
that someone else's session exists. One who wrote part of it gets 403, whose message names
no other writer, since a row with no writer or another writer's row needs an admin. Search
hits and `conversation.get` answer `deletable` by the same rule.

The writer list is `session_owner()` alone for a token, so a token never reads its creator's
or a sibling token's sessions. For a person it adds the unrevoked tokens the person made that
read through the person's grants (`inherit_creator_grants`), read from
`loom.service_accounts` and cached for the revocation refresh interval. Those tokens already
read whatever the person reads. A registry that cannot be read leaves the person alone in the
list, which shows fewer sessions, never more. A namespace directory that cannot be read
refuses the read with 503.

**Own.** `caller_owns` (`server/auth/own_namespace.py`) decides whether a namespace is the
caller's own. It is own when the person behind the credential is its `owner_email` and the
namespace is a personal one (`personal-`, `u-`, `col-me-`) or is named after its owner (self
sign-up and single sign-on accounts, a claimed agent sign-up). An agent sign-up's own service
account owns its namespace. With sign-in off every namespace is own. A registry that cannot be
read is not own, and neither is a soft-deleted namespace. `namespace.get` answers `own`, and
`own_with_personal_token` when the namespace is not own but the person who made this token, or
whom a default `loom mint-token` token names, owns it: a "My coding agent" token would be own
there. It grants nothing.
`server.identity.app.namespace.namespace_is_own` reads the directory row for a caller that
holds only the name.

**The recording switch.** `conversation.set_logging` needs writer at the gate; its handler
(`check_may_set_logging`, `server/identity/app/conversation_logging.py`) admits an admin of
the namespace, or a caller for whom it is own (`caller_owns`), so a person turns recording
on or off in their own namespace with a "My coding agent" token. A soft-deleted or
unregistered namespace is nobody's own. Everyone else gets a 403: a token whose maker owns
the namespace but which is not that person (`creator_owns`) is told it needs a "My coding
agent" token, and anyone else that only an admin of the namespace can. A `loom mint-token
--subject <person>` token holds that person's grants, so where she is an admin it passes as
one. In a shared namespace the switch stays its admins', since turning it on lets every
member read every session.

**Why not the `creator` claim.** Every delegated token carries `creator`, including an org
admin's shared CI token and a narrow token a person hands to a tool. Reading as the creator
would give each of them the creator's private sessions. The signed `reads_as_creator` claim
is the one statement that a token is the person.

### Authority kept past a request

A consent to a copy rule's schedule keeps no token. Whether the rule may run for its owner
with nobody present is decided again each time it is asked, from the owner's grants, the
revocation list and the directory. Claims are built for the owner with no namespace and no
role, so nothing a token carries admits them: a grant does, or the rule that opens an
org-readable repository to its org, and `authz.claims_reach` runs on them the check every
request goes through: there is one law, and no second copy of it. A registered source's
approval is checked the same way (`server/auth/source_registration.py`). A restricted
namespace is refused before any grant is read, since no token names it, and a read that
fails refuses without naming a cause
([the owner's standing](copy-rules.md#the-owners-standing)).

### Restricted namespaces

A namespace classified `restricted` (in `loom.namespaces` or its repository entry; either
restricts) uses `_check_restricted` in `server/auth/authz.py`. Except for the repository
read authority below, a call passes only when all of these hold:

- the token's org is the namespace's (`*` does not count);
- the token names the namespace literally;
- the token's own role reaches the op's;
- a live direct grant for the token's own subject reaches it (a service account does not
  inherit its creator's grant).

A token that wields `platform_admin` reads every repository that
`NamespaceDirectory.code_entry` recognizes in the current configuration or registry
snapshot. This includes restricted, approval and closed repositories across the orgs the
deployment holds. A scoped or delegated token, an impersonated subject and a third-party
client's session hold no such authority, even when their flat roles contain
`platform_admin` ([who wields the role](#who-wields-platform_admin)). Namespace `admin`
and `org_admin` confer none either. A name beginning with `code-` is no
repository without a repository entry: it is an ordinary namespace
([the gate](#the-gate), step 8).

Repository indexes are deployment reference data, so platform administrators need a read
authority independent of repository membership. Requiring a separate claim and direct
grant for each repository would make this authority depend on token refreshes and grant
provisioning. The exception is limited to viewer reads: writes, refreshes, registration
and grant management keep the claim and grant checks, and a restricted namespace that is
not a repository keeps the four checks above. Collection and mirror boundaries run
before repository admission; a repository read does not expose its document mirrors or
internal data.

The member-write fallback checks the ordinary read rules without the platform read
exception, then the token's own write ceiling and write claim (`delegation.write_ceiling`):
a scoped token's role map names the repository, a delegated token's claim covers it, and
`ns_write`, on any token that has one, holds it. A live viewer grant alone cannot widen a
token's restricted write scope.

Classification must remain available, `restricted_serve=false` refuses restricted reads
even for platform administrators, and tenancy and token verification still run first.
Revoked or unverifiable credentials gain no authority. HTTP, MCP, row-scoped checks and
repository listings share this decision through `check_authorized`. The listing returns
actual heads and counts only after that gate admits the read. Restricted-access audit
behavior also applies to platform administrators. No schema or stored-grant migration is
needed. Auth-off behavior is unchanged.

No org-readable rule, `visibility=public` or `org_admin` bypasses the restricted gate. If
the classification cannot be read, access is denied.

A caller who may not read a restricted namespace is answered as for a name that does not
exist:

- The gate refuses a token whose claim does not cover it in the words a name that does
  not exist gets (`authz._unnamed_message`: the uncovered claim's, a scoped token's or a
  delegated token's). One whose claim covers it, by name or `*`, gets the generic
  "cannot access".
- The listings (`code.repos`, `namespace.browse`) leave it out unless it is a repository
  whose rule resolves to approval (`join_policy.listed_when_restricted`). `code.repos`
  also lists it to a caller who holds a grant or a request there, when its directory row
  is active, and `namespace.join` answers such a caller too; to anyone else the join
  answers it as a missing name.
- Over MCP, a code or tracker tool naming it, or a near name the screen would resolve to
  it, gets `UNKNOWN_NAMESPACE` with the suggestions a missing name gets, and the near
  name resolves past it (`namespace_resolve.kept_from`), as a `<repository>@<branch>`
  spelling does on either transport (`namespace_resolve.resolve_branch`). It is kept as
  `code.repos` keeps it: unless its directory row is active and its rule resolves to
  approval or the caller holds a grant or a request there. The screen reads the directory
  row and the caller's rows only for a configured name the gate refused and the
  classification restricts or the snapshot lists as closed, and for every such name while
  the classification cannot be read. A namespace is passed over only on reads that all
  ran, and a branch spelling reads for it only where another repository could take the
  name. So while the gate's check or one of these reads fails, a name or branch spelling
  that another configured repository could take, readable or not, is refused and counted
  as the server's, instead of answered as it would be without the hidden namespace.
- A refusal suggests a restricted namespace only to a token whose claim names it, a
  tracker namespace being restricted by its source's flag or by its directory row, and
  the checkout's code scope (the client's `X-Loom-Code-Scope` header) only when it is a
  namespace the refusal may suggest.

A token whose claim covers every name (`*`), or names the namespace, is admitted to a name
that does not exist, so for it the refusal itself sets a restricted namespace apart, and
so can the note above.

A person's sign-in names, besides their own namespaces, each restricted namespace they hold
a live direct grant on (`login.widen_with_restricted_grants`), so its maintainers and
approved readers need no second token. A soft-deleted one is named only where the grant is
`admin`: its admins decide whether it comes back, and a sign-in after the delete names it
to none of its readers and writers. Every op that brings a soft-deleted namespace back (`namespace.register` with
`active: true`, `code.repo.add`, `code.repo.add_branch`, `tracker.source.add`) asks this
gate at admin, so of those sign-ins an org admin's or platform admin's can; a `writer`
sign-in's own role stays below admin there, as on a live restricted namespace, and a
delegated token never holds a grant above `writer` on one
(`token_grants.restricted_grant_role`). The name follows the grant alone, never the role:
an OAuth refresh or a dashboard sign-in re-reads the role after the claim was resolved, and
a role change alone never changes the names. The name serves calls that address it: no `all_mine`
fan-out or `tracker.duplicate_check` sweep reads a soft-deleted namespace, no call that
names none lands in one (the default namespace, `memory.instructions_sync` without
namespaces), and `namespace.list_mine` does not list one, so once that list answers the
dashboard neither offers it nor lands on it unless a link names it. Its admin can review it and bring it back
without its memories reaching an agent's recall. These read the namespace-kind directory
(`namespace_kinds.deleted`), which fails open: while it cannot be read and no snapshot is
cached, nothing counts as deleted. A delete or a claim release reaches the server process
that served it at once and every other process within 30 seconds, as a namespace brought
back does.
`code.search`'s tie-break still reads the file paths of the caller's recent memories in
every namespace they may read.

The org-admin routes that change who administers a namespace (`/v1/admin/namespace.adopt`,
`/v1/admin/claim_release`) follow the same rule. On a restricted namespace where the
restricted gate refuses the caller at admin (it needs a token naming the namespace and a
direct admin grant), they answer `NAMESPACE_NOT_FOUND`. So an org admin cannot adopt an
orphaned restricted namespace, or a restricted repository no one holds a grant on. For the
same reason, `grants.pending_for_me` lists an org admin the requests on a namespace with no
admin only where the gate admits them at admin, which leaves out every restricted one, and
`namespace.join` refuses a request on a restricted namespace with no admin (409,
`reason: "no_admin"`) rather than file one nobody can decide
([sharing](sharing.md#invitations)).
`namespace.adopt` gives the same answer for a name with no directory row and for a
namespace whose classification cannot be read (counted as restricted, as release counts
it), so none of the three can be told apart.

A tracker source's admin ops (`tracker.source.set_mapping`, `rotate` and `remove`) need
admin on every namespace of the source, since each changes what all of them read;
`inspect` by name needs one, even on a source that also feeds a restricted namespace:
it lists the tables, columns and row counts the source's one credential reads, which an
admin of any of its namespaces already relies on, and returns no record. They decide a
restricted namespace of the source by these rules but one: the token need not name the
namespace, since the registrant's token is minted before the namespace exists. So a
primary token and a delegated `*` claim admit there, while a scoped token's role map and
a delegated token's namespace list must still hold the namespace. A write claim
(`ns_write`) that leaves it out refuses (`write_ceiling`), and a trusted caller acting for a
person (`X-Loom-On-Behalf-Of`) keeps the naming rule, since it carries its own claims. A
namespace the source registered as restricted counts as one until its directory row is
written; the row then decides, as it does for every read. The token's own role there
still caps the grant, so a dashboard session of anyone but a platform admin (a `writer`
token) cannot change or retire a private tracker even though its person holds the admin
grant: that takes a token with the `admin` role, which an operator mints with
`loom mint-token --roles admin`
([tracker sources](../features/tracker/record-contract.md#adding-a-tracker-source)).

Every request admitted to the restricted namespace it names, through an op or a raw route,
writes a `namespace.restricted_access` audit row; an inbox watch writes it for the inbox's
owner namespace, the MCP primer (audit `op` `mcp.primer`) for the default namespace whose
profile it renders, and a delegated token mint one for each restricted namespace it grants
the new token (naming it as `granted_to`). A read an op handler admits on a row's own
namespace (by id) writes none ([tokens and grants](../guides/tokens-and-grants.md)). Code
search traces keep only the query digest. Neither the audit row nor the digest-only trace
can be switched off.

| Setting                        | Default | Effect                                                            |
| ------------------------------ | ------- | ----------------------------------------------------------------- |
| `LOOM_RESTRICTED_SERVE`        | `true`  | `false` refuses every restricted read while ingest continues.     |
| `LOOM_RESTRICTED_AUDIT_INLINE` | `true`  | `false` writes the audit row beside the answer (a kill loses it). |

### The review rule

A namespace's `review_policy` (`loom.namespaces.review_policy`: `''` is off, `independent`
is on, and any other stored value reads as on) refuses new shared memory from a writer
who is not a person. It is enforced in the admission every memory commit passes
(`server/memory/domain/admission.py::admit`, called by `checked_write` under ClickHouse
and by `commit_versions` under the Postgres memory authority) and, for an op the
admission does not hold, before that op's first write
(`server/memory/app/review_routes.py::refuse_non_person`): a promotion to the shared
tier and a guide save write no memory row, the settlement of a conflict keeps the text
its rows serve, and a rollback, a restore into a namespace that exists and a
consolidation would be refused after part of their work. Every op that is not read-only
is named in `review_policy.ROUTES` or `review_policy.NO_SHARED_CONTENT`, and
`tests/unit/test_review_policy_routes.py` fails for one that is not.

- **The writer** is the request's (`provenance.writer_actor`): the token's actor, else
  the actor of the running job. Only an actor that begins `human:` is a person; a
  service account, a pipeline, a command, a call with no identity and a process whose
  writer seam is not wired are not. No body field and no stored column is read.
- **The check** (`review_policy.enforce_policy`) judges each row the whole namespace
  would be served. It passes a row that serves what its key's head serves, compared by
  the hash of the served value, and a row the review handler granted its exact permit;
  it refuses every other with 403 `AUTH_INSUFFICIENT`, `reason: "review_required"`, and
  nothing of the batch is stored. Both commit functions admit a batch before they tell
  what the refused-value check answers, so a write the rule forbids answers this 403
  whether or not a deletion or an erasure also refuses its value (422 `forgotten`).
- **The outcome before the commit.** `memory.set` and `memory.bulk_set` read the rule
  once a pass, before they build a row, and store a covered write as a proposal: a
  row with status `proposed` serves nothing, so the check passes it. A key that holds
  an accepted fact is refused (`memory.set`, 409 `KEY_HOLDS_FACT`) or skipped
  (`memory.bulk_set`, the verdict `review_required`), and a covered batch retires,
  supersedes and flags no other row. The pass hands the rule it read to the check
  (`review_policy.known`), which reads it no second time. Extraction and
  `memory.import` write through the bulk write. The check stays behind every route: a
  covered row that would still be served is refused there
  ([what each write answers](../features/memory/writing.md#the-review-rule)).
- **The judging permit.** A correction plan's dry run of each item runs inside
  `review_policy.judging()`: it is judged as the write of the person who will accept
  the plan, whoever submits it. Only a dry run honours the permit, and nothing else
  enters it.
- **A write that replaces a row.** `memory.move` retires its old key for the row it
  writes under the new one, so that write runs inside `review_policy.replacing()` and
  is never stored as a proposal: the check refuses a covered move with 403 and the old
  key stays served.
- **Fail closed.** The commit function reads the rule before its commit section
  (`server/memory/store/review_gate.py`), with sequential consistency and no cache. A
  read that fails, and a row whose namespace the read did not answer, refuse the write
  with 503 `OVERLOADED`, in a namespace with the rule on or off.
- **The cost** is one point read of `loom.namespaces` on its key `(org, namespace)` for
  every namespace-wide write by a writer who is not a person, in every namespace. A
  person's write sends the statements it sent before. An op refused before its write adds
  one such read for each call by a writer who is not a person, and `conflicts.bulk_accept`
  one for each pair that names a shared row.
- **The restore permit.** `loom instance import` restores rows that were served in the
  instance they came from, and writes them inside `review_policy.restoring()`; nothing
  else enters it.

Only a person who administers the namespace changes the rule, and it turns on only on a
server that requires sign-in, once every live replica runs the migration that adds the
column ([rolling-upgrade rule 191](rolling-upgrades.md#the-rules)). The change is
inserted with `wait_for_async_insert`, leaves an audit row `namespace.review_policy`,
and moves the organisation's grant watermark and, under the Postgres memory authority,
its policy generation.

### Who decides a proposal

`memory.proposal_decide` takes a writer. `proposals.decider_for` reads the caller once per
call, and `proposals._gate` refuses with 403, before any read, a caller who may decide no
row:

- **(a) An administrator.** A person with admin on the namespace accepts a proposal it is
  independent of (`reviewers.reviewer_subjects`) and is recorded in `verified_by`; an
  administrator rejects and reopens any proposal.
- **(b) The one user** of a server without sign-in, over the HTTP op transport from a
  loopback peer, decides as an administrator with independence waived
  ([the one user](#the-one-user)).
- **(c) The writer, in its own namespace.** Where the namespace is the caller's own
  ([own](#session-reach)), a writer, a service account included, keeps, drops and reopens
  the session memories it wrote (`source_class` `extracted` with a `session_id`), and
  nothing else: any other row answers `not_writer`. Its keep attests nothing:
  `verified_by` stays empty, so a read that keeps only verified memories leaves the row
  out, and its audit row says `self_review: true`. Elsewhere a writer that is no
  administrator decides nothing.

The own read is `capture_review.own` over `namespace_is_own`. A read that fails is not
own, and only a True is cached (`memory.own_namespace`, for `grant_cache_ttl_seconds`), so
a failure never grants and a lost claim applies within the cache's life, as a revoked
grant does. The entry is the credential's (its id and subject): a default
`loom mint-token` token and a personal token share a subject, and only the second acts as
the person. A server pass that chose its rows itself, the owner's policy, decides as
`proposals.INTERNAL`, which rejects and never accepts.

### Person or agent for documents

A person protects a knowledge document, or every document under a namespace's address
prefix, so that agents cannot change it
([protected documents](../features/living-documents.md#protected-documents)). The
review asks one question of each write: who is acting. It is the actor a document act
is judged as (`document_rules.review_actor`, which is `provenance.acting_actor`): a
`human:` actor is a person, every other one (a service account, a pipeline, a command)
an agent. A token's kind decides: signing in, `loom login` and `--user-token` tokens are
people; Standard and My coding agent tokens are agents. On a server without sign-in that
only this machine reaches, the one user is a person on their own HTTP call from this
machine and their agent on any other call ([the one user](#the-one-user)), so protection
there holds against MCP calls only.

Setting or removing protection and prefixes is a person's act (`require_person`): an
agent's token, and any call not served over HTTP whatever its token, is refused with 403
`person_only` (`invocation.call_transport`), since an agent reaches MCP with a person's
token as easily as with its own. Both fields are hidden from MCP tools. Removing a
document's protection takes the person who set it, under any alias of their subject, or
an administrator of the namespace. Turning protection on is refused where it would not
hold: on a server that requires no sign-in, where any caller writes as the person
(422 `signed_out`), and until every live replica runs the migration that enforces it
(503 `rollout_incomplete`), since an older build writes past it.

An agent's refusal names the person who protected the document only where the caller
reads the document's namespace. A setting that would close marks on documents of a
namespace the caller cannot read (`judge_scope_change`) answers 403 `person_only` with
one text for every cause, naming no namespace, prefix, person or date. A refusal text
never names a tool a person uses to get past it; it tells the agent to tell the user.
Every protection change and prefix change is an audit row (`knowledge.protection`,
`knowledge.protected_prefixes`) with the actor and the client channel. A collection's
rules (`collection.document_rules_set`) are the same person's act, for an administrator
of the collection, and add one `collection.document_rules` row naming each field it
changed; the rules a new child collection copies are audited as set ones, with
`copied_from`.

What this does not stop: an agent that runs commands in a shell holding a person's
`loom login` session acts as that person. `loom call` sends a person's act, or a
confirm of a protected document, and `loom namespace set` a prefix change, only after
asking at a terminal, and both exit 2 with no terminal; a program that drives a
terminal or calls the HTTP API with the stored session gets past it. `namespace.get` tells a caller whose token writes as a person
where protection does not hold its writes (`document_rules_note`). Give agents their own
tokens.

### History policy

`LOOM_POLICY_MODE` (`off` by default, `shadow`, `enforce`) turns on rules written with
`policy.set` over the event ledger (`server/identity/app/history_policy.py`, `policy_gate.py`). A
rule can `forbid` or `require` an op given what the same agent, session or user did
before. The gate runs after authorization and before the handler. In `enforce`:

- a denial is 403 `POLICY_FORBIDDEN`;
- an evaluation error denies a write-shaped op (`writer` or above) and allows a read.

A `breadth_within` rule, over `loom.memory_exposures`, caps how much of a namespace one
credential is shown per window. See [tokens and grants](../guides/tokens-and-grants.md).

## Identity modes

The modes (`single-user`, `trust-network`, `gateway`) are described in [identities and
namespaces](../concepts/identities-and-namespaces.md) and their settings in
[deployment](../operations/deployment.md). Never expose `single-user` beyond the local
machine: auth is off. Its one caller is also why a single-user HTTP call with no token may
leave out `org`, and on an everyday memory or search op (`SINGLE_USER_FILLED_OPS` in
`server/transport/gates.py`) `namespace` and `agent` too: they are filled with the
install's own before validation and authorization (`with_single_user_identity`), as MCP
fills them (`_caller_defaults`). Every other op names its namespace and agent, since for
many of them the namespace or agent is what they act on: an admin or namespace op that
leaves its namespace out is refused, never run on the install's. The one listed delete,
`memory.delete`, acts on the key it names, in the install's namespace, under any agent of
the same user, as it does for a named agent. A call with a token is filled with nothing,
nor is any call in another mode, so tenant isolation and failing closed are unchanged
wherever a token decides who the caller is. Caller identity and token-management routes
use the deliberate dev identity only when no credential is supplied. A malformed bearer
or another authorization scheme is refused; auth off does not turn it into `you`.
The dashboard with auth off is that single user too: the page names its subject and org
(`window.__LOOM_AUTH_OFF_SUBJECT`, `window.__LOOM_AUTH_OFF_ORG`), forgets a token a past
sign-in left in the browser before its first call, so no call acts as that token's owner
(its session on the server is not revoked, as a pasted `loom login` token may still serve a CLI),
and lists the namespaces the user's grants name (`namespace.list_mine`,
`/v1/me/sharing-summary`), not every namespace of the org.
MCP's `open` mode retains its separate [authentication rules](../reference/mcp.md#authentication).
In `trust-network`, passwords are argon2id and there is no email verification or password
reset. In `gateway`, Loom never sees a
password.

**Agent claims.** An agent account is unclaimed while its password is its claim code
(`UNCLAIMED_SQL` in `server/auth/claim_codes.py`): a hash under a `claim:` prefix, which agent
sign-up writes, or, for an account made before the prefix, a plain hash on an agent sign-up's
shape (an `agent-` name that is its own owner, with no email) without the claim's tag. Only
sign-up writes that shape, no settings write changes the owner, the email or the password, and
every other account with a password names an email but a claimed agent's, which carries the
claim's tag. Linking an account to an SSO email (`loom
sso link`, the one operator step that writes an email on a password account) refuses an
unclaimed one (`is_unclaimed`, the same rule on a row already read); the claim page is closed
under SSO, so such an account is claimed with SSO off, or released with `loom claim-release`.
No password sign-in (`/v1/auth/login`, the OAuth authorize form, the device grant) accepts an
unclaimed account.

The claim page (`server/identity/app/agent_claim.py`) checks the code under the password
sign-in limits and hashes the new password only once the code is proven. Holding the account
from read to write, it cuts off every token the namespace's subject was issued before
(`account_admin.end_tokens`, which also ends each OAuth and device session at its next
refresh), replaces the code with the claimer's own password, adds the tag
`machine:agent-signup:claimed`. Once it releases the account it reads the row back with
sequential consistency (for at most 5 s), waits `CLOCK_SKEW_S` (5 s), and cuts off once more,
for a sign-in with a plain-hash code on an older replica while the write was landing, then
audits `auth.agent_claimed`. No lease bound can stop these steps, and they run in a task of
their own, so a client that disconnects does not stop them either; a shutdown waits for them
alongside its other drains, for up to 20 s. An insert that reports any failure is read back
(for at most 5 s): when the row holds the new password the claim goes on as written; otherwise
it may still land, so the cutoff after it still runs and is waited out, the claim is audited
with `confirmed: false`, and the page lists the other grant holders and asks the person to try
their password before submitting again. The account's lease is released either way, so an
insert that lands after that read can still replace a claim that another submit with the same
code made meanwhile; both proved the code. A second submit of the same form that proved the
code too finds the account claimed once it holds it and waits to a bound past the first claim's
last cutoff, counted from that moment: 5 s for the first claim's release to return (assumed,
not enforced) and 5 s more for a check that its write landed, the read-back's 5 s, the skew
wait, the cutoff's own margin (`CLOCK_SKEW_S` + 1) and `CLOCK_SKEW_S` for the first claim's
replica clock running ahead, 31 s, then the usual wait for every replica's clock to pass it.
Only then does it tell the person to sign in. A submit that finds the account busy past the
lease's wait answers 503 with `Retry-After`, saying an earlier submit may still be claiming it.
A failed read-back is logged and the wait and the cutoff still run; a failed second cutoff is
logged, the claim stands, and the page waits past any cutoff the failed call could have stored.
`namespace.register` carries a `machine:` tag forward from the row and drops one from a form,
on this build and the one before it, and a trust's name never holds `:`. On this build the
claim's tag does not bind the namespace's owner as a trust's tag does; the build before binds
it, which keeps a claimed namespace's owner as the claim left it. The page answers once every
replica's clock is past the later cutoff, so the claimer's next sign-in is not ended by it. A
second claim finds no code and is refused, so whoever kept a copy of the code cannot sign in as
the namespace afterwards, nor keep a session it started with the code. The claim ends no grant
and no setting: what a session with the code gave another subject, or set on the namespace,
stays. So the `auth.agent_claimed` audit row records every subject with an active grant on the
namespace other than its own and the agent's token while that holds the `writer` role sign-up
gave it (`other_grants`), and the page lists them again once every replica has refreshed its
revocations past the claim's cutoffs (`LOOM_JWT_REVOCATION_CACHE_TTL_SECONDS` later) and asks
the claimer to review the grants and every namespace setting. A replica whose revocation
refreshes keep failing serves its last snapshot for up to
`LOOM_JWT_REVOCATION_MAX_STALE_SECONDS`, so there a code session can act, and a grant it makes
be missing from the list, for that long. The new password may not be the code. An agent account
whose password is a plain hash of its code and that has no claim tag is unclaimed, even when a
person has signed in with that code: whoever holds the code and claims first wins, so its owner
claims it at once. An agent account with a plain-hash code and an email (one linked to an SSO
email) is not unclaimed, and the claim page refuses it, while its password is still the code;
under SSO no password sign-in is served, and an operator who turns SSO off first releases such
an account with `loom claim-release`.

During a rolling upgrade a replica of the build before still signs in with a plain-hash code,
and its sign-in reads `loom.namespaces` without sequential consistency. After the wait, the
later cutoff ends every token any replica issues up to `CLOCK_SKEW_S` + 1 seconds (6 s) after
the write read back, for a replica whose clock leads by up to `CLOCK_SKEW_S`. On a single
server the write is visible to every read at once. On ClickHouse Cloud a read without
sequential consistency on a replica that trails the write by more than that margin can still
find the code and issue a token the claim does not end; that window closes when no replica of
the build before remains. A self-hosted replicated cluster sends every Loom process to one
replica, as the read-your-writes section of [ClickHouse](clickhouse.md#read-your-writes) asks.
A replica of the build before refuses a prefixed code at once, without the full hash it spends
on an unknown name, so its answer time tells an unclaimed agent account from no account, during
the upgrade and, after a rollback, while such an account stays unclaimed.

Restoring `loom.namespaces` from a backup taken before a claim brings the unclaimed account
back: the claimer's password is gone and the code claims the namespace again, for whoever holds
it. Claim it again at once after such a restore.

**Impersonation.** A subject in `LOOM_TRUSTED_CALLERS` may send `X-Loom-On-Behalf-Of` over
HTTP to act as another principal. The header's subject becomes the effective subject, and
`impersonated_by` records the caller on its `agent_events` rows. A subject revoked outright
or deprovisioned, in any case and under any spelling it holds in the org the request acts
in (itself, and the handle and email of each active account of it whose email is
verified), is not acted for (403), nor is a bot that is revoked outright or disabled, nor
any of its agents (a disable leaves their grants). Of the `sa:` subjects, only an active bot
and its agents are acted for: any other is a token's own subject, whose direct grants belong
to the token and must end with it, and a token ends in ways its directory row does not record
(an expiry, a revoke by `jti`, a cutoff on its maker or on itself). A trusted caller acting
for one would keep reaching what a dead token held. An actual personal bearer still needs
its current row, creator and every lineage subject to pass the complete provisioning check
in an enforced cell with SCIM on. A token minted under a subject without `sa:` cannot be
told from a person's, and is acted for until its subject is revoked outright. A request that names no org, from a caller whose token is for every org, has no
org to read spellings in, so only the subject as sent is checked. An unverified email is not
held: revoking a stranger's account that typed someone's email does not refuse acting for
that email. Sign-up refuses a trusted caller's own subject as a name (the sign-up rule under
roles above). Sign-up refuses a handle the caller acts for as a new name only once a row
reserves it there (the sign-up rule above): a service-account caller, or one acting in
another org, provisions nothing there, so acting for `carol` alone does not stop a stranger
signing up as `carol` and sharing that subject. With self-signup open, have a trusted caller
act for email subjects, which a sign-up name cannot spell, or grant each handle in
`LOOM_SELF_SIGNUP_ORG` first ([tokens and grants](../guides/tokens-and-grants.md)).

**OIDC and OAuth.** OIDC login trusts only the configured issuer's discovery, verified
emails, nonce-bound id_tokens (a refresh's ID token, from Loom's own token request, is
checked without one) and the UserInfo reply for the ID token's `sub`, sends PKCE to the
provider, and refuses a callback whose `iss` names another issuer (RFC 9207). An ID
token that lacks `email_verified`, or `groups` while a platform-admin group is set, is
completed from the issuer's UserInfo endpoint with the access token issued beside it
(`oidc.with_userinfo`): the reply counts only for the ID token's `sub` (OpenID Connect
Core 5.3.2). Where the ID token has no `email_verified`, UserInfo's `email` and
`email_verified` replace its address together, so that verification applies only to the
address UserInfo names; `groups` is filled only where the token has none. An ID token's
own `email_verified` or `groups` is never overridden. With
`LOOM_OAUTH_LOGIN_PROVIDER=oidc` the provider is the only way in: password sign-in and
self-signup are refused, since a local password would bypass the provider's MFA and
outlive a deactivation there.

A verified email reaches a password account only once the account is linked to it
(`loom.sso_links`, `server/auth/sso_links.py`). Self-signup never verified the email it was
given, so linking on an email match alone would hand the account to whoever registered the
address first. The owner links it by proving the account's password once from the SSO
sign-in, under the password sign-in limits; an operator can vouch for a whole domain with
`loom sso adopt`, which lists each account and its owner before `--apply`, skips an email
whose accounts span orgs or owners or that SSO already reaches, and revokes the tokens the
adopted subjects held (whoever registered an address may hold some). It applies only once
SSO is on, when the password no longer signs in to mint a token past that revocation. A linked account keeps
its subject, grants and data. An email whose linked accounts disagree (two owners, two orgs)
signs in to none, and JIT adds nothing beside them. A person who says a password account
naming their address is not theirs goes on to a JIT account, unless an account naming the
address is revoked: offboarding stands, and a squatter's account is released
(`loom claim-release` clears its email and its links) rather than revoked.

Grants follow the same rule: an account's email is another spelling of its owner, and a
grant written under it admits the account, only when the account is an SSO account or a
linked one (`VERIFIED_EMAIL_SQL` in `server/core/grant_sql.py`, read by
`server/auth/aliases.py`, the grant map and `grants.list`). An unverified pair still caps
the account's claims and is still reached by a subject revocation
(`/v1/admin/revoke_subject`), where reaching further fails closed. So revoking the subject
of an account that registered someone else's address also revokes that address; release
such an account instead.

The mirrored-reader identity resolver reads verified contact rows without an alias
cache. A canonical owner remains identifiable without a verified email; neither a raw
email-shaped subject nor a connected-account address proves an email permission. Direct
OIDC sign-in records the signed `iss` and valid `hd` in `sso_links`, after the SCIM check,
under the account's ownership lock and a fresh passwordless-account check. Domain
permissions require that same active contact and linked row, a passwordless account and
the configured issuer. Email suffixes and the JIT domain allowlist prove no domain
membership. A missing domain claim, link change, account release or issuer change denies
the domain. These identity inputs do not expose mirrored documents; mirrored source
creation remains unavailable until the read and session protections are complete.

With `LOOM_SCIM_TOKEN` set, the provider deactivates people over SCIM 2.0 (`/scim/v2`,
`server/auth/scim.py`); that bearer token, compared in constant time, is the only credential
those routes take. Loom refuses to start with one shorter than 32 characters, and with
SCIM set while sign-in is not SSO or auth is off, where a deactivation would refuse nobody. A
deactivation revokes outright every subject an SSO sign-in with the email could reach, in
any org, which ends their sessions and every token delegated from them, and
`loom.scim_users` refuses SSO sign-in with the email until a reactivation, which narrows the
revocations to tokens issued before it. SCIM's revocation of a subject is stored under its
own key (`revocation.SCIM_PREFIX`), beside the subject's own row, and every reader takes it
as it takes that row: the subject is revoked while either says so. SCIM writes only its own
key and an operator's `revoke-token` only the subject's, so neither undoes the other: an
operator's time-box or lift does not let a deactivated person in, and a reactivation does not
lift an operator's revocation. One shared key would make SCIM read, merge and repair the
operator's row around each write, and an operator's write landing in between could still
replace SCIM's or be replaced by it; the operator cutoffs (`CUTOFF_PREFIX`) are kept apart
for the same reason. A SCIM user's id is a UUIDv5 of its email, so it is a pseudonym, not a
secret: anyone who knows an address can compute its id. Keying it with the root secret would
change every id when that secret rotates, and the provider would find none of its users.

An enforced cell with SCIM on requires active provisioning; absence refuses a person. [Cell provisioning](cells.md#scim-and-sign-in-across-cells)
defines the closed exemptions, verified account ownership, complete ancestry and resource
bounds. `server/auth/jwt.py` (`authenticate_token`) adds that asynchronous decision after
synchronous cryptographic verification. Bearer authentication, `whoami`, health's admin
details, caller identity, dev service-account routes, the SCIM Groups JWT fallback, MCP
POST/session DELETE and tenancy middleware use that boundary, directly or through the
common bearer helper. Health remains public but omits denied or unavailable admin details.
That boundary decides in the token's own org. A platform-admin read that names no org
(`/v1/admin/audit.summary`, `budget.violations`, `consumers`, `events.tail`, and
`fleet.cost`, which takes none) reads the rows of every org, so it decides again in each
org it would read, through `authz.check_acted_for`, and leaves out the rows of every org
that refuses the person, as if that org held none. `fleet.cost` drops those rows before
it groups by org, agent or namespace, since an agent's or a namespace's name and cost are
that org's data too. A decision it cannot read in one org answers 503 for the whole read.
`verify_token` remains synchronous; OAuth revoke uses it only to end an existing credential,
so provisioning refusal or outage cannot prevent logout or grant read/write authority.

Loom stays the authorization server for every client (the dashboard, `loom login`, MCP
clients); the provider authenticates the person, and confers nothing but `platform_admin`
through `LOOM_OIDC_PLATFORM_ADMIN_GROUP`. The OAuth server:

- accepts only https, loopback-http or app-scheme redirect URIs;
- binds codes to client, redirect and PKCE S256;
- stores codes, refresh tokens and device codes only as hashes, user codes keyed with
  the server secret, and the provider's refresh token sealed
  (`server/core/secrets_at_rest.py`);
- binds each refresh to its client; a refresh honours revocation, re-checks that the
  account is active and re-derives its roles.

**Sessions.** Each sign-in starts a session family. Its access tokens (one hour) carry the
family as their `sid` claim, and its refresh tokens rotate within it. Ending the session
ends every token of it: on logout (`/oauth/revoke`), when the provider refuses the user at
a refresh, and when a spent refresh token, code or device code comes back (RFC 9700 reuse
detection). A spent credential coming back means a copy is in other hands, or a client
lost the answer that spent it; rotation cannot tell the two apart, so it does what is safe
for both: the session ends, and its owner signs in again. That verdict reaches no further:
tokens minted from a `loom login` or dashboard SSO session, the person's other sessions and
the subject are never touched by it (a third-party MCP client's minted tokens end with its
session, below), and nothing automatic writes a subject-wide revocation (which could
replace an operator's outright ban). A subject revoked outright is issued nothing.

**How a session ends.** The family's key in Keeper (below) moves one generation past its
current refresh token and records when the session ended. That move is never undone, so the
key refuses every refresh token of the session for as long as one could live. A revocation
of the family in `loom.revoked_tokens` stops its access tokens. It lasts about a day: the
longest an access token can live and the clock leeway, both at their setting caps, plus the
clock skew between replicas, a device grant put back and redeemed late, and an issue in
flight. When the key cannot be ended, the revocation lasts as long as the refresh tokens
can (30 days). A key that reads as absent is created ended: a code or device grant
presented again while its first issue runs ends a key that is not there yet, so that issue's
refresh token never becomes current and is never handed out, and a read a moment behind
Keeper meets the key in the insert and reads it again. A key a replay creates lasts as long
as a refresh token can. One an access-token logout creates lasts as long as the revocation,
which covers a session that never had a key (dashboard SSO). Ending the key revokes the
identity provider's token that the session's current refresh token holds, so a client that
never comes back leaves no live provider token. A refresh that fails or is cancelled after
the provider rotated its token, in a session ended meanwhile, revokes the rotated token when
it puts its refresh token back. While a token of the session may still verify, a credential
of the ended session writes the revocation if it is missing (the first end answered 503) and
revokes the provider token it holds. Once the provider accepts a revocation, a mark in
Keeper records it, so a client retrying a dead token, or a second path that ends the
session, calls the provider no more. A call the provider refused or never answered leaves no
mark, and the next path asks again. Later the key answers alone, with no write and no call
to the identity provider.

Tokens delegated from a session of Loom's own sign-in (`loom login` and the dashboard's SSO
sign-in; the access token's `fps` claim) are not clipped to the session's hour, and they
outlive logout. Every one is saved to the person's token list, where they see and revoke it,
and lasts what they asked for (blank 90 days, 0 never). A session a third-party MCP client
holds is not one: what it mints ends with its access token at the latest, and at once when
the session is revoked (the session is one of its `parents`), so disconnecting the client
ends its reach. Any other parent bounds its children by its own expiry. Under OIDC each
refresh checks local provisioning before spending the provider's refresh token, so a user
deactivated there loses their sessions within the hour. Their machine tokens are not re-checked at the provider:
offboarding, or a session found stolen, revokes them (by subject, or each from the owner's
service-account list). A revocation of a token that never expires lasts as long as the table
can hold a row (2105). A provider that issues no refresh token gets no Loom refresh token. A
session's refresh tokens roll: each refresh lasts 30 days from itself, so a session used at
least monthly does not end on its own, and a password change does not end it; under OIDC the
provider's own session limits apply at every refresh. A stolen access token can mint machine
tokens, listed ones that never expire included, without touching the refresh token, so
replay detection only covers a stolen refresh token; the owner sees and revokes them in
their list.

**Each credential is spent exactly once.** What a sign-in spends or moves lives in
`loom.oauth_signin_state`, a KeeperMap table, or a Postgres table under the Postgres
authority (`server/auth/claims.py`), one key each: a code, a device grant, the id of each
session's current refresh token, an MCP approval awaiting its click, and a single-use mark
for each finished IdP round trip. Every change is a compare-and-set, a strict-mode Keeper
write (under Postgres, one `UPDATE` conditioned on the value) applied only while the key
still holds the value the request read: spending a refresh token swaps its session's key
from that token's generation and id. Of two requests presenting it one wins; the other is
told to retry, and its retry finds a later generation, which proves the token spent: a
Keeper read may lag behind but never runs ahead, so nothing short of a later generation is
taken for a replay. A spend left unfinished for two minutes (its process died before saving
the next token, so none was handed out) is taken over by the next presenter of that token,
one of them by compare-and-set. The guarantee is the store's, Keeper's or Postgres's, not a
lease's: no timing or replica lag can let two requests through. Codes and device grants are
the key's value itself; a refresh token's grant is a `loom.oauth_state` row written before
the token is handed out and read with sequential consistency. Each key carries its
credential's expiry and is swept once it passes. Starting a sign-in writes nothing on the
server, so every key is created by a credential (an authenticated callback, a device sign-in
start, a code) or by a sign-out, and expires with it. Sign-in starts are limited per address
(an IPv6 /64 counts as one), and the table's key limit is the backstop: past it new sign-ins
answer 503 and `/v1/health` reports `oauth_signin_state_full` ([the
limit](../operations/sso.md#in-clickhouse-keeper)). Under the Postgres authority the table
has no key limit: the device sign-in start, the one key written before anyone has vouched
for the person, is bounded across the deployment instead, and past the bound answers 429
([the bound](../operations/sso.md#under-the-postgres-authority)). When Keeper fails
mid-change, the change is undone before the client is told to retry, so its retry is not
taken for a replay; a session's end is kept, since another request may already have acted on
it. A refresh token without a family is refused, so its owner signs in again.

The OIDC-verified email is carried explicitly through resolved sign-in, consent, codes,
device approval and refresh grants. `verified_email` is optional session metadata in the
Keeper record and `loom.oauth_state` (`String DEFAULT ''`). A build without the field can
read the record and drop it on rewrite; the receiving build treats omission as empty and
checks the actual subject and accounts, never a guessed email or a verification exemption.
The held compare-and-set value remains the exact raw value read. A local provisioning
outage uses the existing refresh put-back path, preserving the same token, family and
current sealed upstream credential. Account activity and roles are still rechecked, so
stored email metadata cannot revive a released account. These auth rows hold no memory
content; their expiry and erasure classification do not change.

**The IdP round trip is bound to its browser.** What the callback needs (the nonce, the
PKCE verifier, where to send the result) travels sealed in an HttpOnly cookie of the
browser that started the sign-in, never stored on the server. The callback finishes a
sign-in only with that cookie, once: its state is marked used in Keeper. The callback URL
alone (from a log, browser history or a screenshot) finishes nothing. The cookie is scoped
to `/oauth/callback`, not `__Host-`, so it is not sent on every request; a site on a
sibling subdomain can therefore plant its own sign-in for the victim to finish. The
dashboard's tab nonce (below) makes such a sign-in ask before it takes effect; for the MCP
connect and device sign-ins, which it does not cover, serving Loom on a host of its own
rules it out.

**An org host's sign-in is bound to its browser twice.** The deployment's provider calls
back on the cell host only, so a sign-in an org host starts runs its round trip there and
is handed back ([cells](cells.md#platform-sign-in)). The org host keeps the sign-in sealed
in its own host-only cookie with a random binder; the cell host's round trip carries only
the binder's hash, and its result waits on the server under a ticket that the org host
redeems once, only with the cookie whose binder hashes to it. Neither the ticket nor the
callback URL finishes anything without the browser that started the sign-in. The hash is in
the cell host's URL, so whatever records that URL, such as an access log outside Loom, can
copy it. A copy lets another person's round trip leave a ticket for their own email that the
starting browser's cookie redeems, if they get that browser to open the ticket's URL while
the cookie lasts: at most `PENDING_TTL`, and no longer once that browser finishes its own
sign-in. The shared host's org chooser under `oidc_jit_org_mode=personal` works as the link
offer does: its list stays on the server, the browser holds a `SameSite=Strict` binding, and
a post naming an org it did not list, a second post or a post without the binding is
refused.

**A domain join needs both the domain and the provider's authority over it.** Under
`oidc_jit_org_mode=personal` a first sign-in at a mail domain an org verified joins that org
([cells](cells.md#platform-sign-in)). The org proves the domain by a DNS TXT record whose
value is an HMAC of the org and the domain under the root secret, so another org cannot
reuse it, and one org holds a domain. A verified email alone is not enough: a provider can
verify a consumer account made under a work address, and that account outlives its owner's
job. So by default (`oidc_domain_authority=hd`) the ID token's `hd` claim must also name the
email's domain, which only the domain's own administration sets. The joined account gets its
own namespace and no grant on the org's others. Public mail domains are never claimed or
joined.

**The dashboard's hand-off is bound to its tab.** The sign-in gate starts SSO as
`/oauth/sso?n=<nonce>`, with a random nonce it keeps in that tab's session storage. The
server seals the nonce into the sign-in's cookie and lands the token at
`/me?n=<nonce>#token=<jwt>`. The dashboard stores a token without asking only when its
nonce is the one the tab kept (used once, for ten minutes), or when the server's answer
for it names the account already signed in (the token's own claims are unverified and never
decide); any other token, a planted sign-in's or a link's, waits for the person to confirm
the account the server names, and is checked again after the confirmation. The page's
Cross-Origin-Opener-Policy ([response headers](#response-headers)) keeps a page that
opened it from navigating it while it is away at the identity provider. A page load at
`/me?sign_in=sso`, which starts SSO without a click on the gate, is honoured only when a
Loom page asked for it: the dashboard page tells the gate whether the load's
`Sec-Fetch-Site` is `same-origin` (or, from a browser that sends none, whether its
`Referer` has Loom's public origin), so another site cannot start a sign-in whose token
the tab would store unasked.

**A revocation that cannot be written is owed.** When ending a session cannot write
`loom.revoked_tokens`, a `revocation_owed` row in `loom.oauth_state` stands in for it for
30 days, the longest a session revocation lasts: the process that wrote it refuses the
session at once, and the revocation snapshot every process loads (at boot and on its
refresh cadence) counts the family as revoked, after any restart. A refresh asks storage
itself whether its session ended, so it never waits for a snapshot. When neither write
lands, the request is answered 503 `temporarily_unavailable`, never a final
`invalid_grant`.

OAuth answers carry `error` and `error_description` at the top of the JSON body (RFC 6749
§5.2, RFC 8628 §3.5).

**Device grant** (RFC 8628, `server/auth/device.py`). `loom login` gets a device code and
an eight-letter user code (20 letters, about 2^34.6) that both live ten minutes. Approval
happens on a page shown only after sign-in. The page names the code, the requesting
address and the time, and it needs a click. It carries a one-time ticket bound to that
signed-in user, so a forged cross-site POST approves nothing, and it cannot be framed.
Wrong codes (10 per address per 15 minutes) and new device grants (30) are counted across
replicas (`loom.auth_attempts`); polls (one per interval, else `slow_down`) are paced per
process.

Whoever approves a user code first decides the grant, as RFC 8628 §5.4 warns. Two people
signing in with one code end it for both, but someone who saw the code (a screen share)
and approves before its owner signs the terminal in as themselves. The owner, entering the
code or coming back from the provider, finds it already used and is told to run
`loom logout`, and `loom login` prints the account it signed in as.

**Bots and CI** (`server/auth/machines.py`, `loom.machine_identities`). A bot is
registered by an operator or a platform admin with the namespaces it may use, and proves
itself at `/oauth/token` for a service-account token of an hour, or of the bot's
`max_access_token_s` (60 s to a day, set at registration) when shorter, unless its request
asks for another `expires_in` up to that maximum: with a key, by a client assertion it
signs (RFC 7523 `private_key_jwt`: issuer and subject its name, audience this token
endpoint, at most five minutes long, its `jti` spent once in Keeper, ES256, RS256 or EdDSA
only), or as a CI job, by token exchange (RFC 8693) of the OIDC token its platform issued
for the run, checked against the registered issuer's keys (fetched only for a registered
issuer), the audience and every registered claim. A CI token may be exchanged again while
it lives (every client of the job, each renewal), and the token issued never outlives it.
A CI trust must name at least one claim: any job on a platform can ask for any audience. A
token is issued as of the moment before the bot is read, so a disable landing during the
exchange still cuts it off.
An exchange whose subject token verifies is counted, before an agent's namespace is made,
against its trust (`LOOM_WORKLOAD_EXCHANGES_PER_TRUST`, 50,000) and, for a trust with an
agent claim, its agent (`LOOM_WORKLOAD_EXCHANGES_PER_AGENT`, 300), per 10 minutes, as rows
of `loom.auth_attempts`, so the limits hold across replicas. A trust without agents is one
workload (every job of a repository shares one `sub`) and counts only against the trust.
Past a limit the exchange is refused with 429 `temporarily_unavailable` and
`Retry-After: 60`; a process with no free check slot answers 503, retryable. A token that
fails verification counts nowhere, so a caller without the issuer's key cannot spend a
trust's budget, and an agent's loop cannot spend the trust's beyond its own limit: an
exchange refused at the first count is not recorded, and one recorded then refused at its
recount (renewals of one agent racing, on any replica) is released under every gate it was
counted under with an `.ok` row, as a sign-in is.
Disabling a bot refuses later proofs and revokes its tokens; no refresh token exists to
outlive it. No revocation waits for a token's expiry: a subject's revocation, a cutoff and
a parent's revocation refuse a token by its subject and issue time, and are kept for good
(or until an operator's own `--expires-at`), so a day-long token ends with them; only
`/oauth/revoke`'s row for one token lapses, at that token's own expiry. The cutoffs an
operator action writes (a bot replaced or disabled, an account adopted) sit in their own
revocation row beside the subject's, so an outright revocation written at any moment is
never replaced by one.

**Agents of one trust** (`server/auth/agents.py`). A workload trust with an agent claim
issues each agent its own subject, `sa:<trust>:<agent>`, and namespace, `<trust>-<agent>`:
the claim's value is used as given (lower-case letters, digits, `-`) or refused, never
rewritten into another agent's name. The namespace is made on the agent's first exchange
under the account's claim, tagged `machine:<trust>`, and only a namespace carrying that tag
is ever reached: an agent claim cannot name a person's namespace, another trust's or a
released one, and the org is the trust's. A trust takes no workload token living longer than
its `max_token_s` (default an hour), makes at most `max_agents` agents, and must name one
claim with an exact value beyond `iss`, `aud`, `exp`, `iat`, `nbf` and `jti` (alone, or a
prefix, they take every token the issuer signs for Loom). Two trusts of one issuer that one
token could meet, either telling agents apart, are refused at registration. An exchange that
names no client takes the one trust the token meets; while a trust that could also meet it
cannot fetch its keys, the answer is to retry, never the other trust. An
agent's namespace carries no email, so no sign-in by email ever resolves to an agent. An
agent's token names the trust as its parent subject, so the trust's disable cutoff ends
every agent's. The trust's issuer is trusted for every agent name it signs. An agent's
namespace is provisioned as an account is: its row names its one owner, the agent, and that
owner's grant follows; a later exchange writes the grant only if it was never written, under
the grant's claim, so one revoked since stays revoked. A person reaches an agent's memory
only as any namespace's: granted by its admin, or by joining.

An agent's token also names every active namespace of the trust's org that its subject holds a
live grant on (`agents.with_grants`), at the grant's role but never above writer, so an agent
cannot pass on admin over a namespace it was lent. They are added by name until the next would
take all the token's namespaces, its own and the trust's included, past
`agents.TOKEN_NAMESPACE_BYTES` (4,096 bytes, each name counted as it is written in `namespaces`
and `ns_roles`), so the token stays within a proxy's 8 KB header limit with a 4096-bit signing
key, at the longest and the shortest names alike. An agent trust whose shared namespaces would
not leave room for an agent's own is refused at registration. A grant reaches an agent's next
token; a lower or revoked one caps its claim at once (`authz.claim_cap`), on other servers
within `grant_cache_ttl_seconds`. Agents lend to each other through `grants.share_agent` and
`grants.unshare_agent` (`server/identity/app/agent_shares.py`): the caller must be an agent,
the namespace its own and the grantee an agent of its trust, at viewer or writer, and a
namespace the grantee's token does not name yet within that budget (one it names already, the
trust's or lent before, only has its role raised; two shares at once can both pass it, and the
token then names those that fit, by name). A share gives the grantee only what the lender
already reads, so a compromised agent gains nothing by it; which agent may read which is the
control plane's decision, made by calling as the lending agent. A share never lowers a grant
nor writes over one someone else made, and an unshare revokes only a grant the calling agent
made, each checked on the row read under the grant's claim, so an agent never takes over or
undoes an admin's grant. A share is refused while its namespace is restricted, since an agent's
token is writer there and a restricted read needs a grant an admin chose to give; a share made
before the namespace was restricted stays until the agent or an admin revokes it. A keyed bot's
token names only its registered roles.

**An org's model calls switched off** (`server/llm/customer.py`). An org admin's
`org.set_model_calls` (`loom.org_model_calls`) stops every model request for the org's data:
each send point refuses a call for a switched-off org (403 `MODEL_CALLS_DISABLED`) before
anything is sent, and background jobs leave the org's work queued. The server that took the
change applies it on its next call, every other within
`LOOM_MODEL_CALLS_POLICY_REFRESH_SECONDS`; an older build ignores the switch. It fails
closed: a process whose copy of the switch is older than
`LOOM_MODEL_CALLS_POLICY_MAX_STALE_SECONDS` refuses every model call for an org until it
reads it again. An org admin reaches only its own org's switch. A platform admin's lock
(`"locked": true`, settable only by a platform admin) stops the org's admins from switching
it back on or unlocking it, never from switching it off. Offboarding is manual: a
platform admin switches the org off locked, and the org's cached query vectors expire after
30 days. Changes to one org's switch are serialized, so an org admin's write never carries
an old lock state over a new one.

**Unauthenticated routes.** Sign-up and password sign-in are rate-limited
(`server/auth/attempts.py`) per client address (the connection's peer, which uvicorn
replaces with the `X-Forwarded-For` client only when the peer is in
`LOOM_TRUSTED_PROXIES`), and sign-in also per identifier. An unknown account costs one full argon2id
hash, like a wrong password. Attempts are rows of `loom.auth_attempts` (the kind, an HMAC
of the key keyed by the root secret, the time; a 1-day TTL), so the limits hold across
every process of the deployment and a database reader cannot recover an address by
hashing them all. Both counts read with sequential consistency, so a process sees the
attempts another replica recorded a moment ago. A sign-up is counted before it is admitted. A sign-in is recorded and
recounted before its password is checked, under its identifier and its address, and
released once it succeeds or its check fails to run, so a concurrent burst across
processes reaches the check at most the limit's number of times (10 per identifier, 50 per
address, per 15 minutes). A release carries its attempt's time, so the two leave the window
together. What a refused attempt costs is bounded per process: a key seen over its limit
is refused for 10 s without a query, at most `LOOM_AUTH_ATTEMPTS_CONCURRENCY` (8) checks
run at once (past it a caller waits a second, then gets 429 with `Retry-After: 1`), and
attempts are waiting async inserts, so a burst shares parts and cannot take the
ClickHouse pool every route uses.

Under the Postgres authority the attempts are counts in Postgres instead, one row per kind,
hashed key and 10 seconds, read and raised on the Postgres clock and deleted once past the
longest window their kind counts over (`server/auth/pg_attempts.py`), and the rows keys with
no attempt in the window may write are bounded per kind: such a key spends one of
`LOOM_AUTH_ATTEMPTS_NEW_KEYS_PER_WINDOW` admissions per window, counted across processes in
`loom.auth_attempt_slots`, and past the bound it is refused with 429 while a key that made
an attempt within the window is counted as before ([storage layout](storage-layout.md)).

That bound trades availability for a strict limit on the rows unauthenticated traffic
writes. A key holds a row only while its last attempt is inside its kind's window (15
minutes for a password or OIDC sign-in), so a person who has not tried within it is a new
key too: while a kind's bound is spent, every such attempt is refused, theirs included, for
every org of the deployment. About 550 attempts a second from keys not seen in the window
(distinct addresses or IPv6 /64s for an address-keyed kind; distinct identifiers from about
10,000 /64s for `login.identifier`, as each /64 may make 50 sign-in attempts a window) keep
that kind refused for as long as they last. `/v1/health` reports `auth_attempts_full`; a
per-network rate limit at the proxy in front of Loom, or a higher
`LOOM_AUTH_ATTEMPTS_NEW_KEYS_PER_WINDOW` (read live), is the remedy. ClickHouse-only has no
such bound, and so neither this refusal nor a limit on the rows such traffic writes.

### An org's own sign-in connection

Under the Postgres memory authority an org's admin connects the org's own OIDC identity
provider with `org.sso.set` (rows of `loom.org_oidc_connections`,
`server/auth/org_connections.py`); `org.sso.get` lists them and `org.sso.delete` removes
one. The client secret is sealed at rest, resealed by `loom secrets reseal`, and never
answered, logged, replayed or written to the audit row. At most one connection of an org is
enabled, and an enabled one names an admin group: it closes the org's other ways in, so
without one nobody could sign in able to change it. A change keeps every field it leaves
out. The issuer must be https at a public address, and is not the deployment's own; each
later call to its discovery, keys, token or UserInfo endpoints is vetted the same way
(`webhooks.pinned_target`) and ends within `LOOM_IDENTITY_PROVIDER_TIMEOUT_S`, its reply
read included; the reply is taken only uncompressed and read up to 1 MiB. With ClickHouse
alone there is no table, `org.sso.*` answers 409, and sign-in is the deployment's as before.

A connection serves only with org hosts on (`LOOM_ORG_HOST_SUFFIX`), since its provider
calls back on `https://<org>.<suffix>/oauth/callback`, and not on a cell that requires
SCIM provisioning for every person, whose SCIM deprovisions only the cell provider's
people. While one serves:

- the org host is the org's OAuth issuer, and its sign-in, device and connect pages start
  at the org's provider;
- the org's other ways in are closed: password sign-in, self-signup, set-password links,
  agent claims and password invites are refused in the org (`org_connections.sso_only`);
- a sign-in through it reads and writes only the org's accounts and links, confers no
  platform role, and carries the org's admin role when the ID token's `groups` lists the
  connection's admin group, else the connection's role (viewer or writer). A first
  sign-in whose verified email is at an admitted domain gets an account in the org, tagged
  `org-sso`, whatever the deployment's JIT settings;
- the deployment's own provider reads past every account and link a connection made and
  every row of the org (`sso_links.env_scope`), so neither captures nor blocks the other.

A session started through a connection keeps its id and issuer and refreshes at that
provider. Its role at a refresh is the lower of the role it held and the connection's role
now, and the admin role lasts only while the refreshed ID token still lists the group, so a
refresh never raises a role. Once the connection is disabled, deleted, or points at another
issuer, or connections stop serving, its sessions end at their next refresh with no call to
any provider. A session the org's people started another way before the connection served is
refused at its next refresh with "sign in again". A sign-in in flight finishes, at its
callback and at a link or consent page after it, only at the connection version it started
at. A device approval after the callback checks only that the same connection still serves
at the same issuer, so a role the connection lowers in between holds from the session's
first refresh.

Each process keeps an org's rows and the set of orgs with an enabled connection for at
most `LOOM_ORG_IDENTITY_CACHE_S`, so a change reaches every process within it. A set
that could not be read again within that bound answers 503 rather than reopening a
closed way in.

### An org's own end-user issuers

Under the Postgres memory authority an org's admin registers the org's own end-user token
issuers with `org.issuers.set` (rows of `loom.org_token_issuers`, one per org and issuer,
`server/auth/org_issuers.py`); `org.issuers.get` lists them and `org.issuers.delete` removes
one. A token whose `iss` is none of Loom's own, the trusted and the platform end-user
issuers (`LOOM_JWT_END_USER_ISSUERS_JSON`) and whose `org` claim names one org verifies only
with an enabled issuer of that org for its `iss`, as a platform issuer's end-user token does
(`_verify_end_user`): RS256, a key of the row's `jwks_url` by `kid`, and an `aud` among the
row's `audiences` (`LOOM_JWT_AUDIENCE` when it lists none). An org's issuer signs for that
org alone, so its token naming another org is refused, and so is one on another org's host.
Several orgs may register one issuer; its token verifies only with the keys at the
`jwks_url` of the org it names.

A write refuses three things: an issuer the deployment already accepts, so a row never
widens Loom's own, a trusted or a platform issuer; a `jwks_url` that is not https at a
public address; and a new issuer of an org that has 20, so one org's rows and key sets stay
few in every process. Each key fetch is vetted again and bounded as a sign-in connection's
calls are (`server/auth/issuer_keys.py`), and a federated key (`LOOM_JWT_PUBLIC_KEYS_JSON`)
served there verifies nothing. A cell cannot see another cell's issuers: behind a router a
token of an issuer another cell accepts goes to that cell, which refuses it, so a row naming
such an issuer verifies nothing.

Each process keeps an org's rows and the set of orgs with an enabled issuer for at most
`LOOM_ORG_IDENTITY_CACHE_S`. A token naming an org outside the set is refused before any row
is read, so tokens of made-up issuers and orgs cost no store read, and a change made
anywhere, a disable or a delete included, reaches every process within that bound. A set or
rows that could not be read again within it answer 503 rather than honour a removed issuer.
With ClickHouse alone there is no table, `org.issuers.*` answers 409, and the token path
reads no store.

Behind a router no cell lists an end-user issuer: the router sends a token of an issuer no
cell lists to the cell its `org` claim is placed on ([cells](cells.md#the-router), rule 3),
which verifies it and refuses an org it does not hold.

### The one user

With auth off a call carries no token, and an op that a signed-in server answers only for
a named caller has no one to name. On a single-user server only this machine reaches
(the single-user identity provider, a loopback `LOOM_BIND_HOST`, `LOOM_LISTEN_HOST` unset
or loopback, `LOOM_PUBLIC_BASE_URL` empty or loopback, and `LOOM_TRUSTED_PROXIES` and
uvicorn's own `FORWARDED_ALLOW_IPS` empty or naming only loopback addresses), a call
without a token acts as the one user, subject `you` (`server.auth.single_user`), when it
arrived on a loopback address of this machine. That address is the connection's own (the
ASGI `scope["server"]`), so a server started by hand with `uvicorn --host 0.0.0.0` and
no `LOOM_BIND_HOST`, which the settings take for a loopback one, answers a caller on its
LAN address as no one:

- On every transport, the user forks a procedure, copies a memory between namespaces
  (`memory.copy_to`, `memory.cross_promote`), saves and runs copy rules, opens a
  correction, and is named the creator of a knowledge source, the administrator of a
  tracker source's namespaces, and the actor of a setting change.
- The decisions a signed-in server takes from a person (publishing a skill, accepting a
  proposal, promoting a curator draft, reviewing a stewarded item, accepting a
  correction's plan, verifying a memory as `human:`, by default or by naming
  `human:you`) are the user's only over the HTTP op transport (the dashboard, the CLI,
  the SDKs) from a loopback peer address. That address is the connection's, as uvicorn
  reports it: it applies an `X-Forwarded-For` only from a peer it trusts as a proxy, and
  every such peer is loopback here, so a header can name another host and never this
  one. Over MCP these decisions are refused, so an agent that has only its tool
  connection cannot approve what agents wrote. The user verifies only as `human:you`:
  another `human:` actor names a person who is not there.
- What the user does is recorded under `human:you` only from that same HTTP call. Any
  other call without a token is the user's agent: a correction it opens, a copy it makes
  and the proposals of a copy rule run it starts are recorded under `process:you`, as a
  token that stands for no person writes as `process:<subject>`, and a decision that
  needs no person (rejecting or archiving a skill, rejecting a proposal or a candidate)
  is taken and recorded as any call without a token is, naming no one.

A skill publish, a proposal acceptance and a correction's acceptance need a reviewer
independent of the authors. One person cannot be, so for the one user that test is
waived (`Reviewer.independent_of`), with what serves only it: a skill revision's
contributors, a proposal's proposer and the unknown proposer of a proposal written
without a token, a correction's opener and the filers of the reports its plan rests on,
and a report that cannot be read. The reviewer's admin role is not read either: sign-in
off admits every call. The hash of the text read, a revision's origin check and a
required suite's checks still apply, and each audit row of the decision says
`single_user: true`. Any process on the machine that calls the HTTP port decides as the
user, as it can already write the memories and procedures agents load.

A relay on this machine that reaches the port over loopback without adding an
`X-Forwarded-For` makes every caller it carries a loopback peer, and so the user. The
settings above cannot see such a relay, and these are the cases:

- A port forward: `ssh -R`, `socat`, an editor's or a cloud workspace's forward.
- A reverse proxy on this machine that does not append the client to
  `X-Forwarded-For`.
- A container that reaches the host's loopback through `host.docker.internal` (Docker
  Desktop, OrbStack, Lima): its calls arrive as loopback peers.

The frontend's dev server (`npm run dev`, `frontend/vite.config.ts`) adds the header, so
a caller that reaches `vite --host` from another host is that host to the server while
`LOOM_TRUSTED_PROXIES` includes `127.0.0.1`, its default; otherwise uvicorn ignores the
header and that caller is the user. An operator who runs a single-user server does not
forward its port, and runs no container on the machine that should not act as the user.

On any other server (sign-in on, a bind, listen or public address others can reach, a
trusted proxy beyond loopback, a call on a local address other than loopback, a call with
a token) none of this applies and these ops refuse a call without a person. That
includes the container stack (`compose.yaml`, the image), which publishes the port on
loopback but listens on `LOOM_LISTEN_HOST=0.0.0.0` inside the container, where every
peer on its network reaches it: it runs as plain auth off, and the person's decisions
need a server listening on loopback (`loom serve`, `make server`). The dashboard offers
the decisions only on a page this machine loaded from a single-user server it alone
reaches (`window.__LOOM_SINGLE_USER`).

### What a new name may claim

Self-signup and agent sign-up hand the caller an admin account on the name they claim
(an agent's through its claim code), so a name already in use is refused with the same
409 `NAMESPACE_CLAIMED` as a registered one, and the answer says no more than that; a
sign-up made while another change to that account runs answers 409 `SIGNUP_IN_PROGRESS`,
which says only that a change is running. In use means a `loom.namespaces` row, a
configured code-plane repository or tracker namespace, any row in a table the erasure
census counts by namespace (`census.namespace_tables`), tombstoned or not, a live row in
a table whose rows a later owner would inherit (`namespace_census.STATE_TABLES`: grants,
webhooks, task inboxes, sources and the like), or, on the Postgres authority, a memory
there (`steps_pg.pg_holds_namespace`). Every other table keyed by namespace is exempt
with a reason (`tests/unit/test_in_use_coverage.py`), which a new table cannot skip. A
namespace can hold such rows without a registry row when auto-registration failed or was
off, for data older than it, and for a grant made before the first write. The ClickHouse
read is one statement with a branch per table (`server/identity/store/namespace_census.py`,
`in_use`). A branch stops at its first row; a fresh name matches none, so each branch reads
to the end of the name's range, or of the org's for the few tables keyed by org alone, and
never another org's rows. `sso_links`, `sql_access` and `erasure_requests` are not sorted by
the name: their branches list the name's keys from a projection sorted by it, then read
those keys through the table's own key. The statement is read under the name's claim and the
account's (`account_change`, which `namespace.register` and `namespace.restore` hold too)
with sequential consistency, which costs one Keeper round trip per table read on a
replicated or shared table and nothing on a plain MergeTree table; when it cannot be read
the sign-up fails and nothing is provisioned. The personal-namespace auto-claim passes
over a name in use to its fallback name, a workload trust's exchange refuses an agent name
in use, and a first write's auto-registration names no owner on a name in use (rows a read
or a run leaves aside, `namespace_autoregister.READ_TRACES`, which a fresh
`namespace.register` still counts), so only an admin of the name completes the registration,
a writer that is one included. It names none either for a token of another org (a platform
administrator's, `namespace_autoregister.maybe_autoregister`): a name in a tenant org is
that org's to own. The exchange sets aside the rows a request writes about itself under the
name it names (`namespace_census.REQUEST_TRACES`: a latency reading, an exposure, a search
trace), so a lookup of an agent's name before its first exchange does not take the name
from the agent; a run's ledger row counts there. Every other path that registers a name
as new and makes its caller admin (`namespace.register`, `namespace.restore` into a
fresh target, `collection.create`, a self-service code repository or tracker source,
which checks again under the account's claim after its remote probe) refuses a name in
use unless the caller passes the gate's ADMIN check on it, within its token's limit on
the name (`registration.refused_as_in_use`; for a collection name outside the tree, a
platform admin). The refusal is the one a registered name's non-admin gets; the time it
takes may still differ, as a registered name is answered before the in-use read. With
auth off nobody is refused. An operator gives such a namespace an owner: `loom
namespaces-adopt` registers the ones holding live memory, and an admin grant covers the
rest, an ownerless auto-registered row (`owner_email = ''`, tagged `auto-registered`)
included. An auto-registered row written before first writes checked for use may name an
owner of a name that held another identity's data; an operator reviews rows tagged
`auto-registered` and not `adopted`, with an owner, and re-registers one as its admin.

JIT sign-in and an IdP owner redeem pass over a name in use to the next name through one
walk (`jit.free_name`, which asks `jit.holds_state` of a name with no account), so both give
an email the same name. JIT walks under the email's claim, and a sign-in whose `holds_state`
read fails is refused and can be retried. A grant made to the name as a subject before the
first sign-in is not use of the name, and does not by itself make either walk pass the name.

Two kinds of use leave nothing to find. A flat token minted for a name
(`loom mint-token --namespaces <name>`) authorizes it without a row until its first
write, and a code-plane or tracker entry in the configuration is read from the replica's
own settings, so a replica that has not yet loaded a new entry does not see it. Register
such a name (`namespace.register`) when minting the token or before shipping the entry.

**Client-facing URLs** (OAuth metadata, setup config, claim links) come from
`LOOM_OAUTH_ISSUER` / `LOOM_PUBLIC_BASE_URL`, else (only on a loopback bind) the
request's own scheme and `Host`, validated as `http(s)://hostname[:port]`.
`X-Forwarded-Host` is never read. The OIDC callback comes from configuration only.

**Exposure.** A non-loopback `LOOM_BIND_HOST` refuses to start without
`LOOM_PUBLIC_BASE_URL`, and, unless `LOOM_ALLOW_INSECURE=1`, with auth off,
`LOOM_MCP_AUTH_MODE=open`, `LOOM_SELF_SIGNUP=open` (unless OIDC sign-in closes it)
without `LOOM_IDENTITY_PROVIDER=trust-network`, the dev JWT secret, or a root, gateway
(`LOOM_JWT_PUBLIC_KEYS_JSON`) or inline end-user issuer key below the minimum size of
RFC 7518 (an HMAC secret under 32 bytes, or an RSA key under 2048 bits; only the length
is checked, not the randomness). Keys fetched from a JWKS URL arrive at runtime and are
not checked at start.
`scripts/serve.sh` takes a non-loopback `LOOM_LISTEN_HOST` as `LOOM_BIND_HOST` when the
environment does not set it (over an env-file or settings-file value), so the listen
address alone cannot skip these checks. `loom doctor` and `/v1/health` report each of
these refusals. `LOOM_CORS_ORIGINS=*` refuses to start (CORS allows
credentials). With auth off, a request whose `Host` is not a loopback host or the
public URL's host gets `421`, so a DNS-rebinding page cannot drive a local server. A
request whose `Origin` is not the server's own (and is not in `LOOM_CORS_ORIGINS`), or
whose `Sec-Fetch-Site` is `cross-site` or `same-site`, gets `403`, so a page on another
site cannot post to it either: every request with auth off except a top-level page load
(`Sec-Fetch-Mode: navigate`, `Sec-Fetch-Dest: document`, GET or HEAD), and every
non-GET request with auth on, because in proxy mode the front proxy adds the bearer to
whatever the browser sends. The server's own origin is `LOOM_PUBLIC_BASE_URL` (scheme,
host and port) when it is set; otherwise an `Origin` whose host and port match the
request's `Host` counts, whatever its scheme, so a TLS proxy whose `X-Forwarded-Proto`
is not trusted still works. `loom doctor` and `/v1/health` report each of these.

## Response headers

Every response carries these except an unhandled 500, which Starlette's error middleware
answers outside every middleware the app adds. A route that sets one of them itself keeps
its value.

| Header                      | Value                                                                      |
| --------------------------- | -------------------------------------------------------------------------- |
| `X-Content-Type-Options`    | `nosniff`                                                                  |
| `X-Frame-Options`           | `DENY`                                                                     |
| `Content-Security-Policy`   | `frame-ancestors 'none'`                                                   |
| `Referrer-Policy`           | `same-origin`                                                              |
| `Strict-Transport-Security` | `max-age=<LOOM_HSTS_MAX_AGE_SECONDS>`; one year by default, `0` sends none |

- `nosniff`: no body is sniffed into a type it was not served as.
- Frame denial: no other page can frame the dashboard or an API answer. Every CSP Loom
  sends has `frame-ancestors 'none'`, the routes' own (the dashboard page, downloads, the
  sign-in pages) included; `X-Frame-Options: DENY` is the same rule for browsers without
  CSP. Nothing in Loom frames the dashboard, and the dashboard frames nothing: its own CSP
  sets `frame-src 'none'`.
- `same-origin`: a dashboard URL, which can name a record, is never sent to another origin,
  and a same-origin non-GET request still carries its real `Origin`, which the cross-site
  check reads. Under `no-referrer` a browser sends `Origin: null` on a form POST, which the
  check refuses. The sign-in pages under `/oauth/` run no script and send the same policy:
  their URLs can carry a user code or an authorization request, so no other site receives
  them as a referrer, and their form POSTs carry the page's own `Origin`.
- HSTS, without `includeSubDomains` or `preload`: browsers reach Loom through a TLS
  terminator, whether Loom's own port serves plain HTTP or HTTPS (`LOOM_TLS_CERT_FILE`),
  and a browser ignores the header over plain HTTP and honours it over HTTPS.

**Route policies.** The dashboard page carries a Content-Security-Policy whose
`script-src` admits the bundle's origin and the one boot snippet by a per-response nonce,
never `unsafe-inline`, and whose `frame-src 'none'` allows no frame. It also carries
`Cross-Origin-Opener-Policy: same-origin`: a page of another origin that opened the
dashboard keeps no handle on its window, so it cannot navigate it to a sign-in link of its
own. The dashboard page under `/worker-connect/` sends `Referrer-Policy: no-referrer`,
because [its address carries a code](mcp-source-worker-boundary.md#a-persons-own-authorization),
and it posts only with `fetch`, which keeps its `Origin`. An uploaded document is
attacker-chosen bytes under an attacker-chosen type, so
`knowledge.download` previews inline only plain text (text, Markdown, CSV and JSON, all
served as `text/plain`) and PNG, JPEG, GIF and WebP whose bytes match their type; anything
else (HTML, SVG, XML, PDF, unknown, mismatched) is an `application/octet-stream`
attachment, and every download carries `Content-Security-Policy: sandbox; default-src
'none'; frame-ancestors 'none'`. The dashboard applies the same allowlist to the bytes it
fetches: it decodes the first 1 MB of text as UTF-8 into a text node in a `<pre>`, shows
images with `<img>` from a re-typed `blob:` URL (which ignores the server's headers), and
downloads everything else, PDF and SVG included.

## Rate limiting

`server/core/ratelimit.py` keeps token buckets per (namespace, op class), per (org, op
class) and per (org, credential, op class), plus an optional per-actor tier
(`LOOM_RATELIMIT_ACTOR_FRACTION`). If any bucket refuses, none is decremented. The org and
credential buckets are drawn from the verified token before authorization reads anything,
so a caller that earns only refusals still spends its own credential's budget. For the two
worker classes an agent's call (`sa:<trust>:<agent>`, a service account's token) also draws
its trust domain's bucket per (org, trust, op class), sized as the org's limit divided by
the trust domains of the org active in the last minute, so one trust's fleet cannot take
the part of the org's worker budget that another's draws.

| Op class (`op_class_for`)   | Covers                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory`                    | `memory.*`, `conversation.*` (except the exact-key reads and `memory.import`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `memory.read`               | Exact-key reads such as `memory.get`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `memory.import`             | `memory.import`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `knowledge.search`          | `knowledge.search`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `knowledge.query`           | `knowledge.query`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `knowledge.read`            | The other `read_only` `knowledge.*` ops, `knowledge.inspect`, `knowledge.schema_checks.list`, `knowledge.grep` and `knowledge.citations.check` aside (`knowledge.get`, `knowledge.list`, …), the writer reads `knowledge.corrections.get`, `knowledge.corrections.list` and `knowledge.source.worker_resources`, and the admin reads `knowledge.suites.get`, `knowledge.suites.list`, `knowledge.suites.results`, `knowledge.gaps.list`, `knowledge.query_history.list`, `knowledge.source.worker_profiles`, `knowledge.source.push_status` and `knowledge.source.worker_assign_preview` |
| `knowledge.citations.check` | `knowledge.citations.check`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `knowledge.add`             | Every other `knowledge.*` op, `knowledge.inspect`, `knowledge.schema_checks.list`, `knowledge.grep`, `knowledge.synthesize` and `knowledge.dedup_list` included                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `code`                      | `code.*` (except `code.outcome`, which draws from `memory`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `insights.query`            | `insights.query`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `assistant.ask`             | `assistant.ask` and the assistant's chat route                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `skill.delete`              | `skill.delete`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `source.worker.poll`        | `knowledge.source.worker.claim` and `knowledge.source.worker.stored`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `source.worker.write`       | `knowledge.source.worker.commit` and `knowledge.source.worker.put`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `run.progress`              | `run.progress`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `default`                   | Everything else                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |

The org bucket comes from the verified token, never the body. A refusal is 429
`RATE_LIMITED` with `Retry-After` and `X-RateLimit-*` headers. The limiter fails open: a
limiter error admits the call and is counted. Sizing and the shared backend are in
[failure and recovery](failure-and-recovery.md).

## Refuse: the blacklist

`blacklist.add` registers a `substring` or `regex` pattern at `global`, `org` or
`namespace` scope (`server/memory/app/blacklist_guard.py`). A regex runs on RE2, in time
linear in the value; its length, its compiled program and a scope's total program are
capped, one request's regex work (bytes times instructions) is bounded, and it runs on the
blacklist's own four threads per process, so no regex stalls the event loop. A substring
check scans on the loop while the value's length times the substring patterns that apply
stays within 1 MiB, and on those threads past it, where the loop gets its turn between
patterns (one scan of 32 MB takes about 10 ms). One org holds at most two of those threads
at once, so one busy org leaves half the threads to the others; a write that waits past 5
seconds for one is refused with 503 `OVERLOADED` (fail closed). A value past the work
budget is refused as `BLACKLISTED` with an empty `pattern_id`, and so is every later entry
of its key in the same bulk write: a smaller request checks it, and a value past the
budget alone must be shortened. The Python SDK sends the coalesced sets refused this way
again, in order, in batches the size of what the last request checked. Matching writes get
422 `BLACKLISTED` on `memory.set` and the other write paths before anything is stored;
`sweep=true` tombstones existing matches. Replicas invalidate their pattern caches from a
one-row version watermark in `loom.blacklist_version`, checked every
`LOOM_BLACKLIST_VERSION_CHECK_INTERVAL_SECONDS` (2 s).

## Prompt safety

Everything an agent stores is untrusted input to later prompts. Two mechanisms bound it:

- **Fencing.** Recalled memory in a synthesis or extraction prompt is always wrapped in `<<memory LABEL NONCE>>` and
  `<</memory NONCE>>` (`fence` in `server/memory/domain/prompt_fence.py`). The nonce is an
  HMAC over `LOOM_PROMPT_FENCE_SECRET` (`LOOM_JWT_SECRET` when empty) and the prompt
  parts. An identical prompt renders identically, so the response cache still works, but
  a memory author cannot predict the closing marker; a forged one is neutralised.
- **Capped priors.** `LOOM_MEMORY_PRIOR_CAP` (0.08) caps `memory.search`'s metadata
  priors (confidence, soft tags, categories), so a writer's self-declared confidence only
  breaks ties. A request's `prior_cap` overrides it.

Loom does not classify stored text as instruction-like and refuses nothing on that
basis. The read-side bounds (`read_scope`, `top_k`, the exposure ledger, breadth budgets)
are in [SECURITY.md](../../SECURITY.md#retrieval-and-memory-leakage).

**Hidden passages.** Text an original file hid from its reader (a vanished Word run,
white text, an element styled `display:none`, invisible PDF text) is a way to put words
in front of an agent that no person who read the file saw. The extractor marks it by
formatting alone ([hidden text](living-documents.md#hidden-text)), and the server leaves
those passages out of every agent read: search, `knowledge.get`, the outline, synthesis,
grep, citation checks, list previews, the context pack and the text download. An
agent is refused the original file of a document that holds them. Nothing judges what a
passage says: a hidden passage is left out whatever it holds, and a visible one is served
whatever it holds. Only a person's call over HTTP may read them, with `include_hidden`
on the read; the server refuses it to an agent's token and to any call over MCP, where
the answer reaches a model (403 `include_hidden_person_only`). That opt-in does not stop
a person from pasting what they read into an agent's context. A hidden slide or sheet is
served, labelled. Text an extractor did not check, or could not judge, is served as
written.

The curator's [draft step](curator.md#the-draft-step) sends a model a question people
keep asking, or the first 600 characters of an open missing-knowledge report, and
passages of a shared document, each inside such a fence. Each may hold text written to
steer the model, so what the model answers reaches one place: the text
of a review candidate that only the namespace's administrators read. The curator's
[correction step](curator.md#prepared-corrections) sends a model a reported fact, the
words of its report and passages of a shared document, each inside such a fence, and
what the model answers there also reaches one place: the proposed text of a correction
plan, which changes nothing until a person who administers the namespace accepts it. The
candidate and the plan are the curator's only content writes. Its modules name no
operation's handler but `memory.set`'s and call it only as a dry run, which
`tests/unit/test_curator_modules.py` checks against the handler of every operation, and
they call no correction function but the open, the stage, the close, the cancel and two
reads, which the same test checks. A
candidate is written only when each quote the answer rests on stands in the cited
revision of the document, and it becomes a fact only when a person who administers the
namespace accepts the hash of the text they were served. The quote check does not prove
that the answer follows from the quotes: a document written to mislead can get a false
statement drafted beside true quotes, and the review is the control for that.

`namespace.tune` drafts changes to a namespace's guide and categories from fixed
templates, and
[`namespace.tune_apply`](../features/namespaces-and-sharing.md#applying-the-drafts-a-person-selected)
applies the drafts a person selected. What the apply can reach is fixed:

- **No value from the caller.** A proposal names a draft by its target, its id and the
  revision it was read at, and has no field for a value or an argument; an unknown key is
  a 422. The server applies only a draft it computes itself, so a caller, or a model
  acting for one, cannot send a plan wider than the one a person reviewed.
- **Two writes.** `namespace.guide_set` and `namespace.register_category`, run as the
  caller on the one namespace the call is authorized on, at the writer role both need,
  each with its own guard (the guide's expected revision, the category's `absent`
  precondition). No stored memory or document changes.
- **No deployment setting.** Extraction instructions, the chunking settings, the
  extractor routes and ontology entries (`namespace.ontology`) keep their own route and
  are answered `not_applicable` without a read.

Its ontology drafts (relation verbs, and entity types for an admin who asks with
`draft_entity_types`) are applied by an admin's `namespace.register_ontology`, which the
tune card calls on Accept or Reject. The entity types are the one draft a model writes:
the server sends the namespace's untyped entity names and their relation profiles,
framed as untrusted data, under the spend cap and the org's customer policy. It keeps a
type only when its name is a plain name the server checks and no other entry holds it,
blanks a definition that is not printable ASCII or that names a sampled entity (compared
as entity names are folded, without the accents Unicode decomposition separates), and
cuts a definition to 160 characters. An accepted definition goes into extraction
prompts as written while its type is among the namespace's first 20 accepted types, so
reading the definition before Accept is the control for what the model wrote.

It fails closed: an id that is no longer proposed, a guide at another revision, a section
that could not be read and, under the Postgres memory authority, a projection that is
behind write nothing. The op is on no MCP toolset and no assistant roster, and a token
narrowed to one user or session is refused at admission.

### Extraction policy

An org admin sets rules for what extraction never stores, once for the org and
optionally added to for a namespace (`extraction_policy.set`, audited, `org_admin` of
that org only; an end-user token holds `viewer` and cannot set, clear or read one).

Reading follows who answers for the scope. `extraction_policy.get` is decided by its
handler (`extraction_policy.reads_rules`): the org's admin reads the org's rules, the
list of namespaces that hold a policy, and any namespace's; an admin of a namespace reads
the rules that namespace runs under (the org's text, what was added for the namespace
and both in force) and nothing of another namespace. The admin check on the namespace
is the one every namespace-scoped op makes (a live grant, a scoped token's entry or a
claim that covers the namespace, with the restricted-namespace rules), and an admitted
read of a restricted namespace's rules leaves that namespace's access audit row. The
org's admin is admitted on the org alone, so the handler reads the namespace's
classification itself before it writes that row. Every
other caller gets one refusal, 403 `AUTH_INSUFFICIENT` with one message for both scopes
and every namespace named, so it never confirms that a namespace exists or holds a
policy. A grant or a classification that could not be read refuses the same way and
counts as the server's
failure. `memory.inspect` and `namespace.tune` show the policy in force by the same
check. Writing stays with the org's admin: the person who answers for a namespace reads
the rule that governs it and cannot change it.

The rows live in `loom.extraction_policies`; every server keeps a copy, read at most every
`LOOM_MODEL_CALLS_POLICY_REFRESH_SECONDS` and trusted for no longer than
`LOOM_MODEL_CALLS_POLICY_MAX_STALE_SECONDS`. Past that it fails closed: inline
extraction answers 503, and queued requests and worker passes wait. A replica of a build
that predates the policy table extracts without it; set a policy once every replica runs
a build that reads it ([rolling upgrades](rolling-upgrades.md)).

The handler reads the policy for the request's `(org, namespace)` itself; no request
field carries it. Each model call of the memory, knowledge and observe planes that
writes stored text from raw text (fact extraction with its retries, coverage sweep and
user-corrections call, the typed-record value stage, the session digest, observation distillation,
conversation summaries and titles, session briefs and `bulk_set` context lines) ends
its system prompt with it, after the request's `extraction_instructions` and any retry
addendum, in a delimited block that states it outranks them and the messages. The
deterministic passes that would add rows the model left out, or copy from the raw turns
what the model did not write, do not run under a policy, and the response says so
(`under_operator_policy`). The rule is given to the model, not checked against what it
returns; verbatim evidence, chunks and observations are stored as sent. Model passes
over rows already stored rather than over raw text do not add it, such as period
digests, profile consolidation, contrast reflections, `memory.consolidate` merges, the
structured profile worker (`server/memory/workers/structured_profile.py`) and the
entity extractor (`server/memory/workers/entity_extractor.py`); those rows include
`memory.set` values, which no policy filtered. A namespace policy covers that namespace
only, not its child collections. The
[extraction guide](../features/memory/extraction.md#operator-extraction-policy) lists
the paths.

## Sensitivity

`server/memory/domain/sensitivity.py` classifies a value with deterministic regexes. It is
a lower bound: it recognises the label forms and shapes listed here, not every way a
person can phrase a secret. The catch-all for extraction is an operator's extraction
policy. Once a request's values together pass 16 KiB, a write reads each in windows that
overlap by at least 1,024 characters, with a turn for the event loop between them
(`server/memory/app/sensitivity_level.py`), since the detector holds the GIL a worker
thread would share. Every shape is found from its first 1,024 characters (a JWT in a
window from its header and the start of its payload, since the edge may cut its signature
off; a whole value needs all three parts) but three, which a window's edge can split: a
stated PIN with about 1,000 characters of whitespace or qualifier words before its value,
a `password=` assignment with about 1,000 characters of whitespace around its `=`, and a
JWT whose header passes 1,000 characters. A cut with no whitespace near it can also make a
shape at the edge read higher than the whole value.

| Level    | Matches                                                                    |
| -------- | -------------------------------------------------------------------------- |
| `high`   | A credential, payment card number, US Social Security number or stated PIN |
| `medium` | An email address, a phone number or an IBAN                                |
| `low`    | Set only by a caller                                                       |

The `high` shapes:

- Credential: a prefixed API key, an access key id, a private-key block, a JWT, or a
  `password=` / `api_key:` assignment of an 8+ character token.
- Card number: one ungrouped group of 15 (Amex) or 16 digits, or, in a run of digit
  groups joined by single spaces or dashes, consecutive groups in a printed card grouping
  (4-4-4-4, 4-4-4-4-3, 4-6-5, 4-6-4) with at most three short groups around it, at most
  two of them after it. A card pasted with its expiry and CVV or after a date still counts;
  two phone numbers side by side, a table of eight or more numbers, a 19-digit hash and a
  13-digit phone number without its `+` do not. It has a card network's leading digits and
  length (Visa 4 at 16 or 19; Mastercard 51-55 and 2221-2720 at 16; Amex 34 and 37 at 15;
  Diners 300-305, 3095, 36, 38 and 39 at 14; JCB 3528-3589 and Discover/UnionPay 6011, 62,
  644-649 and 65 at 16 or 19) and passes the Luhn check. A 15-digit IMEI passes Luhn by
  design; the only 15-digit network is Amex (34, 37), so an IMEI with any other leading
  digits is not a card. Groups joined by two spaces or by dots
  (`4111  1111  1111  1111`, `4111.1111.1111.1111`) are not read.
- Social Security number: `ddd-dd-dddd` outside the never-issued ranges (area 000, 666,
  9xx; group 00; serial 0000).
- Stated PIN: one of the labels `pin`, `pin code`, `pin number`, `passcode` /
  `pass code`, `cvv`, `cvc`, `cvv2`, `cvc2`, `cvv code`, `cvv number`, `cvc code`,
  `cvc number` and `security code` (`_` or a space inside a two-word label, after any
  prefix that ends in something other than a letter or digit: `BADGE_PIN`, `CARD_CVV`),
  followed by its value after `is`, `was`, `:` or `=` (`PIN is 4471`, `cvv: 123`), with an
  optional `for` and up to three words before it (`PIN for the front door is 4471`). Every
  label but a bare `pin`, which is also a verb and a connector pin (`pin 115`, `pin #115`),
  also takes the value directly (`CVV 123`), unless `of` follows it
  (`passcode 100 of the batch`). `PIN number`, passcode, CVV/CVC and security code take
  3-8 digits; `PIN` and `PIN code` take 3-5, since `PIN: 560001` and `PIN code 560001` are
  Indian postal codes, so a 6-digit PIN counts when stated as a `PIN number`. A connector
  pin written as an assignment or with `number` (`GPIO pin: 115`, `GPIO pin number 115`)
  reads as a PIN, the price of reading `PIN: 4471` and `PIN number 4471` as one. The value
  must end at its number: a version, a date or a run-on word (`pin is 2024.1`,
  `pin is 2024/01/15`, `pin is 1234abc`) is not a PIN.

An IBAN counts when its country code is in the ISO 13616 registry, its length is that
country's and it passes the mod-97 check. The card check skips an IBAN's digits, whose
printed groups can read as a card number that passes Luhn (`DE24 4005 0150 0000 0005 00`),
so an IBAN is `medium`. A question naming an IBAN or a bank account (number) counts as
contact intent, so ranking does not demote the row that answers it.

A JSON value is read scalar by scalar (`detector_text`). A key whose last one or two words
name a PIN-like secret (three for `social_security_number`) states its digits under that
label, so the free-text rules above decide the length. A label's words may also be written
as one word (`pincode`, `cvv2`, `PINcode`). `pin`, `pin_code` and `pincode` read as
`pin is <value>` (3-5 digits), `pin_number` as `pin number is <value>`, and `passcode`,
`cvv`, `cvc` and `security_code` (with, for example, `pass_code`, `cvv_2`, `cvc2`,
`cvv_code` and `cvc_number`) as `<label> is <value>` (3-8 digits). An `ssn`, `ssn_number`,
`ssn_no` or `social_security_number` key states an SSN with its dashes optional. A card
number is found under any key. So `{"pin": "4471"}`, `{"pin_code": "4471"}`,
`{"badge_pin": "4471"}` and `{"ssn": "123456789"}` are `high`, and `{"pin": "560001"}`,
`{"pincode": "560001"}` (a postal code), `{"pin_count": 4}` and `{"pin": "A1"}` are not. A
connector pin in a config (`{"pin": 115}`) reads as a PIN, as `GPIO pin: 115` does. A key
whose last one or two words are an assignment word (`password`, `db_password`,
`dbPassword`, `client_secret`; a bare `pwd` key in a JSON value is a working directory and
not one, while `PWD=...` in free text still reads as an assignment) states its string value
as `password: <value>` when the value is one token of 8+ characters holding a letter and a
digit and is not a reference (`env:NAME`, `vault:PATH`, `secret:NAME`, `ref:NAME`, an
all-caps `$NAME`, `${NAME}`, a value that opens with `/`, a segment, then `/`, such as
`/etc/key1`, or one opening `~/`, `./` or `../`; a base64 secret of that shape reads as a
path and is missed). A URL is never a reference, since a webhook or a presigned URL is the
secret itself, so a URL that only names where a secret lives reads `high`, as does an ARN
that names one (its `secret:` part reads as an assignment). A relative path without one of
those prefixes (`src/app1`) still reads as a secret. A quote, comma or semicolon in the
value does not cut it short. So `{"db": {"password": "hunter2xyz"}}` and
`{"password": "admin:Passw0rd"}` are `high`, and `{"password": "required"}`,
`{"password": "********"}`, `{"api_key": "YOUR_API_KEY"}` and
`{"api_key": "env:OPENAI_API_KEY"}` are not. Any other key labels nothing. `reads_high`
reads the same pairs in raw JSON text, such as a chunk of an object value, when the value
is one quoted token or digits and dashes. The sweep's prefilter is a superset of this key
rule, not a copy: it selects a key that ends in a label or a credential word, so it may
select a few non-secret rows (`spin`, `unpin`, `ATMPIN`, `{"password": "required"}`), which
the detector, comparing whole key words, leaves unlabelled; each costs a re-check on the
sweep's passes within its window. The sweep reads the bytes its writer stored in `value`,
where a dotted key such as `{"security.code": "5512"}` keeps its words, and also the object
in `value_json`, which an import may fill with more than `value` holds.

A caller-supplied level wins for the stored label. Detection is
`LOOM_MEMORY_SENSITIVITY_AUTODETECT`.

The readers that send a value to a model still check the value itself
(`value_reads_high`): consolidation, the profile fold, the structured profile, the existing
memories an extraction prompt shows, `observe_extract` and the entity extractor leave out a
value that reads as `high` even when its writer labelled it `low` or left it unset. The
curator's [model step](curator.md#the-model-step) does the same with the cut text of a
pending proposal, the part it would send (`reads_high`). Its
[question walk](curator.md#a-report-as-a-question) sends neither the embedder nor a
model a missing-knowledge report whose whole text reads as `high`, and its
[draft step](curator.md#the-draft-step) sends no passage that reads as `high` and keeps
no drafted answer that reads as `medium` or `high`. This fails closed by design.

A `high` row is never embedded (`is_embedded` in `server/memory/domain/memory_types.py`), so
no search leg returns it. The other reads that could serve its value follow three rules:

- Left out: the `anchor_first` and `recent_first` tiers, `memory.related`'s excerpts,
  `memory.aggregate` (no group key or filter match on a `high` value), `profile.render` and
  the `memory.stack`, context pack and MCP primer built from it, `memory.ask`'s bridge hop
  and stale-fact masks, `conflicts.propose_revision`, `namespace.validate`'s checks that
  quote a value, a search's duplicate substitution (a `high` canonical is not seated in its
  duplicate's place), the profile fold and the structured profile, the entity graph (a row
  written as `high` projects only the entities its writer declared, and the entity
  extractor never sends it to its model, nor an unlabelled value that reads as `high`; for a fact
  `memory.set_from_messages` extracts, the declared entities are the extraction model's,
  read from the same turn), the entities of a `high` row in `memory.list`, `memory.related`
  and the graph walk's recency seeds, the candidates `procedure.match` reads, the bodies
  `procedure.list` summarises and the bodies `bodies: "unit"` reads from `loom.memory` (each
  read leaves `high` rows out before it picks a row, so another identity's `high` row of a
  key never hides the plain one; a shared row's copy, which holds no label, is checked by
  its text, below), the existing memories an extraction prompt shows the LLM (labelled
  `high` or reading as `high`), the observations `observe_extract` sends its model (labelled
  `high` or reading as `high`: capture writes them unlabelled), the entities a period
  digest copies from its sources and `namespace.taxonomy` counts, and a session digest's key
  facts that read as `high` (left out when the digest is written, listed by
  `memory.digests` and sent to the outcome judge, so a digest an earlier build wrote is
  covered too) and a run's goal and final response (left out of the outcome judge's prompt
  when one reads as `high`). A period row an earlier build wrote keeps its `high` sources'
  entities until it is written again:
  `loom period-digest --org <org> --namespace <ns> --rewrite --apply`
  does that (one model call per period, at most `--max-identities` identities and
  `--max-periods` periods each per run). A row the sensitivity sweep labels `high` after the
  extractor ran (one written unlabelled, or arriving that way through `memory.copy_to` or an
  import) keeps the entities mined from its value on the row, not served by those reads. A
  row re-set as `high` through `memory.set` carries only its declared entities. Either way
  the row keeps the graph edges of the entities on it and no other: those an earlier
  version's text gave the graph end. The edges it keeps are walked by `facts.traverse` and
  `facts.path`, as by `memory.backlinks` (which names a `high` key's shared entities and
  neighbours from them), `namespace.summary`'s top entities, `memory.outline`,
  `namespace.taxonomy`'s communities, the graph export and search's graph mode and
  expansion.
- Listed without the value: `memory.list` (no value or hash, `value_truncated: true`, and
  `contains` does not search it), `conflicts.list`, `memory.proposals`, and the preview of a
  `memory.move` dry run.
- Read by key and audited: `memory.get`, `memory.get_by_id`, `memory.bulk_get`,
  `memory.history` (one row per version it serves of a row with any `high` version, since
  the version before a sweep labelled the row holds the same value unlabelled; a redacted
  version, which served no value, is not) and `memory.evidence` each write a
  `memory.sensitive_read` row. The admin dumps `namespace.snapshot` and `erasure.export`
  carry `high` rows on purpose and write one per row. `loom instance export` is an
  operator's dump, like `dev/backup_loom.py`: it reads the deployment's stores with its
  own credentials, carries `high` rows into its owner-only bundle, and writes none. The
  same export over the API (`instance.export`) answers only a token that wields
  `platform_admin` ([above](#who-wields-platform_admin)), on a deployment with auth on; it stores the
  bundle in ClickHouse for its retention, which only `instance.bundle.get_part` serves,
  and writes one `instance.export` audit row for the whole bundle and one
  `instance.bundle.get_part` row, by transfer and part, for each part read. A bundle's
  bytes stay out of every diagnostic and the replay cache. An erasure in any of its orgs
  drops it whole. A conversation row has no label, so `erasure.export` labels `high` a
  turn or thread whose text reads as high and audits it the same way. `memory.copy_to`
  and `memory.cross_promote` read a `high` row by key and copy it to another namespace
  with its label; each writes its own audit row (both are `audit=True` ops), which
  records the copy.
  `memory.get` (with or without `as_of`), `memory.get_by_id` and `memory.bulk_get` never
  serve a `high` row past its retention window; `memory.history` and `memory.evidence` still
  do until the sweep. `memory.bulk_get`, like `memory.list`, serves any other row past
  `expires_at` until the expiry sweep.
  A refusal writes no audit row, so the 409 `PRECONDITION_FAILED` of a write that carries
  `if_match_sha256` (`memory.set`, `memory.update`, `memory.update_by_id`, `memory.amend`,
  `memory.move`, `memory.apply_everywhere`), of `memory.verify` and of `stewardship.review`
  carries no hash of a `high` row: `detail.current_sha256` is empty, and the hash comes
  from a read by key.

Raw evidence has no caller to label it, so the text decides (`reads_high`, whatever
`LOOM_MEMORY_SENSITIVITY_AUTODETECT` says). A passage whose text reads as high (any
high shape: a credential, card number, SSN or stated PIN) is stored as written with no
vector, and its text is never sent to the embedder. Every read that ranks passages reads
only those with a vector (`embedding_dim > 0`), so no search leg returns it.

- Chunk writers: a verbatim chunk in `loom.memory_chunks` (a conversation chunk
  `memory.set_from_messages` writes, a chunk of a long `memory.set` value, a chunk
  `memory.import_evidence` writes) is held this way. Chunks overlap and can be cut
  through a key, and a chunk that holds only a key's head or tail does not read as one
  on its own. The conversation and long-value writers check the chunked text once, plus
  one chunk past its end for a key that crosses it, in a worker thread, and also hold
  every chunk whose character range overlaps a high shape, and every chunk whose own
  text reads as high (a chunk can start inside a word, where a pattern's word boundary
  falls). A private-key block reads as high from its header to its closing line
  (without one, through the base64 characters, line breaks and `Proc-Type:` /
  `DEK-Info:` lines after the header, so prose ends it), so every chunk its body covers
  is held, though a body line does not read as a key alone. A chunk of a long
  `memory.set` value is held by the value's text, as a conversation chunk is, whatever
  its row's label; a `low` row stays findable through its own embedding.
  `memory.import_evidence` applies the same rule to each session's text rebuilt from its
  imported chunks: the chunks in `chunk_index` order, each one's overlap with the chunk
  before it dropped (a repeat of at least 50 characters; chunks with no overlap are
  joined whole), and a gap in `chunk_index` starts a new text. Imported chunks have no
  minimum length, so a key can run through a whole chunk; every chunk a key in the
  rebuilt text touches is held, and a private-key block with no closing line holds every
  chunk its body lines cover. A session written by two calls can hold two texts at one
  index, which leaves no single text to rebuild, so each chunk of such a session is held
  when its own text reads as high, or when it and a chunk at the next index that
  it overlaps (a repeat of at least 50 characters) make a text where a key touches it;
  two chunks with no overlap are not joined. The check reads one call's chunks only (at
  most 256), so a key cut at the boundary between the last chunk of one call and the
  first chunk of the next reads as high in neither, and both chunks are
  embedded. `loom import-okf` sends each session's chunks whole in one call, so only a
  session of more than 256 chunks can still hit this gap. `memory.get` on a `chunk:` key
  leaves out a neighbour with no vector, as it leaves out one that reads as high, and
  audits a key read of either.
- Digests and turns: a session digest whose text reads as high is written without
  a vector. A `conversation.append` turn that reads as high is stored as written in
  `loom.conversations` and gets no row in `loom.conversation_embeddings`, which keeps it
  out of vector search. `conversation.save_message` answers
  `reason: "high_sensitivity"` for such a turn, so the saved search never indexes it.
- Compaction: `conversation.compact` leaves such a turn out of its window: it stays live
  and is never sent to the summarizer. A summary that reads as high anyway is
  refused (`reason: "summary-high-sensitivity"`) and tombstones nothing; the window
  stays the same while its turns are live, so a retry most likely gets the same refusal.
- Provider rebuild: a chunk, digest or turn embedding whose text reads as high is
  staged without a vector, which covers one an earlier build embedded. A memory chunk stored
  without a vector whose own text is plain is read with the run of its session's live chunks
  around it: outward while a chunk has no vector, plus the first chunk with one on each
  side, within the most chunks one write call stores. It stays without a vector when a key
  in that joined text touches it. A writer holds every chunk a key covers, so the held
  chunks are contiguous and the key's header is inside the run: a chunk its writer held as
  part of a cut key stays held whichever page its neighbours land on, however many chunks
  the key spans. Any other row stored without a vector (a failed embed, or a row an earlier
  rebuild staged while its org's model calls were off) is embedded. Verification reads the
  text of every row left empty whose source held a vector and accepts those that read as
  high.
- `loom reembed` re-embeds only rows that have a vector, and keeps a conversation turn
  that reads as high on its old model, which search does not read, until
  `--delete-old` removes it (a memory row's vector follows its sensitivity label).
  `loom reembed --in-database` runs the embedding inside ClickHouse and cannot check the
  text, so it re-embeds such a turn too.

Chunks, digests and turn embeddings that an earlier build embedded keep their vector, so
the reads that serve passages check their text too. That check reads each passage's own
text, so a chunk an earlier build embedded that holds only the head or tail of a key cut
at a chunk boundary does not read as high and stays searchable until it is
rewritten:

- Left out: `memory.search`'s `chunk` and `summary` hits (and so what `memory.ask` hands
  its model and the context pack built from search), the chunks `memory.ask` injects for
  an identifier or a session date, the raw turns `memory.ask`'s literal completion,
  deep-evidence pass and when-evidence pass add to its prompt (literal completion still
  counts such a turn as a statement), the neighbours `memory.get` stitches around a `chunk:`
  key, and the hits of `conversation.search` and `conversation.search_saved_messages`
  (both rankings, each turn checked whole before its excerpt is cut). The `memory.ask`
  lookups and the session search ask for two spare rows, so up to two held-back passages
  do not leave a page short; the chunk leg already over-fetches. The summary leg asks for none, since a spare
  row costs a granule of vectors on every search: a held-back digest leaves it one hit
  short.
- Listed without the text: `conversation.list_saved_messages` shows an empty
  `content_excerpt` for a saved message that reads as high (one an earlier build
  saved), and `conversation.threads` shows an empty `last_content_excerpt` for a thread
  whose last turn reads as high, and an empty `title` for a title that reads as
  high. Both listings check the excerpt they show and 1,024 characters past it, so a key
  that crosses the cut is caught. `memory.digests` shows an empty `summary_text`, and
  `memory.outline` an empty `headline`, for a session digest whose text reads as high
  (one an earlier build wrote), and `memory.digests` leaves out key facts that read as
  high. The conversation titler never sends a turn that reads as high to its model and
  never stores a title that reads as high: it marks the thread `title_refused` in its
  metadata instead, as it does a thread whose first eight user and assistant turns all
  read as high, and later passes skip it. A thread with fewer such turns stays unmarked,
  so a plain turn that arrives later gets it titled. New `metadata` from
  `conversation.update` or `conversation.create` replaces the mark, and the titler then
  asks its model once more and marks the thread again.
- Read by key and audited: `memory.get` on the `chunk:` key of a chunk that reads as high
  serves it and writes a `memory.sensitive_read` row.
- `memory.export_evidence` leaves out the chunks and digests linked to a key with any `high`
  version, those whose text reads as high and chunks stored without a vector (which
  includes a chunk holding only part of a key), unless asked with `include_high` (each one
  it then releases is audited). `bodies: "source"` leaves out a passage whose text
  reads as high.

Other raw text is served to readers of the namespace, or sent to a model, as it is: a
caller-labelled `high` value that shares a chunk with a plain row (a chunk is held back by
its own text, not by the rows it holds), a shared row's clip (the excerpt of its value
that `memory.promote` wrote, served in every `bodies` mode but `none` and cut further under
`excerpt` unless it is typed `decision`, and kept by a copy that reads as high),
a shared row's copy that `bodies: "unit"`, and `"source"` where no linked passage is
served, serve whole when its source row is labelled `high` or deleted with `memory.delete`
after the promotion and the copy's text holds no high shape (a copy holds no label of its
own and stays promoted until an admin demotes it or an erasure of its source's user or
namespace tombstones it; only a definition is withheld on its source's label or
deletion), the digest lines of the runs manifest, what the
session-summary draft (the conversation turns), the period-digest draft and the outcome
judge (session digest text) send their model,
`memory.recall`'s raw turns, a title a caller set with `conversation.create` or
`conversation.update` as `conversation.get` serves it, and a thread's own turns as
`conversation.get` and `conversation.list` serve them. Those two read one thread by its id
under the caller's read scope, as the thread's participants read their transcript, so they
serve each turn as written. Raw text is stored as written, and erasure removes the chunk,
digest, message and embedding rows whole.

Search demotes labelled rows on questions that did not ask for a contact detail or a bank
account (`LOOM_MEMORY_SEARCH_SENSITIVITY_DEMOTE`).

The detector runs on `memory.set`, `memory.bulk_set`, `memory.update` and extraction when
`LOOM_MEMORY_SENSITIVITY_AUTODETECT` is on, and reads the decoded value (`detector_text`): each
key and scalar of the stored JSON on its own line, so a token after a newline, or a quoted
password, keeps the word boundary it matches on, and a secret held in a key is seen. Lines
are joined by a separator no pattern crosses, so two scalars never read as one: a config
object (`{"password": "required"}`, a form label `Password:` before the next key, a list of
numbers) reads as the stored JSON always did. Text that has no level of its own, or carries
one a later sweep may not have set yet, is checked whatever the setting (`reads_high`, which
also reads text holding JSON, such as a chunk of an object value, with its string escapes
undone): `memory.export_evidence` (chunks, and digests with their key facts decoded),
`bodies: "source"`, the shared copy in `loom.shared` that `bodies: "unit"`, and `"source"`
where no linked passage is served, serve whole (also read decoded, as a stored value is,
since each reading sees a shape the other misses; a copy that reads as high keeps its clip,
which no check reads), the observations `observe_extract` sends its model, the entity
extractor's input, the existing memories an extraction prompt shows, the rows
`memory.consolidate`, the profile fold and the structured profile send their models, and a
session digest's key facts when written, listed by `memory.digests` or read by the outcome
judge, a run's goal and final response when the outcome judge reads them, and the chunks,
digests and turns above when written and when served. The
`sensitivity_sweep` worker (on, daily) labels the rows from paths that skip the detector:
a new version per row and, for `high`, tombstoned embedding rows and entity vectors. Until
the sweep labels it, an unlabelled row that holds a high shape (a credential, card
number, SSN or stated PIN) is embedded like any other, so search serves it, and
`memory.ask` can send it to its model; the conflict resolver reads every row and peer for a high shape before its prompt and sends none that holds one.
The worker reads only the trailing window and the shapes in
`LOOM_SENSITIVITY_SWEEP_SHAPES` (`credential` and `email` by default); the historical
backlog and the shapes the worker leaves out (by default IBAN-only rows, shape `other`,
and phone-shaped rows) are cleared by the operator's `loom sensitivity-sweep --apply`,
which pages through its whole scope until `--limit` candidates are found, in pages of at
least `LOOM_SENSITIVITY_SWEEP_MAX_ROWS_PER_PASS` keys. The sweep reads unlabelled rows
only: a row already labelled `medium` that also holds a `high` shape stays `medium` until
it is set again with `sensitivity: "high"`.

A worker pass is bounded:

- It reads its window in the table's sort key order, in pages of
  `LOOM_SENSITIVITY_SWEEP_MAX_ROWS_PER_PASS` keys, until that many candidates are found,
  `LOOM_SENSITIVITY_SWEEP_PAGES_PER_PASS` pages are read, or half the pass deadline (450 s
  at the default daily interval) has passed. A pass cut by that time applies what it found,
  stores its cursor and reports `truncated`, so the next pass starts where it stopped even
  when the pages cost more than the deadline allows.
- It starts at the agent the pass before stopped in. When it reaches the window's last row
  with pages left, it goes on from the first key up to where it started, so the rows that
  sort before its cursor are read in the same pass rather than left to age out of the
  window. A full page of current unlabelled rows inside one agent that gives nothing to
  label moves the pass past that agent, so one pass crosses up to its page cap of agents
  whose selected rows the detector leaves unlabelled. A page with a key whose only
  matching version is an older one (a row the sweep labelled, or deleted, before the parts
  merge) gets no current row for that key and does not count. Once the pass has read
  every other key with pages left, it reads the rest of each agent it moved past. The
  cursor names no key inside an agent, so each pass reads the same pages of that agent:
  a row behind more than `LOOM_SENSITIVITY_SWEEP_PAGES_PER_PASS` x
  `LOOM_SENSITIVITY_SWEEP_MAX_ROWS_PER_PASS` selected-but-unlabelled keys of its own agent
  is not reached by the worker until those keys leave the window. `loom sensitivity-sweep
--apply` reaches it.
- A pass that labelled rows, or left a candidate in the agent it stopped in because its
  head was gone or had moved since the scan, leaves its cursor at that agent, so the next
  pass reads it again and the newer head with it. Under Postgres a head whose delivery is
  parked reads as moved until the delivery is retried (`parked_deliveries`). A pass that
  labelled nothing leaves its cursor past that agent when its candidates in that agent all
  failed to apply, or when it found none and its last page had a key with no current row
  in that agent, the case of older versions waiting for a merge. So a row that fails every
  time, or a run of such versions, is read again when the sweep comes back round to it. A
  key with no current row in an earlier agent on that page sorts before the cursor, so it
  does not move the cursor past the agent it stopped in. A pass whose last page was an
  ordinary one, even one that crossed into the next agent, leaves its cursor at the agent
  it stopped in, and failures in an earlier agent leave the cursor where the pass
  stopped. A cursor that names an agent too long for its 512 characters, at or past it,
  is past its namespace (or org) instead, so that agent's remaining rows wait until the
  sweep comes back round. The cursor, in `loom.worker_status`, holds the org, namespace
  and agent only, so it names no user or memory key that would outlive an erasure.
- Its ClickHouse filter selects only the shapes in `LOOM_SENSITIVITY_SWEEP_SHAPES`
  (`credential` and `email` by default; every high shape, a card number, SSN or stated PIN
  included, counts as `credential`), and within them only what the detector can label: a
  card is a lone 15- or 16-digit group or a printed grouping with a network's leading
  digit, a credential word is an assignment (`password=` and eight characters of a value),
  and `PIN` or `PIN code` takes a 3-5 digit value. So epoch timestamps, 19-digit ids,
  prose that names a credential word (`I forgot my password`) and postal codes
  (`PIN: 560001`) are not selected.

A redaction (`memory.redact`) scrubs the version it names, that key's derived rows, and
every version of the user's profiles whose trace names the memory: the structured profile
and the free-text fold's `consolidated_profile` name the memories they read in their trace
(`profile.fold:<label>:<memory ids>`), and each version whose trace names the redacted
memory is scrubbed with its key's derived rows, the live one included. The trace names the
memory and not its version, so a profile built from another version of it is scrubbed too.
The named version and every profile version reached are scrubbed in one statement per
version table, so the redaction issues two mutations however many profile versions name the
memory, and a third when a shared copy promoted from the key holds the text. The cached
answers and ask precedents whose window held a scrubbed profile key or a shared copy's key
are deleted with those of the memory's own key. A window records bare keys, and every user's
profile has the same key, so this reach is org-wide: one redaction clears every cached
answer and precedent in the org that rendered any user's profile, in every namespace, and
each profile key reached adds one deletion per table. A profile version whose trace names no
memory ids (`profile.fold:<label>` alone, as a build that does not record its sources writes
it, including an older build during a rolling upgrade) is not reached and keeps the text
until the user is erased. A lock on a profile key reached refuses the redaction before
anything is scrubbed, as a lock on the memory's own key does. A scrubbed live profile is
left out of `profile.render`, `profile.structured` and profile search, and so of every pack
and primer, until the worker rebuilds it from the user's current facts; the fold rebuilds
`consolidated_profile` only on its own schedule, and never for a user below its minimum
memory count or in a namespace that has turned the fold off.

A structured profile is served only from a row written as `worker:structured-profile`, an
actor kind no token maps to, so a caller cannot forge one
([memory invariants](memory-architecture.md#invariants)).

A document a registered document source's sync wrote carries the actor
`worker:knowledge-source-sync` and the class `imported`. No token maps to that actor
kind, so no request can write a document that reads as synced from a source: a source's
documents are those tagged `source:<name>` with that actor, and only the sync worker
writes, rewrites or retires them. The worker opens a source's credential only for its
own turn; a credential that does not open stops the turn with `credential_invalid` and
nothing is fetched without it. It retires a document only when a complete full listing
no longer has the file and a lookup of that file reports it gone, trashed or out of
every folder of the source (for a tracker project's documents: a list read whole, every
project on every page, and a lookup reporting the document not found, trashed, archived
or in none of the source's projects), when the document sits at an address that is no
longer its file's, or when a namespace admin asked (`knowledge.source.remove` with
`delete_documents`); never on a fetch error or a recording its meeting store stopped
listing, and never touches a live document another
writer or source holds ([document sources](../features/knowledge.md#syncing-a-source)).
Any holder of a writer grant on the namespace may still `knowledge.delete` a synced
document, as any other; while its item is still in the source, a later turn writes it
again (a folder's next full listing, a project's next turn). A meeting store's token goes only to that
store's own hosts, a transcript download's link included
([recordings](../features/knowledge.md#a-recording-source)).

## Audit log

`emit` in `server/observability/audit.py` writes `loom.audit_log` rows. `row_hash` is
SHA-256 over the canonical JSON of timestamp, event type, org, namespace, actor, subject
and request id. Every memory write leaves a hash-only row; ops that declare `audit=True`
leave one per successful call. An op whose input carries a credential (a tracker source's
password, a repository's access token) declares an `audit_subject` that leaves it out, since
the audit log outlives the source, the repository and every erasure.

The `audit_verifier` worker recomputes the hash of every row once its window has
closed, oldest window first under a durable watermark, and seals closed windows into
`loom.audit_checkpoints`, chained by `prev_checkpoint_hash`, so a deleted row shows as a
short recount. The chain is over windows because per-row chains fork under concurrent
writers. An audit insert that fails is logged and fails only the two ops that depend on
their record (a `memory.restore` that undoes a retirement, and `namespace.restore`;
[audit limits](../features/observability/audit.md#limits-and-failure-modes)).
Settings, the verifier's reports and offline verification are in
[audit](../features/observability/audit.md).

## Erasure

`erasure.request` runs a checkpointed saga over every table that can hold a user's or a
namespace's content, including federated backends (Langfuse and ClickStack;
`server/erasure/app/backends.py`) that fail closed. It ends in a residue census; any live row
in scope fails the saga. The saga, the census registry and the rule for new tables are in
[memory architecture](memory-architecture.md#erasure-saga); the caller's view is in
[retention and erasure](../features/memory/retention-and-erasure.md). Erasure and audit
hashing are engineering primitives, not a compliance guarantee.

The [analytics export](../operations/analytics-export.md) copies rows to a store erasure
does not reach (an S3 bucket a warehouse loads), as `loom export-okf --out` does with a
namespace's memory ([copying a namespace](../operations/okf-sync.md)). It is therefore an
allowlist of aggregate and registry columns with no memory content and no stored person
identifier: users and sessions leave as distinct counts only, and
`tests/integration/test_analytics_export_live_ch.py` pins each entity's exact column list.
Org, namespace and agent names always leave as a keyed reference SipHash-2-4-128, because a
personal namespace carries its owner's email and self-signup a username. The hash is a
pseudonym the key's holder can recompute, one string has one hash in every org and column,
and erasure in Loom does not reach rows already exported. The key (32 characters or more) is
in a Secret only the export's pod reads; ClickHouse's query and debug logs record it as a
bound parameter, on Loom's server and on any warehouse server that joins with it. The
bucket's write role is bound to the export's own Kubernetes ServiceAccount, not to the web
pods, and the upload never replaces an object.

[Adoption telemetry](../features/observability/telemetry.md#self-hosted-adoption)
is enabled by default and reads 12-hour windows from the ordinary request ledger.
It sends deployment-wide counts and a reporting UUID derived from the storage
authority's deployment ID to the Loom HTTPS collector. Reports include eligible
namespace contact domains, which can come from self-reported addresses. The public
directory uses aggregate activity for those domains from snapshots sent every five
minutes and from completed daily reports.
Set `LOOM_ADOPTION_TELEMETRY_ENABLED=false` to stop all adoption reporting. The
collector is outside Loom's erasure boundary. Verified company attribution uses
a separate warehouse enrollment record.

## The SQL surface

The [SQL surface](../reference/sql-surface.md) lets an org's own SQL user read a
tenant's memories, history, conversations, request ledger and runs through six versioned
views. It is the one place a principal outside Loom's request path reads Loom's tables, so
its isolation lives in ClickHouse:

- A grant names its views: `loom sql-access grant --views` gives the user `SELECT` on
  exactly the views named, with ClickHouse's own grant on each view, over the namespaces
  of its scope rows. A grant of the runs view alone on a member's personal namespace serves
  that namespace's run rows and no memory or conversation stored there. The runs view
  carries a run's identity, status, times and grade and the number of memory keys it
  reported: no goal, request, response, metadata, memory key or grade reason. The command
  takes away the views a user is not to read before it writes the scope rows, grants last,
  reads an existing user's views back and takes away any that another grant gave
  meanwhile, so a step that fails leaves fewer views or a narrower scope than the command
  named, never a view or a namespace it did not name. Two grants of one user at once are
  the exception: each writes the scope rows from the scope it read, so both sets of
  namespaces can stay granted until the next `grant`. A
  grant that names no view gives a new user the five views
  other than the runs view and leaves an existing user's views as they are; it refuses a
  user whose views it cannot read.
- The user holds `SELECT` on those views and nothing else, under a `readonly = 1` profile:
  a statement changes no setting but four that leave a view's rows as they are, since an
  overflow mode or a table filter could cut a view's own filter short. The profile holds
  the deleted mask, the query and condition caches off, the `FINAL` modes, every overflow
  mode `throw` and predicate push-down off, and the
  `insights.query` ceilings except its result caps. Each view is `SQL SECURITY DEFINER`,
  so the user never needs, and never has, a grant on a base table.
- A caller's filter runs on what a view returns, never on the rows it leaves out: a
  filter that raises an error on a value (`toUInt64(memory_key)`) would otherwise quote
  another tenant's. ClickHouse plans a `SQL SECURITY DEFINER` view sealed, and the profile
  holds `query_plan_filter_push_down` and `enable_optimize_predicate_expression` off.
- Each view admits a row only when `loom.sql_access` grants its `(org, namespace)` to
  `currentUser()`, which ClickHouse sets from the login and a statement cannot change. A
  user without a granted row, Loom's own users included, reads nothing: the views fail
  closed.
- A namespace classified restricted in `loom.namespaces` or `loom.code_repos` is in no
  view, whatever the grant: every admitted read of one writes an audit row, which a view
  cannot. The code repo configuration is outside ClickHouse, so `loom sql-access` checks
  it instead: it refuses a grant naming one or a wildcard reaching one, and `list` names a
  grant that a later configuration makes reach one.
- The views apply the listing rules of [Sensitivity](#sensitivity) in SQL: a `high`
  row's value and hash, a redacted value and every value of a key that was ever `high` are
  NULL, rejected and deleted rows are absent. A conversation turn has no label and is
  served as written, as `conversation.get` serves it. The memory and conversation views
  read the tables erasure deletes from, which the
  [residue census](memory-architecture.md#erasure-saga) counts; the ledger views keep
  their rows with the erased user's identity scrubbed.

Why a scope table and not one row policy per user: ClickHouse ORs a table's permissive
policies, so a policy per user on every view needs one more policy `TO ALL EXCEPT` every
surface user, rewritten at each grant, and a missed rewrite widens a view for every
other user. The scope table is one row per grant behind one fixed filter in each view,
and a grant or a revocation is an insert. `insights.query` keeps its signed policies:
there the scope comes from the caller's token on each statement, not from the login.

## Outbound webhooks

Task inbox webhooks and memory webhooks share one sender (`server/core/webhooks.py`).

- **No value leaves.** A memory webhook event carries the event type, ids, the memory key,
  the version, the identity tuple, the actor, the request id and a timestamp, never a
  value, tags or evidence (`server/memory/domain/webhook_events.py`); a task notice
  carries ids and kinds, never task text. The receiver reads the value with its own
  token, so authorization of the content stays at read time. The key is sent to every
  registered receiver, including one whose token may not read the row, so writers keep
  secrets and facts out of keys.
- **Signed.** HMAC-SHA256 over `"{id}.{timestamp}.{body}"` in the Standard Webhooks
  headers; the timestamp lets a receiver refuse a replay. The secret is an environment
  variable a registration names, never stored; only a name under the registering org's
  own prefix (`webhook_secret_ref_ok`) is read, so no tenant can have Loom sign with
  another's secret. The secret is the org's by design, not one webhook's: two webhooks
  of the org that name it sign alike, so a receiver checks `org` and `namespace` in the
  signed body.
- **No request forgery inward.** Each delivery resolves the host, refuses loopback,
  private, link-local and multicast addresses (`server/core/hosts.py`), connects to the
  address it vetted and follows no redirect. A host a caller names is looked up on the
  event loop (A then AAAA, from `/etc/resolv.conf`, read again when it changes; not
  `/etc/hosts` or nsswitch, and no search domains), so a deadline ends the lookup and
  nothing of it outlives the call; a host an operator allowlisted is looked up by the
  system resolver. Memory webhooks also refuse plain `http`
  and refuse an inward URL at registration; `LOOM_MEMORY_WEBHOOK_ALLOW_HTTP` and
  `LOOM_MEMORY_WEBHOOK_PRIVATE_HOSTS` are the operator's exceptions. A refusal does not
  name the address, a URL with a user name or password is refused, and logs name the
  host only.
- **A namespace's classifier is held to the same rule.** Off the inference gateway, a
  `classify_endpoint` must be https (`namespace.register` refuses another with 422), and
  `memory.set(classify=true)` posts only to the public address its host was vetted to,
  with no redirect and no gateway identity headers. On every path, `namespace.register`
  also refuses a URL with a user name or password, a control or whitespace character, a
  host httpx and `urlsplit` read apart, or a host that is not a bare name or address
  literal (a zone id, a percent-encoded name). A URL at a listed gateway host is held to
  the gateway's rule, https at the default port, also while the gateway is not required:
  another port of that host is inward reach. A host `LOOM_MEMORY_CLASSIFY_PRIVATE_HOSTS`
  names is the operator's exception, reachable on any port and path, so it lists only a
  host that serves nothing else. A failed call is reported in `degraded` by its kind
  alone, so the write's answer cannot map which addresses and ports answer. Its name
  is looked up on the event loop, as a delivery's is, so the call's deadline ends the
  lookup: however many namespaces aim at names that never answer, nothing of their
  lookups outlives their calls, and no namespace holds a resource another one's
  classifier needs.
- **No slow receiver holds a worker.** One deadline per POST covers the name lookup, the
  connection and the status line (`LOOM_MEMORY_WEBHOOK_ACK_TIMEOUT_SECONDS` for memory
  webhooks, a fixed 10 s for task inbox notices), and the answer's body is never read.
- **No network on the request path.** A memory write leaves outbox rows; a worker sends
  them. The outbox holds keys and user ids, so erasure clears it.

## Secrets

- **Dev signing secret.** A deployment (`LOOM_DEPLOYMENT=1`) that requires auth refuses
  to start with the checked-in dev secret; only `LOOM_INSTANCE_LABEL=deploy:dev` is exempt
  (`require_real_signing_secret`). `loom doctor` and `/v1/health` flag it elsewhere
  (`dev_jwt_secret`).
- **Stored tokens.** Private-repository tokens, tracker-source passwords, document-source
  credentials (`loom.knowledge_sources.credential_enc` and `secret_enc`) and provider
  keys are encrypted at rest with a key derived from `LOOM_JWT_SECRET` and a
  per-purpose salt (`seal` and `unseal` in `server/core/secrets_at_rest.py`), as are
  the signing keys in `loom.signing_keys`. Changing the secret makes them
  undecryptable; re-enter the credentials and re-mint tokens.
- **Ledger arguments.** `loom.agent_events` stores free-text arguments as
  `sha256:<digest>/<length>`, not text (`server/observability/event_args.py`).
- **Errors.** A 500 carries only the request id, never exception text.
- **Repository.** `make lint` runs `scripts/gates/check_no_secrets.py` over tracked files.
- **TypeScript SDK credentials.** When a token provider sets an `origin` (`MachineLogin`
  always does), `Transport.providerBearer` (`sdk/typescript/src/transport.ts`) refuses its
  token for a request to another origin, before reading the token. The constructor drops an
  `Authorization` header of any letter case from `TransportOptions.headers`. `redactHeaders`
  (`sdk/typescript/src/logging.ts`) prepares every logged header value. `toJSON` shows the
  credential only as `apiKeyHint`, and the key lives in a private field that `inspect` does
  not show. These hold for `post` in the
  [transport property tests](../development/testing.md#sdk-transport-properties).

## Invariants

- Nothing below the transports reads a raw credential; handlers read `AuthInfo` from the
  request context.
- Only `HS256` and `RS256` verify; a token without `iat`, `sub`, `iss` or `aud` is
  refused.
- A process refuses every token until its revocation snapshot has loaded once.
- A spent refresh token, code or device code that comes back ends its whole session.
- A namespace is never authorized without an org.
- A row-scoped op answers as for a missing row when the caller lacks the op's role on the
  row's namespace, never a 403 that confirms the id exists (the two blacklist 403s are in
  [row-scoped operations](#row-scoped-operations)).
- A restricted namespace admits only a literal, same-org, directly granted caller, and
  denies when its classification cannot be read.
- A `high`-sensitivity value has no embedding row; a chunk, session digest or
  conversation turn whose text reads as high is written without a vector
  (`loom reembed --in-database` and a chunk restored with the vector an earlier build
  gave it excepted), and the ranked reads (`memory.search`, `memory.ask`,
  `conversation.search` and the saved search) hold back one an earlier build embedded,
  except a chunk that holds only part of a key; see Sensitivity for the reads that serve
  it as written.
- Every memory write leaves a hash-only audit row; no audit row carries a value.
- An erasure saga succeeds only when its residue census finds nothing.
- A SQL user of the SQL surface reads only the views, and only the scope rows granted to
  its own login.
- A name UTF-8 cannot encode (a lone surrogate, half of a UTF-16 pair) is refused with
  422 `VALIDATION_FAILED`: in an identity field (`org`, `namespace`, `agent`, `user_id`,
  `session_id`, `run_id`) by both transports, after the early rate charge and before
  branch resolution, validation and authorization, with `field` in the refusal naming
  it; in the scope of `erasure.request` and `erasure.export` before a saga is registered
  or a row is read; and in any parameter before its statement is sent. Text that encodes
  is served, and content that reaches no parameter is not refused.

## Source entry points

| What                        | Where                                                                                                                       |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| Token verification and mint | `server/auth/jwt.py` (`verify_token`, `mint_token`, `require_real_signing_secret`)                                          |
| Bearer parsing              | `server/auth/bearer.py` (`verify_bearer`)                                                                                   |
| Revocation                  | `server/auth/revocation.py` (`load_at_boot`, `is_revoked`)                                                                  |
| Authorization               | `server/auth/authz.py` (`check_authorized`, `row_reach`, `row_in_scope`); `server/core/grant_sql.py` (`LIVE_GRANT`)         |
| Shared gate                 | `server/transport/gates.py` (`authorize`)                                                                                   |
| Rate limiter                | `server/core/ratelimit.py` (`Limiter.check`, `op_class_for`), `server/core/ratelimit_shared.py`                             |
| Blacklist                   | `server/memory/app/blacklist_guard.py` (`enforce_on_insert`), `server/memory/app/blacklist_sweep.py`                        |
| Prompt fence                | `server/memory/domain/prompt_fence.py`                                                                                      |
| Extraction policy           | `server/memory/app/extraction_policy.py` (`effective`), `server/memory/domain/extraction_policy.py`                         |
| Sensitivity                 | `server/memory/domain/sensitivity.py`, `server/memory/app/sensitivity_sweep.py`                                             |
| Audit                       | `server/observability/audit.py`, `server/insights/domain/audit_checkpoints.py`, `server/insights/workers/audit_verifier.py` |
| Erasure                     | `server/erasure/app/saga.py`, `server/erasure/store/`, `server/erasure/workers/recovery.py`                                 |
| Outbound webhooks           | `server/core/webhooks.py`, `server/memory/app/webhooks.py`, `server/memory/workers/webhook_deliver.py`                      |
| SQL surface                 | `schemas/migrations/090_sql_surface.sql`, `server/insights/domain/sql_surface.py`, `server/insights/app/sql_access.py`      |
| Leakage gate                | `tests/integration/test_cross_principal_leakage.py`                                                                         |

## Related

- [Tokens and grants](../guides/tokens-and-grants.md): minting, claims, grants, joining.
- [Identities and namespaces](../concepts/identities-and-namespaces.md): the model.
- [Audit](../features/observability/audit.md): reading the audit log.
- [System overview](system-overview.md): where each gate runs.
