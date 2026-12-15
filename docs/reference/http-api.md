# HTTP API reference

Every Loom operation is one HTTP endpoint, `POST /v1/<operation>`, generated
from the operation registry in `server/operations/`
(`server/transport/http.py`, `build_router`). The
[Python](./python-sdk.md) and [TypeScript](./typescript-sdk.md) SDKs and the
[MCP transport](./mcp.md) wrap the same surface and run the same gates, so any
stack can reach all of Loom with HTTP and JSON. The list of operations is the
generated [operations reference](./operations.md).

Every server also serves its API reference in the browser, without a token:
`<server>/docs` (Swagger UI) and `<server>/redoc` list every operation with its request
and response schema, and `<server>/v1/api/openapi.json` is the OpenAPI document behind
them. The spec declares no authentication scheme, so the Swagger page has no token field:
its **Try it out** runs calls only on a server with auth off (the stock local stack). With
auth on, call the API with `curl`, an SDK or MCP.

## Routes

### Operations and discovery

| Method and path                                | Auth            | What it is                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| ---------------------------------------------- | --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `POST /v1/<operation>`                         | bearer          | One registry operation (`memory.set`, `memory.search`, `code.search`, `tracker.item`, …). The body is the op's input model; a 200 carries its output model.                                                                                                                                                                                                                                                                                                                          |
| `GET /v1/operations`                           | none            | Every op: `name`, `path`, `mcp_tool`, `idempotent`, `budget_p99_ms`, `shape_budgets_p99_ms`, `required_role`.                                                                                                                                                                                                                                                                                                                                                                        |
| `GET /v1/api/openapi.json`                     | none            | An OpenAPI document with the input and output JSON Schema of every op, pinned to `v1` for code generation.                                                                                                                                                                                                                                                                                                                                                                           |
| `GET /openapi.json`, `GET /docs`, `GET /redoc` | none            | The framework's own unversioned copy of the same OpenAPI document and its two browsable renderings. Pin code generation to `/v1/api/openapi.json` instead.                                                                                                                                                                                                                                                                                                                           |
| `POST /v1/ops.capabilities`                    | bearer (viewer) | The deployment's catalogue: `build_commit`, `schema_version`, `consumer_field` and, per op, `required_role`, `budget_p99_ms`, `shape_budgets_p99_ms`, `held_budget_ms`, `held_shape_budgets_ms`, `idempotent`, `audit`, `request_fields`, `response_fields`, `mcp_tier`, `toolsets`.                                                                                                                                                                                                 |
| `GET /v1/whoami`                               | bearer          | The verified token: `subject`, `org`, `namespaces`, `roles` (as minted), `wielded_roles` (the flat roles the checks count: `roles` with a `platform_admin` the token does not [wield](../architecture/security.md#who-wields-platform_admin) counted as `writer`; a token with `ns_roles` acts by those), `is_service_account`, `delegated` (the token carries a `creator` and acts within that account's live grants), `kid`, `exp`, `iat`; `{"authenticated": false}` without one. |

### Health and keys

| Method and path                            | Auth | What it is                                                                                                                                                                                                                                                                                                                                                                                                                                |
| ------------------------------------------ | ---- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /v1/health`                           | none | Liveness: 200 when ClickHouse answers, 503 when it does not; the body carries subsystem state and the problem list. `?include=workers,langfuse,events,embedding_cache,llm_cache,otel,mirrors,postgres,capacity` adds per-subsystem checks; `capacity` answers only an unscoped platform admin, and `capacity_org` with `capacity_namespace` observes one scope ([capacity observations](../architecture/cells.md#capacity-observations)). |
| `GET /v1/.well-known/jwks.json`            | none | The public keys of the keyring's RS256 signing keys; `{"keys": []}` while every key is HS256.                                                                                                                                                                                                                                                                                                                                             |
| `GET /v1/.well-known/openid-configuration` | none | The OIDC discovery document of the issuer of the identity tokens Loom signs for an inference gateway (`LOOM_INFERENCE_TOKEN_AUDIENCE`); 404 while it signs none.                                                                                                                                                                                                                                                                          |

The health body, its problem codes and how to use it as a readiness check are
in [Monitoring](../operations/monitoring.md).

`?include=events` adds `events`, the answering process's own counts: `agent_events`
(the ledger's queue depth and the rows it lost), `stream` (the same for the events
stream) and `audit`, the rows of the
[fail-open audit writes](../features/observability/audit.md#limits-and-failure-modes)
whose insert raised since the process started, as `dropped` (the total) and
`by_event_type` (a count per event type; `{}` while none raised).

### Streams and downloads

Two routes are `GET`-shaped because a browser or an event-stream client needs
a plain URL rather than a JSON body. Neither is a registry op.

| Method and path              | Auth            | What it is                                                                                                                                                                                                                                         |
| ---------------------------- | --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /v1/knowledge.download` | bearer (viewer) | `?org=&namespace=&source_uri=` (plus `inline=true` for an inline `Content-Disposition`) streams a knowledge document's original upload, or its stored text as Markdown when no original was kept; `X-Loom-Download-Source: blob\|text` says which. |
| `GET /v1/task/watch`         | bearer          | Server-sent events over the task inbox: a wake-up hint that an inbox (`inbox=`) or a task you posted (`posted_by_me=1`) moved. Reconnect with `Last-Event-ID` to resume; bounded by `max_seconds` (≤ 600).                                         |

See [Task inbox](../features/tasks-and-decisions.md) for the watch stream.

### MCP, sign-in and OAuth

| Method and path                                                                                                                 | Auth   | What it is                                                                                                                                                               |
| ------------------------------------------------------------------------------------------------------------------------------- | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `POST /mcp`, `DELETE /mcp`                                                                                                      | bearer | The MCP endpoint (JSON-RPC over streamable HTTP); see [MCP](./mcp.md).                                                                                                   |
| `POST /v1/auth/login`                                                                                                           | none   | Dashboard sign-in with a password; answers a token.                                                                                                                      |
| `POST /v1/auth/self-signup`                                                                                                     | none   | A person claims a namespace. Off unless `LOOM_SELF_SIGNUP=open`; closed when sign-in is delegated to an OIDC provider.                                                   |
| `POST /v1/auth/agent-signup`                                                                                                    | none   | A bot signs itself up: an `agent-<slug>` namespace, a writer token, and a claim code a person later uses to take ownership. Same gates.                                  |
| `GET`/`POST /oauth/agent-claim`                                                                                                 | none   | A person claims an agent's namespace: the claim code, once, and a password of their own, which replaces it. Closed under SSO.                                            |
| `/.well-known/oauth-authorization-server`                                                                                       | none   | OAuth 2.1 discovery, served whenever auth is on.                                                                                                                         |
| `POST /oauth/device_authorization`, `GET`/`POST /oauth/device`, `POST /oauth/device/approve`                                    | none   | The device grant `loom login` uses: a code, the approval page, the approval ([tokens and grants](../guides/tokens-and-grants.md#sign-in-from-a-terminal-or-a-notebook)). |
| `POST /oauth/token`, `POST /oauth/revoke`, `GET /oauth/callback`, `GET /oauth/sso`                                              | none   | Token exchange and refresh, revocation (RFC 7009), the OIDC provider's return and the dashboard's SSO button ([single sign-on](../operations/sso.md)).                   |
| `/.well-known/oauth-protected-resource`, `POST /oauth/register`, `GET`/`POST /oauth/authorize`, `POST /oauth/authorize/approve` | none   | MCP one-click connect (the last is its consent under SSO), served only with `LOOM_OAUTH_ENABLED=true`; see [MCP](./mcp.md#oauth).                                        |

### Dashboard routes

These routes serve the dashboard: the page itself and the caller API (`/v1/me/*`, about the
authenticated caller). They are not an integration surface. They are not registry ops and can
change in any release.

| Method and path                                                                 | Auth   | What it is                                                                                                                                                                                                                                                                                                                                                 |
| ------------------------------------------------------------------------------- | ------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /`, `/{page}`, `/me`, `/assets/*`, `/favicon.svg`                          | none   | The dashboard single-page app and its assets, served from `frontend/dist/` (503 when not built). `/me` is where a sign-in lands with its token in the URL fragment: it serves the page even when `LOOM_DASHBOARD_REDIRECT_URL` sends the others away. A path under `/v1`, `/mcp`, `/oauth`, `/.well-known` or any other route never answers with the page. |
| `GET /v1/me/service_accounts`, `POST /v1/me/service_accounts.create`, `.revoke` | bearer | The caller's tokens: list, mint (with every MCP client's setup, and `saves_to`: it takes one for a list token and answers where the token saves) and revoke, for **Settings → Tokens**.                                                                                                                                                                    |
| `POST /v1/me/set-default-namespace`                                             | bearer | Save the caller's default namespace, which a call that names none may use only where the token making the call reaches it by its claims and the caller's grants.                                                                                                                                                                                           |
| `GET /v1/me/sharing-summary`                                                    | bearer | Memory sharing across the namespaces the caller can read, as one dashboard payload.                                                                                                                                                                                                                                                                        |

### Operator routes

The `/v1/admin/*` routes sit outside the op registry. Each runs its gate first,
the role the table names: `platform_admin` for the deployment-wide routes
(`require_admin`, `server/insights/app/admin_routes.py`), `org_admin` for the ones that
act inside the one org their body names (a token that wields `platform_admin` passes for
any org: [who wields platform_admin](../architecture/security.md#who-wields-platform_admin)). With
auth off, every gate passes, but `settings.set` and the model routes still refuse a
non-loopback Host and a cross-site Origin, so a web page cannot reach them through DNS
rebinding. A bot registered with `--platform-admin` holds that role in every token it gets
([Bots and CI](../operations/sso.md#bots-and-ci)). The Python SDK has one method per route,
`agent.deployment.routes.<name>(body)` (`sdk/python/loom/admin_routes.py`, generated from
the same routes), and the curated `agent.deployment` methods over them.

<!-- BEGIN GENERATED: admin_routes -->
<!-- Generated by `python scripts/codegen/docs_reference.py`; edit the source, not this region. -->
<!-- prettier-ignore-start -->

| Method and path | Needs | What it is |
| --- | --- | --- |
| `POST /v1/admin/audit.summary` | `platform_admin` | Aggregate audit_log by event_type in a window, over the orgs the caller may read. |
| `POST /v1/admin/bots.create` | `platform_admin` | Register a bot. |
| `POST /v1/admin/bots.disable` | `platform_admin` | Disable a bot: its proofs are refused and the tokens it holds revoked. |
| `POST /v1/admin/bots.list` | `platform_admin` | Every registered bot: its namespaces and roles, key or issuer, and limits. |
| `POST /v1/admin/bots.provision_agent` | `platform_admin` | Make the namespace of a trust's agent before its first exchange, as that exchange would, so grants can name the agent first. |
| `POST /v1/admin/budget.set` | `platform_admin` | Install or clear a per-operation latency-budget override. |
| `POST /v1/admin/budget.violations` | `platform_admin` | Aggregate recent `budget.violated` events (loom.events): a sampled per-namespace drill-down of the requests over their latency budget. |
| `POST /v1/admin/cell.blacklist_global_add` | `platform_admin automation bot` | Add one exact global blacklist pattern with the verified bot as its author. |
| `POST /v1/admin/cell.blacklist_global_list` | `platform_admin automation bot` | List exact-global blacklist rows and report whether more rows exist. |
| `POST /v1/admin/cell.bot_identity` | `platform_admin bot` | Report the calling bot's fresh public identity; it grants no automation purpose. |
| `POST /v1/admin/cell.budget_set` | `platform_admin automation bot` | Change one latency budget through this verified cell's ordinary budget owner. |
| `POST /v1/admin/cell.capabilities` | `platform_admin automation bot` | Report this verified cell's supported administration actions and fixed limits. |
| `POST /v1/admin/cell.ratelimit_namespace_set` | `platform_admin automation bot` | Change a namespace-label rate override through the cell's ordinary limiter. |
| `POST /v1/admin/cell.settings_history` | `platform_admin automation bot` | Read the newest changes of one live setting in this verified cell. |
| `POST /v1/admin/cell.settings_list` | `platform_admin automation bot` | List non-secret settings after fresh cell and automation authorization. |
| `POST /v1/admin/cell.settings_set` | `platform_admin automation bot` | Change one live setting and confirm its completed cell administration audits. |
| `POST /v1/admin/cell.signing_keys_list` | `platform_admin automation bot` | List public signing-key metadata after fresh cell and automation authorization. |
| `POST /v1/admin/cell.signing_keys_retire` | `platform_admin automation bot` | Retire one signing key through this verified cell's ordinary retirement checks. |
| `POST /v1/admin/cell.signing_keys_rotate` | `platform_admin automation bot` | Rotate a signing key through the ordinary cell owner and return public metadata. |
| `POST /v1/admin/cell.subject_revoke` | `platform_admin automation bot` | Revoke one exact global subject through the ordinary subject revocation owner. |
| `POST /v1/admin/claim_release` | `org_admin` | Release a self-signup claim: revoke its grants, clear the owner, deactivate it; the name stays reserved. |
| `POST /v1/admin/consumers` | `platform_admin` | Per-consumer calls, error rate, p50, spend and outcome feedback over each requested window — read-only aggregates over agent_events and code_search_outcome, joined by consumer name. |
| `POST /v1/admin/events.tail` | `platform_admin` | Recent rows from `loom.agent_events` for live debugging. |
| `POST /v1/admin/fleet.cost` | `platform_admin` | Top-N tenants by attributed cost over a window, over the orgs the caller may read. |
| `GET /v1/admin/models` | `platform_admin` | The LLM and embedding settings in force and any change pending, without the saved credentials. |
| `POST /v1/admin/models` | `platform_admin` | Save the LLM and embedding setup as the next configuration; an embedding change queues a rebuild of the vector tables. |
| `POST /v1/admin/models/discard` | `platform_admin` | Give up a failed model transition that never replaced a live table, keeping the settings in force. |
| `POST /v1/admin/models/reset` | `platform_admin` | Go back to the model settings the environment gives. |
| `POST /v1/admin/models/retry` | `platform_admin` | Run a failed model transition again. |
| `POST /v1/admin/models/validate` | `platform_admin` | Check a model setup against the providers before saving it. |
| `POST /v1/admin/namespace.adopt` | `org_admin` | Install a new admin on a standard namespace that has no remaining active admin grant: the recovery path for an orphaned one. |
| `POST /v1/admin/prompts.evaluate` | `platform_admin` | Compute a should-promote verdict for one prompt version. |
| `POST /v1/admin/ratelimit.set` | `platform_admin` | Install a per-(namespace\|org) rate-limit override. |
| `GET /v1/admin/revocations` | `platform_admin` | The unexpired revocations, newest first, at most `limit` (1000 by default); `?subject=` narrows them to one subject's own row, an operator cutoff's, SCIM's and its org admin removals, `?since=` to those written since (see `loom revoke-token --list`). |
| `POST /v1/admin/revoke_subject` | `platform_admin` | Revoke every token and sign-in session of a subject, in every org and for good, and list the tokens it made revoked (see `loom revoke-token --subject`). |
| `GET /v1/admin/schema.status` | `platform_admin` | Report the gap between what migrations expect and what's in CH. |
| `POST /v1/admin/settings.history` | `platform_admin` | The recorded changes of one setting, or of every setting, newest first: who made each, the value before and after. |
| `POST /v1/admin/settings.list` | `platform_admin` | Every setting with its value in force in this process, its default, where the value came from (override, dashboard, env, env_file, settings_file, inferred, default) and whether it is live. |
| `POST /v1/admin/settings.set` | `platform_admin` | Install a deployment-wide override of a live setting ({name, value}) or remove it ({name, clear: true}); with `expected`, only while that is the value in force. |
| `POST /v1/admin/sso.adopt` | `platform_admin` | The password accounts at a domain and why any is skipped; with `apply`, links the rest (see `loom sso adopt`). |
| `POST /v1/admin/sso.link` | `platform_admin` | Point one password account at the address its owner signs in with (see `loom sso link`). |
| `POST /v1/admin/sso.password_link` | `platform_admin` | A one-time link (valid for `password_link_ttl_seconds`) that gives the email's SSO accounts a password. |
| `POST /v1/admin/sso.unlink` | `platform_admin` | Detach the email's accounts from their SSO sign-in (see `loom sso unlink`). |
| `POST /v1/admin/tenant_inflight.set` | `platform_admin` | Set or clear an org's own in-flight request cap on every server process. |
| `POST /v1/admin/tenant_quota.set` | `platform_admin` | Set or clear an org's own limit on what it holds (docs/architecture/org-quotas.md). |
| `POST /v1/admin/token.mint` | `org_admin` | Mint a Loom JWT. |
| `GET /v1/admin/workers.status` | `platform_admin` | Each background worker's configuration, state and most recent pass. |
<!-- prettier-ignore-end -->
<!-- END GENERATED: admin_routes -->

Monitoring use of these routes is in [Monitoring](../operations/monitoring.md),
and tokens in [Tokens and grants](../guides/tokens-and-grants.md).

There is no inbound webhook route: GitHub and tracker data are pulled by
workers, and task-inbox webhooks are outbound (`task_webhook_deliver`). There
is no `/metrics` scrape endpoint either; metrics leave over OpenTelemetry (see
[Telemetry](../features/observability/telemetry.md)).

## Request

```bash
curl -sX POST "$LOOM/v1/memory.set" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H "Content-Type: application/json" \
  -d '{"org":"acme","namespace":"support","agent":"assistant",
       "memory_key":"deploy_window","value":"Deploys run Tue and Thu only; never Friday."}'
```

- **Auth.** `Authorization: Bearer <jwt>`. Required unless the deployment runs
  with `LOOM_AUTH_REQUIRED=false` or `LOOM_IDENTITY_PROVIDER=single-user`.
  Tokens come from `loom mint-token`, the dashboard, a sign-up route or OAuth;
  see [Tokens and grants](../guides/tokens-and-grants.md).
- **Identity.** `org`, `namespace` and `agent` travel in the body; `user_id`
  and `session_id` default to `"-"`. On `memory.set`, `memory.get` and the other ops
  that write or address a memory by its identity, an empty `user_id` or `session_id` is
  the same as leaving it out. The token decides which of them the caller
  may address. `code.*` and `tracker.*` ops default `org` and `namespace` to the
  deployment's code or tracker plane when the body omits them, and a token call's
  blank or `"-"` org is the token's own. On a single-user server, a call with no token
  that names no `org`, or a blank or `"-"` one, runs in the install's org
  (`LOOM_SELF_SIGNUP_ORG`), the one MCP and the dashboard use; a code or tracker op
  keeps its plane org. A call with no token to `memory.set`, `memory.append_batch`,
  `memory.bulk_set`, `memory.get`, `memory.delete`, `memory.list`, `memory.history`,
  `memory.search`,
  `memory.search_trace`, `memory.ask`, `memory.update`, `search.query` or
  `knowledge.search` may also leave out `namespace` and `agent`: it runs in the
  install's namespace (`LOOM_DEFAULT_NAMESPACE`). With no agent, `memory.set`,
  `memory.append_batch` and `memory.bulk_set` write as agent `http`; `memory.get` and
  `memory.delete` try the key under agent `http`, then under any agent of the same user; `memory.list` reads
  every agent's rows of the call's user and session (`-` when it names none) and
  `memory.history` every agent's, user's and session's versions of the key, as on
  MCP; a `memory.history` that names a `user_id` or `session_id` names its agent
  too. An agent of `"-"` names no agent and is kept, as on any server: a write is
  recorded with no agent, which the dashboard's agents list leaves out;
  `memory.list` and `memory.history` read only rows with no agent; `memory.get` and
  `memory.delete` try the key under `-`, then under any agent of the same user. An
  op whose agent is optional and left out acts across every agent: a search reads
  every agent's rows, and `memory.update` finds the key in the whole namespace. A
  key that misspells one of these (`namepsace`) is taken as naming it, so that field
  is not filled and, where the op requires it, the call is refused. Every other op
  names its own namespace and agent. A call with a token (one the Python SDK finds by
  itself included: [Credentials](python-sdk.md#credentials)) gets nothing filled, and
  neither does any call in another identity mode.
- **`consumer`.** Any body may carry `consumer`, a short tag for the product or
  module calling; it is stored on the request and audit ledgers. A token minted
  with a consumer overrides it. See
  [The consumer tag](http-api.md#the-consumer-tag).
- **Body size.** A body above `LOOM_MAX_REQUEST_BYTES` (32 MiB by default) is
  refused with `413 PAYLOAD_TOO_LARGE` before it is parsed
  (`server/transport/body_limit.py`). A JSON body also reserves its parsed size from the
  process's body pool before it is parsed, which a body of many small values can make
  several times its length; one that needs more than the whole pool is refused with the
  same 413, and one the pool cannot take now gets 429 `SERVER_BUSY`
  ([process admission](../architecture/failure-and-recovery.md#process-admission)).
- **Nesting.** Each argument of a call nests at most 100 arrays and objects inside one
  another: an argument that is an array or an object is level 1, and each dot in an
  object's key is one more level for what the key holds, since the store holds a dotted
  key as a path (a key of 101 dot-separated parts is past the bound). A call with a
  deeper argument is refused before validation with 422 `VALIDATION_FAILED`, on every op,
  read or write, and for an argument the op has no field for too. The `message` and
  `field` name the first such argument in sorted order, never its value; a name that
  cannot be echoed is left out. Nothing is written and nothing runs. A write that builds
  a memory value around its arguments, as `procedure.add` does around `metadata`, answers
  422 `VALIDATION_FAILED` when the value it would store nests deeper, and stores nothing.

Discover field names from `/v1/api/openapi.json`, or once at start-up from
`ops.capabilities` (`request_fields[op]`), rather than hard-coding them.

### Gate order

A request passes these gates in order, and the first that refuses answers:

```mermaid
flowchart LR
  A["token"] --> B["JSON parse"] --> R["early rate charge"] --> C["misspelled write field"] --> C2["single-user fill"] --> D["input validation"]
  D --> E["role + namespace authz"] --> G["namespace rate limit"] --> F["history policy"]
  F --> H["idempotency replay"] --> I["handler"]
```

MCP `tools/call` runs the same sequence, but for the single-user fill, which is HTTP's
(MCP fills a call's identity from its own defaults). Consequences worth knowing:

- A deployment that requires a token answers an anonymous request 401 whatever
  its body holds, and the anonymous check runs before the rate limiter, so an
  unauthenticated caller can never drain a tenant's bucket.
- An empty, blank or `"-"` `org` or `namespace` is treated as absent: a code
  or tracker op takes its plane's org (and a code op the code namespace,
  except the `code.repo.*` writes, which must name their repository), any other
  op the token's own org (on a single-user server with no token, the install's
  org and, on the ops listed under Identity above, its namespace), and a
  namespace with no org to pair it with is `400 IDENTITY_INCOMPLETE`. A blank or
  `"-"` namespace that nothing fills is left out of the body before validation: an
  op that requires one answers `422 VALIDATION_FAILED` naming `namespace`; one where
  it is optional runs without it, except a `code.*` op, which takes the code
  namespace. No op runs on the literal namespace, which the gate never checks. A
  padded `org` or `namespace` is stripped. Over MCP, a connection's `X-Loom-Code-Scope`
  names the repository for any `code.*` call that names none, the `code.repo.*` writes
  included.
- An idempotent replay is looked up only after authorization and policy admit
  the call, so a stored answer never reaches another principal.
- A rate limiter or traffic classifier that fails lets the request through and
  logs the failure: an outage of that machinery degrades fairness, not
  availability.

[System overview](../architecture/system-overview.md) walks through what
each gate and the handler do.

## Headers

| Direction | Header                                                | Meaning                                                                                                                                                                                                                                                                                                                                              |
| --------- | ----------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| request   | `Authorization: Bearer <jwt>`                         | The token.                                                                                                                                                                                                                                                                                                                                           |
| request   | `Idempotency-Key: <string>`                           | Replay key for an idempotent op; see [Idempotency](#idempotency).                                                                                                                                                                                                                                                                                    |
| request   | `X-Request-Id`                                        | Your request id, 1 to 64 letters, digits, `.`, `_` or `-`; echoed back and stamped on every ledger row and ClickHouse query of the call. A fresh UUID when absent or of any other form.                                                                                                                                                              |
| request   | `X-Loom-On-Behalf-Of: <subject>`                      | Act as another subject. Honoured only for a token whose subject is in `LOOM_TRUSTED_CALLERS`; the real caller is recorded as `impersonated_by`.                                                                                                                                                                                                      |
| request   | `X-Loom-Run-Id: <run_id>`                             | Label the call's ledger rows with a run without filtering the read. A body `run_id` on a read filters to that run's rows instead. On `run.intent` it also names the caller's run when the body names none, over HTTP and MCP, for a run active in the call's namespace ([how a call names its run](../features/runs.md#how-a-call-names-its-run)).   |
| request   | `X-Loom-Repo: repo:<10 hex>`                          | The repository the call works in, as the coding-agent plugins tag it: a memory search, `context.pack` and `memory.for_file` leave out the memories an instruction file there already carries at their current text. Any other value names none.                                                                                                      |
| request   | `X-Loom-Client: <client>`                             | The calling client, such as `claude-code` or `codex`, recorded on the call's trace. With `X-Loom-Repo`, a memory is left out only for a client (`claude-code` or `codex`) that loads the file holding it; without the header, only what both load is left out.                                                                                       |
| request   | `X-Loom-Lineage: <id>`                                | The session line the call works in: a letter or digit, then up to 127 letters, digits, `_`, `.`, `:` or `-`, lowercased. Automatic surfaces serve a session-only memory on its line alone ([scoped memories](../architecture/memory-architecture.md#scoped-memories)). Any other value names none.                                                   |
| request   | `X-Loom-Branch: <branch>`                             | The branch the call works on, with `X-Loom-Repo`: the automatic surfaces serve a memory kept for one branch only on that branch of that repository. Trimmed and lowercased; a value outside `[a-z0-9._/+-]{1,200}` names none.                                                                                                                       |
| request   | `X-Loom-Call-Origin` and the other invocation headers | Optional caller metadata (origin, caller type, hook, conversation, prompt, tool call, benchmark ids) for the call's trace; see [Loom call observations](../operations/monitoring.md#loom-call-observations). A supplied `traceparent` parents the request span; the call span links to both.                                                         |
| response  | `X-Request-Id`                                        | Quote it in a bug report; the SDK errors carry it as `request_id` / `requestId`.                                                                                                                                                                                                                                                                     |
| response  | `X-Schema-Version`                                    | The data-plane schema version.                                                                                                                                                                                                                                                                                                                       |
| response  | `Server-Timing`                                       | The request's time from the outermost ASGI layer (`app`), the handler's part of it (`handler`), its waits on model providers, which its budget leaves out (`provider`), plus ClickHouse time, statement count and bytes read (`ch`), and pooled Postgres time and statement count ([`pg`](../architecture/storage-authority.md#pooled-connections)). |
| response  | `X-RateLimit-Limit` / `-Remaining` / `-Reset`         | Token-bucket state for the call's op class: of the [tiers](#rate-limits) the call drew, the bucket with the smallest share of its limit left, or on a 429 the one that refused.                                                                                                                                                                      |
| response  | `Retry-After`                                         | Seconds to wait, on `429 RATE_LIMITED`, `503 OVERLOADED` and `503 AUTH_UNAVAILABLE`.                                                                                                                                                                                                                                                                 |
| response  | `X-Loom-Traffic-Class`                                | The traffic class the call ran as and where it came from, `<class>;source=<source>`.                                                                                                                                                                                                                                                                 |
| response  | `X-Idempotent-Replay: true`                           | The body is a stored replay, not a fresh execution.                                                                                                                                                                                                                                                                                                  |
| response  | `X-Loom-Ignored-Args`                                 | Body keys the op did not apply: fields the op itself declined, then keys it does not read (see below).                                                                                                                                                                                                                                               |
| response  | `X-Loom-Hint` / `X-Loom-Hint-Code`                    | Advice about how the caller uses Loom, when one applies to this call. The body is unchanged; the SDKs log it once per distinct text.                                                                                                                                                                                                                 |
| response  | `X-Trace-Id`                                          | The OpenTelemetry trace id of the call, when tracing is on.                                                                                                                                                                                                                                                                                          |

A browser client on another origin sees only the response headers the CORS
policy exposes when `LOOM_CORS_ORIGINS` is set: `X-Request-Id`,
`X-Schema-Version`, `Server-Timing`, the three `X-RateLimit-*` headers,
`X-Loom-Traffic-Class` and `Retry-After` (`server/main.py`).

## Unknown and removed fields

An op's input model ignores a top-level key it has no field for, so Loom names
the key instead of dropping it silently (`server/transport/arg_check.py`):

- A successful response carries `ignored_args` (the top-level keys the op did
  not apply) and, when one is a near miss for a real field, `did_you_mean`
  (`{"namepsace": "namespace"}`). The identity keys (`org`, `namespace`,
  `agent`, `user_id`, `session_id`, `run_id`), `consumer`, `traffic_class`,
  `explain` and the idempotency keys are never reported.
- An op that **changes state** (role `writer` or higher, or a viewer op that
  is audited or records state: any op the catalogue does not mark read-only)
  refuses a near-miss key with `422 UNKNOWN_ARGUMENT` and writes nothing: the
  write it would have made is not the one asked for.
- The nested objects of `memory.apply` (`target`, `target.filter`,
  `target.search`, each entry of `target.rows` and the `expire`, `lock`, `label`
  and `demote` blocks) refuse
  a key they have no field for with `422 VALIDATION_FAILED`: a filter the
  caller did not write must not select rows. The key's entry in
  `detail.errors` has the type `extra_forbidden` and the key's path as `loc`
  (`["target", "filter", "tag_any"]`). The call is refused before it runs, with
  `dry_run` on or off. Over MCP the refusal also names the field a near miss
  most likely meant ([MCP errors](./mcp.md#errors)).
- A field removed from the wire is treated as unknown: served, and named in
  `ignored_args`, so an older client keeps running without the feature. A field
  removed from one of `memory.apply`'s nested objects is refused instead.
- An op may report a field it reads but did not apply. That field is listed
  first in `ignored_args` and in the header, before the unread keys.
  `memory.set_from_messages` does this for `agent_learnings=true` while
  `memory_extract_agent_learnings` is off.

`X-Loom-Ignored-Args` joins percent-encoded UTF-8 names with commas. Decode each
component after splitting the header. JSON `ignored_args` retains the original names.
Ordinary field names such as `unknown_field` have the same header spelling.

Operations and fields can change between releases. Nothing keeps a registry of removed
fields: `ignored_args` is how a client finds out that the server no longer reads something it
sends, and the catalogue below is how it checks what the server serves before relying on it.

## Degraded answers

A response served from a fallback or a partial read names it in `degraded`, a list of
`provider: effect (kind)` entries such as `rerank: input_order_kept (ReadTimeout)` or
`code_index: calls_tests_dropped (DatabaseError)` (`server/observability/degradations.py`).
The transport adds the request's entries to every op's response, over HTTP and MCP, and
leaves the key out when no fallback was noted. A budget or token cut is not a fallback
and is not listed (below): an answer without `degraded` may still be cut to its budget.
The HTTP status stays 200. An entry names a Loom error's code and message, or another
error's kind only; the full text is in the server log.

- `degraded` is the one field any op can carry. A fallback the op also reports in its own
  fields (an abstain reason, `skipped`, a `partial_reason`, a `*_failed` count, most of a
  section's `failed`, an `unknown` verdict) is listed there too.
- An op whose output declares `degraded` (`memory.set`, `memory.search`,
  `memory.set_from_messages`) lists its own entries first; the request's other entries
  follow. An entry is listed once, and a request records at most 8.
- `code.review_brief` also answers `complete`: true only when a brief was served whole and
  the response has no `degraded`. A brief its build would not store is not whole, whichever
  of its sections this read serves: a read that failed (some, such as `code.impact`'s
  `new_side_failed`, are listed only in a section's `failed`) or fell back, or an open PR's
  overlay a later read may complete. A cap or token cut leaves it true. A response without
  `complete`, from an older server, is not complete.
- A code enrichment cut by `LOOM_CODE_ENRICH_TIMEOUT_S` is listed: the store answered
  slowly. One cut by what is left of the request's own deadline is the budget working,
  not a fallback, and is not listed.
- `answer: nesting_cut` marks an answer nested deeper than the encoder writes: every array
  and object below level 116 of the answer (the answer object is level 1) is served as
  `null`. Only a value stored without the [nesting bound](#request) is that deep. The
  stored row is unchanged, and what the answer keeps of the value nests deeper than a
  write accepts, so writing back what was read is refused. That holds over MCP too: a cut
  answer, and its replay, is not trimmed, so each `null` stays where its array or object
  was. A memory whose stored text nests deeper than the parser reads is served as that
  text, with no note. A `memory.update`, a `memory.update_by_id` or a `memory.move` that
  sends no value would store the served string in place of the value, so each answers
  422 `VALIDATION_FAILED` and the memory is unchanged.
- Over MCP the trimmed result keeps `degraded` at the top and drops the copies inside its
  sections; `loom_search` also ends its text with a `Degraded:` line. An idempotent
  replay answers the `degraded` its first answer carried, on either transport.
- An answer served from a fallback is not kept as a whole answer: `code.search` and
  `code.ask` do not cache it, `code.map` does not keep its map, the PR overlay that
  `code.callers` and `code.impact` read is not kept, `memory.ask` stores no precedent,
  `tracker.duplicate_check` keeps no answer for `code.bisect_candidates` to reuse, and
  `code.review_brief` serves the brief unstored (`stored: false`). Each judges the
  entries its own reads recorded, so one the request recorded before it does not stop
  the cache.
- A `code.search` literal read cut at its bound lists nothing, since a literal that many
  functions hold names no definition, and counts `retrieval_work.literal_read_cut`. A slow
  store can cut a rare literal's read too, so `code.search` and `code.ask` do not cache an
  answer built on it, `memory.ask` stores no precedent from it, and a decision's code
  discovery is deferred.
- Loom never takes back an entry of a fallback the served answer used. `degraded` can
  also name one from work the served answer replaced, which costs that answer a cache
  entry and hides nothing. Loom takes back entries of the work it drops here:
  - a document search that lost access to a mirrored document mid-request and answers
    from its ordinary pass takes back the lost render's entries, and the `memory.ask`
    attempt discarded for the same reason takes back all of its own;
  - a search pass or section the answer leaves out takes back its renders' entries: a
    wider pass it did not need, a repository-docs leg dropped past its deadline, an
    ordinary render that failed, and a `context.pack` knowledge section dropped for a
    failed read, whose failure the caller names;
  - a `context.pack` memory-stack section dropped for a failed read takes back all of
    its build's entries;
  - `loom_search`'s repository search also takes back what its legs recorded, as one
    group, when the whole search is dropped: a wider pass the section did not need, a
    search whose base search failed, and the knowledge section dropped for a failed read.
- Elsewhere an entry of replaced work stays, for example:
  - what a dropped pass's legs recorded before it rendered, such as
    `knowledge: lexical_leg_dropped`, unless the whole repository search is dropped;
  - `knowledge: widened_hits_dropped` from `loom_search`'s renewed knowledge ranking
    when the ordinary section is served in its place;
  - what a repository-docs leg's own legs recorded, when the leg is dropped at its
    renewal, and that renewal's `knowledge: repo_docs_dropped` when the search it
    belongs to is left out;
  - the first pass's render entries when the wider pass is served.
- Some caches keep a fallback with its entries and name them on each answer served from
  it, for:
  - `LOOM_CODE_STATUS_TTL_S`: a `code.index_status` or `code.repos` status;
  - 30 seconds: a failed constructor-coverage or `overrides` probe, `code.index_status`'
    symbol-stats or unit-risk count, and `code.coverage`'s gap counts, which are not
    published to other processes;
  - 60 seconds: a failed lag read of the `as_of` block, and a block built from it
    30 seconds more, so about 90 seconds in all; `code.search`'s coverage note;
  - 300 seconds: `code.search`'s personalization directories and the `code.path_guards`
    guard stage;
  - `LOOM_MEMORY_SEARCH_KEY_AXIS_AUTO_TTL_SECONDS`, `LOOM_MEMORY_SUMMARY_ENTITY_TTL_S`
    and `LOOM_MEMORY_CALIBRATION_NAMESPACE_MISS_TTL_S`: `memory.search`'s key-axis
    probe, summary-entity vocabulary and namespace calibration;
  - `LOOM_MEMORY_PENDING_DISCLOSURE_TTL_S` and
    `LOOM_MEMORY_NAMESPACE_HEALTH_FAILURE_TTL_S`: the pending-extraction count and
    namespace health;
  - `LOOM_CODE_FORK_UPSTREAM_MISS_TTL_S`: a fork lookup of `code.repos` that failed;
  - `LOOM_CODE_PR_OVERLAY_FILE_TTL_S`: the PR overlay's per-file parse and edge results,
    including a parse or call extraction that failed, which each overlay built from them
    names;
  - 5 seconds: `ops.incidents`' ClickHouse ping, worker streaks and the org's request
    counts; 60 seconds: its failing sources per collection reach. A read that failed is
    cached as long.
- A later page of `code.search`, `code.grep` or `memory.search` names the entries of the
  run that ranked its pool. What each page reads for itself (the risk block, context
  lines, definitions, tags, bodies) it notes on its own.
- Whether Loom is degraded now, rather than one answer, is
  [`ops.incidents`](./operations/ops.md#opsincidents)
  ([incidents](../operations/monitoring.md#opsincidents)).

## Discovering what a deployment serves

Read the catalogue once at start-up rather than probing routes and reading
404s or 422s.

| Source                                        | Carries                                                                                                |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| `POST /v1/ops.capabilities` (any token, `{}`) | `build_commit`, `schema_version` and every operation                                                   |
| `GET /v1/operations` (no token)               | every operation's name, path, MCP tool, idempotency, required role and latency budgets                 |
| `GET /v1/api/openapi.json` (no token)         | the full JSON Schemas of every request and response                                                    |
| `POST /v1/code.index_status`                  | the code plane's own catalogue and index state, with each code op's `maturity`, `reach` and `toolsets` |

`ops.capabilities` answers `build_commit`, `schema_version`, `consumer_field`
(the request field that carries the consumer tag) and `ops`, one entry per
operation with its `name` and (`server/operations/capabilities.py`,
`capability_snapshot`; `server/insights/api/models_ops.py`, `OpCapability`):

| Field                                     | Meaning                                                                                                                                                                                             |
| ----------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `path`, `mcp_tool`                        | the HTTP path and the MCP tool name                                                                                                                                                                 |
| `required_role`                           | minimum role, `VIEWER` to `PLATFORM_ADMIN`                                                                                                                                                          |
| `budget_p99_ms`, `shape_budgets_p99_ms`   | the build's declared p99 target, overall and per request shape                                                                                                                                      |
| `held_budget_ms`, `held_shape_budgets_ms` | the p99 target this deployment holds your requests to, for the consumer this request resolves to: the declared one after its per-consumer and per-op overrides and `LOOM_LATENCY_BUDGET_MULTIPLIER` |
| `idempotent`, `audit`                     | safe to retry with an `Idempotency-Key`; whether success writes an audit row                                                                                                                        |
| `request_fields`, `response_fields`       | the input and output fields, sorted                                                                                                                                                                 |
| `mcp_tier`, `toolsets`                    | `core`, `code`, `extended` or `hidden` on the MCP surface, and the `?toolset=` listings that include the op                                                                                         |

Set a client timeout with headroom above `held_budget_ms`: a call may run past it. Send
`ops.capabilities` the same `consumer` as your other calls, so it resolves the consumer they
do. The held budgets follow the deployment's runtime overrides, which an administrator may
change at any time: read them again after a run of timeouts. A held budget of `0` or less
(an override of `0`, or a `LOOM_LATENCY_BUDGET_MULTIPLIER` of `0` or below), or none (an
older build; the Rust SDK reads it as `0`), is not usable: read `budget_p99_ms`.

Both SDKs wrap this: `probe(...)` compares your needs with the catalogue and
names what is missing, and `capabilities()` pairs it with what the token may
call ([Python](./python-sdk.md#calling-operations),
[TypeScript](./typescript-sdk.md#probe-before-you-rely)). Between two builds,
`scripts/codegen/wire_changelog.py <rev_a> <rev_b>` lists the operations and fields that
changed ([code generation](../development/code-generation.md#wire-changelog)).

## The consumer tag

Every operation accepts `consumer`, an identifier of up to 64 characters for the
client or product making the call (`qa-agent`, `support-bot`, a benchmark name).
It is a column on `loom.agent_events` and `loom.audit_log`, so a consumer's
calls, errors, latency, spend and outcome feedback are one `GROUP BY`; operators
read it through `POST /v1/admin/consumers`.

- A call without one is recorded under the token's subject class
  (`service-account`, `user` or `anonymous`).
- `loom mint-token --consumer NAME` binds the tag to a credential: every request
  under that token is attributed to `NAME` whatever its body says, and its
  ledger rows record the source as `claimed` rather than `self-reported`.
- Latency budgets can be set per consumer as well as per operation
  (`POST /v1/admin/budget.set` with `consumer`, or
  `LOOM_LATENCY_BUDGET_OVERRIDES_BY_CONSUMER`).
- Both SDKs take `consumer` at construction and stamp it on every body that
  does not name its own.

## Client and server versions

The server does not gate on client versions: an SDK or plugin of any version calls what the
server serves, and the catalogue above says what that is. The SDKs name themselves in
`User-Agent` and `X-Loom-SDK` (`loom-py/<version>`, `loom-ts/<version>`) for proxy logs; the
server does not read them, so attribute calls with the [consumer tag](#the-consumer-tag).
An op an SDK has no method for is still reachable by name (`call` in Python, `callRaw` in
TypeScript). The Claude Code and Codex plugins run on the client machine, so a server deploy
does not change them; update them through the client's plugin manager
(`claude plugin update clickhouse-loom@loom`).

## Idempotency

Ops the registry marks idempotent (`GET /v1/operations` says which) accept an
`Idempotency-Key` header (`server/core/idempotency.py`):

- The first successful response is stored in `loom.idempotency` for 24 hours,
  keyed by the caller's org and subject, the op and the key.
- A retry with the same key and the same body gets the stored body with
  `X-Idempotent-Replay: true`. The same key with a different body is
  `409 IDEMPOTENT_CONFLICT`.
- "The same body" is the op's validated input, so a key sent over HTTP replays
  over MCP (as the `_idempotency_key` argument) and back.
- The header is ignored on ops that are not idempotent.
- The cache is best-effort: two identical requests racing on different
  replicas can both execute. That is why only ops that are already safe to
  repeat take a key; the key removes duplicate work, it is not a lock.

The TypeScript SDK sends a fresh key with every idempotent op; the Python
SDK sends one with every request, and the server ignores it where the op is
not idempotent. Pass your own key to make a retry across processes replay.

## Pagination

Three shapes; each op's schema says which it takes.

| Shape  | Request                     | Response                                            | Ops                                                                                                                        |
| ------ | --------------------------- | --------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| cursor | `limit`, `cursor`           | `next_cursor` (empty when done), `has_more` on some | `knowledge.list`, `conversation.list`, `audit.list`, `memory.recall`, `memory.export_evidence`, `code.search`, `code.grep` |
| offset | `limit`, `offset`           | `total` / `truncated`, or `next_offset`             | `memory.list`, `memory.recall`, `conversation.get`, `context.fetch`, `code.impact`, `code.context_packs`                   |
| handle | `paging: true`, then `page` | `next_page`, `page_offset`, `candidates_total`      | `memory.search`: the next page is served from the ranked list the first call parked, without retrieving again              |

Cursors are opaque; pass them back unchanged. The TypeScript SDK's
`paginate` walks a cursor-paginated op for you.

## Rate limits

Every call that names a namespace draws from token buckets keyed by namespace
and **op class**: `memory`, `memory.read` (exact-key reads such as
`memory.get`), `memory.import`, `knowledge.search`, `knowledge.query`,
`knowledge.read` (the other `read_only` knowledge ops, `knowledge.inspect`,
`knowledge.schema_checks.list`, `knowledge.grep` and `knowledge.citations.check` aside,
the writer reads `knowledge.corrections.get`,
`knowledge.corrections.list` and `knowledge.source.worker_resources`, and the
admin reads `knowledge.suites.get`, `knowledge.suites.list`,
`knowledge.suites.results`, `knowledge.gaps.list`,
`knowledge.query_history.list`, `knowledge.source.worker_profiles`,
`knowledge.source.push_status` and `knowledge.source.worker_assign_preview`),
`knowledge.citations.check`,
`knowledge.add`,
`code`, `insights.query`, `assistant.ask` (its chat route too), `skill.delete`,
`source.worker.poll` (`knowledge.source.worker.claim` and
`knowledge.source.worker.stored`), `source.worker.write`
(`knowledge.source.worker.commit` and `knowledge.source.worker.put`), `run.progress` and `default` (`server/core/ratelimit.py`,
`DEFAULT_LIMITS`). Every tier that applies to the call must admit it:

| Tier         | Key                                                         | Default (burst / per second)                                                                                                                                                                                                                                                                                                                                                                                           |
| ------------ | ----------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| namespace    | (namespace, op class)                                       | `memory` 100 / 17, `memory.read` 300 / 50, `memory.import` 10 / 2, `knowledge.search` 20 / 3, `knowledge.query` 20 / 3, `knowledge.read` 50 / 10, `knowledge.citations.check` 10 / 1, `knowledge.add` 10 / 2, `code` 60 / 10, `insights.query` 20 / 3, `assistant.ask` 10 / 1, `skill.delete` 10 / 1 a minute, `source.worker.poll` 20 / 2, `source.worker.write` 40 / 0.5, `run.progress` 100 / 50, `default` 50 / 10 |
| org          | (verified token org, op class)                              | 3 × the namespace limit, so a tenant with many namespaces cannot sustain many times one namespace's budget; `source.worker.poll` 200 / 40 and `source.worker.write` 200 / 20, since each agent polls its own namespace                                                                                                                                                                                                 |
| actor        | (namespace, token subject)                                  | `LOOM_RATELIMIT_ACTOR_FRACTION` × the namespace limit; the default 1.0 creates no actor bucket                                                                                                                                                                                                                                                                                                                         |
| subject      | (verified token org, credential, op class)                  | `LOOM_RATELIMIT_SUBJECT_FRACTION` × the org limit (default 1.0); the credential is the token's issuer for an end user's token, and a trusted caller has no subject bucket                                                                                                                                                                                                                                              |
| trust domain | (verified token org, trust of an agent's subject, op class) | `source.worker.poll` and `source.worker.write` only, for a service account's token whose subject is `sa:<trust>:<agent>`: the org limit divided by the trust domains of the org that made an attempt in that class in the last minute, never under one token of burst. One active domain has the whole org limit; no setting and no override, the share follows the org limit                                          |

- The rates are deployment-wide targets: each process's bucket refills at the rate
  divided by the live serving replicas in `loom.instances` (at least
  `LOOM_REPLICA_COUNT`, which is also the count while those rows cannot be read),
  further divided by `LOOM_WEB_WORKERS` unless the web workers share one bucket file
  (`LOOM_RATELIMIT_SHARED`). Each keeps the configured burst; `skill.delete` divides its
  burst the same way, never under one token
  ([replicas](../operations/replicas.md#rate-limits)).
- The org, subject and trust-domain buckets are drawn as soon as the token is verified
  and the body parsed, before authorization reads anything; the namespace and actor
  buckets after authorization. A call refused before its handler starts gets its org
  token and its trust domain's back, never its subject token; a trusted caller, which
  has no subject bucket, keeps both spent
  ([rate limits](../architecture/failure-and-recovery.md#rate-limits)).
- Traffic class `bench` draws from its own bucket sized by
  `LOOM_RATELIMIT_CLASS_FRACTIONS` (default `{"bench": 0.5}`), so a benchmark
  never spends production's budget.
- `POST /v1/admin/ratelimit.set` installs a per-namespace or per-org override
  for one op class; its `capacity` is at least 1, the token one call costs. It is
  stored in `loom.runtime_overrides` and every process adopts it within
  `LOOM_RUNTIME_OVERRIDES_REFRESH_SECONDS` (default 10), so it survives a restart;
  `clear: true` removes it. Bucket fill stays per host.
- An empty bucket answers `429 RATE_LIMITED` with `Retry-After`, the
  `X-RateLimit-*` headers and `detail.retry_after_s`. Both SDKs pace on these
  headers and wait out a 429 for up to 15 s per call by default.
- `knowledge.source.worker.claim` names no namespace: it draws its buckets on the
  calling agent's own namespace, or for a subject that is no agent's on a slot of its
  own per subject, and its 429 carries `Retry-After` and `detail.retry_after_s` without
  the `X-RateLimit-*` headers.
- A `code.*` call refused for naming no namespace draws no bucket for itself. Reading
  the code namespaces its refusal names draws the `code` class's buckets on a slot of
  its own per token subject, and the org's. With one of them empty the call is still
  answered its refusal, without the names.

Rate-limit tuning for a deployment is in
[Performance tuning](../guides/performance-tuning.md).

## Errors

A non-2xx response carries one envelope, `{"detail": {"code", "message", …}}`.
Match on `code`, never on the message. The envelope, retry rules, a
common-errors table with fixes, and the generated list of every code the server
answers with (including `SCHEMA_PENDING`, `OVERLOADED` and `BACKEND_TIMEOUT`,
the three faults a caller should retry or wait out) are in the
[errors reference](./errors.md).

## Related

- [Operations reference](./operations.md): every op with its role and kind.
- [Errors reference](./errors.md).
- [MCP](./mcp.md): the same ops as MCP tools.
- [Adding an operation](../development/adding-an-operation.md): declaring an op and regenerating the derived files.
