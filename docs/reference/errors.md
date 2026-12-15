# Errors reference

Every refusal Loom makes carries a stable, upper-case `code`. The code is the
contract; the message is for people and can change in any release. Match on
`code`, never on message text.

## The error envelope over HTTP

A non-2xx response from `POST /v1/<op>` has one body shape:

```json
{
  "detail": {
    "code": "PRECONDITION_FAILED",
    "message": "…",
    "category": "input",
    "retryable": false,
    "current_sha256": "…"
  }
}
```

- `detail.code` names the failure. `detail.message` explains it.
- `detail.category` says whose move it is, so a caller can act on a code it does not
  know. Every error with a `code` carries it and `retryable`:

  | `category`      | Meaning                                                                                                              |
  | --------------- | -------------------------------------------------------------------------------------------------------------------- |
  | `input`         | The request does not fit the data or the op as they are now: fix it, or wait when `retryable` says they will change. |
  | `auth`          | The token, its role or its namespace access does not cover the call.                                                 |
  | `capacity`      | The server or a limit is busy or not ready; the request itself is fine.                                              |
  | `dependency`    | A store (Postgres, ClickHouse, the bucket) or a model provider failed, was too slow or is still catching up.         |
  | `configuration` | The deployment is not in a state to serve the call; an operator must act.                                            |
  | `internal`      | The server failed. Report the request id.                                                                            |

- `detail.retryable` is `true` when resending the same request unchanged can succeed
  later with nobody acting, after `retry_after_s` when the error names one. A `LOCKED`
  is `false` even when `lock_until` names an end: wait for that time, or for the lock to
  be lifted, rather than resending on a backoff. `false` means the same request gets the
  same answer until something changes. The [error codes](#error-codes) below state both
  fields for each typed code and each code listed with its own class; the HTTP status
  decides them for the rest (401 and 403 `auth`, 408 and 429 `capacity` and retryable,
  502, 503 and 504 `dependency` and retryable, other 5xx `internal`, other 4xx `input`).
  Three cases set their own:
  - A 5xx from the handler of an op that is not idempotent is not retryable, since the
    call may have written, unless the error says itself that the call stored nothing: a
    working-memory write that waited too long for another write of its block (503
    `BACKEND_UNAVAILABLE`), a `procedure.revise` or `procedure.evolve` that other
    writers of the procedure beat six times, or whose write
    [gave up before its commit](../architecture/storage-authority.md#admission-under-concurrency)
    under the Postgres memory authority (503 `ADMISSION_CONTENDED`), and a
    `memory.update` whose row, or under the Postgres memory authority a policy its
    blacklist check ran at, changed between its read and its write (503
    `ADMISSION_CONTENDED`). The rule covers the op endpoints (`POST /v1/<op>` and MCP).
    A route outside the registry (sign-in, an admin route, SCIM) is classed by code and
    status alone, so treat a 5xx from a write there as possibly applied.
  - An access refusal whose check could not run (a grant or a history policy's trace
    that could not be read) is `dependency` and retryable, since the caller may be
    allowed. For `POLICY_FORBIDDEN` this is a best guess: a history rule's read can also
    fail the same way every time (a query over a limit), and resending then gets the same
    refusal. Over MCP, the `NAMESPACE_NOT_ACCESSIBLE` refusal of a plain namespace and the
    `AUTH_INSUFFICIENT` refusal on a code or tracker index are the exception: they answer
    the same either way, since a restricted namespace is refused before the read that
    fails, and a different answer would tell it from one that does not exist.
  - With auth off, an `ASSISTANT_UNAVAILABLE` whose `detail.reason` is
    `revocation_list_unready` or `signing_keyring_unready` is `dependency` and
    retryable, with a `Retry-After` of 5 seconds ([Retrying](#retrying)); `retryable`
    is `false` from the `assistant.ask` op, which is not idempotent (the first case).

  `retryable: false` on `INTERNAL_ERROR` says the same request is not expected to
  succeed; [Retrying](#retrying) says when one resend of an idempotent op is still
  reasonable.

- Over MCP, a refusal of a namespace the token may not read (`NAMESPACE_NOT_ACCESSIBLE`)
  carries `next` when the namespace is not a collection, a mirror or a code store, the tool
  is not a code or tracker tool and the connection reaches `loom_op`: check the name against
  `namespace.list_mine` before requesting a grant. A namespace that does not exist gets the
  same refusal and the same step.
- Some codes add fields to `detail`: `errors` on a validation failure,
  `current_sha256` on a precondition failure, `retry_after_s` on the retryable
  refusals, `table` and `migration` on `SCHEMA_PENDING`, `reason` (and `left_s`) on the
  assistant's refusals, `reason` on a refused resolve of `knowledge.reports.update`
  ([its seven codes](../architecture/knowledge-reports.md#maintainers-actions)). The table under
  [Common errors](#common-errors-and-what-to-do) names them.
- The `X-Request-Id` response header (echoed from your request when it is 1 to 64
  letters, digits, `.`, `_` or `-`, else a fresh UUID)
  identifies the call on the server's ledger and in its logs. Quote it in a bug
  report; the SDK errors carry it as `request_id` / `requestId`.
- An error that carries a retry hint also sets the standard `Retry-After`
  header, so a generic client or proxy can honour it.
- Every error with a `detail.code` carries a `Link` header to that code's entry in this
  catalogue, `Link: <…/docs/reference/errors.md#pinned_conflict>; rel="help"`
  (`server/core/errors.py`, `error_help_link`), so a client can show where to read about it.

Typed server errors subclass `LoomServerError` (`server/core/errors.py`), whose
`to_detail()` builds this body and whose `headers()` adds `Retry-After` when the
error has `retry_after_s`; `register_exception_handler` turns them into the
response. Handlers that refuse with a FastAPI `HTTPException` use the same
`{"code", "message", …}` detail, so a client sees one shape either way.
[System overview](../architecture/system-overview.md) shows the order in
which the gates that raise these errors run.

## Errors over MCP

MCP keeps two channels apart, because many clients discard session state on a
JSON-RPC error frame but show a tool result to the model:

- **A call that cannot run as sent is a tool result** with `isError: true`, a
  text block the model reads, and a `structuredContent` body. For a handler's
  4xx other than 401 (`LOCKED`, `PINNED_CONFLICT`, `BLACKLISTED`,
  `RESOURCE_NOT_FOUND`, `RATE_LIMITED`, `UNKNOWN_ARGUMENT`, …) the body is the
  HTTP `detail` plus `status`, and `retry_after_s` when the HTTP response would
  have carried `Retry-After`. Every refusal body, these included, carries `category` and
  `retryable` as over HTTP. Invalid arguments get a message that names each
  field error, each unknown key with the field it most likely meant, the
  required and optional arguments and one corrected example call.
- **Transport failures stay JSON-RPC errors**: parse error `-32700`, invalid
  request `-32600` (an auth refusal carries its HTTP status; a malformed request,
  a request whose `id` is outside [its rule](./mcp.md#errors), or a batch outside
  1 to 64 answers 200), method
  not found `-32601`, invalid params `-32602` (a `tools/call` without a string
  `name` or with non-object `arguments`, an unknown resource), unsupported protocol version `-32022`, and a server fault
  `-32000`. A handler fault names the operation and request ID in its message.
  `error.data` carries `category` and `retryable`. See the
  [MCP error fields and recovery guidance](./mcp.md#errors).

Codes an op call answers only over MCP: `NAMESPACE_NOT_ACCESSIBLE` (a namespace the token
neither names nor holds a grant on), `ORG_MISMATCH` (an `org` argument the token
may not act in: not its own org, and the token is neither org-wide nor a token that wields
`platform_admin` ([who wields platform_admin](../architecture/security.md#who-wields-platform_admin))), `UNKNOWN_OP` (`loom_op` named no reachable op; the
result lists near matches with their arguments) and `OP_NOT_ON_MCP` (a hidden
op; the result names what to use instead). See [MCP](./mcp.md#errors).

## Errors in the SDKs

Both SDKs raise one exception type per family, chosen by `detail.code` and,
when a body carries no code, by HTTP status. Every exception keeps the server's
`code`, the HTTP `status`, the `request_id` and the whole `detail`. A code the
SDK has no class for raises the class its HTTP status maps to (a 409
`PINNED_CONFLICT` is a precondition failure), else the base class with that code
(a 423 `LOCKED`). The class tables are in
[Python SDK](./python-sdk.md#errors) and [TypeScript SDK](./typescript-sdk.md#errors).

## Retrying

| Code                        | Status | Retry?                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| --------------------------- | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `RATE_LIMITED`              | 429    | Yes, after `Retry-After` (`detail.retry_after_s`). The SDKs pace on the `X-RateLimit-*` headers and wait out a 429 for up to 15 s per call by default.                                                                                                                                                                                                                                                                                                                                        |
| `SERVER_BUSY`               | 429    | Yes, after `Retry-After` (`detail.retry_after_s`, 1 to 3 s). The serving process was at one of its in-flight limits (`detail.reason`) and ran nothing. The Python, TypeScript, Go, Rust and Ruby SDKs resend it for any op, as any 429; the Java and .NET SDKs raise it with `retry_after`.                                                                                                                                                                                                   |
| `OVERLOADED`                | 503    | Yes, after `retry_after_s` (1 s by default), on an idempotent op: a `conversation.compact` resend picks up what the failed call left (a compaction that failed before tombstoning its turns summarises again and replaces the summary it wrote), and a `conversation.delete` resend answers the session erasure the first call started while it is unfinished, and 404 once it completed. From the handler of another op it may follow a statement that wrote, so `retryable` is false there. |
| `AUTH_UNAVAILABLE`          | 503    | Yes, after `Retry-After` (5 s). The process has not loaded the token revocation list yet, or, as a [cell](../architecture/cells.md), has not read its own rows or is configured as its cell's row does not accept, or runs with `LOOM_CELL` unset on a deployment whose cell state gates it (another process behind the same address may serve the call); the op did not run, so the SDKs retry it for any op.                                                                                |
| `SCHEMA_PENDING`            | 503    | After the migration it names has run. No `Retry-After`: the wait is an operator action, not a timer.                                                                                                                                                                                                                                                                                                                                                                                          |
| `ANALYSIS_UNAVAILABLE`      | 503    | After the analyst user is written as the allowlist says; `loom doctor` (`analysis_user_failing`) names the fix. A replica whose probe has no answer from ClickHouse, or a ClickHouse short of memory, answers `OVERLOADED` instead.                                                                                                                                                                                                                                                           |
| `ASSISTANT_UNAVAILABLE`     | 503    | After native assistant configuration is valid: enablement, provider credentials, model and price must permit an answer. Health reports a configured assistant that cannot answer. With auth off, `revocation_list_unready` clears once the process next reads `loom.revoked_tokens`, and `signing_keyring_unready` once it reads `loom.signing_keys`: ask again after `Retry-After`.                                                                                                          |
| `ASSISTANT_UPSTREAM_FAILED` | 503    | By asking again explicitly: a native model or tool failed, a citation was unverified, or an answer bound was exhausted. Each answer spends model budget, so the SDKs do not resend one on their own; `retryable` is `true` from the chat route and `false` from the `assistant.ask` op, which is not idempotent, so asking again is the caller's choice.                                                                                                                                      |
| `CODED_WIDTH_MISMATCH`      | 503    | After the embedder and the vector tables agree on a width; `/v1/health` (`coded_width_mismatch`) names the fix. A `memory.set`, `bulk_set`, `update` or `knowledge.*` write left nothing behind.                                                                                                                                                                                                                                                                                              |
| `TENANCY_REFUSED`           | 503    | No: this cell's Postgres refused a write from a session of this server that lost its tenancy marker; an operator points `LOOM_PG_DSN` straight at Postgres, past any pooler, and `loom doctor` names it.                                                                                                                                                                                                                                                                                      |
| `GATEWAY_REQUIRED`          | 503    | After a setting moves the call to a listed host: a model call named a host `LOOM_INFERENCE_GATEWAY_HOSTS` does not list while `LOOM_INFERENCE_GATEWAY_REQUIRED` (or a token exchange) is on. The error names the host. A server whose saved model configuration is refused answers every data-plane request with it, naming no host, until a replacement is saved or the configuration is reset.                                                                                              |
| `EMBED_TIMEOUT`             | 503    | The SDKs retry it for idempotent ops (`memory.search` is one: three attempts by default). A raw HTTP or MCP caller retries once, straight away: the search wrote nothing. If it repeats, the embedding provider is down; back off rather than retry in a loop.                                                                                                                                                                                                                                |
| `PROVIDER_UNAVAILABLE`      | 503    | The SDKs retry it for idempotent ops (`memory.set` and `memory.ask` are). A model or embedding provider did not answer after the server's own retries, so a raw HTTP or MCP caller backs off before resending; `memory.set` and `memory.bulk_set` stored nothing.                                                                                                                                                                                                                             |
| `BACKEND_TIMEOUT`           | 504    | Only an idempotent op, and preferably a narrower request. The statement exceeded its class deadline and the server does not retry it.                                                                                                                                                                                                                                                                                                                                                         |
| `REQUEST_DEADLINE`          | 504    | Only an idempotent op: a retry is admitted with a deadline of its own. The call ran past its write deadline, so a write it was about to start was refused; the writes it made before stand.                                                                                                                                                                                                                                                                                                   |
| `INTERNAL_ERROR`            | 500    | An idempotent op, once. Report the `request_id` if it repeats.                                                                                                                                                                                                                                                                                                                                                                                                                                |
| 4xx other than 429          | 4xx    | No, unless `detail.retryable` says so: a 408 and an access refusal whose check could not run. A `LOCKED` (423) is not retryable: the user lifts the lock, and `lock_until` says when one with an end lapses. Otherwise the same request gets the same answer; fix the request, the token or the data first.                                                                                                                                                                                   |

`SCHEMA_PENDING`, `ANALYSIS_UNAVAILABLE`, `CODED_WIDTH_MISMATCH`, `GATEWAY_REQUIRED` and
`TENANCY_REFUSED` are 503s because the server cannot serve the request in its current
state, not because the request is wrong; they send no `Retry-After` since only an
operator's fix ends them, and the SDKs never resend an answer the server classes
`configuration`.
`ASSISTANT_UNAVAILABLE` is classed the same and sends no `Retry-After`. Its
`detail.reason` names the disabled assistant, missing credentials,
unknown price, missing model or unusable provider configuration. An operator fixes
configuration; the server does not provision another runtime or retry setup in the
background. The exceptions, with auth off, are `revocation_list_unready` and
`signing_keyring_unready`: the token state an answer's tool calls are checked against
is not fresh, and each clears once the process next reads its own table
(`loom.revoked_tokens` or `loom.signing_keys`) from ClickHouse, so they are classed
`dependency` with a `Retry-After` of 5 seconds (`retryable` is `false` from the
`assistant.ask` op, which is not idempotent). See [assistant setup](../operations/assistant.md).

The SDKs' default policy is under [Python SDK](./python-sdk.md#retries-and-logging) and
[TypeScript SDK](./typescript-sdk.md#retries-pacing-and-logging); the codes they never
resend are in each page's Errors section. Each op's kind is in the
[operations reference](./operations.md).

## Common errors and what to do

| Code                                | HTTP | Cause                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | What to do                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ----------------------------------- | ---- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `VALIDATION_FAILED`                 | 422  | The body fails the op's input model. `detail.errors` names each field. A body that is not JSON at all is the same code with status 400. Over MCP, a `loom_op` call for an op whose `arguments` is neither an object nor empty is this code too; it carries a `hint` and the op's arguments in place of `errors`. So is a `loom_op` help call whose `query` is not valid UTF-8 or is past the bound of a listed name; it carries a `hint` and no `errors`. A `memory.set_from_messages` that declares `source_class` while `memory_extract_declared_source_class` is off carries `detail.reason` `declared_source_class_off`, and one that declares `imported` while its namespace does not record conversations carries `logging_disabled`. A refused resolve of `knowledge.reports.update` carries `detail.reason`. A refused `knowledge.corrections.open` carries `detail.reason`: `signed_out`, or `input_not_found` with the input's `index`. A refused `knowledge.corrections.cancel` carries `detail.field`, and `detail.reason` `sensitive_text` for a reason that reads as a credential. A `code.*` call that names no namespace, where the deployment sets no default one, carries `detail.namespaces`: the code namespaces the caller can read, up to 20, read within a rate limit of the caller's own. The list is absent when they were not read (that limit is spent, or the listing could not be read); an empty list says the caller reads none. A refused `knowledge.update_metadata` `hidden_visible` carries `reason: hidden_passage_unknown` with the entry's `index`, or `hidden_visible_too_many` for more than 1,000 entries. A refused `knowledge.ingest` carries `reason: upload_or_recheck` for both or neither of `upload_id` and `recheck_hidden`, `recheck_fields` with the `fields` a recheck was sent that describe an upload, and `not_extracted` for a recheck of text no extraction checks.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | Read `detail.errors`; check field names and types against the op's schema (`/v1/api/openapi.json`, or `request_fields` in `ops.capabilities`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `VALIDATION_FAILED`                 | 422  | A `knowledge.list` that sends `cause` without `stale` carries `detail.reason` `cause_needs_stale`. A `rests_on` that names no decision carries `rests_on_invalid`, and a bare `decision:<hex>` in a list of several namespaces `rests_on_needs_namespace`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | Send `stale: true` with `cause`; name the decision as `<namespace>/decision:<hex>`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `UNKNOWN_ARGUMENT`                  | 422  | An op that changes state (any op that is not read-only) got a key that is a near miss for one of its fields (`namepsace`, `tag`), or (MCP) a `loom_op` call carried a key that holds a value and that it does not read (`op` and `arguments` for an op, `op` and `query` for help). Nothing ran.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | Use the field in `did_you_mean`; for `loom_op`, follow the refusal's `hint`: an op's arguments go under `arguments`, a help call's words under `query`. Read ops serve unknown keys instead and name them in `ignored_args`; see [HTTP API](./http-api.md#unknown-and-removed-fields).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `RUN_REQUIRED`                      | 422  | `run.intent` named no `run_id`, and the `X-Loom-Run-Id` header names no run active in the call's namespace: absent, closed or one the caller cannot reach.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | Pass `run_id`, the id `run.begin` returned ([how a call names its run](../features/runs.md#how-a-call-names-its-run)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `IDENTITY_INCOMPLETE`               | 400  | A namespace-scoped token called without `org` and `namespace`, or a `read_scope` read without the `user_id` / `session_id` it binds to. On a `code.*` op that takes a namespace, `detail.namespaces` lists the code namespaces the token can read, up to 20, read within a rate limit of the caller's own; it is absent when they were not read (that limit is spent, or the listing could not be read).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | Put the identity in the body. This is not a permissions failure; the token may be fine. On a code op, name one of `detail.namespaces`, or read them from `code.repos` when the list is absent.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `AUTH_INVALID`                      | 401  | No bearer where auth is required, a header that is not `Bearer <token>`, or a malformed, expired, revoked or unverifiable token.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | Mint or fetch a fresh token. A stale `LOOM_API_KEY` in the environment wins over `~/.loom/token`; check which one the client sends.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `AUTH_INSUFFICIENT`                 | 403  | The token's role or namespace access does not cover the op (over MCP the result carries `required_role`). The assistant's refusals carry `reason`: `org_wide`, `narrowed` or `token_expires_soon` with `left_s` ([the assistant's refusals](../architecture/assistant.md#each-callers-own-identity)). `include_hidden` from anyone but a person over HTTP, and an agent's download of an original that holds hidden text, carry `reason: include_hidden_person_only`: work from the visible text, or ask the user ([hidden text](../features/knowledge.md#hidden-text)). `knowledge.update_metadata` with `hidden_visible` from anyone but a person over HTTP carries `reason: person_only` and `refused_action: hidden_visible`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | A namespace that does not exist is refused with the same code as one the token may not read, so check the name against `namespace.list_mine` first. Then compare the op's role in the [operations reference](./operations.md) with the token (`wielded_roles` in `GET /v1/whoami`, the roles the check counts: a `platform_admin` the token does not wield counts as `writer`, and a refusal that turns on the role says why) and ask a namespace admin for a grant. A namespace-scoped token (one with `ns_roles`) is raised by minting one with the role there; a grant its subject holds there must allow the role too (for a [delegated token](../guides/tokens-and-grants.md#delegated-tokens), its creator's grant instead). A grant lets it read a repository and, where the token and any write claim name it, make a member's writes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `AUTH_INSUFFICIENT`                 | 403  | A `knowledge.update_metadata` confirm of a change the caller cannot read (a repository's code, a source or a decision) carries `detail.reason` `cannot_read_change` and names none of them.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Ask someone who can read the change to check the document.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `POLICY_FORBIDDEN`                  | 403  | A history-policy rule denied the call (`decision`, `determining_rules`, `errors`) with `LOOM_POLICY_MODE=enforce`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | Read `determining_rules`; `errors` tells "denied by policy" from "could not evaluate". See [Tokens and grants](../guides/tokens-and-grants.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `RESOURCE_NOT_FOUND`                | 404  | The addressed row, namespace or document does not exist, or is not visible to the caller.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | Check the identity tuple and key. Ops addressed only by an org-wide id answer as for a missing row (`found: false`, `updated: false`, `redacted: false`, `removed: false`) when the caller lacks the op's role on the row's namespace, rather than 404, so they never confirm it exists ([row-scoped operations](../architecture/security.md#row-scoped-operations)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `PRECONDITION_FAILED`               | 409  | `if_match_sha256` does not match the live row: another writer changed it. Under the Postgres authority, also an erasure that removed some of a snapshot's memories from the namespace while a `namespace.restore` of it ran. For an `allow` or `confirm` of two definitions (`conflicts.resolve`), an approved hash that is not the definition's live one: `detail.peer_current_sha256` is the second definition's. For `memory.copy_rule.set`, a save that names another source than the saved rule's, or a new rule in a namespace that already holds 100, or a consent to a schedule on a deployment that does not require sign-in: `detail.reason` is `unverified`. For a service account's `memory.copy_rule.run`, a rule that is not due yet: `detail.next_due` is when it is; or a deployment where scheduled and requested runs are turned off. For `knowledge.corrections.open`, one opener's input set that has had 20 attempts: `detail.reason` is `attempts_exhausted`. For `knowledge.corrections.cancel`, a correction that is closed: `detail.reason` is `state` and `detail.state` is `closed`. For `namespace.register_category`, a live category of the name when `absent` was sent, none when a hash was sent, or one whose description is not the one hashed. For `namespace.join`, a request on a restricted namespace with no admin, which nobody could approve: `detail.reason` is `no_admin`. For `knowledge.vector_search_set`, `hnsw` on a namespace that may not have an index now: `detail.reason` is `not_eligible` and the message is the sentence `knowledge.vector_search_status` answers as `refusal`. For a publish by `skill.decide`, a revision that names evidence which no longer exists: `detail.reason` is `evidence_unavailable`, with `detail.positions` and `detail.contributors`. For `code.repo_group.set`, an `if_version` that is not the live version: `detail.current_version` is the live one, 0 when no live group has the name. For `org.update`, an org deleting or deleted: `detail.reason` is `state`. For a `memory.link` re-point (`reaffirm` with `successor_key`), a `successor_key` that is not what replaced the rows at `to_key` now: `detail.reason` is `successor_changed` and `detail.successors` lists the live replacements, or `no_successor` with none. For `knowledge.ingest` with `recheck_hidden`, a document without a stored original: `detail.reason` is `no_original`. For `knowledge.draft_decide`, a draft already decided the other way: `detail.reason` is `draft_decided` and `detail.state` its state; or a draft whose text the live revision already holds: `detail.reason` is `draft_live`. | `detail.current_sha256` is the live hash. Re-read if your change depends on the new value, then resend with that hash; no separate read is needed to retry a blind overwrite. The 409 of a row graded `high` carries an empty `current_sha256` on every op: read the row by key (`memory.get` or `memory.get_by_id`, an audited read) and resend with the hash it returns; an empty `if_match_sha256` is no precondition, so never resend the empty hash. For `memory.verify`, read the row again and attest what it says: resending the returned hash attests content nobody read. For the restore (no hash), retry it: it leaves out the erased memories. For `memory.copy_rule.set` (no hash): delete the rule to change its source, or another to make room; for `unverified`, do not resend: a schedule needs a deployment that requires sign-in. For `memory.copy_rule.run` (no hash): call again at `detail.next_due`; where runs are turned off, an operator sets `LOOM_COPY_RULE_RUNS_ENABLED`. For `knowledge.corrections.open` (no hash): open a correction on other inputs. For `knowledge.corrections.cancel` (no hash): do not resend; only an open correction is cancelled. For `namespace.register_category` (no hash): list the categories again and send `absent` or the SHA-256 of the description read; an empty `if_match_sha256` checks nothing and replaces the category. For `namespace.join` (no hash): ask again once the namespace has an admin. For `knowledge.vector_search_set` (no hash): read `refusal` from `knowledge.vector_search_status` and set `hnsw` once `eligible` is true. For `skill.decide` with `evidence_unavailable` (no hash): a contributor named in `detail.contributors` saves the revision again without the entries at `detail.positions`, then a reviewer publishes the new revision; the one user of a single-user server does both. For `code.repo_group.set` (no hash): list the group again with `code.repo_group.list` and send its `version` as `if_version`, or 0 to create it. For `memory.link` (no hash): send the call again with a key from `detail.successors` as `successor_key`; for `no_successor`, send `reaffirm` without `successor_key`. For `no_original` (no hash): do not resend; ingest the file again to check it. For `knowledge.draft_decide` (no hash): do not resend; reject a `draft_live` draft with a note. |
| `PRECONDITION_FAILED`               | 409  | `detail.reason` `preview_stale`: `knowledge.legal_hold.update` or `release` was sent with `confirm` and a `preview_sha256` that no longer matches what the change lets run. `detail.would_run` holds the new counts, with no hash.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | Show the new counts to the person and preview again.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `PRECONDITION_FAILED`               | 409  | `detail.reason` `decision_changed`: a `knowledge.update_metadata` confirm entry's `seen_decision` names a version of a decision that changed since. `detail` holds the entry's `index`, the decision's `namespace` and `key`, and `version_now`; nothing of the call is stored.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | Read the decision, then confirm with `version_now`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `WRONG_CELL`                        | 409  | The org the call acts in is placed in another [cell](../architecture/cells.md) of this deployment, or in none and the caller is not scoped to it; nothing was written.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | Call the org's cell: `detail.cell` names it when this cell knows where the org is placed ('' otherwise), and `GET /cells/lookup?org=` on the router gives its cell and host; a new org reaches a cell through a request with a token of that org.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `ORG_SUSPENDED`                     | 403  | The org the call acts in is [suspended](../architecture/cells.md#suspending-an-org) in this cell's org registry, or with no router in the deployment's own org directory, or is in a state this build does not know; nothing was written. Worker passes leave the org's queued work in place until it is active again.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | Not retryable: a platform admin makes the org active again with `org.update`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `ORG_NOT_FOUND`                     | 404  | This [cell](../architecture/cells.md#the-org-registry)'s org registry, which is required there, has no row for the org the call acts in; nothing was written.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | Not retryable: a platform admin creates the org's row.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `PINNED_CONFLICT`                   | 409  | `memory.set` on a key, or close to a fact, that is pinned. A write that does not pin never replaces a pinned memory. `detail.pinned_blocker_id` names the blocking row.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | Change it with `memory.update` (keeps the pin) or `memory.set` with `pinned=true` (re-pins), or store the new fact under its own key.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `IDEMPOTENT_CONFLICT`               | 409  | An `Idempotency-Key` (or MCP `_idempotency_key`) reused with a different body for the same op and caller.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | Use a new key per distinct request. Resending the original body with the old key replays the stored answer.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `READS_LLM_FREE`                    | 409  | `memory.ask` or `code.ask` asked for a model's answer while `LOOM_READS_LLM_FREE` is on.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | Not retried: resending the same request is refused again. Ask with `allow_synthesis=false` / `synthesize=false` for the recalled evidence.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `TENANCY_REFUSED`                   | 503  | This [cell](../architecture/cells.md)'s Postgres refused a row for an org the cell holds no tenancy row for (its org triggers), or a tenancy row (its `loom.tenancy` guard), from a session not marked as one that ran the tenancy check; nothing was written.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | If a served request meets it, this process's sessions lost the marker: point `LOOM_PG_DSN` straight at Postgres, past any pooler (`loom doctor` names it); otherwise run the writer as a current Loom with `LOOM_CELL` set.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `IDEMPOTENT_IN_PROGRESS`            | 503  | The first request with this `Idempotency-Key` still runs (on any replica).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | Retry after `Retry-After` with the same key and body; the SDKs do. The retry gets the first request's answer.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `BLACKLISTED`                       | 422  | The value matches a refuse pattern registered with `blacklist.add` (`pattern_id`, `scope`, `reason`), or, with an empty `pattern_id`, the request's values are too long to check against the regexes that apply (a short value can be refused once earlier entries spent the budget): send less in one request, or remove regex patterns.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | Do not retry the value. If the pattern is wrong, an admin removes it (`blacklist.remove`). With an empty `pattern_id`, send the value in a smaller request; when the message says to shorten the value, it is too long to check even alone.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `LOCKED`                            | 423  | The row carries a `memory.lock` that refuses this write.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | Wait for `lock_until` to pass, or have a namespace admin release it with `memory.unlock`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `LEGAL_HOLD`                        | 423  | A legal hold covers a document the call would delete, move or strip of its `source:<name>` tag. `detail.held` names every held address of the call; a namespace admin's answer also names the holds (`detail.hold_ids`). `detail.namespace` is the namespace of the held documents and their holds: a move's destination when its copy would replace a held deleted document there. A call refused before it writes changes nothing. A move refused under one document's claims, by a hold placed while it ran, refuses that document alone and keeps every other document it moved (`detail.moved`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | Leave the document; a namespace admin releases the hold (`knowledge.legal_hold.release`) when the matter closes. Send a bulk call again without the addresses in `detail.held`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `RATE_LIMITED`                      | 429  | A namespace, org, subject or actor token bucket is empty for the op's class, or the org is at its cap of requests in flight, of held calls (streams, assistant answers) or of requests scanning memory vectors ([search cost per tenant](../architecture/failure-and-recovery.md#search-cost-per-tenant)), or already runs 2 knowledge.grep calls on the serving process (`reason: "grep_org_busy"`, 2 s).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | Wait `Retry-After`. Sustained 429s mean the caller needs pacing or a batch op (`memory.bulk_set`), or, at the scan cap, fewer memory searches at once in the org or a higher `LOOM_MEMORY_SEARCH_ORG_VECTOR_SLOTS`, and at the grep cap fewer knowledge.grep calls at once in the org; limits are in [HTTP API](./http-api.md#rate-limits).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `SERVER_BUSY`                       | 429  | The serving process was at one of its [in-flight limits](../operations/troubleshooting.md#requests-fail-with-server_busy) (`detail.reason`: `requests`, `held`, `body_bytes`, `upload_bytes` or `uploads`) and ran nothing.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Wait `Retry-After`. Sustained, the deployment needs more processes or higher `LOOM_MAX_IN_FLIGHT_*` limits; `loom.admission.refused_total` counts them by reason.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `OVERLOADED`                        | 503  | Every pooled ClickHouse connection of the serving process stayed busy longer than `LOOM_CH_POOL_WAIT_MS` (a statement of `code.review_brief`'s stored sections first waits for the [pool's share](../architecture/clickhouse.md#statement-classes-deadlines-and-traffic-classes) up to its class deadline and for the pool twice, 1 s apart; refused, it degrades its section with an `(OVERLOADED: …)` note, not the request), a write waited more than 5 s for its org's share of the blacklist's regex threads (refused, not stored unchecked), a budget or rate-limit update waited more than a second for another web process's, or a conversation compaction met concurrent writes to the thread's embeddings for 8 rounds, or a `conversation.delete` came while a live replica lacks session erasure (30 s) or while its caller had three session deletes unfinished (60 s), or `insights.query` ran while the replica's analysis probe had no answer from ClickHouse (5 s), or a service account's `memory.copy_rule.run` came while a live replica lacks the table that records such runs (30 s) or while another run of the rule was writing, or `namespace.register` turned a namespace's review rule on while a live replica lacks the rule's column (30 s), or a write the review rule checks came while the rule could not be read (1 s), or a write of a knowledge document waited more than 10 s for its source's claim, which another write held (`reason: "source_busy"`, 2 s; nothing was written), or every knowledge.grep slot of the serving process stayed busy longer than `LOOM_CH_POOL_WAIT_MS` (`reason: "grep_busy"`), or `knowledge.update_metadata` with `hidden_visible` or `knowledge.ingest` with `recheck_hidden` came while a live replica lacks the hidden-text review columns (`reason: "rollout_incomplete"`, 30 s). A statement also answers it when ClickHouse is short of the server's or the ClickHouse user's memory, which every query shares (code 241, not a statement's own cap; 5 s).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | Retry after `retry_after_s` on an idempotent op; from the handler of another op `retryable` is false, since it may follow a statement that wrote. From `conversation.compact`, the work done so far stays: resend once the thread's writes settle. Repeated across callers, the deployment needs more capacity, has a slow query holding connections or a statement that takes ClickHouse's memory; see [Troubleshooting](../operations/troubleshooting.md#requests-fail-with-backend_timeout-or-overloaded).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `BACKEND_TIMEOUT`                   | 504  | A ClickHouse statement ran past its class deadline (by default reads 30 s, writes 60 s, DDL 300 s: `LOOM_CH_TIMEOUT_READ_S`, `_WRITE_S`, `_DDL_S`); `detail.statement_class` and `timeout_s` say which.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | Narrow the request (a smaller `top_k`, a namespace or path filter). Retry only an idempotent op.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `REQUEST_DEADLINE`                  | 504  | A write the call was about to start came past its write deadline, 600 s after the check that admitted it ([the write deadline](../architecture/failure-and-recovery.md#the-write-deadline)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | Retry an idempotent op; split a long call into shorter ones.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `SCHEMA_PENDING`                    | 503  | The call needs a table from a migration this build carries but the database has not applied (`table`, `migration`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | An operator runs `loom migrate` (or restarts with `LOOM_BOOT_MIGRATE=true`); see [Upgrades](../operations/upgrades.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `HOLDS_UNREADABLE`                  | 503  | The namespace's legal holds could not be read, so every document of it is held. Nothing was changed, unless a move met it under one document's claims: that document stays, and every other document the call moved stays moved (`detail.moved`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Retry after `retry_after_s`, without the documents a move names in `detail.moved`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `EMBED_TIMEOUT`                     | 503  | The embedding provider did not answer a search's query embedding within `LOOM_MEMORY_SEARCH_EMBED_BOUND_S` on any attempt (`LOOM_MEMORY_SEARCH_EMBED_BOUND_RETRIES`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | A raw HTTP or MCP caller retries once; an SDK caller has already retried, so it backs off. Repeated, the provider is slow or down: the log's `search embed exceeded` warnings and `loom.agent_events` rows with this code show it (a hung provider sets no health flag); see [Troubleshooting](../operations/troubleshooting.md#searches-fail-with-503-embed_timeout).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `PROVIDER_UNAVAILABLE`              | 503  | A model or embedding provider did not answer after the client's own retries (`LOOM_LLM_RETRY_ATTEMPTS`, `LOOM_EMBEDDING_RETRY_ATTEMPTS`): no connection, a timeout, or a status the client retries (a rate limit or a 503, for example). Raised where the op cannot answer without the call, such as `memory.set`'s embedding or `memory.ask`'s synthesis; `provider` and `model` name the call.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | Back off and resend; an SDK caller of an idempotent op has already resent. Repeated, the provider is down or out of quota: the `loom.agent_events` rows with this code name the provider, the model, the status it answered and the error code it gave (such as `insufficient_quota`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `UNKNOWN_OP`, `OP_NOT_ON_MCP` (MCP) | —    | `loom_op` named an op that does not exist or is not reachable on this connection, or a hidden op was called over MCP.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | Use the suggestion in the result (`did_you_mean`, `instead`), or `loom_op {"op": "help", "query": "<words>"}` to list ops.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |

## How the entries below are generated

`scripts/codegen/docs_reference.py` (`render_errors`) renders one entry per code, headed
by the code so its lowercase form is the anchor the `Link` header names:

- **Typed errors**: every `LoomServerError` subclass under `server/`, with its HTTP
  status (fixed by the class), the class and the first sentence of its docstring.
- **Other codes**: every `"code": "X"` dictionary entry and `code="X"` keyword
  argument under `server/` that is not a typed error, with the modules that
  contain it. This catches per-op codes (tracker source registration answers
  `HOST_REFUSED`, `CREDENTIAL_NOT_READONLY` or `CONTRACT_FAILED`, for example)
  that a hand-written list would miss. Because the scan is syntactic, it also
  lists a few codes the server records on its own ledger rather than sending
  (`HANDLER_HTTP_ERROR`), and codes answered outside the op endpoints (sign-up,
  OAuth, admin routes).
- A code the "Common errors" table above covers links back to it.

Each op documents its own codes in its description; they all use the envelope
above.

## Error codes

<!-- BEGIN GENERATED: errors -->
<!-- Generated by `python scripts/codegen/docs_reference.py`; edit the source, not this region. -->
<!-- prettier-ignore-start -->

Each code below is an anchor: `errors.md#<code in lowercase>` is the address an HTTP error's `Link` header names.

#### `ACTIVITY_UNAVAILABLE`

Raised in `server/memory/app/profile.py`.

#### `ADMINISTRATION_UNPROVISIONED`

Raised in `server/router/app.py`. Category `configuration`, retryable: no.

#### `ADMISSION_CONTENDED`

HTTP 503, raised as `server.memory.store.pg_memory.AdmissionContendedError`. 503 — commits kept landing in this write's scope faster than it could re-check against them. Category `capacity`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing.

#### `AMBIGUOUS_KEY`

Raised in `server/memory/app/update.py`.

#### `ANALYSIS_UNAVAILABLE`

HTTP 503, raised as `server.core.errors.AnalysisUnavailableError`. `insights.query` cannot run on this replica: the probe each process runs on an interval found, or a statement's login met, the analyst ClickHouse user missing, wider than the allowlist, or refusing… Category `configuration`, retryable: no.

#### `ASSISTANT_SELF_CALL`

HTTP 403, raised as `server.core.errors.AssistantSelfCallError`. An assistant answer's own token, or a token delegated from one, asked the assistant: the assistant never calls itself (docs/architecture/assistant.md). Category `auth`, retryable: no.

#### `ASSISTANT_UNAVAILABLE`

HTTP 503, raised as `server.core.errors.AssistantUnavailableError`. The native assistant cannot answer: it is disabled, lacks a provider, model, price or credentials, has a zero answer ceiling, or uses a route Loom refuses while the inference gateway is required. Category `configuration`, retryable: no.

#### `ASSISTANT_UPSTREAM_FAILED`

HTTP 503, raised as `server.core.errors.AssistantUpstreamError`. The native assistant could not complete its answer: a model or tool failed, a citation was unverified, or an answer budget was exhausted. Category `dependency`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing.

#### `AS_OF_AMBIGUOUS`

HTTP 422, raised as `server.core.errors.AsOfAmbiguousError`. 422 — a read of the past names its record time twice: `known_as_of` with `as_of_basis="knowledge_time"`, or `version` with `known_as_of` or `as_of`. Category `input`, retryable: no.

#### `AUTH_INSUFFICIENT`

HTTP 403, raised as `server.core.errors.AuthInsufficientError`. A public 403 that remains catchable as ``PermissionError`` internally. Category `auth`, retryable: no; when the check could not run, `dependency` and yes ([the error envelope](#the-error-envelope-over-http)). What to do: [common errors](#common-errors-and-what-to-do).

#### `AUTH_INVALID`

Raised in `server/auth/bearer.py`, `server/auth/delegation.py`, `server/auth/login.py`, `server/transport/tenancy_gate.py`. Category `auth`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `AUTH_UNAVAILABLE`

Raised in `server/auth/bearer.py`, `server/transport/mcp_auth.py`, `server/transport/model_maintenance.py`, `server/transport/tenancy_gate.py`.

#### `BACKEND_TIMEOUT`

HTTP 504, raised as `server.core.errors.BackendTimeoutError`. 504 — a ClickHouse statement ran past its class deadline (reads 30 s, writes 60 s, DDL 300 s). Category `dependency`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing. What to do: [common errors](#common-errors-and-what-to-do).

#### `BACKEND_UNAVAILABLE`

HTTP 503, raised as `server.core.errors.BackendUnavailableError`. 503 — ClickHouse, the document bucket, a cell's tenancy read or placement, the router's directory or git failed, an `at_commit` read's mirror is not ready, or a session-protection proof was not read. Category `dependency`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing.

#### `BAD_BRANCH`

Raised in `server/code/app/repo_admin.py`.

#### `BAD_BRIEF_KEY`

Raised in `server/memory/app/session_brief.py`.

#### `BAD_CLASSIFICATION`

Raised in `server/code/app/repo_admin.py`.

#### `BAD_CONFIG`

HTTP 422, raised as `server.core.errors.BadConfigError`. 422 — a document source's config or items it cannot use, or a change it cannot make; the message, Loom's own, names what to fix. Category `input`, retryable: no.

#### `BAD_CONSTRAINT`

Raised in `server/memory/app/records.py`.

#### `BAD_CURSOR`

Raised in `server/memory/app/recall.py`.

#### `BAD_ENUM_FIELD`

Raised in `server/memory/app/records.py`.

#### `BAD_FIELD_NAME`

Raised in `server/memory/app/records.py`, `server/memory/store/record_query.py`.

#### `BAD_FIELD_VALUE`

Raised in `server/memory/domain/record_values.py`.

#### `BAD_INPUT`

Raised in `server/tracker/app/sources.py`.

#### `BAD_JOIN_POLICY`

Raised in `server/code/app/repo_admin.py`.

#### `BAD_KIND`

Raised in `server/knowledge/app/sources.py`.

#### `BAD_LINK`

Raised in `server/knowledge/app/sources.py`.

#### `BAD_MAPPING`

Raised in `server/tracker/app/sources.py`.

#### `BAD_NAME`

Raised in `server/knowledge/app/assigned_sources.py`, `server/knowledge/app/sources.py`, `server/tracker/app/sources.py`.

#### `BAD_NAMESPACE`

Raised in `server/tracker/app/sources.py`.

#### `BAD_ORG`

Raised in `server/tracker/app/sources.py`.

#### `BAD_PATTERN`

Raised in `server/memory/app/context_offload.py`.

#### `BAD_REPO`

Raised in `server/code/app/repo_admin.py`, `server/tracker/app/sources.py`.

#### `BAD_REQUEST`

Raised in `server/transport/mcp_refusals.py`.

#### `BAD_SHA`

Raised in `server/code/app/bisect.py`.

#### `BAD_TIME`

Raised in `server/code/app/bisect.py`, `server/code/app/symbol_history.py`, `server/code/domain/time_window.py`.

#### `BLACKLISTED`

Raised in `server/memory/app/blacklist_guard.py`. What to do: [common errors](#common-errors-and-what-to-do).

#### `BLACKLIST_PATTERN_INVALID`

Raised in `server/memory/app/blacklist.py`.

#### `BLOB_GONE`

Raised in `server/knowledge/app/download_routes.py`, `server/knowledge/app/source_downloads.py`.

#### `BLOCK_PROMOTION_REFUSED`

Raised in `server/memory/app/promote.py`.

#### `BRIEF_KEY_REQUIRED`

Raised in `server/memory/app/session_brief.py`.

#### `BRIEF_REVISION_MISMATCH`

Raised in `server/memory/app/session_brief.py`.

#### `BRIEF_SELECTOR_REQUIRED`

Raised in `server/memory/app/session_brief.py`.

#### `CATEGORY_NOT_FOUND`

Raised in `server/memory/app/ops.py`.

#### `CELL_FULL`

HTTP 409, raised as `server.core.errors.CellFullError`. 409 — `org.create` found every cell it may place the new org on closed, not attached, or at its placement limit (`loom cell limit`); the message names each cell and why. Category `configuration`, retryable: no.

#### `CELL_NOT_READY`

Raised in `server/router/app.py`. Category `configuration`, retryable: no.

#### `CHAR_LIMIT_EXCEEDED`

Raised in `server/memory/app/bulk_rows.py`, `server/memory/app/update.py`, `server/memory/app/write.py`.

#### `CHECKS_REQUIRED`

HTTP 409, raised as `server.core.errors.ChecksRequiredError`. 409 — a write holds new served text under a memory key or a document address a required regression suite covers, and the suite holds no satisfied checks for that exact text at its current revision. Category `input`, retryable: no.

#### `CLAIM_LOST`

HTTP 409, raised as `server.core.errors.ClaimLostError`. 409 — the turn a worker subject claimed on a document source is no longer its own: the turn ran past its bound, the source's registration was rewritten (changed, paused or removed), the claim is not… Category `input`, retryable: no.

#### `CLIENT_DISCONNECTED`

Raised in `server/transport/http.py`.

#### `CODED_WIDTH_MISMATCH`

HTTP 503, raised as `server.core.errors.CodedWidthMismatchError`. 503 — a vector in the write is not the width its `Quantized` column was created at, so ClickHouse would refuse the insert. Category `configuration`, retryable: no.

#### `COLLECTION_NAME_TAKEN`

HTTP 409, raised as `server.core.errors.CollectionNameTakenError`. 409 — no name could be had: the one asked for is used or was a deleted collection's (`deleted`), or every name a title derives is taken; `suggestion` is a free name when one was found, else ''. Category `input`, retryable: no.

#### `CONFIG_DRIFT`

Raised in `server/transport/model_maintenance.py`. Category `capacity`, retryable: yes.

#### `CONFIRM_CANONICAL_KEY_MISMATCH`

Raised in `server/memory/app/dedup.py`.

#### `CONFIRM_DUPLICATE_URI_MISMATCH`

Raised in `server/knowledge/app/dedup.py`.

#### `CONFIRM_REQUIRED`

Raised in `server/code/app/repo_admin.py`, `server/knowledge/app/legal_holds.py`, `server/knowledge/app/sources.py`, `server/tracker/app/sources.py`.

#### `CONFIRM_SUBJECT_MISMATCH`

Raised in `server/memory/app/handlers.py`.

#### `CONFIRM_THREAD_ID_MISMATCH`

Raised in `server/knowledge/app/conversations.py`.

#### `CONNECTION_UNAVAILABLE`

Raised in `server/knowledge/app/connected_accounts.py`, `server/knowledge/app/connected_sources.py`.

#### `CONSTRAINT_VIOLATION`

Raised in `server/memory/domain/record_values.py`.

#### `CONTRACT_FAILED`

Raised in `server/tracker/app/sources.py`.

#### `CONTROL_UPGRADE_REQUIRED`

Raised in `server/router/app.py`.

#### `CREDENTIAL_NOT_READONLY`

Raised in `server/tracker/app/sources.py`.

#### `CREDENTIAL_READONLY_MODE`

Raised in `server/tracker/app/sources.py`.

#### `CREDENTIAL_REFUSED`

Raised in `server/knowledge/app/connected_sources.py`, `server/knowledge/app/crawl_sources.py`, `server/knowledge/app/sources.py`.

#### `CROSS_SITE_REQUEST`

Raised in `server/main.py`.

#### `CURSOR_FILTERS_CHANGED`

HTTP 422, raised as `server.core.errors.CursorFiltersChangedError`. 422 — the `cursor` of a paged read (`knowledge.search`, `code.agent_sessions`, `code.session_timeline`, `entity.history`) was made for another query or filters: send those, or start again without it. Category `input`, retryable: no.

#### `CURSOR_INVALID`

HTTP 422, raised as `server.core.errors.CursorInvalidError`. 422 — the `cursor` of a paged read (`knowledge.search`, `code.agent_sessions`, `code.session_timeline`, `entity.history`) cannot be read as one this op issued: start again without a cursor. Category `input`, retryable: no.

#### `CURSOR_NEEDS_ORDER_RECENT`

HTTP 422, raised as `server.core.errors.CursorNeedsOrderRecentError`. 422 — a `knowledge.search` sends a `cursor` without `order: "recent"`: only a search ordered by date is paged. Category `input`, retryable: no.

#### `CURSOR_ORDER_CHANGED`

HTTP 422, raised as `server.core.errors.CursorOrderChangedError`. 422 — the `cursor` of a `knowledge.list` was issued for another order of the list: under the other `order`, or by a list by time and sent with `delimiter` to list a folder in path order. Category `input`, retryable: no.

#### `CURSOR_VERSION_UNKNOWN`

HTTP 422, raised as `server.core.errors.CursorVersionUnknownError`. 422 — the `cursor` of a paged read (`knowledge.search`, `code.agent_sessions`, `code.session_timeline`, `entity.history`) was issued in a form this build does not read: start again without a cursor. Category `input`, retryable: no.

#### `DATE_RANGE_EMPTY`

HTTP 422, raised as `server.core.errors.DateRangeEmptyError`. 422 — a read names `until` earlier than `since`, a date range that holds no document or memory row: swap the two bounds. Category `input`, retryable: no.

#### `DEDUP_PAIR_NOT_FOUND`

Raised in `server/memory/app/dedup.py`.

#### `DEFAULT_NAMESPACE_REFUSED`

Raised in `server/code/domain/index/repos.py`.

#### `DEFINITION_CEILING`

HTTP 409, raised as `server.core.errors.DefinitionCeilingError`. 409 — the promotion would leave the namespace past `memory_shared_definitions_max` shared definitions: at the ceiling, demote one to add a new key; past it, demote until at most that many remain. Category `input`, retryable: no.

#### `DEFINITION_NAME_TAKEN`

HTTP 409, raised as `server.core.errors.DefinitionNameTakenError`. 409 — another shared definition holds this term or an alias; `conflicting_keys` names those definitions and `names` the folded names they hold. Category `input`, retryable: no.

#### `DEFINITION_PROMOTION_REFUSED`

HTTP 422, raised as `server.core.errors.DefinitionPromotionRefusedError`. 422 — a definition is promoted only from its live namespace-wide row under a `definition/` key, to that same key, and a row of another type is never promoted under a `definition/` key. Category `input`, retryable: no.

#### `DEPENDS_ON_NOT_LINKED`

HTTP 500, raised as `server.core.errors.DependsOnNotLinkedError`. 500, or the failed write's own server status (503 when ClickHouse did not answer or timed out) — `decision.record` recorded the decision, and the edges to some of its `depends_on` keys were not… Category `dependency`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing.

#### `DIRECTORY_RECONCILING`

HTTP 409, raised as `server.core.errors.DirectoryReconcilingError`. 409 — the cell an org is placed on has not read the router's org directory to its end since its last control claim or a directory restore, so the directory writes no row of its orgs yet; the message… Category `capacity`, retryable: yes.

#### `DOMAIN_CLAIMED`

HTTP 409, raised as `server.core.errors.DomainClaimedError`. 409 — another org verified this mail domain (docs/architecture/cells.md, "Platform sign-in"): one org holds a domain. Category `input`, retryable: no.

#### `DRAFT_LIMIT`

HTTP 409, raised as `server.core.errors.DraftLimitError`. 409 — an agent's text write under Agent drafts that would hold one draft too many: 20 waiting drafts per author in a namespace (`reason: author_drafts_max`) or 100 in the namespace… Category `input`, retryable: no.

#### `DRAFT_OUTDATED`

HTTP 409, raised as `server.core.errors.DraftOutdatedError`. 409 — a person's publish of a document draft that a newer revision overtook, or whose document was deleted, after the draft was made. Category `input`, retryable: no.

#### `DUPLICATE_FIELD`

Raised in `server/memory/app/records.py`.

#### `EMAIL_IN_USE`

Raised in `server/auth/self_signup.py`.

#### `EMBEDDING_KEY_CONFLICT`

Raised in `server/knowledge/app/conversations.py`.

#### `EMBED_TIMEOUT`

HTTP 503, raised as `server.core.errors.EmbedTimeoutError`. 503 — the query embedding did not answer within `memory_search_embed_bound_s` on any attempt. Category `dependency`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing. What to do: [common errors](#common-errors-and-what-to-do).

#### `EMPTY_PREDICATE`

Raised in `server/memory/store/record_query.py`.

#### `ENTRY_LEASE_NOT_HELD`

HTTP 409, raised as `server.code.app.ingest.EntryLeaseNotHeld`. The pass that built this upload no longer holds its entry's lease: another pass may be indexing the entry, so its batch must not complete. Category `input`, retryable: no.

#### `ENUM_VIOLATION`

Raised in `server/memory/domain/record_values.py`.

#### `ERASURE_RUNNING`

HTTP 409, raised as `server.core.errors.ErasureRunningError`. 409 — an erasure that will still run covers the namespace: a document source added or updated now would outlast it, since its first step may already have read the namespace's sources. Category `capacity`, retryable: yes.

#### `EXPIRED`

Raised in `server/memory/app/amend.py`, `server/memory/app/update.py`.

#### `EXTRACTION_FAILED`

Raised in `server/memory/app/extract/handler.py`.

#### `EXTRACTION_QUEUE_UNAVAILABLE`

Raised in `server/memory/app/extract/handler.py`.

#### `FORBIDDEN`

Raised in `server/memory/app/verify.py`.

#### `GATEWAY_REQUIRED`

HTTP 503, raised as `server.core.errors.GatewayRequiredError`. 503 — a model call named a host LOOM_INFERENCE_GATEWAY_HOSTS does not list while the gateway is required (`LOOM_INFERENCE_GATEWAY_REQUIRED`, or a workload token); the message names the host. Category `configuration`, retryable: no.

#### `GLOSSARY_NEEDS_LEXICAL`

HTTP 422, raised as `server.core.errors.GlossaryNeedsLexicalError`. 422 — a `knowledge.search` sends `glossary` with `search_mode: "semantic"`: send `"hybrid"` or `"lexical"`, or leave `glossary` out. Category `input`, retryable: no.

#### `GLOSSARY_ORDER_RECENT`

HTTP 422, raised as `server.core.errors.GlossaryOrderRecentError`. 422 — a `knowledge.search` sends `glossary` with `order: "recent"`: send `order: "relevance"`, or leave `glossary` out. Category `input`, retryable: no.

#### `GRANT_BUSY`

HTTP 503, raised as `server.core.errors.GrantBusyError`. 503 — the call lost a race on a row it changes: another change held the grant, account or bot past the wait, changed it after the call read it, or moved the bot to another org; send it again. Category `capacity`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing.

#### `GRANT_WOULD_DOWNGRADE`

HTTP 409, raised as `server.core.errors.GrantWouldDowngradeError`. 409 — `grants.create` asked for a role below the subject's current active grant on that namespace. Category `input`, retryable: no.

#### `HANDLER_HTTP_ERROR`

Raised in `server/transport/http.py`.

#### `HIGH_SENSITIVITY_PROMOTION_REFUSED`

Raised in `server/memory/app/promote.py`.

#### `HOLDS_UNREADABLE`

HTTP 503, raised as `server.core.errors.HoldsUnreadableError`. 503 — the namespace's legal holds could not be read, so every document of it is held: nothing was changed, unless a move met it under one document's claims: that document stays, and every other… Category `dependency`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing. What to do: [common errors](#common-errors-and-what-to-do).

#### `HOST_REFUSED`

Raised in `server/tracker/app/sources.py`.

#### `IDEMPOTENT_CONFLICT`

Raised in `server/transport/http.py`, `server/transport/mcp_call.py`. What to do: [common errors](#common-errors-and-what-to-do).

#### `IDEMPOTENT_IN_PROGRESS`

Raised in `server/transport/http.py`, `server/transport/mcp_call.py`. Category `capacity`, retryable: yes. What to do: [common errors](#common-errors-and-what-to-do).

#### `IDEMPOTENT_TAKEN_OVER`

HTTP 503, raised as `server.memory.store.pg_memory.IdempotencyFenced`. 503 — this request's idempotency claim is no longer its own: a retry with the key took it over, or an erasure in the org fenced it. Category `capacity`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing.

#### `IDENTITY_INCOMPLETE`

HTTP 400, raised as `server.core.errors.IdentityIncompleteError`. A scoped token was presented without org+namespace in the request body. Category `input`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `IDENTITY_INDEX_OFF`

Raised in `server/router/identity.py`.

#### `INDEXED_ELSEWHERE`

Raised in `server/code/app/admin.py`, `server/code/app/ingest.py`, `server/code/app/repo_admin.py`.

#### `INTEGRATION_NOT_CONFIGURED`

Raised in `server/insights/app/admin_routes.py`. Category `configuration`, retryable: no.

#### `INTERNAL_ERROR`

HTTP 500, raised as `server.core.errors.LoomServerError`. Base class. Category `internal`, retryable: no.

#### `INVALID_AGG`

Raised in `server/memory/app/query.py`.

#### `INVALID_EMAIL`

Raised in `server/auth/self_signup.py`, `server/identity/app/org_signup.py`.

#### `INVALID_FORMAT`

Raised in `server/memory/app/profile.py`.

#### `INVALID_IDENTIFIER`

Raised in `server/memory/app/query.py`.

#### `INVALID_SCOPE`

Raised in `server/memory/app/profile.py`.

#### `KEY_HOLDS_FACT`

Raised in `server/memory/app/write.py`.

#### `KNOWN_AS_OF_IN_FUTURE`

HTTP 422, raised as `server.core.errors.KnownAsOfInFutureError`. 422 — a read of the past names a record time later than now by more than the clock tolerance; the message names the field. Category `input`, retryable: no.

#### `LEGAL_HOLD`

HTTP 423, raised as `server.core.errors.LegalHoldError`. 423 — a legal hold preserves a document the call would delete, move or strip of its source:* tags (knowledge.delete, knowledge.bulk_delete, knowledge.move, knowledge.source.exclude… Category `input`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `LOCKED`

HTTP 423, raised as `server.core.errors.DocumentLockedError`. 423 — nothing was stored because what the call changes is locked: a memory under a lock (only its user unlocks it), a document mirrored from a repository file (edit that file and commit), or a… Category `input`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `MAIL_UNAVAILABLE`

Raised in `server/identity/app/org_signup.py`.

#### `MAPPING_FAILED`

Raised in `server/tracker/app/sources.py`.

#### `MISDIRECTED_REQUEST`

Raised in `server/main.py`.

#### `MISSING_IDENTITY_FIELD`

Raised in `server/memory/app/decision.py`, `server/memory/app/records.py`.

#### `MISSING_REQUIRED_FIELD`

Raised in `server/memory/domain/record_values.py`.

#### `MISSING_SCOPE`

Raised in `server/memory/app/handlers.py`.

#### `MODEL_CALLS_DISABLED`

HTTP 403, raised as `server.llm.customer.ModelCallsDisabled`. The org's admin switched its model calls off: nothing is sent for it. Category `configuration`, retryable: no.

#### `MODEL_CALL_DEFERRED`

HTTP 503, raised as `server.core.errors.ModelCallDeferred`. 503 — the inference gateway asked the call's identity to wait for `retry_after_s`, its `Retry-After`. Category `capacity`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing.

#### `MODEL_CALL_REFUSED`

HTTP 403, raised as `server.core.errors.ModelCallRefused`. 403 — the inference gateway refused the call for the identity it was made for: that identity's refusal, not the provider's failure. Category `auth`, retryable: no.

#### `MODEL_CALL_UNATTRIBUTED`

HTTP 500, raised as `server.llm.customer.Unattributed`. A model call with no customer to bill: a caller that set none (a job that did not name the org of its rows). Category `internal`, retryable: no.

#### `MODEL_CHANGE_IN_PROGRESS`

Raised in `server/transport/model_maintenance.py`. Category `capacity`, retryable: yes.

#### `MODEL_VALIDATION_FAILED`

Raised in `server/insights/app/provider_activation.py`.

#### `NAMESPACE_CLAIMED`

Raised in `server/auth/self_signup.py`.

#### `NAMESPACE_HAS_ADMIN`

Raised in `server/insights/app/admin_routes.py`.

#### `NAMESPACE_HOLDS_ASSIGNED_SOURCE`

HTTP 409, raised as `server.core.errors.NamespaceHoldsAssignedSourceError`. 409 — the namespace holds a document source assigned to its agent's worker subject, so the agent does not lend it to another agent: who reads those copies is not widened in Loom. Category `input`, retryable: no.

#### `NAMESPACE_INACTIVE`

Raised in `server/knowledge/app/sources.py`.

#### `NAMESPACE_NOT_ACCESSIBLE`

Raised in `server/transport/mcp_auth.py`. Category `auth`, retryable: no; when the check could not run, `dependency` and yes ([the error envelope](#the-error-envelope-over-http)).

#### `NAMESPACE_NOT_FOUND`

Raised in `server/identity/app/claim_release.py`, `server/insights/app/admin_routes.py`.

#### `NAMESPACE_TAKEN`

Raised in `server/tracker/app/sources.py`.

#### `NOT_A_QUESTION_INBOX`

HTTP 422, raised as `server.core.errors.NotAQuestionInboxError`. 422 — `question.ask`'s `to` names an inbox (`inbox`) whose name does not start with `questions-`. Category `input`, retryable: no.

#### `NOT_A_REPO`

Raised in `server/code/app/index/repo_registry.py`, `server/code/app/repo_admin.py`.

#### `NOT_A_SOURCE`

Raised in `server/tracker/app/sources.py`.

#### `NOT_A_TRACKER_NAMESPACE`

Raised in `server/code/app/repo_admin.py`.

#### `NOT_FOUND`

Raised in `server/identity/app/me_service_accounts.py`, `server/knowledge/app/download_routes.py`, `server/knowledge/app/source_downloads.py`, `server/knowledge/app/writes.py`, `server/memory/app/blacklist.py`.

#### `NOT_IN_LEDGER`

Raised in `server/code/app/review_brief.py`.

#### `NO_CELL`

Raised in `server/router/app.py`. Category `configuration`, retryable: no.

#### `NO_FIELDS_PROVIDED`

Raised in `server/knowledge/app/conversations.py`.

#### `NO_OPERATOR_CREDENTIAL`

Raised in `server/router/app.py`. Category `configuration`, retryable: no.

#### `NO_ROOT_SECRET`

Raised in `server/knowledge/app/sources.py`.

#### `NO_SIGNING_KEY`

HTTP 503, raised as `server.auth.keyring.NoSigningKey`. Kid `default` is retired (or the root secret signs neither HS256 nor RS256) and no keyring key is active here: nothing can be signed until an operator acts, so it carries no Retry-After. Category `configuration`, retryable: no.

#### `NO_SUCH_CELL`

Raised in `server/router/app.py`. Category `input`, retryable: no.

#### `ONE_REPO_REQUIRED`

HTTP 422, raised as `server.core.errors.OneRepoRequiredError`. 422 — `run.active` was sent `pr_number` with no entry in `repos`, or with several: name exactly the one repository the pull request belongs to. Category `input`, retryable: no.

#### `OP_NOT_ON_MCP`

Raised in `server/transport/mcp_call.py`, `server/transport/mcp_op.py`.

#### `ORDER_RECENT_NEEDS_A_WORD`

HTTP 422, raised as `server.core.errors.OrderRecentNeedsAWordError`. 422 — a `knowledge.search` asks for `order: "recent"` with a query that holds no word to match and no `contains`: add one, or read documents by date with `knowledge.list`. Category `input`, retryable: no.

#### `ORDER_RECENT_NEEDS_LEXICAL`

HTTP 422, raised as `server.core.errors.OrderRecentNeedsLexicalError`. 422 — a `knowledge.search` asks for `order: "recent"` in a mode with a vector leg: set `search_mode` to `"lexical"`. Category `input`, retryable: no.

#### `ORDER_RECENT_NO_RERANK`

HTTP 422, raised as `server.core.errors.OrderRecentNoRerankError`. 422 — a `knowledge.search` asks for `order: "recent"` with a reranker or with `narrow_spans`: leave both out, or send `order: "relevance"`. Category `input`, retryable: no.

#### `ORG_DELETE_GRACE`

HTTP 409, raised as `server.core.errors.OrgDeleteGraceError`. 409 — `org.delete` names an org suspended less than `LOOM_ORG_DELETE_GRACE_DAYS` ago, with no `immediate` (docs/architecture/cells.md, "Deleting an org"). Category `input`, retryable: no.

#### `ORG_EXISTS`

HTTP 409, raised as `server.core.errors.OrgExistsError`. 409 — `org.create` names an org the org directory holds from another create request, an org placed before the directory registered it, or another spelling of a placed org's name; with no router, a… Category `input`, retryable: no.

#### `ORG_MISMATCH`

Raised in `server/transport/mcp_auth.py`. Category `auth`, retryable: no.

#### `ORG_NAME_RETIRED`

HTTP 409, raised as `server.core.errors.OrgNameRetiredError`. 409 — `org.create`, a sign-up or an import names an org that was deleted or is being deleted: a deleted org's name is never used again (docs/architecture/cells.md, "Deleting an org"). Category `input`, retryable: no.

#### `ORG_NOT_FOUND`

HTTP 404, raised as `server.core.errors.OrgNotFoundError`. 404 — the org a call acts in has no row in this cell's org registry, which is required here (docs/architecture/cells.md, "The org registry"). Category `input`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `ORG_NOT_PLACED`

Raised in `server/router/identity.py`, `server/router/orgs.py`.

#### `ORG_NOT_SUSPENDED`

HTTP 409, raised as `server.core.errors.OrgNotSuspendedError`. 409 — `org.delete` names an org that is not suspended: a platform admin suspends an org with org.update before deleting it (docs/architecture/cells.md, "Deleting an org"). Category `input`, retryable: no.

#### `ORG_REGISTRY_REQUIRED`

HTTP 409, raised as `server.core.errors.OrgRegistryRequiredError`. 409 — `org.delete` on a first cell whose org registry is not required yet: a deleted org has no live row, and only a required registry refuses an org with none (docs/architecture/cells.md, "The org… Category `input`, retryable: no.

#### `ORG_REGISTRY_UNAVAILABLE`

HTTP 503, raised as `server.core.errors.OrgRegistryUnavailableError`. 503 — the org ops need the router's org directory, which the first cell of a router serves (`LOOM_CELL` set, under the Postgres authority), and an org's own cell for its `remove_org_admin`. Category `configuration`, retryable: no.

#### `ORG_SIGNUP_DISABLED`

Raised in `server/identity/app/org_signup.py`.

#### `ORG_SIGNUP_NEEDS_QUOTA`

Raised in `server/identity/app/org_signup.py`.

#### `ORG_SUSPENDED`

HTTP 403, raised as `server.core.errors.OrgSuspendedError`. 403 — the org a call acts in is not active in this cell's org registry, or with no router in the deployment's own org directory: suspended, or in a state this build does not know… Category `auth`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `ORG_TOO_LONG`

Raised in `server/router/app.py`. Category `input`, retryable: no.

#### `OVERLOADED`

HTTP 503, raised as `server.core.errors.OverloadedError`. 503 — too busy, retry: a namespace's document-source lease, definition-promotion or credit-retraction claim, the ClickHouse pool or its streams, ClickHouse's shared memory, the process's Postgres… Category `capacity`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing. What to do: [common errors](#common-errors-and-what-to-do).

#### `OVERRIDE_NOT_STORED`

HTTP 409, raised as `server.core.runtime_overrides.OverrideNotStoredError`. 409 — ClickHouse refused to store the override (a read-only user, for example), so no process changed; the server log has the reason. Category `configuration`, retryable: no.

#### `OWNER_CLAIM_SPENT`

HTTP 409, raised as `server.core.errors.OwnerClaimSpentError`. 409 — an org's owner claim was redeemed, expired or reissued before this redeem spent it (docs/architecture/cells.md, "Owner claims"). Category `input`, retryable: no.

#### `PASSWORD_LOGIN_SSO`

Raised in `server/auth/login.py`, `server/auth/org_claims.py`.

#### `PAST_TIME_UNSUPPORTED`

HTTP 422, raised as `server.core.errors.PastTimeUnsupportedError`. 422 — the request carries a time field (`known_as_of`, `as_of`, `as_of_basis`) the op cannot honour, or combines one with an argument that only today's state answers. Category `input`, retryable: no.

#### `PAYLOAD_TOO_LARGE`

HTTP 413, raised as `server.core.admission.PayloadTooLargeError`. 413 — the request body needs more memory than this server process admits for one body (`limit_bytes`: its body pool less the tenant reserve); no retry would admit it. Category `input`, retryable: no.

#### `PERSONAL_NAMESPACE`

Raised in `server/identity/app/namespace.py`, `server/knowledge/app/sources.py`.

#### `PINNED_CONFLICT`

Raised in `server/knowledge/app/correction_plan.py`, `server/memory/app/set_commit.py`, `server/memory/app/update.py`, `server/memory/app/write.py`. What to do: [common errors](#common-errors-and-what-to-do).

#### `POLICY_FORBIDDEN`

HTTP 403, raised as `server.identity.app.policy_gate.PolicyForbiddenError`. 403 with the decision attached: which rules denied, per-leaf values, and any evaluation errors — "denied by policy" and "denied because the check could not run" are distinguishable by `errors`. Category `auth`, retryable: no; when the check could not run, `dependency` and yes ([the error envelope](#the-error-envelope-over-http)). What to do: [common errors](#common-errors-and-what-to-do).

#### `POSTGRES_REFUSED`

HTTP 500, raised as `server.core.pg.PostgresRefusedError`. 500 — Postgres refused a statement with a data or constraint error. Category `internal`, retryable: no.

#### `POSTGRES_UNAVAILABLE`

HTTP 503, raised as `server.core.pg.PostgresUnavailableError`. 503 — Postgres, the memory authority, could not answer. Category `dependency`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing.

#### `PRECONDITION_FAILED`

HTTP 409, raised as `server.core.errors.PreconditionFailedError`. 409 — `if_match_sha256` mismatch, a stale `approved_sha256`, an erasure during a `namespace.restore`, or a copy rule refused for its source, its ceiling of 100 or its schedule's revision. Category `input`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `PROBE_BUSY`

Raised in `server/router/app.py`. Category `capacity`, retryable: yes.

#### `PROBE_UNREACHABLE`

Raised in `server/router/app.py`. Category `dependency`, retryable: yes.

#### `PROCESS_STOPPING`

Raised in `server/transport/model_maintenance.py`, `server/transport/retirement.py`.

#### `PROJECTION_BEHIND`

HTTP 503, raised as `server.memory.app.pg_admission.ProjectionBehindError`. 503 — earlier commits in this namespace are not yet in ClickHouse, so a read of ClickHouse that must see every write the namespace committed would miss them. Category `capacity`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing.

#### `PROVIDER_UNAVAILABLE`

HTTP 503, raised as `server.core.errors.ProviderUnavailableError`. 503 — a model or embedding provider did not answer after the client's own retries. Category `dependency`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing. What to do: [common errors](#common-errors-and-what-to-do).

#### `PUBLICATION_PENDING`

HTTP 503, raised as `server.core.pg_lease.PublicationPending`. 503: the write is committed and the delivery worker publishes its rows; it is not to be made again. Category `dependency`, retryable: no.

#### `QUESTION_ANSWERED`

HTTP 409, raised as `server.core.errors.QuestionAnsweredError`. 409 — the question was already answered, or an earlier decision settled it; the answer is the decision `decision_key` in `decision_namespace`. Category `input`, retryable: no.

#### `QUESTION_DISMISSED`

HTTP 409, raised as `server.core.errors.QuestionDismissedError`. 409 — the question was dismissed (its task cancelled, marked won't do or failed), so nothing waits for an answer and none is recorded. Category `input`, retryable: no.

#### `QUESTION_INBOX_TAKEN`

HTTP 409, raised as `server.core.errors.QuestionInboxTakenError`. 409 — the run namespace's default question inbox (`inbox`) is registered to another namespace. Category `input`, retryable: no.

#### `QUESTION_LIMIT`

HTTP 409, raised as `server.core.errors.QuestionLimitError`. 409 — the run already holds five open questions (`open_questions` lists their ids and titles). Category `capacity`, retryable: no.

#### `QUOTA_EXCEEDED`

HTTP 409, raised as `server.core.errors.QuotaExceededError`. 409 — the write would take its org past its limit on what it holds, under the Postgres memory authority: `unit` (`memories` or `documents`), `limit`, and the org's `usage` as counted at `measured_at`… Category `capacity`, retryable: no.

#### `RATE_LIMITED`

HTTP 429, raised as `server.core.errors.RateLimitedError`. 429 — the caller is over one of its admission limits (the org's in-flight requests, memory vector scans or knowledge.grep calls); `retry_after_s` is the hint the SDK's retry layer honours. Category `capacity`, retryable: yes. What to do: [common errors](#common-errors-and-what-to-do).

#### `READS_LLM_FREE`

HTTP 409, raised as `server.core.errors.ReadsLlmFreeError`. 409 — `memory.ask` or `code.ask` asked for a model's answer while `LOOM_READS_LLM_FREE` is on. Category `input`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `RECALL_REQUIRES_FILTER`

Raised in `server/memory/app/recall.py`.

#### `REMOTE_REFUSED`

Raised in `server/code/app/repo_admin.py`.

#### `REPO_EXISTS`

Raised in `server/code/app/repo_admin.py`.

#### `REPO_FROM_CONFIG`

Raised in `server/code/app/repo_admin.py`.

#### `REPO_NAMESPACE_SHARED`

Raised in `server/code/app/repo_admin.py`.

#### `REPO_NOT_INDEXED`

Raised in `server/code/app/repo_admin.py`.

#### `REPO_QUOTA`

HTTP 409, raised as `server.core.errors.RepoQuotaError`. 409 — the org holds as many repository indexes as its limit (`limit`): an org's own limit set through `/v1/admin/tenant_quota.set`, else `code_self_service_max_repos`. Category `capacity`, retryable: no.

#### `REQUEST_DEADLINE`

HTTP 504, raised as `server.core.errors.RequestDeadlineError`. 504 — a write the request was about to start was refused: the request ran past its write deadline, 600 s after the check that admitted it. Category `dependency`, retryable: yes for an idempotent op, no for another op once it ran unless the error says the call stored nothing. What to do: [common errors](#common-errors-and-what-to-do).

#### `REQUEST_INTERRUPTED`

Raised in `server/observability/ledger.py`.

#### `RESERVED_BLOB_KEY`

Raised in `server/memory/app/context_offload.py`.

#### `RESOURCE_NOT_FOUND`

HTTP 404, raised as `server.core.errors.NotFoundError`. Category `input`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `RESTRICTED_NOT_OPEN`

Raised in `server/code/app/repo_admin.py`.

#### `ROLE_CEILING`

Raised in `server/identity/app/grants.py`, `server/identity/app/invites.py`, `server/identity/app/namespace_membership.py`.

#### `RUN_CHECKS_LIMIT`

HTTP 409, raised as `server.core.errors.RunChecksLimitError`. 409 — `run.progress` or `run.complete` reported checks whose new ids would take the run past the distinct check ids it may hold (`limit`); `held` is how many it holds. Category `capacity`, retryable: no.

#### `RUN_NOT_ACTIVE`

HTTP 409, raised as `server.core.errors.RunNotActiveError`. 409 — `question.ask` named a run that is closed (`status` says how): only an active run asks a person. Category `input`, retryable: no.

#### `RUN_NOT_YOURS`

HTTP 409, raised as `server.core.errors.RunNotYoursError`. 409 — the run is another principal's: only the run's own person, or any writer for a service run, may write this. Category `input`, retryable: no.

#### `RUN_REQUIRED`

HTTP 422, raised as `server.core.errors.RunRequiredError`. 422 — No run_id was sent and the X-Loom-Run-Id header names no active run in this namespace: pass run_id. Category `input`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `SANDBOX_UNAVAILABLE`

Raised in `server/code/app/repo_admin.py`.

#### `SCHEMA_ACTIVE`

Raised in `server/memory/app/records.py`.

#### `SCHEMA_NOT_FOUND`

Raised in `server/memory/app/records.py`.

#### `SCHEMA_PENDING`

HTTP 503, raised as `server.core.errors.SchemaPendingError`. 503 — the statement names a table that a migration this build carries but the service has not applied would create. Category `configuration`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `SCHEMA_REQUIRES_KEY`

Raised in `server/memory/app/extract/handler.py`.

#### `SCOPE_TOO_LARGE`

HTTP 422, raised as `server.core.errors.ScopeTooLargeError`. 422 — the scope is too large: a memory.search or memory.search_trace of a namespace past `search_scope_ceiling_rows` vector rows, or a `code.agent_use` or `code.agent_sessions` read past its budget. Category `input`, retryable: no.

#### `SECTION_NOT_FOUND`

Raised in `server/memory/app/profile.py`.

#### `SECTION_NOT_STRING`

Raised in `server/memory/app/profile.py`.

#### `SELF_SERVICE_OFF`

Raised in `server/code/app/repo_admin.py`, `server/knowledge/app/sources.py`, `server/tracker/app/sources.py`.

#### `SELF_SIGNUP_DISABLED`

Raised in `server/auth/self_signup.py`.

#### `SELF_SIGNUP_SSO`

Raised in `server/auth/self_signup.py`.

#### `SENSITIVE_DEFINITION_REFUSED`

HTTP 422, raised as `server.core.errors.SensitiveDefinitionRefusedError`. 422 — a definition labelled `medium`, or whose value reads as `medium` or `high`, is not promoted: the shared layer serves it to every reader of the namespace. Category `input`, retryable: no.

#### `SERVER_BUSY`

HTTP 429, raised as `server.core.admission.ServerBusyError`. 429 — this server process is at one of its in-flight limits (requests, held calls, body bytes, upload bytes or uploads, named in `reason`). Category `capacity`, retryable: yes. What to do: [common errors](#common-errors-and-what-to-do).

#### `SESSION_PROTECTION_REQUIRED`

HTTP 409, raised as `server.core.errors.SessionProtectionRequiredError`. 409 — session-content operations need the client's protection promise; a protection proof that could not be read answers 503 `BACKEND_UNAVAILABLE` instead. Category `configuration`, retryable: no.

#### `SHARED_CONFLICT`

Raised in `server/memory/app/promote.py`.

#### `SIGNUP_IN_PROGRESS`

Raised in `server/auth/self_signup.py`.

#### `SIGNUP_ORG_FIXED`

Raised in `server/auth/self_signup.py`.

#### `SIGNUP_UNAVAILABLE`

Raised in `server/auth/self_signup.py`.

#### `SOURCE_ADDRESS_TAKEN`

HTTP 409, raised as `server.core.errors.SourceAddressTakenError`. 409 — a document that a worker subject uploads for its source has an address another writer's live document already holds. Category `input`, retryable: no.

#### `SOURCE_DELETE_PENDING`

Raised in `server/knowledge/app/sources.py`.

#### `SOURCE_DOCUMENTS_KEPT`

Raised in `server/knowledge/app/sources.py`.

#### `SOURCE_EXISTS`

Raised in `server/knowledge/app/sources.py`, `server/tracker/app/sources.py`.

#### `SOURCE_FROM_CONFIG`

Raised in `server/tracker/app/sources.py`.

#### `SOURCE_MANAGED_BY_REGISTRANT`

Raised in `server/knowledge/app/assigned_sources.py`, `server/knowledge/app/sources.py`.

#### `SOURCE_METADATA_LOCKED`

Raised in `server/knowledge/app/writes.py`.

#### `SOURCE_NOT_FOUND`

Raised in `server/knowledge/app/sources.py`.

#### `SOURCE_NOT_SERVED`

Raised in `server/knowledge/app/sources.py`.

#### `SOURCE_PAUSED`

HTTP 409, raised as `server.core.errors.SourcePausedError`. 409 — the worker source is paused, so it takes no refresh request. Category `input`, retryable: no.

#### `SOURCE_QUOTA`

Raised in `server/knowledge/app/sources.py`, `server/tracker/app/sources.py`.

#### `SOURCE_REPLACED`

HTTP 409, raised as `server.core.errors.SourceReplacedError`. 409 — the document source was removed and added again as another source during the call (an update's or a rotate's probe, a sync request, a push confirmation); act on the current one. Category `input`, retryable: no.

#### `SOURCE_RETIRING`

HTTP 409, raised as `server.core.errors.SourceRetiringError`. 409 — the retirement of a removed source assigned to a worker subject is still pending, so no source takes its name yet. Category `input`, retryable: no.

#### `SOURCE_TAGS_LOCKED`

Raised in `server/knowledge/app/writes.py`.

#### `SOURCE_UNREACHABLE`

Raised in `server/knowledge/app/slack_sources.py`, `server/knowledge/app/sources.py`, `server/tracker/app/sources.py`.

#### `SOURCE_WORKER_NAMESPACE`

Raised in `server/knowledge/app/assigned_sources.py`.

#### `SOURCE_WORKER_NAMESPACE_SHARED`

HTTP 409, raised as `server.core.errors.SourceWorkerNamespaceSharedError`. 409 — the agent whose namespace it is has lent it to another agent, so no document source is assigned to a worker subject there: the copies would reach readers the assignment never named. Category `input`, retryable: no.

#### `SOURCE_WORKER_OWNED`

Raised in `server/knowledge/app/sources.py`.

#### `SOURCE_WORKER_SELF_ASSIGNED`

Raised in `server/knowledge/app/assigned_sources.py`.

#### `SUBSTRING_NOT_FOUND`

Raised in `server/memory/app/profile.py`, `server/memory/app/working_memory.py`.

#### `TASK_NOT_BLOCKABLE`

Raised in `server/tasks/app/transitions.py`.

#### `TASK_NOT_DEFERRABLE`

Raised in `server/tasks/app/transitions.py`.

#### `TEAM_RULE_NOT_YOURS`

Raised in `server/code/app/member_writes.py`.

#### `TENANCY_REFUSED`

HTTP 503, raised as `server.core.errors.TenancyRefusedError`. 503 — this cell's Postgres refused a row for an org the cell holds no tenancy row for (its org triggers), or a tenancy row (its `loom.tenancy` guard; docs/architecture/cells.md): the session that… Category `configuration`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `TIMELINE_REQUIRES_FILTER`

Raised in `server/memory/app/curation.py`.

#### `TOKEN_NAME_TAKEN`

Raised in `server/identity/app/me_service_accounts.py`.

#### `TOO_MANY_TOKENS`

HTTP 422, raised as `server.core.errors.TooManyTokensError`. 422 — a `knowledge.search` asks for `match: "all"` with more words in its query than one statement takes a term for: shorten the query, or send `contains` for an exact string. Category `input`, retryable: no.

#### `UNKNOWN_ARGUMENT`

Raised in `server/transport/arg_check.py`, `server/transport/mcp_op.py`. What to do: [common errors](#common-errors-and-what-to-do).

#### `UNKNOWN_BRANCH`

HTTP 404, raised as `server.core.errors.UnknownBranchError`. 404 — a code call named `<repository>@<branch>` and the repository indexes no such branch the caller can read. Category `input`, retryable: no.

#### `UNKNOWN_FIELD`

Raised in `server/memory/domain/record_values.py`.

#### `VALIDATION`

Raised in `server/memory/app/apply.py`, `server/memory/app/lock.py`, `server/memory/app/verify.py`.

#### `VALIDATION_FAILED`

HTTP 422, raised as `server.core.errors.ValidationError`. Category `input`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

#### `VECTOR_INPUT_TOO_LARGE`

HTTP 422, raised as `server.core.errors.VectorInputTooLargeError`. 422 — an entity filter exceeds 64 raw names, or its summary seeds exceed 256 distinct names. Category `input`, retryable: no.

#### `VIEWS_NOT_READABLE`

Raised in `server/tracker/app/sources.py`.

#### `WORKING_MEMORY_BLOCK_NOT_FOUND`

Raised in `server/memory/app/working_memory.py`.

#### `WORKING_MEMORY_LIMIT_EXCEEDED`

Raised in `server/memory/app/working_memory.py`.

#### `WRONG_CELL`

HTTP 409, raised as `server.core.errors.WrongCellError`. 409 — the org a verified call acts in is placed in another cell of this deployment, or in none and the caller may not place it (docs/architecture/cells.md). Category `input`, retryable: no. What to do: [common errors](#common-errors-and-what-to-do).

<!-- prettier-ignore-end -->
<!-- END GENERATED: errors -->

## Related

- [HTTP API](./http-api.md): gates, headers, idempotency and rate limits.
- [MCP](./mcp.md#errors): how refusals reach a model.
- [Unknown and removed fields](./http-api.md#unknown-and-removed-fields), including `UNKNOWN_ARGUMENT`.
- [Troubleshooting](../operations/troubleshooting.md): operator-side causes of 5xx.
