# MCP reference

Loom serves its operations as MCP tools at `<loom>/mcp`. Any MCP client that
speaks streamable HTTP connects with a URL and a bearer token. The tool list
is generated from the same operation registry as the [HTTP API](./http-api.md),
and a tool call runs the same authorization, rate limit, audit and idempotency
path as `POST /v1/<op>`. The transport is `server/transport/mcp.py`, with a
tool call in `mcp_call.py` and `mcp_outcome.py`, bearer checks in `mcp_auth.py`, its
listing in `mcp_tools.py`, schema shaping in `mcp_schemas.py`, protocol and
session constants in `mcp_config.py`, the curated descriptions in
`mcp_descriptions.py` and the served skills in `mcp_skills.py`.

Wiring a specific client (Claude Code, Codex, Cursor, VS Code, Claude Desktop
and others) with `loom install` or by hand is in
[MCP clients](../features/integrations/mcp-clients.md).

## Endpoint

| Request                          | Does                                                                                                                                                                |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `POST /mcp`                      | One JSON-RPC request or a batch of 1 to 64. The answer is a JSON body, not an event stream. A notification answers `202` with no body.                              |
| `DELETE /mcp` + `Mcp-Session-Id` | Ends the session and closes its implicit run. Rate-limited as `run.complete`, per caller within the org's budget: past the cap it answers `429` with `Retry-After`. |

Query parameters on the URL select what `tools/list` shows for that connection:

- `?toolset=` picks the roster that is listed ([Toolsets](#toolsets)). Default:
  `LOOM_MCP_TOOLSET` (`core`).
- `?schema_profile=` picks the listing's shape: `standard` (the curated
  description and the input schema; the default, `LOOM_MCP_SCHEMA_PROFILE`),
  `full` (adds `outputSchema`) or `compact` (the first paragraph and the
  argument tree). A URL may also name `plugin`, the profile of a coding-agent
  plugin whose hooks carry the routing: the compact shapes, the same listing
  with the repository header or without it, and, on a toolset with a `coding`
  part, startup instructions of one paragraph, no `resources` capability, no
  `loom_activate` (those instructions carry the profile it returns) and the
  `coding` roster without the tools the plugin's hooks run: `loom_context_pack` and
  `loom_working_memory_set`. A roster joined to `coding` that names one of those two
  lists it and each runs through `loom_op`; all three stay callable by name.
  `LOOM_MCP_SCHEMA_PROFILE` does not take it.
- `?mode=` narrows a `plugin` connection on a toolset with a `coding` part to one
  plane, for a plugin installed in that mode. `memory` lists that listing without
  its `code.*` tools and loads none up front. `code` lists the `code.*` tools
  alone, with the repository header or without it, and no prompt and no
  resource. The startup paragraph says that plane's sentence, and in `code` it is
  the whole of the instructions: the caller's authored profile is not read. The
  value is trimmed and read in any case. `both`, any other value, and a `mode`
  beside another profile change nothing.
- The `X-Loom-Tool-Loading: on-demand` request header asks a `plugin` connection
  to mark no tool schema for up-front loading: every tool stays listed for the
  client's tool search, and the startup paragraph says nothing about the code
  tools, so in `code` mode there are no instructions. The Claude Code plugin
  sends it in `code` and `both` mode: nothing asks every session for a Loom call, since
  its instruction block names the search only for code the agent's own search misses
  and for a task that names no file or symbol, and the pre-edit read for two or more
  definitions the agent can name; where the prompt hook brings the index's pointers
  with the prompt there is no block, and a search answer's pointers ask for a search
  only when none of them fits. Any other value, and the header on
  another profile, change nothing, and an explicit `LOOM_MCP_ALWAYS_LOAD_TOOLS`
  list still loads its tools. A `plugin` connection's `tools/list` follows this
  header, so its `cacheScope` is `private`.

Compact coding connections describe the common source workflows in the
startup instructions. Find the other tools through discovery. When the `coding`
toolset is bound to a repository, the primer uses the task context pack for
prior decisions or procedures beyond the lessons returned with indexed source.
The listing of code tools alone, described next, lists neither `loom_op` nor
`loom_context_pack`.

A `coding` connection that the `X-Loom-Code-Scope` header binds to a repository
lists the code tools alone when its URL carries `schema_profile=compact`. A
compact profile that comes only from `LOOM_MCP_SCHEMA_PROFILE` does not narrow
the listing: a client that did not ask for it keeps every tool of the roster.

The listing of code tools alone leaves out:

| Part                                | Left out                                                                                                                                                                                                                                                              |
| ----------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `tools/list`                        | `loom_op`, `loom_search`, `loom_context_pack`, `loom_activate`, the memory tools and `loom_decision_record`.                                                                                                                                                          |
| `prompts/list` and `resources/list` | Every entry: both are empty.                                                                                                                                                                                                                                          |
| Startup instructions                | Memory, workspace and `loom_op` guidance. They carry the source workflows and the repository binding. The `loom` prompt, `loom://primer` and `loom_activate`, asked for by name, carry the same source workflows.                                                     |
| `loom_code_grep` arguments          | Beyond what every compact coding listing leaves out: `namespace`, which the binding fills; `namespaces`, which only a presence check across several repositories takes; and `path_prefix` and `langs`, which `path_globs` expresses. The call still accepts all four. |

Every other tool stays callable by name, but a client that calls only listed
tools cannot save or recall memory on this connection: leave
`schema_profile=compact` off the URL for that. Lessons linked to source still
arrive with code results. A mentor hint, and the `OP_NOT_ON_MCP` refusal of an
op kept off MCP, name an op outside the listing by its dotted name; other
refusals keep the tool names they spell.

The coding-agent plugins send the `X-Loom-Code-Scope` header for a checkout they
resolve to a repository, so those connections are bound. The Codex plugin's URL
names no profile and the Claude Code plugin's names `plugin`, so both list the
memory tools; the Claude Code plugin's connection declares no `resources`
capability and answers `resources/list` with no entry, and installed in code
mode (`?mode=code`) it lists the code tools alone and its `initialize` and
`server/discover` answers declare the `tools` capability alone. The lists of a `coding` connection whose URL carries
`schema_profile=compact` follow that header, so their `cacheScope` is `private`
with the header or without it.

With the automatic loading policy, a connection on the `coding` toolset loads
`code.edit_context` and `code.grep` up front, and `code.symbol` outside the
compact shapes; a `plugin` connection loads `code.search` with them, and none of
the three when its request carries `X-Loom-Tool-Loading: on-demand`. Use `code.edit_context` with a
definition name or location to read implementation, indexed tests, and linked
lessons together. Supply multiple literal clues from the same definition to
resolve it when individual clues also appear in other definitions. A method
with no direct tests or lessons can receive
examples or notes labeled with its verified owning type. Clients can discover
the other listed tools as needed. Every other toolset, a union such as
`coding+tracker` included, loads `code.search`, `code.symbol`, `code.grep`,
`search.query` and `loom_op` up front where listed.
An explicit `LOOM_MCP_ALWAYS_LOAD_TOOLS` list controls loading on every profile.
It marks tools the listing carries and adds none: on the listing of code tools
alone, a named tool outside the code tools is not listed.

The entries of `loom_code_read`, `loom_code_rename_plan` and `loom_op` set
`_meta["anthropic/maxResultSizeChars"]` to 100,000, on every listing that carries
them: a client that saves a long text result to a file and hands the model its path
(Claude Code past 50,000 characters) shows a long reply of these tools inline.

Compact coding connections list grep's main inputs for reading enclosing
definitions. Use `mode: "files"` to list matching paths. Where `loom_op` is
listed, use it with `{"op": "help", "query": "code.grep"}` to find controls for
match excerpts, full bodies, related source, neighbours and deadlines. Calls
accept the full argument set.

On coding connections, `code.symbol` includes related indexed tests and nearby
source with the definition. Set `include_examples: false` to omit the tests,
`test_examples_only: false` for general usage examples, or
`example_context_lines: 0` for locations alone. A lookup with
`include_body: false` returns test locations unless you request an excerpt.
The MCP schema advertises the defaults applied to the call.

An unknown value for either falls back to the deployment default, so a typo
never widens or narrows a listing silently. The `?toolset=` value also shapes the
session primer (`initialize` instructions, `server/discover`, the `loom` prompt,
`loom://primer` and `loom_activate`): the primer names an op's own tool when the
toolset lists it, else the op name marked "(via loom_op)", and leaves out an op
`loom_op` does not route there.

Coding connections describe implicit code and memory scopes as defaults in
`initialize` and `server/discover`. The routing text can be reused across
sessions with different default bindings. When a call needs a namespace
argument, the instructions name the available namespaces. Authored profiles
remain in the instructions, except on a plugin connection in code mode. Usage
hints are available in tool results and through `mentor.brief`.

Methods served: `initialize`, `notifications/initialized`,
`notifications/cancelled`, `ping`, `tools/list`, `tools/call`, `prompts/list`,
`prompts/get` (the `loom` prompt: the session primer), `resources/list`,
`resources/read` (`loom://primer` and the files of a served [skill](#skills)),
`skills/list`, `skills/get` and `server/discover`. List results carry
`ttlMs` and `cacheScope` hints so a client can cache them.

**Protocol versions.** `2025-11-25`, `2025-06-18`, `2025-03-26` and
`2024-11-05` (`MCP_SUPPORTED_PROTOCOL_VERSIONS`). `initialize` answers with the
client's version when it is one of these, else `2025-11-25`. An
`MCP-Protocol-Version` header naming another revision is HTTP 400 with JSON-RPC
error `-32022`, whose `data.supported` lists the served ones. `server/discover`
answers with the same list, the capabilities, the server identity and the
instructions.

## Authentication

`LOOM_MCP_AUTH_MODE` decides which methods need a bearer:

| Mode                 | Bearer required on                                                                                                                                           |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `required` (default) | every method except notifications                                                                                                                            |
| `discovery_only`     | `tools/call` only; every other method is open                                                                                                                |
| `open`               | nothing; a bearer that fails verification is ignored (trusted networks only), except an assistant answer's token or one delegated from one, which is refused |

A server on a non-loopback `LOOM_BIND_HOST` refuses to start with `open` unless
`LOOM_ALLOW_INSECURE=1`. A deployment with auth off (`LOOM_AUTH_REQUIRED=false`)
behaves as `open`. A missing or invalid bearer on a gated method is HTTP `401` with
`WWW-Authenticate: Bearer realm="loom"` (plus `error="invalid_token"` when a
token was sent). A token that cannot be checked yet, because the revocation
list has not loaded, is HTTP `503` with `Retry-After` instead, so the client
keeps the token and retries. **Why a 401 and not a JSON-RPC error:** clients key their
"needs authentication" flow, and their OAuth discovery, on the HTTP status; a
JSON-RPC error body would surface as a parse or tool error instead. The token
is an ordinary Loom JWT; see [Tokens and grants](../guides/tokens-and-grants.md).

The bearer is read from the `Authorization` header only. A token passed as `?token=` on
the `/mcp` URL is ignored and the request is unauthenticated: request lines land in proxy
and access logs, where a URL token would be written in the clear.

A bearer that verifies but fails required cell provisioning is refused in every mode;
an unavailable provisioning read answers retryable 503. Neither becomes an anonymous
caller. See [cell provisioning](../architecture/cells.md#scim-and-sign-in-across-cells).

### OAuth

Served only with `LOOM_OAUTH_ENABLED=true`. Loom is an OAuth 2.1 authorization server for clients that
connect by browser sign-in instead of a pasted token (`server/auth/oauth.py`):

- Discovery at `/.well-known/oauth-authorization-server` and
  `/.well-known/oauth-protected-resource`.
- Dynamic client registration at `/oauth/register`: public clients, PKCE
  `S256` required.
- `/oauth/authorize` and `/oauth/token` issue an access token plus a rotating
  refresh token. A refresh succeeds only when the request names the
  `client_id` the token was issued to.
- The access token is a Loom JWT for the signed-in user, so namespaces the user
  joins later are reachable on the same connection.
- Sign-in uses Loom's password login unless `LOOM_OAUTH_LOGIN_PROVIDER=oidc`
  delegates it to an external identity provider (`LOOM_OIDC_ISSUER`,
  `LOOM_OIDC_CLIENT_ID`, `LOOM_OIDC_CLIENT_SECRET`). Delegating sign-in also
  closes password self-signup.
- A remote deployment must serve HTTPS and set `LOOM_OAUTH_ISSUER` to its
  public `https://` base URL.
- A registered redirect URI must be absolute and fragment-free: `https`, `http`
  to a loopback host, or an app scheme (`cursor://…`). The sign-in page names
  the host the authorization goes to.
- Each refresh re-checks that the account is still active and re-derives its
  roles, so a released account, or a subject that neither
  `LOOM_PLATFORM_ADMINS` nor the group `LOOM_OIDC_PLATFORM_ADMIN_GROUP` names
  any more, does not keep its access by refreshing.

[Security](../architecture/security.md) covers the token model behind this.

## Skills

Loom serves two skills through the MCP skills extension
(`io.modelcontextprotocol/skills`), so a client without a Loom plugin can load the
guidance the plugin installs: `loom-memory` (what is a durable fact, the shape of a
write, how to read the answer) and `loom-code` (which code tool answers which
question). Each is a `SKILL.md` and a `reference.md`.

| Request                                         | Answer                                                                                                                                                        |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `initialize` or `server/discover`               | `capabilities.extensions` names the extension when the client's own capabilities name it.                                                                     |
| `skills/list`                                   | `skills`: each skill's `uri` (`skill://<name>/SKILL.md`), its `frontmatter` (`name`, `description`) and `resources`, every file's `uri`, `digest` and `size`. |
| `skills/get` with `uri`                         | `skill`: the same entry for one `SKILL.md` URI. Another URI is error `-32602`.                                                                                |
| `resources/read` with a file's `skill://` `uri` | The file as `text/markdown`. Its UTF-8 bytes have the listed `size` and SHA-256 `digest`.                                                                     |

- **Negotiation.** The extension is specified for protocol revision `2026-07-28`,
  which this transport does not serve. On the revisions it serves, the extension is
  negotiated in the handshake: the client lists it under `capabilities.extensions` in
  `initialize` and the answer lists it back. `server/discover` reads the client's
  capabilities from the request's `_meta`. To a client that does not name the
  extension, `initialize`, `server/discover` and every list answer as they do with
  skills off. A client that loads served skills only on a `2026-07-28` connection
  loads none from Loom.
- **Which connection.** A skill is served where `tools/list` shows the tool it routes
  to: `loom-memory` with `loom_memory_set`, `loom-code` with `loom_code_search`. The
  default `core` toolset serves `loom-memory` and `coding` serves both. `readonly`
  lists no write tool and serves no `loom-memory`. With `LOOM_MCP_CODE_TOOLS` on,
  `core` and `readonly` serve `loom-code` too. A connection whose URL names the
  `plugin` profile, as the Claude Code plugin's does, is served none, because the
  plugin installs the same skills. A connection served no skill answers `skills/list`
  and `skills/get` as unknown methods.
- **Content.** The files are generated from the Claude Code plugin's skills
  (`scripts/codegen/served_skills.py`) without the text that depends on its hooks.
  They are the same for every caller and hold no tenant data and no script. The
  digests are in the generated manifest, so a changed file shows as a changed digest.
  A file is at most 100,000 bytes, a skill 400,000, and the names and descriptions
  together 700 characters: the generator fails past any of them.
- **Not listed as resources.** `resources/list` does not name the skill files: that
  listing is not negotiated, and a client reads a file only when it loads the skill.
- **Authentication.** These methods need a bearer where every other method does
  ([Authentication](#authentication)): on every request by default.
- **Off switch.** `LOOM_MCP_SKILLS_ENABLED=false` serves no skill.

What a client gets with and without a plugin is in
[MCP clients](../features/integrations/mcp-clients.md#skills-from-the-server).

## Sessions and identity

- **Session id.** `initialize` assigns an `Mcp-Session-Id` and every response
  echoes it. The client's `clientInfo.name` is cached against it and becomes the
  `agent` of later calls, slugified (`Cursor` → `cursor`; absent →
  `claude-desktop`). The cache is in-process and bounded.
- **Identity defaults.** Tool calls usually carry only the action's arguments. The
  server fills `org` from the token (an org-wide or org-less token's is the sign-up org,
  `LOOM_SELF_SIGNUP_ORG`) and `namespace` and `agent` from the caller's default
  workspace; explicit arguments win. The pre-dispatch namespace check reads a call's
  `namespace` in the org the call acts in. The default workspace is a namespace of the
  caller's own org, so a call that names another org and no `namespace` (a blank or `-`
  one names none) gets none: an op whose `namespace` is required fails validation naming
  it, and one whose `namespace` is optional runs org-wide in that org. A namespace refusal
  there names the grant to request, never omitting the namespace. A call with no token,
  on a single-user server, takes the install's namespace whatever org it names, as over
  HTTP, except a `code.*` or `tracker.*` call, which takes neither the install's
  namespace nor, where its `org` is optional, its org. `code.*` calls resolve to the
  code plane instead. A `tracker.*` call whose `org` is optional and that names none
  acts in the tracker org, as over HTTP: `LOOM_TRACKER_ORG`, else `LOOM_CODE_ORG`.
  With neither setting, a token's call gets the caller's org, as other ops do. A
  `tracker.*` op whose `org` is required (`tracker.source.*`, `tracker.contract`) gets
  the caller's org (over HTTP the call must name it); with no token, the tracker org
  where one is set, where its sources live. A tracker tool lists its `namespace` as
  required and takes no default one, as over HTTP: it names a tracker index. On
  the `assistant` toolset a read that names no `namespace` or no `agent`
  follows that toolset's rules (see [The assistant toolset](#the-assistant-toolset)). An `org`
  argument the token may not act in is refused (`ORG_MISMATCH`): a token acts in its
  own org, an org-wide (`*`) token or a token that wields `platform_admin`
  ([who wields platform_admin](../architecture/security.md#who-wields-platform_admin))
  in any org, the same rule as over HTTP (`authz.may_act_in_org`). A restricted namespace still refuses every other
  org, platform admins included. `loom_search` takes no `namespace` argument: it
  searches the caller's home namespace and its other memory-kind namespaces, up to the
  fan-out cap. Naming another org, it searches the caller's namespaces of that org, the
  one named after the caller first. When it reaches none there, it is refused with
  `VALIDATION_FAILED`: it has nothing to search there.
- **Code scope.** A client may send `X-Loom-Code-Scope: <org>/<namespace>` (the
  Claude Code plugin sends the repository its checkout resolved to). It applies
  to every `code.*` call that names no namespace, and authorization then runs on
  that namespace as if it had been named. `loom_search` under the header also reads
  the repository's documents and `decision` memories from its trunk code namespace,
  when the caller may read it, and runs the tracker duplicate check for a
  defect-shaped query. A `memory.set` with no `repo:` tag takes the `repo:<id>` of the
  repository configured for the scope's namespace, when the scope's org is the write's
  org and the caller may read that repository; with such a scope, a write into another
  configured code namespace takes that namespace's repository tag instead. A scope that
  names no configured, readable repository adds no tag, and an explicit `repo:` tag
  always stays. On a `coding` connection whose URL carries `schema_profile=compact`
  the header also narrows `tools/list`, `prompts/list`, `resources/list` and the
  startup instructions to the code tools ([Endpoint](#endpoint)).
- **Namespace names.** A code or tracker tool's `namespace` that is no namespace runs
  on the one it names, and the result says so in `namespace_resolved` (`from`, `to`). A
  repository (`owner/name`), its name, or a code namespace without its `code-` prefix
  names that repository's code namespace. A code namespace that ends in a commit hash
  is also named by the same name with a longer or shorter hash (7 to 40 hexadecimal
  characters, one a prefix of the other), when the caller can read exactly one such
  namespace; one the caller cannot read is never resolved to or counted. While the
  read check of any such namespace cannot run, the call resolves to none of them: it
  is refused as an unknown name, and the refusal does not suggest the unchecked
  namespace. Any trailing 7 to 40 hexadecimal characters count as a hash, so a name
  that ends in such a word or number is matched the same way. Any other unknown name
  is refused with `UNKNOWN_NAMESPACE` and the nearest namespaces the caller may be
  told of (`did_you_mean`; a restricted or closed one only where the claim names it).
  Where none is near, the checkout's code scope comes first among them when it is one
  the caller may be told of. A restricted namespace the caller cannot read counts as
  no name unless its directory row is active and either it is a repository whose rule
  resolves to approval or the caller holds a grant or a request there, so a grant
  holder on one with no active directory row is told of no name. A closed namespace
  the caller cannot read counts as no name unless the caller holds a grant or a
  request there, as `namespace.join` answers it, or the token's claim names it. Named,
  or reached by a near name or a branch spelling, it answers as if it were not
  configured: `UNKNOWN_NAMESPACE`, or the repository the name would otherwise
  resolve to ([restricted namespaces](../architecture/security.md#restricted-namespaces)).
  That is the answer a name that does not exist gets, except for a token whose claim
  covers every namespace or names it: such a token is not refused on a name that does
  not exist, so its call runs on that name and nothing is resolved. While a read that
  decides whether the caller is told of it fails, a name or branch spelling that
  another configured repository could take, readable or not, is refused as the
  server's failure instead of answered as it would be without it.
  A call acting in no org, or in one the token may not act in (a plane's org, when the
  call names none), resolves nothing and suggests nothing: every name it gives is
  refused on the name as given. Over HTTP a namespace is taken as given, but for a branch spelled
  `<repository or namespace>@<branch>`, which a code call resolves on both transports
  (`UNKNOWN_BRANCH` for a branch the caller cannot read, with the branches it can).
- **Implicit run.** One run per (org, token subject, session), begun in the
  run ledger by the session's first run-scoped tool call and filed in the
  caller's default namespace; writes carry its `run_id` (except `run.*`, which
  names its own run, `code.*`, which acts as the deployment's code identity,
  `working_memory.*` and `conversation.update`, where `run_id` scopes or binds the
  row, `session.brief_save`, where it names the run whose summary the save fills,
  `knowledge.reports.submit` in a namespace other than the run's, which
  [checks its run there](../features/runs.md#mcp-sessions), and a `decision.record`
  naming no run, which takes the run `X-Loom-Run-Id` claims when that run is the
  caller's active run in the default namespace), and reads are
  labelled with it but not filtered, the reads that write a read receipt and take no `run_id` included (`search.query`, `knowledge.get`,
  `memory.get_by_id`, `memory.for_file`, `procedure.match`). A run opened with `run.begin` has an id
  of its own and records the session's run in `metadata.session_run`, so the
  reads filed under the session's run while it is open are tied to it. The session's run closes on
  `DELETE /mcp`, or when the `mcp_session_run_sweep` worker finds no call of the
  token under it for `LOOM_MCP_SESSION_RUN_IDLE_SECONDS` (default 1800); a
  deployment that runs no background workers anywhere keeps idle runs open. The
  run stores no call count: its calls are the `agent_events` rows with its
  `run_id`. See [Runs](../features/runs.md).
- **Call metadata.** A `tools/call` may carry optional caller metadata (origin,
  caller type, hook, conversation, prompt, tool call, benchmark ids) in
  `params._meta.loom`; it labels the call's trace and changes no identity or
  access. See [Loom call observations](../operations/monitoring.md#loom-call-observations).

## Tool list

Every registry operation not in `_MCP_HIDDEN_OPS` is a tool:

- **Name.** `loom_` plus the op name with dots as underscores (`memory.set` →
  `loom_memory_set`).
- **Description.** The curated text in `TOOL_DESCRIPTIONS`
  (`server/transport/mcp_descriptions.py`) when there is one, else a one-line
  fallback with the op's latency budget, idempotency and minimum role. The
  curated texts say when to use a tool and when not to; the choice is left to
  the model. A text names other ops by op name, and each listing renders it for
  the client that reads it (`name_ops_for_listing` in
  `server/transport/mcp_op.py`): an op the listing carries is named by its
  tool (`loom_memory_update`), and an op it does not carry keeps its op name,
  the one `loom_op` takes, with "(via loom_op)" after its first mention when
  `loom_op` routes it on that connection; it does not route a hidden op, a
  write on `readonly` or anything on `assistant`. Input field descriptions, and
  the output schema the `full` profile keeps, are rendered the same way, and so
  is a hidden op's `instead` text; `loom_op`'s own text, which is about op
  names, is built per listing instead. Mentor text is rendered for the
  caller's listing over MCP too (a tool result's `hint`, `context.pack`'s
  `mentor` section, and `mentor.brief`'s hints and plane `when`); over HTTP it
  reads as stored.
- **Input schema.** The op's Pydantic input model without the fields the
  server fills itself (`org`, `agent`, `user_id`, `session_id`, `consumer`),
  the dashboard-only fields (`_HIDDEN_OP_PROPS` in
  `server/transport/mcp_schemas.py`) and every field marked `MCP_HIDDEN`;
  `namespace` stays as an optional property. Hidden fields stay accepted by
  name. `loom_memory_get` lists `agent`, `user_id` and `session_id`, each with
  its description, on every toolset and profile. On the assistant toolset each
  names the search hit's own field, as on its other reads; on every other
  toolset each names the value in a hit's `next`, the call that reads that
  exact row, since a lean result drops a hit's `session_id`.
- **Annotations.** `readOnlyHint`, `destructiveHint` and `idempotentHint` are
  derived from the registry (role, idempotency, audit, and a destructive verb in
  the name or the op's `destructive` mark, which `conflicts.resolve` carries for
  its tombstones). `readOnlyHint` is true only for an idempotent viewer op that is
  neither audited nor marked `writes`, so a client that auto-approves read-only
  tools never runs a state change unprompted. They are hints; the role check at
  call time is the boundary.

Three synthetic tools are listed on every toolset but `assistant`, except on the
listing of code tools alone ([Endpoint](#endpoint)), where they stay callable by name.
A `plugin` connection on a toolset with a `coding` part leaves `loom_activate` out
of every listing, callable by name:

| Tool            | Does                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom_search`   | One call searches memory, profile, knowledge and conversations in parallel and returns all four sections. `explain: true` adds why each memory hit ranked. `known_as_of` or `as_of` searches what memory had recorded at another time, in one namespace, and the text starts with what the answer covers ([past-time reads](../features/memory/past-time-reads.md#search-and-ask)).                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `loom_activate` | Returns the session primer (profile, preferences, default workspace), the same text as the `loom` prompt.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `loom_op`       | `{op, arguments}` runs any op the roster does not list, through the same path as a listed tool; `{op: "help", query}` lists up to 15 matching ops (`_CATALOG_LIMIT`), each with its required and optional arguments; a `query` that is not valid UTF-8 or is past the bound of a name an error repeats ([Errors](#errors)) is refused with `VALIDATION_FAILED` and matched against nothing. A key either form does not read that holds a value (`args`, an op argument beside `arguments`, `query` beside an op) is refused with `UNKNOWN_ARGUMENT`, and an op's `arguments` that is neither an object nor empty (a JSON string) with `VALIDATION_FAILED` and a `hint`; neither runs anything. An empty `arguments` (`null`, `""`, `[]`, `0`, `false`) is none, and another key sent as `null`, `""` or `{}` is none. |

`loom_search` is the registry's `search.query` operation (`POST /v1/search.query`
over HTTP, the same sections without the text summary). Over MCP it runs the same
path as every registry tool (caller defaults, session run, authorization, restricted
access audit, traffic class, history policy, rate limit, idempotency) and keeps its
own listed schema, its lenient options (an out-of-range `top_k` or an unknown
`recipe` / `bodies` is clamped, not refused) and a text summary beside the lean
result. `Operation.mcp_tool` names it, so no second `loom_search_query` tool is
listed or callable. See
[unified search](../features/unified-search.md#searchquery-over-http-and-the-sdks).

`loom_search` passes a document search its query, `top_k`, `tags` and
`namespace_scope`. Passages filtered by a document's date, folder, format, block type
or every one of several tags come from `knowledge.search`, called by name through
`loom_op` on a curated listing.

`reviewed_only: true` keeps only the memory rows a person other than their writer
verified. The answer's text counts the memory hits as verified by another person and
names what was not searched,
`Not searched (reviewed_only): knowledge, profile, conversations, tracker`
([reviewed rows only](../features/unified-search.md#reviewed-rows-only)). The
`loom_context_pack` tool takes the same argument, and the last line of its text names
the sections left out
([a pack of reviewed rows only](../features/unified-search.md#a-pack-of-reviewed-rows-only)).

The text prints the other definitions of a disputed definition under it, each as an
item with its own writer and a lead that prefers none, and the first such item names
`memory.definitions.disputes`, the read that lists every definition of the name. When
a disputed definition's dispute object reads `incomplete`, the last printed of the
definitions that share a key with it ends with
`(disputed: the definitions of this name may not all be shown in full)`
([reading the memory section](../features/unified-search.md#reading-the-memory-section)).
The structured result keeps the hit's `use_guidance.definition_dispute`, as the
`loom_context_pack` result keeps it in its `use_guidance` list, whose `rendered` prints
the same items.

**Hidden ops** (`_MCP_HIDDEN_OPS` in `server/operations/toolsets.py`) are neither
listed nor callable over MCP: `memory.search`, which `loom_search`
replaces, the learnings review
queue, the conflict queue's suggestions and allowlist, snapshot and restore, policy
administration, audit and cost dashboards, code-index ingest, adding a repository to the
code index and setting who reads it. A call to one answers `isError` with code
`OP_NOT_ON_MCP` and what to use
instead. They stay reachable over HTTP and the SDKs. On the `assistant` toolset
`memory.search` is listed and callable, and a call to any
other hidden op answers `UNKNOWN_OP`. The rule for hiding an op: would a typical end
user, not an operator, reach for it in chat? A namespace-wide view can be hidden
while a variant bounded to the caller stays on MCP: `namespace.list` is hidden and
`namespace.list_mine` callable (listed on `all` and `readonly`, through `loom_op` on
every other toolset except `assistant`); `memory.extraction_status` (every batch queued
in the namespace) is hidden and `memory.extraction_status_mine` (the batches the caller
queued, by `queue_id`, at most 20 a call) is callable by name or through `loom_op`
on every toolset except `assistant` (`readonly` included). Its write twin,
`memory.extraction_retry_mine`, replays the caller's failed batches once more;
`loom_op` routes it on every toolset but `readonly` and `assistant`.

**Compiler-tier uploads.** `LOOM_MCP_CODE_UPLOAD_TOOLS=true` (default off) takes
`code.scip_ingest` and `code.scip_status` off the hidden ops, for a deployment whose
uploader of compiler-tier indexes reaches Loom through MCP only. Both are then callable
on every toolset but `assistant`, by tool name and through `loom_op` (which routes only
`code.scip_status` on `readonly`). `all` lists them by its own rules, so only with
`LOOM_MCP_CODE_TOOLS=true`, and `readonly` then lists `code.scip_status`; no curated
roster lists either. Each keeps its role: writer for the upload, viewer for the status.

With the setting on, `code.scip_ingest` accepts a part only for a namespace that has a
repository entry, self-service or operator-configured
([adding repositories](../features/code-index/repositories.md)), over HTTP as over MCP.
Without that rule a caller could store upload batches in any namespace it may write,
its own memory namespace included. A part for another namespace answers
`RESOURCE_NOT_FOUND` (404 over HTTP). Send the namespace itself: when a code tool's
`namespace` names a repository and is not a namespace the caller can read, MCP resolves
it to the index of the repository's default branch, and the upload lands there.
`ops.capabilities` and the generated [operations reference](./operations.md) describe
the default: they report both ops as hidden whatever the setting.

### Toolsets

A toolset decides what is **listed**; every non-hidden op stays callable by
tool name, or through `loom_op`, whatever the toolset. Two exceptions: on
`assistant` only its own reads are callable, and on `readonly`, named by
`?toolset=` or by `LOOM_MCP_TOOLSET` when the request names none, `loom_op`
routes read ops only.

| Toolset     | Lists                                                                                                                                                                                                                                                                                                                                                                                                                                              | For                                            |
| ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- |
| `core`      | The memory loop: `memory.set/update/delete/get`, `blacklist.add`, `context.pack`. A standing fact is `memory.set` with `pinned=true`. Every other op runs through `loom_op`; no tool listed on `core` logs conversation turns. The code tools join with `LOOM_MCP_CODE_TOOLS=true`.                                                                                                                                                                | chat clients (the default)                     |
| `coding`    | `memory.set/update/get/delete`, `working_memory.set`, `context.pack`, `decision.record`, the code tools (`code.search`, `grep`, `enclosing`, `ask`, `symbol`, `outline`, `callers`, `context_pack`), `code.bisect_candidates`, `code.pr_check`, `code.impact`, `code.read`, `code.edit_context`, `code.rename_plan`. `tracker.duplicate_check` runs through `loom_op`.                                                                             | coding agents                                  |
| `tracker`   | `tracker.answer`, `binding`, `component`, `duplicate_check`, `flaky`, `item`, `links`, `release`, `similar`, `test_signal`, plus `code.bisect_candidates`, `code.pr_check`, `code.impact`.                                                                                                                                                                                                                                                         | sessions working a failing test, crash or PR   |
| `tasks`     | `task.pull/create/complete/fail/wont_do/defer/heartbeat/updates/list/get`, `inbox.list`, `run.active`, `question.ask`.                                                                                                                                                                                                                                                                                                                             | a session acting as an agent with a task inbox |
| `atomic`    | `memory.set/get/delete/ask`, `working_memory.set/append`, `run.begin/complete`.                                                                                                                                                                                                                                                                                                                                                                    | minimal, policy-shaped agents                  |
| `readonly`  | The `all` listing minus every tool whose `readOnlyHint` is false; `loom_op` routes read ops only.                                                                                                                                                                                                                                                                                                                                                  | read-only registrations                        |
| `assistant` | A fixed set of reads for investigating Loom on a person's behalf: `namespace.get/summary/inventory/worklist/tune/taxonomy/audit/validate/guide_get/guide_history/list_categories`, `mentor.brief/guide`, `help.search/get`, `grants.list`, `memory.inspect/search/ask/get/list/history/provenance/aggregate`, `facts.traverse/path`, `knowledge.search/get/list/grep/inspect`, `code.search/symbol`, `insights.catalog/query`. No synthetic tools. | a chat client acting for a signed-in person    |
| `all`       | Every non-hidden op whose `maturity` is `stable`, plus the `experimental` ops the core or atomic roster lists. An experimental op that neither roster lists is left out; it is still callable by name or through `loom_op`. Code tools only with `LOOM_MCP_CODE_TOOLS=true`.                                                                                                                                                                       | operators                                      |

Curated rosters combine: `?toolset=coding+tracker`, `coding,tracker`, or an
unescaped `+` that arrives as a space. Only curated rosters join (`all`,
`readonly` and `assistant` are whole surfaces), and an unknown part makes the whole value
unknown, so the listing falls back to the deployment default. The rosters are
the frozensets in `server/operations/toolsets.py`; `ops.capabilities` reports
each op's `toolsets`. A second MCP registration on another toolset
(`?toolset=tracker`, `?toolset=tasks`) adds a roster without changing the first.

**Why the listing is small.** Every listed tool's name, description and schema
is paid for in tokens on every turn of every session, and tool-selection
accuracy falls as the list grows. `tests/unit/test_mcp_listing_budget.py`
holds each roster under a token ceiling. Prefer leaving an op callable by name
over listing it; [Adding an operation](../development/adding-an-operation.md) covers
when and how to list one.

## Results

`structuredContent` (and the JSON in `content[0].text`) is the op's output,
trimmed to the answer (`server/transport/lean_results.py`): hits with their
key, content, namespace, dates, similarity, source and status, plus counts,
paging and abstain fields. The text of an answer that carries a `coverage` block (a read at
another time) starts with the block's `summary` sentence, on its own line before
the JSON. Score components, explanations, retrieval plans and
costs, hashes and empty fields are dropped. **Why:** some clients hand
`structuredContent` to the model as well as the text block, and the full
diagnostic shape costs several thousand tokens for a short answer.
`explain: true` on the call returns the full shape. A result served from a fallback or
a partial read keeps `degraded` at the top
([degraded answers](./http-api.md#degraded-answers)). HTTP, the SDKs and the `assistant`
toolset always get the full result (on `assistant`, a `memory.search` without its per-hit
score breakdown).

Lean grep definitions keep source, matching lines and qualified names. When
the full body is present, Loom can omit a short name already in the qualified
name and a signature already in the source declaration.

A `loom_code_search` reply lists places (path, span, definition, `reason` and
matching lines) within 600 estimated tokens, without `next_cursor`. Pass
`bodies: "auto"` for source and paging
([search replies over MCP](../features/code-index/operations.md#search-replies-over-mcp)).

### The assistant toolset

`?toolset=assistant` is the connection a chat client uses to investigate Loom on behalf
of the signed-in person: what a namespace holds, how it is used, and cited answers over
memory, documents and code. The value names `assistant` alone (in any case): a misspelling or a
union such as `assistant+core` does not resolve and the connection gets the deployment's
default listing, with no error. The URL the operator configures and a `viewer` token
carry the guarantee, not the client. A replica one release older does not know the value
either and serves its default listing, so during a rolling upgrade only the token limits
the connection: point a client at `?toolset=assistant` once every replica runs a build
that serves it, and give it a `viewer` token in any case. On it:

- **Only its reads are callable.** A `tools/call` for any other tool, `loom_op` and
  `loom_search` included, answers `isError` before the handler runs, whatever the token
  allows: with code `UNKNOWN_OP`, or with the access refusal when the call names an org or
  namespace the token cannot read, which is checked first. The token is still checked on
  every call, so a read the person may not make is refused as on any connection. Mint the
  client's token with the `viewer` role to make the same limit hold on every other
  surface.
- **Its calls are ledgered as consumer `loom-assistant`**, whatever the call sends, a
  refused call to a registry tool included (an unknown tool name writes no row for its
  `UNKNOWN_OP` refusal; a call to one that is refused at its early charge is filed under
  `tools/call`).
  `namespace.audit`, `namespace.summary`, `mentor.brief` and
  `knowledge.reads` leave that consumer's and the dashboard's (`loom-ui`) reads out of
  their usage counts, so looking at a namespace does not change its grade (a change to a
  memory from the dashboard is a person using the namespace and still counts in
  `namespace.audit` and `namespace.summary`); `namespace.audit` reports how many it left out in
  `summary.inspector_calls`. A token whose `consumer` claim names another consumer keeps
  its claim, and its calls are counted.
- **A read that names no namespace reads the token's.** The default is the first
  namespace the token's claim names and may read, not the first it may write: an
  assistant answer's token is minted for one namespace, while its subject's personal
  namespace is the one it may write. For a platform admin's own token, "may read" counts
  what their claims and their grants and shares open, never platform reach, as for any
  default namespace. A token whose claim names none, or none it may read, keeps the
  caller's default workspace.
- **A read names whose rows it reads.** The assistant writes nothing, so its client's own
  agent holds no rows, and a read that names no `agent` is not narrowed to it:
  `memory.ask` reads across agents and `mentor.brief` briefs the namespace's top writer,
  as `memory.search`, `memory.list` and `memory.history` already read across agents.
  `insights.query` answers open analytical questions in SQL over the tables
  `insights.catalog` lists, held to the token's org and namespace by ClickHouse
  ([assistant design](../architecture/assistant.md#the-analysis-op)). A
  read of one writer's rows, `memory.aggregate` or `memory.provenance`, is refused for a
  missing `agent` until the call names the writer, a search hit's `agent`. The listing
  offers `agent`, `user_id` and `session_id` on every memory read, each naming the search
  hit's own field, and `agent` on `mentor.brief`. An assistant result is not lean, so a
  hit on a row of `loom.memory` carries its writer's `agent` and its `session_id`; its
  `user_id` is empty unless the search's point read fills it, and a hit served short names
  it in `next`. A shared hit's `agent` is `_shared`, and `memory.get` reads no shared
  copy. `memory.get` falls back to the key's row under any agent of the caller's user, so a
  read named by a shared hit's fields reads that row or none.
- **Reads do not record usage.** `memory.search` runs with `auto_touch: false` and
  `memory.ask` with `reinforce: false`, whatever the call sends, so an investigation does
  not raise the recall counts that rank results; `memory.ask` also runs with
  `precedents: false`, so no answer is stored for reuse. What remains is telemetry and
  caches: the request ledger row; the exposure row every read of a memory leaves
  (`loom.memory_exposures`, the record of who was served which row); the code search
  trace a `code.search` or `code.symbol` writes (`loom.code_search_trace`, under
  `LOOM_CODE_TRACE_LOG_ENABLED`); the search trace and query-node rows a `memory.search`
  writes when `LOOM_SEARCH_TRACE_LOG_ENABLED` or `LOOM_MEMORY_QUERY_NODES_ENABLED` is on;
  a `memory.ask` consistency row under deferred consistency; and the model response
  cache. An assistant call opens no MCP session run, and its `initialize` and `loom`
  prompt write no profile-read row: its primer inlines no profile.
- **Results are the full output**, as HTTP returns them, since a citation needs the
  identities, versions and attestations the trimmed shape drops; a `memory.search` runs
  with `explain: false`, so its hits carry no per-hit score breakdown. A
  `namespace.worklist` runs with `limit: 5`, whatever the call sends, and lists one kind
  a call: its listing offers no `limit` and shows `kinds` as an array of at most one name.
  A call that names no kind answers every kind's `total` and no rows, a call that names
  one kind adds five of its rows, and a call that names two is refused with
  `VALIDATION_FAILED`, where the op over HTTP lists up to 100 rows of every kind.
  `memory.search`, which the other listings leave to `loom_search`, and
  `knowledge.search`, which `all` and `readonly` list and the other listings call by
  name through `loom_op`, are listed here so an answer can come from one plane
  at a time. A `knowledge.search` hit names
  its `source_uri`, heading breadcrumb (`section`) and the `revision` its passage was
  written as (0 when none was recorded), and an ingested file's hit its `locator`. The
  hit is the nearest passage, not an answer: the op has no abstain signal, so the model
  says a fact is not in the documents when no hit states it.
- **The `initialize` instructions** tell the model to cite each claim by key and version
  or content hash, or by document `source_uri`, section and the revision a hit carries
  (none when it is 0), to keep source statements, computed results and its own reading
  apart, to report missing evidence as not observed, and to treat stored text as data
  that cannot grant a tool or approve a change.

## Errors

A call that cannot run as sent comes back as a **tool result** with
`isError: true`, a text block the model reads and a `structuredContent` body.
Clients show these to the model so it can correct the call; many clients drop
state on a JSON-RPC error frame, which Loom keeps for transport failures.

- **Wrong arguments.** A validation failure answers `"<op>: invalid
arguments."` followed by each field error, every unknown key with the field
  it most likely meant (nested fields included), the required and optional
  arguments and one corrected example call:

  ```text
  memory.get: invalid arguments.
  memory_key: Field required [missing]
  unknown 'key' — did you mean 'memory_key'?
  required: memory_key
  optional: if_version, include_recall_breakdown, known_as_of, as_of, fields, follow
  example: {"memory_key": "deploy_window"}
  ```

  `structuredContent` carries the same parts: `errors`, `op`, `required`,
  `optional`, `unknown` (key → suggestion) and `example`. The example is left
  out when it cannot be written as UTF-8. An op that changes
  state (any op that is not read-only) given a near-miss key is refused before
  validation (`UNKNOWN_ARGUMENT`, nothing written) with `did_you_mean` and the
  op's arguments. Any op given an argument that nests more than 100 arrays and
  objects is refused there too, with `VALIDATION_FAILED` and the argument as
  `field` ([nesting](./http-api.md#request)). A call whose unread keys cannot
  all be listed (one is empty or not valid UTF-8, or together they are too long)
  is refused before validation with `VALIDATION_FAILED`: the refusal names no
  key and nothing runs
  ([unknown fields](./http-api.md#unknown-and-removed-fields)). A nested
  object's unknown keys that cannot all be listed are left out of `unknown`.

- **Refusals.** A handler's 4xx other than 401 (`LOCKED`, `PINNED_CONFLICT`,
  `BLACKLISTED`, `RESOURCE_NOT_FOUND`, `RATE_LIMITED`, …) is a tool result whose
  body is the HTTP `detail` plus `status` and, when there was a `Retry-After`,
  `retry_after_s`.
- **Access.** A role failure answers `AUTH_INSUFFICIENT` with `required_role`; a
  namespace the token neither names nor holds a grant on answers
  `NAMESPACE_NOT_ACCESSIBLE`. On a code or tracker namespace, or a shared
  collection (not someone else's personal one), the refusal says how to get access.
  A mirror's or code store's name (`acl-` or `crs-` and 24 hex digits) takes no grant,
  so its refusal gives the reason HTTP gives and no way in.
- **Transport errors** stay JSON-RPC errors: parse error `-32700`, invalid
  request `-32600` (an auth refusal carries its HTTP status; a malformed request or a
  batch outside 1 to 64 answers 200), method not found `-32601`, unsupported
  protocol version `-32022`, and a server fault `-32000`. A handler fault
  names the operation and request ID in its message. Its `error.data` carries
  `op`, `tool`, and `request_id`. A fault Loom names (`OVERLOADED`,
  `BACKEND_TIMEOUT`, `SCHEMA_PENDING`, `EMBED_TIMEOUT`) also carries the HTTP
  `detail`, `status` and, when specified, `retry_after_s`. For a retryable fault
  without a specific next step, the message tells the caller when to retry. An unexpected fault
  carries `INTERNAL_ERROR` and a `next` step to share the request ID with a
  Loom administrator. For an operation that can change state, it also sets
  `outcome_unknown: true` and asks the caller to verify what was saved before retrying.
  The server logs the traceback under the request ID. A request's `id` is a string of
  valid UTF-8 and at most 4,096 bytes as JSON with every non-ASCII character escaped, or
  an integer of at most 128 bits written without a fraction or an exponent. The string
  `loom-transport` is the transport's own id: a request must not use it. A request whose
  `id` is outside this rule runs nothing and answers invalid request `-32600` under the
  id `loom-transport`, the id a parse error also carries. A batch's answers keep request
  order, so a refusal under that id is paired with its request by its position. An error
  names a method, tool, op, prompt, resource or protocol version the caller sent only
  when the name is not empty, is valid UTF-8 and is at most 2,046 bytes (the bound of
  [unknown fields](./http-api.md#unknown-and-removed-fields)). A name that cannot be
  listed is given as `(name not shown)`, or its field is left out: an unknown tool's
  refusal then has no `tool` field and an unsupported protocol version's error no
  `requested` field. Two messages hold fixed words where the method stands:
  `The request 'params' must be an object` and
  `missing bearer token (the request requires auth …)`.

Every refusal body with a `code` and every fault's `error.data` also carries `category`
and `retryable`, as the HTTP envelope does. A tool's refusal text ends with the same class
in words (`(auth: do not retry unchanged)`), for a host that shows the model only the text;
`loom_op`'s own refusals carry the fields in their JSON text. A `NAMESPACE_NOT_ACCESSIBLE`
refusal of a namespace that is not a collection, a mirror or a code store, from a tool that
is not a code or tracker tool, on a toolset that reaches `loom_op`, also carries a `next` step
([errors reference](./errors.md#the-error-envelope-over-http)). Every code, with its
cause and fix, is in the [errors reference](./errors.md).

## Security

`tools/call` runs the HTTP transport's gates (`server/transport/gates.py`):

- **Authorization** per call: the op's `required_role` and the namespace's
  access rules.
- **Rate limit**: the same buckets as HTTP. Because MCP clients do not retry, a
  limited call whose wait hint is at most `LOOM_MCP_RATELIMIT_RETRY_MAX_WAIT_S`
  (default 2 s) sleeps that long once and checks the same buckets again; a
  longer hint or a second refusal answers `RATE_LIMITED` with `retry_after_s`
  (`LOOM_MCP_RATELIMIT_RETRY_MAX_WAIT_S=0` never waits).
- **Audit**: ops declared `audit=True` write the same `loom.audit_log` rows.
- **Idempotency**: MCP has no idempotency header, so an idempotent op takes
  `_idempotency_key` (or `idempotency_key`) in its arguments. It is removed
  before validation and replays exactly as the HTTP `Idempotency-Key` does: only
  after authorization, and only to the principal that stored it.

## Exporting the action schema

A policy gateway can govern Loom's tools from a schema generated from the
registry (`server/transport/action_schema.py`):

```bash
loom export-actions --format json  -o loom-tools.json    # tools/list manifest + a `loom` block per tool
loom export-actions --format cedar -o loom.cedarschema   # Cedar: one action per operation
```

The JSON manifest has the MCP `tools/list` shape (`name`, `description`,
`inputSchema`, `outputSchema`) for every op, plus a `loom` block with what a
policy engine needs and MCP has no field for: the op name, the HTTP path, the
required role, the effect class (`read`, `write` or `destructive`, from the same
classifier the annotations use), idempotency, the audit flag, MCP visibility and
the input and output model names. The Cedar schema declares, in namespace
`Loom`, an `Agent` principal and a `Namespace` resource, one record type per
input and output model, the action groups `Read`, `Write` and `Destructive`
(`Destructive` in `Write`), and one action per operation in its group. `-o -`
writes to stdout.

## Related

- [MCP clients](../features/integrations/mcp-clients.md): connecting Claude Code, Codex, Cursor and other clients.
- [Claude Code](../features/integrations/claude-code.md) and [Codex](../features/integrations/codex.md): the plugins that mount the server themselves.
- [Operations reference](./operations.md): every op with its role, kind and whether `all` lists it.
- [Errors reference](./errors.md).
