---
description: Loom records who wrote each memory row and uses namespace roles to control what callers can read and write.
---

# Identities and namespaces

Loom answers two questions on every call: whose row is this (the identity tuple, plus
two columns the server stamps), and may this caller touch it (the token, the namespace's
grants and its classification). This page explains the model. Minting and revoking
tokens is in [Tokens and grants](../guides/tokens-and-grants.md); enforcement is in
[Security](../architecture/security.md).

## Where namespaces fit

- An **org** is the tenant.
- A **namespace** is the unit of sharing and access inside it. A deployment usually has
  one per team or project, one per bot that must stay isolated, one `personal-<slug>`
  per person, and one `code-<repo>[-<branch>]` per indexed branch.
- Every member of a namespace reads every row in it.
- `agent` records who wrote a row; it is not a boundary.
- `user_id` / `read_scope=own_user` separates end users inside one bot's namespace.
- Access is a role (viewer/writer/admin) on a namespace, carried by a token or added by a
  grant.

## The identity tuple

Every row carries five identity columns:

```
(org, namespace, agent, user_id, session_id)
```

| Part         | Meaning                                                                                      | Default                                                                                               |
| ------------ | -------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `org`        | The tenant. Nothing crosses an org boundary except through a wildcard operator token.        | (required; single-user mode fills it, below)                                                          |
| `namespace`  | The unit of isolation and sharing inside an org. Every read is scoped to `(org, namespace)`. | (required; single-user mode fills it, below)                                                          |
| `agent`      | Who wrote the row (`support-bot`, `claude-code`). Authorship, not a read boundary.           | (required; single-user HTTP fills it on some ops, [HTTP reference](../reference/http-api.md#request)) |
| `user_id`    | The end user the row is about.                                                               | `-`                                                                                                   |
| `session_id` | One conversation or run of a conversation.                                                   | `-`                                                                                                   |

Many operations also take `run_id` (default `-`) to scope a write or read to one task
execution. The token fixes the org and the namespaces a caller may reach; the rest of the
tuple travels in each request body. The SDKs bind `(org, namespace, agent)` when the
client is constructed and pass `user_id`, `session_id` and `run_id` per call, `-` for
each one a call does not name. Where one of these fields filters a read (searches, asks,
the startup pack, conversation and run listings, `memory.update`'s key lookup), `-`
means no filter: a search that names no run reads every run's rows. Where the field is
the row's address (`memory.get`, `memory.list`, `memory.stack`, working memory, profile
writes, saved messages), `-` is the row written with no user, session or run.

**Reads span every author.** A read defaults to `agent="*"`: every row of the namespace,
whoever wrote it. Passing an `agent` only narrows. `user_id` and `session_id` on a read
filter to rows written under them.

**Why the tuple leads the tables.** The sort keys of `loom.memory` and
`loom.memory_embeddings` start with `(org, namespace, agent, user_id, session_id)`, so a
read scoped to one namespace is a primary-key range in ClickHouse rather than a scan, and
naming an agent narrows it. A read across agents, the default, filters `user_id` and
`session_id` inside the namespace's range: the key skips granules on them only as far as
the agent column allows, and no skip index covers them. Any scoped read still reads at
least a granule of every part its range spans
([memory at scale](../benchmarks/results.md#memory-at-scale)).

### What the server stamps

Two more columns are decided by the server on every write and are never read from the
request body, except that a caller may downgrade `source_class`
(`server/memory/app/provenance.py` for `actor`, `server/memory/domain/provenance.py` for
`source_class`):

| Column         | Values                                                                 | Decided by                                                                                               |
| -------------- | ---------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `actor`        | `human:<subject>` or `process:<subject>` (a service account)           | The verified token (`writer_actor`). A queued job or CLI import writes as the principal that started it. |
| `source_class` | `asserted`, `extracted`, `observed`, `derived`, `imported`, `external` | The operation and the `source_trace` convention (`source_class_for`).                                    |

A request may declare only a downgrade of `source_class`: `external` (content from a tool
or page), `imported` or `derived`. Asking for anything else is a 422. The reason is that
provenance feeds ranking and `memory.ask`'s choice of evidence: if a caller could label
scraped text `asserted`, the label would mean nothing. `agent` is caller-supplied because
it names a role in the system, while `actor` is the authenticated principal behind it.

## Orgs and namespaces

An **org** is a tenant; a **namespace** is where rows live and the unit access is
granted on. A namespace comes into being when it is registered (`namespace.register`,
which makes the caller its `admin`), claimed at sign-up, provisioned by the server (the
single-user namespace, and a `personal-<slug>` namespace for each signed-in person), or
created for an indexed repository. Its directory row in `loom.namespaces` carries its
configuration: description, kind, visibility, join policy, conflict and proposal policy,
cost cap, retention and retrieval defaults.

| Namespace kind | Holds                                             | Read by                                                                      |
| -------------- | ------------------------------------------------- | ---------------------------------------------------------------------------- |
| `memory`       | Facts, documents, conversations: the default kind | memory, knowledge and conversation operations, and fan-outs                  |
| `code`         | One indexed repository and branch                 | the `code.*` operations, addressed by name; `loom_search` under a code scope |
| `bench`        | A benchmark corpus                                | benchmarks; its traffic is classed `bench`                                   |

A search that fans out over all of a caller's namespaces spans the `memory` kind only
(`LOOM_MEMORY_SEARCH_FANOUT_KINDS`): sweeping every code index for a personal fact costs
a statement per index and finds nothing.

**Why namespaces, not per-agent stores.** The common case is several agents and people
that should see the same facts: a team's deploy window, a customer's history. Making the
namespace the read boundary means sharing is the default inside it and absent across it,
and a person or bot is given access by granting a role on a namespace, not by copying
rows.

### Visibility, joining and restriction

| Setting             | Values                                          | Effect                                                                                                                                    |
| ------------------- | ----------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `visibility`        | `private` (default), `public`                   | A public namespace is listed in `namespace.browse` and can be joined. Visibility grants no read by itself.                                |
| `join_policy`       | `open`, `approval`, `closed`, `inherit` (unset) | What `namespace.join` does. `inherit` resolves to `open` for a public namespace that does not require approval, and `approval` otherwise. |
| `requires_approval` | `true`, `false`                                 | Read only under `inherit`: every join then waits for an admin (`grants.approve`).                                                         |
| `classification`    | `standard` (default), `restricted`              | Switches every widening default off (below).                                                                                              |

On an `open` namespace a `viewer` join is active at once and a `writer` or `admin` join is
pending until an admin approves it; on `approval` every join is pending; `closed` refuses
joins. A restricted namespace (by its directory row or, for a repository, its config)
admits nobody at once: unless its rule is `closed`, a join for more than a caller holds
there is pending, as on `approval`, and to a caller with no grant or request there
`namespace.join` answers as for an absent name, except on a repository (a `code` directory
row) whose rule resolves to `approval`, where their join is pending too.

A **restricted** namespace (`classification=restricted` on its directory row, or on its
entry in `LOOM_CODE_REPOS_JSON`) admits a call only when the token belongs to the
namespace's org, names the namespace literally (not through `*`), holds a role there that
reaches the operation's role, and the token's own subject holds a live direct grant.
A token that wields `platform_admin`
([who wields platform_admin](../architecture/security.md#who-wields-platform_admin)) can
also read registered repositories, including restricted ones, subject to deployment
tenancy and the restricted serving kill switch. This does not extend to writes or
restricted namespaces that are not repositories
([repository read authority](../architecture/security.md#restricted-namespaces)). No
org-readable rule, public visibility, wildcard, inherited service-account grant or
`org_admin` bypasses restriction, and a refusal does not reveal whether the namespace
exists. Fan-outs, context packs and rollups skip restricted namespaces the caller cannot
read, and each admitted request is audited. The step-by-step setup is in
[Tokens and grants](../guides/tokens-and-grants.md#restricted-namespaces-classificationrestricted).

## Roles

Roles are ordered, and a higher role satisfies every check for a lower one. Each
operation declares the minimum role it needs (`GET /v1/operations` lists it).

| Role             | Grants                                                                                                                | How it is held                                                                                                                                                                                                                                                       |
| ---------------- | --------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `viewer`         | Read.                                                                                                                 | Token claim or namespace grant.                                                                                                                                                                                                                                      |
| `writer`         | Read, and write memory, knowledge and the other data planes.                                                          | Token claim or namespace grant.                                                                                                                                                                                                                                      |
| `admin`          | Administer one namespace: grants, configuration, policy, restores, promotion to the shared layer.                     | Token claim or namespace grant; registering a namespace makes you its admin.                                                                                                                                                                                         |
| `org_admin`      | Org-wide views (for example cost without a namespace).                                                                | A recognised gate with no in-product assignment path.                                                                                                                                                                                                                |
| `platform_admin` | Every namespace of every org but restricted ones and repositories (which it reads), and the cross-org operator views. | Conferred at login to the handles and verified emails in `LOOM_PLATFORM_ADMINS` and to members of the IdP group `LOOM_OIDC_PLATFORM_ADMIN_GROUP` names, and to the tokens of a bot registered `--platform-admin`; minted only for a service account, with an expiry. |

Grants carry only `viewer`, `writer` or `admin`, and so do the tokens Loom mints, but for a
`platform_admin` one: org-wide power is an operator decision in configuration, in the
identity provider's platform-admin group or at bot registration, not something a token can
carry away. Code namespaces have readers (`viewer`) and maintainers (`admin`) and no
`writer`.

## Who may call what

A call on `(org, namespace)` is allowed when the namespace is not restricted (or passes
the restricted checks) and either the token's own role for that namespace reaches the
operation's role, or a live grant does. A token that wields `platform_admin` reaches
every namespace of every org but a restricted one or a repository,
whatever its token names, though an `ns_write` claim still bounds its checks at writer
or above ([the gate](../architecture/security.md#the-gate), step 8). Only Loom's own
sign-in (the dashboard, `loom login`) and an operator's or a platform-admin bot's token
wield the role. A third-party client's sign-in session, a scoped or delegated token and
a subject a trusted caller acts for count it as `writer` at every check: they keep their
claim and grants and nothing more
([who wields the role](../architecture/security.md#who-wields-platform_admin)).

- **The token** (`sub`, `org`, `namespaces`, `roles`, optional `ns_roles` and `ns_write`)
  says which namespaces the caller reads, in priority order, and with what role. A
  **scoped** token (`ns_roles`, per-namespace roles) is authoritative for exactly the
  namespaces it lists. A **flat** token applies its `roles` to every namespace it names.
  `ns_write` narrows writes to a subset, so one token can read a team namespace and write
  only its own:

  ```
  namespaces = ["team-shared", "agent-private"]
  ns_write   = ["agent-private"]
  ```

- **Grants** (`loom.namespace_grants`, one row per `(org, namespace, subject)`) add a role
  on one namespace above what the token carries.
  - **A claim goes no further than the grant.** Where the subject holds a grant row on a
    namespace the token names, of any status, the claim reaches no further than that grant:
    a revoked or lowered grant (`grants.revoke`, `grants.create` with `replace=true`,
    `namespace.leave`, a released claim, a restore) ends every older token's claim there,
    and a pending or rejected request caps it at no access. A scoped token keeps its own
    role there, capped at the live grant. No grant caps a `*` claim or a platform
    administrator's own authority.
  - **What is not touched.** A namespace the subject never held a grant on keeps its
    claim; revoke the token to take that away.
  - **When it applies.** The process that changed the grant applies it at once, every other
    within `LOOM_ACL_WATERMARK_POLL_SECONDS` (default 1 s), on this server or another.
- **Service accounts inherit.** A service account with no grant of its own on a namespace
  uses its creator's grant there, so a token minted from the dashboard follows the person
  who made it, except on a restricted namespace.
- **Operations addressed by an org-wide id**, such as `memory.get_by_id`, authorize the
  caller on the scope that holds the row. When the caller lacks the op's role on the
  row's namespace, they answer as for a missing row, so a refusal never confirms that
  the id exists ([row-scoped operations](../architecture/security.md#row-scoped-operations)).

Why tokens plus grants: the token is verified locally on every call without a lookup,
which keeps the hot path cheap; grants let an admin give and take access without
re-issuing tokens. Revocations are shared through ClickHouse and reach every replica
within the revocation cache interval.

## Reading several namespaces

A search can read several namespaces at once: `namespace_scope` is `this` (the addressed
namespace) or `all_mine` (the addressed namespace plus the caller's own). `memory.search`
takes a third value, `taken_up`: the addressed namespace as `this` reads it, and up to
three hits of the namespaces the caller took up in a separate list, `taken_up_results`
([filters and scope](../features/memory/search-and-ask.md#filters-and-scope)). Where the
deployment's default is `all_mine`, `taken_up` reads as `all_mine`. What a call that
names no scope reads depends on the reader:

| Reader                         | With no `namespace_scope`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `memory.search`, `memory.ask`  | `this`, or `all_mine` where that is the deployment's default (`LOOM_MEMORY_SEARCH_DEFAULT_NAMESPACE_SCOPE`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `loom_search` (`search.query`) | `all_mine`; pass `this` to read the addressed namespace alone                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `context.pack`                 | It takes no `namespace_scope`. With a `query`, its `memories` section is a search that follows the deployment's default, so on a stock server it reads the addressed namespace alone. With none, a `startup` pack lists the addressed namespace's pinned and newest rows whatever the default, and a pack in another mode has no `memories` section. Its `knowledge` and `conversations` sections read `all_mine`, and its `other_namespaces` section the guide and pinned rows of up to three other namespaces the caller has taken up ([what a session is given from other namespaces](../features/namespaces-and-sharing.md#what-a-session-is-given-from-other-namespaces)) |

`memory.for_file` takes no `namespace_scope` either: it reads the addressed namespace and
the ones the call names. Where
the deployment's default is `all_mine` (`LOOM_MEMORY_SEARCH_DEFAULT_NAMESPACE_SCOPE`) and
the call names its repository with a `repo:` tag, it also serves the rows the caller wrote
in their other namespaces (under any spelling of their principal; every row for a call
with no token where auth is off), so a lesson of theirs that a prompt is served is also
served for the file it is about. A row a background worker or another principal wrote there is not the caller's by
this rule, and is not read. Those rows take the places `top_k` and the token budget leave after the others,
each on one capped line that names its namespace; when they are the only rows and the budget has room for none,
`rendered` is empty. Another person's row in a shared
namespace is not read this way: a team's rows come from the namespaces the call names.
Memory search lists the
namespaces in scope in `namespaces_searched` (a tiered search can stop before the last of
them) and the ones the cap left out in `namespaces_skipped`.

The caller's own namespaces depend on the token:

| Token                                                       | Namespaces `all_mine` adds                                                                     |
| ----------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| Flat (most tokens; `loom mint-token`, self-signup)          | The namespaces the token names, plus every namespace the subject holds a grant on              |
| Scoped (`ns_roles`; a token for _Only what you choose_)     | Exactly the namespaces the token lists, in that order; grants added later do not join          |
| Delegated with `*` (a token for _Everything you belong to_) | The creator's live grants, so a namespace the person joins later is searched too               |
| Delegated naming namespaces                                 | The ones it names where the creator still holds a grant                                        |
| None, auth off (`single-user`)                              | The namespaces the single user holds a grant on: the default one and every one they registered |

Then the list is narrowed:

- **Kinds.** Only namespaces of the kinds in `LOOM_MEMORY_SEARCH_FANOUT_KINDS` (default
  `memory`) are swept. Code and benchmark namespaces are read by name or with their own
  tools. The exception is MCP `loom_search` under a code scope: it also reads the scoped
  repository's trunk code namespace, for its documents and decisions, when the caller may
  read it ([unified search](../features/unified-search.md#which-namespaces-it-reads)).
- **Restricted namespaces** stay only when the caller passes the restricted check.
- **Soft-deleted namespaces** (`namespace.delete`) are dropped, standard or restricted:
  their memories reach only a call that addresses them, which their admin makes to review
  them before bringing them back. A call that names no namespace never lands in one.
- **The cap.** Besides the addressed namespace, at most
  `LOOM_MEMORY_SEARCH_FANOUT_MAX_NAMESPACES` (default 32) are read, in the caller's list
  order: a scoped token's order, or a delegated token's named list; otherwise by name. A
  scoped token keeps its first ones; for anyone else the cut drops public namespaces
  before private ones. Memory, knowledge and conversation search name the rest in
  `namespaces_skipped` (every page of a paged memory search too), and `loom_search` says
  so in its text; address one by name to read it.

The addressed namespace is always searched, and first: the fan-out only widens a search.
Memory search then reads in tiers. For a scoped token the other namespaces follow in its
order, and the search stops at the first namespace, the addressed one included, whose best
match reaches `LOOM_MEMORY_SEARCH_TIER_STOP_SIMILARITY` (0.40): a namespace later in the
order is not searched, so a better match there is not returned. For anyone else the
addressed namespace and the private ones are read first, and the public ones only when
that first pass comes up short.

Some namespaces a caller can read are not its own and are never swept: those reached
through a `*` claim or an org or platform role, public namespaces it has not joined, and
namespaces it created by writing into them (they get an owner row but no grant, so a
harness that writes a namespace per task does not widen every later search). Address
them by name. A search covers one org, the token's own.

## Read scope inside a namespace

Membership is the read boundary, which is right for a team's shared memory and wrong for
one agent that serves many end users through one token: a prompt from one user could pull
another user's memories into the answer. `read_scope` bounds a read inside the namespace:

| `read_scope`          | A read returns                                        |
| --------------------- | ----------------------------------------------------- |
| `namespace` (default) | every row of the namespace                            |
| `own_user`            | rows written under the `user_id` the request names    |
| `own_session`         | rows written under the `session_id` the request names |

`memory.search`, `memory.search_trace`, `memory.ask`, `memory.recall`, `context.pack`,
`namespace.inventory`, `profile.render` and `profile.structured` take it; `profile.structured` refuses
`own_session`, since a user's profile spans their sessions. A token can carry a
`read_scope` claim (and a pinned `read_user_id`) that is a ceiling: a request can narrow it but never widen it, and a
scoped read without the `user_id` or `session_id` it binds to is refused with
`IDENTITY_INCOMPLETE` instead of silently widening. Mint `own_user` tokens for
multi-user agents.

Both transports resolve the scope once, when they admit the call, and every read of
memory rows in that call carries it, whichever op made the read: `memory.get`,
`get_by_id` (another user's id answers `found=false`), `list`, `bulk_get`, `history`,
`timeline`, `related`, `evidence`, `conflicts.list`, `memory.proposals`, session briefs,
digests, procedures, working memory and the `loom_search` legs. Under a scope narrower
than `namespace`:

- `user_id="*"` is refused with `AUTH_INSUFFICIENT`, and so is `session_id="*"` under
  `own_session`.
- A token pinned with `read_user_id` acts only as that user, on writes too: a body naming
  another `user_id` is refused with `AUTH_INSUFFICIENT` on every op whose input has a
  `user_id`, and a body that names none (or `-`) runs as the pinned user. An op whose
  input has no `user_id` ignores the name: the call runs and is recorded as the pinned
  user.
- A write's answer names no row outside the scope: a merge into, a duplicate of or a
  pinned conflict with another user's row reports the verdict without that row's id,
  hash or key, and `conflicts.list` drops such peers from `conflict_with`. A pinned row
  still blocks a close write from any user (a namespace-wide invariant): a foreign pinned
  row within the conflict distance refuses the write, unnamed, however many of the
  writer's own rows sit closer. The narrowed writer's check reads the namespace's pinned
  rows (their type taken from the memory row) beside its own scoped read, so it costs at
  most about twice a namespace-wide writer's. A deferred
  `memory.set_from_messages` (`defer=true`, or `extraction_defer_agents`) stores the
  request's scope with it and replays under that scope. `run.begin` with
  another user's `run_id` starts a new run under a fresh id, and `run.complete` on it
  answers `NOT_FOUND`. A begin with a caller-supplied id claims it in ClickHouse Keeper
  (`loom.agent_run_claims`), or in Postgres (`loom.run_claims`) under the Postgres
  authority, and releases the claim once its run row is written, so of two users' concurrent
  begins on one id exactly one keeps it. A begin that fails before its row keeps the claim,
  so no other user's begin can take the id. While Keeper fails a begin only checks the run
  row; then a narrowed token keeps a supplied id only to re-open its own existing run, and a
  new one gets a server-made id, so a client that makes the id itself must use the returned
  `run_id`. While Postgres fails, a begin with a supplied id answers 503
  `POSTGRES_UNAVAILABLE`.
- Session briefs are kept per user (per session under `own_session`): two users saving
  the same `brief_key` get two briefs, each sees only its own, and a namespace-wide
  token lists them under keys prefixed `~<user>~` (or `~<user>~<session>~`).
- `code.search` breaks ties with the scope's own user's recent files, whatever
  `user_id` the body names.
- `memory.search`'s term leg serves a governed definition under any read scope: an admin
  published it for every reader of the namespace ([governed definitions in
  search](#governed-definitions-in-search)).
- A `context.pack` leg the scope cannot bound (conversations, which carry no user, and
  the runs manifest, which reads every session of a user) answers nothing.
- `context.pack` keeps its memories, decisions and procedures sections to the request's
  `session_id` under `own_session` only. Under `own_user`, as under `namespace`, the
  session names the reader (its working memory and the pack's ledger rows), and those
  sections read the rows of every session.
- `namespace.inventory` counts memories and runs, and the agents, authors and subjects on
  its memory rows, inside the scope; documents and members namespace-wide (as `knowledge.*`
  and `grants.list` read them), and lists records (one per key, whoever wrote it last)
  and integrations (`webhook.list` is refused) as not counted (`complete: false`).
- A blacklist pattern refuses every user's writes but records no user (its
  `created_by` is the token subject, which every per-user token of one backend
  shares), so every `blacklist.*` op is refused with `AUTH_INSUFFICIENT`: patterns
  are added, listed, removed and swept with a namespace-wide token. A pattern still
  refuses a narrowed token's write, and that 422 names no pattern id or reason.
- `policy.decisions` lists only the caller's own decisions. `memory.unlock` and
  `memory.unpin` (admin) reach only the caller's own rows, like `memory.lock`.
- An op that cannot bound its answer to one user (the entity graph `facts.*`,
  `conversation.*`, namespace exports, admin and curation ops,
  `ops.projection_failures.*`, `erasure.*`, `audit.list`, `cost.agent_summary`,
  `agents.connected`, and `namespace.worklist`, whose served counts carry no user or
  session) is refused with
  `AUTH_INSUFFICIENT`, and so is a write to a table keyed without a user, where it
  would overwrite another user's row: `memory.record.write`, `decision.record`,
  `procedure.record_run` and `context.offload`. `memory.set_from_messages` skips its
  `record_schema` projection into records and says so in `degraded`. A token whose
  scope does not resolve (an `own_session` ceiling and a body naming no session, or an
  unpinned `own_user` token and a body naming no user) is refused on every read it
  scopes and on every write whose body carries a user or session (and `cost.summary`),
  rather than run as user `-`. Under `own_session`, ops with no session field
  (`cost.summary`, `memory.outcome`) are therefore always refused. The code-index ops
  (`code.*`) carry a user for attribution only and are admitted; a memory read inside
  them is refused. The agent-use ops (`code.agent_use`, `code.agent_sessions`,
  `code.session_timeline` and the hook's `code.hook_events`) are refused: their rows
  belong to a principal, not to one user. So are `code.repo.remove` and
  `code.repo.remove_all`: retiring an index erases every user's rows in its namespace.
  Namespace-wide rules (`policy.set`, `policy.delete`,
  `memory_schema.register` / `propose` / `approve`, `blacklist.*`) need a
  namespace-scoped token, and so does `policy.check`, which evaluates the caller's
  rules over every user's calls. The list is
  `server/identity/domain/read_scope.py` (`SCOPED_OPS`, `NARROW_SAFE_OPS`), and an op
  it does not name is refused.

## Agent-written rows and the shared layer

Inside a namespace, rows in `loom.memory` are keyed by the full tuple: the same
`memory_key` written by two agents, or for two users, is two rows. That is the per-agent
("private") layer, and it is what `memory.search` reads by default (`scope="private"`).
"Private" here means _not promoted_, not _hidden_: every reader of the namespace can read
these rows unless `read_scope` narrows it.

The **shared layer**, `loom.shared`, holds one row per `(org, namespace, memory_key)`: a
namespace-owned, canonical version of a fact that no longer belongs to the agent that
learned it. `memory.promote` copies a row into it, with a rationale and an optional
approver, and `memory.demote` retires it (the response says whether that happened
inside the promotion's `reversible_for_days` window, default 7, up to 90). A search with
`scope="shared"` reads that layer, and `memory.lineage` walks a shared row back to its
promotion. `memory.promote` and `memory.demote` need `admin`. `memory.cross_promote`
copies a row into another namespace, with provenance, for a caller who is admin on both.

A `definition` is promoted only:

- From its live namespace-wide row (agent, user and session `'-'`, `active`, not retired
  by a supersession and not past its `expires_at` or `valid_to`) under a `definition/`
  key, to that same key; a row of another type is never promoted under a `definition/`
  key. Else 422 `DEFINITION_PROMOTION_REFUSED`.
- With the hash it approves (`approved_sha256`, the row's `content_sha256`): refused
  without it (422 `VALIDATION_FAILED`), and with 409 `PRECONDITION_FAILED` when the text
  no longer has it.
- With a value that is a JSON object holding a non-empty string `term` and, optionally,
  a list of string `aliases`; else 422 `VALIDATION_FAILED`. Its `applies_to` (the team,
  product or period it is for, and the reason) is part of the approved text and no
  condition: declaring or changing it is an edit, which needs a new promotion.
- Not labelled `medium` and not reading as `medium` or `high` (422
  `SENSITIVE_DEFINITION_REFUSED`; a `high` label answers
  `HIGH_SENSITIVITY_PROMOTION_REFUSED` first, as for any row).
- Within `memory_shared_definitions_max`: a new key at the ceiling, or any promotion
  while the namespace is past it, is refused (409 `DEFINITION_CEILING`).
- Under a name no other live shared definition holds as its term or an alias (409
  `DEFINITION_NAME_TAKEN`, naming the keys and the names), names compared folded: format
  characters dropped, NFKC, whitespace collapsed, case-folded, then NFKC again. A
  declared `applies_to` changes none of this: one definition of a name is shared, and a
  second for another team, product or period stays an unshared row.

One namespace's definition promotions, with their ceiling and name checks, and its
definition demotes run one at a time, the last to run deciding whether the definition is
shared (503 `OVERLOADED` when another holds the namespace past a 10 s wait). Demoting a
definition gives back its name and its place. The token's actor is its `promoted_by`:
`approver` and `promoted_from_candidate_id` are ignored and named in `ignored_args`, and
no close shared row under another key refuses it. `learnings.review` promotes no candidate
of type `definition` to memory.

A shared definition is **governed** while it was promoted from exactly one row, the
namespace-wide row under its key, and that row is `active`, not retired by a supersession,
not past its `expires_at` or `valid_to`, neither labelled nor graded `medium` or `high`,
and holds the text the shared copy holds (the served hash of both, so a store that orders
an object's keys differently is no change). An edit, a relabel to `medium` or `high` or a
tombstone of the source ends it; reverting the edit to the approved text makes it governed
again with no new promotion. `memory.search` leaves out a shared definition whose
namespace-wide source is gone (deleted, or tombstoned by the expiry sweep) or labelled
`medium` or `high`, since the shared layer has no label of its own. When a source cannot
be read, it leaves out every shared definition. A copy promoted from a row other than the
namespace-wide one is judged by the namespace-wide row under its key: withheld when there
is none, served on that row's label otherwise. The copy itself stays: a relabel back, or
the source written again, serves it again, and `memory.demote` retires it.
`memory.definitions.list` (admin) lists the namespace's live shared definitions, the most
recently promoted first and at most twice `memory_shared_definitions_max`, with `count` of
them all. Each entry carries its key and `promoted_at`; one within the ceiling also
carries its term and aliases, its `verdict` (`governed` or `lapsed`), the `lapse_reason`
(`not_namespace_wide`, `no_term`, `gone`, `superseded`, `conflicted`, `duplicate`,
`not_active` for any other status, `expired`, `ended` past its `valid_to`, `changed` or
`sensitive`) and, for a governed one, `lost`: each name it loses to another governed
definition that holds it, as `name` and the `winner`'s key (the latest promotion wins, a
tie settled by its promotion event). One past the ceiling is `capped`, and its source is
not read. The dashboard's Review queue shows this list on its **Definitions** tab
([the Review queue](../features/dashboard.md#the-review-queue)).

### Definitions that differ

`memory.definitions.disputes` (viewer, experimental) lists the names that two or more of a
namespace's definitions hold while their texts differ. It compares the live definitions
saved for the whole namespace (agent, user and session `-`) under a `definition/` key. A
row an agent saved under its own name, a deleted, expired, ended or superseded row and a
row labelled `high` are not compared. Over MCP a write lands under the client's agent, so
a definition that is compared is saved by a call that names `agent: "-"`. A definition's
names are its term and aliases, folded as the name checks fold them. Its text is its `body`
with case and spacing folded, or the served hash of its whole value when it has no `body`
string, so two definitions that say the same in another case or spacing do not differ.

Each dispute carries its `names` (names held by the same definitions are one dispute), its
`state` and its `claims` in key order: each definition's key, id, version, content hash,
term, aliases, `body` and `applies_to`, then where it came from (`actor`, `source_class`
and `source_resource_id`, as its current version stores them) and the open reports that
ask for its correction (`reports`, at most twenty, and `reports_incomplete` when more
exist). An administrator of the namespace reads every open report on a claim's current
text and anyone else the ones they filed; `reports_unread` on the answer is true when
the reports could not be read, and every `reports` is then empty
([disputes on reads](../features/memory/conflicts-and-refusal.md#disputes-on-reads)).
None is preferred: the read marks no row, writes
nothing and changes no search ranking, so a caller shows both or asks which applies. The
claim an admin approved is the one whose key a `governed: true` search hit carries. `term`
narrows the answer to the dispute that holds one name. A name whose dispute is neither
`alternatives` nor `allowed` is listed on the namespace's
[worklist](../features/namespaces-and-sharing.md#disputed-definitions-in-the-worklist)
until a definition is revised or both are recorded as applying.

One definition per name is governed in a namespace. A promotion under a name another
shared definition holds is refused (409 `DEFINITION_NAME_TAKEN`) whatever scope it
declares, so a second team's definition stays a row saved for the whole namespace with
its declared `applies_to`. A search that serves the governed one carries the other with
it ([using retrieved guidance](../features/memory/history-and-provenance.md#using-retrieved-guidance)).

A definition says what it is for in its value's `applies_to`, an object of up to five
keys, each a string:

| Key                              | Holds                                                                                                                                                                | Longest        |
| -------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------- |
| `team`, `product`                | A name.                                                                                                                                                              | 64 characters  |
| `effective_from`, `effective_to` | The first and the last day of the period the definition applies in, each written `YYYY-MM-DD`. Both days are in the period, and a key left out leaves that end open. | 64 characters  |
| `note`                           | The reviewer's reason. It is served and tells no two definitions apart.                                                                                              | 500 characters |

A claim's `applies_to` carries the declared keys in that order with their values as
written, trimmed. A blank value declares nothing for its key only, and the other keys
still count; an empty object declares nothing.

Two claims are separated when both declare `team`, or both declare `product`, with values
that differ once folded as names are (case and spacing make no difference), or when both
declare a period and the two periods share no day: one claim's `effective_to` is before
the other's `effective_from`. A period that ends on the day another starts shares that
day with it. An open end reaches every day on its side, so a period with only an
`effective_to` and one with only a later `effective_from` are apart. A scope or a period
on one side only, and `team` on one side with `product` on the other, separate nothing.

A declared scope is not valid when `applies_to` is not an object, or holds another key, a
value that is no string, a value longer than its bound, a date that is not a calendar day
written `YYYY-MM-DD`, or an `effective_to` before its `effective_from`. A write stores
such a scope as any value, and the read reports it: the claim's `applies_to_invalid` is
true and its `applies_to` is empty. The whole object then declares nothing, its team and
product included, so a misspelled key separates no definitions and the dispute stays
open. The read judges the value `memory.get` serves, whose strings are the ones written:
`2025-1-1` and `2025-02-30` are stored and served as they are, and neither is a valid
date.

A dispute's `state` is `alternatives` when every two of its claims whose texts differ are
separated: the definitions are for different teams, products or periods, and a caller
asks which applies. It is `allowed` when every such pair is separated or covered by a decision that
both apply, at least one of them by a decision: an admin recorded that the definitions
differ on purpose, and a caller shows both. It is `confirmed` when every such pair is
separated, covered by a decision that both apply or covered by a confirmation that the
two disagree, at least one of them by a confirmation: an admin looked and recorded that
the definitions disagree, and nothing is settled. Otherwise it is `suspected`: the
definitions may contradict each other, and no current record covers every pair that
differs. Each pair check counts as 16 characters against the 256 KiB a call reads, and a
dispute whose pairs that bound does not pay for stays `suspected`.

A decision that two definitions both apply is bound to both texts. It is recorded with
the content hash of each definition, and it covers the pair only while both definitions
still have those hashes: an edit to either one ends it, and the dispute reads `suspected`
again until an admin decides on the new text. It covers its two definitions and no other,
so a third definition under the name whose text differs leaves the dispute `suspected`. A
dispute's `exceptions` lists the decisions recorded for pairs of its claims: the two keys
(`memory_key_a`, `memory_key_b`), `allowed_at`, `allowed_by`, the `reason`, and `current`,
which is false once either text changed.

A confirmation that two definitions disagree is bound to both texts the same way: it
holds the content hash of each definition and counts only while both still have those
hashes, so an edit to either returns the dispute to `suspected`. A dispute's
`confirmations` lists them, apart from `exceptions`: the two keys, `confirmed_at`,
`confirmed_by` (the actor of the token that recorded it), the `reason`, and `current`. A
confirmation settles nothing. It prefers neither definition and exempts no write, and a
`confirmed` dispute stays unresolved wherever a dispute is read: a search hit that is
one of its definitions still says so, and `namespace.worklist` still lists the name.

A name leaves the answer when its definitions say the same, and reads as `alternatives`
or `allowed` when they are meant to differ. A dispute is settled with one of four calls:

- **A declared scope** on each definition that is meant to differ: `memory.set` on its key
  with `applies_to` added to its value and the claim's `content_sha256` as
  `if_match_sha256`, so a definition edited since the read is refused (409
  `PRECONDITION_FAILED`). `memory.set` writes a whole new version, so read the definition
  and send the fields it should keep back with the value: its type, tags, entities,
  confidence, sensitivity label, validity, source trace, source resource and character
  limit, and its `source_class` when that is `derived`, `external` or `imported`. Leave
  out any other `source_class`, which the server decides, and a `source_trace` that starts
  with `copy_rule:` or `correction:`: `memory.set` refuses both from a caller (422). This is an edit: a
  governed definition lapses (`changed`) until an admin promotes the edited text with its
  hash. The name keeps one shared definition, and promoting a second is refused (409
  `DEFINITION_NAME_TAKEN`). A person's attestation of the definition reads `stale`, and
  a decision recorded on the text before the edit (that both apply, or that the two
  disagree) counts no longer. From the command line it is two calls:

  ```console
  $ loom call memory.get agent=- memory_key=definition/active-user
  $ loom call memory.set --data @definition.json
  ```

  The first prints the value, the fields to keep and `content_sha256`. The file of the
  second holds `agent: "-"`, the key, the whole value with its new `applies_to`, those
  fields, and that hash as `if_match_sha256`.

- **An edit** of one definition to say what the other says: `memory.set` on its key, or
  `memory.update_by_id`. An edited definition that was governed lapses (`changed`) until
  an admin promotes the edited text with its hash, or the edit is reverted.
- **A delete** of one definition: `memory.delete`. A deleted definition that was governed
  lapses (`gone`) and search leaves it out; its shared copy stays until `memory.demote`
  retires it.
- **A decision that both apply**, by an admin of the namespace: `conflicts.resolve` with
  `decision: "allow"`, the two claims' ids as `memory_id` and `peer_id`, their
  `content_sha256` as `approved_sha256` and `peer_approved_sha256`, and a `reason`. A
  definition edited since the read is refused (409 `PRECONDITION_FAILED`, which carries
  the two live hashes as `current_sha256` and `peer_current_sha256`): read the dispute
  again and decide on that text. Two rows that are not both compared definitions, that
  share no name or that say the same, and an empty `reason`, are refused (422
  `VALIDATION_FAILED`). The call changes neither definition and is recorded under the
  caller's token as `allowed_by`. It answers `resolved: false` when either id names no
  memory of the namespace, and when the token itself holds no `admin` role there: an
  agent of a workload trust settles the conflicts of its own namespace and records no
  such decision. Two definitions a conflict joined, where the first lists the second in
  `conflict_with`, are that conflict's to resolve: its `allow` records the pair without
  hashes, the dispute stays `suspected`, and one of the other three calls settles it.
  `conflicts.allowlist_remove` with the two keys ends the decision.

An admin who looked and found a real disagreement records it without settling it:
`conflicts.resolve` with `decision: "confirm"` and the fields of the decision that both
apply
([a confirmed disagreement](../features/memory/conflicts-and-refusal.md#a-confirmed-disagreement)).
The dispute then reads `confirmed` until either definition is edited, one of the four
calls above settles it, or `conflicts.allowlist_remove` with the two keys withdraws the
confirmation.

The read compares at most `memory_shared_definitions_max` definitions, in key order, and
sets `capped` when it left some out. Raising `memory_shared_definitions_max` compares
more; it also raises the promotion ceiling and the number of definitions the term leg
reads. `compared` counts the definitions it compared and `skipped` those it did not: no
term, aliases that are not a list of names, names too long to compare, a `high` label, of
which nothing is served, or a definition that changed before it was read. It reads at most
256 KiB of definition text a call. `unread_names` lists the names past that bound, which
belong to no dispute of the answer; passing one as `term` reads that name alone. A name
whose definitions alone pass the bound stays in `unread_names`, and each of its definitions
is then read by its key with `memory.get`. A `term` longer than 16,384 characters, the
most a compared definition's names hold, is refused (422 `VALIDATION_FAILED`). A token
narrowed to a user or a session is refused, since these definitions belong to the whole
namespace. The dashboard's Review queue shows the answer above the shared definitions on
its **Definitions** tab: the names that need review first, each definition with what it
applies to and the reason given, or **Scope not valid** for a scope the read does not
accept, a dialog in which a writer declares the team, the product, the period and the
reason, and, for an admin, **Allow both** on a name whose two definitions disagree.

### Governed definitions in search

`memory.search` serves a governed definition first when the query names its term or one of
its aliases, marked `governed: true`. This term leg runs wherever `memory.search` runs:
inside `memory.ask` and `context.pack`, and in `loom_search`'s memory section.
`knowledge.search` with `glossary: true` matches a query by the same rules and under the
same wait ([matching the namespace's glossary](../features/knowledge.md#matching-the-namespaces-glossary)).

A governed hit says whether another live definition of the namespace holds one of its
names with different text, and carries those definitions in
`use_guidance.definition_dispute`
([using retrieved guidance](../features/memory/history-and-provenance.md#using-retrieved-guidance)).
The copy is compared through the row it was promoted from, at the text it holds. Where
two governed copies share a name, both of their source rows are definitions of that
name, so the copy the search serves, the latest promotion, carries the other.

- **What it reads.** The names of the live shared definitions of the addressed namespace
  only, whatever `namespace_scope` fans out over, at most `memory_shared_definitions_max` of
  them (past it, the most recently promoted, and `term_leg` is `capped`). It reads the full
  values, and reads and grades the sources, of the definitions the query names and of those
  that share a name with one, and no others, without sequential consistency: a promotion on
  another replica a moment ago may miss a search. It runs beside the other legs, and once
  they are done the search waits at most `memory_term_leg_wait_ms` more for it (a re-entrant
  pass no longer than its time left). A fixed work budget also bounds normalization,
  name comparisons and body decoding for validation. Excessive work withholds the
  entire leg as `timed_out`; the stored definitions and promotion rules are unchanged.
- **Matching.** The query and each name lose their format characters and go through NFKC
  with whitespace collapsed; a combining mark joins the letter or number before it. A name
  matches at whole characters with no neighbour that continues its edge: next to a Latin
  letter, digit, `_`, `+` or `#`, another of those; next to a letter of another script
  written with spaces (Cyrillic, Greek, Devanagari), any letter outside Latin or any digit;
  before Hangul, a Hangul letter, and after it nothing, since particles follow; next to Han,
  Kana, Thai, Lao, Khmer, Myanmar or punctuation, nothing. So `MRR` matches in "什么是ＭＲＲ" and
  `ARR` in "ARR은", while `рост` does not match inside "простой". Case is decided per word of
  a name: a word all in capitals, or with a capital after its first letter, matches only as
  written (`IT` does not match "what is it"); any other matches case-folded.
- **Placement.** Named definitions lead the served list in the order their names first
  appear in the query, the longer name first where two start together, then the latest
  promotion; a derived aggregate's computed row stays above them. Any other hit under the
  same key in the addressed namespace is left out. They count within `top_k` and are cut
  last; what is cut, a governed hit or one it pushed out, leads the next page. A parked
  governed hit is checked again against the original query and current promotion and
  source before it is served; an unread check withholds it. Whole bodies count within
  `body_budget_tokens`; a definition that does not fit keeps an excerpt marked truncated.
  No floor,
  threshold or later stage drops or reorders them: not `min_similarity`, the calibration,
  `loom_search`'s floors and answer-first rule, the tracker verdict's memory cap (within
  which they count), `context.pack`'s packing or `memory.ask`'s check for restated values.
- **Scores.** `similarity` and `distance` are the definition's shared embedding's (`0` and
  `1` without one), `rank_score` is above every hit's but a computed row's and
  `below_threshold` is never set. A response that serves one has `abstain` false;
  `retrieval_confidence` and `retrieval_risk` describe the other hits.
- **When it is off.** A page handle, and a field that asks for other rows: `memory_type`,
  `tags` or `category` (not with `tags_soft` or `category_soft`), `min_body_chars`,
  `recent_first` or `anchor_first` above 0, or `legs` without `memory`. An invalid Unicode
  query turns it off when the bounded Unicode check reads it; a query beyond that check's
  work bound reports `timed_out` before validation. A field that says whose rows to read
  (`agent`, `user_id`, `session_id`, `session_ids`, `run_id`, `scope`) keeps it on, and
  `exclude_keys` drops its keys.
- **`term_leg`** on the response says what it did: `complete`, `empty` (no definitions),
  `capped`, `timed_out`, `failed` (a read failed, so nothing was served) or `off`.
- **Scope.** It serves governed definitions under any read scope and under `scope`
  `private`, the default: an admin published them for every reader of the namespace.
- **Misses.** A search that serves a governed definition, or whose leg did not report
  `complete` or `empty` (`off` included), records no [knowledge
  gap](../architecture/knowledge-gaps.md#recording-misses) miss.
- **Stored answers.** A promotion and a demotion move the namespace's memory write mark, so
  `memory.ask` reuses no answer from before them once the mark lands.

Why two layers: agents write freely and often redundantly under their own identity,
while a curated fact the whole namespace should rely on needs one canonical key, an
owner's decision and an audit trail. Promotion is that decision.

## Identity modes

How a caller gets a token at all is the deployment's identity mode
(`LOOM_IDENTITY_PROVIDER`):

- **`single-user`**: no authentication; a call that names no namespace resolves to one
  (`LOOM_DEFAULT_NAMESPACE`, default `local`, in the org `LOOM_SELF_SIGNUP_ORG`, default
  `dev`) on MCP for every op but `code.*`. Over HTTP, a call with no token gets the org on
  every op but `code.*` and `tracker.*`, and the namespace on the everyday memory and
  search ops; which ops, and the agent each gets, are in the
  [HTTP reference](../reference/http-api.md#request). An `all_mine` search also reads the
  namespaces the user registered. For a laptop only.
- **`trust-network`**: self-signup with email and password; the first principal to
  claim a namespace name owns it. An agent can sign itself up (`loom init --agent`) and a
  person claims it later with the code it printed, which works once and is replaced by the
  person's own password.
- **`gateway`**: an upstream identity layer authenticates people and mints short-lived
  Loom tokens with the shared secret; Loom only verifies. A subject in
  `LOOM_TRUSTED_CALLERS` may act for an end user with `X-Loom-On-Behalf-Of`, and every
  ledger row records the real caller. A service whose users have no Loom account signs a
  short-lived token per request for a `user:<id>` instead, with a key registered for it
  as an end-user issuer ([act for a service's end users](../guides/tokens-and-grants.md#act-for-a-services-end-users)).

## Collections

A collection is a namespace named `col-…` that only grants open: no token claim or org
admin role reaches it. A collection can sit inside another and inherit its grants, and a
grant on one can name a `user:`, `group:` or `agent:` principal, or `everyone` (every
request acting in the org), besides a person or a service account. People name a
collection by its title, and the server derives its `col-…` name from it; the name stays
its address for good. [Sharing knowledge](../architecture/sharing.md) describes the model
and how a name is derived. People see a collection as a collection, in the Library, by its
title and its place there; the namespace that stores it is what grants, search scope, audit
and erasure key on, and it never appears in the dashboard's namespace picker.

A namespace named `acl-` and 24 hex digits is a mirror: it holds the documents of a
document source that follows its store's permissions, each shown only to a reader the
store admits ([document sources](../architecture/document-sources.md#the-mirror)). No
token reaches one (only a platform admin's erasure names one), so `namespace.register`
and `namespace.restore` refuse the form. A namespace named `crs-` and 24 hex digits is
reserved the same way, for code stores.

When `LOOM_IDENTITY_PROVIDER` is empty the server infers the mode: auth off gives
`single-user`, auth on with `LOOM_SELF_SIGNUP=open` gives `trust-network`, auth on
otherwise gives `gateway`. A non-loopback bind with sign-up open also needs `trust-network`
set explicitly. [Deployment](../operations/deployment.md#identity-modes) lists
each mode's settings.

## Related

- [Tokens and grants](../guides/tokens-and-grants.md): minting, claims, grants, restricted
  namespaces, history policy and revocation, step by step.
- [Namespaces and sharing](../features/namespaces-and-sharing.md): the namespace
  operations and the dashboard's sharing views.
- [Security](../architecture/security.md): how authentication and authorization are
  enforced.
- [Memory](./memory.md): the row the tuple addresses.
