# Cells

A deployment's memory can outgrow one Postgres primary and one ClickHouse service, and
an org may want its memory in services of its own. A **cell** is one complete Loom
deployment as this documentation describes it: its replicas and workers, one Postgres
unit (a primary with its standbys), one ClickHouse service, one document bucket prefix,
its own public host, and its own signing keys, grants, workers and erasure. A **router**
on the deployment's shared host sends a request to the cell that holds what it
addresses. An org lives in exactly one cell, the one that placed it, and never leaves
it. An org is placed at attach (the orgs the cell held, and its configured orgs), by
`loom cell update` (a changed configured org) or `loom cell place`, or at the first
verified request of a principal scoped to it. A deployment with one cell and no router
works as a single deployment does.

Cells need the Postgres authority (`LOOM_STORAGE_AUTHORITY=postgres`) and authentication
that every transport enforces (`auth_actually_required()`, and `LOOM_MCP_AUTH_MODE` not
`open`): `loom cell attach` refuses without them, and a process with `LOOM_CELL` set
refuses to boot without them. [Storage authority](storage-authority.md) describes what a
cell holds and how its two stores agree.

## Participant lifecycle baseline

A participant advertising the ninth `host_proof` field `cell-retirement-v1`
enrolls before its first fresh primary acceptance read and uses permanent guarded
retirement. A serving cell heartbeat includes its `participant_id` beside the
fingerprint, allowing a replacement to be joined to the participant registry.
Workers children enroll independently and do not publish serving instance rows.
Native commands hold one admission scope through their complete org or principal
work and drain: claim lookup and release share that scope; token readiness, keyring
read, signing and audit share another. Connections and helper calls do not retire
a command that still has principal work to perform. Store pairing is verified
before enrollment and fresh acceptance. Org-free diagnostics do not install an
accepting view. The pre-schema `ch-setup` ownership probe discards its diagnostic
mode result and checks only store/cell identity before raw database user/profile
setup; its optional analyst-row work opens a separate verified, enrolled scope
and obtains fresh acceptance. That bootstrap exception admits no tenant or token
work.

Local physical-death evidence requires the same host, kernel boot and PID namespace.
It accepts an absent PID, a different process birth, or the captured birth in a
single fresh kernel process record showing a zombie with exactly one thread. A
zombie leader with other threads is unproved. Known-zero tagged queries remain a
separate requirement before retirement; kernel process exit does not settle a
query still executing in a store.

Permanent completion drains application work and buffered writes before sealing
Postgres openings. Pool construction, connection initialization, acquisition and
native control tasks remain owned until they actually finish. Completion closes
its pool within the remaining shutdown deadline; a later disconnect does not
start another cleanup wait.

Under the Postgres authority, every authority session carries the participant
UUID in its startup `application_name`, including dedicated and unmarked sessions.
Retirement verifies the deployment and epoch against the exact ClickHouse and
Postgres pair, then requires no other backend with that participant tag. Idle
backends count too. The metadata verifier excludes only its own backend and must
finish closing within the same deadline. Local abort, cancellation and an
unacknowledged close leave the participant unretired; later positive backend
absence can resolve it. Manual retirement, reaped-child recovery and dead-process
sweeps use the same store checks. The proof relies on the deployment's existing
[primary endpoint and fencing requirements](../operations/postgres.md#self-hosted-postgres).

Builds without participant session tags use the generic authority application name
`loom`. Recertifying their retained identities requires all such Postgres backends
to be absent, including idle pools; stop and drain the remaining legacy authority
clients before that census. Unrelated tagged participants can remain live. A
deployment whose verified, immutable authority is ClickHouse needs only its
ClickHouse settlement checks, including during recovery of a legacy participant.
A missing authority record or a mismatched configuration never selects that path.

The capability identifies installed code; it does not prove that every older
process or unsafe retirement client has disappeared.

Before online configuration finalization is supported, stop every unsafe manual
retirement and pruning writer and prevent its binary/image from restarting.
Inventory and positively terminate every accepting server, workers child,
standalone worker and native command that overlapped those writers. Include paused
boots, already retired/pruned identities and lifecycle-capable processes started
during the overlap: old maintenance code could have hidden their rows too. Only
then start replacement accepting and maintenance processes with this lifecycle.
A shared image tag, pod deletion, readiness or heartbeat expiry is insufficient.
Keep exact PID/boot/namespace/start or trusted runtime termination evidence with
the deployment's upgrade record. No CLI flag or stored acknowledgement substitutes
for that evidence, and the runtime census does not verify the external inventory.

Census retained legacy rows while unsafe writers are stopped. Recertify a retained
identity only after exact verifiable physical death and positive settlement in
every authority store. Keep empty or unknown proofs quarantined. If the legacy
inventory is incomplete, stop all accepting/native-command and retirement/pruning processes,
positively terminate or fence every runtime that could execute an old binary, and
prevent old restarts. Only after that physical quiescence may the operator request
an exact audited cleanup of selected unknown legacy participant identities. There
is no automatic age-based cleanup or affirmation bypass. Restart only guarded
lifecycle processes afterward. Unknown or partitioned runtimes remain blockers.

This baseline is an operational prerequisite, not a release-cut requirement.
Configuration finalization also needs the directory's controller-fencing protocol;
the lifecycle certificate alone cannot authorize reservation release.

## Why whole deployments

A cell shares no store, key, lease or worker with another. Every guarantee a single
deployment makes (tenant isolation, a revocation that holds at once, erasure coverage, a
worker lease, an audit chain, a restore) holds per cell unchanged, and an org's data,
grants and erasure never span cells. The router adds the directory and the routing rules
below; each cell adds a check that it holds the org a request addresses.

What spans orgs becomes per cell:

- a token is valid in the cell that minted it and no other;
- deployment-wide rows are per cell: the global blacklist (`org='*'`), runtime settings and
  overrides, policy rules, rate-limit and budget overrides, signing-key rotation, a
  subject's revocation. `loom cell each -- <command>` runs an org-free admin command in
  every cell with a short-lived credential per cell, records each cell's outcome, stops at
  the first cell that does not complete and resumes from it, refusing to resume past an
  uncertain mutation; `loom doctor` compares the cells' settings and configuration
  fingerprints and names what differs;
- the code and tracker orgs (`LOOM_CODE_ORG`, `LOOM_TRACKER_ORG`) are each cell's own:
  each cell indexes its own repositories, at the ingest cost of each;
- an operator's platform view and the dashboard are per cell, at the cell's host.

## Administration across cells

`loom cell each` is a serial HTTP coordinator with a closed command list. It does not start
a command in a cell or select a store. It supports live settings, signing keys, an exact
subject's revocation, namespace-name rate limits, operation and consumer latency budgets,
and global blacklist entries. Tenant policy and org-limit sweeps are outside this command.
See [cell administration](../operations/cell-administration.md).

The operator authenticates a bounded directory census once before the run, reads each target
again before its attempt, and compares a final whole census. Every registered cell must be
serving, enforced and supported; closing placements does not exclude a cell. Identity
includes the deployment, public origin, control generation, complete configuration digests
and separate automation and recovery public identities. A changed target refuses
continuation. Fingerprint digests are SHA-256 over the complete stored Postgres JSONB text,
rather than the shortened fingerprint printed for operators.

The coordinator reads an explicitly named private key for each cell and proves that its
public thumbprint matches the automation identity before signing an OAuth assertion. Each
exchange requests a sixty-second access token. Credentials travel only to their exact HTTPS
origin, with ordinary certificate verification and without redirects, proxy discovery or
automatic retries. The recovery key is never a fallback.

The cell applies its ordinary request lifecycle and authentication gates, then requires a
current registered automation platform-admin bot. The bot has one approved public key and no
alternate workload trust. A fresh read authenticated with that cell's own router credential
supplies the authoritative public pair; request text cannot select an automation identity.
Empty or malformed directory metadata refuses. This is a fresh admission check, not an
atomic transaction with later directory changes.

`loom cell automation` provisions the public pair after proving both explicit keys against
that cell's current bot registrations. It uses the existing native cell control owner,
registration comparison and directory generation claim. The directory stores only the two
purposes, names and public thumbprints in `break_glass`, with an operator audit in the same
transaction. Registration reruns preserve this pair. A later cell whose attach has not begun
may provision when it is enforced, holds no placements, and its complete local accepted pair
matches the exact registration. Its separate canonical main and probe origins must already
be published. The fenced directory mutation repeats the directory-side checks and requires
the first cell serving and enforced. This does not admit a later cell to `loom cell each`.

Each action awaits a strict started audit, its owning business helper, and a strict
completed audit. The business helper is the ordinary owner the admin routes, the op or the
CLI call, not a copy of it: the route runs it inside one bounded context, the action's
thirty-second deadline, a two-second limit on each ClickHouse statement that sets no limit
of its own, and memory, rows-read and result ceilings on each ClickHouse read
(`server.core.ch.statement_ceilings`); inserts, the audits included, get only the time
limit. The result must fit 2 MiB. A ceiling fails the action; it never truncates a read.
Display truncation of long reasons and setting values happens on the ordinary rows after
they are read. Arguments the cell can refuse before business work (an invalid value, a key
it does not hold, a rotation the CLI would refuse) refuse before the started audit; every
failure after it is unsettled.

Correlation fields do not provide idempotency. Before a mutating request can leave the
coordinator, its private durable state records `dispatching`. The run stops at the first
cell that does not complete; an ambiguous response becomes `UNSETTLED`. Resume refuses this
uncertainty before reading credentials or opening a network connection. Completed outcomes
remain immutable; an explicit correlated refusal before business work may be retried. There
is no receipt lookup or automatic replay of an uncertain mutation.

The census is limited to 4,096 cells and four MiB, with one KiB per public target.
Individual action bodies are capped at 64 KiB before JSON parsing, including when the global
request limit is disabled. A run has a one-hour deadline and each server action has thirty
seconds. Local state is capped at 32 MiB, protected by one lifetime file lock, and replaced
with file and directory synchronization. These bounds refuse excess work rather than
silently truncating a fleet, result or security read.

## The router

The router is a stateless HTTP proxy, run as several replicas behind the deployment's
shared host, released on its own and supporting cells of build N-1 and N. It holds the
directory in its own Postgres database:

- `cells`: cell, public host, the bearer-token issuers it alone accepts (its own
  `LOOM_JWT_ISSUER` and its `LOOM_JWT_TRUSTED_ISSUERS`, no end-user issuer), its stores (its
  deployment id and the bucket name and prefix), its state (`attaching`, `serving`), when
  attach started (`attach_started_at`, which attach writes under the directory's lock only
  after all its refusals have passed, before it writes any row in the cell other than its
  probes and `--revoke-unprovisioned`'s revocations, and which a resumed attach reads), its
  tenancy mode and when it was set (prepare writes the first, and attach records each it
  raises or tries to raise), whether it is closed to new orgs and its placement quota
  (`placements_max`), the SHA-256 of the credential it calls the router with (`current`, and
  during a rotation `next`), its root-secret fingerprint (`keys_fp`, which a later cell's
  registration and every `attach/begin` write), its `probe_url` (the router's own for the
  first cell), the names and key thumbprints of its break-glass bots, and its configuration
  fingerprint (`current` and, during a change, `next`; the fields named under "Checked
  continuously"), which attach and `loom cell update` write together with the cell's own
  copy of that fingerprint (`loom.cell_self`);
- `placements`: org, cell. One row per org, written once and never deleted;
- `hosts`: every cell's host and the shared host's aliases (below).

The router has its own operator credential, set in its configuration and never in the
directory; every operator change of the directory is made with it, and every change,
placements included, is written to the router's audit log. Attaching a cell also takes a
platform-admin credential of the cell being attached. The router reports its own
liveness and readiness, apart from any cell's.

The router is put in front of the existing deployment first, passing every request to
it; that deployment becomes the first cell when it is attached, and keeps the shared
host as its own host, so its clients, tokens, refresh tokens, OAuth clients and
registered callbacks keep working. The router answers its own paths (`/cells/`,
`/livez`, `/readyz`) itself, and routes everything else, a cell's `/v1/health` paths
included, to `attaching` and `serving` cells alike, in order:

1. **By host.** A request to another cell's own host goes to that cell. The shared host,
   and any alias of it recorded in `hosts`, are the router's own configuration and are
   handled by rules 2 to 4 (rule 4's cell is the pass-through upstream, before the first
   cell is registered and after, since prepare registers it at that address), never
   answered 421; any other host that no `cells` row names answers 421, but for an org's
   own host ([Org hosts](#org-hosts)). Every URL a cell hands out names its own host:
   its OAuth and OIDC endpoints, the device flow's verification URI, the sign-in callback
   (`LOOM_OAUTH_ISSUER`, registered at the identity provider per cell), its JWKS, the
   dashboard's pages and assets, and its MCP resource metadata. MCP clients of a cell
   other than the first use the cell's host, which the cell's setup lines print. A request
   to an org host is handed that host's URLs instead, except a callback registered at an
   upstream provider and a URL that must not depend on the request, which keep the cell's
   own host ([Org hosts](#org-hosts)).
2. **SCIM** goes by host, as rule 1 does: each cell's identity provider application
   provisions it at its own host (below); SCIM on the shared host is the first cell's,
   except a `/scim/v2/Groups` request carrying a JWT, which goes by its token as rule 3
   says. The Groups routes are tenancy-checked (they write the org's
   `loom.principal_groups`).
3. **By token.** A token-bearing request to the shared host goes to the one cell that
   accepts its `iss` claim, read unverified; the cell verifies. A token whose issuer no cell
   accepts, as an end user's is (a platform end-user issuer's or an org's own), goes by its
   `org` claim, read unverified, to the cell the org is placed in ([Org hosts](#org-hosts)),
   and for an org placed nowhere to rule 4's cell, which places it at its first sign-in; one
   that names no org answers 401. So a platform end-user issuer
   (`LOOM_JWT_END_USER_ISSUERS_JSON`) has the same value on every cell, the first included:
   the first cell verifies the first token of each new org it admits and places the org on
   itself. Until the first cell is `serving`, rules 2 to 4 send every request on the shared
   host to rule 4's cell, which verifies it, so the deployment behind the router serves the
   orgs it holds as before through prepare, the `LOOM_CELL` rollout and attach; from the
   rollout until `serving`, a new org also needs the directory at every process with
   `LOOM_CELL` set (it answers 503 there while the directory is unreadable). This covers MCP
   and every op, whatever org a body names, and the federated and end-user issuers' tokens
   of integrations.
4. **Everything else on the shared host goes to the first cell**: its OAuth and device
   flows, refreshes, callbacks, password and self-signup requests, health probes, and the
   sign-in page; a token revocation (`/oauth/revoke`) of a JWT goes by that token, as rule 3
   says, and of an opaque refresh token to the first cell, since only the first cell's
   clients use the shared host (`loom logout` revokes at the host it signed in at). The
   shared host's discovery documents are the first cell's.

The router reaches a cell at the `upstream_url` its directory row records, an address inside
the deployment's network (the first cell's is `LOOM_ROUTER_UPSTREAM_URL`, written by
prepare, so registering it changes no route; a later cell's is the one prepare names and the
router verifies, and its own host forwards there from registration on), never at the cell's
public host, which names the router itself; before the first cell is registered, rule 4's
cell is the deployment it was put in front of (`LOOM_ROUTER_UPSTREAM_URL`). The shared host
is `LOOM_ROUTER_SHARED_HOST`, the first cell's own host and that cell's `hosts` aliases. It
forwards each request as the client sent it (its raw path and query, its own `Host`) with
the router's own view of the client's address, scheme and host in `X-Forwarded-For`,
`-Proto` and `-Host`, replacing what the client claims there (so each cell lists the
router's addresses in `LOOM_TRUSTED_PROXIES`, or it counts every client as the router for
its sign-in limits and reads the scheme as the router's), drops the headers that describe
one connection (and those `Connection` names), keeps every header line of the answer (a
second `Set-Cookie` included), streams both bodies (a server-sent event stream included),
answers 502 when the cell cannot be reached, and never forwards a path under `/cells/` (one
it does not serve answers 404). A registered first cell with no upstream address answers
503, as any cell's does. It reads the cells, their issuers and hosts once per
`LOOM_ROUTER_DIRECTORY_CACHE_S`, answering from the last table while a stale one is read
again behind it, so a directory that hangs or cannot be read delays no request; before its
first read, it answers 503. An issuer two cells list (which attach refuses) routes to
neither.

A client finds an org's cell with `GET /cells/lookup?org=<org>`, unauthenticated and
rate-limited; an org with no placement answers the first cell with the same body as an
org placed there (only a placed org's answer is cached, so timing and an outage can
still tell them apart: an org name is not a secret), and before any cell is registered
the lookup answers 503 with the code `NO_CELL`; a directory it cannot read for an org it
has not cached answers 503 with `BACKEND_UNAVAILABLE`. A client matches the code, never
the message: on `NO_CELL`, and on a 404 from a deployment with no router,
`loom login --org` keeps the host it was given (the shared host, served as before by
rule 4, or the single deployment); on a 429 it waits the `Retry-After` and asks again,
for at most `--wait` (default 2 minutes), then refuses as a rate refusal; on any other
answer it refuses, naming the router, so no flow starts at a cell that may not hold the
org. An org's cell is public, as a workspace's URL is: the lookup tells that an org
outside the first cell exists. `loom login --org`, the first cell's sign-in page (which
asks for the org first) and the setup lines start every OAuth, device and sign-in flow
at the org's cell host, so no flow crosses cells; a browser is redirected only to the
start of a fresh flow.

Only the first cell is ever in `recording`: a cell whose `first` row is `(false, …)`
treats any mode but `enforced` as `enforced` in its org triggers, its mode cache and
its CLI, so a later cell's mode row set to `recording` records nothing. A cell in
`recording` reads its own state with `GET /cells/v1/cells/<cell>`, with its router
credential, answered only for the cell the directory's unique index names first and
accepted only when the credential's SHA-256 is one of the hashes the directory records
for `<cell>`, within `LOOM_CELL_ROUTER_TIMEOUT_S` (default 5 s, the placement call's
timeout); a refused, failed or late answer counts as unreadable.

A cell reads where an org is placed with `GET /cells/v1/cells/<cell>/placement?org=<org>`
and its own router credential: the answer is `{"org", "cell"}`, with `cell` null for an org
placed nowhere, read from the directory on each call with the cell's row, whose hashes
must hold the credential (503 when it cannot be read). Each router replica admits
`LOOM_ROUTER_PLACEMENTS_PER_MINUTE` of these reads per cell, counted apart from placements,
and answers 429 with Retry-After past that. It places nothing
([The org registry](#the-org-registry)).

A cell reads its placement capacity with `GET /cells/v1/cells/<cell>/capacity` and its own
router credential. Current and next credentials are accepted only for the named cell, and
checked again against the freshly read directory row. The response contains only `cell`,
`deployment_id`, `placed_orgs`, `placements_max`, `closed` and `observed_at`, the database
statement's observation time. A null placement maximum means no placement quota; a closed
cell still reports its limits. Every response carries `Cache-Control: no-store`. These reads
share the administration read's per-cell budget, counted after authentication, and its
`Retry-After` refusal. Each router process admits one capacity read per cell at a time,
refusing a concurrent read of the same cell at once, before it spends any budget, instead of
queuing it. Reads use the directory's existing connection and statement bounds. A missing or
revoked cell credential refuses; an unreadable directory answers 503 without reporting a
count. The read neither places an org nor changes a limit.

An unscoped, verified platform admin requests this cell's placement evidence with `GET
/v1/health?include=capacity`. Its `capacity.placement` block reports `status: known`,
`source: router` and the six fields above only after both cell and deployment identity match
this process's recorded identity. Missing configuration, a failed router read, an older
router without the capacity route, an invalid answer or a concurrent observation reports
`status: unknown` with a fixed reason and no count or quota fields. Reads use this cell's
router credential, the configured router timeout, an 8 KiB response-body bound (a compressed
reply reports `unknown`) and one observation per process without a waiter queue. Responses
carry `Cache-Control: no-store`. Anonymous, invalid, revoked and namespace-scoped tokens
receive no capacity block and trigger no capacity read. Default health and readiness probes
are unchanged. This block reports placement limits; it contains no write rates, namespace
row counts, footprint estimates or vector admission metrics.

With the directory unreachable, rules 1 to 4 route from the router's cached cells; a
lookup of an org it has not cached and a placement answer 503.

The operator's routes, each with the router's operator credential, are under
`/cells/v1/operator/cells/<cell>`: `limit`, `credential` and `register` (prepare's), the row
itself (`GET`, with the name of any other row, which attach reads for its refusals, its done
check and its resume), a cell's attach (`attach/begin`, `attach/place`, `attach/enforced`
and `attach/serving`, in that order; a later cell's directory mode is `enforced` from
registration, so its attach posts no `attach/enforced`), `restore-read`
([restoring a cell](#restoring-a-cell)), and `DELETE`. Each but `register` answers a cell
the directory does not hold 404 with the code `NO_SUCH_CELL`, so a 404 without it is a
router replica of an earlier build. Every call that succeeds, the read included, is written
to the audit log (a registration rerun, which changes nothing, writes none), and every call
runs a fixed number of statements, each bounded by the directory's statement timeout
(enforced on the directory's server too); the read and the removal carry the derived bounds
`loom cell` waits for. Every change takes the directory lock and then the cell's row lock
(the order registration, the operator changes and the removal take). Every router replica
runs a build with these routes before a first cell's attach starts: an earlier build's
placement collides with an attach batch's as a transient 503, and its registration can add a
later cell mid-attach, which every attach call then refuses until it is removed. Each attach
call refuses unless the row is `attaching` and records the deployment id the call names, and
on the first cell while any other row exists (registration refuses a later cell until the
first is `serving`, and a router replica of an earlier build could still register one); a
later cell attaches beside the serving first cell, which never stops serving:

- `attach/begin` carries the cell's fingerprints exactly as `loom.cell_self` stores them,
  its root-secret fingerprint, the allow lists attach judged the stores by, and fresh
  nonces. It refuses a fingerprint whose deployment id, bucket, prefix, public host or
  issuer host differ from the row's (an issuer host other than the cell's own is refused),
  and one whose live placement body, with an org name at its longest, would pass the
  router's body bound, naming the largest fields. Outside any directory transaction it runs
  registration's probe at the row's `probe_url` and asks the row's `upstream_url` for the
  deployment id, so the stores attach reads are the ones the live cell serves from. Then,
  under the locks, it writes `attach_started_at` once, the fingerprints only while the row
  has none (other fingerprints there answer 409: they change with `loom cell update`), and
  `keys_fp` on every call, and audits the allow lists. It is idempotent. Its body has its
  own bound, 256 KiB, past which it answers 413.
- `attach/place` places a batch of at most 500 orgs (within the 64 KiB body bound) once
  `begin` has run and the directory mode is `enforced`. It takes the name and placement
  locks of its orgs first, as every placer does, then the directory lock and the cell's row
  lock, and runs a fixed number of statements: on the first cell, past its closed mark and
  quota, one insert of the batch that skips an org placed already, one read refusing the
  batch (rolled back, naming the org) when an org is placed in another cell, one count, and
  one audit row per org it placed and one for the call. A later cell's batch names only
  orgs its pair reserves, its configured orgs, placed past the closed mark and quota (its
  `loom cell update` refuses while one is not held). A placed org of the batch, or another
  spelling of one, held by another cell refuses the batch, naming it and the cell, and
  writes nothing. The same transaction writes a directory row (origin `config`) for each org
  of the batch the cell holds. A live placement of the same org runs beside it once it may
  place; it waits on the org's name lock, reads the winner again once it holds it, and every
  insert skips an org placed already and counts only what it wrote, so the org is placed and
  counted once.
- `attach/enforced` records the directory mode `enforced`, after which the first cell places
  new orgs live; it is idempotent.
- `attach/serving` runs the probe and the upstream check again, then, under the locks,
  computes the row's issuers from its fingerprints (`bearer_issuers` of `current` and
  `next`) and marks the cell `serving`; on a `serving` cell it answers at once, audited.
  `begin`, `place` and `enforced` on a `serving` cell answer 409.

`DELETE` removes the row of a cell that is `attaching` with no placement, whatever its
directory mode, with its host rows, audited: a first cell is backed out until its first
placement, and a later cell registered by an earlier build stops blocking the first attach.
A placement in flight either commits first, and the removal refuses, or finds no row. The
router cannot read the cell's stores, so `loom cell remove`, which calls it, checks a first
cell's Postgres first ([Operations](#operations)).

### Org hosts

With `LOOM_ORG_HOST_SUFFIX` set (`orgs.example.com`), a host `<org>.<suffix>` reaches the
cell its org is placed on. Exact hosts come first: a cell's own host, the shared host and
their `hosts` aliases route as rule 1 says. A host of one label under the suffix that passes
the name rule for new orgs ([The org directory](#the-org-directory)) names that org; the
router sends it to the org's cell, under the same rules as that cell's own host, only while
the cell's current fingerprint carries the same `org_host_suffix`, so each cell takes its
orgs' hosts when its own configuration says so and no other cell waits for it. Any other
host under the suffix answers 421 with the unknown-host reason, and a client retries a 421:
a name of the built-in list or `LOOM_ORG_RESERVED_NAMES` (the deployment may serve such a
host itself, and an org a platform admin created under one signs in on its cell's host), an
org placed nowhere, a legacy name, a deleted org and an org with a placement and no
directory row. A cell host's first label keeps only new orgs from its name: no cell host
sits under the suffix, so an org of that name placed before the cell registered keeps its
org host, whenever its directory row is written. The `Host` header is forwarded as sent,
and a token on the shared host goes as rule 3 says: tokens do not depend on the host they
were minted on.

Each router process holds every placed org and its cell in memory, whether
`LOOM_ORG_HOST_SUFFIX` is set or not, so an org host, and an end-user token's `org` claim
(rule 3), finds the org's cell at the cost of one dictionary lookup, and a request for a
random label or org reads no directory. A token reaches the cell of every placed org, those
without an org host included (a legacy name, a deleted org, a placement with no row). It
loads the set from the org feed at seq 0 in pages of 10,000, joined to the placements and
the directory rows of every cell, and is not ready until it has; it then reads the feed past
its cursor with each routing refresh (`LOOM_ROUTER_DIRECTORY_CACHE_S`). The feed is in
commit order, so a refresh skips no change: a new org routes within one refresh of its
create, and a deletion or a backfilled row (with its legacy mark) within one refresh of its
write. A feed whose highest seq is below the cursor (a directory restored from an older
backup) is read again from seq 0. A failed read keeps the last set, and `GET /readyz`
answers the set's age (`placement_set.age_s`) but not its size, since it answers on every
host, an org host included. A stale set costs one org's availability, never isolation, since
the cell admits an org host only for an org it serves: a deleted org still in the set
reaches its cell, which answers the deletion. The set takes about 90 bytes an org, about
90 MB at a million orgs, for which each router process's memory is sized.

`loom router serve` refuses a suffix that is not a valid host, or under which the shared
host or any registered cell host or alias sits (`LOOM_ORG_HOST_SUFFIX covers <host>`); it
reads the directory for that check and refuses while it cannot. Registration refuses a cell
host under the suffix with the same reason, before the probe and again under the directory
lock, so `loom cell prepare` writes no row for it. The edge in front of the router serves
one wildcard certificate for `*.<suffix>` (issued, for one, through a DNS-01 challenge)
beside the shared host's, and wildcard DNS for `*.<suffix>` points at the router.

A cell serves an org host only for an org its registry replica holds, live and not marked
`legacy_name` ([The org registry](#the-org-registry)), read from memory; any other host
under the suffix answers 421 `MISDIRECTED_REQUEST` with one body whatever the reason, so the
answer says nothing of which orgs exist or where. A deleted org's host answers so once the
cell has read the deletion, whatever a stale router sent it. A server with no router takes
the org from the label alone ([With no router](#with-no-router)). From there both serve an
org host the same way (`server/auth/org_host.py`):

- **The host only narrows.** It is read from `Host` alone (`X-Forwarded-Host` stays ignored)
  and never says who the caller is. While it is bound, `authz.may_act_in_org` answers false
  for every other org and `acts_in_other_orgs` false, so every transport and handler check
  narrows with it; a token of another org answers 401; an org-wide token acts in the host's
  org alone, which a call naming no org acts in; a platform admin wields `org_admin` there,
  so the org ops and instance transfers refuse on an org host and run on the deployment's
  own host. A password signs in only to the host's org's accounts: the candidate read
  filters on the org, and an empty set is timed as an unknown account.
- **Its own origin.** Own-origin checks compare with `https://<org>.<suffix>`, in the
  scheme and on the port of `LOOM_PUBLIC_BASE_URL`; a `same-site` fetch stays refused, so
  one org's page cannot post to a sibling's host. Cookies are host-only. The suffix is
  matched on the host name without its port, since a proxy may forward `Host` without it,
  and a suffix with a port refuses to start.
- **Its own issuer.** The org host is the OAuth issuer of every sign-in started on it: its
  metadata, authorize and device endpoints name it. The password form signs in there; an
  org with its own serving sign-in connection signs in through its provider, which calls
  back on the org host ([security](security.md#an-orgs-own-sign-in-connection)); under the
  env OIDC client, whose callback is registered at `LOOM_OAUTH_ISSUER`, the provider's round
  trip runs on the cell host and its answer is handed back
  ([Platform sign-in](#platform-sign-in)). `/oauth/token` and `/oauth/revoke` answer on
  every host: grants carry no host and tokens keep `iss` = `LOOM_JWT_ISSUER`, so a session
  refreshes where it signed in. Flows whose callback and host-only cookie live on the own
  host (connected accounts, a worker's account connection) start only there: their page
  answers 303 to it and their start is refused.

A cell takes its orgs' hosts with `loom cell update`, setting `LOOM_ORG_HOST_SUFFIX`, which
its fingerprint carries as `org_host_suffix`. Every process of the cell runs a build that
serves org hosts first: an older one answers an org host as its own host, without the
narrowing. The update is refused while the cell's org backfill has not closed
(`backfilled_at`, [Backfill and the required registry](#backfill-and-the-required-registry)),
since an org with no row would answer 421 on its host. The router does not refuse a
fingerprint its directory holds already, and a new one an update or an attach brings in
must carry the router's suffix or none, so after the router's suffix changes or is cleared
a cell can still drop its suffix.

### Platform sign-in

A sign-in through the deployment's own provider (`LOOM_OAUTH_LOGIN_PROVIDER=oidc`) started
on an org host is handed off (`server/auth/oauth.py`). The provider calls back on the cell
host alone, and the org host's cookies are host-only, so:

1. The org host's start (`/oauth/sso`, the device page, `/oauth/authorize`, an owner
   claim's redeem) seals the sign-in's kind and data, a random binder and an expiry in a
   host-only cookie of its own (`loom_handoff_*`, path `/oauth/handoff`, `PENDING_TTL`),
   and answers 303 to the cell host's `/oauth/platform?org=<org>&b=<hash of the binder>`.
   The start writes nothing on the server.
2. The cell host, for an org whose host it serves, runs the provider's round trip as any
   sign-in, asking with `prompt=none` first and once more without it when the provider
   needs the person. Its callback resolves no account: it saves what the provider vouched
   for (the verified email, `iss`, `hd`, the platform admin group it matched, the sealed
   refresh token) under the hash of a random ticket and answers 303 to the org host's
   `/oauth/handoff?ticket=<ticket>`.
3. The org host takes the record once, only with its own cookie whose binder hashes to the
   record's `b`, and finishes the sign-in there as a callback would: the dashboard's token
   at its `/me`, a device approved, a client's code under its issuer. A ticket from a log or
   a forwarded link finishes nothing without the cookie the starting browser holds.

An org host signs in only to its own org, under either mode: its sign-in reads the accounts
of that org alone, and under `fixed` makes a new account there only when it is
`oidc_jit_org`. A legacy org, or a deployment with no suffix, signs in on its cell's host.

Where a first sign-in lands is `LOOM_OIDC_JIT_ORG_MODE`. Under `fixed`, the default, it is
`oidc_jit_org`, as on a single deployment, and nothing below reads for sign-in. Under
`personal`, which needs `LOOM_CELL`, a router, `LOOM_ORG_REGISTRY_REQUIRED` and the OIDC
provider (the boot refuses otherwise), every sign-in resolves in one named org, so an email
with accounts in several orgs signs in to the one it names, and nothing is placed in
`oidc_jit_org`:

- **The email-to-org index.** The router's `loom_router.identity_orgs` holds, for each
  account's contact email, a row per org: `owner`, `member` or `invited`, and whether the
  email is verified (an SSO account, or a password account linked to it; a password-only
  account's row is not). The email is stored only as an HMAC under a router-only key of
  `LOOM_ROUTER_IDENTITY_LOOKUP_KEYS`: a cell posts the address over its cell credential and
  the router keys it, so no cell holds the key and the router holds no address. A cell
  writes rows only for orgs placed on it (`/cells/v1/cells/<cell>/identity/*`).
- **The shared host's choice.** After the provider verified the email, the first cell reads
  the index: one verified org signs in there, a dashboard at the org's host, which starts
  its own round trip (the provider usually signs the person in without asking). Several
  verified orgs, or any invitation, show a chooser by display name, so an admin who types
  someone's address offers them the org without capturing their sign-in. None at all joins
  the org that verified the email's domain (below), or else makes the person an org of their
  own; a chooser of invitations alone offers that org, or else a new one, as one more
  choice. The chooser's list stays on the server under a ticket; the browser holds only its
  binding (path `/oauth/choose`, `SameSite=Strict`). A device or a client's sign-in is bound
  to the shared host's issuer, so one for an org of another cell answers a page naming that
  org's address, and the client is refused. A later cell's own host, where that page sends
  it, routes the same way among its own orgs, the only rows and domains the router answers
  it, but makes no org: with neither it resolves the accounts of that cell's orgs, as under
  `fixed`.
- **Verified domains.** An org's admin calls `org.domain.add` with a mail domain and
  publishes the TXT record it answers at `_loom-challenge.<domain>`: an HMAC of the org and
  the domain under a key of the root secret, so nothing is stored before `org.domain.verify`
  recomputes it, finds it in DNS (one TXT query, 5 seconds at most) and records the claim at
  the router, in `loom_router.org_domains`. One org holds a domain: another org's verify
  answers 409 `DOMAIN_CLAIMED`, and a cell claims only for its own orgs. A domain is spelled
  one way for the claim, the TXT name, an email and the `hd` claim: NFKC, lowercase, no
  trailing dot, its IDNA ASCII form, two DNS labels or more. Public mail domains, built in
  or listed in `LOOM_PLATFORM_PUBLIC_EMAIL_DOMAINS`, are never claimed or joined. A
  root-secret rotation or a move of the org to another cell changes the value, so an admin
  runs add again before verify; a verified domain is not checked again. `org.domain.list`
  answers the org's domains, and `org.domain.remove` stops new joins and removes no
  account. The ops need a cell with a router (409 elsewhere).
  A sign-in joins only where the deployment's provider is trusted for the email's domain,
  `LOOM_OIDC_DOMAIN_AUTHORITY`: `hd`, the default, when the verified ID token's `hd` claim
  is that domain, since a provider can verify a consumer account made under a work address,
  with no `hd`, and that account outlives its owner's job; `issuer` always, for a provider
  that signs only addresses of domains it administers; `off` never. The shared host checks
  it before it routes to the domain's org, and the org host, on the `hd` the hand-off
  carried, before it admits.
- **Finding one's org.** The shared host's `/org/find` form, which the dashboard's sign-in
  links to, takes an email and mails it the sign-in link of each org where the index lists
  an account for it, verified or not: the org host's dashboard, or for an org with no host
  the cell host's `/oauth/sso?org=<org>`. It reaches the people a platform sign-in cannot
  route, such as those whose org signs in through its own connection. The mail goes out from
  the operator's address, so it holds org names and links only: no display name, which an
  org's admin writes, and no invitation, which an org's admin can make for any address (the
  chooser lists one once the deployment's IdP has verified the email). An org's admin can
  still get the org listed for any address, with one step more than an invitation: a
  connection needs no proof of its email domains (an empty list admits every address), and
  one sign-in through its IdP as that address makes an account, so the mail to that address
  lists the org with a link that signs in through that IdP. The answer is the same page for
  every address. Both gates count every request before anything reads the index: 20 an hour
  per client address (its /64 for IPv6), apart from sign-ups, and 3 an hour per mailbox,
  normalized as [self-service sign-up](#self-service-sign-up) counts it. The lookup and the
  mail run in a task started once the page is sent, so neither the answer nor its timing
  says whether the email has an org, and an email with no account gets no mail. The form is
  served only under `personal` where Loom sends mail (`LOOM_SMTP_URL`, `LOOM_MAIL_FROM` and
  `LOOM_PUBLIC_BASE_URL` set); elsewhere it answers 404.
- **Admission.** A member or invited row only routes. The org host makes an account only for
  the owner of a personal org (the router's `check`) in which no account was ever made, so
  its `loom.namespaces` holds no row, active or not; that account also becomes the org's
  admin. It also makes one for an email at a domain the org verified, where the provider is
  trusted for it (`check` answers both, and the cell takes the one that holds), and for an
  email a live grant of the org is stored under, in any case, as an invitation under the
  OIDC provider is. Those two get their own namespace and no grant on the org's others,
  which an admin gives (`namespace.join` asks the admins). A release and a delete keep the
  account's row, so an owner row admits only the org's first account. The owner's admin row
  is written before the account and kept when the account write fails, as the write may
  still land. The owner's next sign-in finds the account that landed and writes any owner
  grant it lacks, or makes it under the same name and row: a live admin row does not stop an
  account that becomes the org's admin anyway from taking its name. A sign-in nothing admits
  removes its row, so a stale row misroutes once. An org's own sign-in connection provisions
  anyone it admits, with no index admission.
- **Personal orgs.** One router transaction, under a lock of the email's key taken before
  the name and placement locks, answers the email's personal org or makes one: a name of
  `u-` and 12 random base32 characters, display name `Personal`, origin `jit`, placed where
  new orgs go ([Where new orgs go](#where-new-orgs-go)), with the email's verified owner
  row. No chosen name takes the `u-` prefix. Making one passes the per-address sign-up
  limit; `loom.signin.jit_orgs_created` counts them and `LoomJitOrgFlood` alerts on a flood.
  Until the new org's cell holds it, its host's `/oauth/sso` answers 503 with
  `Retry-After: 2` and reloads itself. A cell host's `/oauth/sso?org=` reloads at most 15
  times, then answers 404: its registry holds only its own orgs, so another cell's org or a
  typo would reload forever.
- **Writes and removal.** Each writer of an account's contact email, active flag or link
  posts its row (account creation, a link, a relink, an unlink, a claim release, a namespace
  delete, a register or restore that reactivates or deactivates an account), and a grant
  stored under an email posts an invited row. Under `personal` an account writer posts
  before its write and runs both within `CLAIM_TTL_S`, so a failure leaves at most a row
  with no account, and a failed post fails the write; an owner claim's redeem posts the
  owner's row before it spends the claim. Under `fixed` every post is best effort and runs
  on its own, so no write waits for the router; a failed one is counted on
  `loom.identity_index.posts_skipped`. A deleted org's rows and verified domains go with its
  deleted post. The router holds a keyed hash of each account's contact email, deleted with
  the account, at the latest by the next daily reconcile, and every row of an org at its
  deletion. The reconcile keeps an owner row it did not see only while the personal org's
  `loom.namespaces` holds no row, so one whose account was released or deleted goes within a
  day. One of a personal org that never got an account goes at the first reconcile a week
  after the org was made, or once a newer key is set; the org stays, empty, for a platform
  admin to delete, and the person's next sign-in makes a new one.
- **The reconcile.** `loom identity reindex` and the `identity_index_reconcile` worker write
  every org's rows from its accounts and email grants, in posts within the router's body
  limit, and delete the rows the pass did not see, within a grace of ten times the
  post-to-write bound, so a write in flight is never lowered or deleted. The worker goes
  round the cell's orgs once a day: a pass stops at its budget and the next goes on from the
  org it reached; an org that fails waits for the next round. A router with no lookup key
  keeps no index: its identity routes answer 503 `IDENTITY_INDEX_OFF`, and the worker's pass
  ends with nothing to do. To rotate the key, add one, run the reindex on every cell, check
  with `loom router identity check-key <id>` that no row is left under the old key, then
  remove it from the setting.

## SCIM and sign-in across cells

Each cell is its own application at the identity provider: an OIDC client for sign-in at
its host and a SCIM application provisioning its `/scim/v2`, both assigned to the same
group of people, the people of that cell's orgs. A person the identity provider
deactivates, deletes or unassigns is deprovisioned in every cell whose application they
were assigned to; Loom cannot see an application set to admit unassigned people or to
skip deactivation on unassignment, so the operator configures each application to
require assignment and to deactivate on unassignment. Each cell keeps its SCIM users,
deactivations and tombstones exactly as a single deployment does ([SSO and
SCIM](../operations/sso.md)); the router holds no identity but the keyed email hashes of
[platform sign-in](#platform-sign-in).

A later cell's orgs sign in at its own host, through its own application, as on a single
deployment. Every sign-in resolves the accounts of the cell its host reaches, so the rule
that a verified email lands in exactly one org and fails closed across two holds among the
orgs of one cell: a person assigned to two cells' applications holds one account on each,
each signed in at its own host, as with two separate deployments. Nothing reads accounts
across cells.

A cell in `enforced` with SCIM on admits a person only while its SCIM data
qualifies that person's complete identity graph. `scim.refuses_subject` checks the
primary subject, token creator, every parent and any acted-for subject together, in
the concrete target org before grants or placement. A wildcard token supplies no
guessed org; the concrete operation checks the complete graph again.

A person's signed email and the verified email from their OIDC sign-in are positive
ownership witnesses. In the target org, the check resolves one normalized owner from
an active account's owner or its verified contact pair (`VERIFIED_EMAIL_SQL`). Two
different owners refuse. An email-shaped canonical owner is both mandatory and a
positive witness. Every contact on every active account of that owner is mandatory,
including an unlinked password contact; that unverified contact cannot supply a
positive witness or resolve another owner. At least one positive witness is required.
Every mandatory address needs its own active, undeleted `scim.user_id(email)` row.
Only a missing own row may pass as a work address of an active primary row belonging
to this person's positive witnesses. An inactive or deleted own row always refuses.
One person's verified email never qualifies a different root or service-account
ancestor.

Exemptions are closed: an active registered bot and its agents, including machine or
workload exchanges backed by that registration, and a signed end user whose issuer
and end-user metadata were verified. A prefix, an admin role or the absence of email
creates no exemption. An actual bearer naming another `sa:` subject uses the current
personal service-account row: it must exist, remain unrevoked and unexpired, and have a creator. Its creator
and every persisted lineage subject must qualify, even when grant inheritance is
disabled. This security read bypasses the grant-inheritance metadata cache. Cycles
refuse; a shared ancestor completed on another path is checked once. A trusted caller
acts for an `sa:` subject only when it names an active registered bot or its agent;
a personal row cannot prove the token's, session's or parent credentials' liveness.

One decision allows at most 1,024 supplied roots, distinct subjects, examined lineage
edges, account rows and distinct emails in each dimension. Repeated root entries
count before deduplication, and repeated lineage edges count as examined work. Input
and serialized query parameters each fit 65,536 bytes; account and ancestry bytes
transferred across the decision share that bound. SQL returns overflow counts and
bounded projections rather than accepting a truncated prefix. Unsupported sizes
refuse before admission. The traversal costs O(S + E) for S subjects and E examined
edges, plus the bounded account data; resolving an owner still scans that org's
account rows.

A complete cold decision has one finite 30-second deadline, reduced by a smaller
positive `LOOM_CH_TIMEOUT_READ_S`. Setting that field to zero leaves general reads
unbounded but does not remove the SCIM deadline. Queries use the remaining decision
budget through the normal ClickHouse statement limits; a tighter scoped or query-class
limit still applies. A read failure or deadline raises `SignInUnavailable`, which
becomes retryable 503 rather than deactivation. The refresh path checks this policy
before rotating the provider's credential and puts the same token and family back
on an outage. Positive refusal and an unavailable read are different outcomes.

Only a completed whole-graph result is memoized, in authorization's existing final
memo. Its key includes deployment and cell identity, concrete org, exact primary
subject, normalized verified email and canonical additional roots. No inner subject
or ancestry cache supplies a security answer. `LOOM_GRANT_CACHE_TTL_SECONDS` is counted
from the complete read's start, not its finish or a cache hit. Identity, account,
link, machine and lineage writes invalidate through the existing forget hook before
the attempt and in `finally`, so an overtaken read cannot install its stale result.
A check whose key is being read waits for that read, unless a forget came after it
began, so checks side by side (the per-org checks of a platform-admin read that names
no org) send one read (`authz._remembered`). Across processes, an already-running
decision can observe a change within at most `max(grant_cache_ttl_seconds, decision_s)`,
where `decision_s` is the finite complete decision budget. This is not a globally
atomic identity snapshot; ordinary revocation checks retain their separate rules.
Standalone deployments and cells without the required policy retain deactivation
checking without installing a positive-provisioning permit. The global cell gate still
refuses unknown or unread identity.

**Break-glass.** Every cell holds a key-proof platform-admin bot
(`loom bot create --platform-admin`), which has no email and which SCIM never revokes,
and a second, separate one for attach and `loom cell each`. Their keys stay in the
operator's secret store, read at each use; the directory records only each bot's name
and key thumbprint, so the router holds no cell's credential, and every use of the
break-glass bot is in the cell's audit log and named by `loom doctor`. Operators are
assigned to every cell's applications for the dashboard, and reach a cell whose identity
provider application is broken through its bot.

**A cell's SCIM tokens are its own by construction.** A cell's name matches
`[a-z0-9-]{1,32}` (no `_`, compared exactly; enforced at prepare, attach and boot, and
unique in the directory). A token that starts with `lsc_` names a cell and must match
`lsc_[a-z0-9-]{1,32}_[0-9a-f]{32,}` in full, or every cell refuses it; only a token
without that prefix names no cell. With `LOOM_CELL` set, a SCIM token has the form
`lsc_<cell>_<secret>`, as `loom cell scim-token new --cell <name>` makes it (it runs
offline): exactly three fields split on `_`, the middle one equal to `LOOM_CELL`, and a
secret of at least 32 lowercase hex characters. The offline command draws 32 random
bytes and prints 64 lowercase hex characters; a configured token's length alone does
not establish its randomness.

The pure parser and configuration policy in `server.core.scim_tokens` share the token
splitter exposed as `scim.tokens()`. Core admission and authentication use the same
policy without a second identity query or cache. Callers compare the token's name
with `LOOM_CELL` and the full immutable `first` tuple (below).
`scim_settings_problem` takes both, so boot and `loom doctor` refuse through one
function, and with `LOOM_CELL` set they refuse a third configured token (two allow a
rotation). One function, `scim.authorized(presented)`, holds the constant-time
comparison for both SCIM routes (`_authorized`, `scim_groups._caller`). With `LOOM_CELL`
unset it compares against the configured tokens as a single deployment does and reads
nothing. With it set it compares against the tokens the parser admits for `LOOM_CELL`
and the `first` row; while that row is unread it raises as `AuthUnavailable` does, so
the routes answer 503 with `Retry-After` and the identity provider retries.

The cell admission gate derives token policy before returning a cached readiness
verdict. A late first successful identity read cannot admit an invalid configuration.
Server and worker startup check known identity before starting writers; unknown
identity keeps the process unready while its deployment probe remains available for
prepare. Doctor grades policy from its own bounded state query, including both fields
of the first tuple. Unread identity fails the configured SCIM check.

Store generated tokens in the operator's secret store and configure the identity
provider for that cell's host. To rotate, configure current and replacement tokens,
switch the identity provider to the replacement, verify requests, then remove the old
entry. Two configured entries are allowed per cell, including duplicate entries in
that count. Standalone deployments retain their existing configured-token behavior.

- A process refuses to boot with a SCIM token that names another cell, and `/scim/v2`
  answers 401 to one.
- A later cell refuses a token that names no cell. The first cell, which keeps the
  shared host, also accepts its existing unnamed tokens, only while its `first` row is
  `(true, LOOM_CELL)`, so its SCIM keeps working through the cutover with no rotation.
- A token copied into another cell's settings, or an identity provider application
  pointed at the wrong cell's host, therefore fails closed, and no cell ever compares
  its tokens with another's.

## Preparing a cell

`loom cell prepare` registers a cell in the directory and writes the rows a cell's
processes read. The tenancy check (below) says what it writes and how it resumes; this
section says how it proves it was given the right cell.

**Which cell is first** is never a setting and never the order of preparation. Prepare
grants it only to the cell whose host is the router's shared host and whose deployment
id is the one the router's pass-through upstream reports at the upstream's probe
address. That address is the router's own configuration
(`LOOM_ROUTER_UPSTREAM_PROBE_URL`) and the first cell's `probe_url`, never one of
prepare's arguments: the router reads it there at every prepare and rerun, and refuses
an answer with another deployment id or none. The router also asks its pass-through
upstream's main port (`LOOM_ROUTER_UPSTREAM_URL`, which registration copies into the
row) and refuses one that reports another deployment id, so the row never names two
deployments. Prepare refuses every other cell until the first is registered and `serving`,
under the directory lock, so no later cell appears while the first attaches.

**The stores are the live ones.** Before writing anything, prepare writes a random nonce
into the target Postgres, under a reserved key of the target ClickHouse's
`loom._migration_lock`, and as a probe object under the target bucket prefix. The cell's
probe route must echo each back as it reads it from its own connection to the primary on
that request. The nonces are then deleted; their rows hold no memory and no org and are
classified so. A copy with the same deployment id is refused. Prepare sends the router the
three nonces with the registration (`POST /cells/v1/operator/cells/<cell>/register`, with
the operator credential); the router reads the probe listener itself and registers the cell
only when it answers the cell's deployment id, those nonces, and the bucket and prefix the
registration names (so one naming no bucket cannot pass for a cell that has one). The router
answers a listener past its rate (429) as `PROBE_BUSY`, and one it cannot reach or that
cannot read a store, or a cell's upstream main port it cannot reach yet, as
`PROBE_UNREACHABLE`, both 503, and prepare waits for them within `--wait`. A rerun whose
addresses differ from the row's is refused before the probe.

**The probe route**, `GET /v1/health/deployment`, takes no credential and is outside the
fingerprint gate:

- On the main port it answers only the deployment id each process verified at boot, held
  in memory, whatever the request's Host. It reads no store and is not rate-limited, so
  no flood on the main port stalls attach's host check.
- In full, with the values under prepare's reserved nonce keys, it is served only on a
  separate probe listener port (`LOOM_CELL_PROBE_PORT`, `0` for off; it needs the
  Postgres authority and authentication on, and binds every address of the host): the
  Postgres row `loom.cell_probe` and the KeeperMap key, each named `cell-probe`, and the
  object `<prefix>/_cell_probe`; it also names the bucket and prefix it stores under.
  None of these values is secret. It answers 429 past a fixed rate per process on that
  listener.
- Only the cell's probe address (`probe_url`) targets the listener: an internal address
  that no ingress exposes and the router never routes to, which the deployment sends to
  every live process, ready or not, so prepare and attach reach a process the gate holds
  unready.
- The chart's probe listener is off by default and is turned on, in the existing
  deployment too, before the first `loom cell prepare`. It renders a Service on that
  port that publishes unready addresses and changes no NetworkPolicy. Who may reach the
  port is the operator's network policy, as it is for ClickHouse's: with the chart's own
  policy on, which admits only the `http` port, the operator adds a policy admitting the
  probe port from the router's pods (prepare's registration is probed by the router) and
  from where the CLI runs (policies add up), and without one any pod can reach it.
  Likewise the cell's egress to the router's placement address and to Postgres is the
  operator's, through `networkPolicy.extraEgress` where the chart's policy is on.
- Prepare retries the router's `PROBE_BUSY` and `PROBE_UNREACHABLE` (a listener starting
  up is unreachable a while), and attach and `loom cell update --probe-url` a 429 from
  the listener they probe, for at most `--wait` (default 10 minutes), and then name it.

A later cell requires both `--probe-url`, its separate probe listener, and `--upstream-url`,
its internal main-port HTTP(S) origin. Both use the same address normalization: no userinfo,
query, fragment or non-root path. The router verifies the three-store nonce response at the
probe listener, then checks that the main port reports the same deployment id without the
listener's nonce fields. Registration records the verified origin in the cell's directory
row before prepare writes the cell's own row. The first cell accepts neither an upstream nor
a probe address from prepare; its addresses are the router's configuration.

A router that does not know `upstream_url`, `current_fp`, `next_fp` and `keys_fp` refuses
them as unknown, so every router replica must know them before a later cell is prepared. A
router that knows them refuses a later registration that names none of them with a 400
asking for an upgraded `loom cell prepare`; prepare never retries with fewer fields. A
response without the exact verified origin refuses. A rerun keeps the registered origin,
refuses a later cell whose origin is blank, and never fills or moves that address.

A rerun of a later cell also refuses when its root-secret fingerprint differs from the one
registration recorded: the cell runs with another root secret, and prepare and
`loom cell update` refuse it until it runs with the original one again. A cell with no
placements can instead be cleared, removed and prepared again, as below.

A later cell whose directory row holds a blank origin and `keys_fp` and no pair cannot go
forward: a rerun and attach refuse it, `loom cell update` changes only its local pair, and
`loom cell remove` deletes only the directory row, so a fresh prepare is then refused by the
cell's own `loom.cell_first`, `loom.tenancy_mode` and `loom.cell_self` rows. Recovery:
[fenced state cleanup](../operations/cell-control.md#clear-a-registered-unattached-cells-state),
which deletes those rows and `loom.tenancy` and drops the org triggers, then
`loom cell remove --cell <cell>`, then, with its processes running with `LOOM_CELL` again,
`loom cell prepare`.

The replica that answers a registration drops its cached credentials and routes: its next
request starts a fresh read, and requests are answered from the previous table until that
read finishes; other replicas read them within `LOOM_ROUTER_DIRECTORY_CACHE_S`. An unknown
commit or reply stops prepare before it writes locally; a rerun reads and verifies the row.

A prepared later cell serves only once its attach finishes ([attaching a
cell](#attaching-a-cell)); its host forwards to it from registration on.

`loom cell update --probe-url` replaces a later cell's probe address under the directory
lock once the new probe listener reports the cell's deployment id and echoes a fresh nonce;
the router refuses an upstream change. The first cell's probe and upstream addresses are
copied from the router's configuration at registration, and `loom cell update` replaces them
from it, once every router replica runs the new values, after the same probe and a check
that the new upstream reports the cell's deployment id. The generation/address CAS does not
prove all-router agreement: an old router can read fresh expected values and reverse the
addresses. Keep old endpoints reachable until every router refreshes its routing table or
restarts after the directory write; config rollout alone does not flush the cache, which can
persist indefinitely during directory failure. A prepare rerun never moves an address: it
refuses while the router replica it reaches is configured with others.

**The `first` row.** Prepare writes an explicit, immutable `first` row into every cell's
Postgres (`loom.cell_first`: a row trigger refuses its update and delete and a statement
trigger its truncate, both created `ENABLE ALWAYS` and checked by attach and
`loom doctor` as the org triggers are), `(true, <cell>)` for the first cell and
`(false, <cell>)` for any other, in the same transaction as the tenancy mode, so neither
exists without the other. Read together, the two rows give one of four states. Both
absent with no tenancy or own row either: open, a single deployment's, with no check; a
process with `LOOM_CELL` set stays unready there (no mode row). On a cell the directory
registers this happens only when its Postgres is restored to before its prepare (closed
by `loom cell restore`) or a prepare stops between its registration and its row write
(closed by a prepare rerun), and the triggers and processes with `LOOM_CELL` unset stay
open meanwhile, as on a deployment never prepared, since the cell's Postgres, which
holds its state, cannot tell the two apart (ClickHouse carries no cell state: adding it
would make the write path read a second store for tenancy) and such a process never
reads the directory; where every process has `LOOM_CELL` unset, `loom doctor`'s naming
of it (which reads the directory, and ships with the router's read-only scope) is the only
signal. A
`(true, …)` row with `recording` and the own row: the first cell recording. Both present
with the own row otherwise: `enforced`, a later cell's mode reading as `enforced`
whatever its row says (its triggers, mode cache and CLI treat it so, and
`loom cell prepare` names a row that is not). Either row alone, both without the own
row, or both absent beside a tenancy or own row (the `partial` states: some state row
present but not all of the `first`, mode and own rows), which prepare never leaves: the
org triggers, where a cell has them, act as in `enforced` (a boot creates none in it),
every process is gated as by an unread row, `loom doctor` names it, and a rerun of
`loom cell prepare` writes the missing rows back from the directory while the cell runs.
A unique index in the directory allows one first cell, and the value holds no memory
content and is classified so. Attach rechecks the host and deployment id. A process
reads the value with the mode, and "not yet read", "absent" and "false" are distinct:
only a row that has been read makes a process ready, and a row whose cell is not
`LOOM_CELL` gates it (below) and is reported by `scim_settings_problem`. Boot refuses on
settings alone (`scim_settings_problem` with the row unread checks only the token's form
against `LOOM_CELL`); the comparison with the `first` row runs per request once the row
is read, and `loom doctor` reads the value from the cell's Postgres or reports it
unknown.

## The cell's own row

**Checked continuously, not only at attach.** Each process computes its configuration
fingerprint: named fields under a schema version (the hosts of its
`LOOM_PUBLIC_BASE_URL` and resolved `LOOM_OAUTH_ISSUER`, its OIDC issuer and client id,
whether SCIM is on, the bearer issuers it accepts (`trusted_issuers()`, never an end-user
issuer, whose tokens go by their `org` claim to the org's cell), its configured orgs, the
deployment id it verified at boot, and the bucket name and prefix). Its Postgres and
ClickHouse both carry the deployment id (the pairing check a single deployment already
runs). The bucket, when one is set, is identified by its name and prefix (a cell without
a bucket takes part in no bucket check), which no two cells share on any endpoint: no
cell's prefix in a bucket of the same name nests inside another's or holds it, so an
endpoint taken from the environment cannot land in another cell's prefix. No store is
identified by its address, so a standby replaced, a failover, an address taken from the
environment or a restore to a new endpoint changes nothing the cell checks. The
deployment id, the bucket name and the prefix never change after prepare:
`loom cell update` refuses a change to any of them, adding a bucket to a cell prepared
without one included, and moving a cell's data to other stores, or adding one, is a
design of its own (Operations). Bots are not in it: `loom bot create` adds them at run
time, each with one org, and placement already bounds them. The cell's own row in
`loom.cell_self` holds an accepted fingerprint, `current`, and during a change a second,
`next`. These rows and the cell heartbeat (`loom.cell_heartbeats`) hold no memory content
and are classified so for erasure. The heartbeat is keyed by the process's `instance_id`.
Under the Postgres authority a server writes it alongside its `loom.instances` row; a
ClickHouse-only process writes none, since no cell runs there. A workers child writes only
the cell heartbeat. With `LOOM_CELL` set, the child writes its first cell heartbeat after
reading its cell state and before starting supervised work, then refreshes it every
`LOOM_INSTANCE_HEARTBEAT_SECONDS`: a failed first write refuses boot, a missed later write
is logged and retried on the next interval, and the loop stops before guarded retirement.
The `loom cell` commands read only the heartbeats of processes with a `loom.instances` row,
so no current command sees a workers child's row yet. Since a KeeperMap table takes no new
column, the heartbeat records the `LOOM_CELL` it runs with, the state its last read makes,
its fingerprint and [the keys beside it](#the-heartbeats-keys). A process matches a value
when every field
both know is equal, a field the value lacks counting as equal only at its default, so
builds N and N+1 with the same configuration match one row. With `LOOM_CELL` set, while
its cell's own row, `first` row or mode row is unread, the state rows are in a `partial`
state (the `first` row's rule, above), the cell's own row is absent or matched by
neither value, or the `first` row names another cell, every request it receives but its
health probes and the probe route answers 503 `AuthUnavailable`: bearer requests (the
first check in `verify_token`, before the end-user issuer branch), SCIM, and every route
that signs in, mints, refreshes or exchanges a token, signup, the OAuth and device
endpoints and the sign-in callback included. It also reports itself unready, and it
stands aside from the workers as a drifted process does: it stops its passes, gives up
the lease and names no lease in its instance row, in every `LOOM_BACKGROUND_WORKERS`
mode (`on` included: with no lease to keep, a cell's `on` process runs the lease loop,
which starts and stops the supervisor on the gate within `LOOM_TENANCY_MODE_CACHE_S` and
one loop period), and its instance row does not count it as serving, so an older build
beside it keeps the workers running. A failed read keeps the last rows for at most
`LOOM_JWT_REVOCATION_MAX_STALE_SECONDS`, as the signing keyring and the revocation
snapshot do; past it the process is gated until a read lands. The mode (below) has the
same bound. A cell configured to accept another cell's issuer, a host it was not
attached with or an org pattern it was not granted therefore serves nothing with it,
wherever the request reaches it. Its heartbeat reports the fingerprint, the router
refuses a placement call whose fields match neither value of the directory's row, and
`loom doctor` names a mismatch, a cell whose OIDC client another cell shares, and a cell
with SCIM off beside cells with it on.

`loom cell prepare` checks every live process's deployment, bucket and prefix against the
cell's configuration. A live process without a readable heartbeat row always refuses.
Differing configurations refuse a new own row; an existing own row requires every process
to match its current or next value.

For the first cell, the pair stays local until first attach reserves it in the directory.
For a later cell, prepare reads the pair its processes and own row agree on before probing,
and registration stores it in the cell's directory row. Each non-null value must be
readable, name the registered stores and public host, fit the placement envelope, and avoid
every other cell's current and next issuer, OIDC, pattern and configured-org reservations,
and the cell's `keys_fp` must differ from every other cell's non-empty one. The bounded read
admits at most 4096 registered cells including the new cell, 4 MiB of selected reservation
JSON and `keys_fp` values, and 64 KiB per value. An exceeded bound or an unreadable stored
reservation refuses registration, naming the bound, rather than omitting a cell.
A later cell's pair is at most 48 KiB, at registration and at every `loom cell update`, so a
prepare rerun's 64 KiB body can always carry it. Update bounds only its own cell's pair, so
the fleet's current and next values together can pass the 4 MiB total; smaller cell
configurations, or removing an attaching cell that holds no placement, bring it back.

A later registration refuses a pair whose configured orgs name an org placed in another
cell, or spell a placed org another way, as its attach does. A configured org placed nowhere
stays a reservation, and a reservation does not hold the org: an org placed in another cell
afterwards makes the later cell's `loom cell update` refuse, naming it. Recovery:
[fenced state cleanup](../operations/cell-control.md#clear-a-registered-unattached-cells-state),
then `loom cell remove --cell <cell>`, then a fresh `loom cell prepare` without that org.

Later prepare reads the registered row back and requires its origin, identity and exact
pair, then the same full row from its fresh control claim, before it writes the cell's own
row. It still counts the live processes a second time, and writes the cell's rows only if
they are unchanged since it read them. A rerun cannot fill a blank directory pair or change
a reservation; it refuses and keeps state. Until first attach publishes its pair, first-cell
updates stay local. Later registration also records the root-secret fingerprint (`keys_fp`)
of prepare's own settings, so `loom cell update` on a prepared later cell takes the
directory path from then on; a rerun with another one refuses
([preparing a cell](#preparing-a-cell)). Prepare creates neither placements nor tenancy. A
prepared later cell is `attaching`, its reserved issuers not routed, until its attach
places its pair's orgs and marks it `serving` ([attaching a cell](#attaching-a-cell)).

A change to what a cell accepts goes through `loom cell update --config <file>`
([operator procedure](../operations/cell-update.md)). The nonsecret settings file
overlays the CLI's effective settings without installing them. It computes `next`
with the same function the processes use and refuses while a different `next` is
pending. Under the directory lock, overlap checks count both values of every other
cell. Configured placements, their counts, issuer routing and the directory pair
commit together before local tenancy repair and acceptance of the pair.

`--finish` selects next; `--revert` selects current. Each repairs local tenancy from actual
same-cell immutable placement winners for both reserved values, using an operator read
fenced by the generation, exact registration and pair, locked root-secret fingerprint, audit
and synchronous WAL acknowledgement. First-cell lookup fallback is not evidence of a
placement. An attaching cell may still lack placements for its configured orgs, which its
attach places (a later cell's before it serves). Other missing placements require directory
metadata recovery.

Finalization durably narrows local acceptance while the directory keeps both
reservations. It then takes a complete post-cutoff participant census and requires
permanent guarded retirement or verified exact death for every captured identity,
including target processes, and a serving target replacement outside that set.
Only then may the directory release its old reservation. Heartbeat expiry,
request deadlines, missing participant rows and workers-only replacements do not
prove this. Online finalization needs the
[lifecycle baseline](#participant-lifecycle-baseline) and controller fencing.
For a SCIM-on target, the CLI runs the shared fresh provisioning census before
claiming the generation, after durable acceptance, and after participant turnover
before reservation release. It uses the target cell's configured SCIM credentials,
OIDC login and required authentication. `--revoke-unprovisioned` permits the same
reported, irreversible SCIM cutoffs as attach; without it, an unqualified live
subject refuses. Revert to SCIM-off current requires no provisioning census.

A timeout after cutoff keeps local acceptance single and the directory dual; the
command reports incomplete turnover. Repeating the selected action takes a fresh
census. An identical `--config` repairs directory-first interruption and can widen
local acceptance again; subsequent finalization takes another cutoff and census.
A singleton no-op still proves local synchronous durability. Every configured org
placed by an update stays placed and retains its tenancy row after revert.

A new SCIM token changes no fingerprint and needs no `loom cell update`. A cell changes
its identity provider application as a single deployment does ([SSO and
SCIM](../operations/sso.md)), with the same limits; nothing in that is particular to
cells.

### The heartbeat's keys

A process's cell heartbeat reports, beside the `LOOM_CELL` it runs with, its tenancy mode:
the state its last read of the state rows makes (`open`, `recording`, `enforced` or
`partial`, a later cell's `recording` read as `enforced`), and `''` only before its first
read lands. Its `fingerprint` JSON holds the fingerprint's version and fields, and beside
them keys that no fingerprint compares: they are never in `loom.cell_self`, the
directory's fingerprints or a placement body, and a KeeperMap row needs no column for them
(`server.core.instances.cell_row`). Their presence proves the build that reports them;
there is no generation key.

- `participant_id`: this process's provider participant UUID, for joining its actual
  process lifecycle. A workers child publishes a cell heartbeat but no instance row.
- `serves`: `LOOM_SERVES_TRAFFIC` on a server, false on a workers child.
- `attach_observation`: protocol `1`, the permanent lifecycle role (`server` or `worker`),
  the same canonical participant UUID, its certified host/birth proof, the actual
  deployment root-key fingerprint, whether the cell gate currently accepts this process,
  and the configured heartbeat period in integer milliseconds. The period must be finite,
  positive and exactly representable in milliseconds; an unsupported cadence, role or
  uncertified birth reports `null`. This object carries no private key material and sits
  outside the comparable fingerprint's unchanged `v` and `fields`. These observations
  alone do not activate later-cell attach or prove freshness, peer separation or retirement.
- `marked`: whether this process's pooled Postgres sessions keep the tenancy marker
  (`loom.tenancy_checked`). The cell refresh reads it with the state rows, after `RESET ALL`
  in the same transaction: a startup value survives the reset, a `SET` does not, so a
  pooler, which a cell must not have ([Postgres](../operations/postgres.md)), reads unmarked
  whether it strips startup parameters or sends them again with `SET`, and the read runs on
  the server connection the reset ran on. It costs three round trips more per refresh
  (`BEGIN`, `RESET ALL` and `COMMIT`), and every process reports a fresh value with no
  prober. A session the pooler stripped, or a process with `LOOM_CELL` unset under the
  Postgres authority, reads `false`; `null` means only that no read has landed (a boot with
  skipped Postgres migrations whose first read failed). The `cell_marker` readiness check
  of a process with `LOOM_CELL` set reads the same value: it fails in `enforced` and
  `partial`, where the triggers refuse an unmarked session's writes for an org the cell
  does not hold and the tenancy row of each newly placed org, and passes with a warning in
  `recording`, so a first cell behind such a pooler does not stall its rollout before
  attach, which refuses the process
  ([troubleshooting](../operations/troubleshooting.md#the-cell_marker-readiness-check-names-the-tenancy-marker)).
- `router` and `router_why`: with `LOOM_CELL` set, `router` is `null` and `router_why` names
  why until the `first` row is read, and then both are present on a first cell only (a later
  cell's state route answers 404, so it neither asks nor reports them). `router` is whether
  this process's last read of `GET /cells/v1/cells/<cell>` with its own credential answered
  200 naming the cell: `null` until the first read answers (still booting), `true` on such
  an answer, and `false` for a configuration that never works: a router setting unset (the
  process never asks), a URL that cannot be requested, a 404, an answer for another cell, or
  a 401 that persists past one `LOOM_ROUTER_DIRECTORY_CACHE_S`. That is the router's
  setting, which the cell's processes carry too: a router replica's cached credential hashes
  answer 401 for a token rotated a moment ago, so until then the last value stands and
  `router_why` reads "401, possibly a rotation" (a router run with a longer cache can make
  attach refuse during a rotation; a rerun clears it). A transient failure (a timeout, a
  connect error, a 503, a 200 that is not a JSON object naming the cell) keeps the last
  value, and while `router` is `null` `router_why` names the last such cause.

One background reader per server process asks the route every
`min(LOOM_INSTANCE_HEARTBEAT_SECONDS, LOOM_TENANCY_MODE_CACHE_S)` on a first cell until it
has read `serving` (`server/core/cell_router.py`); nothing awaits it, so a slow router
delays no beat and no request, and the beat reports what it last read, at most one period
plus `LOOM_CELL_ROUTER_TIMEOUT_S` old when a beat writes it. Every uvicorn process runs one,
so a thousand pods of eight workers ask up to 1,600 times a second. Each router replica
answers the route from its own read of the cell's row, made at most once per
`LOOM_ROUTER_DIRECTORY_CACHE_S`, so the directory sees one read per replica per window; a
failed read answers 503 for its window, so a down directory is asked no more often and still
answers 503. A process without the background router reader (a CLI, the workers child) asks
on demand instead, at most once every `LOOM_TENANCY_MODE_CACHE_S`.

The reader keeps the directory's last answer for the tenancy check too, as one of four:
`attaching`, `serving`, another state, or unknown while no read has landed, the last one
failed, answered for no state of this cell (a 401, a 404, or an answer for another cell), or
is late (older than the period this process reads at, the background reader's or the
on-demand window, plus `LOOM_CELL_ROUTER_TIMEOUT_S`). Once a process has read `serving` it
keeps that for its life and asks no more; a restarted process reads it again. A first cell
in `recording` records a new org only on `attaching`. A platform or `*`-org principal, or a
call with no principal, places no org: on a first cell whose directory answers `attaching`,
or cannot be read before it has read `serving`, such a call for an org the cell does not
hold answers 503 ("attach in progress" or the directory unreadable), since the org's data
may be in this cell until attach places it; once `serving`, and on a later cell, it answers
409 `WRONG_CELL`. A process booting after `serving` while the router is down answers those
calls 503 until its first read lands.

With `LOOM_CELL` set, a non-empty `LOOM_CELL_ROUTER_URL` that is not an http(s) URL with a
host, a port at most 65535 and no `?` or `#` refuses the boot (`cell.settings_problem`); an
empty one is allowed, for workers-only pods (`LOOM_SERVES_TRAFFIC=false`), whose heartbeat
then reports `router` as `false` with the unset settings in `router_why`, logging nothing.

## The tenancy check and placement

A process with `LOOM_CELL` unset runs no tenancy check. Under the Postgres authority
(`LOOM_STORAGE_AUTHORITY=postgres`, the only one a cell runs) a server process still reads,
in one statement, the mode row, the `first` row and whether any `loom.tenancy` or
`loom.cell_self` row exists, with the mode cache's rules (below). A CLI command that
declares an org reads the same on a bounded session of its own: every state table absent
(judged by `to_regclass`, so a role missing a grant still refuses) reads as `open`, and a
failed read refuses. An org-free command, such as a token revocation, `loom migrate` or
`loom doctor`, is not gated by the mode and runs, a Postgres outage included. Both rows
absent with no tenancy or own row, as on a deployment never prepared, or the first cell in
`recording`, leave the process serving as a single deployment; every state the `first` row's
rule (above) counts as `enforced`, or as a `partial` state, gates it as `enforced` does.
`enforced` (which attach sets on the first cell once every live process has `LOOM_CELL` set,
and prepare on a later cell, whose processes run with it from their first boot) makes a
server process unready, run no worker and answer nothing but its health probes and the probe
route (so a prepare rerun can reach it), and makes the CLI command refuse; the readiness
reason and the refusal name `LOOM_CELL`. So a pod or an operator's CLI that loses
`LOOM_CELL` on an `enforced` cell writes for no org; one that also loses `LOOM_PG_DSN` or
`LOOM_STORAGE_AUTHORITY` is refused by the authority check the deployment already runs
(ClickHouse's `loom.storage_authority` record). The `loom cell` commands that connect to a
cell's stores (prepare, attach, place, restore, update) refuse without `LOOM_CELL`, and,
once the directory has a row for `LOOM_CELL`, refuse stores whose deployment id is not the
one that row records. A deployment started with `LOOM_CELL` unset is a single deployment
until prepared, and pointing it at another deployment's bucket prefix is the
misconfiguration it is for any deployment. On the first cell, `loom cell prepare` runs
before `LOOM_CELL` is rolled out; a later cell runs with `LOOM_CELL` set from its first
boot, so its processes are gated and stand aside from the workers (its blob sweep included)
until prepare writes its row, and prepare refuses a later cell while any live process's
heartbeat lacks `LOOM_CELL` or names another cell. It also refuses a later cell, before it
registers and again before it writes local rows, while any live process reports a
root-secret fingerprint (`keys_fp`) other than the command's: finish the root-secret rollout
so every live process runs the command's root secret, then rerun prepare. Prepare does three
things, in order:

1. **It refuses a cell whose stores already carry another cell's identity**: a
   deployment id the directory records, or state the directory has not placed there.
   These are checked by the router, in the registration's own transaction, from counts
   prepare sends: a cell the directory has no row for may hold no tenancy, `first`, mode
   or own row, and a later one no object under its prefix but prepare's probe and no
   live process without its `LOOM_CELL`. A rerun counts the tenancy and state rows and
   the prefix's objects as its own; a later cell's processes run with its `LOOM_CELL` on
   every run, which prepare checks itself.
2. **It registers the cell** in the directory as `attaching`, under the directory lock: its
   host, the deployment id read from the cell, the SHA-256 of the credential it calls the
   router with, and its bucket name and prefix, checked against every other cell's, prepared
   or attached. The credential is `lcr_` and 128 lowercase hex characters (512 bits), as
   `loom cell credential new` makes it offline, printing the credential and its hash; boot
   and `loom doctor` refuse a `LOOM_CELL_ROUTER_TOKEN` of any other form. Prepare takes the
   hash as an argument, 64 lowercase hex characters, so no CLI needs the secret; any other
   value, the credential or its 128-character secret included, is refused, naming
   `loom cell credential new`, and stored nowhere. No other cell's row may hold the hash, as
   its current or next one. A later registration also stores the verified current and next
   fingerprint pair in that same transaction, after checking both values against every other
   cell's reservations; the first cell's registration names no pair and leaves it NULL. A
   router that does not know the pair's fields refuses them
   ([preparing a cell](#preparing-a-cell)).
3. **It writes the cell's rows**: the mode (`recording` on the first cell, `enforced` on
   a later one), the `first` row and `current`.

Prepare is resumable. A rerun for the directory row of the same name, deployment id and host
writes whichever of the `first` row and the mode row is missing, from the directory's state,
and `loom.cell_self` as above. First-cell preparation may derive an absent own row from the
heartbeats before attach. Later preparation requires the pair its live processes and own row
agree on to equal the published directory pair; blank or changed pairs refuse without
repair. Every process must match the acknowledged current or next value before local
acceptance is written. The directory's state is the `first` value the unique index names and
the highest mode it records for the cell: `recording` for the first cell or `enforced` for a
later one at registration, in the same transaction as the row, then each mode attach raises,
recorded in the directory before attach sets it in the cell's mode row (a refusal reports
the mode row as attach reads it back after any return to `recording`, and never lowers the
directory's record). A rerun refuses a mode row above the directory's state and a later
cell's `recording` row, neither being this cell's, and leaves a first cell's row below it
for attach to finish. A rerun refuses a credential hash that is neither the row's `current`
nor its `next` (rotation is `loom cell credential`'s), counts the tenancy rows placed in or
recorded since its own registration as its own, and skips registration's checks it has
already passed (the empty prefix and the prefix overlap), so it runs on a `serving` cell
whose prefix holds data.

A process with `LOOM_CELL` set and no mode row does not become ready. With it set, each
cell's Postgres holds `loom.tenancy` (org, since) and `loom.tenancy_mode` (`recording`,
`enforced`); a process reads the mode through a cache of at most
`LOOM_TENANCY_MODE_CACHE_S` (default 5 s), keeps the last mode it read when it cannot
read it, and keeps serving the orgs it holds, for at most
`LOOM_JWT_REVOCATION_MAX_STALE_SECONDS`, past which it is gated until a read lands.
Every server process under the Postgres authority, `LOOM_CELL` set or not, reads the
rows right after its stores open and migrate, before its first heartbeat and its lease
decision; a failed first read fails its boot (with Postgres migrations pending it boots
gated and unready until a read lands). After that a process with `LOOM_CELL` set keeps
the stale bound above, and one with it unset keeps its verdict through failed reads
with no stale bound, as a single deployment rides out a Postgres outage (the first
exception under Invariants). A cell's workers child reads its own rows and is gated
until a read lands. With `LOOM_CELL` unset absent mode and `first` rows with no tenancy
or own row are a deployment never prepared, and a failed read is never taken for an
absent row; a process that reads no state (the workers child and a CLI with
`LOOM_CELL` unset, and every process under the ClickHouse authority) is not gated by
it. In `enforced`, a cell serves exactly the orgs it holds a row for; an org a process
read as not held, for a caller acting in another org, is read again after
`LOOM_TENANCY_MODE_CACHE_S`. A `recording` row is written by one statement that inserts
it only while the mode is `recording`, reading the mode row `FOR SHARE`; it runs at
`READ COMMITTED` in its own transaction and commits before the request goes on. Attach's
write of `enforced` and these inserts never cross: an insert already running when attach
writes the mode is placed by step 4, one that starts after reads `enforced`, a stream of
inserts cannot hold the write off. If attach stalls while holding the mode lock, it
attempts bounded cleanup. A client abort does not prove that the lock was released;
stop and verify the exact holder before retrying.
Attach takes `LOCK TABLE loom.tenancy_mode IN EXCLUSIVE MODE` (which waits for running
inserts and queues later ones behind it) in short tries, in one transaction with
server-side timeouts, then writes the mode and commits on its exact ATTACH backend.
Only recognized pre-COMMIT contention can retry, after acknowledged rollback and a check
that this backend still holds ATTACH. Unexpected failure or an uncertain COMMIT closes
the owned session and ends the run. Attach neither finds nor ends another backend. A
fresh run takes the lock and claims again; whether an earlier commit landed is decided
by a durable mode read whose COMMIT waits for the standby
([attaching a cell](#attaching-a-cell): step 3 and the durable read).
The mode cache reads the mode with a plain `SELECT`, which takes no row lock and never
waits on attach. An insert that finds `enforced` (a process whose cache
still reads `recording`) writes nothing: the request goes on to the placement call as in
`enforced`, and a CLI command refuses as in `enforced`, naming the org. A first attach
never lowers the mode once it commits `enforced`. `loom doctor`, with the router's
read-only scope, lists any tenancy row the directory does not place.

- **It runs after verification, before anything is written for the org.** The op gate
  (`gates.authorize`) checks the org the transport resolves (`gates.resolve_org`, with
  its caller defaults and plane orgs) after `check_acted_for` and before
  personal-namespace provisioning, for HTTP and MCP alike (over MCP a call for another
  cell's org answers `isError`, so a batch keeps its other answers). MCP checks two
  kinds of call earlier, in the gate's order (`tenancy.acted_for_and_held`). A call
  acting in the caller's own org (an org-wide token's sign-up org, checked with no
  principal as the middleware checks it), which a call naming no org acts in once its
  defaults fill it in, is checked before the caller's defaults are read, since they
  live in that org. A code.* call naming no org, or a tracker.* call whose org is
  optional on a deployment that sets a tracker or code org, gets no default org: it acts
  in its plane's org, as over HTTP. The screen reads a call's namespace in the org the
  call acts in, and no code.* or tracker.* call takes the default namespace. A
  `loom_search` naming another org and no namespace is checked before its fan-out
  there, since that org's grants live in its cell. A token whose own org this cell does
  not hold has no default namespace here. A platform admin's or org-wide
  token's defaults read asks only whether this cell holds that org (`tenancy.is_held`,
  which knows an org placed elsewhere without a read), placing and recording nothing,
  and answers 503 when the row cannot be read; on a cell that records new orgs
  (`tenancy.records_new_orgs`: in `recording`, its directory answering `attaching`) it
  reads them through the gate, which records the org, as its first call in that org
  would. That first call is checked as above, and its call in an org this cell holds
  goes on to the gate. A middleware checks the verified bearer's own
  org on the routes outside the registry that act in it (the routes the census marks
  `token`; for an org-wide or org-less token on the caller's routes that fall back to
  it, the sign-up org, checked with no principal, so it is recorded or refused, never
  placed). A principal that may not act in the org (a token of another org) is refused
  first, with the gate's 403, so it records, places and learns nothing: not whether the
  cell holds the org, nor where it is placed. The other routes outside the registry that
  name an org check it in the gate's order, directly (the task watch) or through
  `check_authorized` or `admit_org` (the admin routes, `ratelimit.set` among them; a bot
  route, and an SSO account route naming no org, admit the org of each row they act on
  once it is read (`bots.create` also the org of a bot of that name it moves out of
  another org), and a bot route reads the bot again under the bot's lock before it writes
  and answers 503 `GRANT_BUSY`, to retry, when a replace moved it to another org
  meanwhile), so a subject `check_acted_for` refuses there gets a 403 that names
  no cell. A platform-admin read that names no org (`audit.summary`,
  `budget.violations`, `consumers`, `events.tail`, and `fleet.cost`, which takes none)
  runs `check_acted_for` once in each org it would read (`admin_routes.admitted_orgs`, a
  few orgs at a time) and leaves out the rows of every org that refuses the subject, as
  if that org held none; a check it cannot read answers 503, never a partial answer.
  With no org admitted it answers empty without reading further. Only those with no
  verified principal (a sign-up, an agent
  claim, a signed push, a provider's redirect) check the cell alone, and the census
  lists them. An op whose org field is named otherwise (`from_org`) reaches the same
  check through `check_authorized`, and a census test lists every such field. A
  refusal written before the check (malformed JSON, an unknown argument, a validation
  failure) names no org the cell does not hold in its telemetry or code trace. A unit
  test lists every route of the app and fails unless it is marked tenancy-checked or
  org-free.
- **The CLI declares its orgs.** Every CLI command that connects goes through
  `run_connected`, `connect_checked` or `connect_declared` (`server/cli/_ch.py`), which take
  the orgs the command writes, or why it writes for none. A command that declares an org
  first checks its deployment (`check_configured`), so under the Postgres authority it needs
  `LOOM_PG_DSN`. On a cell, before checking a declared org, they read the cell's rows and
  refuse the command unless the `first` row names its cell and its stores (`deployment_id`,
  `bucket`, `bucket_prefix`) match a value of the cell's own row: a CLI verifies no token
  and its fingerprint never reaches the router, so it may run where the transports refuse on
  another fingerprint field. With `LOOM_CELL` unset the command is refused on a cell past
  `recording` (above). An org the cell does not hold is recorded on the first cell in
  `recording`, as a request's org is (reading the cell's state with the cell's router
  credential, `LOOM_CELL_ROUTER_TOKEN`, in the first cell's CLI configuration while its mode
  is `recording`, and only while the directory answers `attaching`), and refused in
  `enforced`; it is never placed. A code-index command declares the org it writes: its
  `--org`, else `LOOM_CODE_ORG`. A pass over every configured repository declares none,
  since attach, or the `loom cell update` that changes one, places configured orgs, and a
  read-only command or a dry run declares none, since a read records nothing. An org-free
  command says what it does to the stores: it reads, writes (`loom ch-setup`, `secrets`, a
  settings change, prepare and the rest; a dry run reads) or revokes (`loom revoke-token`, a
  SQL user's revocation, `loom signing-key retire`, `loom bot disable`, `loom sso unlink`;
  one that can give access back is a write), per subcommand where one connect serves several
  (`loom signing-key`: `list` reads, `retire` revokes, `rotate` and `record-root` write).
  With `LOOM_CELL` set, a write or a revocation checks its ClickHouse against its Postgres
  (`check_configured`), reads the `first` row on a bounded session of its own and refuses
  when it names another cell, which a CLI pointed at another cell's stores always finds, or
  when the read fails; an absent row, or state tables not migrated yet, passes, so a later
  cell runs these before it is prepared. A revocation runs through an outage (the fourth
  exception under Invariants); a write refuses during one; a read is not gated.
  `loom ch-setup`, which sets ClickHouse up on a client of its own, runs the same gate
  before it writes, a ClickHouse with no record yet passing; `loom migrate` and
  `loom provider-lock clear` write through the schema runner's own client and are not gated,
  except that `loom migrate --discard-failed-model-change` runs the write gate before it
  takes the provider lock, since the discard writes settings and copies.
  A census test fails on a connect that declares neither, on an org-free one that does not
  say which kind it is, on a connect under `server/cli/` outside `_ch.py`, and on a
  `loom code` command that resolves its org without connecting for it. A holder of the
  cell's router credential can place orgs for the cell, within the cell's rate and
  `placements_max`, as the operator credential `loom cell place` uses can for any cell
  within its `placements_max` (an operator's call is not rate-limited, nor counted toward
  the cell's rate), and a placement is permanent, so an org name it takes is lost to every
  other cell: a power over the shared directory that the cell's store credentials lack. So
  the pods hold it, and a CLI only for the one read that needs it, while the first cell's
  mode is `recording`: a CLI command that declares an org refuses to run with it set, naming
  it, unless the cell is the first and its mode reads `recording`, and an org-free command
  never uses it; a leaked one is stopped by `loom cell limit --closed`, which needs none of
  the cell's stores, and replaced by `loom cell credential` (below).
  `loom cell place --cell <cell> --org <org>` (declared org-free: it writes the org's
  placement and tenancy row, which is how an org comes to be held), with the router's operator credential,
  places an org for a command that writes a new one (a bot, an import), through the router's
  placement API and in its order, as attach's placement of configured orgs does: it inserts
  the placement and reads back the winner, writes the cell's tenancy row only if the winner
  is this cell (otherwise it refuses and writes nothing), and reports success only once the
  row commits synchronously. The CLI holds the attach lock on a direct marked Postgres
  session, requires a full enforced local cell state and the full accepted configuration
  fingerprint, and checks both again before inserting. A transactional durability message
  makes even a no-op insert flush an earlier primary-only tenancy row to the standby.
  Opening the session, initial checks and the local transaction through COMMIT each have
  a separate client deadline derived from `LOOM_PG_STATEMENT_TIMEOUT_MS`; the directory
  request keeps its own transport timeout. Each local phase reserves cleanup inside its
  original deadline. On failure the shared control owner closes the exact backend before
  cancelling or reaping its work, deferring repeated signals within that same deadline.
  Successful exit and failures outside a local phase have a separate cleanup allowance
  derived from the same setting. An unknown outcome names rerunning the same command;
  the permanent directory winner and idempotent local insert let that rerun finish. The
  route checks directory state; a direct operator API caller is trusted to check local
  Postgres mode as the CLI does. For an org the directory does not place yet it
  passes the placement API's gate (below): refused while the directory is unavailable, for a
  cell the gate does not accept, closed, or when the fingerprint of the CLI's own
  configuration of the cell (with the deployment id read from the stores it connects to)
  matches neither value of the cell's row, or past `placements_max`, and counted toward it.
- **Writers older than the check are refused by the stores they write.** A session that
  ran the tenancy check marks itself with `loom.tenancy_checked = 'on'`: every session of
  a process with `LOOM_CELL` set sends it as a startup parameter (so the cell refresh's
  `RESET ALL` keeps it), and the migration session sets it after taking the migration
  lock, since a migration's data steps only copy or rewrite rows already stored. On each
  table of the authority with an `org` column (not `loom.tenancy` itself, nor
  `loom.idempotency` and `loom.idempotency_fences`, keyed by the caller's token org, nor
  the org registry's replica `loom.orgs`, copied from the router directory) a
  row-level `AFTER INSERT` and `AFTER UPDATE` trigger, enabled as origin triggers, skips a
  marked session in its `WHEN` (the update one also skips an update that leaves the row's
  org alone, so an `ON CONFLICT DO UPDATE` that hits an existing row is not refused) and
  calls one function (migration 011). On a partitioned table (`loom.memory_journal`) the
  triggers go on the parent, and Postgres gives each partition, one created or attached
  later included, a clone of them. The function follows the state rule (above): it
  passes every row while the state is open or a first cell is recording, and in every
  other state refuses, SQLSTATE `LT001` (503 `TENANCY_REFUSED` to a caller), a row for an
  org with no tenancy row (never `''`, `'-'` or `'*'`); it reads the state once the row is
  written, with no row lock, so no write queues behind attach, and step 4 (below) waits
  out every transaction that could have read `recording`. A boot with migrations on
  creates the triggers, on every such table it finds in the catalog, only on a fully
  prepared cell in `enforced`, and, there, sets any it finds not at origin back to origin;
  each table's DDL waits 100 ms a try for its lock, three tries a second apart (about 2.3
  s for a busy table, so a boot that finds every guarded table busy waits that long for
  each in turn, holding the migration lock other booting pods wait on), and the boot
  serves past a table whose lock it cannot take, logged with the holders of its locks, or
  one the role cannot alter, logged as such (the third exception under Invariants). A
  first cell is `recording` until attach sets `enforced` while it runs, so no boot can
  have created them: attach creates them with `cell_triggers.ensure_table`, passing
  `recording_first=True`, before step 2 and again before setting `enforced`.
  The cell goes `serving` only once `cell_triggers.missing` names no defect. A later cell is `enforced` from prepare
  and gets them at its first migrating boot after prepare, which its attach requires the
  same way. `loom doctor` names a disabled or altered one in any state, a missing one on
  an `enforced` cell, and a disabled clone on a partition, which the boot enables through
  its parent. Origin triggers do not fire for logical replication's apply or under
  `session_replication_role = replica`, which a cell's scripts do not use. The marker is
  no privilege boundary: a writer that sets it on purpose passes; the triggers stop
  writers that do not know it, an older CLI, a pod downgraded past the check, or a script,
  from adding a row for an org the cell does not hold or moving a row to one; an update
  that keeps a row's org, and a delete, are not refused. The org triggers' cost is one
  setting lookup per marked row, and one read of the state and a `loom.tenancy` lookup per
  unmarked row; the gate they ship under is a `memory.set` p99 rise whose paired interval
  is not wholly above 10 ms ([what the gate resolves](../benchmarks/results.md#a-cells-org-triggers))
  and a delivery pass's rows per second at `LOOM_PG_DELIVERY_BATCH_ROWS` at most 10% lower, in
  `enforced` with the orgs held. Every Loom write on a cell is marked, so it pays the
  setting lookup alone, measured on the statements with the triggers on and off (no cost
  distinguishable from zero: six rounds range from −0.36 to 0.49 µs a row, [benchmark
  results](../benchmarks/results.md)). These statement timings do not establish either
  gate. Both require the end-to-end `memory.set` and delivery-pass acceptance workload on
  an attached cell. `loom.tenancy` itself has its own guard, since a tenancy row makes an
  org held: `tenancy_record`, a
  row-level `AFTER INSERT OR UPDATE OF org` origin trigger with the same marker `WHEN`,
  calls `loom.tenancy_refuse_unmarked()` (migration 012), which refuses, `LT001`, an
  unmarked session's tenancy row, or an update that moves one to another org, in every state
  but a first cell still recording (`open` too, since the row itself would make the state
  `partial`), so a script cannot make an org held that the directory does not place. Boots
  and attach create and repair it as they do the org triggers. With attach, `loom doctor`
  also lists any tenancy row the directory does not place, which names one written before
  the guard or by a writer that set the marker, and any org in an org-keyed Postgres table
  with no tenancy row, which names rows written before the org triggers, by a writer that
  set the marker, or left behind by a deleted tenancy row. Before the first attach the
  operator rotates the cell's ClickHouse writer credentials (create the new user, roll it
  out to configurations of builds that check, drop the old one), and attach refuses while
  any ClickHouse user with `INSERT` on `loom.*` (`system.grants`, with database, global and
  role grants followed through `system.role_grants`, and users from configuration files or
  with implicit `ALL` counted) is not one a live process of a checking build or the CLI's
  configured user reports, so only holders of the rotated credential write ClickHouse; an
  older CLI given that credential still writes unchecked, and with attach `loom doctor`
  lists what it wrote: any org found in an org-keyed ClickHouse table with no tenancy row,
  from the same schema list as attach step 2.
- **An org the cell does not hold is placed there or refused.** For a verified principal
  scoped to the org (a token of that org, or an issuer's or bot's principal whose org it
  is), the cell calls the router's placement API (`POST /cells/v1/placements` at
  `LOOM_CELL_ROUTER_URL`, answered with the winning cell and its deployment id) with its own
  credential (`LOOM_CELL_ROUTER_TOKEN`), and the cell the call names must be the one whose
  recorded hash the credential matches (a hash names one cell): the router places one org at
  a time (a transaction-scoped lock on the org, which every path that places takes), answers
  an org placed already with its cell, and otherwise judges the asking cell on its locked
  row, inserts the placement and reads the winner back, which the cell compares by its name
  and recorded deployment id. If the winner is this cell, the cell writes the tenancy row
  and serves the request; this cell's name under another deployment id than the process
  verified answers 503 and writes nothing; if another cell's name, the request answers 409
  `WRONG_CELL` and nothing is written. This is the one path by which a request brings an org
  to a cell, whatever created it: a mint, a gateway's or a federated issuer's token, an
  end-user issuer's `prefix*` org, a bot. A `*`-org or platform principal acts only in orgs
  the cell already holds and never places one (on a first cell before `serving`, see
  [the heartbeat's keys](#the-heartbeats-keys)). For an org the directory does not place
  yet, the router accepts a placement call only from a `serving` cell (or from the first
  cell while `attaching` once the directory records `enforced`, which attach step 3 writes
  before it sets the cell's mode), and only with the calling process's configuration
  fingerprint, whose fields must match a value of the cell's directory row; a prepared first
  cell's row holds no issuers or org patterns until attach writes them, and a prepared later
  cell's row holds its registered pair but the cell is not `serving`, so the call gets a 503
  answer. A failed call, one unanswered within `LOOM_CELL_ROUTER_TIMEOUT_S`, a cell not yet
  attached or closed to new orgs, or a fingerprint that matches neither value answers 503
  and writes nothing; a retry is safe, since the read-back makes it idempotent. For an org
  the directory already places, a cell's call is checked only for its credential (against
  the cells' hashes the router caches for `LOOM_ROUTER_DIRECTORY_CACHE_S`, default 5 s) and
  the cell's rate. An operator's `loom cell place` checks its deployment id and fingerprint
  against the requested cell's locked row even for an org already placed there; an org
  placed elsewhere answers that winner and the CLI refuses without inserting local tenancy.
  Existing placements bypass closed and quota checks. Every successful call writes an audit
  row before its synchronous commit, including a retry of an existing winner, so the
  returned winner survives failover. A request refused past its cell's rate answers 503 with
  `Retry-After` (at most a minute), and its retry is admitted by the replica that answers it
  once the cell's calls there are under the rate. An org the cell already holds needs no
  call, so serving it never depends on the router.
- **Placements are bounded per cell.** Each router replica rate-limits each cell's placement
  calls per minute (`LOOM_ROUTER_PLACEMENTS_PER_MINUTE`), which bounds their pace to that
  rate times the replicas, and a cell's directory row can carry a placement quota
  (`placements_max`, unset by default), which once set bounds their total, counted and
  inserted under a lock on the cell's directory row, so concurrent calls across router
  replicas never pass it; past the rate, every placement call of the cell answers 503 with
  `Retry-After`; past the quota, a call for an org the directory does not place yet answers
  503 as for a closed cell (an operator's `loom cell place` is exempt from the rate, as
  above); and each cell's placements are reported in `/v1/health?include=capacity` to an
  unscoped, verified platform admin. Every org the first cell's attach places (step 2's
  snapshot, its configured orgs included, and step 4's) is counted but never refused by
  quota or a closed cell, since the cell already serves it and refusing it would strand its
  data (one past `ORG_MAX_BYTES` the directory refuses, below); every other placement of an
  org the directory does not place yet, a configured org `loom cell update` changes
  included, passes the gate, a closed cell and `placements_max` included.
- **The first cell records until `enforced` as a single deployment does.** In `recording`,
  which lasts until step 3 writes `enforced` to the cell's mode (the mode only rises after
  it), a verified request for a new org writes a tenancy row with no placement call, so the
  router's rate, `placements_max` and `loom cell limit --closed` do not apply: new orgs
  arrive as they do on a single deployment, bounded by its own signup, issuer and JIT
  settings, and step 2 or step 4 places them unrefused. `loom doctor` lists the recorded
  orgs that hold no data, so the operator sees what attach will place.
- **Configured orgs are placed at attach.** The cell's `oidc_jit_org`, the `self_signup_org`
  of a cell with signup on, and its code orgs (`LOOM_CODE_ORG` and the org of each
  `LOOM_CODE_REPOS_JSON` entry the code config keeps) and tracker org are placed as its own
  when it is attached: on the first cell in step 2's snapshot, on a later cell in its
  attach's place step, with their tenancy rows written after the placements ([attaching a
  cell](#attaching-a-cell)). JIT and self-signup pass the tenancy check as any request does,
  and nothing refuses at boot: in the first cell's `recording` they record their org while
  the directory answers `attaching`, and elsewhere a configured org the cell does not hold
  answers 503 (until the cell's attach places it; 422 for one
  past `ORG_MAX_BYTES`, which the directory refuses), which `loom doctor` names; every
  attach, new or resumed, runs the overlap refusals on and places the configured orgs of
  both values of `loom.cell_self`, so one an update put in `next` before attach is placed
  with the rest; once attach has written the cell's directory row, `loom cell update` places
  a changed one in the directory transaction that writes `next`, through the placement API's
  gate for an org the directory does not place yet (closed cells and `placements_max`
  included), refusing, naming it, when another cell holds it, and then writes its tenancy
  row in the cell; on a later cell, `loom cell update` refuses a configured-org change. In
  `enforced`, a worker writes for an org only once the cell holds it (the tenancy check with
  no principal), so a later cell indexes, imports and sweeps nothing under its configured
  orgs until its attach holds them; in `recording`, workers run as before, and step 2's
  snapshot and step 4's second read find every org they write under.
- **Rows are never deleted.** A tenancy row and a placement name an org, not its memory:
  both are classified for erasure as holding no memory content, as a namespace's claim
  is, and stay after any erasure, so an org name never comes free for another cell. A
  process keeps the orgs it has seen held, and a kept org is never wrong to route; the
  gate refuses one that is not active ([suspending an org](#suspending-an-org)).
- **One org name limit.** A cell records or places no new org longer than
  `ORG_MAX_BYTES` (2048 UTF-8 bytes, `server/core/cell.py`, below Postgres's index entry
  limit): a recording cell's tenancy check refuses one with 422 and writes nothing, and
  the directory refuses one with 400 (`ORG_TOO_LONG`) before it writes a placement, for
  every route that places, which a cell's placement turns into the same 422 (over MCP, a
  tool error counted as the caller's). So every org a cell records can be placed, and an
  org held or placed before the limit keeps its cell.
- **A placed org with no row** (a restore to before its placement) gets its row back
  from `loom cell restore`, before the restored cell starts ([What each cell
  runs](#what-each-cell-runs)).

## The org registry

A cell's `loom.orgs` holds a registry row for each org placed on it, and a cell's processes
judge an org by its row before they serve a call in it. The gate never writes the table,
which only the cell's sync worker copies from the router ([the org
directory](#the-org-directory)), and while it is empty and not required the gate refuses
nothing. With `LOOM_CELL` unset, and under the ClickHouse authority, there is no registry:
an org is a claim its tokens carry, and only an org the deployment's own directory
suspended is refused ([with no router](#with-no-router)).

- **The map.** Every server process and the workers child of a cell hold the live rows
  (every state but `deleted`) in memory (`server/core/org_registry.py`). Their first
  cell-state read loads them in pages of 5,000, starting the change cursor at the largest
  `change_seq` read before the first page. A write that lands between two pages has a larger
  seq, so the delta delivers it. A CLI holds no map and reads the one row it needs, a
  `deleted` row reading as none.
- **Refresh.** Each cell-state read (every `LOOM_TENANCY_MODE_CACHE_S`) reads, in its
  transaction, the rows whose `change_seq` passed the cursor and whether
  `loom.org_registry_state` holds its row. No other loop reads `loom.orgs`. A process runs
  one cell-state read at a time, so an early read (below) lands after the read in flight. A
  failed read keeps the map, and the cell gate's stale bound applies to it as to the state
  rows. A writer must take each `change_seq` from one sequence under one lock held to
  commit, so a reader that has seen seq N has seen every commit below N.
- **Acknowledgement.** The cell-state read writes nothing. A process skips enrolling only
  when its previous read was acknowledged and that acknowledgement started within one
  `LOOM_TENANCY_MODE_CACHE_S` plus one `LOOM_PG_STATEMENT_TIMEOUT_MS`, on its monotonic
  clock, which runs while the process is stopped. Before any other read (its first, one
  after a failed read or acknowledgement, or one that starts later because the process was
  stopped or its loop blocked) it writes its `loom.cell_readers` row at `orgs_seq` 0 with
  a fresh `read_at` and commits it, and a failed write fails the read, so the process
  stays gated. A fence that reads the table after its write committed either finds the
  fresh row, or missed a row that committed later, and the read then starts after the
  write. The gate's stale bound counts from the start of a read, before it enrolls, so
  however long a read takes, its gate has closed by the time a fence passes its row as
  outside the window below: a read that enrolled started before its row's `read_at`, and
  one that skipped started within one refresh and one statement timeout of it. Once each
  read's delta is applied, the process upserts its row in a transaction of its own:
  `read_at` on the cell Postgres's clock and `orgs_seq`, the seq it has just applied. The
  participant is the process identity, so a server process and its workers child are two.
  An acknowledgement commits with `synchronous_commit = local`, so a stalled standby never
  holds it, and a failover can lose the last one, leaving the older row. A failed
  acknowledgement fails the read: the process keeps the fresh map but not the read's time,
  so its gate closes at the stale bound counted from its last acknowledged read. A
  writer's fence therefore waits, for each participant, for an acknowledgement at or past
  its seq, or for the participant's last `read_at` to be older than a window that covers
  `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS` plus the time within which a read may skip
  enrolling (`org_registry.fence_window`, built from `skip_window`). The heartbeat leader
  deletes rows not read for a day, in a task apart from its beat.
- **The gate.** `tenancy.ensure_held` asks the registry about the org every verified call
  acts in, held orgs included. A row in any state but `active` answers 403 `ORG_SUSPENDED`,
  so a state a later build adds is refused here. A cross-org caller (a platform admin, a `*`
  token) is judged by the org it acts in, never by its own: a cell holds rows only for the
  orgs placed on it. The org-free names (`''`, `-`, `*`) are never judged. Paths that
  admit an org the cell holds without a token (a document source's push, an account
  connection's callback, a crawl's authority check) ask the registry the same way.
- **An org with no row.** Once `loom.org_registry_state.required_at` is set, an org with no
  row answers 404 `ORG_NOT_FOUND` where this cell holds it or would record or place it,
  after the cell has ruled out another cell's org: an org known placed elsewhere, or one a
  principal that places none acts in, still answers 409 `WRONG_CELL`. For a token's own org
  the cell reads its placement with `GET /cells/v1/cells/<cell>/placement?org=` and its
  router credential, which places nothing, instead of its placement call, which places an
  absent org: placed on another cell, it answers 409 `WRONG_CELL` naming that cell and
  remembers the placement; placed here or nowhere, 404. Requests for one org share one read.
  Before a 404 the process reads the cell state once more, shared by the calls waiting and
  at most once a second, waiting for the next permitted read rather than answering from the
  map, so an org created a moment ago serves; a read that fails answers 503, as does one a
  call has waited for past that second and three of its own connection waits. An org that
  read finds with no row, a deleted one included, answers 404 with no early read and no
  placement read for one `LOOM_TENANCY_MODE_CACHE_S`, so a deleted org's callers cost one
  read a window; the map keeps no tombstones, as they only grow.
- **Required is a Postgres fact.** `required_at` is set once and never cleared. A CLI's org
  declaration (`check_orgs`) and an instance import reach `ensure_held` and are refused for
  an org with no row, and `loom cell place` refuses every org while it is set.
- **Workers too.** A worker pass takes an org's work only while the org is active here.
  It reads `org_registry.work_refused` once before its pick reads, which leave out the
  orgs it lists; a pass whose gate is shut takes nothing. That check at the start of a
  pass is what the org stop wait rests on: the pass writes until its deadline, within the
  wait (`tests/unit/test_org_stop_model.py`). Each item also passes
  `org_registry.takes_work` before its first write, outward call or provider call. That
  refuses the rows a deleted org left in ClickHouse, which no pick read leaves out, with
  one warning per pass until `loom org erase` removes them; a pass that checks as it
  reaches each item also stops an org suspended mid-pass sooner. A suspended org's queued
  work waits in place, takes no slot and counts no attempt, and runs once the org is
  active again. The rule and each worker's reads and checks are in
  `server/workers/registry.py`. Deletion work is not checked: a sweep by age, a delete or
  an erasure its writer asked for runs for a suspended org too. Workers that walk a cursor
  step past a refused org's rows rather than hold the cursor for it, and hold the cursor
  when their gate is shut. A worker that reads only what was written since its last sweep
  (`graph_relink`) reads every row of an org whose registry row changed since then
  (`org_registry.changed_since`): what the org wrote before a suspension is older than that
  once it is active again.
- **Calls too.** A call admitted before a stop may still run. Its writes start only before
  its write deadline, 600 s after the check that admitted it, and land within the insert
  bound; its reads go on, and an erasure it runs stops before the deadline and is left to
  the recovery worker ([the write deadline](failure-and-recovery.md#the-write-deadline)).

A build ships the gate one release before anything writes a state other than `active` to
`loom.orgs`: an active row and a missing row admit the same calls on a build with no gate,
so the sync worker below writes active rows in the gate's own release. Its ClickHouse
migration `166_org_registry_gate.sql` (`org_registry.GATE_MIGRATION`) marks it, and
`required_at` waits until every live replica reports that version or later
(`instances.every_live_replica_at`). The marker covers the call gate only.

## The org directory

The router's directory is the platform's one registry of orgs, because it already holds
every placement: `loom_router.org_directory` holds a row per org beside its placement
(router migration `006_org_directory.sql`), and only the router writes it
(`server/router/orgs.py`). Each cell keeps a replica, its `loom.orgs`, which only its
`org_directory_sync` worker writes. With no router under the ClickHouse authority, the
default, the deployment keeps a directory of its own ([with no router](#with-no-router)); a
Postgres deployment with no router has none, and its org ops answer 503
`ORG_REGISTRY_UNAVAILABLE`.

- **The feed.** `loom_router.org_feed` holds one row per org, its `seq` the last change's.
  Deferred constraint triggers on `placements` and `org_directory` write it at commit, under
  one advisory lock held to the end, so seq order is commit order: a reader that has seen
  seq N has seen every commit below N, and an aborted transaction leaves a gap. The database
  writes it, so a router replica of the previous build serving on this schema during the
  router's own rollout feeds every placement it makes too. The migration seeds a row for
  every placement, so a cursor of 0 is a full load.
- **The name rule.** A new org's name is a DNS label (1 to 63 of `a-z`, `0-9` and `-`, with
  no `-` at either end), does not start with `xn--` and is not reserved. The reserved names
  (`org_names.reserved` in `server/core/org_names.py`) are the built-in list and
  `LOOM_ORG_RESERVED_NAMES`, with a router or without one; the router's `org.create` and the
  configuration commit add the first labels of the cells' hosts and of the shared host.
  `org.create` and sign-up refuse a name outside the label rule, and sign-up also refuses a
  reserved name; a platform admin's `org.create` may take one. The configuration commit
  refuses either for a new configured org. A name in the built-in list or
  `LOOM_ORG_RESERVED_NAMES` has no org host. A placement reads no reserved names: an org
  placed before the rule, one `place` takes at a first sign-in or through `loom cell place`,
  or one the commit places keeps its name, and its row is marked `legacy_name` when the name
  breaks the label rule or is in the built-in list. The mark leaves out
  `LOOM_ORG_RESERVED_NAMES`, which routing checks on every refresh, and the cells' and the
  shared host's labels, which keep only new orgs from a name, so an org's mark does not
  depend on when its row is written.
- **The name lock.** `place`, the configuration commit, `org.create`, backfill and the carry
  take `pg_advisory_xact_lock(_NAME_LOCK, hashtext(lower(org COLLATE "C")))` for each name,
  in key order, before any other lock. Every `lower()` of a name, in a lock key or a read,
  is taken under the placements' collation, "C", which lowers ASCII letters only, so the
  locks, the reads and the `lower(org)` index agree. A new name another spelling of a placed
  org's (`acme` while `Acme` is placed) is refused: by `place` with a 503, by the
  configuration commit, and by `org.create` with 409 `ORG_EXISTS`. `attach_place` takes
  neither, so a cell holding two spellings written before the router attaches with both, and
  backfill records each, the one outside the label rule with `legacy_name`. While a router
  replica of the previous build still places by `hashtext(org)` alone, two spellings can
  still commit together: the guarantee holds once every router replica runs this build.
- **Create.** `org.create` runs on the first cell, which calls the router with its own
  credential. Under the name lock, the placement lock and the first cell's row lock, the
  router answers a row made by the same request (its SHA-256 over the length-prefixed name,
  display name and origin) as it is, at any age, on the cell it chose then; any other holder
  of the name answers `ORG_EXISTS`. It then places the org on a cell
  ([where new orgs go](#where-new-orgs-go)) with that cell's closed mark and quota (409
  `CELL_FULL`, nothing written) and writes the row: `active`, origin `admin`, version 1. A
  cell not reconciled (below) is never chosen, and a create that no cell takes answers 409
  `DIRECTORY_RECONCILING` when a cell refused only for that, since that cell opens once it
  reconciles. `org.update` changes the display name or the state
  ([suspending an org](#suspending-an-org)) at a version (409 `PRECONDITION_FAILED` for a
  stale one). `org.get` and `org.list` read the directory, and every row they answer
  carries `host`, the host of the org's cell, which no route takes back. A router replica
  of the previous build answers the org routes 404, which the first cell answers as 503
  with a Retry-After.
- **The sync worker.** Every 2 s, each cell reads its feed after the generation and seq it
  stored (`loom.org_sync_state`), 1,000 entries a page, and in one transaction writes each
  listed org's row into `loom.orgs`, its `loom.tenancy` row and the new position. Each
  answer names that position: the last entry's seq when the page is full, else the feed's
  highest seq, read before the page, which every commit below it precedes. So a cell whose
  orgs did not change moves past the other cells' entries and reads none of them again.
  Every write of `loom.orgs` takes `org_registry.ORGS_SEQ_LOCK`, then its `change_seq` from
  `loom.orgs_change_seq`, and commits, the writer contract of the gate's delta. A row lands
  only above the version the cell holds, and only a row written stores a new `change_seq`;
  the cursor moves only forward within a generation. Two overlapping passes (the workers lease
  has no fencing token) therefore never move a row back. An entry for a placement with no
  directory row writes nothing. A created org serves on its cell within one sync interval
  and one cell-state read.
- **Configured orgs.** The configuration commit places each configured org and writes a row
  (origin `config`, `legacy_name` for a name outside the label rule or in the built-in list)
  for each of them placed on the cell that has none, so JIT sign-in and tracker writes serve
  on a fresh deployment before anyone calls `org.create`. An end user's org is placed at its
  first sign-in, on the first cell (rule 3); with `LOOM_ORG_REGISTRY_REQUIRED` on it is
  created with `org.create` first, and boot refuses an end-user issuer's `prefix*` pattern
  whose literal prefix cannot begin a name the rule accepts.

A platform admin runs the org ops from the API, an SDK, `loom call` or the dashboard's
**Orgs** page (`/admin/orgs`), which lists the directory, creates orgs, changes one at its
row's version (its display name, a new owner claim, a suspension or a reactivation) and
deletes a suspended one. The page and its entry show only to a token that wields
`platform_admin` on a deployment that requires sign-in, since with auth off no org op runs
([the admin drawer](../features/dashboard.md#the-admin-drawer)). A Postgres deployment with
no router, and a router cell other than the first, answer the page's org ops 503
`ORG_REGISTRY_UNAVAILABLE`, so there the page says it has no org directory and offers no
action.

### Where new orgs go

A created org (`org.create`, a verified self-service sign-up) goes to the open cell with
the most room, which `server/router/cell_choice.py` ranks:

- **The candidates.** A cell may take the org while it places (`serving`, or the first cell
  attaching in `enforced`), is not closed, is below its `placements_max` and has read its
  feed to the end. Only the first cell is a candidate unless the create carries
  `any_cell: true` and the first cell's registered pair, current and next, names no
  `oidc_issuer`; a later cell is a candidate only when its own pair names none either. The
  owner redeems the claim and signs in at the placed cell by that cell's method: a later
  cell's IdP application admits only the people assigned to that cell, so an org whose
  owner signs in through an IdP stays on the first cell, and that deployment grows past it
  through the orgs later cells place themselves.
- **The rule.** The lowest `placed / placements_max` wins, ties to the lowest cell name. A
  cell with no `placements_max` counts the largest limit among the candidates, so it shares
  new orgs with limited cells by room and takes the rest once they fill; with no limit
  anywhere the fewest placements win. Limits of 100 and 300 split new orgs 1:3 until both
  are full. `placed` counts every org placed on the cell, and nothing lowers it.
- **The locks.** The router reads the candidates' rows, then locks the best one's row (the
  first cell's it already holds), judges it again as locked and places the org; a cell
  refused under its lock gives way to the next. Every create holds the first cell's row
  before any later cell's, and every other writer holds one cell row, so there is no lock
  cycle; a refused cell's row stays locked until the create commits, and a live place
  would refuse that cell too. A live place on a later cell and a create choosing it take
  the same row lock, so `placed` never passes `placements_max`.
- **`any_cell`.** Every first cell of this build sends it; a first cell of the build before
  sends none, and its creates stay on the first cell, since it hands out a claim URL on the
  shared host whose landing refuses an org it does not hold. The release after this one
  treats every create as `any_cell` and ignores the key, and the release after that drops
  it ([upgrades](../operations/upgrades.md#upgrade-procedure)).

This changes nothing in a ClickHouse-only deployment: it has one org directory, one
ClickHouse service and no cell to choose ([with no router](#with-no-router)).

### Reconciling after a restore or a claim

An offline directory restore rewinds `org_feed_seq` while each cell's stored seq stays
ahead. Every feed answer therefore carries the calling cell's `mutation_generation`, which
the restore and every control claim regenerate, and a cell whose stored generation differs
reads its feed again from seq 0. On that reload a directory row at or above the cell's
version is applied, and a cell row above the directory's (a change the restore rewound) is
posted back whole through the carry, under the name lock, as a version above both. The carry
refuses an org the restored directory does not place on the cell; `loom doctor` names such a
row. A cell of the build before owner claims posts no claim columns: its carry keeps the
directory's `claimed_at` and claim version and drops a live claim, since the restore may
have rewound its redeem, and a platform admin reissues it. The carry posts the cell's state
too, so a suspension or a reactivation the restore rewound comes back; it goes only to a
router whose feed answers `suspended_at`, since one of the build before suspension refuses
it, and the directory's state stays on an org a later build moved past suspended. At the
feed's end the cell posts
`reconciled` with the generation it read under, and the router sets the cell's
`reconciled_generation` to it only while it is still the cell's `mutation_generation`: a
claim that commits meanwhile costs one more reload. Until they are equal, `org.update` and
backfill for the cell's orgs answer 409 `DIRECTORY_RECONCILING`, so nothing is written over
a rewound row before the cell has compared versions. A claim costs its cell one reload.

### Backfill and the required registry

The `org_backfill` worker (every 60 s) registers the orgs placed before the directory, and
it is the only writer of `loom.org_registry_state`. Each step is idempotent, so it needs no
lease beyond the workers supervisor's, and it is a worker, not a CLI command, because a CLI
holding the cell's router credential is refused past `recording` (`check_orgs`).

1. It asks the router to write a row (origin `backfill`, `legacy_name` for a name outside
   the label rule or in the built-in list) for each org placed on the cell with none, 500 a
   batch, audited when it registers any; the router answers the feed's last seq of the
   cell's orgs after the commit. Attach placed every org its scan found, and every later
   write placed its org before writing, so the placements are complete.
2. With `LOOM_ORG_REGISTRY_REQUIRED` on, it reads the heartbeats itself (in the workers
   child only its own `instances.read_live` fills what `every_live_replica_at` reads), and
   once every live replica runs the gate and the sync worker has applied that seq, it writes
   the required row, once. A heartbeat read that fails writes nothing.
3. The closing pass then waits one whole `org_registry.fence_window()` after it saw the row
   committed, measured from a read of the cell Postgres's `now()` after that commit. This is
   sound because a process's gate counts its stale bound from the start of each read: a read
   that started before the commit closes its gate within
   `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS` of it, and `fence_window()` is that bound plus
   `skip_window()`. A process whose gate is still open after the wait has applied a read
   that started after the commit, so it refuses an org with no row before placing it. The
   acknowledgement rows cannot prove this: a read whose snapshot predates the commit can be
   acknowledged after it. The pass then runs step 1 again, waits for the sync worker, and
   sets `backfilled_at`. An org placed between the first pass and the closing pass is
   refused as unregistered until then. A CLI reads `required_at` when it connects, so no
   org-writing CLI command runs between the switch and `backfilled_at`
   ([upgrades](../operations/upgrades.md#the-org-registry)).

`loom doctor` names a held org with no row, `required_at` without `backfilled_at`, a live
process below the gate once required, and a registered org the router does not place on the
cell.

### Owner claims

`org.create` and a verified self-service sign-up answer a one-time owner claim, which is how
an org gets its first org admin. Backfilled and configured orgs get none, nor does an org
created before owner claims: a platform admin issues one with
`org.update(reissue_owner_claim)`.

- **The claim.** S is an HMAC under a key the first cell derives from its root secret, over
  the length-prefixed org, its create request's hash and its claim version
  (`server/core/org_admins.py`). The directory stores only `owner_claim_sha256`, a SHA-256
  over S, the org and, for a sign-up's own claim, the verified email (router migration
  `007_org_owner_claim.sql`), with its expiry (`LOOM_ORG_OWNER_CLAIM_TTL_HOURS`) and claim
  version. S is 32 bytes of key material, so the hash cannot be tested against candidate
  emails, and the directory holds no email. A reissued claim covers no email. A replayed
  create recomputes S and answers it while the org is unclaimed and unexpired, and none once
  it is claimed or expired. A platform admin's replay also answers the claim the admin
  reissued, and after a rotation of the first cell's root secret, when the recomputed S no
  longer matches, it reissues the claim. A sign-up's replay never answers a reissued claim
  and never reissues. The sync worker copies the claim columns into `loom.orgs`.
- **The landing.** The owner posts the org, S and, for a sign-up's own claim, the email to
  `/org/claim` on the org's cell: in a form, never in a URL, where logs and history would
  keep it. The landing checks the post against the cell's copy and that the cell holds the
  org, writes nothing, sets no cookie, and answers a page that names the org and carries the
  claim in a same-origin redeem form. The claim URL org.create, its replay and a reissue
  answer names the org's cell's host (the row's `host`); the first cell makes the claim for
  an org on any cell, since the org's cell only compares its hash. A sign-up placed on a
  later cell shows the claim and links to that cell's claim form, since a form posting
  across sites is refused.
- **The redeem** spends the claim at the router first: the cell posts `claimed` with the
  claim version and hash, and under the name lock the router sets `claimed_at`, clears the
  hash and expiry and moves the version, only if the org is unclaimed, the claim is
  unexpired and still the one at that version (else 409 `OWNER_CLAIM_SPENT`, nothing
  written). Only then does the cell write the owner's `loom.org_admins` row and its account.
  Two redeems of one claim cannot both pass the compare-and-set, and a later feed apply
  cannot make it redeemable again, because the directory no longer holds it. The account
  lives in ClickHouse and the admin row in Postgres, so the two are not one transaction: the
  admin row goes first, and if the account then fails the redeem revokes the row again and
  answers 503 saying the claim is spent. A reissued claim's redeem under the same name
  writes both, which an account written first would have refused as a taken name. No new
  account takes a name with a live admin row: sign-up refuses it, as it refuses a granted
  one, and JIT sign-in passes to the next name, but for a personal org's first account,
  which becomes its admin anyway. So a row left live by a revoke that failed too makes
  nobody else an org admin; the redeem writes `auth.org_owner_ungrant_failed` naming it, for
  `org.update(remove_org_admin=<subject>)`. A router that cannot be reached spends nothing.
  A directory restore that rewound a redeem is carried back from the cell's newer row before
  anything is written for the org (above).
- **The owner's identity** comes through the deployment's one sign-in method. Under
  `oauth_login_provider='oidc'` the redeem starts a platform IdP sign-in with the claim
  sealed in its round trip, and at the callback reads the accounts the email reaches, as of
  every write that landed. When they are exactly one active SSO-only account in the claim's
  org naming the email, the account the email's SSO sign-in resolves to, the redeem spends
  the claim and makes that account an org admin, writing no account; one whose subject is
  revoked or refused by SCIM is refused, spending nothing. An email that reaches anything
  else (an account in another org, a linked password account, two owners) is refused,
  spending nothing: sign-in by a verified email lands in exactly one org of the cell and
  fails closed across two ([SCIM and sign-in across cells](#scim-and-sign-in-across-cells)).
  An email that reaches no account gets an SSO account (no password) in the org, under the
  name JIT would give it, past one holding data, and the owner's later sign-ins resolve to
  it. As under JIT, a grant already made to that name is the owner's. The redeem makes none
  where JIT would make none, beside an active password account of the email or a revoked
  account of it, and answers 503, spending nothing, when a JIT sign-in of the email lands
  meanwhile, so the retry binds that account. A sign-up's own claim needs the email it was
  made for. Under `'password'` the owner chooses an account name (its subject and first
  namespace, under self-signup's rules) and a password, and signs in at the org's cell host
  from then on; under `'oidc'` a password redeem answers 404 `PASSWORD_LOGIN_SSO`. Either
  way the redeem checks that the name is free, and for a password account that no other
  password account of the org has its email, under the name, account and email claims a
  sign-up holds, so a sign-up of the same name cannot pass the same checks meanwhile.
- **The role.** Sign-in reads the token org's `loom.org_admins` row for the subject: a live
  row gives `org_admin` in place of `writer`, and a platform admin keeps `platform_admin`. A
  token carries `org_admin` only when a read that started after its issue time found the row
  live: a password sign-in takes its issue time before it checks the password and reads the
  row, and a mint whose roles an earlier request read (the dashboard's callback, a code
  exchange, a device poll, a refresh) reads the row again after taking its issue time
  (`login.roles_at_issue`). With no router the read sees every removal that returned on
  another replica. A failed read gives a sign-in `writer`, but fails a code exchange, device
  poll or refresh, whose refresh grant would keep the demotion: the client retries. A
  password sign-in's token never refreshes, so `org.update(remove_org_admin=<subject>)`
  revokes the row on the org's cell and writes a cutoff on the org and the subject
  (`revocation.org_admin_key`), taken from the clock once the revoke returned. A sign-in
  whose read missed the removal was therefore issued before the cutoff, and its token ends
  with it. A revoke that raises may still have landed, so the cutoff is written then too and
  the change answers the revoke's error: the retry revokes the row, and a row still live
  gives `org_admin` back at the next sign-in. The org's cell serves that change to its own
  platform admin; the first cell answers it for an org on another cell with 409
  `PRECONDITION_FAILED`, naming the cell and its host. A token that carries `org_admin` in
  that org and was issued to the subject, or minted from a token of it, before the cutoff is
  refused; the subject signs in again as a writer. Only that org's tokens end: a subject
  name is unique only within an org, and an account of the same name in another org is
  another person's. A reissue on a claimed org leaves it unclaimed with a new admin claim,
  whose redeem adds one more org admin. `org.list(unclaimed_before=<time>)` lists the
  created orgs whose claim expired unredeemed before it; deleting one is `org.delete`'s, a
  release later.

### Self-service sign-up

With `LOOM_SELF_SIGNUP_NEW_ORG` on (off by default; under the Postgres authority boot
refuses it with no router), the first cell, or with no router every process, serves an org
sign-up of its own (`server/identity/app/org_signup.py`). It mints no token and makes no
account, so it skips self-signup's gate and is served under both sign-in methods, whatever
`LOOM_SELF_SIGNUP` is; the owner's account is made only at the claim's redeem. Its routes
answer 503 `MAIL_UNAVAILABLE` while the deployment cannot send email, and under the Postgres
authority 503 `ORG_SIGNUP_NEEDS_QUOTA` until both `LOOM_ORG_DEFAULT_MAX_MEMORIES` and
`LOOM_ORG_DEFAULT_MAX_DOCUMENTS` are set, so every signed-up org is held to a limit
([org quotas](org-quotas.md)); a ClickHouse-only deployment holds no org to one.

- `POST /v1/auth/org-signup` names an org, a display name and an email. The cell checks the
  name rule and the reserved names, answers `ORG_EXISTS` for a name already placed, and mails
  a link. Nothing is written to the directory and the name is not held: of two pending
  sign-ups for one name, the first verified POST wins and the second answers `ORG_EXISTS`.
- The link is the org, the display name, the email, a 24-hour expiry and a nonce, sealed
  under the root secret, so a proxy or access log of the URL holds no email. Its
  `GET /org/signup/verify` changes nothing (mail scanners open links) and answers a page
  whose form posts the link back. Only that POST acts, and only the POST that creates the org
  shows its claim. A directory row with this link's request hash (the name, the display
  name, the origin `self_service` and the nonce, never the email) is a replay, which answers
  the org without the claim and counts no limit, so whoever reads the link in a log after
  its owner confirmed it gets no claim. Under `'oidc'` an email that already reaches an
  account is refused before anything is created, since its owner could not redeem the claim.
- Limits reuse `loom.auth_attempts`, whose keys are stored only as HMACs. Every per-email
  limit counts the mailbox: the address after NFKC, trimming and lowercasing, with the
  domain as its IDNA A-label, a `+tag` dropped, and dots dropped at a provider whose
  mailboxes ignore them. The link send counts the address (self-signup's 20 an hour) and the
  mailbox (10 an hour). A verified POST checks the 24-hour limits without recording, admits
  the address, then admits the mailbox (`LOOM_SELF_SIGNUP_ORGS_PER_IDENTITY`) and the mail
  domain (`LOOM_SELF_SIGNUP_ORGS_PER_DOMAIN`, not for `LOOM_SELF_SIGNUP_SHARED_EMAIL_DOMAINS`)
  together; a refusal answers 429 and leaves the link usable. There is no platform-wide
  limit, which a few addresses could fill for everyone: each create counts
  `loom.signup.orgs_created`, and `LOOM_SELF_SIGNUP_NEW_ORG=false` stops new sign-ups at
  once.

### Suspending an org

A platform admin suspends an org with `org.update` (`state: "suspended"`) and makes it
active again with `state: "active"`, at the row's version, as the update's one change.
Nothing is deleted: a suspended org's calls, its workers' items and its sign-in sessions
wait until it is active. A token cannot suspend the org it acts in (422), since the gate
would then refuse its reactivation too.

- **The write.** On a cell, the router writes the state in the directory row's transaction
  with an `org_update` audit row naming it, and sets `suspended_at` (router migration
  `008_org_suspension.sql`): a suspension sets it, a repeated one keeps the first time, and
  a reactivation clears it. `org.get` and `org.list` answer it. Only an active or suspended
  row changes; a state a later build writes answers 409 `PRECONDITION_FAILED` with
  `reason: "state"`, which no retry at another version changes. A router replica of the
  build before suspension refuses an update that names a state, which the first cell
  answers as 503.
- **What refuses it.** The feed carries the row to the org's cell, and the sync worker
  writes the state into `loom.orgs`. Each process then refuses the org as it refuses any
  row that is not active ([the org registry](#the-org-registry)): a call answers 403
  `ORG_SUSPENDED`, a worker pass takes none of the org's items, and the
  authorization-code, refresh and device grants of `/oauth/token`, which mint with no call
  the gate checks, answer 403 `access_denied` before they mint. A refresh is refused before
  its token is spent or the identity provider is asked, and an org whose registry cannot be
  read answers 503 at the same point. A process that refused a token once refuses it again
  from the registry alone, with no read of its grant, while the org stays suspended. A
  refresh's other answers wait for the org to be active: an ended session, a retired or
  replayed token and a person SCIM refuses all answer `access_denied` until then, and a
  logout still ends the session. Once the org is active, the session refreshes again if its
  refresh token and the identity provider's are both still live; after a long suspension
  either may have expired, and then the session ends and its user signs in again. A process
  refuses the org within one sync interval and one cell-state read, and every org once its
  view is older than the stale bound.
- **The release.** The build before the one that writes a suspension already refuses every
  state but `active`, in its gate and in its workers' check, so a process of either build
  refuses a suspended org during the rollout and after a rollback
  ([rolling upgrades](rolling-upgrades.md#the-rules), rule 3).
- **With no router**, the deployment's own directory holds the state (ClickHouse migration
  `197_org_directory_state.sql`), and with auth on every process reads the orgs it holds
  not active every `LOOM_JWT_REVOCATION_CACHE_TTL_SECONDS`, the process that wrote a change
  at its next call (`org_registry.gates_locally`). A call in such an org answers 403
  `ORG_SUSPENDED`, the grants answer `access_denied`, and each worker pass leaves out the
  orgs it read before its picks (`org_registry.work_refused`), so a suspension made
  during a pass stops the org's items at the next pass. A copy older than
  `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS` refuses every call in an org with 503 and every
  pass takes nothing, as an unread revocation list refuses every token. A build before
  that migration neither refuses the org nor keeps the state when it rewrites the row, so a
  suspension answers 503 while a live replica runs one (`instances.every_live_replica_at`).
  With auth off no org op runs, and nothing is read.

### Deleting an org

A platform admin deletes a suspended org with `org.delete`. The org moves to `deleting`
at once, which every process refuses as it refuses a suspended org, and the `org_delete`
worker then erases its rows and moves it to `deleted`. Both states are final: no op makes
the org active again, and its name is never given to another org.

- **The grace.** `org.delete` refuses an active org with 409 `ORG_NOT_SUSPENDED`, and an
  org suspended less than `LOOM_ORG_DELETE_GRACE_DAYS` ago with 409 `ORG_DELETE_GRACE`,
  whose `deletable_at` says when it may be deleted. `immediate` with a `reason` skips the
  grace, and the audit row records both. A resend answers the org as it is.
- **The write.** On a cell, the first cell asks the router, which writes `deleting` and
  `deleting_at` in the directory row's transaction with an `org_delete` audit row (router
  migration `009_org_deletion.sql`). The first cell refuses `org.delete` with 409
  `ORG_REGISTRY_REQUIRED` until its registry is required, since a deleted org has no live
  row and only a required registry refuses an org with none ([backfill and the required
  registry](#backfill-and-the-required-registry)). The feed carries the row to the org's
  cell like any other change.
- **The stop wait.** The worker runs on each cell, and with no router on the deployment.
  It finds the orgs deleting or deleted in the deployment's own record of them (a cell's
  `loom.orgs`), writes a record per org (`org_deletions`), and erases nothing before
  `stop_from + S + D`: `stop_from` is the store's clock after the read that found the
  org, S is `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS`, past which every process refuses the
  org, and D is the largest pass deadline of the enabled workers and of their last passes,
  which ends any pass that took an item of the org before. A larger D read when the wait
  ends extends it (`tests/unit/test_org_stop_model.py`). A cell whose registry is not
  required starts no deletion, and says so in a log line each pass.
- **The erasure.** On a cell, the source workers first delete the tokens of the org's worker
  accounts, as for a namespace erasure ([worker account
  stores](mcp-source-worker-boundary.md#worker-account-stores)): an account's row goes once
  its worker confirmed, and one no worker can be asked about goes with the Postgres tables.
  While an account is unconfirmed the org stays at this step, and a pass that confirmed none
  counts as a round. Then the Postgres tables, in bounded transactions of
  `LOOM_ORG_DELETE_BATCH_ROWS` rows walked in primary-key order, each saving its place in
  the record. A removed delivery's publisher is waited out, and the audit rows it still owed
  move to the outbox, which the worker publishes for the org, since every other pass refuses
  it; a row parked after its attempts is left for the count to find. Then the steps no `org`
  column reaches (instance transfers, the document bucket, the external backends), the org's
  usage meter totals, kept in the record, and one delete a ClickHouse table naming every org
  due, up to 1,000, never while the table's last one runs. While a `loom authority migrate`
  pre-copy exists, each org is then deleted from its Postgres too, refusals included
  ([authority migration](authority-migration.md)), in transactions of at most
  `LOOM_ORG_DELETE_BATCH_ROWS` rows walked in primary-key order, each org in its share of
  the pass's time, never less than one Postgres statement's bound
  (`LOOM_PG_STATEMENT_TIMEOUT_MS`) while the pass has that much left. An org its share runs
  out on, or that finds every long Postgres session of the process in use, goes on at the
  next pass; one the step cannot reach otherwise counts a round. The audit trail, the
  directory row and the record are kept (`server/erasure/store/org_scope.py` classes every
  table).
- **The count.** Once the insert bound has passed after the delete, the worker counts the
  org's rows in every org-keyed table, the Postgres batch tables, the outbox and the bucket,
  and in the pre-copy while one exists. Rows found send the org back to the erasure, and a
  step that failed for the org, or a delete found still failing, runs again at the next
  pass; after three such rounds the org stays, named in a log line and the
  `loom.org_delete.stuck` gauge, and `loom org erase --org <org>` runs it again. A delete
  still failing is found again by every org that reaches its table, so clear it first: fix
  its cause, or end it with `KILL MUTATION` on the table's mutation whose command names
  `loom.org_delete`. One org's failed erase step holds up no other org. The calls a deleting
  or deleted org's clients still send are refused, and their request rows name no org, so
  the count does not find them.
- **The close.** The org's cell posts `POST /cells/v1/cells/<cell>/orgs/deleted` to the
  router, which moves the row to `deleted`, clears its display name and claim, frees its
  placement slot (`placed - 1`) and writes an `org_deleted` audit row. The placement stays,
  so `org.create` of the name answers 409 `ORG_NAME_RETIRED`, a configuration update that
  names it is refused, and an instance import naming it is refused. The worker writes one
  `org.deleted` audit row.
- **With no router**, `org.delete` writes `deleting` to the deployment's own directory
  (ClickHouse migration `215_org_deletion.sql`), and the record is ClickHouse
  `loom.org_deletions`. Nothing runs in Postgres but the pre-copy's removal and count above,
  and the close writes `deleted` to the directory row. The worker runs only where every
  process refuses what that directory holds not active (auth on). A build before migration
  215 has no worker and does not keep the new columns when it rewrites the row, so
  `org.delete` answers 503 while a live replica runs one. A Postgres deployment with no
  router has no directory, and its `org.delete` answers 503 `ORG_REGISTRY_UNAVAILABLE`.

### With no router

With `LOOM_CELL` unset under the ClickHouse authority, on a ClickHouse server or embedded,
owner claims and the org sign-up work as above, from ClickHouse tables of the deployment's
own (migration `175_local_org_directory.sql`). An org with no row still serves as the claim
its tokens carry; one a platform admin suspended or deleted is refused ([suspending an
org](#suspending-an-org), [deleting an org](#deleting-an-org)).

- **The directory** is `loom.org_directory`, a row per org with the router directory's
  columns and no cell (`server/auth/local_orgs.py`). Each write reads the org's row and
  writes its next version under the org's lease, so the create, the reissue and the spend
  are each one compare-and-set across replicas, and two redeems of one claim never both
  pass. The org ops serve on every process. `org.create` of an org already in use (a table
  the first attach would scan holds a row of it, registered or not, or the configuration
  names it) registers it, which is how such an org gets its owner claim; a sign-up answers
  `ORG_EXISTS` for it. An org named only in minted tokens that have written nothing holds no
  row, so a sign-up can take its name: a platform admin's `org.create` registers it first.
  `org.list` lists the rows.
- **The org admins** are `loom.org_admins`, keyed by org and subject: the redeem writes the
  row, sign-in reads it by key, and `remove_org_admin` revokes it and writes the same cutoff
  as on a cell. Each write reads the row and writes its next version under the org's lease,
  the directory's, so the later write wins whatever the clocks say. A refused account write
  revokes the row again, as on a cell. A grant that could not take the lease wrote nothing
  and revokes nothing; a write cut off after its insert was sent keeps the lease until its
  TTL, so a revoke of that org answers 503 `OVERLOADED` until then. The redeem's revoke of
  such a grant is refused, so its row stays live and `auth.org_owner_ungrant_failed` names
  it.
- Moving to a router leaves both tables behind: the cell's owner claims start from the
  router's directory, and a platform admin reissues a claim for an org whose admins should
  carry over.
- **Claim URLs** come from `LOOM_PUBLIC_BASE_URL`: a row here carries no host, and
  [where new orgs go](#where-new-orgs-go) has nothing to choose between.
- **Org hosts** with `LOOM_ORG_HOST_SUFFIX` set, under either authority: a host
  `<label>.<suffix>` names org `label` when the label passes the name rule for new orgs (a
  DNS label outside the built-in list and `LOOM_ORG_RESERVED_NAMES`), with no read; any
  other host under the suffix answers 421. A label that is no org of the deployment serves
  no one, since the narrowing ([Org hosts](#org-hosts)) refuses every token and password of
  another org, and an org under a reserved name signs in on the deployment's own host. No
  process can stop an older replica answering an org host as its own host, so the order is
  the gate: roll the build out to every replica, then set the suffix, then add the wildcard
  DNS name and certificate.

## Attaching a cell

`loom cell attach`, run against the router, attaches a prepared cell, the first cell first
and a later cell once the first is serving ([a later cell's attach](#a-later-cells-attach)),
and refuses on any failure, naming it:

- the cell answers on its own host with the deployment id its `probe_url` reports, every
  live process has `LOOM_CELL` set to its name, it runs the Postgres authority with a
  synchronous standby (`LOOM_PG_DURABILITY=synchronous`) and enforced authentication,
  and records a deployment id no other cell records;
- attach's Postgres role can read every backend's transaction state (`pg_read_all_stats`)
  and the cell's Postgres allows no prepared transactions (`max_prepared_transactions = 0`),
  so step 4 sees every open transaction;
- its keys are its own: no issuer it accepts for bearer tokens (`trusted_issuers()`) is
  accepted by another cell, and its root-secret fingerprint (`keys_fp`) matches no other
  cell's. Upstream identity providers and workload issuers may be shared, since a cell mints
  its own token from them, and so may an end-user issuer, since its tokens go by their org
  as rule 3 says; a gateway (`LOOM_IDENTITY_PROVIDER=gateway`) mints for one cell, so a
  deployment runs one gateway per cell;
- no live process of any other cell reports a fingerprint matching neither value of its
  directory row, and every live process of the cell being attached matches its
  `loom.cell_self` `current` or `next` (attach names any that does not);
- no other cell records the same (OIDC issuer, client id) pair (the directory row
  records them, and `loom cell update` counts them in its overlap refusals);
- with SCIM on, every SCIM token it holds names it (`lsc_<cell>_…`) or names no cell;
- its `LOOM_PUBLIC_BASE_URL` is set (a process with `LOOM_CELL` set refuses to boot
  without it, so no URL it hands out comes from a request's Host), and the hosts of it
  and of `LOOM_OAUTH_ISSUER` (an empty one resolves to the public base URL) equal its
  registered host: for the first cell, whose registered host is the shared host, they
  are the shared host or a recorded alias of it; no later cell's host is the shared host
  or an alias, which the directory's `hosts` table (host as primary key, normalised by
  one function, `normalise_host`: lowercase, IDNA to ASCII, no trailing dot or default
  port, brackets kept on IPv6, used by `hosts`, rule 1, attach and the readiness check;
  owned by a cell, an alias belonging to the first cell) enforces, written in the same
  transaction as each check, and from which rule 1 routes; `LOOM_JWT_ISSUER` is an
  opaque string, needing only to be unique; prepare checks the same;
- its configured orgs collide with no org placed in another cell or configured on one;
- its stores are not another cell's: a probe key written to a reserved name of its
  `loom._migration_lock` KeeperMap is visible to no other cell and every other cell's
  probe is invisible to it (a ClickHouse without a Keeper refuses); its bucket prefix is
  neither a path prefix of another cell's in a bucket of the same name, on any endpoint,
  nor has one, and probe objects are listed in neither direction;
- every live process of every cell runs a build whose predecessor also runs the tenancy
  check (below), and a heartbeat that reports its tenancy mode, fingerprint and the
  `LOOM_CELL` it runs with;
- with SCIM on, no active account has a contact or verified email without an active SCIM
  row (password accounts, live refresh sessions and personal service accounts included),
  and no live service account's creator chain ends in an account with no email
  (agent-signup tokens made before SSO): attach lists them and refuses, or with
  `--revoke-unprovisioned` ends their tokens issued before the attach under SCIM's own
  revocation prefix, so a person the identity provider provisions later is admitted,
  since it will never deprovision a person it does not count as assigned.

The provisioning census reads active accounts, current unexpired refresh families and
unrevoked, unexpired personal service accounts in bounded pages of 128 rows and 65,536
bytes of projected string metadata. It uses each table's actual row key to continue, refuses an oversized
page, and shares one finite scan budget. The same bounded person and ancestry reader
checks every root freshly, including while the cell is recording; an authentication
memo or a deactivation-only check cannot establish this precondition. A current refresh
family supplies only its own stored verified email. Registered machine identities keep
their existing closed exemption; a subject prefix or an absent creator grants nothing.

With `--revoke-unprovisioned`, each accepted cutoff uses SCIM's own subject lease and
revocation prefix. An outright revocation or a newer cutoff is retained. The command
never creates a provisioned user, changes the operator's revocation row, or revokes a
registered machine identity. An accepted cutoff is reported before confirmation and
audit; a later failure leaves it in force and the census incomplete. Rerun with the same
flag to finish. A dry run and a serving rerun never revoke.

The first attach (`loom cell attach`, its procedure on
[attaching a cell](../operations/cell-attach.md)) turns the existing deployment
into the first cell. It aliases nothing (an `oauth_issuer_host` on another host refuses at
`attach/begin`). With SCIM on, it freshly checks the complete provisioning precondition
while still recording, before each mode-commit try, after enforcement and before serving.
A serving rerun repeats that check without changing revocations. A run holds an
advisory lock, `cell.ATTACH_LOCK_KEY`, on a session of its own for its life (prepare
takes the same lock), after checking that the session is one direct
backend that keeps the tenancy marker: a lock left on a pooler's server connection would
refuse every later run, and attach's tenancy rows would be refused as an unchecked
writer's. A lost or unreadable lock session ends the run: it never reconnects or
reacquires the lock. Rerun attach to obtain a fresh directory claim and recompute the
remaining work. Every local acceptance write uses this exact backend, so losing the
lock also ends its authority to change acceptance. The lock serializes prepare, attach
and update, and keeps concurrent scans from holding the snapshot horizon that step 4
waits on.

It refuses, before any write, naming each:

- stores other than the registered ones: the Postgres deployment id, ClickHouse's
  `loom.storage_authority` and the shared host's `/v1/health/deployment` each name the
  directory row's deployment id, `loom.cell_first` reads `(true, <cell>)`, the row is the
  first cell's, `attaching`, with no other directory row;
- a database encoding other than UTF8 (prepare refuses the same), so a tenancy row
  within the length limit is always an org a request can name;
- a synchronous standby not attached now, a durability profile that would not refuse
  without one, or a role that may not write the durable read's logical message; a role
  of attach's own lacking its grants (`pg_read_all_stats` among them) or a server with
  `max_prepared_transactions` above 0;
- **the tenancy-privilege check**: a login role, other than attach's own (the role attach
  runs as, which the operator runs it with; superusers; and a role that itself owns
  `loom.tenancy`, `loom.tenancy_mode` or a guarded table) and those named with
  `--pg-allow-role`, that holds or reaches through any membership a right to make an org
  held or lower the mode: `INSERT` on any column of `loom.tenancy` or
  `UPDATE` of its `org`, `INSERT` on `loom.tenancy_mode` or `UPDATE` of its `mode`,
  `TRIGGER` on a `loom` table, `CREATE` on the database or a schema that is not a system
  one (a function there can shadow one the servers call unqualified on their marked
  session), `SET` or `ALTER SYSTEM` on `session_replication_role`, `ALTER SYSTEM` on
  `loom.tenancy_checked`, membership in `pg_write_server_files` or
  `pg_execute_server_program`, or ownership of a `loom` table, of the trigger functions or
  of `loom.cell_first_immutable()`, the database or a schema;
- **the unmarked-session check**: a session that sends no marker reads one, or runs as
  `replica`; a `pg_db_role_setting` entry of `loom.tenancy_checked` or
  `session_replication_role` for this database or every one, matched case-insensitively;
  any logical-replication subscription into this database, enabled or not (its apply
  worker fires no origin trigger);
- the heartbeats (both tables, stopped rows included for the widened window, the live
  window plus a stopping pod's drain and retirement): a live process with `LOOM_CELL`
  unset or another cell, one without the heartbeat's keys, `marked` false, `router` false
  where `serves` is true, a fingerprint on neither `loom.cell_self` value, a process
  reporting a `partial` cell state, its router null or not (it reads other rows, or a view
  from before a `loom cell prepare` rerun wrote the missing rows back, which an attach
  rerun passes once the process rereads them), several `keys_fp` values, or none live; a
  booting process (no cell row yet, no mode or `open` from a read before prepare, `marked`
  null, or `router` null where `serves` is true in `recording` or `enforced`) is waited on
  within `--wait`; a live process with no cell row that started more than
  `instances.boot_allowance_s()` ago refuses at once (it runs under the ClickHouse
  authority, which writes none, or its cell heartbeat fails); in `recording` a
  stopped process with `LOOM_CELL` unset or another cell, or with no cell row, refuses
  too;
- the ClickHouse writer check and the scan's table list (`server/cli/cell_writers.py`,
  `server/cli/cell_scan.py`), and a settings profile or quota that caps what attach's user
  reads.

Then, in order (the step numbers are the ones the rest of this page uses):

- **`attach/begin`**, on every run, before any long step: the router probes the stores
  attach wrote its nonces to, checks the upstream, and writes the fingerprints and
  `keys_fp`; a directory restored to before it is written again.
- **Step 1, the mode**: `recording`, or `enforced` on a resume, which goes from the
  triggers, through `attach/enforced` again, to the durable read.
- **The triggers**: created by attach itself, on every run, before step 2 and again just
  before step 3 (so a table a migration added during the scan is guarded from the commit
  on): one table at a time under the migration lock, each DDL waiting 100 ms for its lock
  and retried a second apart within `--wait`; an autovacuum holding it gets one try just
  past `deadlock_timeout`, so it yields, and an anti-wraparound vacuum is named. Then
  `cell_triggers.missing`; any defect refuses. A refused attach in `recording` leaves the
  triggers, which pass every row there.
- **Step 2, the scan**, in `recording`: one statement per table, no long transaction (step 4
  reads every source again): the Postgres tables (`loom.tenancy` among them, but not
  `loom.orgs`, whose rows include deleted and suspended orgs and show no data on the cell)
  by skip scans on an `org`-led btree index, then the ClickHouse tables, each flushed and
  synced first, with the configured orgs of both fingerprints. Log tables
  (`cell_ch.LOG_TABLES`) are not read: a log row keeps the org a caller typed before any
  check, so placing a log-only org would let anyone pin an org name to the cell;
  `loom doctor --stray-orgs` names such orgs. An org longer than `cell.ORG_MAX_BYTES`
  refuses, naming it, before any tenancy row is written; a name no request can carry is
  skipped and named. Then the tenancy rows of the orgs found, on a marked session, and no
  placement: unscoped callers are answered from the tenancy rows, and placing now would
  move the point of no return earlier.
- **The pre-commit checks**: the heartbeats, the tenancy-privilege and unmarked-session
  checks and the standbys again, and the scan's elapsed time within half of `--scan-budget`,
  since step 4 reads the same tables again. Each refuses in `recording`, which can still be
  backed out.
- **Step 3, the mode commit**: `attach/enforced`, then on the same ATTACH session an EXCLUSIVE
  lock on `loom.tenancy_mode`, 2 s a try within `--wait`, the attach lock confirmed and the
  cheap heartbeat refusals run before each try (a booting process skips the try). Each try,
  including COMMIT, has a client deadline: the lock wait plus a 3 s statement margin and
  a 5 s standby allowance. Each mode or trigger try reserves the smaller of one second
  and one quarter of its original client bound for cleanup. Its independent owner
  closes the session through the public driver API while query/transaction work is
  still alive, then cancels and reaps that work within the same absolute deadline.
  Borrowed checks and trigger DDL leave failed-session cleanup to that owner. Close
  failure or exhausted cleanup time aborts the transport and preserves the original
  failure; abort alone does not prove that server locks disappeared. A commit past
  its deadline has an unknown outcome until the durable read.
  Only acknowledged pre-COMMIT rollback with ATTACH still held permits another try on
  that backend. Any other failure ends the run without terminating another backend;
  rerun to take the lock and claim afresh. From an acknowledged commit on, the mode
  only rises: every later refusal leaves the cell `enforced` and `attaching`, and a
  rerun resumes from the durable read.
- **The durable read**, in every run that reads `enforced`: the mode and the `first` row
  read in a transaction that emits a transactional logical message, whose commit waits for
  the synchronous standbys, with the standbys checked attached just before and after. Then
  `X`, the snapshot's xmax, which must exceed that message's xid. A READ COMMITTED writer
  that read `recording` holds an xid below `X`, and a REPEATABLE READ one a snapshot older
  than `X`: the trigger functions are `VOLATILE`, and the message's xid is assigned after
  the mode commit.
- **The heartbeats** again: a process with `LOOM_CELL` unset or another cell, without the
  keys, unmarked, with no router where it serves, with a fingerprint on neither
  `loom.cell_self` value, or reporting a `partial` cell state, refuses at once. No tenancy row
  depends on a process's cached mode (a request records a new org through
  `tenancy._RECORD`, which reads the mode `FOR SHARE`), so the mode commit waits out neither
  a cache lifetime nor a request deadline. Requests do use it: cell administration
  (`cell_admin_auth._live_cell`), SCIM's provisioning requirement
  (`scim_people.requires_provisioning`; a sign-in a process admits on a cached `recording`
  can leave a refresh family, which the last SCIM check reads), and a new org's first
  request, which a `recording` process records only while the directory answers
  `attaching` (`tenancy.ensure_held`). Step 4's final checks therefore wait for every live
  server process to read `enforced` before the last SCIM check and `attach/serving`. A
  workers child writes no instance row, so attach cannot judge it, yet it checks connector
  owners against SCIM (`connected_accounts.worker_owner_standing`) by its cached mode, on
  `recording` for deactivation only, and rereads that mode within one
  `LOOM_TENANCY_MODE_CACHE_S` of the mode commit while its reads land, or keeps it for up
  to `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS` while they fail; either window can outlast
  `attach/serving`.
- **Step 4**: wait, within `--wait`, while any backend of the cell's database but the
  polling one has an xid older than `X`, or any but an autovacuum a snapshot older than `X`
  (compared through `age()`, exactly `< X` and wraparound-safe); past `--wait` attach
  refuses, naming each, and each backend of another database holding the horizon. A prepared
  transaction, or a row of the cell's database whose state is hidden, refuses at once. Then
  the cheap checks (the writer check, `missing`, the Postgres checks, the heartbeats with
  every stopped process with `LOOM_CELL` unset or another cell, or with no cell row, aged
  out, the standbys); the rescan of every source in full, Postgres before ClickHouse (the
  outbox and delivery tables move rows to ClickHouse), and the queue and drain tables and
  the tables a view reads before the others (`cell_scan.MOVE_SOURCES`);
  the tenancy rows; the placements, in `attach/place` batches; the writer, trigger,
  Postgres and standby checks again; and the final checks, under a floor of their own (the
  largest of what `--wait` left, `instances.boot_allowance_s()`, and one mode refresh plus
  one beat): the heartbeats, read through the rescan every half of the time the leader
  keeps a stopped row (`instances.PRUNE_AFTER_S`), refusing any process that ran with
  `LOOM_CELL` unset or another cell during it, or with no cell row and is no longer live
  at the last read (stopped, killed or swept: a process under the ClickHouse authority
  writes no cell row);
  every live server process reporting `enforced` after its next mode refresh
  (`LOOM_TENANCY_MODE_CACHE_S`), one still reporting `recording` at the end of the floor
  refusing; `loom.cell_self` equal to the directory's fingerprints; one `keys_fp` equal to
  the one `begin` wrote; the cell's mode `enforced`; then `attach/serving`.

`--wait` (default 10 minutes) is the wall time the bounded waits share, each lock try
included and never longer than what is left, but for a floor of 100 ms: every try runs once
before the wait is judged spent, so `--wait 0` is one try of each wait with no retry;
`--scan-budget` (default 2 hours) bounds each full scan, which `--wait` does not count.
`--dry-run` runs the refusals and the scan, prints what would be placed and skipped and the
scan's time. Cell state, tenancy triggers and placements stay unchanged; normal participant
enrollment and retirement are still recorded. The router's checks at `attach/begin` do not
run. On a `serving` row attach first verifies that the connected authority, configured cell
and bucket match the directory registration. It then reads the cell's mode: `enforced` is
done (exit 0), and any other mode refuses: the directory and the cell's Postgres disagree,
as after a restore of one of them, and attach lowers and repairs neither.

A cell nearing its stores' limits is closed to new orgs: its placement calls answer 503, so
its issuers' new orgs wait for capacity rather than spill elsewhere.

### A later cell's attach

A later cell is `enforced` from prepare and holds no org, so its attach has no scan, no mode
commit and no step 4 wait. It runs the same refusals (`loom.cell_first` must read `(false,
<cell>)`, and its own host's `/v1/health/deployment` must answer its deployment id: the one
end-to-end proof that the host reaches the cell through the router), then `attach/begin`,
the triggers, its pair's orgs in `attach/place` batches, the tenancy rows of its configured
orgs, the cheap checks with the heartbeats, the root-secret fingerprint `begin` wrote, the
directory's fingerprints against `loom.cell_self`, the mode, and `attach/serving`. It places
the configured orgs of both values of its pair (`oidc_jit_org`, the `self_signup_org` of a
cell with signup on, its code and tracker orgs); an end user's org is placed at its first
sign-in (rule 3). The tenancy rows follow the placements, so a refused batch leaves no org
held on the cell that another cell holds. A configured org another cell took between
registration and attach refuses the attach, naming the org and the cell; the recovery is the
one a reservation names ([the cell's own row](#the-cells-own-row)). A rerun finds the
placements held and places nothing. Once it is serving, `loom cell update` finds every
configured org held, a create of one of them answers 409 `ORG_EXISTS`, and its JIT,
self-signup and workers serve its configured orgs (the cell's `org_directory_sync` applies
their directory rows within its interval). A later cell serves the orgs it places itself, as
a single deployment does, and takes created orgs (`org.create`, self-service sign-up) by
[where new orgs go](#where-new-orgs-go).

This changes nothing in a ClickHouse-only deployment: it runs no router and no cells, and
`loom cell attach` refuses it ("a cell keeps its state in Postgres").

A resumed first attach reruns every refusal and continues by the directory row and the
cell's mode: in `recording` from the scan, in `enforced` from the durable read; whenever
the cell reads `enforced` it posts `attach/enforced` again, so a directory restored below
the cell's mode is raised.

The checks of the stores' writers are point-in-time: a grant, a role setting, a
subscription, a ClickHouse writer or object added after `serving` passes them, as does a
configuration file attach cannot read (`postgresql.conf`, `postgresql.auto.conf`, a
standby's own) or a role that runs code as the server's OS user. `loom doctor` runs the
tenancy-privilege and unmarked-session reads again on every run and warns on what it finds
(`cell_tenancy_privilege`, `cell_unchecked_writers`); the runbook has the operator confirm
the rest.

## What each cell runs

Everything a deployment runs, unchanged: its pools, migrations, workers and their
leases, health and readiness (a pod's readiness is its cell's), erasure and its census,
audit checkpoints, backups and restores. A cell's restore is a single deployment's
([backup and recovery](../operations/backup-and-recovery.md)), with the same limits:
what the backup holds (its keys, revocations, sessions, bots and SCIM rows) comes back
as it was. The ClickHouse backup must carry the marks of document sections
(`document_open_marks`, `document_marks`, `document_mark_events`) and the documents' links
(`document_links`, `document_link_targets`) with the documents: they are user state under
either authority, and a re-parse does not raise or rebuild them. A cell
adds one step after the store restore and before anything else that
page runs: `loom cell restore`, with the cell stopped, run where the operator runs
`loom cell place` and attach, with the router's operator credential, which no cell's
configuration holds (a CLI command declared org-free: it writes the cell's own rows),
writes back from the directory the rows a restore can take back, so `loom reconcile`'s
erasures and redactions pass the tenancy check, and a restore of both stores,
which `loom reconcile` refuses, still gets its cell's rows. It refuses while the
directory is unavailable, and writes:

- a tenancy row for every org the directory places in it;
- whichever of the `first` and mode rows is absent, from the directory, as a resumed
  prepare does; a present `first` row that differs from the directory's is refused, and
  one that matches is kept;
- once the tenancy rows are back, the directory's recorded mode over the mode row, only
  upward (`recording` to `enforced`), never down;
- once the directory row holds the cell's fingerprint (a later cell's registration or the
  first cell's attach writes it), its `loom.cell_self` from it (`current` and `next`);
  before that the directory holds none, and the restored `loom.cell_self` stays as the
  backup holds it (a missing `current` is written by a rerun of `loom cell prepare` once the
  cell starts, a lost `next` by `loom cell update --config` again).

A first cell restored to before its prepare, and not yet attached, serves nothing on the
shared host at its processes with `LOOM_CELL` set (one with it unset serves as a single
deployment, as before the rollout) until that rerun of `loom cell prepare`, which is the
step right after it starts.

A cell's readiness never waits for the directory, so an outage of it holds no cell's
rollout. A process that reads `recording` records a new org only while the directory answers
that its cell is `attaching` ([the heartbeat's keys](#the-heartbeats-keys)); while the
directory is unreadable or marks the cell `serving`, a new org answers 503 and the orgs the
cell holds keep serving. A restore to before the first attach's step 3 whose
`loom cell restore` was skipped therefore serves no org it does not hold; `loom doctor`
names such a cell, and `loom cell restore` raises its mode.

**The directory is a highly available store.** Its Postgres runs with a synchronous
standby and point-in-time recovery to its last commit, as a cell's does, so a failover
or a corruption loses nothing committed. Losing it entirely is an outage that fails
closed: every cell keeps serving the orgs it holds, routing continues from each router
replica's signed snapshot of its last cache (written to shared storage on every
directory change), and the placements, lookups of uncached orgs, `loom cell` commands
that read or write the directory and the recording cells' state reads answer 503 or
refuse until the directory is back, while `loom doctor`, with the router's read-only
scope, reports its directory checks as not run and, with `LOOM_CELL` set, exits
non-zero; rebuilding a lost directory from the cells is a design of its own.

Each cell keeps, in its own Postgres, a copy of its directory row's configuration
fingerprint (`loom.cell_self`), which its processes compare their configuration with and
attach and `loom cell update` write ([The cell's own row](#the-cells-own-row)).
`loom cell restore` rewrites its `loom.cell_self` from the directory; restored stores
carry the cell's deployment id, so a restore to a new endpoint needs only the new
address in the cell's configuration. Closing a cell or setting its `placements_max` is
one command,
`loom cell limit --cell <cell> [--closed | --open] [--placements-max (<n> | none)]`,
which writes the directory alone, with the router's operator credential and none of the
cell's stores, so it works while the cell is down; the router judges a placement from
the directory row. An explicit `--open` refuses while the cell is `attaching`, including
an already-open row and a combined quota edit. This behavior break preserves the closed,
zero-placement boundary used by state cleanup. Close and quota-only edits still work;
an attaching cell can complete attach while closed, then reopen once `serving`.

## Control mutation fencing

A cell controller holds the session-level attach lock on one direct, marked, UTF8
Postgres connection for its whole run. Every write to `loom.cell_self`, `loom.cell_first`
or `loom.tenancy_mode` checks that lock and its observed local state, then writes and
commits on that exact connection. Prepare passes its lock connection to its row writer;
attach commits mode on its lock connection. A lost connection ends the run. It cannot
reconnect and continue an earlier claim. Terminating the client does not prove its
server backend ended: another controller must actually acquire the attach lock before
it starts, and an unresponsive backend can keep that lock until it is positively ended.

The directory stores one opaque UUID, `cells.mutation_generation`, for each cell.
`POST /cells/v1/operator/cells/<cell>/claim` takes the directory advisory lock and cell
row lock, compares the full observed registration and exact current/next JSON pair,
generates a fresh UUID on the server, audits it and commits synchronously before
answering. Every execution generates another UUID, including a repeated HTTP request.
The caller never proposes a replacement UUID. Registration assigns a fresh default;
a registration rerun reads the existing value without resetting it. Removing and
registering the same name therefore cannot restore an earlier generation.

Before its first local acceptance write, prepare, attach or a recovery controller
claims the generation while holding its local lock. Every subsequent directory
mutation carries `expected`: cell, first-cell flag, host, deployment id, bucket, prefix,
probe/upstream addresses, exact current/next pair and the claimed generation. The claim
carries the same fields without a generation. The directory compares them under its
locks before any mutation or no-op success. Canonical JSON comparison distinguishes
`false`, `0` and `0.0`. A stale request cannot release a reservation after its local
backend dies and another controller claims and widens acceptance, even if the directory
pair later returns to its earlier values. A delayed claim can invalidate another
controller's work; it cannot let a dead local session write acceptance state.

A lost acknowledgement is an unknown outcome. Stop the attempt and rerun: obtain the
local lock, read current state and claim a fresh UUID before recomputing the action.
Do not copy a latest UUID onto an old action. A successful claim or control transaction
waits through synchronous COMMIT. A no-op transaction emits transactional WAL so it
also proves an observed earlier write durable. Acquisition, statements, COMMIT and
cleanup have explicit bounds; an interrupted or uncertain local transaction never
continues on another connection. No operation record, persistent census, phase or lease
is added. The UUID is coordination metadata and holds no memory content.

One ephemeral owner supervises the command's raw session and child work. Opening keeps
its 75-second bound and each local control transaction keeps its 60-second bound,
reserving cleanup time inside that bound. On failure it sends public connection close
before cancelling child work, so active statements and rollback cannot prevent bounded
cleanup. An unexpected transaction error propagates immediately; it never waits for
rollback on a session the owner will discard. Uncapped command work retains the existing
one-second session-exit allowance, which cannot extend an expired bounded phase. A
transport abort remains an unknown outcome, not proof that the server backend ended.
Mode-lock contention retries only after an acknowledged pre-COMMIT rollback and a check
that the same backend still holds ATTACH. A COMMIT, rollback or ownership-check failure
never becomes a busy retry. After attempting the mode update, the diagnostic stays
unknown until rollback plus ownership or COMMIT is acknowledged.

Placement, cell control and restore bind their cleanup owner synchronously inside the shared
Postgres connector, before deployment or codec initialization can wait. A closed owner
refuses initialization and closes a late session within its original deadline. Process
admission, participant attribution and retirement seals still apply. Callers without an
explicit owner retain connector cleanup until initialization finishes.

Directory control mutations supervise the complete callback transaction independently,
including acquisition and COMMIT. One 131-second bound includes public close, child
settlement and pool-context exit, with cleanup time reserved inside it. Both a failed
attempt and an acknowledged successful transaction close only their own acquired
connection before releasing the pool context. Unexpected errors never wait for rollback
on that discarded session. A late acquisition cannot start mutation work or obtain a
fresh cleanup allowance; acquisition without a known proxy remains an unknown outcome.
Ordinary live placement retains its separate transaction and connection handling.
Repeated interruption keeps the same close task and original end; a completed child
cancellation remains a terminal failure. Fallback abort errors cannot replace the first
operation or cleanup failure.

The shared directory pool opens physical sessions only for foreground acquisitions;
pool object creation does not establish connectivity. Healthy released sessions are
cached under the existing size cap, recycling and idle expiry. A later cold acquisition
opens a new session. On fixed JSON codec initialization failure, an uncancelled
acquisition awaits the driver's disconnect acknowledgment before locally aborting the
never-borrowed raw session and running driver cleanup. An interrupted acquisition starts
no new close allowance; an unacknowledged close records that closure is unknown. Native
interruptions return to the foreground consumer after driver cleanup, with no autonomous
opening or replenishment task.

The source census for acceptance and operator directory writes is checked by
`tests/unit/test_cell_control_census.py`, including dynamic cleanup tables, guarded
entry points and the named exceptions:

| Writer                                                                                  | Fence                                                                                                                                                                                                          |
| --------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `cell_prepare._write_rows`                                                              | Fresh claim, observed local rows, exact lock backend                                                                                                                                                           |
| `cell_attach_pg._mode_transaction`                                                      | Attach's claim, supervised mode try, recording/first/fingerprint comparison, exact lock backend                                                                                                                |
| `cell_restore` schema, tenancy, state and trigger repair                                | Fresh claim before repair, same lock backend, retained generation at restart and final acknowledgement                                                                                                         |
| `cell_control.backout`                                                                  | Fresh claim, fenced close and zero-placement read, observed local rows, exact lock backend                                                                                                                     |
| `cell_automation.provision`, `directory.set_administration`                             | Fresh claim, paired authority, two live bot proofs, fenced public metadata and operator audit                                                                                                                  |
| `cell_update_pg.write.change`                                                           | Fresh directory claim; owner's bounded transaction on the exact ATTACH backend, paired registration and exact observed local identity/pair before tenancy repair and acceptance write                          |
| `directory.attach_begin`, `attach_place`, `attach_enforced`, `attach_serving`, `remove` | Claimed generation, full registration and exact pair, including retries/no-ops                                                                                                                                 |
| `directory.update_addresses`                                                            | Claimed generation, full registration and exact pair under directory/row locks; commit-time address check, audit and synchronous WAL acknowledgement in one bounded transaction                                |
| `directory.update_configuration`, `_configuration_commit`                               | Claimed generation, full registration and exact pair under ordered org/directory/row locks; root-secret and reservation checks, placements, audit and acceptance commit in one bounded synchronous transaction |
| `directory.configuration_placements`                                                    | Claimed generation, full registration and exact pair under directory/row locks; root-secret and actual winner checks with audit and synchronous WAL acknowledgement in one bounded transaction                 |
| `directory.set_limit`, `rotate_credential`                                              | Read and compare the current generation/registration/pair; do not claim or rotate                                                                                                                              |
| `directory.register`                                                                    | Bootstrap default or immutable rerun lookup; never replaces existing acceptance or generation                                                                                                                  |
| `directory.place`                                                                       | Immutable placement only; keeps its org/cell locks and quota checks; never writes local acceptance                                                                                                             |

Ordinary read-only routes are exempt; `configuration_placements` is an audited,
WAL-fenced proof before local tenancy repair. Router migrations and an offline
directory restore are maintenance operations. Update acceptance writers use the
same claim and lock-session helpers; any additional acceptance writer must do so
as well. A directory mutation uses the common comparison before its no-op branch.
Direct privileged SQL is not an online control writer.
The [control upgrade and recovery procedure](../operations/cell-control.md) defines the
required fleet turnover and offline restore of generations. N-1 data-plane builds can
read and insert on the additive schema; old control clients and router handlers cannot
participate in this protocol.

## Restoring a cell

Stop every server, worker and CLI writer before restoring a cell's stores. Keep old
endpoints and restored copies stopped too. Run `loom router migrate` with the router's
configuration, and apply pending ClickHouse schema with `loom migrate` while the cell is
stopped. Then, with the restored cell's own configuration and the router operator
credential, run:

```bash
loom cell restore --cell <cell> --wait 300
```

The command verifies the recorded Postgres and ClickHouse deployment identities and epochs
against each other and the directory, checks the bucket name and prefix, and probes the
configured stores directly. A different address is allowed when the store identity matches.
It applies pending cell Postgres migrations on its marked operator session, then copies
every permanent directory placement back into `loom.tenancy`, repairs first/mode/own rows
and verifies the complete trigger set. A closed cell or a placement quota does not exclude
its existing orgs. The directory's placement count and limits stay unchanged. The command
holds the same operator lock as prepare, attach and place; another operation on that cell
must finish first.

Before Postgres migration, probes or metadata repair, restore reads the full operator
registration and claims a fresh control generation on that exact lock backend. It compares
the registration and exact fingerprint pair with the bounded restore descriptor and recorded
stores. A count-only traversal restart retains that claim; a fresh full operator read at
restart and final acknowledgement must match its registration, fingerprints and generation.
A delayed claim from an earlier controller can invalidate the attempt even while restore
holds its local lock. Restore refuses that change and requires a new attempt; it never
adopts another generation mid-run. A lost claim acknowledgement or local session also ends
the attempt.

The single `--wait` deadline includes connection setup, every repair phase and cleanup.
Restore's session owner follows the [control session rules](#control-mutation-fencing), and
a second signal does not extend the deadline. A failure before the claim request reports the
cell as not restored, because nothing before it changes cell metadata, and so does the
router's refusal of the claim itself. After the claim answers, a refusal the router answers,
a change restore finds between the router's answers, or a repair refusal a rerun meets again
reports that metadata may be partly restored. Any other failure after the claim request has
an unknown outcome: a lost connection, an expired deadline, a directory 503 from cell
control, or a claim whose own answer restore cannot verify. An interrupt at any point has an
unknown outcome too, as does a native exit. Restore prints the cause exactly as raised on
one line, then the outcome and its next step on a second line. After verifying the
ClickHouse authority, restore checks the first-cell write policy before probes or repair,
within the same deadline.

Each directory page uses the shared callback session owner with its own seven-statement
budget. The owner begins and commits one audited transaction, closes that proxy before pool
release and reserves cleanup inside the same deadline. A page locks its named cell row; it
does not take the directory-wide control lock.

Pages have fixed row and byte bounds and use the directory's `(cell, org)` index. A
placement added during the scan restarts it; a configuration change refuses the run. Close
an open cell for the restore with `loom cell limit --cell <cell> --closed`, so new
placements cannot restart the scan, and reopen it with `--open` after reconciliation; when
restore reported `resume_attach`, reopen it once attach reaches `serving`. An attaching
first cell that is not the directory's sole cell reports no `resume_attach`: attach refuses
while another row exists, so remove that row and resume attach before reopening. There is no
maximum number of orgs. Select a longer `--wait` for a larger cell, and for pending Postgres
migrations: they run within it. Every completed batch, including a no-op retry, acknowledges
new WAL before success. A failure or interrupted commit can leave completed batches in
place: repeat the same command while the cell stays stopped.

Mode rises from `recording` to `enforced` when either store record requires it. The
immutable first row must match the directory. After attach records fingerprints, the
directory's current and next values replace the restored own row exactly. Before that, the
own row stays as restored, including its absence. The command creates all org and tenancy
guards even with that approval absent; the cell remains gated. Its result names whether
prepare is still required. Complete reconciliation first, then start gated processes and
rerun prepare before serving if the own row is absent. A retained own fingerprint that
differs from the configured values is reported separately as
`configuration_recovery_required`; the own row stays unchanged. Restore a matching
configuration or follow the normal configuration update procedure before starting processes.
`prepare_required` describes an absent own row and is not a readiness claim.

The first cell can still hold orgs that attach has not placed yet, even after it records
`enforced`: attach records directory enforcement before completing the placement batches.
While it is `attaching` and the sole directory cell, restore preserves and reports those
tenancy rows and directs the operator to resume attach. A serving cell, a later cell, or a
cell with another registered cell refuses an unexpected local tenancy row. It neither
creates a placement from restored content nor deletes an extra row.

Run with the cell's own `LOOM_CELL` and `LOOM_CELL_ROUTER_TOKEN`, the command then reads the
router's org feed into the restored `loom.orgs`, so an org suspended or deleted since the
backup is refused from the first request (`org_rows_loaded` in its result); without them it
says so, and the sync worker loads the feed at start. When the restore rewound ClickHouse,
`loom reconcile` runs the ClickHouse delete again for every org whose deletion completed
after the restore point, at the next `org_delete` pass ([deleting an
org](#deleting-an-org)).

Run the ordinary
[restore reconciliation](../operations/backup-and-recovery.md#restoring-one-store) after
this command, before serving resumes. Cell metadata repair also works after both stores are
restored; reconciliation still refuses when both lost the evidence it needs. Restored
signing keys, revocations, sessions, bots and SCIM rows retain the existing backup
limitations. Activity checks can detect a running process or a recent worker pass; heartbeat
expiry cannot prove that every process is stopped.

## Operations

- `loom cell restore`, after any store restore and before `loom reconcile`, writes the
  cell's rows back from the directory ([restoring a cell](#restoring-a-cell)).
- `loom cell which --org <org>` names an org's cell (erasure, restore and support start
  there); for an org with no placement it names the first cell, which the lookup does
  not tell apart.
- `loom cell limit --cell <cell> --closed` closes a cell to new orgs, `--open` reopens
  a serving cell, and `--placements-max <n>` sets its placement quota (`--placements-max none`
  clears it). A cell past half of its [sign-in state
  limit](../operations/sso.md#sign-in-state-in-clickhouse-keeper) is limited by the steps
  for its kind of cell in [when a cell nears its
  budget](../operations/postgres.md#when-a-cell-nears-its-budget).
- `loom cell remove --cell <cell>` removes the directory row of an `attaching` cell
  with no placement. For both first and later cells, keep `LOOM_CELL=<cell>` and the
  registered store settings on the control client. Removal takes the direct marked
  ATTACH backend, verifies the paired deployment and registration, and claims a fresh
  directory generation before deleting the row. The first cell must also read `open`,
  enforcing the back-out order: stop or unset `LOOM_CELL` on the accepting processes,
  complete full-state cleanup, then remove the directory row
  ([troubleshooting](../operations/troubleshooting.md#a-process-with-loom_cell-unset-is-gated)).
  Removing the row first answers every new org 503; clearing the state first gates every
  accepting process with `LOOM_CELL` set. A first cell with a placement goes forward,
  never back. Removal leaves the stores' state rows intact; full-state cleanup must
  precede preparing those stores again.
- The router's operator credential is `lco_` and 128 lowercase hex (a router with no
  `LOOM_ROUTER_OPERATOR_SHA256` answers the operator API 503 with
  `NO_OPERATOR_CREDENTIAL`), which `loom cell credential new --operator` makes; the
  router keeps only its SHA-256. The operator API's refusals are not rate-limited: a
  per-address limit would let one stranger behind a shared ingress lock out every
  operator, and 512 bits are not guessed online. An operator command knows its outcome
  only when the connection never opened or the router itself answered, other than
  `BACKEND_UNAVAILABLE` (a COMMIT can land after its bound); after a timeout, a dropped
  connection or a gateway's page it says the change may have been made and what a retry
  shows. The operator credential is rotated by setting the new hash in
  `LOOM_ROUTER_OPERATOR_SHA256` and restarting the router; while its replicas roll, some
  still refuse the new credential with 401, and the operator runs the command again
  until every replica accepts it. The commands call the router at `--router`, else at
  `LOOM_CELL_ROUTER_URL`, at its root (a path there is refused, since the router
  forwards one to a cell), and send the operator credential only over https (http on
  loopback), so an in-network `http` router address serves a cell but not these
  commands.
- `loom cell credential new` makes a router credential offline and prints it with its
  SHA-256; `loom cell credential --cell <cell> --next <sha256>` records a new router
  credential's SHA-256 as the cell's `next` hash; like prepare, it takes the hash as an
  argument, in the same form. It uses the router's operator credential, writes only the
  directory and holds the directory lock; it is refused when any cell records that hash
  as current or next, and while a `next` is pending. The router accepts both on
  placement calls and state reads, every replica within `LOOM_ROUTER_DIRECTORY_CACHE_S`
  of `--next`, so the new credential goes into the pods only after that;
  `loom router migrate` runs before a router that reads the `next` hash, and a rotation
  starts once every router replica does. A router rolled back to a build that reads the
  current hash alone refuses a pod on the next one: roll back with no `next` pending
  (`--revert` first), and not between `--finish` and the old credential leaving the
  pods. Once the new credential is in the cell's pods and, while the first cell's mode
  is `recording`, its CLI configuration, `loom cell credential --cell <cell> --finish`
  makes `next` current and drops the old; it checks nothing it cannot see (the router
  does not know which credential a pod holds), and a cell finished too early fails
  closed: its placement calls and state reads answer 401, at the latest once the
  router's cache of the cell's hashes expires (`LOOM_ROUTER_DIRECTORY_CACHE_S`), until
  its pods hold the new credential, or the old hash is recorded again with `--next` and
  finished. `loom cell credential --cell <cell> --revert` drops a pending `next`, so a
  wrong or leaked one never has to be finished; `--finish` and `--revert` refuse with no
  `next` pending.
- A new cell's settings name `LOOM_CELL`, its public host (`LOOM_PUBLIC_BASE_URL`,
  `LOOM_OAUTH_ISSUER`, `LOOM_JWT_ISSUER`), its keys, its bucket prefix, its configured
  orgs, its identity provider OIDC client and SCIM token, and its router credential
  (`LOOM_CELL_ROUTER_URL`, `LOOM_CELL_ROUTER_TOKEN`, which its pods hold, and
  `LOOM_CELL_ROUTER_TIMEOUT_S`).
- **An org stays in its cell.** Moving an org between cells is a design of its own: it
  needs the org's writes fenced in every process of the cell, a copy of every store that
  counts nothing twice, and a verified removal.
- **A cell's data stays in its stores.** Moving it to other stores (another deployment
  id, bucket name or prefix), or adding a bucket to a cell prepared without one, is a
  design of its own: old and new processes would write to different stores during any
  rollout, so it needs the cell's writes fenced as an org move does.
- **A cell stays attached.** Retiring a cell is a design of its own: it needs proof,
  from the stores themselves, that every copy of its orgs' data is gone, before anything
  may answer that it is. Until then a cell that is down stays a cell: its orgs answer
  503, and its names, issuers, hosts and placements stay reserved.

## Failure modes

| Failure                                                                                                                                                                      | What happens                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| The directory is down                                                                                                                                                        | requests by host, by issuer and to the first cell are routed; new orgs and uncached lookups answer 503                                                                                                                                                                                                                                                                                                                               |
| The router's placement call fails                                                                                                                                            | the request answers 503 and nothing is written; orgs the cell holds are served                                                                                                                                                                                                                                                                                                                                                       |
| A cell's issuer places orgs in a flood                                                                                                                                       | from `enforced` on, its placement calls answer 503 with `Retry-After` past its rate, and its calls for new orgs answer 503 past its quota if one is set; other cells place as before                                                                                                                                                                                                                                                 |
| A SCIM token of another cell, or an application at the wrong cell's host                                                                                                     | the process does not boot, or `/scim/v2` answers 401 and writes nothing                                                                                                                                                                                                                                                                                                                                                              |
| A cell's Postgres or ClickHouse                                                                                                                                              | that cell fails as a single deployment does ([storage authority](storage-authority.md#failure)); other cells serve                                                                                                                                                                                                                                                                                                                   |
| A cell's own rows or tenancy mode are unreadable                                                                                                                             | with `LOOM_CELL` set a process keeps its last rows and mode within the stale bound, then is gated, a server process whose first read fails does not boot (gated and unready with Postgres migrations pending), and a workers child that never read them is gated; with it unset a server process keeps its verdict with no bound, and a failed first read fails its boot (gated until a read lands with Postgres migrations pending) |
| A `first` or mode row removed, or both beside a tenancy or own row                                                                                                           | the org triggers, where a cell has them, act as in `enforced` and every process is gated; `loom doctor` names it, a prepare rerun writes them back                                                                                                                                                                                                                                                                                   |
| No state, tenancy or own row on a cell the directory registers                                                                                                               | open; `loom doctor` names it; `loom cell restore` closes it after a restore, a prepare rerun after a stopped prepare                                                                                                                                                                                                                                                                                                                 |
| A cell's `first` value is not yet read                                                                                                                                       | every request but health probes and the probe route answers 503 (SCIM with `Retry-After`); the process is unready and runs no worker (a workers child, or a server process with Postgres migrations pending; any other server process fails its boot)                                                                                                                                                                                |
| A request for another cell's org                                                                                                                                             | 409 `WRONG_CELL` after verification, nothing written                                                                                                                                                                                                                                                                                                                                                                                 |
| A platform, `*`-org or principal-less call for an unheld org                                                                                                                 | on a first cell, 503 while the directory answers `attaching` or cannot be read before a `serving` answer; 409 `WRONG_CELL` once `serving` and on a later cell                                                                                                                                                                                                                                                                        |
| A pooler that strips the tenancy marker from a cell's sessions                                                                                                               | the `cell_marker` readiness check fails in `enforced` and `partial` and warns in `recording`; the heartbeat reports `marked` false and attach refuses the process                                                                                                                                                                                                                                                                    |
| A cell restored to an earlier time                                                                                                                                           | `loom cell restore` writes placed orgs' rows back before it starts                                                                                                                                                                                                                                                                                                                                                                   |
| A first cell restored to before its prepare, not yet attached                                                                                                                | at processes with `LOOM_CELL` set, every request but health probes and the probe route answers 503 until prepare reruns                                                                                                                                                                                                                                                                                                              |
| The directory lost                                                                                                                                                           | every cell serves the orgs it holds; placements and uncached lookups answer 503, directory commands refuse, until it is back                                                                                                                                                                                                                                                                                                         |
| A cell in `recording`, the directory unreadable                                                                                                                              | a new org answers 503; the orgs it holds keep serving                                                                                                                                                                                                                                                                                                                                                                                |
| A process stuck during first attach                                                                                                                                          | before step 3, attach refuses after `--wait` and the cell stays `recording`; after it, attach refuses, leaving the cell `enforced` and `attaching`, and a rerun resumes                                                                                                                                                                                                                                                              |
| A recording insert held open during first attach                                                                                                                             | the mode commit's tries wait behind its `FOR SHARE` lock within `--wait`; past it attach refuses and the cell stays `recording`; a rerun resumes                                                                                                                                                                                                                                                                                     |
| Attach stalls while it holds the mode table's lock                                                                                                                           | the client attempts bounded cleanup; if backend or lock release is unproved, stop and verify the exact holder before retrying                                                                                                                                                                                                                                                                                                        |
| A transaction open since before step 4's snapshot                                                                                                                            | attach refuses once `--wait` runs out (a prepared one at once), naming what it waited on, and leaves `enforced`                                                                                                                                                                                                                                                                                                                      |
| A CLI command with `LOOM_CELL` unset, started before attach's step 3                                                                                                         | it read the state while the first cell was `recording` and keeps writing ClickHouse after `serving`; the runbook sets `LOOM_CELL` on every CLI before attach, and `loom doctor --stray-orgs` names the orgs it left without a tenancy row                                                                                                                                                                                            |
| A CLI of a build before the state read                                                                                                                                       | it is not refused on an `enforced` cell; every CLI and CI image runs a build with the read before attach ([upgrades](../operations/upgrades.md#upgrade-procedure))                                                                                                                                                                                                                                                                   |
| An org found only in a log table of the first cell                                                                                                                           | never placed; once it is placed in another cell, its log rows here (`agent_events` identities among them) are outside its erasure there until they are removed by hand (the runbook's procedure); `loom doctor --stray-orgs` names it                                                                                                                                                                                                |
| An org longer than `cell.ORG_MAX_BYTES` written before the limit                                                                                                             | the first attach refuses in its scan, naming it, until the runbook's manual procedure removes it; one first found in step 4 is skipped and named                                                                                                                                                                                                                                                                                     |
| A writer, grant, role setting or subscription added after `serving`                                                                                                          | attach's checks ran once and pass it; `loom doctor` warns on the Postgres ones on every run                                                                                                                                                                                                                                                                                                                                          |
| `LOOM_SERVES_TRAFFIC=false` on a pod a load balancer routes to                                                                                                               | attach does not require its router answer; its new orgs answer 503                                                                                                                                                                                                                                                                                                                                                                   |
| A process that changes between attach's last check and the mode commit, or an HA manager that empties `synchronous_standby_names` between the checks around the durable read | not seen by attach: a window of seconds                                                                                                                                                                                                                                                                                                                                                                                              |
| A cell process with a longer `LOOM_INSTANCE_HEARTBEAT_SECONDS` or `LOOM_TENANCY_MODE_CACHE_S` than attach's                                                                  | it can fall outside attach's live window while live, or read `enforced` after the final checks' floor, which then refuses it and leaves the cell `enforced` and `attaching`; the runbook requires one value of each                                                                                                                                                                                                                  |
| A cell's workers child still on its cached `recording` after the mode commit                                                                                                 | it checks a connector owner for SCIM deactivation only, not provisioning, for up to one `LOOM_TENANCY_MODE_CACHE_S` while its reads land and up to `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS` while they fail; attach cannot see it, since the child writes no instance row                                                                                                                                                             |

## Rolling upgrades

The tenancy check, the placement call and the cell's state read, the CLI's org
declarations, `LOOM_CELL`, `loom cell prepare`, `scim.refuses_subject`, the email a
grant stores, `loom.cell_self`, the request gate and readiness check of a process's
fingerprint against its own row, the refusal of another cell's SCIM token, the SCIM
requirement, and the heartbeat's mode, fingerprint and `LOOM_CELL` ship in one
release. The gate on a process with `LOOM_CELL` unset, the session marker and the org
triggers ship together in one release; a first cell's prepare admits a process of the
release before it, which serves while the cell is `recording`, and `loom cell attach`,
which ships in a release after it and reads its own heartbeat key, refuses until every
live process runs that release, so the one supported rollback from an attached cell
lands on a build that sends the marker. The org triggers' migration is additive, and
the triggers do nothing on a deployment never prepared (no state rows, the `first`
row's rule). With `LOOM_CELL` unset a process reads only the mode and `first` rows and
whether a tenancy or own row exists, and only under the Postgres authority, where a
deployment never prepared has none (the tables are created empty), so builds N-1 and N
serve side by side unchanged. The router routes by host, issuer and the first cell,
never by a cell's ops, so a cell's release does not wait on the router's, but for the one
the next paragraph names. A later cell's attach is judged by the router: a replica of a
build before it refuses each attach call for a later cell (409) and writes nothing, so
attach a later cell only once every `loom router serve` replica runs the release that
attaches it; a refused attach is rerun then and resumes by the directory row. The release
that places created orgs on later cells waits on the routers' too: a router of the build
before answers 400 to a create carrying `any_cell`, so every router replica runs it before
any first cell's processes do ([upgrades](../operations/upgrades.md#upgrade-procedure)).
Every later cell runs it before the first cell too: a later cell of the build before
refuses `org.update(remove_org_admin)` as not the first cell, while the first cell of this
release sends that change to the org's own cell, so no cell could revoke an org admin of a
created org placed there until that cell runs the release.

The keys beside a heartbeat's fingerprint ([the heartbeat's keys](#the-heartbeats-keys)) are
the attach release's own heartbeat keys: a build before them reads only a fingerprint's
version and fields, so it takes a newer build's heartbeat as it is, and attach refuses a
process that reports none. That release waits on the routers': every router replica runs it
before any cell's processes do, since a prepared first cell asks the state route from its
first cell-state read until it reads `serving`, and only a router of that release answers it
from its cache ([upgrades](../operations/upgrades.md#upgrade-procedure)).

## Invariants

- An org is served by exactly one cell, the one its placement names, and its placement
  is never deleted or changed.
- A process with `LOOM_CELL` set answers nothing but its health probes and the probe
  route, and runs no worker, unless its configuration matches a value of its cell's own
  row, which the directory's overlap refusals have checked; a process with `LOOM_CELL`
  unset on a cell whose state rows count as `enforced` or are in a `partial` state (the
  `first` row's rule) answers nothing but its health probes and the probe route and runs
  no worker.
- No bearer-token issuer, host, OIDC client, org pattern or bucket prefix is accepted by
  two cells, and no deployment id or router credential is held by two.
- Every security path fails closed, with four exceptions. First, a server process with
  `LOOM_CELL` unset keeps its verdict through failed reads of the state rows with no
  stale bound: open in `open` and `recording`, as a single deployment's partial outage
  is, and gated in every other state; a failed first read fails its boot, or with
  Postgres migrations pending leaves it gated until a read lands. Second, a registered
  cell with no state, tenancy or own row (its Postgres restored to before its prepare,
  or a prepare stopped before its row write), which is open until `loom cell restore`
  (after a restore) or a prepare rerun (after a stopped prepare) and named by
  `loom doctor` meanwhile: an unread row, mode or `first` value refuses; with the
  directory unreachable, placements, uncached lookups, the `loom cell` commands that
  read or write it and the recording cells' state reads refuse while each cell keeps
  serving the orgs it holds. Third, a migrating boot that cannot create or enable an org
  trigger or the `loom.tenancy` guard on a table, or set `loom.cell_first`'s triggers back
  to always (its lock not taken in three tries of 100 ms, or a table the role cannot alter),
  logs it and serves, leaving that table unguarded until a later boot succeeds: the triggers
  are a backstop only against writers that send no marker, refusing the boot would take a
  cell down for a backstop, and attach refuses a missing trigger. Fourth, an org-free
  revocation command that cannot give access back (a plain `loom revoke-token`, not one that
  narrows or lapses, a SQL user's revocation, `loom signing-key retire`, `loom bot disable`,
  `loom sso unlink`) with `LOOM_CELL` set whose read of the cell's `first` row fails for a
  Postgres that does not answer runs and prints that the cell was not checked, since a
  revocation must work through an outage; any other failed read, a missing grant among them,
  refuses. The API's revocations (`/v1/admin/bots.disable`, `/v1/admin/sso.unlink`) are not
  exempt: no request is served through a Postgres outage on a cell longer than
  `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS`, since every one but the health probes answers 503
  once the cell's rows are older than that (`cell.gate_reason`, which bearer verification
  also reads). Until then they check the org's cell as every admin route does: an org this
  process has seen held passes, one it knows is placed in another cell answers 409
  `WRONG_CELL`, and any other answers 503.

## Source entry points

- `server/core/cell_probe.py`: the probe route and the probe listener, which every web
  process accepts on and the workers child never opens;
- `server/core/cell.py`: the cell's own state (`loom.cell_first`, `loom.tenancy_mode`,
  `loom.cell_self`), the deployment's state rule (`state`, over the rows `refresh`
  reads, whether `loom.tenancy` holds a row among them), its fingerprint and
  `gate_reason`, the gate on processes with `LOOM_CELL` set or unset, which the request
  middleware (`server/transport/model_maintenance.py`), `verify_token`, readiness, the
  workers' lease and the heartbeat read; `server/boot.py`'s `start_cell_gate` is a
  server process's boot read;
- `server/core/org_registry.py`: the org registry's map, its load and refresh inside the
  cell-state read, the acknowledgement in `loom.cell_readers` after it, and `lookup`, which
  `tenancy.ensure_held` calls;
- `server/core/cell_triggers.py`: the org triggers' marker, `ensure` (a migrating boot's
  creation and repair of the triggers and the `loom.tenancy` guard) and `missing` (what
  `loom doctor` names), with their functions in
  `schemas/pg_migrations/011_tenancy_triggers.sql` and `012_tenancy_guard.sql`;
  `server/cli/doctor_cell.py`: `loom doctor`'s cell checks;
- `server/cli/cell_attach.py`: `loom cell attach`; `server/cli/cell_attach_pg.py`: its
  Postgres reads and writes (the session checks, the attach lock, the tenancy-privilege
  and unmarked-session checks doctor shares, the trigger pass, the mode commit, the
  durable read, step 4's wait); `server/cli/cell_attach_beats.py`: its judgment of the
  heartbeats and the rescan's watch;
- `server/cli/cell_scan.py`: the first attach's org scan: the tables of both stores with
  an `org` column, judged by engine and against erasure's classification, every host of a
  cluster listing the same, and the distinct orgs of each table outside `LOG_TABLES`;
  `server/cli/cell_writers.py`: the ClickHouse writer check (the users, user directories,
  objects and replicas outside the operator's allow lists);
  `server/core/cell_ch.py`: what both share (the cluster's hosts, the per-host reads);
- `schemas/pg_migrations/008_cells.sql`, `schemas/pg_migrations/009_cell_probe.sql` and
  `schemas/migrations/094_cell_heartbeats.sql`: the cell's tables;
- `server/auth/tenancy.py` (`ensure_held`): the tenancy check and the placement call,
  run after `check_acted_for` (`acted_for_and_held`, the gate's order) by the op gate
  (`server/transport/gates.py`), MCP's checks of a call in the token's own org and of a
  search's fan-out, `check_authorized`, `admit_org` and the task watch; alone only by the
  callers with no verified principal (the sign-ups, the agent claim, JIT sign-in, the
  CLI) and by `authz._check_restricted`, which runs after the gate's acted-for check;
  `server/transport/tenancy_gate.py` checks the token's own org on the routes outside the
  registry that act in it, and `tests/unit/test_cell_tenancy.py` holds the census of
  every route and fails if a transport calls `ensure_held` itself;
- `server/router/app.py` (`loom router serve`): the placement API, the first cell's state
  read (which `server/core/cell_router.py` makes on a first cell), routing by rules 1 to 4
  (`server/router/routing.py`, which decides, and the forward) and by org host
  (`server/router/org_hosts.py`, the placement set), the org lookup with its
  cache of placed orgs (which `loom login --org`, `loom.credentials.org_server`, asks),
  their rate limits (`server/router/limits.py`) and the checks a placement passes; its
  operator API, with the first cell's attach routes, which `loom cell limit`,
  `loom cell credential` and `loom cell remove` (`server/cli/cell.py`, with
  `loom cell which`) call with the router's operator credential
  (`LOOM_ROUTER_OPERATOR_TOKEN`; the router keeps only `LOOM_ROUTER_OPERATOR_SHA256`);
  `server/router/directory.py` and `schemas/router_migrations/`: the directory, in the
  router's own Postgres database (`LOOM_ROUTER_PG_DSN`, `loom router migrate`).

The rest of the cell code is added by the pull requests that implement this page. It
builds on:

- `server/auth/jwt.py` (`verify_token`, `AuthUnavailable`): where the fingerprint gate
  runs first;
- `server/auth/scim.py` (`tokens`) and `server/auth/scim_routes.py`
  (`scim_settings_problem`, `_authorized`): the SCIM token parser and checks;
- `server/core/instances.py`: the heartbeat that reports mode, fingerprint, `LOOM_CELL` and
  the keys beside the fingerprint;
- `server/workers/leader.py`: the lease a gated process stands aside from;
- `server/core/pg.py` (`same_deployment`): the deployment id both stores carry;
- `server/transport/gates.py` (`resolve_org`, `authorize`): where the tenancy check
  runs;
- `server/cli/_ch.py` (`run_connected`, `connect_checked`, `connect_declared`): the
  CLI's org declarations, which `tests/unit/test_cell_cli_orgs.py` requires of every
  connect;
- `server/auth/authz.py` (`check_acted_for`, `_check_creator`) and
  `server/auth/oauth.py` (`_refresh_session`): the SCIM checks on acting and refreshing;
- `server/identity/app/scim_groups.py` (`_caller`): the second SCIM route.

## Rejected

- **A control plane shared by the cells** (one set of keys, grants and workers, the data
  split by org): a security check, a worker lease, an erasure, a policy generation and
  the audit chain would each span stores, and each split needs a protocol of its own.
- **Placing an org at its first request, before verification**: anyone could choose an
  org's cell, and a token minted in one cell could address an org placed in another.
- **A list of the paths that create an org, each placing it**: orgs come into being by
  more paths than a list keeps up with (gateway and federated tokens, bots, imports);
  the verified check is the one place every request passes.
- **Redirecting a flow from one cell to another midway**: a flow's client, codes and
  refresh tokens live in the cell that started it.
- **The router holding the identity provider's users for every cell**: each email's
  reach into each cell, a version that survives the directory's loss, pushes and pulls
  would each be a protocol of its own, where the identity provider already deprovisions
  every application a person is assigned to.
- **Every replica reaching every cell's stores**: a pool per replica per cell, the cost
  [A database per tenant](storage-authority.md#a-database-per-tenant) rejects.
- **Routing by namespace within an org**: an org-wide operation (its erasure, ids
  resolved across namespaces, sharing) would span cells; a large org gets a cell of its
  own.

## Tests

An integration test with two cells and a router in CI's Postgres job:

- a verified request for a new org at each cell places it once under concurrent
  requests, and the other cell answers `WRONG_CELL`; a gateway-minted org, an end-user
  issuer's `prefix*` org and a bot's org are placed the same way after `enforced`, and a
  platform principal's request for an unheld org places nothing;
- every route, the batch entries of MCP and every CLI command included, refuses another
  cell's org and writes nothing in its Postgres or ClickHouse (the route, op-field and
  CLI censuses cover the rest);
- the first attach places every org with a row in any table, an org first seen during the
  attach is placed in step 4, and so is one a direct Postgres insert wrote between step 2's
  scan and `enforced`, a ClickHouse row an older CLI wrote then and a bucket object
  catalogued then; a process past `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS` of failed reads of
  its own rows or mode is gated and serves again once a read lands; a pod with `LOOM_CELL`
  unset is unready, naming the setting, answers 503 to a bearer request, passes its health
  probe, answers the probe route and runs no worker on an attached cell and on a prepared
  later cell, keeps serving on a first cell in `recording`, and keeps the last mode it read
  through a failed read, `recording` included; a CLI command declaring an org with it unset
  is refused on an `enforced` or `partial` cell, an org-free one (a token revocation) runs,
  also with Postgres down on a deployment never prepared, and a `loom cell` store command
  refuses; `loom cell limit --closed` succeeds with the cell's Postgres down; after
  `loom cell credential --cell <cell> --next` both credentials place and read state,
  `--finish` refuses the old credential, for a cell finished before its pods hold the new
  one the router refuses its calls with 401, its request answers 503 writing nothing, and it
  recovers by recording the old hash again, `--revert` drops a pending `next`, which is then
  refused, and the old credential keeps placing, and a second `--next` while one is pending
  and a hash another cell records as current or next are refused; `loom cell limit` and
  `loom cell credential --next`, `--finish` and `--revert` refuse while the directory is
  unavailable; concurrent placements at one under `placements_max` across two router
  replicas write one; a CLI command declaring an org with `LOOM_CELL_ROUTER_TOKEN` set
  refuses, naming it, on a first cell once it is `enforced` (`attaching` included) and on a
  later cell, and on a first cell in `recording` runs and records the org; attach with
  `placements_max` below the orgs the first cell holds places them all; a first cell with
  `--closed` and `placements_max` set before step 2 attaches, and an org a request records
  between step 2 and `enforced` is placed by step 4 with no 503; after step 3's write of the
  cell's mode, a process whose cache still reads `recording` sends a new org's request to
  the placement call, which a closed cell answers 503; a CLI command whose insert finds
  `enforced` refuses, naming the org, and makes no placement call; a refusal after step 3's
  write leaves the cell `enforced` and `attaching`, where a new org is placed through the
  gate; each ordering of attach's write of the mode with a recording insert holds as stated
  above (running, starting during the write, a stream of overlapping inserts each shorter
  than a try, with attach setting `enforced` within a try or two, held across several tries,
  held past `--wait` (attach refuses, the cell still `recording`), a stalled attach, a
  commit cut off by its timeout, and a commit whose connection is lost while it waits for
  the standby, which the durable read decides); a `REPEATABLE READ` transaction whose first
  statement ran before `enforced` committed, on attach's role or a second role, holds step 4
  until it ends and its write of an unheld org is then placed, one whose first statement ran
  after is refused by the trigger, a transaction that starts after attach takes the lock but
  before its commit is visible holds step 4, a transaction opened in `recording` that
  outlives one run's `--wait` holds the rerun's step 4 after a refusal, an autovacuum worker
  on a loom table does not hold step 4 and a background worker with a transaction open since
  `recording` does, a prepared transaction (after a restart with `max_prepared_transactions`
  raised during the wait) makes step 4 refuse at once, naming it, with the mode still
  `enforced` and a rerun refused until it is resolved and the setting is back to 0, a write
  transaction open in a second database on the same server holds step 4 and is named, a long
  read on the synchronous standby, or on a second standby, with `hot_standby_feedback` on
  does not hold it, nor does a base backup running across it, a write held open on a
  `replication=database` connection holds step 4, and so does a `REPEATABLE READ`
  transaction on one, opened in `recording` and writing nothing before `enforced`, a long
  logical dump (a `REPEATABLE READ` read-only transaction) on the cell's database past
  `--wait` makes step 4 refuse, naming it, with the cell left `enforced`, and the first
  cell's attach without `pg_read_all_stats` or with `max_prepared_transactions` above 0
  refuses before step 1 with the mode still `recording`; a missing or disabled org trigger
  is refused by attach and named by `loom doctor`, a write for an unheld org on an
  `enforced` cell whose mode row was deleted is refused and the state named by
  `loom doctor`; on that cell a pod with `LOOM_CELL` unset is unready and runs no worker,
  and a CLI command declaring an org with it unset is refused, as a pod is; updating,
  deleting or truncating the `first` row on an `enforced` cell is refused, also under
  `session_replication_role = replica`, and a missing or disabled `first`-row trigger is
  refused by attach and named by `loom doctor`; a running process with `LOOM_CELL` set on a
  cell whose mode row is removed answers 503 to a bearer request and runs no worker pass,
  and serves again after a rerun of `loom cell prepare` writes the row back while it runs; a
  cell the directory registers with no state, tenancy or own row is named by `loom doctor`,
  its processes with `LOOM_CELL` set stay unready, a process with it unset serves as a
  single deployment, and `loom cell restore` writes both rows back, an attached cell then
  serving again and an unattached one after a prepare rerun; a cell with both rows absent
  beside a tenancy row, and one beside only its own row, has the function refuse an unheld
  org (a boot creates no trigger there), every process gated and `loom doctor` naming it,
  and a prepare rerun writes the rows back; a Postgres-only restore of an attached first
  cell to before its prepare is named by `loom doctor` and closed by `loom cell restore`; a
  prepare rerun during a pending `loom cell update` on an attached cell, with processes on
  both values and `loom.cell_self` lost, writes both values back and keeps both sets of
  processes serving, and one before attach refuses the two configurations; a prepare rerun
  on an attached cell whose `current` is missing and whose pods' configuration differs from
  the directory row refuses, and one before attach whose heartbeats report another bucket
  prefix refuses; a prepare rerun given a credential hash that is neither the row's
  `current` nor its `next` is refused; a prepare rerun on a later cell whose prefix holds
  data writes a removed mode row back; a cell with a mode row and no `first` row has the
  function refuse an unheld org (a boot creates no trigger there), every process gated and
  `loom doctor` naming it, and a prepare rerun writes the row back; a later cell whose mode
  row is set to `recording` records nothing, its trigger refuses an unheld org, a process
  with `LOOM_CELL` set there serves as in `enforced`, a pod with `LOOM_CELL` unset there is
  unready and runs no worker, `loom cell prepare` names the row, a CLI command declaring an
  org with `LOOM_CELL_ROUTER_TOKEN` set refuses, naming it, and the router refuses its state
  read; a build N-1 process's `memory.set` and delivery pass on a never-prepared deployment
  after N's migration succeed and write no tenancy row, and on the first cell in `recording`
  a boot creates no org trigger, and one created by hand reads the state and looks nothing
  up, a write under `session_replication_role = replica` for an unheld org is skipped
  (origin triggers), an `INSERT ... ON CONFLICT DO UPDATE` that inserts a row for an unheld
  org is refused and one that hits an existing row of it is not, a marked session's every
  write passes, and the triggers on an `enforced` cell cover every table erasure classifies
  with an `org` column but the exclusions; and an org-keyed write while attach holds
  the mode table's lock returns at once, with new-org requests answering within their
  deadline and mode-cache reads returning at once throughout; a refusal at step 3's lock
  leaves the cell `recording` with its directory row `enforced`, and the rerun runs step 2
  again; a `LOOM_CELL_ROUTER_TOKEN` not of the `lcr_` form is refused at boot and named by
  `loom doctor`; `loom cell credential new` prints a credential of that form and its
  SHA-256, with the directory and the stores unreachable; prepare and `--next` refuse an
  argument that is not 64 lowercase hex characters, the credential and its bare
  128-character secret included, storing nothing; orgs a first cell records in `recording`
  with no data are listed by `loom doctor`; a placement flood with no quota set is held to
  the rate limit at each router replica, `loom doctor` names the cell as one with no quota,
  and a call refused past it at one replica answers 503 with a `Retry-After` of at most 60
  s, after which its retry at that replica, with no other call of the cell admitted between,
  is admitted; a cell's first prepare, with no directory row yet, passes the deployment-id
  check; a pod or CLI that lost `LOOM_PG_DSN` or `LOOM_STORAGE_AUTHORITY` on a cell is
  refused by the authority check; the first cell's existing tokens, refresh tokens and OAuth
  clients keep working through the cutover, a logout through the shared host revokes its
  refresh token;
- attach refuses a shared issuer, root secret, Keeper path, nested bucket prefix or
  configured org, a second cell that holds data, and a second attach while one runs;
- an OIDC sign-in, an MCP client's authorization and a device flow for an org in the
  second cell complete at that cell's host after a lookup; `loom login --org` keeps its
  host on `NO_CELL` and on a deployment with no router, retries after a 429's
  `Retry-After` until `--wait` is spent and then refuses as a rate refusal, and, while
  the directory is down, starts its flow at the cell host of an org the router has
  cached and refuses, starting no flow, for one it has not;
- with SCIM on, a person the identity provider never assigned to a cell cannot sign in,
  refresh, be acted for or use a gateway token there, a deactivation pushed to a cell's
  application ends the person there, a platform-admin bot still reaches a cell whose
  SCIM deactivated everyone, and attach refuses a cell with unprovisioned live subjects
  or sharing another's OIDC client;
- an attach stopped after step 3's commit landed, before the durable read, says the commit's
  outcome is unknown, and its rerun resumes by the mode it reads; one refused after the
  durable read resumes from it, the mode still `enforced`; a resumed first attach finds its
  configured orgs placed in this cell and carries on;
- a cell restored to before the first attach's `enforced` gets its mode back from
  `loom cell restore`; one whose `loom cell restore` was skipped answers 503 for an org
  it does not hold, another cell's org included, writes no tenancy row for it, and is
  named by `loom doctor`; a directory outage during the `LOOM_CELL` rollout and between
  prepare and attach leaves the first cell serving the orgs it holds, a new org
  answering 503 at every process with `LOOM_CELL` set; the state read is accepted from a
  first cell that is `attaching` before attach's step 2, and only with the named cell's
  own credential, and a refused or late answer counts as unreadable;
- a grant refreshed at N that was written at N-1 is checked against the person's row, a
  refresh while SCIM is unreadable answers 503 and keeps the session, and a process with
  `LOOM_CELL` set before `loom cell prepare` stays unready;
- a token delegated during the first attach by a person never provisioned is refused
  after `enforced`; a gateway acting for a bot is served and for a bare handle refused;
- with the directory unavailable, every cell serves the orgs it holds, placements answer
  503, and `loom doctor` on a cell reports its directory checks as not run and exits
  non-zero;
- `LOOM_CELL` rolls out after `loom cell prepare` with every pod ready, before attach;
- preparing an empty cell before the shared host's deployment is refused, and a cell
  restored from another cell's snapshot is refused at prepare;
- a prepare killed between the directory write and the cell write, with `LOOM_CELL`
  rolled out, is rerun through `probe_url` against gated processes; a prepare rerun
  before attach whose heartbeats match neither the present `current` nor `next` refuses;
  an attached prepare rerun with only `next` lost writes it back, and one whose present
  `current` differs from the directory overwrites it; a prepare rerun alone after a
  Postgres-only restore of an attached first cell to before its prepare leaves
  `loom doctor` naming the missing tenancy rows, and a pod with `LOOM_CELL` unset serves
  every org there until the rerun and is gated after it, while with `LOOM_CELL` set an
  org gets its tenancy row back through the placement call; a prepare rerun against
  `LOOM_CELL`-unset pods in a `partial` state reaches their probe route and writes the
  missing row back; prepare refuses a later cell's `probe_url` that reports an id other
  than its stores', attach refuses a cell whose host reports an id other than its
  `probe_url`'s, and prepare refuses a probe address argument for the first cell, and
  the router probes only `LOOM_ROUTER_UPSTREAM_PROBE_URL`; a later cell's first prepare
  succeeds; `loom cell update --probe-url` refuses an address that reports another
  deployment id or fails the nonce echo, and refuses the first cell; `loom cell update`
  moves the first cell's probe and upstream addresses only once every router replica
  runs them, after their probe and the upstream's id check, and a prepare rerun through
  a replica still on the old values (or the new, before the move) is refused, naming the
  row's address; `probe_url` with userinfo or another scheme is refused; the main port
  answers only the in-memory id, with any Host, reading no store; the router probes an
  https `probe_url` whose certificate a CA in its `SSL_CERT_FILE` signs; the probe
  listener answers 429 past its rate; and a prepare given a copy of the first cell's
  stores is refused by the nonce;
- the default first cell (`LOOM_JWT_ISSUER=loom`, an empty `LOOM_OAUTH_ISSUER`)
  attaches; a cell redeployed with the shared host as its public URL becomes unready;
- a placement inserted at a cell's quota whose call timed out is retried and answers its
  winner, and the cell writes the tenancy row; the same on a cell closed meanwhile, and
  for a `loom cell place` rerun;
- an attach that dies between its directory write and its `loom.cell_self` write resumes
  to `serving`, and its issuers stay reserved meanwhile; a `loom cell place` for an org
  another cell holds writes no row, and one for an org the directory does not place is
  refused, writing no row, for a closed cell, past `placements_max`, for a later cell
  still `attaching`, for a first cell before the directory records `enforced`, with a
  configuration whose fingerprint matches neither value of the cell's row, and while the
  directory is unavailable, and is neither refused once the cell's rate is spent nor
  counted toward it (the cell's own placement calls are still admitted after a run of
  operator places); one for an org the directory places in this cell writes its tenancy
  row on a closed or full cell; `loom bot create` for a new org on a first cell in
  `recording` records the org while the directory answers `attaching` and is refused
  while it answers `serving` or cannot be read;
- an OAuth issuer host that differs from the cell's public host is refused at prepare,
  and the shared host routes before any cell is attached; a `loom cell place` with no
  other writes keeps the org in its cell;
- a first cell restored to between attach steps 1 and 3 after it is `serving` becomes
  ready in `enforced` once `loom cell restore` has run;
- a cell restored to before a `loom cell update --finish` serves again once
  `loom cell restore` has rewritten its own row, a cell whose two stores are both
  restored gets its rows back from `loom cell restore` alone, and a prepared, unattached
  cell keeps its restored own row;
- a first cell restored to before its prepare gets its rows back, answers 503 on the
  shared host at processes with `LOOM_CELL` set until `loom cell prepare` is rerun, and
  then serves; SCIM on a deployment with `LOOM_CELL` unset works as before at N, through
  prepare, the `LOOM_CELL` rollout and attach;
- a later cell attaches beside the serving first cell
  (`tests/unit/test_cell_attach_later.py`, `tests/unit/test_router_attach.py`,
  `tests/integration/test_cell_update_directory.py`): its configured orgs are placed with
  their directory rows, past a closed mark and quota, and their tenancy rows after the
  placements; a configured org another cell holds, or another spelling of one, refuses the
  batch and writes nothing; a batch naming an org its pair does not reserve is refused; its
  batch runs beside a live placement and a configuration update with no deadlock; once
  serving, its `loom cell update` passes and a create of its JIT org answers 409
  `ORG_EXISTS`;
- the first cell's SCIM keeps answering its unnamed token through the cutover, a later cell
  refuses an unnamed token, no cell accepts another cell's token, `lsc_b_…` and a malformed
  `lsc_` token are refused in the first cell; a token of cell `a-b` is refused in cell `a`,
  and a cell name with `_` is refused;
- a later cell with `oidc_jit_org` set boots and restarts its pods while it is prepared, JIT
  for that org answering 503; a first cell's self-signup into an org no request has
  recorded, between prepare and attach, records it and signs up; a later cell with indexed
  repositories writes no code row while it is prepared; a first cell in `recording` keeps
  its worker passes for an org no request has touched since the rollout; an update of the
  first cell between prepare and attach that changes the code org has that org placed by
  attach, and after `--finish` it indexes; an update after attach refuses a changed
  configured org another cell holds, naming it, and, for an org the directory does not place
  yet, is refused for a closed cell and past `placements_max`; an update changing a
  configured org of a later cell is refused; `--revert` keeps a configured org the update
  placed; prepare refuses a router credential another cell records; a placement call that
  names another cell with a valid credential of this one places nothing in the other;
- a prepared, unattached cell's placement call for an org the directory does not place
  answers 503, one for an org it places answers the winner even with the old credential
  still cached after `loom cell credential --finish` or a fingerprint matching neither
  value, a winner of this cell's name under another deployment id answers 503 and writes
  no tenancy row, and a process whose configuration differs from its cell's row places
  nothing;
- `loom cell update --config` and `--finish` freshly qualify a SCIM-on target before
  any generation claim or acceptance write and recheck after local durability and
  participant turnover; without explicit `--revoke-unprovisioned`, an unqualified
  live subject refuses with no cutoff write; reverting a SCIM-on pending
  value to SCIM-off current remains supported; a process configured with another
  cell's issuer answers 503 to every bearer request, through the router or directly;
- during a `loom cell update`, processes on the old and the new configuration both
  serve, `--finish` releases a narrowed issuer only after no process accepts it, an
  update that dies after its directory write keeps the widened issuer reserved, and
  builds N and N+1 with one configuration match the same row;
- rotating a SCIM token changes no fingerprint; a process refuses to boot with another
  cell's SCIM token, an identity provider pointed at the wrong cell's host gets 401 and
  writes nothing, and a cell rolled back to N still gates on its own row and refuses
  another cell's SCIM token; a placement flood from one cell's issuer is refused past
  its quota;
- a gateway acting for the personal service account of a person never provisioned is
  refused, and a cell that starts accepting another cell's issuer takes no placements;
- a process matching neither value of its row answers 503 to sign-in, refresh, the OAuth
  token and device endpoints, the sign-in callback and signup, and its probe route still
  echoes prepare's nonce; `--revert` requires permanent retirement of every captured
  participant, including ones already on current;
  `update --config` refuses while a different `next` is pending, and an update that died
  before its `loom.cell_self` write resumes forward; prepare refuses while a pre-N
  process is live; a configuration change while `attaching` goes through
  `loom cell update` and the resumed attach reserves both values; a process whose
  configured stores differ from its cell's row answers 503 and stands aside from the
  workers, so a gated newer build beside an ungated older one leaves the workers running
  and erasing; `loom cell update` refuses a change to the deployment id, the bucket name
  or the prefix, adding a bucket included; a gated process in `on` mode runs no worker
  pass; preparing a clone with the first cell's bucket name and prefix is refused, on
  its endpoint or any other; a later cell whose prefix holds another deployment's
  objects is refused at prepare; two concurrent prepares of nested prefixes do not both
  pass; two cells without a bucket both prepare; prepare refuses a later cell whose
  process carries another cell's `LOOM_CELL`, and a process whose `first` row names
  another cell answers 503 and runs no worker; a flood on the main port's id route does
  not stall attach; and a cell restored onto a new Postgres, ClickHouse or bucket
  endpoint serves once its configuration names it; a bearer request on the shared host
  is served before prepare, between prepare and attach, and during attach;
- the chart renders no probe listener by default, and with it on renders the probe
  Service and changes no NetworkPolicy, so with the chart's policy on no rule of its own
  admits the probe port; prepare names the router's `PROBE_UNREACHABLE` and `PROBE_BUSY`
  once `--wait` runs out; a flood on the main port leaves the probe listener's rate
  untouched;
- a later cell started from the first cell's environment, with its bucket and prefix,
  runs gated from its first boot and deletes no original; prepare refuses a later cell
  while a live process lacks `LOOM_CELL`;
- `loom cell limit --closed` makes the cell's placement calls answer 503 while it keeps
  serving the orgs it holds, `--open` restores them, and `--placements-max` takes effect
  at the next placement call;
- a Postgres restore of an `enforced` cell to before an org's placement, with that org
  erased after the point, reconciles to exit 0 after `loom cell restore` and then serves
  the org;
- a cell restored from before an org's placement serves it once ready, an erasure leaves
  the org's placement, and with the directory lost every cell serves the orgs it holds.

### Capacity observations

`GET /v1/health?include=capacity` reports placement evidence, a labelled storage model and
successful memory write requests per second. A verified, unscoped platform-admin token is
required even when ordinary authentication is disabled. Detailed responses use
`Cache-Control: no-store`. Ordinary liveness and readiness probes do not perform these
observations.

The storage model uses approximate historical baselines of 13.6 decimal KB per ClickHouse
key and 6.8 decimal KB per Postgres key. They come from [Memory at
scale](../benchmarks/results.md#memory-at-scale), which says how to reproduce them. The
measured vector dimensions and revision shape matter: other vector tables, history, objects,
replicas, indexes and pending work change the footprint. Multiplying a key count by the
baseline estimates bytes; it does not measure current disk usage or establish a
write-throughput ceiling.

The write rate reads the existing SLI rollup across serving processes writing the cell's
telemetry store. It reports successful requests to every `memory.*` operation the SLI rollup
classes as a write (admin-class operations are not counted), read from the operation
registry, over the five whole minutes ending one minute before the minute of the rollup's
ingest watermark, leaving out the minute still being ingested, with both endpoints,
observation time and lag. Bulk requests (`memory.bulk_set`, `memory.append_batch`,
`memory.apply`, `memory.consolidate`, `memory.consolidate_apply`, the imports, the
duplicate collapses,
`memory.set_from_messages` and `memory.touch`, which the answer lists; a dry run counts too)
have a separate rate because one request can commit many rows. Committed rows per second
remain unavailable. Telemetry can lose events; an absent rollup or a watermark older than
`LOOM_CAPACITY_ROLLUP_MAX_LAG_S` is unknown. That freshness bound defaults to five minutes;
it does not change the five-minute rate window.

Adding both `capacity_org=<org>` and `capacity_namespace=<namespace>` observes one scope.
Both selectors must be explicit names of at most 255 UTF-8 bytes; wildcards and partial
selectors are refused. The server checks read-only cell tenancy, namespace authorization,
restricted-namespace grants and the token's read scope before counting. It never records or
places an org for this diagnostic. An admitted restricted namespace leaves the
`namespace.restricted_access` audit row, with `op` `health.capacity`. Omitting selectors
performs no namespace enumeration.

The scope block separates current served memory heads from physical rows in
`memory_embeddings`. The latter includes tombstones and the versions ClickHouse merges have
not folded yet and does not count every vector table. Current heads use the inventory's
served status and tombstone predicates; expired entries remain until their sweep. Each read
stops after `LOOM_CAPACITY_SCOPE_MAX_ROWS` plus one matching row and reports `exact`,
`at_least` or `unknown`, with its source, observation time and elapsed read time. The
diagnostic threshold defaults to one million and can be lowered; it is separate from the
vector serving policy. ClickHouse reads enforce `LOOM_CAPACITY_READ_MAX_BYTES` for read
bytes and memory and `LOOM_CAPACITY_READ_MAX_EXECUTION_S` for execution (never longer than
the outer `LOOM_CAPACITY_OBSERVATION_TIMEOUT_S`, so no statement outlives its observation),
with throw semantics; their defaults are 64 MiB and two seconds. They set no physical-row
ceiling, so a count past the threshold reports `at_least` rather than failing. The byte or
time budget can still stop a read before the threshold, which reports `unknown`
(`scan_limit_hit`); a lower threshold or a larger budget reaches `at_least` on a larger
scope. A read refused by the server's or the user's shared memory reports `unavailable`,
since raising the diagnostic's budget would not help. Postgres uses a read-only transaction,
the same native deadline, reported as `scan_limit_hit` when it cancels the statement, and
`LOOM_CAPACITY_PG_WORK_MEM_MIB`, default 4 MiB, for working memory.
`LOOM_CAPACITY_OBSERVATION_TIMEOUT_S` bounds each read and scope authorization outside the
store, default three seconds; a read stopped by it, not by a native budget, reports
`timeout`. A failed budget reports `unknown` rather than a false zero. `FINAL` can scan more
physical versions than its logical output, and native limits can overshoot by processing
blocks. Separate point-in-time observations are not a commit admission count or a quota
decision.

Capacity observations draw one fixed rate bucket sized like `insights.query` and permit one
expensive observation per process. A concurrent request receives unavailable evidence
immediately; it does not join a diagnostic queue. A failed count does not change liveness or
readiness.

`loom doctor --capacity` reads the same model and request-rate evidence using its configured
deployment stores. `--capacity-org <org> --capacity-namespace <namespace>` selects one
scope. The command verifies paired stores and the configured cell before reading scope rows.
Placement evidence uses the existing operator directory read and its operator credential; it
does not give that credential to a server. An unlimited quota, a missing quota field and an
unavailable directory are distinct answers, and unavailable evidence is a warning rather
than a passing check.
