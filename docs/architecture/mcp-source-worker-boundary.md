# Document source worker boundary

Loom reads one selected document live through an operator-provisioned source worker
that holds the upstream credential; this page states that boundary, the Postgres
stores behind it and the fence that guards each delivered frame.

Loom serves stored document search and explicit live document reads over MCP and at
`POST /v1/knowledge.source.live`. Stored search reads indexed copies. A live read
asks an approved source worker to read one selected resource under the current
caller's connection. It returns the source link and fetch time. It does not index
the result, save it as a memory or record its body as a diagnostic. The client that
receives the result controls what it retains
([What a live read leaves](#what-a-live-read-leaves)).

The source worker owns upstream credentials, outbound MCP requests and account
consent. Loom owns source configuration, access policy and the erasure of what it
stores, an owner-only source's private copy included ([Stored copies and
refresh](#stored-copies-and-refresh)). Loom stores opaque worker and connection
identifiers, their generations and the approved profile digest. The worker resolves the
connection within its own credential authority. Neither side uses the other side's
credential at the upstream endpoint.

This build serves the live read, the collection approval operations described in
[Collection approvals](#collection-approvals), the account link described in
[Account enrollment](#account-enrollment), the registration of a source described in
[Source registration](#source-registration), while
`LOOM_KNOWLEDGE_SOURCE_WORKER_TEAM_READS_ENABLED` is on the live team source and its
reader links described in [Team sources](#team-sources), and, while
`LOOM_KNOWLEDGE_SOURCE_WORKER_COPIES_ENABLED` is on, the private copy of an owner-only
snapshot or selected-refresh source. A team source keeps no copy. A write to an
approval, account or team link row locks that row, which the frame fence locks shared,
so a revocation that commits before a frame's handoff withholds that frame.

The selection proof asks the worker's `/v1/check-access` for each selected identity
through the owner's own connection; the worker answers the digest of what it read, never
the content. Loom checks the owner's authority before each request and after each reply,
runs two checks at once, gives each 2 seconds, and stamps each with Loom's clock before
the request. A selection holds at most 240 identities, so a proof's deadline, one
2-second slot per round of two and one for the final authority check, is at most 242
seconds. The resulting setup grant is as old as its oldest check and expires when that
check is 300 seconds old, the age setup accepts, which leaves at least 56 seconds to
preview and confirm the largest selection. A worker that needs longer for one identity
makes the proof answer `timeout`. The preview runs the proof inline: the TypeScript and
Python SDKs wait up to 300 seconds for it unless the caller set a timeout, and a Go,
Java, .NET, Ruby or Rust SDK caller or an MCP client needs a timeout above 242 seconds
for a full selection. A proof reserves two request slots of its own on Loom's side of
the worker for its whole run, so proofs on one worker run one at a time on each server
process: a second is refused `overloaded` before it sends any check, and a proof never
fails partway for Loom's own capacity; the worker's own limit can still refuse a check.
Stored copies and their confirmations share `knowledge_source_worker_copy_concurrency`
times `knowledge_source_worker_turn_concurrency` slots that proofs never take, and live
reads keep `max_live_requests`, so none of the three refuses another in Loom. The bundled
worker admits live reads and access checks through one read limit, so there they share its
slots, and a proof needs its `concurrent` and `concurrent_per_org` to be at least 2 with
room for the org's live reads: below that, every proof of two or more resources answers
`overloaded` ([source worker](../../source_worker/README.md#running-the-companion)).

A stored-copy confirmation resolves the read with the `stored` purpose, which accepts
only a snapshot or selected-refresh registration and looks up the collection approval by
that registration's mode. It confirms the owner's access only: the worker's digest is
not compared with the stored copy's, so a changed resource keeps its copy until the copy
is due again. The evidence carries Loom's own clock time, not the worker's `fetched_at`,
and expires within its bounded lifetime.

## Worker provisioning

The operator mounts a worker routes file and sets
`LOOM_KNOWLEDGE_SOURCE_WORKER_ROUTES_FILE` to its path. An empty setting leaves the
worker directory disabled. Live reads and worker metadata also require Postgres
knowledge authority so the store that serves the metadata erases it; without the routes
file or that authority a live read answers `unavailable`. They also require
authentication (`LOOM_AUTH_REQUIRED`) and mirrored sources
(`LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED`, off by default); without either a live read
answers `denied`. Version 1 of the JSON file contains a `workers` list. Each entry names
a `worker_id`, HTTPS `origin`, grant `issuer`, and a `profiles` map from exact
organization names to lists of profile entries. Each entry lists a `digest`, approved
`modes` (any of `live`, `snapshot` and `selected_refresh`), and optional `team_access`
and `person_authorization`. `person_authorization` is the operator's statement that the
worker's profile carries an authorization block, so a person connects their own account
on it from a browser ([a person's own authorization](#a-persons-own-authorization)); the
file is refused when a worker entry holds such a profile and no
`enrollment_verifier_file`, since the account is linked through an enrollment.
A collection approval cannot add an organization, profile, mode or team permission that
the operator did not allow, and team access needs a profile with `team_access`. Only an
administrator of the collection, in a protected session under their own sign-in, can
change an approval: an impersonated or answer token cannot, and the change applies only
to the approval generation the administrator read. Removing an approval needs no
provisioned profile. A worker's optional `max_live_requests`, 8 by default and at most
64, caps its concurrent live reads on each server process; a read over the cap answers
`overloaded`. Selection proofs and enrollment requests each have two slots of their own,
and stored copies and their access checks share `knowledge_source_worker_copy_concurrency`
times `knowledge_source_worker_turn_concurrency` slots; none counts against it.

The `trust_ca_file`, `client_certificate_file` and `client_key_file` entries configure
mutual TLS; the client key must be an unencrypted PEM. `grant_key_file` names Loom's
Ed25519 key for signing requests. `enrollment_verifier_file`, when present, names the
worker's separate public Ed25519 key for its enrollment statements; it cannot be Loom's
grant key, and without it the worker enrolls no account. File paths are relative to the
routes file or absolute. These files authenticate communication between Loom and the
worker. The operator does not put upstream credentials or upstream endpoint
configuration in this file.

A worker source uses the existing source registry. Its versioned configuration
contains opaque identifiers and generations. The items hold exact selected resource
identities. No new ClickHouse table or upstream credential is needed. A worker source
has kind `mcp`, which is not one of the native kinds, and mirrored access; a build
that serves only shared namespace-access sources skips it.

## Collection approvals

Two experimental operations let a collection administrator approve worker profiles.
[`knowledge.source.worker_profiles`](../reference/operations/knowledge.md#knowledgesourceworker_profiles)
pages through the profiles the routes file provisions for the organization, up to 50 at
a time, ordered by worker and digest. Each entry gives the provisioned modes and team
access, the modes and team access the collection approves within that provision, whether
the worker has an enrollment key, whether the stored approval is active even when the
provision no longer allows any of its modes, and the approval generation as exact
decimal text, `0` when the collection has none. It returns opaque identifiers only,
never origins, certificates, keys or upstream credentials. The pages also hold the
collection's active approvals of profiles the routes file no longer provisions, in the
same order, with no provisioned or approved modes and their stored generation, so the
administrator can revoke them. The cursor is the last entry shown, and a next page is
returned exactly when a provisioned profile or such an approval sorts after it.
[`knowledge.source.worker_approve`](../reference/operations/knowledge.md#knowledgesourceworker_approve)
sets the approved modes and team access of one profile, or revokes the approval with an
empty mode list, and names the generation the administrator read. It applies only to
that generation and answers the new one. When another change landed first it answers
`stale`, and the caller reads the list again before retrying.

Both answer one `status`. `denied` covers every refusal of the caller, an unprovisioned
mode or team access, and a collection that an unfinished namespace erasure may reach, so
the answer does not show whether another collection or approval exists. Both run the
administrator check in [Worker provisioning](#worker-provisioning) first; only then does
`unavailable` say that the deployment has no routes file or no Postgres authority, and
the list then reads no approvals, so it never makes up a generation `0`. After its read
the list runs the administrator check again, and answers `unavailable` if the runtime
stopped meanwhile. Both refuse tokens restricted to one user or session. An approval is
written in the namespace's scope transaction, which a namespace erasure's delete waits
for, once Postgres's erasure ledger shows no unfinished erasure that may reach the
namespace.

## Binding a live read

Loom proves the current caller and collection grant, finds the exact selected
resource and resolves the caller's approved worker connection. It signs a short
read grant for that worker. The grant binds the request, operation, organization,
namespace, source and selection generation, requester, connection and its
generation, profile digest and exact resource identity. The grant is for the
worker audience. It carries no credential, URL or tool arguments. The worker
accepts grants only from its configured Loom issuer and resolves that exact
connection with matching ownership and profile. It rejects an anonymous caller
or a grant for another worker, owner, organization, connection or generation.
An account belongs to one collection: the source owner's account and each team
reader's are enrolled in the source's own collection, and an account in another
collection does not serve the read. One connection ID cannot serve two collections,
so a worker issues a separate connection for each. For a team source, the reader
enrolls a specific connection for the current selection. A different connection for
the same endpoint or profile cannot stand in for it. The owner and reader
connections must share a verified resource realm before the reader can request
access to the selected identity.
The bundled source worker attests a resource realm only for a connection record that
declares one, so a team read through an account without one always refuses. A team read
also needs the owner's standing at every check: an active directory account, no
revocation since the registration, and the writer role in the collection.

The worker validates the current connection before upstream use and before return. Loom
checks current source, selection, connection and reader standing again before delivering
a result. During each frame handoff, Loom holds the namespace's Postgres source lock
shared, rereads the source row with sequential consistency and refuses the frame if it
differs at all from the row the frame's authority check read, and locks the exact
approval, account and team link rows. Every source write holds that lock exclusively
alongside its source lease, so a retirement or update that commits before the handoff
withholds the frame. Live reads of one collection share the lock, and Postgres queues a
new frame behind a waiting write, so a write waits only for the frames already running.
No upstream call happens while these locks are held. A frame holds one pooled Postgres
connection while it waits for the shared lock and sends, so a burst of live reads behind
a write can use up to the server process's pool for at most the frame deadline. A source
write holds its lock on a session of its own, outside the pool, for as long as its source
lease, so writes, nested leases included, never wait on a pool their own locks fill. Later
writes reuse that session once every advisory lock on it is released; one cut off while it
takes the lock, or whose release fails, is ended instead. A write whose insert the server
has not answered keeps its lease until that insert can no longer run, and keeps the lock as
long, even when its request is cancelled. If a holder's host disappears, Postgres drops its
session over TCP keepalives, so for about a minute source writes of that collection answer
`overloaded` and its live reads wait out their frame deadline and are refused; the
keepalives apply only to TCP sessions, not to a Unix socket. A Postgres outage in the
lookups before the response, or in a source write's lock, answers 503; one during a frame's
handoff withholds the response. A build without the lock takes only the source lease when it
writes, so during a rolling upgrade a retirement from such a replica can let the one frame
already past its reread through; the next frame's reread stops the response. The same holds
if a writer's Postgres session ends during its write or while it keeps the lock (a failover,
a keepalive drop, or its process stopping): the lock is released and a frame can pass its
reread before the write lands, and the next frame's reread stops the response.

`knowledge.source.live` is experimental. It requires a protected session with a
namespace-scoped token, an approved route, and a current source selection. It refuses
tokens restricted to one user or session. A live request lives with its API
request, so an MCP JSON-RPC batch with other entries refuses the live entry with `Send
this request individually` and answers the rest. A live request has its own read
deadline and admission limit, a bounded delivery budget after the read, and no durable
payload queue. Loom checks the size of the document before publication. Document text is
limited to 4,000,000 UTF-8 bytes, and the encoded document with its escaped MCP text
copy to 16 MiB. A document beyond either limit, or an empty one, returns `unsupported`
with no document. Delivery rechecks authority for each 512 KiB chunk within the
publication deadline. When that deadline passes during delivery, the client gets a
truncated response after the status line, not `timeout`. A slow client, slow authority
reads, a source write holding the source lock, or a revocation between chunks can each
cause it. The transports also reject echoed argument names and MCP request IDs that
exceed their size limits or cannot be encoded as UTF-8. Loom returns ignored argument
names to the caller without logging or caching them. Denial, reconnect, saturation,
unavailable and timeout remain distinct outcomes. Team viewers without current source
enrollment see the same denial for selected and unselected IDs. Every refusal returns
the explicit status, never a stored copy.

Each worker resolves approved profiles to its own endpoint and read mappings.
Resource reads and validated tool reads share the same bounds. Caller input and
server descriptions cannot expand the accepted operations or outbound addresses.
Returned data is evidence for the requested resource only. An account host can
implement this worker contract locally if it can resolve the exact requester
and connection for the requested operation without an active agent session or
credential export. A host connection gives authority only where an administrator of the
namespace, not the worker subject, assigned the source: in the agent's own namespace
for an agent's subject, or in a shared namespace for a service account that is no
agent's
([where an assigned source lives](document-sources.md#where-an-assigned-source-lives)).
An agent's claim reads the agent's own namespace alone. The claim of a service account
that is no agent's reads the org's rows that name it, in whichever shared namespace each
was assigned, and offers a source only in a namespace its token writes.

### The host backend

The worker package holds that implementation for an assigned source's stored copies.
`run_once` (`source_worker/loom_source_worker/host.py`) runs the
[sync engine's turns](source-mapping.md#the-engines-turn) over `HostBackend`
(`host_backend.py`), which holds no credential and opens no listener. The host's job
calls it and gives it:

| The host gives                    | What it is                                                                                                                                                                                 |
| --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `call_tool(ref, tool, arguments)` | One tool call on the connection `ref`, to which the host adds the credential. For a Loom op the worker passes the ref `loom` and the tool `loom_op`, which the host calls as its identity. |
| `list_tools(ref)`                 | The tool definitions the connection advertises. The reader checks them against the mapping's pinned digests before it calls a tool.                                                        |
| The mappings                      | A directory of [read mappings](source-mapping.md), one a JSON file. The worker claims only a source whose `profile_digest` is the digest of one of them.                                   |
| The allow-list                    | The ids of the connections the host allowed for indexing.                                                                                                                                  |
| The home namespace                | The one namespace whose sources the worker syncs: the host identity's own for an agent's subject, one shared namespace for a service account that is no agent's.                           |

Both functions raise `ReaderError` with one of the reader's
[failure codes](source-mapping.md#failure-codes) and nothing else. Turning the host's own
errors into those codes is the host adapter's work, so Loom holds no error text of a
host. A failed `list_tools` is classified exactly as a failed `call_tool`, and no tool is
called after it:

| What the host's channel answered                | Code                                                                                 |
| ----------------------------------------------- | ------------------------------------------------------------------------------------ |
| Sign-in needed, a credential refused or not set | `reconnect_required`                                                                 |
| The server is not enabled for the agent         | `server_off`                                                                         |
| The tool is refused by policy                   | `tool_not_allowed`                                                                   |
| Retry later, a time-out, a limit                | `upstream_unavailable`, `timeout`, `rate_limited`                                    |
| A call's result refused for its size            | `too_large`: the engine counts that one document and the turn goes on                |
| Anything the adapter does not know              | `upstream_unavailable`: the turn fails and backs off, and nothing is read or retired |

An exception that is not `ReaderError` is read as `upstream_unavailable` as well, whether
a function raises it when it is called or when its answer is awaited, and the worker
logs its type name and none of its text. So is a `list_tools` that raises `too_large`,
`protocol` or `denied`: the engine counts those codes on one document, and a tool
listing reads none. `HostLimits.request_bytes` is the
channel's request cap: a `put` whose arguments are longer than the cap less 4,096 bytes
is counted `too_large` and not sent.

The backend refuses a claimed source before a tool is listed or called, and the refusal
is the turn's last commit. A claim across the org offers a source only in a namespace the
caller's token writes, and an agent's token holds the writer role on its own namespace
unless an administrator revoked the agent's grant there or lowered it to viewer, so the
server takes that commit. The refusal is one of:

- `tool_not_allowed`: a `ref` outside the allow-list, a `ref` that is not a lower-case
  letter or digit followed by at most 31 lower-case letters, digits or `-` (the stricter
  of that bound and the server's), or a namespace other than the home namespace.
- `mapping_changed`: a `profile_digest` the worker holds no mapping for, or a
  `selection` or `changed_since` the mapping does not serve. A `listed` source needs the
  mapping's `list`, with the same `changed_since`; a `selected` source needs a mapping
  without it.

Either one leaves the source `blocked` with its copies, which are served until its
registrant removes the source or the
[copy age bound](document-sources.md#copies-of-a-connection-nobody-verified) passes. An
agent whose grant on its own namespace was revoked or lowered to viewer is the exception:
the transport refuses its commit, and the source keeps the sync state it had.

The trust of a host connection: anything that holds the host identity's token can upload
a copy under a source assigned to that identity. Four things bound it. A claim answers
only the sources an administrator assigned to the caller: an agent's in its own
namespace alone, and those of a service account that is no agent's in every shared
namespace that names it and that its token writes. Only the subject that assigned a
source changes its registration, and the worker subject never assigns one to itself. A
turn writes inside its source's key range (`source-doc:<source id>:`) and nowhere else.
Every hit of a copy names the uploader as `uploaded_by` in its `synced_from`.

A `put` sets a copy's text, title, link, source date, media type, tags and the host's id
and revision in its metadata, and nothing else of the row. The server sets the address,
the actor, the class and the three tags that mark the copy as its source's
(`source-kind:design_doc`, `source:<name>`, `source-id:<source id>`), and refuses an
upload whose `tags` hold one that starts with `source:`, `source-id:` or `source-kind:`,
so a reader's tag never reads as another source's mark
([what a turn uploads](document-sources.md#a-worker-subjects-turn)).

The backend itself syncs the home namespace alone: a source of another namespace is
refused `tool_not_allowed`, so a service account run beside a host is assigned sources
in that one namespace.

The host never puts a server its platform runs for itself in the allow-list: the list
holds what a person turned on for indexing. The worker drops its own route to Loom, the
ref `loom`, from the list it is given.

### The sync worker

A source in a shared namespace has no host: an operator runs the engine's turns as a
process, `loom-source-sync` (`source_worker/loom_source_worker/sync_main.py`), over
`ServiceBackend` (`service_backend.py`) and `HttpLoom` (`loom_client.py`), which sends
the four turn ops to `POST /v1/{op}`. It is a second process, not a mode of the dialed
read service, because the two hold different things:

|                         | The dialed read service (`loom-source-worker`)                    | The sync worker (`loom-source-sync`)                                       |
| ----------------------- | ----------------------------------------------------------------- | -------------------------------------------------------------------------- |
| Who starts a request    | Loom dials it, with a signed grant for one read                   | The worker asks Loom for work; nothing dials it                            |
| Listener                | A Unix socket behind an mTLS proxy                                | None                                                                       |
| Credential for Loom     | None: it verifies Loom's grants with a public key                 | A service account's token, in a mounted file                               |
| Upstream credentials    | Each account's connection record, read from a credential backend  | One credential file a profile, for a shared upstream                       |
| Whose access a read has | The connection of the person the grant names                      | The profile's credential: every reader of the namespace reads every copy   |
| State                   | None                                                              | None: Loom holds the checkpoint, the status and the turn's lease           |
| What Loom stores of it  | Opaque worker and connection ids, generations, the profile digest | The worker subject, the reader's name, the profile digest and the item ids |

The sync worker imports none of the read service's modules: no listener, no grant
verifier and no credential backend client are loaded in its process.

**The token.** `HttpLoom` reads the service account's token from its file before each
request and sends it in that request's `Authorization` header to the settings'
`loom_origin`, an `https` origin, and nowhere else: it follows no redirect, so no answer
moves the token or a document's text to another address, and it reads no proxy setting
from the environment. The token is a service account's own and needs the writer role on
each namespace it syncs, and no role anywhere else: a claim answers only the sources an
administrator assigned to its subject, in the namespaces its token writes
([who is answered](document-sources.md#a-worker-subjects-turn)).

**Profiles.** A profile is a file `{"reader": <name>, ...}` the operator mounts, and
its digest, the SHA-256 of its canonical JSON, is what an administrator approves in the
assignment's `profile_digest`. The worker claims only the digests it holds. `bind`
answers the reader class registered for the profile's `reader`, built from that profile
when the process starts; the claim supplies the source's key, its selection and its
item ids, and no address. So a reader's origin, root and credential file come from the
approved profile at the worker and never from a row a namespace administrator can
write. The refusals, each the turn's last commit:

- `mapping_changed`: a `profile_digest` the worker does not hold, or a profile whose
  `reader` is not the assignment's.
- `tool_not_allowed`: a profile whose `reader` the worker has no class for.

A profile's credential leaves through one place, `Upstream.get`: a GET of a path at the
profile's `origin`, with the credential file read before each request and sent as a
bearer token. A path that names another host is refused before a request, and a
redirect is answered to the reader as it came and followed by nobody, so the credential
reaches no address but the profile's own origin.

**Stopping.** The worker runs one turn at a time. `SIGTERM` ends it: a request to Loom
in flight is awaited to its answer and no further op is sent, a wait a rate limit asked
for ends at once, and a turn that is reading its upstream goes on until its next op,
within the turn's lease. The turn's lease ends by its age and the next claim resumes
from the committed checkpoint. A settings file with an unknown key, a `loom_origin`
that is not an `https` origin, a `profiles_dir` that cannot be listed, a file that is
no profile, a profile its reader does not admit and an unreadable token file stop the
process when it starts.

## Live read statuses

A live read answers one `status`. `ok` carries the document. `denied` means the caller
has no current access to the selected resource, or the request is not one this build
serves. `reconnect` means the caller's upstream connection must be authorized again.
`overloaded` means live read capacity is full, and `timeout` means the read deadline
passed or the worker's read timed out; both may be retried. `unavailable` means the
worker or the source cannot be reached or failed to answer. `unsupported` means the
document is beyond the live size limits or the source cannot serve it.

## What a live read leaves

`knowledge.source.live` stores no copy. The list is what exists after one read, on every
surface that serves it, from Loom's own stores outwards to the client. A read refused
after its source checks began leaves the same records with its status and no document.
One refused before them (`unavailable` where no worker directory runs, `denied` where
the session is not protected or the deployment serves no mirrored sources) is an ordinary
request: its event row has the same fields, and its span and request metrics are recorded
by operation and status.

1. **The operation's event row.** One row in the operation ledger: the caller's identity
   tuple and token subject, the operation's name, the request id, the transport, how long
   it took, whether it succeeded and its error code, the closed status (`ok`, `denied`,
   `reconnect`, `overloaded`, `timeout`, `unavailable`, `unsupported`) and the request's
   work counters (statement, row and byte counts and times, numbers only). It holds no
   argument, so no source name and no resource id, no result and no error text, even when
   the caller's namespace opted into capture (`Operation.retains_no_payload`). The read
   writes no audit row, and the replay cache holds nothing for a read-only operation. A
   read that is answered, whatever its status, also adds one to the org's request count
   for the day in the usage meter (`loom.usage_meter`), which names no caller or source;
   a read by an assistant answer's token or by a token of another org, both answered
   `denied`, adds none.
2. **The deployment's session-protection latch.** One row for the whole deployment
   (`loom.knowledge_mirror_latch`, a KeeperMap row, or under the Postgres authority a
   Postgres row): the time mirrored sources were first served. It is written once, by
   whichever request or process first needs it, and names no caller, source or request.
3. **Postgres.** The read checks the collection's approval, the reader's worker account
   and, for a team source, the reader's link, and locks those rows shared while a frame
   is sent. It writes no row.
4. **What exists only in memory, until the request ends.** The signed grant Loom sends
   the worker lives for the live read timeout plus two seconds (10 seconds at the default
   timeout of 8, which is also its ceiling), inside the 30 seconds a worker accepts, and
   is never stored or logged. The document text is held while the answer is sent. The
   rate limiter's token counts per namespace, org and operation class and the worker
   channel's in-flight slot counts hold numbers only and are lost at a restart.
5. **Logs, metrics and traces.** Loom's server writes no access-log line per request at
   its default log level. From the point a live read is admitted to its source checks,
   the log handlers drop every record the request emits, its spans are kept out of the
   trace exporter and the request-duration histograms record nothing for it
   (`server/core/diagnostics.py`, `server/observability/otel_privacy.py`). A load
   balancer or proxy in front of Loom keeps the lines it is configured to keep: the path
   `/v1/knowledge.source.live` or the MCP path, a status and a time, never the request
   body, where the arguments travel.
6. **The response itself.** It is sent with `Cache-Control: no-store` and, once admitted
   to its source checks, marked `mirrored: true`.
7. **The source worker.** The bundled worker turns its logging off, its TLS proxy writes
   no access log, and it stores, indexes and caches nothing: the document is in its
   memory until it has replied
   ([MCP source worker](mcp-source-worker.md#what-it-does-not-do)). An operator who runs
   another worker, or changes the proxy's logging, states what theirs keeps.
8. **The worker's credential backend.** The worker reads the connection's record there
   once or more for each live read, and the backend keeps the audit trail it is
   configured to keep.
9. **The upstream server.** It sees a read of that resource under the person's own
   account and keeps whatever request logs it keeps. Loom and the worker cannot see or
   shorten them.
10. **The client that receives the answer.** The text is in the answer. A terminal's
    scrollback, a browser tab's memory, an agent host's transcript, the context of the
    model the host calls and that model provider's retention are the host's to state and
    to bound. A client that declared session protection has promised not to send the text
    on by itself; nothing in Loom can take the text back once it is sent.

A live read writes no document, chunk or memory, and Loom keeps no copy of the text after
the answer is sent. This is not a guarantee that nothing is retained anywhere: the
records above exist, and the worker's credential backend, the upstream server and the
client that receives the answer each keep what they keep.

## Listing and search

The source worker can say what an account sees upstream, so that a selection can name
resources by ids the account can read. Its `POST /v1/list` route answers one page of ids
and titles for a listing grant, and
[`knowledge.source.worker_resources`](../reference/operations/knowledge.md#knowledgesourceworker_resources)
is the Loom operation that issues that grant, for the caller's own account only.

**Who may call.** A writer of the collection, the role that registers a worker source
there, under their own sign-in, in a session that declared protection, with mirrored
sources on. Anyone else is answered `denied` before the deployment, the approval or the
account is read. The operation then requires the collection's active approval of the
profile with `live` among its modes, within the routes file (`unavailable` otherwise),
and reads the account row by the caller's own subject: a connection that is missing,
inactive, on another profile or another person's is `denied`, and the four cases
differ in no field of the answer. The caller check and both reads run again after the
worker's reply and must find the same account, generation and approval generation.

**What Loom keeps.** Nothing. The answer is ids and titles of a private source: the call
is marked before the worker is asked, so the answer carries `mirrored: true`, and it is
served only to a declared session. The operation retains no payload, so its ledger row
holds the closed status and no argument or result, MCP refuses it inside a multi-entry
batch, and no response is cached. It keeps no replay, so the replay store never holds
an answer either; a caller that lost one asks again. No document, source, selection or
copy is written, and no Postgres connection is held while the worker answers.

**Capacity.** A listing takes one of four slots a worker and process, apart from live
reads, selection proofs, sync and enrollment, under the channel's deadline; a fifth call
in flight is `overloaded`. The source worker admits a listing under its own read
limits, as it admits a read, so a worker that admits four requests an organization at
once can refuse a live read while four listings wait on a slow upstream. The operation
draws on the namespace's knowledge read bucket.
A query has at most 1,000 characters and a cursor at most 2,048 bytes, neither with a
control character, and a cursor holds no Unicode line or paragraph separator either, so
the line the CLI prints it on is the whole cursor; a signed grant over the worker's bound
of 24,576 bytes is not sent and answers `unsupported`.

**What Loom accepts back.** Exactly `status`, `request_id`, `items` of `id` and `title`,
`next_cursor` and `complete`, at most 1,000 items, bound to the grant by its request id
(`denied` otherwise). A reply with any other field, an id a selection cannot name, a
title over 4,096 characters, a `next_cursor` Loom would not accept as a cursor, or
`complete` beside a `next_cursor` is `unsupported` as a whole: a page with a row dropped
would hide that it was dropped. `complete` describes one page; the pages read together
are no proof of everything the account holds.

**What the grant binds.** A listing grant is signed by the issuer key of a read grant,
for the same worker audience, and lives at most 30 seconds. It binds the request, the
operation (`list` or `search`), the organization, the namespace, the requester, the
connection and its generation and the profile digest, and it carries the query (empty
for `list`) and the cursor. It names no source, no selection and no resource, and it
carries no credential, URL or tool argument other than the query and the cursor. The
worker resolves the connection record as it does for a read and refuses a grant whose
worker, organization, requester, connection, generation or profile digest differs from
the record's, so a listing with one person's grant never reads another person's
account. The grant models forbid unknown fields: a read grant is `denied` on the listing
route and a listing grant is `denied` on the read routes.

**What crosses the boundary.** Towards the upstream: `initialize`, then one
`resources/list` with the cursor, or tool discovery and one call of the profile's
reviewed search tool with its fixed arguments, the query and the cursor. Nothing the
upstream returns selects a tool, an endpoint or an identity. Towards Loom: the status,
the request id, each row's id and title, the next cursor and `complete`. No text, link,
revision, type or tool output leaves the worker, and a refusal is one status word. The
worker stores and logs nothing of a listing.

A listing answers the statuses of a [live read](#live-read-statuses) with the worker's
meanings: `unsupported` is a profile that lacks the operation (a server without
resources, a profile that reads by a mapped tool, or no `search` mapping for a query), a
reply of another shape or a page past a limit. The upstream's own 403 is `denied`
without the `upstream_access` reason, which is a verdict about one resource. The
[source worker](mcp-source-worker.md#reads) page has the rules for rows, titles,
cursors and `complete`.

## What a server supports

[`knowledge.source.worker_capabilities`](../reference/operations/knowledge.md#knowledgesourceworker_capabilities)
answers what the server behind the caller's own account offers under its reviewed
profile, as eight words, before anyone registers a source there. Its input is the five
fields that name one account: the organization, the namespace, the worker, the profile
digest and the connection. Each word is `supported`, `unsupported` or `unknown`:

| Key                    | `supported` when                                                                         |
| ---------------------- | ---------------------------------------------------------------------------------------- |
| `listing`              | The server advertises resources and the profile reads by `resources/read`.               |
| `search`               | The profile maps a search tool and the server lists that tool with the reviewed schemas. |
| `revisions`            | The profile's read mapping names a revision field.                                       |
| `removal_evidence`     | Never: no profile reports that a resource was removed.                                   |
| `subscriptions`        | `listing` is supported and the server advertises resource subscriptions.                 |
| `list_changes`         | `listing` is supported and the server advertises list change notifications.              |
| `complete_enumeration` | Never: `unknown` where `listing` is supported, `unsupported` elsewhere.                  |
| `document_permissions` | Never: a server reports no permissions of a document.                                    |

`complete_enumeration` is `unknown` for a server that lists: its pages can each read
`complete` and still be no proof of everything the account holds. Every key is null
unless `status` is `ok`. The dashboard shows the eight words on a connected account in
the Worker accounts dialog and in the row menu of a registration its owner looks at,
asking each time the panel opens.

**Who may call.** A viewer of the collection under their own sign-in, in a session that
declared protection, with mirrored sources on, for their own account only. The checks,
their order and their answers are those of a [listing](#listing-and-search): `denied`
before the deployment, the approval or the account is read, `unavailable` without the
collection's active approval with `live` among its modes, and `denied` alike for a
connection that is missing, inactive, on another profile or another person's. The caller
check and both reads run again after the worker's reply.

**What Loom keeps.** Nothing: no document, source, account or cache row is written, and
no Postgres connection is held while the worker answers. Two calls ask the server twice
and can differ. The answer is facts about a server, not text of a private source, so it
carries no `mirrored` mark; the ledger row of the call holds its status and none of the
eight words.

**Capacity.** A capability read takes one of the four slots a listing takes, so the two
together hold at most four calls a worker and process, and a fifth in flight is
`overloaded`. The source worker admits it under its own read limits. The operation draws
on the namespace's knowledge read bucket.

**What the grant binds.** The grant is a listing grant with the operation
`capabilities`, no query and no cursor. The worker answers it only on
`POST /v1/capabilities`, which refuses a `list` or `search` grant as `denied`, as the
listing route refuses this one.

**What crosses the boundary.** Towards the upstream: `initialize`, and tool discovery
where the profile maps a read tool, or maps a search tool on a server that advertises
tools. No resource is listed or read and no tool is called. A tool's description,
annotations or hints change no word: a tool counts when its name and schemas equal the
reviewed mapping, and a listed tool past the profile's data bounds counts as not listed,
as a search refuses it. A mapped read tool that is absent or differs fails the call as
`unsupported`, as it fails a read; a search tool that is absent or differs makes `search`
`unsupported`, as does a server that advertises no tools when the profile maps no read
tool. Towards Loom: the status, the request id and the eight words. Loom accepts exactly
those keys within 4,096 bytes, bound to the grant by its request id, and a reply that
claims `removal_evidence`, `document_permissions` or a `supported` `complete_enumeration`,
or that leaves a key out or adds one, is `unsupported` as a whole.

A capability read answers the statuses of a [live read](#live-read-statuses) with the
worker's meanings: `reconnect` is an account that must be connected again, `overloaded`
and `timeout` may be retried, and `unsupported` is a server whose replies the worker
could not read within its limits, a mapped read tool that is missing or changed, or a
reply Loom does not accept.

## Change notices

A server can say that a resource changed sooner than a source's interval passes. The
source worker is the only party that holds a session with the upstream server, so it is
the one that subscribes. `POST /v1/watch` is the worker's half: one call names the
resources of one source to watch and collects the ids the server named since the
source's last call. A notice is a hint to read a resource early. It retires no copy,
confirms no access and proves no change or deletion history; the interval refresh stays
the guarantee.

**What the grant binds.** The account binding of a [listing](#listing-and-search)
grant (the worker, the organization, the namespace, the requester, the connection and
its generation, the profile digest), the source id, its selection generation, a lease
of 1 to 3,600 seconds and the SHA-256 of the request body's bytes. The connection's
record must name the same worker, organization, owner, connection, generation and
profile digest, as for a read. The worker cannot check the source id or the selection
generation: they are Loom's keys, and the worker only keeps what it remembers apart by
them. The lease is how long the worker goes on watching for the source, not the grant's
life, which is at most 30 seconds. A read, listing or capabilities grant is `denied` on
this route and this grant on every other.

**What crosses the boundary.** Towards the worker: the grant and a JSON array of 1 to
240 distinct ids, each 1 to 2,048 bytes with no control character, in at most 524,288
bytes. A body past a bound, of another shape or with another digest is `invalid` and
changes nothing that is watched or remembered. Towards the upstream, on one session a
connection: `initialize`, `resources/subscribe` for each id not yet subscribed,
`resources/unsubscribe` for each id no source holds any longer, and a `ping` every 30
seconds. The worker's transport refuses any other request, so a watch reads no resource
and calls no tool. An id that is not a resource address a read would send is not
subscribed, and a profile that reads through a mapped tool is not watched at all: a
subscription names a resource address, and such a profile's ids are not addresses.
Towards Loom:

| Key            | Meaning                                                                                                        |
| -------------- | -------------------------------------------------------------------------------------------------------------- |
| `watching`     | Whether the worker watches the source. When `false` the other three are `false` or empty.                      |
| `resumed`      | Whether this worker process was already watching the source, under this selection generation, before the call. |
| `changed`      | The ids of the body, in its order, that the server named since the source's last answered call.                |
| `list_changed` | Whether the server said its resource list changed since the source's last answered call.                       |

The worker forgets `changed` and `list_changed` once it has answered them. An address
the server names counts only when it equals an id of a source, compared as the protocol
library parses a notified address; a sub-resource's address, and one no source holds, is
dropped. One source's call never returns another source's notices, on the same
connection or another.

**Replicas.** Sessions and what they remember are memory of one worker process. Each
replica opens its own session for a connection it is asked to watch, so a server sees at
most `watch_sessions` sessions a replica, and a notice reaches only the replica that
holds the session. `resumed` is `false` for a call that starts the watch on the replica
that answers it: the source's first call there, the first after its lease passed, after
another selection generation, after the session ended or after a restart. That call
could have heard nothing, so an empty `changed` beside `resumed: false` is no hint, and
no answer means that nothing changed. An id a body adds is watched from that call on,
whatever `resumed` says.

**When the worker does not watch.** `watching` is `false`, with no session left open,
when `read_limits.watch_sessions` is 0, when the profile reads through a mapped tool,
when the server advertises no subscriptions, and when the server names no session or
refuses the notification stream. The worker remembers the last two for the profile for
an hour and asks no server of it again meanwhile.

**When a session ends.** With everything it remembered: when no source is left, each
ending when its lease passes; when the connection's record is revoked, replaced or
expired, at the next keep-alive at the latest; when a call arrives under another
connection generation; when the worker's revoke route names the connection, before the
revocation reads the credential; when the server refuses the notification stream; on any
failure of the session or a spent request or wire budget; an hour after it opened; and
when the worker stops. The next call for the connection opens a new session and answers
`resumed: false`. A call whose request fails on a session an earlier call opened starts
over on a session opened with the credential the call itself resolved, so a token the
connection has since replaced answers no `reconnect`; a failure on the call's own
session is the call's answer.

**Capacity.** A call holds one read slot of the worker while it runs, and the session it
leaves open holds none. The worker keeps at most `watch_sessions` sessions (32 by
default, 256 at most), 8 sources a session and 240 ids a source; past the first two a
call is `overloaded` and changes nothing. A call past its deadline answers `timeout`
between two upstream requests or before its answer, keeps what it subscribed and what
its source remembers, and the source's next call subscribes the rest. The watch statuses
are those of a [live read](#live-read-statuses).

**What Loom asks.** At each turn of a `selected_refresh` registration, before it decides
which copies are due, the sync pass sends one watch call: the registration's source id,
its selection generation and its selected ids in stored order. A `snapshot` is read
once and a `live` registration keeps no copy, so neither asks, and a paused registration
takes no turn. The call is sent only while the authority a read needs holds, read as the
turn reads it: the collection's approval and the owner's worker account are current and
the owner's standing holds; `require_current` reads the registration and that authority
again after the reply. When a check does not hold no call is made, and the turn decides
what the loss means where it reads the authority for its own requests. The call takes one
slot of the channel's sync share, the one a turn's copies and checks use, under the
channel's deadline. Its grant expires two seconds before that deadline (after 8 seconds
at the default), so the worker, whose own deadline is the grant's expiry at the latest,
answers `timeout` for a slow server while Loom still waits. A selection of more than 240
ids, or whose JSON array is past 524,288 bytes, sends no call.

**The lease.** Twice `LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS`, at most 3,600
seconds, so the worker is still watching when the next pass asks. With an interval of
3,600 seconds or more no lease outlasts the interval: the worker would forget the
source, with what it heard, before the next pass asked, and each call would start a new
watch and answer no notice. Loom then sends no watch call, and every resource is read at
its interval.

**What a notice does.** A selected id the answer names is due for a read of its text in
that turn, whatever its interval or its wait, after the resources without a copy and
before the other stored copies. That read is a refresh like any other: it spends the
pass's document bound, an unchanged digest writes nothing, and a denial, a timeout or an
`unsupported` answer is handled as a refresh's is. A read the bound holds back waits for
its interval, and the hint is gone. The notice itself never retires a copy, never moves a
copy's confirmation time and never records a listing: only the read's own answer does
what a read's answer does. An id outside the selection is ignored. `list_changed` is
read for its type and changes nothing, since a registration's selection is fixed. A
refusal of the call, `watching: false` and an answer that names nothing leave the turn
to its intervals. After a call the worker gave no answer, because the channel's deadline
passed or the connection failed, the pass sends that worker no other watch call, so a
worker that hangs costs a pass one deadline and not one a source. A `timeout` or
`unavailable` the worker answers most often names one account's server and ends nothing:
the pass still asks the worker for its other sources, and a server too slow for the call
costs one deadline for each source read through it, as each read of it does. The worker
cuts no request in flight: one still running at the grant's expiry has at least the two
seconds before the channel's deadline to end, one on a worker clock a second behind. A
request that runs past that deadline, as one the server leaves unanswered does at the
default `request_seconds`, makes the call read as no answer, and the pass sends the
worker no other watch call.

**Replicas of Loom.** Loom keeps nothing of a watch between passes. The set of workers
that gave a pass no answer lives in that pass, in one process. A notice heard by one
worker replica is answered only by that replica, so a hint can arrive a pass late or be
lost with a worker restart, and the interval refresh reads the resource either way.

**What is shown.** A turn that read at least one named resource records the time it
asked for the notices as `hinted_at`, in the source's sync state rows of
`loom.code_index_state`: the namespace's row beside its status and times, and the row
under the source's mirror. The value is a time and nothing else. The namespace's row
keeps it until a later turn records a newer one.
`knowledge.source.list` and `knowledge.source.inspect` answer it as `worker.hinted_at`
to the registration's owner with the writer role and to a namespace administrator, in a
request that serves a private source: `""` when no turn read early, and `null` to
everyone else.

**Rolling upgrade.** A worker build or a proxy configuration without the route answers
`404`, which Loom reads as `denied`: no notice is heard and the turn goes on by its
intervals. A Loom build without the call sends none, so the worker's lease passes and
its session ends; it rewrites the namespace's state row without `hinted_at`, so the time
is answered empty until a notice next makes a turn read early. No stored value changes
meaning.

## Account enrollment

An authenticated owner selects an externally provisioned connection. Loom issues a short
challenge for its exact organization, owner, worker, profile, nonce, opaque connection ID
and generation, and records it under the collection whose approval it checks; neither the
challenge the worker receives nor its signed statement names the collection. The worker
signs its statement about the current account with its enrollment key. Neither the challenge
nor the statement includes the token or endpoint, and the statement carries opaque
connection metadata only. Loom verifies the statement, checks the approval again under the
same store locks as it consumes the challenge, and never uses an enrollment statement to
authorize a read. An enrollment that fails after its challenge was issued spends that
challenge, so the owner can usually retry at once; a spend that fails leaves it to expire. A
newer connection generation replaces older authority without erasing a copy or moving it to
another account, and a retired generation cannot be restored by replaying a statement. Team
readers enroll their own accounts separately for the selected source. A statement may attest
the account's resource realm as a digest, which team access requires; the bundled source
worker attests one for a connection record that declares a realm. The digest keeps the realm
itself off the wire, but anyone who can read the account rows can confirm a guessed realm.
Loom keeps the digest an account was first enrolled with, so a connection ID cannot gain,
change or lose a realm.

The experimental
[`knowledge.source.worker_enroll`](../reference/operations/knowledge.md#knowledgesourceworker_enroll)
runs this enrollment for the caller. It names the collection, the worker and profile
digest the collection approves, and the opaque connection ID and generation the operator
gave the caller for their worker account; the owner is always the authenticated caller.
The caller needs the viewer role in the collection, the role a live read needs, since a
linked account serves only its owner's live reads there, and the same protected session
under their own sign-in as an approval; it refuses a token whose write scope leaves the
collection out and tokens restricted to one user or session. The approval must be active
with at least one mode the routes file still provisions. The caller check runs again
before the worker request and after its reply. Each write transaction reads the erasure
ledger, as an approval does, and locks the approval row. A link answers `ok` with the
connection ID and generation only. `denied` covers every refusal of the caller, a
statement that does not match, an approval that changed meanwhile and a connection ID
that another account or collection holds, so it shows nothing about them. `overloaded`
means the caller's own enrollment of this account is still in flight, this Loom
process's two enrollment slots for the worker are taken, or the worker answers that it
is busy. `timeout` means the worker did not answer in time or the enrollment ran past 29
seconds, a second before the 30 seconds its challenge lives. Both may be retried as they
are. `unavailable`, answered only once the caller check passes, means the deployment has
no routes file or Postgres authority, the collection does not approve the profile, the
worker has no enrollment key, or the worker failed to answer.

The experimental
[`knowledge.source.worker_accounts`](../reference/operations/knowledge.md#knowledgesourceworker_accounts)
shows a member what to link and which account to register a source on. It pages, up to
50 at a time and ordered by worker and digest, through the profiles the routes file
provisions for the organization that the collection actively approves with at least one
mode the provision still allows. Loom reads the collection's active approvals in that
order and keeps each one whose profile the routes file still provisions, so a page costs
reads in proportion to the collection's approvals, not to the size of the provision.
Each entry gives the approved modes and team access within that provision, whether the
worker has an enrollment key, and the caller's own account on the profile: whether it is
linked, its connection ID and its generation as exact decimal text, `0` when the caller
has none. `authorization` says who creates an account on the profile: `person`, by
connecting it in a browser, for a profile the routes file marks `person_authorization`,
with `connect_url`, the collection's Library on the deployment's public address (a
relative address when none is set); `operator` otherwise, by provisioning a connection
to enroll. When the caller holds several accounts on one profile, the entry shows the
linked account written last, else the account written last. A member never sees a
profile the collection does not approve, an approval generation, or another subject's
account. The caller check is the one `knowledge.source.worker_enroll` runs, and it runs
again after the reads. It refuses tokens restricted to one user or session. `denied`
means what it means for `knowledge.source.worker_enroll`. `unavailable` means only that
the deployment has no routes file or Postgres authority, or that the runtime stopped
during the read. Where an enrollment would answer `unavailable` because the collection
does not approve the profile or the worker has no enrollment key, this list answers
`ok`, with the profile left out or with `enrollment_configured` false. The cursor is the
last entry shown, and a next page is returned exactly when another listed profile sorts
after it.

## A person's own authorization

The bundled source worker can run an authorization-code grant with PKCE for a person,
through a profile whose operator reviewed every address and value the grant uses
([the worker's contract](mcp-source-worker.md#enrollment)). The flow keeps the
credential on the worker's side of the boundary:

- **What the worker does.** On a signed start grant it answers the address the person's
  browser opens, built from the profile's reviewed authorization endpoint, client,
  redirect address, scopes and audience, the issuer's `state` and a challenge. On a
  signed finish grant that carries the code the browser brought back, it creates the
  connection's binding record in its secret mount, redeems the code at the profile's
  reviewed token endpoint and stores the token beside the binding.
- **What the worker holds.** The state key, the profile's client secret and, in its
  mount, the binding record and the token record. It holds no pending state between the
  two calls: the code verifier is derived from the grant's nonce under the state key, so
  a code without the worker's key cannot be redeemed.
- **What Loom sees.** The address and the code, which pass through it, and the worker's
  answers: an address with a key id, then a status with the connection's generation.
  It never sees the token, the code verifier or the client secret, and it stores none
  of them. The binding names the organization and the owner the issuer signed into the
  grant; the worker takes neither from the authorization server.

A connection the worker wrote is linked to a Loom account by an
[enrollment](#account-enrollment), like one an operator provisioned, and a read of it
needs a grant like any other. The worker serves the two routes only to a holder of the
issuer's grant key. Loom calls them from two HTTP routes of its own, which bind the
consent to the signed-in person who started it. They are not registry operations: a
browser flow with a cookie has no place in the operation transport, and an agent cannot
consent for a person.

`POST /v1/worker-connect/start` takes the caller's bearer token and
`{org, namespace, worker_id, profile_digest}`. The caller is checked as an enrollment
checks them, the collection must approve the profile, and the routes file must mark it
`person_authorization`. Loom mints the connection ID, a nonce, a state and a cookie
value, asks the worker for the address with a start grant, checks that the answer is an
`https` address carrying that state, checks the caller and the approval again, and
answers `{"status": "ok", "authorization_url": ...}` with the cookie. Every refusal, of
the caller, the approval, the profile, the worker or the store, answers
`{"status": "unavailable"}` and stores nothing, so a caller outside the collection and a
profile that is not provisioned read alike.

- **The pending entry.** One Keeper claim for each start, on the store the native
  connected-account flow uses, keyed by the SHA-256 of the state and alive 600 seconds.
  It holds the organization, the subject, the collection, the worker, profile and
  connection IDs, the nonce, the worker's key id, the approval's generation and the
  SHA-256 of the cookie value. It holds no state, cookie value, code, verifier or
  credential, and nothing is kept in process memory, so a start on one replica finishes
  on another.
- **The cookie.** `loom_worker_connection_` and the first 16 hexadecimal characters of
  the state's SHA-256; `HttpOnly`, `SameSite=Lax`, `Max-Age` 600, path
  `/v1/worker-connect/finish`, and `Secure` when the deployment's public address is
  `https`.
- **The redirect address.** The operator sets the profile's reviewed redirect address
  to `<the deployment's public address>/worker-connect/callback`, a dashboard address.
  The page there posts what the authorization server returned to the finish route with
  the person's token. Neither route nor that address opens a trace span.
- **The dashboard page.** The dashboard takes `state`, `code` and `error` out of the
  address in its first effect, before any request of its own leaves, and leaves the bare
  path there. It keeps the values in memory for that page load alone, in no browser
  store, cookie or history state, and posts them once: `{state, error}` when the address
  held an `error`, else `{state, code}`. An address with no `state`, with neither a
  `code` nor an `error`, or with a `state` or a `code` past the route's bounds is not
  posted. For `connected`, `declined` and `unavailable` the page is replaced with the
  Library of the answered collection, its Sources section open, where the result is
  said once; `expired`, an answer with no collection and a failed request end on the
  page. The values go with the page: a person whose sign-in loads the dashboard again
  starts the connection again. The page at that address answers
  `Referrer-Policy: no-referrer`, so no request the page causes, its own scripts and
  styles included, carries the address as its referrer.

`POST /v1/worker-connect/finish` takes the caller's bearer token, the cookie and
`{state, code}`, or `{state, error}` for a declined consent. Any other body answers 400
`{"status": "invalid"}` without echoing it. The request is private work, as the native
callback is, so the code reaches no event row, log line or span. A finish answers 200
with one of four words, and deletes the cookie when it spent the entry:

| `status`      | Meaning                                                                                                                                                                                                                            |
| ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `connected`   | The worker redeemed the code and stored the token, and the account is linked at generation 1 for the caller. One `worker_account.connected` audit row names the worker, profile and connection IDs.                                |
| `declined`    | The body carried `error`. The entry is spent and nothing is sent to the worker.                                                                                                                                                    |
| `expired`     | No live entry is the caller's: none for the state, one of another subject or organization, a missing or different cookie, or a state another request spent first. The entry is left for its owner, and no `namespace` is answered. |
| `unavailable` | The entry is spent and no account is linked: the caller's standing or the approval changed since the start, the routes file no longer marks the profile, the worker refused or failed, or the link failed.                         |

`connected`, `declined` and `unavailable` carry `namespace`, answered only to the
subject who started the flow in it. The entry is read, checked and only then spent, so a
request without the cookie cannot spend another person's attempt, and it is spent before
the worker is asked. Standing is read from the finish's own token, never from the
cookie: the caller and the approval are checked as in the start, the approval's
generation must be the entry's, and one transaction of the account store reads the
erasure ledger, locks the approval row and writes the account's row, all before the
worker is called. That row is the account at generation 1, inactive, with the caller's
agent, session, actor and source class and the deadline of its link (`link_until`), 120
seconds ahead on the Postgres clock. The transaction commits before the grant that
carries the code is issued: a finish whose row is not committed sends no code and
answers `unavailable`. The account is then linked through the same enrollment
`knowledge.source.worker_enroll` runs, whose consume activates that row, sets its
verified resource realm and clears the deadline, only while the deadline is ahead. While
the deadline is set the row is not an account to its owner: the member page and a
disconnect leave it out, and a live read, a source registration and a reader link refuse
it as they refuse any inactive account. An enrollment at any other generation does not
activate it.

A worker call or a link that answers `overloaded` is made again with a fresh grant after
a random wait of 100 to 300 ms, until 10 seconds after a start arrived and 30 seconds
after a finish arrived; past that the answer is `unavailable`. The repeat is safe: the
worker refuses `overloaded` before it writes, and its finish answers `ok` for a binding
whose token it already stored. A finish reads the caller, the approval and the erasure
ledger again before each grant that carries the code, so a role removed during a wait,
or an erasure that may reach the collection started during it, hands over no code. A
repeat finds the row its first attempt wrote and keeps its deadline. An erasure of the
collection that starts while the worker's call is in flight finds that row: it asks the
worker to delete the connection's token and deletes the row, and the link is refused.
A deployment with no routes file, without the Postgres knowledge authority, with
authentication off or with mirrored sources off answers `unavailable` to a start and has
no entry for a finish to find.

The worker refreshes a token that is about to expire at the profile's reviewed token
endpoint when a read loads it. A refresh rewrites the token record alone: the binding
record is not written, so the connection's generation, the Loom account and its sources
with their stored copies stay as they are, and Loom takes no part in it. A refresh the
authorization server refuses ends the token: the account reads `reconnect` until the
person authorizes again.

## Source registration

Two experimental operations let a collection writer register a live source on their own
linked account: the role `knowledge.source.add` needs for a source on the caller's own
account, since a registration writes the collection's source registry.
[`knowledge.source.worker_preview`](../reference/operations/knowledge.md#knowledgesourceworker_preview)
names the collection, the source name, the worker and profile digest the collection
approves, the opaque connection ID of the caller's account linked there, the mode, and
the exact ordered selection of at most 240 resource identities. Loom resolves the
collection's current approval within the routes file and the caller's active account
under it, checks the collection, the erasure ledger, the name and the quotas as
`knowledge.source.add` does for a source on the caller's own account, mints the source
ID and runs the selection proof through the worker. It writes nothing. It answers the
reader policy, whether Loom stores a copy, what the mode reads and keeps, the
selection's size, a fingerprint of the registration, the proof's grant sealed under the
deployment's root secret as opaque `evidence`, and when that evidence expires, at most
300 seconds after the proof's oldest check.

[`knowledge.source.worker_register`](../reference/operations/knowledge.md#knowledgesourceworker_register)
takes the same fields with the fingerprint and the evidence. Any server process may
answer it: it opens the evidence, which names the source name and the source ID the
preview minted, and refuses one it did not seal or sealed for another name. Under the
namespace's source lease it checks the collection, the erasure ledger, the name and the
quotas again, then the caller. In a Postgres authority transaction that holds the
namespace's knowledge lock shared, it reads Postgres's erasure ledger, then the approval
within the routes file and the account with their rows locked, and recomputes the
registration from what it read. The evidence must bind the same organization,
collection, account and its generation, approval generation, ordered selection and
source ID, and must not have expired; the recomputed fingerprint must equal the
preview's. It then writes the source row as a worker registration
(`mcp_worker_source.encode_worker_source`) with the owner as `owner_subject` and
`created_by`, through the one store writer that writes an active worker row, and answers
the source ID and name only. The transaction ends once the write has landed or can no
longer land: when the insert answers, at once, and when it raised with its send
unanswered, only once that send can no longer run, at most the source lease's TTL and
its send bound later, however the request ends. Owner erasure deletes the owner's
accounts under that knowledge lock taken exclusively before it reads the registry, so
either it removed the account first and the registration answers `denied`, or it waits
behind the transaction and its registry scan finds the row. A wait that outlasts its
statement timeout answers 503 with nothing deleted, and a retry finds the account and
erases it. That hold has a cost, for up to the source lease's write bound plus the send
bound after an unanswered insert: owner and namespace erasure of the collection wait
behind it or answer a retryable 503; Postgres queues new shared requests for the
knowledge lock behind a waiting exclusive one, so the collection's enrollment and
approval writers can stall for up to their statement timeout on each attempt; and the
source lock stays exclusive, so live reads of every source in the collection wait or are
refused. It is accepted because it follows only a ClickHouse insert that went
unanswered, it is bounded, every refusal it causes may be retried, and erasure needs it:
a fence released sooner lets an erasure miss a row that lands later.
`knowledge.source.live` serves the source to its owner from then on. The registration's
audit row records the caller. Its owner or the namespace's administrator removes it with
`knowledge.source.remove`, namespace retirement writes it inactive, and its owner's
erasure deletes it ([document sources](document-sources.md#erasure-and-audit)).

`knowledge.source.list` and `knowledge.source.inspect` describe the registration in its
`worker` entry. Every reader of the namespace sees its `mode`, `interval_seconds` and
`resource_count`, but never the resource ids. Its owner, while they still hold the
writer role there, and the namespace's administrator also see `worker_id` and
`profile_digest`. Only the owner sees `connection_id` and `connection_generation`
(exact decimal text), since they name the owner's account. A listing reads the caller's
grants and subject once, and only when it holds a registration. A failed read withholds
only the fields it gates, and this entry marks the request as serving private detail
only when it carries them; `knowledge.source.inspect`'s mirror plan marks a request on its
own whenever the namespace has active mirrored sources. The entry carries no approval
generation, route or credential, and it is `null` for every other source, including one
assigned to a worker subject.

A registration with `team_access` has the `current_team_access` reader policy and is
described in [Team sources](#team-sources); every other one has `owner_only`. An owner-only
`snapshot` or `selected_refresh` registration, the latter with its `interval_seconds` (300
to 86400), answers `unavailable` unless `LOOM_KNOWLEDGE_SOURCE_WORKER_COPIES_ENABLED` is on,
since only then does the sync keep its copy. Both operations answer one `status`. The caller
check of [Collection approvals](#collection-approvals) at the writer role runs first;
`denied` covers its refusal, an account the caller has not linked there, an erasure that may
still reach the collection and a proof the worker refuses, so it shows nothing about other
collections or accounts, and `unavailable` comes only after it: no routes file or Postgres
authority, no active approval with a provisioned `live` mode, or a worker that failed to
answer. `name_taken` means an active source, or a removed worker source, holds the name; any
other refusal the add makes of a new source is answered as the add answers it. The preview's
`overloaded` means a proof on that worker is already running on this server process, or the
worker itself is at capacity (it answers 429; the bundled worker's per-org limit is shared
by every Loom process, live reads and the org's other collections, and its total by every
org it serves), and `timeout` that the proof ran past its deadline; both may be retried. The
registration answers `stale` when the evidence is not one this deployment sealed for that
name, has expired, or no longer matches the current approval, account or selection, or when
the fingerprint differs; the caller previews again. Its `overloaded` means another change to
the collection's sources holds the lease, or that a writer holds the account or approval
row. A worker source counts with connected sources, as a source on a person's own account,
toward the namespace's and the person's quotas. Both refuse tokens restricted to one user or
session.

### Replacing a selection

The owner of a registration changes which resources it holds with the same two operations
and one more field, `replaces`: the ID of the source, which `knowledge.source.list` and
`knowledge.source.inspect` answer as `worker.source_id` to the owner alone, with
`worker.team_access`. The source keeps its ID, its owner and its creation time, so an owner
erasure whose cutoff covered the registration still covers it, and the copies of the
resources that stay are not read again. Only the selection changes: the worker, the profile,
the account, the mode, the interval and team access must be the source's own, and a change
of any of them is a removal and a new registration.

With `replaces`, the preview mints no source ID and checks neither the free name nor a
source quota, since the name is held and no source is added. It checks the collection and
the erasure ledger as a registration does and reads the active source of that name. The row
must decode as a source worker's registration, its ID must equal `replaces`, its owner must
be the caller's verified subject, and its worker, profile digest, connection ID, mode,
`interval_seconds` and team access must equal the request's. Anything else answers `denied`,
the word a name that holds no source gets, so a caller who does not own the source, an
administrator included, learns nothing about it. The proof then runs for the held source ID
at the selection generation after the held one, and each of its authority checks reads the
registration again: one written since answers `denied`. The plan must equal the held
registration in every field but the selection generation, so an approval or an account
whose generation moved since the registration is not taken up by an edit; that too is
`denied`. A paused source's plan is paused. The answer adds `adds`, `removes` and `keeps`
(how many resource ids the new selection adds to, takes from and shares with the held one),
`team_links_end` (true for a team source: a member's link is bound to the selection
generation, so each member links again with `knowledge.source.worker_link`) and `retiring`
(how many stored copies the new selection does not hold; 0 for a `live` source and for a
collection without a mirror).

The registration takes the same `replaces`, fingerprint and evidence. Under the source
lease it answers `stale` when the evidence is for another source ID than `replaces`, and
`denied` when the held source fails the preview's checks. Evidence for the held generation
whose selection is the held one is the same registration sent again: it answers `ok` as the
first time and writes nothing. Evidence for any generation but the one after the held one
is `stale`: another replacement landed. Inside the authority transaction the plan is
confirmed against the held source's ID, the next generation and its pause flag, so a source
paused, resumed or otherwise written since the preview fails the fingerprint and answers
`stale`. The write is one new version of the row through the one writer of an active worker
row, with the plan's registration and selection and the held ID, creation time and creator.
The answer carries the held `source_id` and `name`, `retiring` and `copies`: `retiring` when
stored copies fall outside the new selection, `kept` when none does and at least one is
stored, `none` when nothing is stored. Nothing is queued: the source's next turn retires
those copies ([Stored copies and refresh](#stored-copies-and-refresh)). A stored copy's read
grant of the generation before the change is refused by the binding check of its
confirmation, and a member's link of that generation by the team read's own check.

### The registration's access rule

`knowledge.source.list` and `knowledge.source.inspect` state who reads a registration in
`access_rule` ([who reads a source's copies](../features/knowledge.md#who-reads-a-sources-copies)),
to every reader of the namespace. One function computes it from the stored registration
and four switches (`worker_access_rule` in `server/knowledge/domain/mcp_worker_source.py`,
which `access_rule` calls for a row that decodes); it reads no other row. The first line
that matches gives the rule:

| Registration                                   | Deployment           | `reader_policy`       | `reason`               | `stores_copy` |
| ---------------------------------------------- | -------------------- | --------------------- | ---------------------- | ------------- |
| any                                            | sign-in off          | `unavailable`         | `auth_off`             | `null`        |
| paused, `live`                                 |                      | `unavailable`         | `worker_paused`        | `false`       |
| paused, `snapshot` or `selected_refresh`       |                      | `unavailable`         | `worker_paused`        | `null`        |
| `live`                                         | mirrored sources off | `unavailable`         | `mirrored_sources_off` | `false`       |
| `owner_only`, `live`                           |                      | `owner_only`          |                        | `false`       |
| `owner_only`, `snapshot` or `selected_refresh` | copies on            | `owner_only`          |                        | `true`        |
| `owner_only`, `snapshot` or `selected_refresh` | copies off           | `unavailable`         | `worker_copies_off`    | `null`        |
| `current_team_access`, `live`                  | team reads on        | `current_team_access` |                        | `false`       |
| `current_team_access`, `live`                  | team reads off       | `owner_only`          |                        | `false`       |
| `current_team_access`, `snapshot` or a refresh |                      | `not_stated`          |                        | `null`        |

Mirrored sources, copies and team reads are `LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED`,
`LOOM_KNOWLEDGE_SOURCE_WORKER_COPIES_ENABLED` and
`LOOM_KNOWLEDGE_SOURCE_WORKER_TEAM_READS_ENABLED`. `limits` is empty on every line, and
`later_matches` is `false` beside every stated policy: a registration names exact
resources and no mode adds one. The rule names a reader only where a read of theirs is
served: every live read needs mirrored sources, and with team reads off a team source
is its owner's alone, since the owner's own live read does not depend on that switch.
A row that does not decode as a registration (no worker registered it, its payload is
malformed or oversized, or its mode is one this build does not know) answers
`not_stated` whatever the switches. The rule and the sync ask one predicate,
`copy_kept`, whether a copy is kept, so `stores_copy` is `true` exactly where the sync
writes one ([stored copies and refresh](#stored-copies-and-refresh)). A `snapshot` or
`selected_refresh` registration that is paused, or whose copies are off, answers
`null`: the sync refreshes no copy of it, and one written earlier stays in the mirror,
unserved.

## Team sources

A writer shares a `live` source with the collection by registering it with `team_access`.
The preview and the registration answer `unavailable` for it unless
`LOOM_KNOWLEDGE_SOURCE_WORKER_TEAM_READS_ENABLED` is on, the routes file provisions the
profile's `live` mode with team access, the collection's approval has team access, and the
owner's account attests a resource realm. A `snapshot` or `selected_refresh` registration
with `team_access` answers `unavailable` whatever the settings: a team source keeps no copy.
The preview's disclosure says that another member reads only through their own account. The
owner reads the source as an owner-only one.

Another member reads it through their own account only. The operator provisions that account
for them, with their own upstream credential and the realm of the owner's account ([source
worker](../../source_worker/README.md)). The member enrolls it in the collection on the
source's worker and profile with `knowledge.source.worker_enroll`, then links it to the
source with the experimental
[`knowledge.source.worker_link`](../reference/operations/knowledge.md#knowledgesourceworker_link),
which names the collection, the source name and the account's connection ID. The caller
check is the one `knowledge.source.worker_enroll` runs, at the viewer role. Then Loom reads
the source row and requires an active, unpaused `live` registration with the
`current_team_access` policy that the caller does not own, whose profile the routes file
still provisions for team reads, and the owner's standing. It runs the caller check again.
In one Postgres authority transaction that holds the namespace's knowledge lock shared, it
reads the erasure ledger, then the approval, the owner's account and the caller's account
with their rows locked. The approval must be active, approve `live` with team access and
carry the registration's generation. The owner's account must be active at the registered
generation. The caller's account must be active on the same worker and profile, with the
same resource realm as the owner's. Loom then writes the caller's link
(`loom.mcp_worker_source_readers`) at the source's selection generation, naming that account
and its generation. It answers `ok` with the link's generation; the same link sent again is
answered as it stands, so reads in flight keep their scope, and a link after the reader
enrolled a newer account generation replaces the old link. `denied` covers every refusal of
the caller, of the source and of either account, a realm mismatch included, so it shows
nothing about other subjects' accounts. `overloaded` means a writer holds a row it reads, or
another link of the caller's landed first; either may be retried. `unavailable` comes only
after the caller check: the deployment has no routes file or Postgres authority, or serves
no team reads.

A linked reader reads the owner's exact selection live with `knowledge.source.live`, which
checks for every read and frame: the reader's standing; that the deployment serves team
reads; the `current_team_access` policy; the reader's active link at the source's selection
generation; the reader's and the owner's accounts, active at their generations on the
source's profile, with the same non-empty realm; the owner's standing; and the approval with
team access at the registered generation. Only then does it check the selected resource, so
a member without that authority gets the same `denied` for a selected and an unselected ID.
The worker reads with the reader's own connection; the owner's account answers no request
made for a reader. A reader sees only what their own upstream account returns, and never
another reader or the owner's connection. The owner's standing is checked as the reader's
is, before the worker request, after its reply and before each frame of the response, so a
revocation of either stops the next frame. Its directory reads are those of a copy turn, and
its writer grant is read through the alias cache, as the reader's role is, so a grant held
under a departed alias counts for at most `grant_cache_ttl_seconds`.

[`knowledge.source.worker_unlink`](../reference/operations/knowledge.md#knowledgesourceworker_unlink)
ends a link. A member unlinks their own, the link under their sign-in subject; a collection
administrator unlinks any reader's by naming any verified spelling of them, ASCII letters in
any case, which ends that reader's team reads without changing the approval, whose every
write moves its generation and so ends every registration on the profile. Loom reads every
spelling the directory verifies for the named reader, and an administrator ends the links
under every one. A member among them is that reader and ends only the link under their own
subject, since one verified email may tie two accounts; any other member is refused. The
caller check runs again after the source read. In an authority transaction as above, Loom
finds the source's active links whose subject is one of the spellings to end, folding ASCII
letters only as the directory does, and writes each inactive, comparing its generation; a
link that changed meanwhile answers `overloaded`, which may be retried. It answers `ok` once
none of those links is active, whether or not this call removed it, even while team reads
are off, and `denied` for a caller who may not unlink that reader, a name no worker source
holds, or an erasure that may still reach the collection.

A team reader's reads stop at the next check when any of these happens: the reader unlinks
or is unlinked, loses the viewer role, is deactivated, or has a token revoked; the operator
revokes or changes the reader's connection record, which the worker refuses or Loom's
generation check refuses; the reader's upstream access ends, which the worker answers
`denied`; the owner loses standing; the administrator turns team access off or revokes the
approval; the source is removed; the operator turns
`LOOM_KNOWLEDGE_SOURCE_WORKER_TEAM_READS_ENABLED` off. A SCIM deletion of the reader removes
their accounts and links in every namespace, and one of the owner removes the registration
([Worker account stores](#worker-account-stores)).

## Command line

`loom knowledge source worker-profiles`, `worker-approve`, `worker-accounts`,
`worker-enroll`, `worker-link`, `worker-unlink`, `worker-disconnect`, `worker-resources`,
`worker-capabilities`, `worker-preview` and `worker-register` call these eleven operations
on a running server with the CLI's token, as an SDK caller does
([CLI reference](../reference/cli.md)). Each
prints the answer as JSON and exits 1 when its `status` is not `ok`. `worker-capabilities
--namespace <ns> --worker-id <id> --profile-digest <digest> --connection-id <account>`
prints [what the server supports](#what-a-server-supports) instead, one `key: word` line
for each of the eight keys in a fixed order; `--json` prints the answer. `worker-resources
--namespace <ns> --worker-id <id> --profile-digest <digest> --connection-id <account>`
lists one page of the caller's own account, or searches it with `--query <text>`, and
prints a line a resource instead: the id, a tab and the title, each control character
and Unicode line or paragraph separator of either as a space. Standard error then says `more: --cursor <cursor>` when
another page follows, "This list may not be everything." when none follows and the page
is not complete, and "No resource matches." for an empty page; `--json` prints the
answer. The ids are what `--resource` takes. `worker-disconnect --namespace
<ns> --worker-id <id> --profile-digest <digest>` prints one sentence for its `credential`
word instead, one more when sources that read through the account keep stored copies,
and also exits 1 for `pending`, so a script runs it again. `worker-connect --namespace
<ns>` reads one page of `knowledge.source.worker_accounts`, with the paging flags
`worker-accounts` takes, and calls nothing else: a connection is started in the browser
that will finish it, where the start sets its cookie. It prints a line for each profile
of the page whose `authorization` is `person`: the worker id, the profile digest,
`connected` or `not connected`, and the `connect_url`, joined to the server URL when
the answer's address is relative, tab-separated. Standard error says "No profile on
this page lets a person connect their own account." for a page with none, and `more:
--after-json <cursor>` when another page follows. `loom knowledge source live
--name <source> --resource <id>` calls `knowledge.source.live` and prints the document in
words: its status, title and link, an empty line and the text; `--json` prints the
answer. It writes nothing to disk.

The server answers these operations only to a call that declares session protection. A
command declares when its standard output is a terminal and it does not run as a workload
agent (`LOOM_CLIENT_ID` with a workload token): a person reads the output and the process
ends with nothing left to send. A host that sets `LOOM_SESSION_PROTECTION` decides
instead: `v1` declares, whatever the output is, and any other non-empty value does not.
Piped or redirected output does not declare, whatever standard error and standard input
are. A call that did not declare and is answered `denied` or `unavailable` says so on
stderr after its status line: "This call declared no session protection (its output is
not a terminal, it runs as a workload agent, or LOOM_SESSION_PROTECTION holds another
value). A host that enforces session protection sets LOOM_SESSION_PROTECTION=v1." An
answer printed in words that carries the server's `mirrored: true` is followed on stderr by
"This answer holds text from a private source."; JSON output carries the field.

The preview and the registration take the selection as repeated `--resource <id>` flags,
in the order given, or as a JSON file (`--selection-file`), one of the two. Preview and
registration are two commands with no redirect between them, since redirected output does
not declare:

```bash
loom knowledge source worker-preview --namespace docs --name handbook \
  --worker-id <worker> --profile-digest <digest> --connection-id <account> \
  --mode live --resource <id> --save preview.json
loom knowledge source worker-register --namespace docs --name handbook \
  --worker-id <worker> --profile-digest <digest> --connection-id <account> \
  --mode live --resource <id> --preview-file preview.json
```

`--save <file>` writes an `ok` preview's answer to a new file with mode 0600 and prints a
summary: `status`, `selected`, `reader_policy`, `stores_copy`, `disclosure`, `expires_at`
as a time and `saved`. The fingerprint and the evidence stay in the file, which holds no
source text. A path that exists, `-` or a directory that does not exist is refused before
any request (exit 2), and a file that appeared meanwhile is kept (exit 1): a saved preview
is never replaced, because its evidence expires and a newer file under the same name would
hide which preview a registration used. Any other status writes nothing, and a write that
fails leaves no file (exit 1), so the same path can be given again. The registration reads
the fingerprint and evidence from that file (`--preview-file`).

Both take `--replaces <source id>` to replace the selection of the caller's own source;
the answer is printed or saved as without it, and stderr adds the preview's counts
("Adds 2, removes 1, keeps 3; 1 stored copies will be
removed.", and for a team source "Members who linked this source must link it again."), the
registration's sentence for its `copies` word, and for a refusal why: `denied` says that
only the selection changes, and `name_taken` that the server that answered does not replace
selections.

## Worker account stores

The Postgres tables hold collection approvals, worker accounts, their enrollment
challenges and team reader links. Each row holds scoped identity, provenance, opaque
bindings, generations and, for a challenge, its expiry; none holds a credential or an
upstream endpoint. Issuing a challenge removes its connection's consumed and expired
ones. Account revocation keeps its generation fence until erasure. A restore relies on
that: an account row stays, active or revoked, until an erasure deletes it, so after a
ClickHouse restore a registration whose account row is absent is one to remove again.

A member ends their own accounts on one profile of a collection with
`knowledge.source.worker_disconnect`, which names the worker and the profile digest and
no connection or person: the accounts are read by the caller's own verified subject, so
an earlier connection of the same person is reached too. The disconnect has two halves
that fail apart, and Loom's comes first:

- **What Loom writes.** In one authority transaction that holds the namespace's document
  lock shared, each active account is locked, read again and revoked at the generation
  that read found, with the caller's agent, session, actor and source class. From that
  commit no live read, frame delivery or link check uses the account, whatever the
  worker does. One call takes 32 accounts, active ones first. A collection an unfinished
  erasure may reach answers `denied`: the erasure removes the accounts itself.
- **What the worker deletes.** After the commit, and on no Postgres connection, Loom
  sends the worker one `authorize_revoke` grant for each account found, active or
  already revoked, all within 10 seconds. For a connection the person authorized, the
  worker marks its binding record revoked and then deletes every version of its token
  record ([credentials](mcp-source-worker.md#credentials)).
- **What is kept.** A record an operator wrote is not deleted. No stored copy is deleted
  and no source is retired. A live source that read through the account refuses its next
  read. A source that keeps copies stops serving them at once, since the mirror read
  gate needs the owner's account current, and its sync turns read and confirm nothing
  ([stored copies and refresh](#stored-copies-and-refresh)); the registration and the
  copies stay until the source is retired or its registration ends. A person who
  connects again gets a new connection.

The answer's `credential` is one word for every account found: `deleted` when the worker
confirmed each deletion; `kept` when a credential is an operator's record, the profile
takes no person's authorization, or the routes file no longer names the worker or the
profile (logged as `worker_credential_unreached` with the worker's id), so the operator
removes it; `pending` when the worker did not confirm every account in time or an active
account is left past the call's 32, so the caller calls again; `none` when the caller has
no account there, which changes nothing. `copies` is `kept` when an active source of the
collection reads through one of the accounts. A worker answer that is not exactly
`{"status": "ok", "credential": "deleted" | "kept"}`, a refusal or a transport failure is
`pending`, never `deleted`; `overloaded` is asked again with a fresh grant after a random
wait of 100 to 300 ms until the 10 seconds end. A row lock another writer holds answers
`overloaded`, and a caller who is no longer a member `denied`: an administrator's removal
of a member does not delete that member's token, which the owner's deletion does.

An account, its challenges and a reader link belong to an authenticated person, like a
connected account: their `subject` column holds the canonical sign-in subject, which
every key and lookup uses, and the identity tuple's `user_id` is `-`. An approval is the
collection's and names no subject; the approving administrator is its `actor`. Erasure
follows that ownership:

- A namespace erasure (`pg_knowledge.delete`) removes every row of the namespace. The
  step before it, `worker_credentials.revoke`, has each account's worker delete the
  account's token first.
- An owner's deletion, the canonical-owner lifecycle SCIM deprovisioning runs
  (`connected_accounts.stop_subjects` with `erase_owner`), removes the accounts,
  challenges and reader links of every owner the deleted user's spellings name or a
  verified alias ties to them, in every namespace of every org that holds one
  (`pg_mcp_worker_enrollment.erase_subject`), after each account's worker has deleted
  the account's token (`mcp_worker_credentials.revoke_for_owner`). It runs after the
  connected accounts are stopped and their provider revocations have run, so its failure
  cannot keep a connected account's credential live, and a retry finds the same owners.
  As for connected accounts, a row written at or after the owner's revocation cutoff is
  kept, and an owner with no revocation keeps every row. It takes each namespace's
  document lock in sorted order, which a live frame holds shared until its handoff. The
  same owners' worker sources in the source registry go next, by the same cutoff on when
  each was registered, each namespace's under its source lease and Postgres source lock,
  so a frame whose handoff follows the delete finds no source ([owner
  erasure](document-sources.md#erasure-and-audit)).
- An org's deletion removes every row of the org, after each account's worker has
  deleted the account's token (`mcp_worker_credentials.revoke_for_org`); while one is
  unconfirmed the org waits at that step ([deleting an org](cells.md#deleting-an-org)).
- A user erasure removes none: an end user's id that equals some subject is another
  principal.

An account row is the only record of where a person's upstream token is, and it is committed
before the worker is sent the code, so these erasures ask the worker to delete the token
before they delete the row (`mcp_worker_credentials.revoke_accounts`). The row of a link in
flight, with its deadline set, is paged, asked about and deleted like any other. The
accounts are read 200 at a time in connection order, a namespace erasure's by organization
and namespace, an org's deletion's by organization, and an owner's by organization and
subject under the owner's cutoff, so an account written at or after the cutoff is neither
asked about nor deleted. An account its owner disconnects while an owner's pass is between
the worker's answer and the delete is written after the cutoff and kept: it is inactive and
its token is deleted, which is what the disconnect leaves, so a read through it answers the
owner `reconnect` and the owner connects again. Each account is asked about in turn with the
`authorize_revoke` grant a disconnect sends. A row whose worker answered `deleted` or `kept`
is deleted at once, under its namespace's document lock, so a retry asks only about the
accounts not yet confirmed and an erasure of any size completes over retries. While an
account is unconfirmed the erasure fails with the retryable error `worker-credential cleanup
is incomplete; retry` and keeps every row that still names a token: an owner's deletion
stops before the owner's other worker rows, sources and copies, and a namespace erasure
records the step as failed without a checkpoint, so the recovery worker runs it again. The
namespace step stops asking after 30 seconds (`mcp_worker_credentials.REVOKE_WAIT_S`), and
the owner pass one second before the owner erasure's window
(`knowledge_connected_stop_timeout_s`) ends, or halfway through a window shorter than two
seconds. An `org_delete` pass asks an org's workers for an even share of the time left, and
at least the namespace step's 30 seconds: one share for each org at the Postgres step from
that org on, still to ask or mid-batch, and one for the orgs at the erase and delete steps,
an org that finished its batches earlier in the pass among them. A lone org can take the
whole pass, and one org's slow worker takes no more than its share, or 30 seconds where the
share is shorter, from the other orgs' steps. An org the pass reaches with less than 30
seconds left waits for the next pass and counts no round. A namespace pass that deleted rows
and left more does not count against the erasure's attempts (`CleanupProgressed`), so a
namespace that needs more passes than the attempts budget still ends; a pass that deleted
none counts, so a worker that never confirms ends the erasure abandoned. A process whose
routes file is configured and not loaded fails the same way and asks nobody. The step runs
only under the Postgres authority, and a restore replay never runs it: a worker's secret
mount is not a restored store. After a Postgres restore `loom reconcile` deletes a deleted
owner's accounts, challenges and reader links again without asking a worker.

Three kinds of account are skipped, and the delete that follows removes their rows: an
account on a profile no person authorizes, whose record is the operator's; an account
whose worker or profile the routes file no longer names, logged as
`worker_credential_unreached` with the worker's id, once for each worker and page; and
every account of a deployment with no routes file. An operator who removes a worker or a
profile from the routes file deletes its records under the worker's mount path
([source worker](../../source_worker/README.md#a-persons-own-authorization)).

A browser finish whose connection Loom did not link has its token deleted too. When the
worker answered the finish `ok` and the link then failed or was refused, or when the
worker's answer was a timeout, a failure or unreadable, Loom sends the worker an
`authorize_revoke` grant for that connection at generation 1 before it answers
`unavailable`: up to three times, 200 ms apart, for 3 seconds at most. The 3 seconds
count from the failure: a call in flight is not cut when the finish's 30 seconds for
retries end, so the failure can come after them. Loom's half goes first, as in a
disconnect. A link whose commit the finish did not hear (its answer was lost, or the
request was cancelled or timed out as it committed) may have left the account row
active, so the cleanup revokes that row at generation 1 before it asks the worker: the
account ends disconnected, not connected with no token. The cleanup waits for Postgres
one second at most: a revocation Postgres has not answered by then is given up, and one
it refused ends the wait at once. The worker is asked either way, with the rest of the 3
seconds. A row Postgres did not revoke stays active with its token deleted until its
owner disconnects it, and the worker refuses a read through it. A request cancelled once
the code was sent (the server is stopping) does the same: the cleanup runs to its end in
a task of its own, however often the request is cancelled meanwhile, and the
cancellation is raised once it is done. The 3 seconds are inside the 5 seconds a
stopping server waits for such work, and that wait covers a cleanup that has yet to
start, because a cancelled link spends its enrollment challenge first. The worker's
revocation marks or creates the revoked binding record, so a finish still running there
stores nothing that stays. Nothing is asked after `denied` or `overloaded`: a worker
that answers either left no token. Only the worker's answer `deleted` ends the cleanup
without a record. After any other outcome (three asks unanswered, the 3 seconds over, a
record the worker kept, or routes that do not name the worker or the profile or give the
profile no person's authorization) the token may stay in the worker's mount and Loom
writes one audit row, `worker_account.orphaned`, with the worker's and the connection's
ids; the operator deletes that token record.

The row of the link is removed last: once the worker answered `deleted`, or once the
audit row is written, and never before either, because until then it is the record of
where the token is. Where the worker left no token (it answered `denied` or
`overloaded`, or was sent nothing) only the row is removed. The removal waits for
Postgres one second of its own, counted after the asking. A row the link activated is
not removed: it is the account the cleanup revoked, and stays disconnected.

A link that did not complete within its deadline is undone by the
`worker_account_link_sweep` worker, which is always on under the Postgres authority.
Every 60 seconds it reads up to 32 rows, of any organization, whose deadline has passed,
oldest first, and runs the finish's cleanup for each: `authorize_revoke` at generation
1, up to three asks within 3 seconds, and the row deleted on `deleted`. On any other
outcome it writes `worker_account.orphaned` with the row's organization, namespace and
actor and the worker's and the connection's ids, then deletes the row; a row whose audit
row was not written stays for the next pass. So a row a finish could not remove (its
removal failed, or its audit row was not written) is removed by a pass. The pass links
no account: a link needs the caller's standing, read from the caller's own token.

The deadline is 120 seconds. A link lands at most about 70 seconds after its row is
written (30 seconds of hand-over retries, one worker call and one link attempt of 29
seconds) and its cleanup ends about 5 seconds later, so a pass meets no finish that
still runs, and the consume refuses a link that comes later than the deadline. A pass
with no row past its deadline reads once and succeeds. With such a row, a process whose
routes file is configured and not loaded asks nobody, writes nothing and fails the pass
with the retryable error an erasure raises; a deployment with no routes file has no
worker to ask, so the audit row is written and the row deleted. The cleanup is at least
once: two supervisors that overlap, or a pass after a finish that wrote its audit row
and did not remove its row, ask the worker again, which changes nothing there, and can
write a second `worker_account.orphaned` row for one connection.

## Stored copies and refresh

While `LOOM_KNOWLEDGE_SOURCE_WORKER_COPIES_ENABLED` is on, the sync worker keeps a
private copy of each active, unpaused, owner-only `snapshot` or `selected_refresh`
source in its collection's mirror (`source_sync_worker`), inside the same private scope
as a connected source's turn. A copy is a document at the resource's address
(`mcp_identity.resource_uri`), written by the sync actor with the source's `source-id`
tag and a permission list naming the owner alone; its metadata carries the worker's
`content_sha256` and revision, the selected resource's id as `source_document_id` and, as
`source_link`, the document's link when `display_link` accepts it (`""` otherwise). A
search hit reads the id for its `synced_from` and the link as its `source_link`. No
worker subject uploads the copy, so its metadata names none and the hit's `uploaded_by`
is `""`.

A turn reads the collection's current approval of the registration's mode and the owner's
worker account at the registered generation first; one that no longer matches ends the
registration (below). It then needs the owner's standing: an active directory account, no
revocation since the registration, and a writer grant in the collection. Each worker request
resolves that authority again as a live read does (`CurrentRead` with the `stored` purpose),
with the owner as requester: before a copy request and after its reply, and for an access
check also just before it is sent. A resource with no copy, a selected-refresh one whose
interval has passed, or one whose stored row's metadata has no `source_document_id` (the
turn's read of its copies returns that with each row), is read through the worker's live
path; a reply with the stored digest writes nothing unless the row lacks that key. A copy
written without the keys, a snapshot's included, gains them on one further read: that read
is a copy request, so it spends the pass's document bound, and the rewrite chunks and embeds
the copy again (`knowledge.upsert` embeds every write, unchanged text included). A snapshot
copy whose resource changed upstream since it was copied takes the current text on that
read, and its `copied_at` moves. A source with more such copies than the bound takes several
passes, its turns marking `pass bound reached` (the dashboard's Incomplete) meanwhile. A
copy whose rewrite the store refuses, or whose read for the keys the worker answers
`unsupported`, keeps its older text, and its entry records `refused_at`: while that is newer
than its `copied_at`, it is read again at its refresh interval from the refusal, never on
every turn, and a snapshot's is not read again for the keys alone; a `refused_at` older than
`copied_at` (an older build read the copy since, which moves `copied_at` and keeps the
entry) is ignored. A read for the keys that times out, which may be the worker's and not the
resource's, keeps the older text too and is tried again half the stale window later
(`retry_at`); the copy has its access checked meanwhile. The entry's `copied_at` is when the
stored text last matched the worker's, which an access check never moves; a search hit
serves it as the copy's `synced_from.synced_at`. A process runs up to
`knowledge_source_worker_turn_concurrency` worker sources' turns at once (default 1, one
after another), and a turn sends up to `knowledge_source_worker_copy_concurrency` copies and
checks at once (default 1, one at a time), in one channel share per worker of the two
settings' product, which Loom's live reads never wait on. Once a request ends the turn, no
new one starts; those in flight finish and their answers apply, but an upstream denial
retires its copy only when no other request ended the turn before its authority was read
again. That share guards only Loom's own channel slots: on the worker, a copy, a check and a
live read take the same `read_limits.concurrent` and `concurrent_per_org` slots. Raising
either setting is the operator's step, sized so that each worker's `concurrent_per_org` is
at least the turn concurrency times the copy concurrency plus room for the org's live reads
and setup proofs, and twice that product where a manual `loom knowledge sync` runs beside
the background pass (or a lease handover overlaps two passes); below that, live reads answer
`overloaded`, and a turn whose own request answers `overloaded` ends. Every other copy whose
access was last confirmed more than half of `knowledge_source_acl_stale_seconds` ago is
checked with `/v1/check-access`, which returns the digest only. Resources without a copy go
first, then the stored copies by oldest confirmation, in that order of starting. Copies
count against the pass's mirror document bound, each taking its place before it is sent and
giving it back when no document arrives, so the copies in flight never spend more than the
bound has left; checks count against its time alone, so a worker source's turn still starts
once other mirrored sources have used up the bound, and only its due copies wait for a pass
with room. A copy's address is fixed by its source ID and its resource.

A selection changes only through a new verified preview, by its owner, and the source keeps
its ID ([Replacing a selection](#replacing-a-selection)). Two things follow from a selection
that is fixed between replacements: every stored copy belongs to a selected resource, and a
copy's address is stable. Both still hold. The address is the source ID's and the
resource's, and a replacement keeps the ID. Every stored copy is a selected one again once
the turn that follows a replacement has swept: before anything else, and without the worker
or the directory, that turn lists every live copy the sync wrote under the source's tag and
retires each one whose address is not a selected resource's, reading the registration again
before each retirement. The sweep runs when the registration's selection generation is above
one and the mirror sync state's `worker_selection_swept` is not that generation, so a source
whose selection was never replaced pays no read for it and a replaced one lists its copies
once. It spends no place in the document bound; out of the pass's time it marks `pass bound
reached` and records nothing, so the next turn lists the copies still stored, and only a
sweep that reached the end records the generation. A resource both selections hold keeps its
copy, its address and its entry in the state (`copied_at`, `verified_at`), so no read is made
for it. An added resource has no copy and no wait, so the same turn reads it. A removed
resource's entry is dropped, since the state keeps selected resources only. A paused source
takes no turn: its removed copies are retired by the first turn after it is resumed, and
none of its copies is served meanwhile. Until the sweep, a removed resource's copy is still
stored and served to its owner. A turn that read the registration before a replacement
writes nothing after it: each write, each retirement and the turn's state are refused once
the registration is read again and differs.

Capacity: within the mirrored phase of each `knowledge_source_sync` pass, which native
mirrored sources share, a process runs up to `knowledge_source_worker_turn_concurrency`
worker sources' turns at once, in the order they were last synced, and each turn sends up to
`knowledge_source_worker_copy_concurrency` copies and checks at once. Among sources last
synced at the same time, such as those never synced, the orgs take turns, and within an org
its namespaces, so one tenant's many sources never starve another's. A native mirrored
source's turn runs alone: the phase waits for the worker turns in flight to finish before it
starts one, and starts none beside it; one past the document bound is skipped without that
wait. Once the phase is out of time or stopped, or a turn raised, no new turn starts; those
in flight finish, and a stop outranks another error. Every stored copy needs a check every
half of `knowledge_source_acl_stale_seconds`, so the copies one deployment keeps served are
bounded by the mirrored phase time in that window divided by one turn's time (Loom's
authority reads, the worker's upstream session, and the turn's own registration, standing,
listing and state reads and writes). The copy concurrency divides a turn's request time only
for a source with that many resources due; the turn concurrency overlaps whole turns, so it
also helps sources of one resource each. The turns of one namespace still write their sync
state one at a time: callers of a namespace's sources lease in one process queue for it in
order, within its wait, rather than poll the lease store against each other. Every request
in flight and every turn's own reads draw on the process's Postgres and ClickHouse pools, so
keep the product of the two settings well within `pg_pool_max_size` and `ch_pool_maxsize`: a
request that waits for a Postgres connection past `pg_statement_timeout_ms` fails its turn.
The worker's read slots, its upstream or the pools can become the limit first. It stays a
bound. Past that bound the oldest listings lapse and those copies stop being served, which
fails closed; a turn the bound cuts reads `pass bound reached`, and a source the phase does
not reach keeps its last state. A `selected_refresh` copy is read again at most once a pass
and spends the mirror document bound even when its digest is unchanged, so
`interval_seconds` is the least time between copies, not a schedule. This feature is
experimental and off by default. A dispatched workflow measures the bound on one hosted
runner
([source worker copy capacity](../benchmarks/running.md#source-worker-copy-capacity)).

Of the worker's answers, only its report that the upstream refused the account retires a
copy at once: a `403` whose body is exactly
`{"status": "denied", "reason": "upstream_access"}`, read whole within 256 bytes, which
the worker sends only for the upstream's own HTTP 403 to the resource request itself,
the `resources/read` or the mapped read's `tools/call`
([source worker responses](../../source_worker/README.md#responses)); a 403 to
`initialize`, tool discovery, the GET stream or the closing `DELETE` stays a plain
`denied`. Even then the registration, the owner's standing, the approval and the worker
account are read again and must still hold. Any other `denied` ends the turn with every
copy kept: a grant the worker refused (a rotated or mismatched grant key, a clock
outside the grant's lifetime), Loom's own check of authority that changed during the
turn, or a reply that failed validation. A worker build that names no reason never
causes a retirement on a denial; its copies stop being served once their access goes
unconfirmed past the stale window. A copy answering `unsupported` follows the lapsing
rule below with either build. `reconnect`, `overloaded` and `unavailable` end the turn
and keep every copy, and a stored copy whose request keeps ending turns keeps every copy
of the source unserved until it answers or the source is removed, which fails closed;
`timeout` and `unsupported` keep that resource's copy and let the turn go on. A
`timeout` may be the upstream's or the worker's, so it never retires a copy. A stored
copy that answers `unsupported` once its confirmation would lapse before the next pass
(older than `knowledge_source_acl_stale_seconds` less
`knowledge_source_sync_interval_seconds`; only a copy whose check fell due can have a
peer confirmed since, so none goes before half the window) is retired before it can hold
back the listing of the others, its state noting `copy_unconfirmable`, but only when
another copy was confirmed after its own check fell due, which shows the failure is the
resource's, and with the registration and the owner's authority read again and still
holding, in a turn no other refusal ended. Removal, namespace retirement, owner erasure
and the end of a registration (below) also retire every copy of the source. A resource
left without a copy, denied by the upstream or unsupported, is read again only after its
refresh interval or, for a snapshot, half of `knowledge_source_acl_stale_seconds`; one
that timed out or answered any other refusal, after half of
`knowledge_source_acl_stale_seconds`. The mirror read gate needs a listing no older than
`knowledge_source_acl_stale_seconds`, and the turn records the listing at the oldest
confirmation among the stored copies, so a copy whose access was not confirmed in that
window stops every copy of the source being served until it is confirmed or retired.
Nothing confirms a copy while the owner's standing, the approval or the worker account
fails, so they fail closed together.

An approval or worker account read that no longer matches the registration (the
collection's approval at another generation or gone, the owner's worker account missing
or at another generation) ends the registration, since nothing restores that
generation: under the namespace's source lease, once a read there confirms it, the row
goes inactive, its copies are queued for retirement and its sync state reads
`owner_inactive`, as for a connected source whose owner left
(`source_sync_connected.ensure_current`). A worker account its owner disconnected, still
at the registered generation, ends nothing: the owner asked for the token's deletion and
for no copy's, so the turn fails `owner_unavailable` before any read, and the
registration and every copy stay, unserved from the disconnect on, until the source is
retired (its removal, its namespace's retirement, its owner's erasure) or the approval
or the account moves to another generation, which ends the registration as above. That
turn fails in the source's own sync state on every pass and is left out of the pass's
failure count, as a namespace source's refused credential is
([source failures and the worker's health](../features/knowledge.md#source-failures-and-the-workers-health)).
A read that fails, a routes file that does not provision the profile in that
process, and a lost writer grant or directory standing keep the registration and every
copy, unserved once the stale window passes.

The mirror read gate admits a worker source's copies to its owner alone: the latest row
of the name must be the same registration the request first read, still copied, the
reader's own sign-in subject must be its owner with the viewer role, and the approval
and the owner's worker account must be current. Any other reader, a changed registration
or a failed check admits no copy. While copies are on, the gate's registration read
returns only worker rows whose stored registration names an owner-only copy mode, so a
live worker source costs a reader nothing.

`knowledge.source.remove`, namespace retirement and owner erasure queue the source's
copies for the `knowledge_source_retire` worker before its row goes inactive or is
deleted; that worker deletes them as it deletes a mirrored folder source's copies, and
an active row of the same source ID stops it. A namespace erasure purges the mirror with
every copy in it.

### Pause, resume and refresh on request

`knowledge.source.update` with `paused` alone pauses or resumes a registration, for its
owner with the writer role or a namespace administrator, in a request that declares
session protection: the rule its removal has. A person who is neither is answered
`CONNECTION_UNAVAILABLE`, a caller with no personal sign-in (a service account)
`AUTH_INSUFFICIENT` (403), and `paused` beside any other change answers
`SOURCE_WORKER_OWNED`. Under the namespace's source lease the handler reads the
registration again and writes one new version of its row with the flag changed and its
id, owner, selection and creation kept (`sources.insert_worker_registration`); a value
the registration already holds writes nothing. The write takes no account fence: it
changes no authority, generation or selection.

A paused registration takes no turn and no access check and sends the worker no
request; a live read of it answers `denied`, and a team source's link is denied. Its
stored copies stay stored and are not served. A pause is honoured from the row version
that holds it: a turn in flight reads the registration before each request and each
write (`require_current`, `CurrentRead`), so the requests already sent finish, no other
starts, and nothing is written or retired after it. After a resume the copies are
served once access is confirmed inside `knowledge_source_acl_stale_seconds`: at once
when the last confirmation is still inside that window, otherwise after the first turn
that follows.

`knowledge.source.sync_now` on a registration that keeps copies records a refresh
request in the source's sync state, under the same caller rule, one request waiting at a
time; `full` is ignored, since a registration has no listing. A `live` registration
answers `BAD_CONFIG` (it stores nothing to refresh) and a paused one `SOURCE_PAUSED`
(409), whose message names the resume. The request waits for the source's turn in the
pass and does not move it ahead of the others, so `starts_after` is empty; `enabled` is
true while both `knowledge_source_sync_enabled` and
`LOOM_KNOWLEDGE_SOURCE_WORKER_COPIES_ENABLED` are on. While the request waits, every
selected resource is due for one read of its text: a `snapshot` copy, which no interval
refreshes, and a resource that waits to be tried again included. The turn records the
request's stamp on each resource it asked for text (`refreshed_for` on the resource's
entry), whatever the resource's answer, so a turn the pass bound cuts keeps the request
and the next turn reads only the resources not yet stamped. A refusal that ends the turn
(no worker connected, authority that changed), or one answered after another request
ended it, stamps nothing: the request still owes that resource its read. The first
complete turn clears the request. The reads spend the pass's document bound and time
bound as scheduled reads do.

Each answer that changes a worker source says what the call does to the stored copies,
in `copies`:

| Action                                               | `copies`   | The stored copies                                                        |
| ---------------------------------------------------- | ---------- | ------------------------------------------------------------------------ |
| Pause or resume of a registration                    | `kept`     | Stay stored; not served while it is paused                               |
| Pause or resume of a `live` registration             | `none`     | It stores none                                                           |
| Refresh (`sync_now`) of either kind                  | `kept`     | Stay stored; each is written again only when its text changed            |
| Pause of an assigned source that holds a copy        | `expiring` | Withheld after `copies_withheld_at` and deleted after `copies_delete_at` |
| Pause of an assigned source that holds none          | `none`     | It holds none                                                            |
| Resume of an assigned source                         | `kept`     | Stay stored                                                              |
| Removal of a source that holds a copy                | `retiring` | Queued for retirement                                                    |
| Removal of a `live` registration or one with no copy | `none`     | It holds none                                                            |

`knowledge.source.list` and `inspect` answer `paused` to every reader of the namespace.
To the registration's owner and a namespace administrator, in a request that declares
session protection, the `worker` block also answers the source's `status`,
`last_synced_at`, `requested_at` and `hinted_at` ([change notices](#change-notices))
(`null` to anyone else, `""` when nothing is recorded yet), and `inspect` answers the
selected resource ids (`worker.resources`) to the owner alone. The state is the
registration's own: registering resets the sync state row of its name before the row
goes active, so nothing a removed source of that name recorded is answered for it.

During a rolling upgrade a replica one release behind honours a stored pause on every
read path. Asked to pause or resume a worker source of either kind, or to refresh a
registration, it writes nothing and answers `SOURCE_WORKER_OWNED`, which the command
line words as not changed; asked to refresh a paused assigned source it answers
`SOURCE_NOT_FOUND`. Its turn clears a waiting refresh request at its first complete turn
without the extra reads, so the request is asked again; it drops `refreshed_for` for a
resource without a copy and keeps it otherwise, which costs at most one more read of
that resource.

## Requirements and their tests

Each requirement on stored copies and their refresh, the object it is about and the test
that shows it. The tests that read Postgres run under the Postgres knowledge authority,
the one about a deployment without it runs only there, and the rest run under either.

| Requirement                                                                                                               | What it is about in the code                                                                                                                                                | Test                                                                                                                                                         |
| ------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| The head and its delivery obligation commit together                                                                      | The rows of `loom.knowledge_heads` and `loom.knowledge_deliveries` that `pg_documents.commit` writes in one transaction                                                     | `tests/integration/test_worker_boundary_requirements.py::test_the_head_and_the_delivery_obligation_commit_together`                                          |
| A copy is served only while its source's confirmation is current                                                          | The source's listing, recorded at the oldest confirmation of its stored copies, which the mirror read gate needs no older than `knowledge_source_acl_stale_seconds`         | `tests/integration/test_worker_boundary_requirements.py::test_a_head_without_a_current_confirmation_is_not_served`                                           |
| Index delivery recovers after the commit                                                                                  | A delivery its commit did not publish, which `pg_delivery.publish_due` publishes; the turn records no listing while one is owed                                             | `tests/integration/test_worker_boundary_requirements.py::test_index_delivery_recovers_after_the_commit`                                                      |
| Without the Postgres knowledge authority a registered source is not refreshed, and ingestion follows its configured store | The worker directory, which starts only under the Postgres authority: without it a turn ends `unavailable` before any worker request                                        | `tests/integration/test_worker_boundary_requirements.py::test_a_registered_source_is_not_refreshed_without_the_postgres_authority_and_ingestion_still_works` |
| A refresh is a turn, not an ingestion job, and the ingestion queue does not delay it                                      | A turn of the `knowledge_source_sync` pass or of a worker subject's claim, which writes each copy itself and no row of `loom.knowledge_jobs` or `loom.knowledge_ingestions` | `tests/integration/test_worker_boundary_requirements.py::test_a_refresh_takes_no_ingestion_job_and_a_full_ingestion_queue_does_not_delay_it`                 |
| An interruption leaves the stored copies intact and commits nothing twice                                                 | A write stopped between the worker's answer and the commit, and the write sent again                                                                                        | `tests/integration/test_worker_boundary_requirements.py::test_the_server_stops_between_the_workers_answer_and_the_commit`                                    |
| An assigned source syncs under either storage authority                                                                   | A worker subject's turn, whose upload commits a head under Postgres and writes the documents row under ClickHouse                                                           | `tests/integration/test_worker_boundary_requirements.py::test_an_assigned_source_syncs_under_either_authority`                                               |
| One source has one turn however many claims race                                                                          | The turn lease a claim takes                                                                                                                                                | `tests/integration/test_source_worker_turn_ch.py::test_two_concurrent_claims_give_one_turn`                                                                  |
| A caller the source is not assigned to is answered as for a missing source                                                | A claim by a subject other than the row's `worker_subject`                                                                                                                  | `tests/integration/test_source_worker_turn_ch.py::test_a_claim_by_another_subject_answers_as_missing`                                                        |
| One reader's evidence admits no other reader                                                                              | The mirror read gate's check that the reader's own sign-in subject owns the registration                                                                                    | `tests/unit/test_worker_source_copies.py::test_another_reader_is_refused_the_copies`                                                                         |
| A refusal that ends a turn keeps every copy and vouches for none                                                          | A `reconnect`, `overloaded` or `unavailable` answer to a copy or a check                                                                                                    | `tests/unit/test_worker_source_copies.py::test_a_turn_wide_refusal_keeps_the_copies_and_vouches_for_none`                                                    |
| A timeout or a failed resource proves no deletion                                                                         | A `timeout` or `unsupported` answer for one resource                                                                                                                        | `tests/unit/test_worker_source_copies.py::test_one_resources_failure_keeps_its_copy_unconfirmed`                                                             |
| A changed registration or authority admits nothing                                                                        | The gate's read of the registration, the approval and the owner's worker account                                                                                            | `tests/unit/test_worker_source_copies.py::test_a_changed_registration_or_authority_is_refused`                                                               |

For a source read through the operator's source worker, the receipt is its copy's
confirmation time, written after the head and its delivery obligation are committed, and
a copy is served only while that confirmation is current. The gate reads the source's
listing, not a confirmation per copy, so a resource's first copy that lands beside
confirmed copies of the same source is served to its owner under that listing, even when
the turn stopped before it recorded the copy's own confirmation: the worker read the
resource as the owner in that turn. The next turn checks a copy that has no confirmation
before any confirmed one and records it.

A source assigned to a worker subject differs in three ways
([what differs](document-sources.md#what-differs-from-a-source-read-through-the-operators-worker)).
