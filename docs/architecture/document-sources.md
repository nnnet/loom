# Document sources

A document source pulls files from a document store (a shared-folder store, a page
store, a project tracker, a meeting store) into a namespace's documents and keeps them
in step, on any shared namespace or collection. This page is the design of sources of
many items given as pasted links, per-user connected accounts, an org-wide crawl, and
access that follows the store's own permissions. The caller's view of today's sources is
in [knowledge: document sources](../features/knowledge.md#document-sources); parsing is
in [document extraction](document-extraction.md). Optional provider notifications
request the same sync path; [source push](source-push.md) describes their setup,
authentication and lifecycle. A remote MCP server is read by the
[source worker](mcp-source-worker.md), which holds its credential; the
[worker boundary](mcp-source-worker-boundary.md) states what crosses to Loom.

## What changes

| Today                                                                                                  | With this design                                                                                                                                                                                                |
| ------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A source holds 1 to 20 folders, projects, pages or databases, and no op changes its `config`.          | A source holds up to 300 items of mixed types, given as links or ids, and `knowledge.source.update` adds and removes them ([items](#items-and-links)).                                                          |
| One shared credential per source, typed by an admin.                                                   | A shared credential, a person's own connected account, or a delegated service account that reads many people's drives ([credentials](#credentials)).                                                            |
| Every reader of the namespace reads every synced document.                                             | A source's `access` is `namespace` or `mirrored`; a mirrored document is shown only to a reader the store says may read it ([access](#access-follows-the-source)).                                              |
| A `linear` source reads project documents only.                                                        | Issues and comments are a later design of their own ([issues](#project-tracker-issues)).                                                                                                                        |
| A `recording` source reads meeting-store transcripts (`meet`) or cloud-recording transcripts (`zoom`). | Meeting notes and transcripts that the meeting store saves to the shared-folder store come in through a `gdrive` source; `recording` keeps `zoom` only ([meetings](#meetings-through-the-shared-folder-store)). |

## Any namespace

A source can be registered on any active shared namespace or collection; who may
register which kind is in [credentials](#credentials). `add` on an inactive namespace
answers `NAMESPACE_INACTIVE`, and `add` and `update` answer `ERASURE_RUNNING` (409,
retryable) while an erasure that will still run names the namespace, so no source writes
into a mirror the erasure is clearing. A source on a repository's trunk code namespace
still tags each document `repo:<id>`, so the repository's `code.context` and
`loom_search` legs read them as today; on any other namespace, a branch namespace
included, it does not. A person's own place (a `col-me-…` collection, a `personal-…` or
`u-…` namespace, a namespace claimed at sign-up) holds no source (`PERSONAL_NAMESPACE`):
a `user_id` erasure erases what the person wrote, and a source's documents are the sync
worker's. The sync skips a source whose namespace is inactive; the cleanup of a stopped
source runs whatever its namespace's state.

A source ends with its namespace: `code.repo.remove`, `namespace.delete`,
`collection.delete` and a namespace erasure each retire the namespace's sources under
its source lease, clearing their credentials, as `code.repo.remove` does today, so no
source outlives its namespace with a sealed credential or writes back what an erasure
took. A worker source registration goes inactive with its config and items unchanged,
its credentials cleared, as are a crawl row's selected addresses, approval and
registrant, and its copies queued for retirement like a mirrored source's: they carry
the sync worker's actor and the source's `source-id` tag, which mirror retirement finds
them by ([stored copies](mcp-source-worker-boundary.md#stored-copies-and-refresh)). A
namespace erasure purges every mirror the namespace has had, worker copies included. A
source assigned to a worker subject is queued too, under the namespace its copies live
in ([removing an assigned source](#removing-an-assigned-source)).

`knowledge.source.remove` removes a worker source as namespace retirement does: its
owner, with the writer role, or the namespace's administrator writes it inactive, its
credentials cleared, its stored registration kept and its copies queued for retirement,
and answers `documents_pending` 0, as for any mirrored source. An assigned source has
its own rule for who removes it and what the answer counts.
`knowledge.source.check`, `rotate`, `push_configure`, `push_status` and
`push_confirm` refuse a worker source with `SOURCE_WORKER_OWNED`, and so does `update`
for any change but `paused`, which pauses or resumes it. `sync_now` records a refresh
request for a registration that keeps copies
([pause, resume and refresh on request](mcp-source-worker-boundary.md#pause-resume-and-refresh-on-request))
and for an assigned source. The refusal
does not clear on retry, and `add` refuses the name of a removed one the same way,
except a removed assignment's, which is free once its retirement entry is cleared.
`knowledge.source.list` and `inspect` answer a worker source's `kind` as `mcp` whichever
marker it carries, and withhold its `owner_subject`, `created_by`, `items`, `config`,
`sync` and documents, with `owned_by_caller` false even for its owner. A source assigned
to a worker subject shows its items, its `sync` and who syncs and manages it, and
accepts `sync_now` ([assigned sources](#a-source-a-worker-syncs-for-an-agent)).

A source's sync state is keyed by its namespace and name, as today, and a mirrored
source's by its mirror and source id, so the namespace's erasure covers it and a later
source of the same name resumes none of an earlier one's listing. It lives where
[storage layout](storage-layout.md#cursors) places it (`loom.code_index_state` today,
Postgres `cursors` from wave 3).

A sync pass reads every source's state once, to order the turns, and no turn runs on
that read. A turn takes the source's turn lease and then, under the namespace's sources
lease, reads the registration and the namespace's state row again; it lists, waits and
records from that read, so a file's wait, a child page or a request written since the
pass began is kept. A source removed or replaced since the pass listed it gets no turn.
A sources lease busy past its wait ends the turn before it starts: nothing is written,
the pass counts the source as failed, and the next pass tries again. A mirrored source's
own state row is read where its turn reads it, under the mirror.

A sync request's `requested_at` is stamped to the microsecond, with the fraction always
written. A turn that completes clears the request it read at its start, compared by
equality, so a request recorded during the turn has another stamp and waits for the
next turn. A call that records none leaves the request the turn read, and the turn
clears it: a `sync_now` without `full` or `loom knowledge sync --full` over a waiting
full request, and a provider notification over any waiting request. A notification
that arrives while a turn runs on the request is the exception: the turn leaves a new
request in place of the one it clears
([from a delivery to a turn](source-push.md#from-a-delivery-to-a-turn)).

**A request's turn starts without the poll pass.** The request is `requested_at`; what
starts its turn early is a marker, a `knowledge_source_request:<name>` row of
`code_index_state` in the source's namespace whose value is `pending` or empty
(`server/knowledge/store/source_requests.py`). `sync_now`, an `update` that asks for a
full sync and a verified change notification write it under the sources lease
(`sources.start_soon`), only for a source
shown to every reader of its namespace whose last turn ended `ok`, in an active
namespace with no erasure open; `sync_now` answers the earliest start as `starts_after`.
The `knowledge_source_requests` worker scans the pending markers of every org every 60
seconds, in key order from its resume cursor, a keys-only statement that returns at
most 1,000 markers. A marker costs no read while its earliest next try, kept in the
process, is ahead, while the shared document allowance is spent, and while another
process holds the source's turn lease. Otherwise the worker takes the turn lease and
settles the marker under the sources lease (`source_sync._prompt_start`):

| What the read finds                                                     | Marker  | Turn                             |
| ----------------------------------------------------------------------- | ------- | -------------------------------- |
| An erasure open on the namespace                                        | kept    | none; tried again after the gap  |
| The last turn finished less than the gap ago, or a hold is in force     | kept    | none; tried again when it passed |
| No source, one not shown to every reader, or an inactive namespace      | cleared | none                             |
| No request, or a last turn that did not end `ok`                        | cleared | none                             |
| A request on a served source whose last turn ended `ok`, the gap passed | cleared | the poll pass's turn             |

The gap is `LOOM_KNOWLEDGE_SOURCE_SYNC_REQUEST_GAP_SECONDS` after `last_synced_at`. The
hold is one sync interval after a turn that served a request and found nothing to
write; `sync_now`, `update` and `loom knowledge sync --full` end it
([the hold](source-push.md#from-a-delivery-to-a-turn)). The turn is the poll pass's (`_sync_one`), recorded under the request worker's name, so a
source's state, counts and documents are what a poll turn writes; it mines nothing, and
the poll pass mines what it wrote. All such turns of a process handle
`LOOM_KNOWLEDGE_SOURCE_SYNC_DOCUMENTS_PER_PASS` documents per sync interval, so a
deployment's turns handle at most twice that setting per interval. A poll turn clears a
pending marker at its start, so a request the poll pass served starts no second turn. A
source whose last turn failed gets no marker and no early turn: its provider sees no
more requests than polling sends. The marker is latency only: with the worker stopped,
a marker lost, or a pass cut inside a turn after the marker was cleared, the request
stays in the sync state and the poll pass serves it. An erasure of the namespace purges
the markers with the table's other rows.

On the dashboard, the Library's Sources button opens the sources of the namespace or
collection in view; the repository card keeps its own.

### A file a required suite holds

A file whose write a [required regression suite](regression-suites.md#every-write-of-a-document)
refuses is neither failed nor given up. The turn records it in the source's sync state
(`checks_held`, by file id): the file's revision, the address and the `content_sha256`
of the text it would have stored, the suite, its revision and what its results say. The
file is counted unconverted under `write_refused:CHECKS_REQUIRED`, the turn does not
fail and the stamp moves.

- **No fetch while held.** A turn that lists the file at the recorded revision counts
  it and goes on: no download, no conversion, no embedding call and none of the pass
  bound.
- **Release.** A turn of a source with a record reads the suites once for the recorded
  texts, with sequential consistency. A text that reads `satisfied`, or whose address
  no required suite covers any more, is released for that turn, and the turn lists
  every file: an incremental listing names only the files changed since the stamp and
  would never reach it. A release is not stored, so a turn cut before the file leaves
  the record and the next turn releases it again. A turn that reaches a released file
  drops its record, written or not: one listed with no address, one whose address
  another writer holds, one past the source's or the org's bound and one whose waiting
  passes are spent are settled as any listed file, so a file the turn cannot write
  does not make every later turn a full listing. Only a file held again, one waiting
  on a failed fetch or conversion, or one whose format's extractor cannot be read,
  which fails the turn, keeps its record. A read that fails releases nothing. A forced
  full sync does not release a held file.
- **An upstream change** drops the record: the file is fetched and written as any
  changed file, and held again under its new hash if the suite still holds it.
- **The bound.** The record holds 500 files. A held file past it is counted
  (`checks_held_over`) and not recorded, so a listing that names it fetches it again.
  A full and complete turn drops the records of files it did not see.
- **The status.** `sync.checks_held` lists the first 20 by address with their hashes,
  and `sync.checks_held_total` counts every one. A token narrowed below the namespace
  reads no state and no counts. A mirrored source serves neither field and holds no
  file: its documents live in its mirror, a namespace no token reaches, so no suite
  covers them.

Every kind of source holds the refusal the same way: the shared-folder store, the
project tracker, the page store and recordings through `hold_for_checks`, and a source
read through the operator's worker by counting the copy refused and keeping its stored
text. `tests/unit/test_knowledge_source_sync.py` fails when a kind's write leaves the
refusal unhandled.

An assigned source's `knowledge.source.worker.put` answers the 409 to the worker, which
counts the document `failed`, sends no other put for it in the turn and goes on. The
put is recorded in the source's sync state, and the source's status lists it in the same
two fields ([a put a required suite holds](#a-worker-subjects-turn)). The worker sends
the document again when a listing names it: at the source's next full listing
(`LOOM_KNOWLEDGE_SOURCE_SYNC_FULL_INTERVAL_SECONDS`), or sooner where the source lists
every document each turn or the document changes upstream.

### Which bound cut a turn

A turn that stopped before its end says which bound stopped it, in one word:
`sync.cut_reason` of `knowledge.source.list` and `inspect`. The word is one of four, and
it is empty when the turn ran to its end.

| Word           | Set when                                                                                                                                                               | What to change                                                                      |
| -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| `documents`    | The pass had handled the documents `LOOM_KNOWLEDGE_SOURCE_SYNC_DOCUMENTS_PER_PASS` allows.                                                                             | That setting, or nothing: the next pass goes on where the turn stopped.             |
| `time`         | The pass's time ran out (`LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS`).                                                                                               | That setting, or nothing: the next pass goes on.                                    |
| `rate_limited` | The store refused a request for its rate limit, and the turn ended `rate_limited`.                                                                                     | Nothing: the source is tried again by itself.                                       |
| `reader_bound` | A listing ended at a cap of its reader: a search the store answered in part, an item that listed nothing, or an assigned source's listing its worker stopped part-way. | The store's listing, or for an assigned source the turn bound its worker runs with. |

The pass's bound leads: a turn the pass stopped answers `documents` or `time`, the first
of the two it met, whatever else the turn noted; a turn the pass did not stop answers
`rate_limited` when it ended so, and `reader_bound` when a listing was cut. The reason
is decided by the code that stops the turn, never read back from the text in
`sync.error`, and the dashboard's sync badge and its tip are built from it.

A source shown to every reader of its namespace answers the reason from its state row:
a turn writes `cut_reason` and the time it ended, `cut_at`, with its other counts, and
the list shows the reason only while `cut_at` equals `last_synced_at`, so the word is
always the last turn's. A source assigned to a worker subject answers it from its ended
turn: `reader_bound` after a listing that stopped part-way, `rate_limited` after a turn
that failed on a rate limit ([a worker subject's turn](#a-worker-subjects-turn)). A
mirrored source and a registered worker source answer none: neither shows a `sync`
block that could hold one, and a mirrored source's state row stores neither key.

The pass says the same of itself: `cut_reason` beside `cut` in its outcome is the first
bound that stopped it, stored in the `detail` of its `loom.worker_status` row and
printed by `loom knowledge sync` as the limit the pass stopped at. A pass that touched
private work records a code and no outcome, and a worker row read by anyone but a
platform administrator keeps the outcome's numbers and flags only, so the source's
reason is the one to act on.

### What a quiet turn asks of the upstream

A quiet turn is a turn of a source that already completed one, with no request waiting,
no full listing due and nothing changed upstream; it writes and retires nothing. For a
registered worker source, whose copies are asked for only when due, it is the turn at
which every stored copy is due and unchanged. Every source is listed on every pass, so
the requests of a quiet turn decide how many sources one pass reaches.

The sources one pass polls are derived from that count and the defaults. A pass starts
no source after three quarters of `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS`;
mirrored sources have the first third of that time and the others the rest, 150 and 300
seconds. Each request is allowed one second to answer plus the pause its client keeps
between requests. The result is a floor for sources of one credential in one process,
counted on scripted upstreams: it measures no store's latency.

| Source                                                         | Requests in a quiet turn | Sources one pass polls | Against a namespace's quota                                     |
| -------------------------------------------------------------- | ------------------------ | ---------------------- | --------------------------------------------------------------- |
| `gdrive`, one folder holding one document                      | 1                        | 176                    | covers the 8 shared and crawl sources a namespace may hold      |
| `notion`, one page and one database of two pages               | 3                        | 74                     | covers the 8 shared and crawl sources a namespace may hold      |
| `linear`, two projects with one document each                  | 2                        | 100                    | covers the 8 shared and crawl sources a namespace may hold      |
| `recording`, one meeting with one recording                    | 2                        | 150                    | covers the 8 shared and crawl sources a namespace may hold      |
| `slack`, one channel the app is in                             | 2                        | 68                     | covers the 8 shared and crawl sources a namespace may hold      |
| `crawl`, one person with one document                          | 15                       | 5                      | below the 8 shared and crawl sources a namespace may hold       |
| `snapshot`, a registered worker source with two copies         | 2                        | 75                     | covers the 64 connected and worker sources a namespace may hold |
| `selected_refresh`, a registered worker source with two copies | 3                        | 50                     | below the 64 connected and worker sources a namespace may hold  |
| `assigned`, one listed document its worker does not upload     | 3, and 5 Loom operations | 8 turns in one run     | covers the 8 sources one claim reads                            |

A crawl source's count holds its directory and delegation calls as well as the store's.
A `slack` source's count is its token check and one page of the app's channels; the
token check keeps no pace.
A `selected_refresh` source's count holds the one call that asks its source worker which
resources the server named as changed
([change notices](mcp-source-worker-boundary.md#change-notices)).
No pass polls an assigned source: its worker subject runs its turns, and one run of the
worker starts at most 8.

## A source a worker syncs for an agent

An agent that runs beside an account host has no person to own a source and no
credential Loom may hold: the host's tool channel adds the credential to each call. So a
namespace administrator assigns the source instead, with
`knowledge.source.worker_assign`: the row names the worker subject whose own token syncs
the source (`worker_subject`: an agent's subject `sa:<trust>:<agent>`, or a service
account's that is no agent's, for
[a shared namespace](#where-an-assigned-source-lives)), the reader that
subject runs (`reader`), the host's id of the connection (`ref`) with its `generation`,
the digest of the reader profile the administrator approved (`profile_digest`), and the
documents: 1 to 1,000 ids (`selection: selected`) or one container the worker lists on
each pass (`selection: listed`). The registration's own fields (`reader`, `ref`,
`profile_digest`, `selection`) each have a closed alphabet, so none holds an address, a
tool name or a credential. An item id is the host's opaque id: free text, stored as sent
and shown to every reader of the namespace by `list` and `inspect`, so a host never puts
a secret in one. The assignment writes no document and starts no sync.

The row is a worker row (`kind` `mcp`, `credential_mode` `worker`) with `access`
`namespace`, no owner and no credential; its registration is stored under the config key
`worker_assignment`, beside the sealed registration's `worker_registration`
([source registration](mcp-source-worker-boundary.md#source-registration)), and only
`insert_assigned_source` writes it active. Its copies live in the namespace itself, so
every reader of the namespace reads them: `access_rule` answers `collection_wide`,
`stores_copy` true, and `later_matches` true only for a `listed` source. Because the
audience is the namespace's, the assignment fixes it where it is made:

| Case                                                                           | Answer                                                                         |
| ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------ |
| The caller is not the namespace's administrator                                | 403, the op's role refusal                                                     |
| The caller is the worker subject                                               | 403 `SOURCE_WORKER_SELF_ASSIGNED`                                              |
| An agent's `worker_subject`, and the namespace is not that agent's own         | 422 `SOURCE_WORKER_NAMESPACE`                                                  |
| Any other `worker_subject`, and the namespace is an agent's own                | 422 `SOURCE_WORKER_NAMESPACE`                                                  |
| Any other `worker_subject`, and the namespace takes no shared source           | 422 `PERSONAL_NAMESPACE` or `NAMESPACE_INACTIVE`, as for `add`                 |
| No `worker_subject`                                                            | 422 `SOURCE_WORKER_NAMESPACE`                                                  |
| The agent has lent the namespace to another agent (`grants.share_agent`)       | 409 `SOURCE_WORKER_NAMESPACE_SHARED`                                           |
| A live process reports a schema below the migration that adds `worker_subject` | 503 `OVERLOADED`, retry after 30 s                                             |
| No source of that name                                                         | the name and quota checks of `add`, then one row; `created: true`              |
| A source of that name that is not an assignment                                | 422 `SOURCE_EXISTS`                                                            |
| A removed worker source of that name that was not an assignment                | 422 `SOURCE_WORKER_OWNED`: that removed source keeps its name                  |
| A removed assignment of that name whose retirement entry is pending            | 409 `SOURCE_RETIRING`: retry once it is cleared, or use another name           |
| A removed assignment of that name whose retirement entry is cleared            | as for no source of that name: one row with a new `source_id`; `created: true` |
| An assignment another subject made                                             | 403 `SOURCE_MANAGED_BY_REGISTRANT`                                             |
| The same assignment again                                                      | no row; `changed: false`                                                       |
| Another `generation`, `profile_digest`, `selection`, items, bound or pause     | one version row, same `source_id`; `changed: true`; the copies stay            |
| Another `worker_subject`, `reader` or `ref`                                    | 409 `SOURCE_REPLACED`: remove the source, then assign the new one              |

An assigned source counts against the namespace's source quota
(`LOOM_KNOWLEDGE_SOURCES_MAX_PER_NAMESPACE`), not a person's.

`knowledge.source.worker_assign_preview` (experimental;
`loom knowledge source assign --dry-run`) takes the assignment's input, makes every
check of the table through the same code and answers the refusal the assignment would.
Otherwise it answers what the assignment would do and who would read the result:
`created` and `changed`, the `source_id` of a source that exists, the `access_rule` the
stored source would then show, `stores_copy`, `includes_later_matches` (true only for a
`listed` source) and `item_count`. It writes no row, no sync state, no audit entry and
no idempotency record. It takes no lease either, so it describes the moment it read:
the assignment makes every check again under the lease, and a source another call
changed in between is answered by the assignment, not by the preview. A build that does
not know the operation answers 404 and writes nothing.

### Where an assigned source lives

The worker subject's kind decides the namespace, and the subject's form decides the
kind: `sa:<trust>:<agent>` is an agent's subject, and any other subject is not.

| Worker subject                                             | Namespace                | Who reads the copies                                            | What its claim reads                 |
| ---------------------------------------------------------- | ------------------------ | --------------------------------------------------------------- | ------------------------------------ |
| An agent's                                                 | That agent's own, only   | The agent, and whoever an administrator granted the namespace   | The agent's own namespace            |
| Any other: a service account that runs a worker for a team | A shared namespace, only | Every reader of the namespace, as for a source `add` registered | The org's rows that name the subject |

**An agent's own namespace** is the directory row the agent's trust made: active, tagged
for the trust and owned by the agent. A share is a live grant the agent made to another
subject: the admin grant the agent's namespace starts with is none, and a grant an
administrator made on the namespace is that administrator's decision and refuses
nothing. The other way round, `grants.share_agent` answers 409
`NAMESPACE_HOLDS_ASSIGNED_SOURCE` while the namespace holds an active assignment, and
both run under the namespace's source lease, so neither lands beside the other.

**A shared namespace** is one no workload trust made for an agent, which takes a shared
source. Its directory row carries no trust's tag, the mark a trust sets on each agent's
namespace and no caller can set; a released agent's namespace keeps the tag and is
refused too. It passes the checks of `knowledge.source.add`: never a person's own place,
never an inactive namespace. A namespace with no directory row is shared. The share rule
does not apply: the namespace's readers are the audience, whoever granted them. So a
source whose upstream not every reader of the namespace may read is not assigned to a
shared namespace: it stays a source a person owns.

The assignment does not prove what a subject string names. Only a service account
calling as itself is answered a turn ([who is answered](#a-worker-subjects-turn)), so a
source that names a person is stored, shown, and never synced. A source assigned in a
shared namespace to a service account whose token does not hold the writer role there is
stored and shown as well, and no turn of it starts: its row keeps the `sync.status` and
`sync.last_synced_at` of its last turn, both empty when it ran none, and a copy it holds
is served until the [copy age bound](#copies-of-a-connection-nobody-verified) passes. No
row names a subject that is no agent's in an agent's namespace: the assignment refuses
it, and a trust never makes an agent's namespace over a name that holds an active source,
which counts as a namespace in use.

Only the subject that assigned a source changes it, an org administrator included. That
subject sends the assignment again from the API, with `loom knowledge source assign`,
or with **Edit assignment** on the dashboard's Sources list, which edits the items and
`max_documents` and saves only an assignment the preview answered.
`knowledge.source.list` and `inspect` show it to every reader of the namespace, since
it holds no private detail: its `kind`, `credential_mode`, `access`, `items`,
`worker_subject`, `reader`, `max_documents`, `managed_by` (the subject that assigned it)
and its `sync`. `add`, `update`, `check`, `rotate`, the push ops and the sealed
registration's ops refuse it as they refuse any worker source. An assignment names no
owner, so no owner's deletion can have removed it: no restore check counts it, and a
restore leaves it as the backup held it.

### A worker subject's turn

The worker subject syncs its sources one turn at a time. `knowledge.source.worker.claim`
(experimental) answers the next due source assigned to the caller, and
`knowledge.source.worker.commit` (experimental) records how far the turn got and how it
ended. Inside a turn `knowledge.source.worker.put` (experimental) uploads one document
and `knowledge.source.worker.stored` (experimental) lists what Loom holds of the source.
Loom runs no reader and holds no credential: the worker lists and fetches.

**Who is answered.** A claim is answered by assignment, and across the org only where
the caller's token holds the writer role on the source's namespace; a commit needs the
writer role on the source's namespace and then the assignment. The
caller is a worker subject when its verified token is a service account's own token,
carries no impersonation and no read narrowing, and belongs to the body's `org`. An
agent's claim reads only the agent's own namespace, with one bounded statement over the
registry on the sorting key prefix `(org, namespace)` and one over the sync states of
that namespace, and keeps the active rows whose `worker_subject` is the caller: a row
that names the agent in another namespace is never offered. A subject that is no
agent's has no namespace of its own, so its claim reads the org: one statement over the
registry on the sorting key prefix `org` that answers only the active rows whose
`worker_subject` is the caller, by namespace and name, 2,000 at most and without their
items, and one statement over the sync states of those rows. Neither is repeated per
namespace. Before a turn starts, that claim reads the due source's whole row and offers
it only at the version the first read answered and while it still names the caller. It
starts no turn its caller could not commit: a due source in a namespace where the
caller's token does not hold the writer role is passed over before its row is read, with
no lease taken, and the claim goes on to the caller's next due source. The gate that
admits a commit decides the role, from the caller's grants read once a claim and not
once a source, and grants that cannot be read refuse the claim with 503. An agent's
claim is not checked so: it reads the agent's own namespace, where the agent holds its
role. An agent whose grant on its own namespace an administrator revoked or lowered to
viewer is still offered its sources, and the transport refuses its commits. A
worker subject is offered at most 2,000 sources: a team with more runs another worker
under another subject. A caller that is no
worker subject, or one with no source, is answered `status: none` exactly as a worker
with nothing due, so the answer never says whether a source exists. A commit names its
namespace, so the transport first requires the writer role there and refuses a caller
without it as it refuses any namespace the caller cannot write; past that gate every
failure is one answer, 409 `CLAIM_LOST`: a missing source, another subject's source, a
claim that is not current. A namespace writer who is not the worker subject cannot
commit, and nobody claims a source assigned to another subject. `stored` and `put` are
answered as a commit is: the writer role on the namespace they name, then the
assignment and a current claim, and 409 `CLAIM_LOST` for anything else, with nothing
written. A token with a narrowed read scope is refused all four ops.

**One turn per source.** A turn is the lease every source's sync turn takes
(`knowledge-source-sync:` and the source's key, in the Keeper-backed lease table),
held for `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS` and never renewed. The claim is
`w1.<row version>.<32 random bytes>`, a bearer secret of that one turn: the lease's
holder is a digest of it, and Loom stores the claim nowhere. A claim is answered only
after the lease is taken, so two concurrent claims give one turn. Under the lease the
claim reads the source's sync state once more and answers from that read: when another
replica of the worker ended the source's turn meanwhile and the source is no longer due,
the claim gives the lease back and tries the next source. Each commit reads the
registry row fresh: any rewrite of the row since the claim (an item change, a pause, a
removal, a rewrite by an older build) changes its version, which ends the turn and
releases its lease. A commit also needs the lease row to name the claim's holder and not
to have lapsed. After a turn's last commit only that commit's retry is answered:
`stored` and `put` with the claim answer `CLAIM_LOST`, whether or not the lease row is
still there. A source whose removal is queued is not claimed. The audit log records
each commit with the source, the worker subject, the counts and the outcome, never the
claim or the checkpoint; a claim writes no audit row, no trace input and no idempotency
record.

**What a turn carries.** The claim answers the source's reader, connection id,
generation, profile digest, selection, items, whether to list everything (`full`), the
`checkpoint` the last turn on this row version left, `remaining_documents` (the
source's `max_documents` less its live copies) and `excluded`: the upstream ids of the
documents on the source's [exclusion list](#a-sources-exclusion-list), at most 1,000,
which the turn skips. Each
commit carries a `seq` that rises by one, an opaque `checkpoint` of at most 4,096 bytes
and the turn's counts so far. A commit whose `seq` the state already holds answers
`ok` and writes nothing, so a retried commit is safe, the last one included. The last
commit says `done` with `listing: complete` or `partial` and, when the turn failed, one
error code.

**What a turn uploads.** `put` carries one document: its `document_id` and `revision`
on the host, a `title`, a `source_link`, a `mime_type` (`text/plain` or
`text/markdown`), an optional `modified_at` (when the host last changed the document,
ISO 8601 with an offset), optional `tags` (at most 32, each 1 to 64 characters), the
text as `payload` and the text's `text_sha256`. A payload
is the text itself or, with `payload_encoding: gzip`, the base64 of one gzip stream, at
most 8,000,000 characters; a longer payload is refused as invalid input. Loom inflates
at most one byte past the 4,000,000 byte bound and answers `status: too_large` for a
text over it. A stream that is cut short or followed by more data, a text that is not
UTF-8, a hash that is not the text's, a `modified_at` that is not such a time, a link
that is not an `https` address, and a tag that starts with `source:`, `source-id:` or
`source-kind:` in any case are refused with 422, and no refusal repeats the payload or
a tag. The title loses its control characters and is cut at 512 characters. A
`modified_at` before 1970 or from 2100 on is not stored, and the document is.

The copy is written at `source-doc:<source id>:<sha256 of the document id>` by one
upsert on the knowledge write path, as `source_class` `imported`, with the tags
`source-kind:design_doc`, `source:<name>` and `source-id:<source id>` and after them
the upload's `tags`, and with the host's id, revision and link in its metadata, and
`modified_at` in UTC as `source_modified_at`. The upload's tags are plain document
tags: `knowledge.list` and `knowledge.search` filter by them as by any tag. A copy
keeps the tags of the upload that wrote it, so an upload answered `unchanged` changes
none. The answer's `status` says what happened:

| `status`      | Meaning                                                                                                                                                                                                                                          |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `stored`      | The copy is written; `source_uri` is its address.                                                                                                                                                                                                |
| `unchanged`   | A searchable copy of this title and text is already there, or the document is on the source's [exclusion list](#a-sources-exclusion-list). No chunk is written and nothing is embedded; a copy at another revision has its document row written. |
| `too_large`   | The text is over the bound; nothing is written.                                                                                                                                                                                                  |
| `over_cap`    | The document is new and the source holds `max_documents` live copies; nothing is written.                                                                                                                                                        |
| `over_budget` | The model gateway refused the embedding call for the namespace's identity; nothing is written.                                                                                                                                                   |

Loom decides `unchanged` from the stored row: the hash the row builder would write for
the upload's title and text, and a copy that has live chunks. The hash is of the title
and the text joined by a line break, and it folds spacing, line breaks and compatibility
characters (a ligature, a full-width letter). A copy whose chunks never landed, or whose
hash is another, is written again whole. A copy at the upload's revision is left as it
is, whatever the upload's tags, and keeps the text it holds. A copy at another revision
is compared by its title, text and tags as stored. With the upload's text and the title
it would store, character for character, and the upload's tags, in the upload's order,
`put` writes one row of `loom.documents` over the version it read and nothing else: the
row carries the copy's text, tags, author and document revision and takes the upload's
`revision`, link and other metadata, and it keeps the `source_modified_at` the copy
holds, or none, because the text did not change. No embedding call is made, no chunk row
is written and no chunk version is retired, so the chunks, which hold the same text and
tags, stay live under the new row, and the next `stored` lists the copy as searchable at
the upload's revision. With a title or a text that differs in what the hash folds, or
with other tags, the copy is written again whole, so it holds the text as uploaded and
the title as `put` stores it, and the chunks a tag filter reads carry the tags of the
row. A listing that changes every revision and no text, such as a site deploy, therefore
costs one document row a document.

The cap is one count of the source's live copies before the write,
with no lock between the two: puts of new documents in flight together can each count
below `max_documents` and all be stored, so a source can pass its cap by the number of
puts in flight. `over_budget` is any refusal of the gateway for that identity, over its
budget or not allowed. A live document at the address that carries another actor is
never replaced: `put` answers 409 `SOURCE_ADDRESS_TAKEN`. The write proves the turn three
times: when the request arrives, before the embedding call, and again immediately before
the storage writes, where it reads the lease's holder and the registry row's version. A
write of the document row alone proves it twice: when the request arrives and
immediately before the row is written. A
turn that ended meanwhile answers `CLAIM_LOST` and writes nothing. A proof that finds
the row gone or rewritten releases the turn's lease, so a removal or an erasure of the
namespace does not wait for it to lapse. A `put` already past its last proof when the
source is removed is retired by the queue, which waits out a turn's bound
([removing an assigned source](#removing-an-assigned-source)).

**What Loom holds.** `stored` answers a page of the source's own key range in address
order: each copy's `document_id`, `revision`, `content_sha256` and whether it is
`searchable`, never its text, title or link. A page holds at most 500 items and
1,000,000 bytes; `next` is the cursor of the following page, empty at the end. A page
reads its addresses first and then the chunks of that address range alone.

With `document_ids`, at most 500 host ids, `stored` answers the source's copies of those
documents and no other. Each id is one address, built from the turn's own source id,
so an id names a copy of this source or nothing. One statement reads the documents and
their chunks with `source_uri IN` the addresses inside `(org, namespace)`. In
`loom.documents` each address is a point of the sort key, so the documents read follow
the ids a call names. `loom.chunks` sorts by embedding model before address, in
granules of up to 8,192 rows, so each address selects the whole granules its chunks lie
in: the chunks read are those granules, which is the source's whole chunk range once the
addresses of a call reach every granule of it. The answer keeps the page bounds, and a
`next` continues it among the same ids.

The worker asks for the ids of each listing page before it decides what to upload and
what to report removed, so a turn's `stored` calls follow what it lists: over a first
import of N documents, 40 a turn, about N / 40 calls. It pages every copy once, in the
turn that ends a full listing of a `listed` source, to find the copies the listing no
longer names. That read stops 30 seconds before the claim ends: the turn then ends
`partial` and reports no copy absent, so its last commit lands inside the claim. An
answer that holds a copy the call did not name came from a build that does not read
`document_ids`: the worker then pages every copy once and keeps the list for the rest of
the turn.

**What a reader is told of the range.** `knowledge.source.list` and `inspect` answer the
start of the source's addresses, `source-doc:<source id>:`, as its `uri_prefix`, to
every reader of the namespace: the copies are that namespace's own documents, whose
addresses a reader already sees. The handler computes it with `assigned_prefix` from the
registry row it read, and `put` builds a copy's address as that prefix and the hash
(`assigned_uri`), so the range a caller passes as `uri_prefix` to `knowledge.search`,
and the address it derives from a document id it stored, are the ones the worker
writes. Nothing is stored and no statement is added. A row that is not an assignment
answers `""`: a native source's documents keep the addresses their store gives them,
and a sealed registration's copies live in the mirror.

**What a turn reports as removed.** A commit's `observations` name documents the host
no longer serves to the worker's account, each with a `kind`: `gone` (the host says it
was deleted), `denied` (the account can no longer read it) or `absent` (a listing did
not contain it). `absent` is evidence only of a whole listing, so it is accepted only
when the turn is `full`, the source's selection is listed, and the commit says
`listing: complete` with no error and `counts.listed` above zero. Any other commit that
carries one is refused whole with 422 and writes nothing, so a listing that failed or
came back empty retires no copy. A commit carries at most
`LOOM_KNOWLEDGE_SOURCE_RETIRE_DOCUMENTS_PER_PASS` observations and never more than 500,
the bound of one bulk delete. A document the source holds no copy of is ignored; under
the Postgres authority a copy whose newest commit still waits on its publication counts as
held. The copies are retired in one bulk delete under the turn's
lease, with one `knowledge.delete` audit row that carries the source id, the count and
the reason `reported`, before the checkpoint is written: a checkpoint never moves past a
removal that was not applied. The answer's `retired` is the number of copies retired,
and the source's `sync.removed` is the total its turn's commits retired.

**A retirement over the share is held.** A listing that comes back short for a reason
the reader cannot see, such as a filter changed at the host or an account that lost a
folder, would retire every copy it no longer names. So a turn retires at most a share of
its source by `absent`: `LOOM_KNOWLEDGE_SOURCE_ABSENT_SHARE_MAX` (default 0.10) of the
copies the source holds, counted once per turn by the statement that counts a source's
copies, at the turn's first commit that carries an `absent` observation, and kept in the
turn's state for its later commits. Once its listing is complete the engine declares the
whole number the listing no longer names as `counts.absent`, from the commit that
carries the first of them on.
The total the rule compares is the larger of that number and the `absent` observations
the turn's commits have carried, so an engine that declares nothing is still bounded:
its commits are applied until the observations pass the share, and no further. When the
total is above the share, rounded down, and the source holds at least 20 copies, the
commit's `absent` observations are not applied. Nothing is refused: the commit is
recorded, its `gone` and `denied` observations are applied and are not counted, the turn
ends `ok` and renews `verified_at`, and the answer carries the total as `absent_held`.
An engine that reads `absent_held` above zero sends no further `absent` observation in
that turn. The state row keeps `absent_held` and `copies`, which `knowledge.source.list`
shows in `sync` beside `last_full_at`. Each commit that carries an `absent` observation
writes both again. The last commit of a turn that carried none sets them to zero when
its listing is the evidence an `absent` observation needs: full, complete, without an
error and naming at least one document. So a listing that recovers clears the hold, and
one that comes back empty leaves it. A full listing that reaches its end in a call that
resumed it from a checkpoint clears it too: the engine takes such a listing as no
evidence of absence and reports none, and its last commit meets the same conditions. No
copy is retired, and the next full turn that reads the listing from its start holds
again when the listing is still short.

`knowledge.source.sync_now` with `accept_absent` accepts the loss. It is taken from the
callers that may remove the source, the subject that assigned it and a platform admin
(`SOURCE_MANAGED_BY_REGISTRANT` for anyone else), always writes a request of its own in
place of one that waits, and asks for a full turn. The acceptance is stored as the stamp
of its request and is read only while that request is the one stored, so it belongs to
the one turn that starts with the request and is cleared with it when that turn's
listing completes or the turn fails. A turn that was claimed before the request does not
own it and is held as before; one that was full only by the request the acceptance
replaced is no longer full, so its commit that carries `absent` is refused as any such
commit of a turn that is not full, and the accepted turn runs next. A source that is not
assigned to a worker subject holds no retirement, and takes `accept_absent` as `full`.

**A put a required suite holds.** A put of new text under an address a
[required regression suite](regression-suites.md#every-write-of-a-document) covers is
answered 409 `CHECKS_REQUIRED`, and the worker keeps nothing of the refusal. The put
handler records it in the source's sync state, under `checks_held`, in the mapping a
synced source's held file has: the copy's address, the `content_sha256` results are
recorded under, the suite, its revision and what its results say. The entry is built
from the refusal as the server holds it, so it carries the state and the counts
whatever the caller was served. `knowledge.source.list` and `inspect` serve the record
as `sync.checks_held` (the first 20 by address) and `sync.checks_held_total`, to every
reader of the namespace; a token narrowed below the namespace reads no state and no
counts.

- **The key.** An entry is keyed by the 64 hex characters that end the copy's address.
  It holds no document id and no upstream revision, each of which may be 2,048 bytes:
  the worker decides what it sends, so nothing reads a revision. The state holds
  counts, codes and, for a held put, the address, the hash and the suite's name; never
  a document's id, title, link or text.
- **What removes an entry.** A later put of the document that is admitted, answered
  `stored` or `unchanged`; a commit whose `observations` name the document; a full
  listing that completes without a held put of the document, because the document left
  the upstream or its upstream text is the stored copy's again; and, for every entry,
  a turn that ends `revoked`. `too_large`, `over_cap` and `over_budget` change nothing.
- **The mark and the sweep.** A full listing spans turns of 40 uploads, so no turn id
  says which entries a listing saw. A held put of a turn that lists everything marks
  its entry (`listed`), and a held put never clears a mark. The commit that records a
  completed full listing keeps the marked entries and clears their marks. A turn that
  ends `partial` or with an error sweeps nothing, so an entry marked by a listing that
  did not complete survives one completed listing more. A full listing that sends no
  put for a document (the source is at its cap, the model gateway refused, the fetch
  failed) drops its entry, and the next put that is held records it again.
- **The bound.** The record holds 500 entries. Past it a held put of a full turn is
  counted (`checks_held_over_pending`) and not recorded, and the sweep serves that
  count as `checks_held_over`, which `sync.checks_held_total` adds. A held put of any
  other turn past the bound changes nothing and is counted by the next full listing.
  The count is exact after a full listing that completed without starting over, and an
  estimate until then.
- **The write.** The change is computed first on the state the turn's proof read, with
  no statement: an admitted put of a document the record does not name, and a repeated
  hold of an unchanged, marked entry, take no lease and write nothing. A put that
  changes the record waits at most one second for the namespace's source lease, proves
  the turn again, reads the state again and applies the change to that read, so a
  commit that landed since the proof keeps its checkpoint, and no record lands for a
  source a removal or an erasure retired. That is the lease, two reads for the proof,
  one read of the state and one insert. A full listing writes the state once for each
  held entry it reaches, and a turn that lists changes once for each new or changed
  entry; at the bound the state row holds about 170 kB of JSON, which the turn proof,
  the claim and the two status reads read. The sweep, the observed removals and the
  clearing ride the commit's own write.
- **A record that cannot be written changes no answer.** The refusal is the gate and
  the record is a report: a lease busy past a second, a lost claim, a lease store or a
  ClickHouse that cannot answer are logged by exception type, with no address and no
  hash, and the put answers what it would have. The next put of the document, or the
  next full listing that completes, sets the record right.
- **No release between puts.** An entry's suite, revision, state and counts are those
  of the document's last held put. Once results are recorded the document is written
  by the next listing that names it: the next full listing, or at once after
  `knowledge.source.sync_now` with `full: true`.

**Revoked access.** Under the namespace's source lease, a last commit with
`error: access_revoked` queues a retirement entry with `reason` `revoked` and writes the
status `revoked`. Outside that lease, so that no other write of the namespace's sources
waits for it, it then retires the source's copies for at most 10 seconds under the
turn's lease and releases the lease. A retry of that commit is answered and leaves the
lease to the request that retires. The `knowledge_source_retire` worker retires what is
left, as for a removal. `sync.removed` counts every copy the source held when the entry
was queued, counted as `documents_pending` is. The row stays active and keeps its name;
`reconnect_required` retires nothing.

**Who a copy names.** A copy carries the sync worker's actor,
`worker:knowledge-source-sync`, not the actor of the token that uploaded it. This is
the one exception to the rule that a row's `actor` is the caller's
([invariants](memory-architecture.md#invariants)). The server sets it, never a request
field, and only in the `put` handler after the turn is proved on an assigned source, so
no other op writes as that actor. Ownership, counts and retirement find a source's
copies by that actor inside the source's key range, and a document a member wrote at an
address of that form keeps the member's actor, so one fixed actor is what keeps the two
apart whichever worker subject the source is assigned to. The row still names who
uploaded it: its metadata holds the worker subject as `source_worker_subject`. A
writer's re-save of a copy's own text keeps the sync's actor on the row, so it is held
to the copy's `source:*` tags and to the `source_*` keys of its metadata
(`SOURCE_TAGS_LOCKED`, `SOURCE_METADATA_LOCKED`): what a row of that actor says of its
source is what the sync recorded, and a search hit's `synced_from` reads it from there.
A copy is `imported`, so the mining workers, which read conversation content, never
mine it.

**When a source is due.** The schedule is pure
(`server/knowledge/domain/source_worker_schedule.py`). A source is due at once when it
never ran, when its last listing stopped part-way, when its registration changed since
its last turn, or when `sync_now` set a request; otherwise one interval after its last
turn ended. A `failed` source's back-off still holds when its registration changes;
`sync_now` does not wait for it. The interval is `LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS`, or
`LOOM_KNOWLEDGE_SOURCE_SYNC_FULL_INTERVAL_SECONDS` for a listed container whose reader
cannot ask for changes since a time. A turn is `full` when a request asked for it, the
registration changed, or no full listing completed within the full interval; a full
listing that stops part-way stays owed. The source that waited longest is claimed
first. `claim` answers `retry_after_s`, between 15 seconds and the sync interval, when
nothing is due.

| How the turn ended                                                        | `status`          | `reason` | Next turn                                                                                  |
| ------------------------------------------------------------------------- | ----------------- | -------- | ------------------------------------------------------------------------------------------ |
| `listing: complete`, no error                                             | `ok`              |          | After the interval                                                                         |
| `listing: partial`, no error                                              | `importing`       |          | At once                                                                                    |
| `reconnect_required`                                                      | `needs_reconnect` |          | After the row changes or `sync_now`                                                        |
| `tool_not_allowed`, `server_off`, `mapping_changed`                       | `blocked`         | the code | After the row changes or `sync_now`                                                        |
| `rate_limited`, `upstream_unavailable`, `timeout`, `protocol`, `internal` | `failed`          | the code | After the interval doubled per failure, six hours at most; `sync_now` does not wait for it |
| `access_revoked`                                                          | `revoked`         |          | Only after the source is assigned again                                                    |

A status that waits for a person is pinned to the row version it was decided on, so
assigning the source again offers it once more. The documents a turn leaves out because
the source reached `max_documents` or the model gateway refused their embedding call are
counts (`over_cap`, `over_budget`), not a status: the source stays `ok`, and
`sync.unconverted_reasons` carries them. `sync_now` on an assigned source records the
request under the namespace's source lease; a turn clears the request it started with,
when its listing completed or it failed, and leaves one made during the turn for the
next. A paused source is not claimed and refuses `sync_now` by name: `SOURCE_PAUSED`
(409), with a message that names the resume.

The subject that assigned the source pauses and resumes it with
`knowledge.source.update` (`paused`), under the rule a re-sent assignment has: anyone
else, a platform admin included, is answered `SOURCE_MANAGED_BY_REGISTRANT`, and a value
the assignment already holds writes nothing. A pause needs the writer role. A resume
restarts the worker subject's writes, so it needs namespace administration, the role
`worker_assign` needs: the assigning subject without it is answered `AUTH_INSUFFICIENT`
(403). Nothing verifies a paused source, so the copies it holds
[expire](#copies-of-a-connection-nobody-verified): the pause answers `copies: expiring`
with `copies_withheld_at` and `copies_delete_at`, the two times the source's list entry
shows, or `copies: none` when it holds no copy. A resume answers `copies: kept`.
`inspect` answers the assignment's `ref`, `generation`,
`profile_digest`, `selection` and `changed_since` to the subject that assigned it, in
`assignment`.

The four ops have their own rate classes, apart from the knowledge buckets a reader
draws from: `source.worker.poll` for `claim` and `stored` (20 burst, 2 per second per
namespace; 200 and 40 per org) and `source.worker.write` for `commit` and `put` (40
burst, one per two seconds per namespace; 200 and 20 per org), so a fleet of agents that
each poll one namespace is bounded by the org and never by one agent's readers. A claim
names no namespace, so its handler draws the poll's buckets before it reads anything.
An agent's claim draws the namespace bucket on the agent's own namespace. The claim of
a subject that is no agent's draws it on a slot per subject, `source-worker:<subject>`,
a name no namespace can have, so one worker's polls spend no other's. The other three
ops are drawn by the transport, as for any op that names a namespace.

### Removing an assigned source

`knowledge.source.remove` of an assigned source is accepted from the subject that
assigned it and from a token that wields `platform_admin`
([who wields platform_admin](security.md#who-wields-platform_admin)). Any other caller, the
namespace's administrator included, is answered 403 `SOURCE_MANAGED_BY_REGISTRANT`. Its
copies always go: `delete_documents` is implied.

A copy lives at `source-doc:<source id>:<sha256 of the host's document id>` and carries
the sync worker's actor. So what a source owns is one key range of `loom.documents`,
found by the source's id: ownership, counts and retirement read that range and that
actor, never the `source:<name>` tag. A document a member wrote at an address of that
form carries the member's actor and is never retired. A source assigned again under a
name takes a new id, so it owns none of the earlier source's addresses.

Under the namespace's source lease the request writes the row inactive and queues one
retirement entry with `reason` `removed`, filed under the namespace itself. It then takes
the source's turn lease and retires the copies in pages of up to 500, the bound of
`knowledge.bulk_delete`, for at most 20 seconds. Each page is one commit and one
`knowledge.delete` audit row that carries the source id, the count and the reason. Under the
Postgres authority the copies also include those a sync turn committed whose publication to
ClickHouse is still owed or parked: each is retired from its newest commit, in pages after
the ones ClickHouse lists. The answer's `documents_pending` is the number of copies still
live. Under the Postgres authority it adds the owed copies left: it can count a copy twice
or count one whose tombstone is not yet published, and past 500 owed copies it is a lower
bound. A sync turn in flight holds the turn lease, so the request retires nothing and
the worker finishes. A lease or a page that fails in the request is logged and the request
still answers the count: the row is already inactive and the entry queued, so the removal
stands and the worker finishes. The op's latency budget prices this request as its
`assigned` shape, apart from every other removal.

The `knowledge_source_retire` worker retires the rest the same way, under the turn lease and
inside its pass bound. It clears the entry only when the entry is older than a sync turn's
bound plus 60 seconds (`LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS` + 60 s), so that a turn
begun before the removal cannot write a copy after the entry is gone; when no sync-written
head of the range, tombstone or live, still waits on its publication (Postgres authority
only, read first), so that an owed live version cannot land in ClickHouse after the entry is
gone with nothing over it; and when a scan of the range finds no live copy. A retirement's
tombstone that stays parked keeps the entry pending until an operator publishes it
([knowledge documents](storage-authority.md#knowledge-documents)), as does one owed in an
org that is not active. While the entry is pending, a source of that name is refused with
409 `SOURCE_RETIRING`, by `worker_assign`, `add` and the sealed registration alike. Once it
is cleared the name is free. Retiring a namespace's sources queues the same entry for each
assigned source, and the namespace's erasure removes the entry with the namespace's other
state.

No search hit and no read of a copy remains when `remove` returns, for a source of up to
about 5,000 copies with no sync turn in flight. Otherwise none remains within one turn's
bound plus one retirement pass: `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS` plus
`LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS`, 600 s plus 900 s at their defaults. A
retirement worker that found its queue empty sleeps its idle interval before its next
pass, so the bound is that interval when it is the longer one:
`LOOM_KNOWLEDGE_SOURCE_SYNC_IDLE_INTERVAL_SECONDS`, 1800 s at its default.

### A source's exclusion list

A source reads whole folders, spaces or tables, so a deleted copy returns with the next
turn. `knowledge.source.exclude` records the refusal instead: the documents a source
must not hold. It serves a source whose copies live in the namespace itself, one
assigned to a worker subject and one shown to every reader of its namespace; a mirrored
source has no list, since each reader's own access decides what its mirror shows.

**The row.** The list is one row of `loom.code_index_state` in the source's namespace,
keyed `knowledge_source_exclusions:<source name>`. `state_value` is the id of the source
the list was written for and `detail` a JSON list of `{source_uri, document_id, title}`:
the address of the source's copy, the upstream's id from the copy's metadata (the
address where the copy names none) and the copy's title. It holds at most 1,000 entries
and 256 KiB; a call that would pass either bound is refused with 422 and writes
nothing. A read is one statement on the table's sort key. A list stored under another
source's id is read as no list, so a source assigned again under a removed one's name
starts with none, and removing a source, or retiring it with its namespace, writes its
row empty. The namespace's erasure deletes the row with the namespace's other state
(`code_index.purge`); the residue census counts no row of that table, so the step's
own delete is what removes the titles.

**The op.** The caller names documents by the address of the copy, never an upstream
id. Under the namespace's sources lease the op reads the source, applies the gate of
`knowledge.source.remove`, reads the live copies at the addresses in `add` by one
statement (`source_uri IN` the addresses, inside the source's key range for an assigned
source and by its `source:<name>` tag otherwise, under the sync worker's actor), and
refuses with 422 an address that is neither such a copy nor on the list. It then writes
the list and retires the copies it found through the retirement path, one
`knowledge.bulk_delete` and one `knowledge.delete` audit row with the reason
`excluded`. The list is written before the copies are retired, so an upload that reads
the list from then on stores nothing. An entry taken off the list with `remove` records
a full sync request, which stores the document again. The request is recorded before
the list is written: a call that fails between the two writes still finds the entry
when it is sent again, and so asks for the turn. An assigned source's request is
stamped when it is made, so a turn already running does not take it as its own. When
that turn started with a request that still waits, the stamp it claimed with is kept,
since its commits read from it whether the turn is full, and the state records
`full_again` beside it: the turn's last commit clears its own request and writes the
other as a full request stamped then, which the next turn answers. The op's own audit
row carries the source and the counts, never an address, an upstream id or a title. A
caller without the writer role on the namespace is refused by the namespace gate
(403), whether or not the source exists.

**The turn ops.** `knowledge.source.worker.put` reads the list after it has proved the
turn and checked the upload: for a listed address it writes nothing and answers
`unchanged`, a status every worker already handles. `knowledge.source.worker.claim`
reads the list under the turn lease before it answers a turn and retires every live
copy at a listed address in the source's key range. The op does not take the turn
lease, so an upload that passed its check before the document was listed can still
write its copy; the claim of the next turn retires it. The same claim retires a copy
written through a replica that does not read the list.

**What the worker skips.** A claimed turn's `excluded` holds the `document_id` of each
entry whose address is the one the source stores that id at, from the read of the list
that retired the copies: an entry at any other address is left out, so the worker skips
only a document whose upload would store nothing. The worker's engine drops those ids
from every page of the listing before anything else. A dropped document is not asked
for among the source's copies, not fetched, not uploaded and in none of the turn's
counts, so it takes none of the turn's `documents_per_turn`; it is never reported
`gone`, and a full listing is no evidence that it is `absent`. The engine keeps no list:
each turn reads the one its claim answered, so a change to the list holds from the
source's next claim. A worker that does not read `excluded` uploads the document and is
answered `unchanged`; a claim answered without the field skips nothing, and the upload's
answer decides.

**A list that does not decode.** A row whose `detail` is not the list the encoder
writes (not JSON, not a list, an entry without exactly the three text fields, a
repeated or empty address, more than the bounds, or a list with no source id) is never
read as empty. `claim` skips the source and names it in `attention` with `blocked` and
`exclusions_unreadable`; a `put` in a running turn releases the turn's lease and
answers `CLAIM_LOST`; `knowledge.source.list` and `knowledge.source.inspect` show the
same status and reason. A call of `knowledge.source.exclude` writes the row again from
the documents it names, which ends the state.

**What the sync worker's own sources get.** For a source shown to every reader of its
namespace the op keeps the list and retires the copy, and the sync worker's turn stores
no document at a listed address. The turn asks one predicate before it fetches a
document and again before it writes one (`_may_write`): the address holds no document
of another writer and is not on the source's list, which is read fresh each time by one
statement on the table's sort key. A listed document is counted among the turn's
skipped documents and costs no fetch. A list that does not decode fails the turn at
the first document it would fetch, with the error `exclusions_unreadable`: nothing is
stored and the turn's stamp stays, so the turn after the list is written again lists
the same documents. The list does not decide a retirement: a live copy at a listed
address is still the source's to retire when the upstream stops serving the document.
A copy that is live at a listed address (written through a replica that does not read
the list, or by a write that passed its check before the document was listed) stays
until `knowledge.source.exclude` names its address in `add` again, which retires it.

### Copies of a connection nobody verified

An assigned source's copies are served for a bounded time after its connection was last
verified: `LOOM_KNOWLEDGE_SOURCE_WORKER_COPY_MAX_AGE_SECONDS`, 604,800 s (seven days) at
its default and never under 3,600 s. The time counts from `sync.verified_at`, the last
turn its worker subject ended without an error, or from the source's creation when no
turn ever ended so or the source has no state. Past the bound the
`knowledge_source_retire` worker queues a retirement entry with `reason` `expired`, and
the queue retires the copies as it does for a removal.

A second bound withholds the copies and deletes nothing:
`LOOM_KNOWLEDGE_SOURCE_WORKER_COPY_WITHHOLD_SECONDS`, 129,600 s (36 hours) at its default
and never under 3,600 s, counted from the same time. The smaller of the two bounds
withholds. The default is 36 hours and not a day because a container listed in full once
a day renews `verified_at` once a day: at a bound of a day, one missed turn would
withhold every copy of a source whose worker is healthy.

Past the bound every served read answers as for a document that does not exist. A search,
a list and every answer ranked from the chunks leave the copy out. A read of one document
(`knowledge.get`, `knowledge.outline` and its read of one section,
`GET /v1/knowledge.download`, a citation check, `knowledge.dataset_get`,
`knowledge.dataset_approve` and `knowledge.query`) answers what it answers at an address
that holds nothing. `knowledge.dedup_list`, the documents `knowledge.inspect` names and
the documents a draft of `namespace.tune` names leave it out. `knowledge.reads` counts the
`knowledge.get` calls of the event log at any address, so it reports those at a withheld
address as it reports those at an address that holds nothing. `namespace.worklist` lists
an open report about a withheld copy with no address, as for a document the namespace no
longer holds
([reports in the worklist](../features/namespaces-and-sharing.md#reports-in-the-worklist)),
and neither lists nor counts its stale sections or the agents' drafts of it; the weekly
reminder and `namespace.list_mine`'s review counts leave those drafts out too.
The rows are not changed,
so the copies are served again once a turn ends without an error, with no upload and no
embedding: by the next request on the process that took the worker's commit, and within
30 s on every other.

The address decides: a document a member stored under the source's address prefix
(`source-doc:<source id>:`) in the source's namespace is withheld with the copies and
stays stored. An address of any other form is never withheld, and a read of one costs no
statement.

A withheld copy is still seen by the readers that do not serve it, each for one reason:

| Reader                                                                               | Why it sees a withheld copy                                                |
| ------------------------------------------------------------------------------------ | -------------------------------------------------------------------------- |
| The worker subject's page of stored copies and its turn                              | A turn that verifies again uploads only what changed.                      |
| Erasure, and the erasure export                                                      | A withheld copy is stored content, so an erasure covers it.                |
| The retirement worker and the sync passes                                            | They retire and reconcile the stored rows.                                 |
| A write at the address, a move, a restore                                            | A write goes over the stored head, as at a served address.                 |
| The CLI's offline commands                                                           | They run on the operator's host and serve no request.                      |
| Totals (`knowledge.inspect`, health, the limits) and the figures of `namespace.tune` | A count of stored rows names no document.                                  |
| Reads of a mirror namespace                                                          | A mirror namespace holds no assigned source, so nothing in it is withheld. |
| A store read inside a reader that applies the bound                                  | Its caller dropped the address or the row before or after the read.        |

`tests/unit/test_document_store_readers.py` lists every function that reads the document
tables as applying the bound or as one of these. A statement an analyst runs against the
tables is not covered: the bound is applied by the served operations, not by the tables.

A process reads a namespace's assigned sources and their `verified_at` at most once in
30 s and compares them with the bound on every request, so a changed bound applies to the
next request. A request that cannot read them, or whose namespaces not yet kept hold more
than 10,000 assigned sources, leaves out every address under `source-doc:` in the
namespaces it reads, and its `degraded` notes say `knowledge: copy_stamps_unread`.

The [weekly reminder](stewardship.md#reminders) of a namespace that named a reminder inbox
counts the sources whose copies are withheld and gives the earliest time a deletion is
due (`sources_withheld` and `sources_delete_at` in the task's `waiting` map). One such
source causes the week's task. The task names no source and no document.

`knowledge.source.list` and `knowledge.source.inspect` say when each bound is reached and
what is withheld now, in the `sync` block of an assigned source whose assignment decodes,
paused or not and whatever its status:

| Field                | Value                                                                                                                                                                                             |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `copies_withheld_at` | When the copies stop being served unless the worker verifies the connection first: the time the bounds count from plus the smaller bound, ISO UTC to the second. A time in the past has happened. |
| `copies_delete_at`   | When the copies are deleted unless the worker verifies the connection first: the same time plus the copy age bound. Once it has passed, `copies_expired_at` says when the retirement was queued.  |
| `copies_withheld`    | How many live copies of the source are withheld now, 0 when it holds none. `null` for a source that is not withheld, for one past its deletion time and for every other kind of source.           |

In `copies_withheld`, and in the list's `copy_counts.withheld_sources`, a source is
withheld while `copies_withheld_at` has passed and `copies_delete_at` has not. A source
past its deletion time is told by `copies_expired_at`: counted as withheld, it would stay
marked for as long as it exists, for copies that are gone. A withhold bound at or above
the copy age bound gives two equal times, and no source is then withheld: its copies are
served until they are deleted. The fields say what a person is shown and decide nothing
about serving: a read leaves out the copies of a source past either time until a turn
verifies it or the queue retires them.

`copy_counts.withheld_sources` counts by time alone, so a withheld source that holds no
copy counts, with `copies_withheld` 0. The numbers of one list come from one statement
over the withheld sources' own key ranges, grouped by the source id each address names:
what it reads follows the withheld sources, the granules their key ranges lie in, and
does not grow with the copies a served source holds. A list with more than 500 withheld
sources runs one such statement for each 500, and a list with none runs none; `inspect`
counts its one source's key range. The number is of the copies the worker wrote: a
member's document under the source's address prefix is withheld with them and is not in
it.

The same block says whether the source's own rhythm is slower than a bound:

| Field                  | Value                                                                                                                                                                                                             |
| ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `verified_gap_seconds` | Seconds between the source's last two turns that ended without an error. Until the first turn of its second pass, the seconds between turns its schedule gives ([when a source is due](#a-worker-subjects-turn)). |
| `outside_bound`        | `withhold` when the gap is above the smaller bound: the copies are withheld between turns. `delete` when it is above the copy age bound: they are deleted and imported again between turns. Empty when neither.   |

The gap is one number in the source's sync state (`verified_gap_s`), written by the commit
that ends a turn without an error, as the whole seconds since the verified time it
replaces. A first verified turn has no earlier time and writes none, so the source is
judged by its schedule until its second. A turn that goes on with a partial listing is
due at once and belongs to the same pass over the source, so it keeps the gap that pass
began with when that is the longer, and writes none when that pass is the source's first;
the first turn of the next pass replaces it. A
turn that ends with an error moves neither the verified time nor the gap. One long outage therefore flags the source until its next
verified turn, which is what its copies went through. `delete` outranks `withhold`, a gap
equal to a bound is not flagged, and both bounds are read on every call, so a changed
bound moves the flag on the next request. The flag reports a schedule and decides nothing
about serving.

Both times are derived on each request from the registry row, the sync state and the two
live settings, so a changed bound moves them on the next call and nothing is kept on a
replica. The list reads the states itself, and a served read compares the stamps its
process kept for up to 30 s: for that long after a worker verifies, the list can show a
source as served while a search on another process still leaves its copies out.

This is the one exception to the rule that Loom deletes only what its writer asked to
delete ([invariants](memory-architecture.md#invariants)): nobody asked for this
retirement. A copy is served to every reader of the namespace on the strength of the
worker subject's last read, and `verified_at` is that subject's own statement, no
evidence of a reader's permission. When the statement stops being renewed, Loom has
nothing that says the documents still exist upstream or that the account may still read
them, so it stops serving them. The exception is narrow by its selection: the entry
retires what a removal's entry does, the live rows of the source's key range
(`source-doc:<source id>:`) that carry the sync worker's actor. A document a person or
an agent wrote carries its writer's actor and is not selected, whatever its address or
tags.

The bound covers three cases:

- **A worker that stopped.** Its sources keep their last status, often `ok`, and no turn
  ends.
- **A connection that waits for a person.** `needs_reconnect` starts no turn until
  somebody reconnects the account. An upstream that withdraws the account's access
  reaches Loom as `needs_reconnect`, so the bound is how long those copies are served.
- **A source blocked by a changed mapping.** `blocked` with `mapping_changed` holds every
  source of that connection at once, so all of them expire together when the mapping is
  not approved within the bound.

A turn that ends with an error does not renew `verified_at`, so a source whose turns
keep failing expires too. A refusal on Loom's side is a count, not an error
(`over_cap`, `over_budget`): a source at its document limit whose turns end clean keeps
its copies. A paused source is not claimed, so it expires once the bound passes.

Each pass of the worker reads, before its queue, one page of the active assigned sources
of every org: one statement, 1,000 rows at most, ordered by the org's SHA-256, the
namespace and the name, then one read of the sync states per namespace in the page. For
a source past the bound it reads whether one copy is live and whether a turn holds the
source's lease. A source with no copy gets no entry. A source with a turn in flight is
left for a later pass. For the rest, under the namespace's source lease and behind the
erasure fence, the pass reads the row and its state again, writes `copies_expired_at`
and an empty `last_full_at` to the state, and queues the entry. The row stays active
with its name, status and registration, and the worker does not hold back an `expired`
entry for an active row, as it does a `removed` one. A source whose entry is pending is
not queued again, which would move the age that clears the entry.

While the entry is pending no turn of the source is claimed. The entry is cleared as a
removal's is, once no copy is live and it is older than a turn's bound plus 60 seconds.
The next turn is then a full one: it lists everything, and each document is converted
and embedded again. That import is what an expiry costs.

The scan fails closed and never widens. A read that fails (the page, the states, the
copy read or the lease read) ends the scan for that pass with nothing more queued and
the pass noted `SYNC_FAILED`; the queue still runs. A source that cannot be expired this
pass (its namespace is being erased, or its source lease is busy) is noted the same way,
skipped, and read again on the next sweep.

The scan starts no namespace after 15 seconds of the pass and resumes where it stopped.
Its position (the org's hash, the namespace and the name) is kept in the worker's resume
cursor after the queue's position, in the cursor's second string. A build without the
scan reads that whole string as the queue's position, where it sorts as its start does,
and writes the cursor back without the rest, so during a rolling upgrade the queue reads
the same page and the scan starts over
([rolling upgrades](rolling-upgrades.md#the-rules), rules 4 and 81). A
deployment with more than 1,000 assigned sources is swept over several passes, one page
each, a sync interval apart; the worker idles only when its queue is empty and the scan
is back at its start. A sweep that expires many sources takes more passes, because each
expiry is written under its namespace's source lease inside the scan's 15 seconds. So a
source's entry is queued within the bound plus one sweep.

The copies are served until the queue reaches the entry. A pass reads one page of 40
entries and starts no source after three quarters of its 60 seconds, so when many
sources expire together (a lowered setting, a fleet parked past the bound) their copies
are retired at most 40 sources a pass, a sync interval apart. Until the queue reaches an
entry its source's copies are still served, and until the entry is cleared no turn of
the source is claimed.

The bound has to stay above the longest time between two turns of a healthy source. A
listed container that is not asked only for what changed (`selection: listed`,
`changed_since: false`) has one turn per
`LOOM_KNOWLEDGE_SOURCE_SYNC_FULL_INTERVAL_SECONDS`
([when a source is due](#a-worker-subjects-turn)), and only a turn's last commit without
an error renews `verified_at`. At a bound equal to that interval the source is past the
bound from the moment its next turn is due until its worker claims it, and a sweep in
that window expires it. Under that interval it expires between every two turns, and an
expiry does not move the time the next turn is due, so the source holds no copy until
that turn imports everything again. So the setting stays above the full interval plus a
turn's bound (`LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS`) and one sweep.

The two bounds and the full interval are live settings, and a change of one answers what
it means for the sources already there. The change is stored and audited first, whatever
the warning: a warning never refuses a value, and the answer carries the value before
and where it came from, so the change can be taken back
([override a live setting](../operations/runtime-settings.md#override-a-live-setting)).

| Changed setting   | Warning                    | When                                                                                                                                                             |
| ----------------- | -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Either bound      | `bound_shorter_than_turns` | An active assigned source of any org has a stored gap above the new value. It names 20 such sources (org, namespace, name, gap) and counts the others in `more`. |
| The full interval | `interval_reaches_bound`   | The new value is at or above the smaller bound: a container listed whole has one turn per full interval. No source is read.                                      |
| Any of the three  | `advice_unavailable`       | The sources could not be read. The change is stored.                                                                                                             |

One statement finds the sources: the registry's active assignments select their state
rows by the state table's sorting key, and the statement returns those whose stored gap
is above the value, with their count, in the order of org, namespace and name. A source
with fewer than two verified turns has no stored gap and is not named: the list's
`outside_bound` judges it by its schedule. Source names of every org are answered only to
a platform administrator, by the settings route and by `loom settings`, which holds the
deployment's stores. A cell action's answer leaves the cell, so `cell.settings_set`
answers the warning with no source named and all of them counted in `more`.

Lowering the copy age bound expires, on the next sweep, every source not verified within
the new value.

Each pass counts three things, which name no org, namespace or source:

| Count             | Sources                                                                                                |
| ----------------- | ------------------------------------------------------------------------------------------------------ |
| `expired_silent`  | Expired by this pass while `ok`, `importing` or `failed`: their worker stopped.                        |
| `expired_waiting` | Expired by this pass while `needs_reconnect`, `blocked`, `revoked` or paused: a person must act.       |
| `silent_over_day` | Silent: still inside the bound, not paused, `ok` or `importing`, and not verified for more than a day. |

"Silent" has one definition, `silent` in
`server/knowledge/domain/source_worker_schedule.py`, which the pass and the source list
both call. Each count is what one pass saw: one page of the scan, 1,000 sources or 15
seconds, so on a deployment with more assigned sources than a page a single pass is not
a total.

The worker's pass is private, so its `loom.worker_status` row holds a code and no
duration, outcome or error text. The three counts are the exception: the pass declares
them (`pass_context.public_counts`), and the supervisor writes the keys
`PUBLIC_COUNTS` names for the worker into the row's `detail`, on every pass, a failed
one and a pass that counted nothing included. A count of 0 therefore says that a pass
ran. The pass also writes them to one log line when any is above zero.

They are read from the stored rows, so every replica answers the same and a restart
loses nothing:

- `GET /v1/admin/workers.status` (a platform administrator) carries, on the
  `knowledge_source_retire` entry, `counts` (the newest stored pass) and `counts_28d`:
  `silent_over_day_max`, the largest `silent_over_day` of one pass in 28 days;
  `expired_silent` and `expired_waiting`, summed over them; `passes`, how many passes
  carry counts; `days`, the window; and `first_pass_at`, the start of the oldest of
  them. A pass of a build that records no counts is not in `passes`, so `first_pass_at`
  and `passes` say how much of the window the reading covers. Either key is absent
  while no stored pass carries a count.
- `loom workers status --worker knowledge_source_retire` prints both.
- The dashboard's Health page shows both on the worker's row.

The counts span every org, so no operation, health answer or in-process status a tenant
reads carries them. A namespace's readers get their own namespace's numbers from
`knowledge.source.list`: `copy_counts.silent_sources` (the assigned sources whose
`sync.silent` is true) and `copy_counts.expired_sources_week` (those whose
`sync.copies_expired_at` is within the last seven days), counted over the sources the
list shows, beside `copy_counts.withheld_sources`.

### What differs from a source read through the operator's worker

An assigned source's copies are read by every reader of its namespace on the strength of
the worker subject's reads, within the two time bounds
([where an assigned source lives](#where-an-assigned-source-lives),
[copies of a connection nobody verified](#copies-of-a-connection-nobody-verified)). A
source that is revoked or that nobody verifies loses its copies
([a worker subject's turn](#a-worker-subjects-turn),
[copies of a connection nobody verified](#copies-of-a-connection-nobody-verified)). An
assigned source syncs under either storage authority
([a worker subject's turn](#a-worker-subjects-turn)).

A source read through the operator's source worker keeps owner-only copies, served on
evidence of the owner's own access, and is refreshed only under the Postgres knowledge
authority; its requirements, with the test that shows each, are in
[requirements and their tests](mcp-source-worker-boundary.md#requirements-and-their-tests).

### Many sources in one org

Three bounds decide how an org with thousands of assigned sources behaves:

- **A first import is paced by the org's write bucket.** A turn of a source that lists D
  documents on one page sends D `put`s and two `commit`s, so N sources send N × (D + 2)
  requests of `source.worker.write`: 200 at once and 20 a second for the org at the
  defaults, however many workers send them. A turn's polls, one `claim` and one `stored`
  for each listing page of up to 500 documents, and in the turn that ends a full
  listing of a `listed` source one more for each 500 copies it holds, draw
  `source.worker.poll`: 200 at once and 40 a second. A
  fleet that is the org's only active trust domain and sends under those rates is never
  refused by the org; beside other active domains it sends under its equal part of them
  (below). Every read of an
  agent's `claim` names its caller's home namespace; it still reads the whole index
  granule those rows are in, which the org's other sources share. The `claim` of a
  subject that is no agent's reads the org's registry rows once and draws the
  namespace tier on a slot of its own per subject.
- **Sources that expire together are retired a page of the queue a pass.** The scan
  queues what it reaches in its 15 seconds, each expiry under its namespace's source
  lease, and the queue then retires 40 entries. An entry queued behind the queue's
  position is read by the next sweep, and an entry is cleared only by a pass that finds
  it old enough. So N sources take at least N / 40 passes, a sync interval apart, until
  no copy is served, more when a pass's seconds end before its 40 entries (9 for the
  200 below). Passes that run back to back, as the test's do, take N / 40 more to clear
  the entries (5 below). Passes a sync interval apart at the defaults clear an entry as
  they retire its copies, as stated under the table.
- **A deep source is retired inside its removal.** The request retires pages of 500
  copies for up to 20 seconds, and the worker's pass takes what is left.

`tests/integration/test_document_worker_load.py` measures the three. Its first test runs
80 sources of 5 documents by default, two pages of the retirement queue. The table is
from runs with ClickHouse held to two cores, one server process and the fake embedder:
its first five rows from one run of the first test with 200 sources
(`LOOM_LOAD_SOURCES=200 pytest tests/integration/test_document_worker_load.py -q -s`),
and its last two rows with `LOOM_LOAD_LEG=deep`. The wall-clock numbers are upper
bounds: the machine ran other work. Rows, bytes and memory are each the largest over the
statements, from `system.query_log`.

| Run                                      | Result                                                                                               |
| ---------------------------------------- | ---------------------------------------------------------------------------------------------------- |
| 200 sources of 5 documents, first import | 393 s, no request refused                                                                            |
| The same sources, all expired at once    | 9 passes until no copy is live, 5 more to clear the entries; the longest pass 42 s of its 60         |
| The same sources, imported again         | 311 s, no request refused, every document uploaded again                                             |
| A `claim`'s reads                        | 432 rows, 93,807 bytes, 4.8 MB of memory (34 rows with 8 sources)                                    |
| A retirement pass's two discovery reads  | 1,112 rows, 184,662 bytes, 5.2 MB of memory                                                          |
| `remove` of a source of 5,000 copies     | 3.3 s in the request, ten pages of 0.23 to 0.31 s each; no copy live when it answers, no pass needed |
| Expiry of a source of 2,000 copies       | one pass of 2.2 s, four pages of 0.26 to 0.34 s each                                                 |

For a larger org an operator raises the org's limits of the two rate classes, not a
setting: `POST /v1/admin/ratelimit.set` with `{org, op_class, capacity, rate}` for
`source.worker.write`, and for `source.worker.poll` when a `claim` or `stored` is
refused. The limits hold for every worker of the org together; another org draws its
own. Nothing is raised for the expiry drain: its pace is at most 40 entries a sync interval
(`knowledge_source_sync_interval_seconds`): at least 31 hours for 5,000 sources at the
defaults until no copy is served. At the defaults a sync interval (900 s) is longer than
the age that clears an entry (660 s), so the pass that retires the copies of an entry an
earlier pass queued also clears it. An entry the queue reaches in the pass that queued
it is read a second time, by the next sweep.

**One trust's fleet cannot take another's part of the org's limits.** The agents of one
workload trust (`sa:<trust>:<agent>`) are one trust domain. For each of the two worker
classes the org's limit is divided, in equal parts, among the trust domains of the org
that made an attempt in that class in the last minute, admitted or refused, and an
agent's call must also pass its domain's bucket (`server/core/ratelimit.py`,
`GROUP_CLASSES`). The bucket is drawn and given back with the org's, from the verified
token. One active domain has the whole limit and is admitted as the org bucket alone
admits it; a domain silent in a class for a minute is no longer counted there, and is
counted again at its next attempt, before that attempt is judged. The split is not
weighted by sources or agents, and it has no setting and no override: an operator still
raises the org's limit, which every share follows at its next check. A worker subject
that is no agent's draws no share. Calls in the carved-out `bench` traffic class are
counted apart, as their buckets are apart: a benchmark's domains divide the `bench`
limit and take no part of the limit production draws.

Each process counts the domains whose requests it served, in its own memory: the count
is derived from traffic, is never the authority for anything else, and starts again
after a restart. With one web worker a replica that is every domain the replica serves,
and each replica divides its own part of the org's limit. With several web workers on
one bucket table (`LOOM_RATELIMIT_SHARED`), a process that serves none of a domain's
connections does not count that domain, and the other domains draw a larger share
through it: the late domain's rate then lies between its share and what the org's bucket
alone would leave it, and the org's bucket still bounds the sum.

In the same test file, `test_a_late_trust_domain_gets_its_share_at_ci_size` imports 2
sources of one trust domain, 10 documents each, alone and then beside 18 sources of
another domain that start first, with the org's write limit a hundredth of the default
and the workers on a simulated clock, where each op costs 0.25 seconds, so the run is
the same on every machine. The late domain starts when a write is first refused. The
test fails when it takes three times its time alone or more:

| Run                                           | The late domain's 2 sources end after | Against alone |
| --------------------------------------------- | ------------------------------------- | ------------- |
| Alone                                         | 958 simulated seconds                 | 1             |
| Beside 18 busy sources                        | 1,032 simulated seconds               | 1.08          |
| Beside 18 busy sources, the org's bucket only | 13,732 simulated seconds              | 14.33         |

The last row is the same run with `GROUP_CLASSES` empty, so that no trust-domain bucket
is drawn. In each run one of the two sources has a turn whose last commit is refused and
waits out that turn's bound of 600 seconds, which is most of the time alone.

**A sync write reads its own source's copies, not the namespace.** A worker's `put` and
the sync worker's write of an item it fetched store the document as `knowledge.upsert`
does, without its two duplicate hints: those read the document hashes and the chunk
hashes of the whole namespace, and no caller reads a sync write's answer. A caller's
`knowledge.upsert` still runs both. In the same test file,
`test_a_puts_read_rows_do_not_grow_with_the_namespace` uploads 40 documents of one source
beside the documents another writer holds in its namespace and sums each upload's reads
from `system.query_log`. The most one upload read:

| Other writer's documents | Rows read by statements over `loom.documents` alone | Rows read by every statement |
| ------------------------ | --------------------------------------------------- | ---------------------------- |
| 2,000                    | 284                                                 | 3,489                        |
| 10,000                   | 457                                                 | 5,728                        |

The second row is `LOOM_LOAD_OTHERS=10000` on that test. The first figure sums the
statements whose only table is `loom.documents`; a statement that also reads
`loom.chunks`, such as the read of the copy at the upload's address, counts in the
second figure alone. The test fails when the first figure is above the source's copies
plus 1,000. It does not bound the second: an upload's two point reads of `loom.chunks`
each read one index granule of a merged part, the chunks of its neighbours in the sort
order included, so those rows follow the granule and not what the namespace holds.

The run embeds with the fake embedder, so it does not cover embedding latency or an
embedding budget that refuses (`over_budget`). Two legs of the test run on request and
state no number here: `LOOM_LOAD_LEG=saturation` (50 sources of 200 documents against an
org write bucket a hundredth of the default, beside five sources that start once the
bucket is empty) and `LOOM_LOAD_SOURCES=5000 LOOM_LOAD_DOCUMENTS=2` on the first test.

## Items and links

A source's items are its things to read, of mixed types:

| Kind     | Item `type`        | Fields                                                                                        | Reads                                                                                                                                  |
| -------- | ------------------ | --------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `gdrive` | `folder`           | `id`, `recursive` (default `false`)                                                           | the folder's files; with `recursive`, every subfolder's too, to a depth of 8 and at most 500 subfolders per source (both not settings) |
| `gdrive` | `file`             | `id`                                                                                          | one file of a kind `include` names                                                                                                     |
| `gdrive` | `shared_drive`     | `id`                                                                                          | every file of a shared drive                                                                                                           |
| `gdrive` | `filter`           | any of `name_contains`, `kinds`, `modified_after` (a date), and optionally `in` (a folder id) | the files that match, as a query the server builds                                                                                     |
| `notion` | `page`, `database` | `id`                                                                                          | as today's `page_ids` and `database_ids`                                                                                               |
| `linear` | `project`          | `id` or `slug_id`                                                                             | the project's documents, as today's `project_ids`                                                                                      |

Every id keeps today's alphabet check, since an id goes into a store query or a request
path. A `filter` never takes a raw query string: each field has a pattern (a name
fragment of printable characters, an ISO date, `kinds` from the `include` table), quotes
and backslashes are escaped, and `server/clients/gdrive.py` builds the query, so a
caller cannot widen a listing past what the fields say. `include` stays the source-wide
file-kind filter.

A source holds at most 300 items (a wire contract, not a setting; a `linear` or `notion`
source keeps its 20 until its turn bounds what it lists), and at most
`LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS` documents (default 50,000). The bound counts the
source's stored documents plus the new ones a turn writes (at most 200,000, since the
paged read of the stored copies costs about the square of the bound over 10,000). A turn
over it (a listing grown past it, an item swap whose new files are listed before the old
copies retire, or a lowered setting) holds back new documents only: it finishes its
listing, rewrites changed lists, retires, and lands its listing row, so its copies drain
back under the bound and no list goes stale; `inspect` and `loom doctor` show
`too_many_documents` meanwhile, with the count, for a `namespace` source; for a mirrored
source, its connected owner sees the code without the count, and a platform admin sees
both (exception 4). The read of a source's stored copies goes in pages by `source_uri`,
so it never cuts one off. A listing asks the store about at most 50 parent folders per
query (not a setting), so a source of many folders lists in several queries; a recursive
folder's subfolders are walked on every listing, so a new file in a new subfolder
arrives with the next turn, and files moved in with it (a move keeps a file's change
time) with the next full listing; a walk the pass deadline cuts leaves the listing
incomplete, so the turn keeps its stamp. A walk cut at its depth or folder bound still
lets a full turn retire a file the store reports deleted or trashed, or one of a kind
`include` no longer names, but never one the listing merely lacks, since it may sit
below the cut.

A probe checks a bounded sample: every item while there are at most 20, otherwise the 20
items added last, and the answer says `sampled: true` with the number checked, which is
shown wherever the item count is.

On a mirrored source, the probe and the status hold back what depends on what a person
can read:

- A mirrored source's probe answers reachability, the number of items checked and codes,
  never a count, a sample of titles or a summary that names a file, since it lists as
  the owner or as crawled people; which items were checked goes only to a connected
  source's owner and a platform admin.
- To anyone else, a mirrored source's probe, status and `sync_now` answer only
  source-level codes, whether the credential and its scopes work and `owner_inactive`,
  and depend only on source-level conditions, so a held-back code reads as a clean sync.
  `rate_limited`, which grows with how much a source lists, an item refusal, a per-file
  or per-item code (`item <n>: http_404`, `too_large`,
  `extraction_failed:<code>`), the oldest listing start and every last-sync time go only
  to the owner and a platform admin.
- A refused item of the sample refuses `add` or `update` only on a `namespace` source
  and on a connected source probed by its owner; on any other mirrored probe, a platform
  admin's included, items never refuse, and only the source-level codes do. The next
  sync turn reports a refused item as `item <n>: http_404`, to those who see per-item
  codes, and goes on with the rest.

### The link parser

`server/knowledge/domain/source_links.py` turns a pasted link into an item, with no
request to the store:

| Link                                                                                                                                     | Item                                                              |
| ---------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| `https://drive.google.com/drive/folders/<id>`, with or without `u/<n>/` or `mobile/`                                                     | `gdrive` `folder`                                                 |
| `https://drive.google.com/file/d/<id>/…`                                                                                                 | `gdrive` `file`                                                   |
| `https://docs.google.com/document/d/<id>/…`, `…/presentation/d/<id>/…`                                                                   | `gdrive` `file`                                                   |
| `https://www.notion.so/<slug>-<32 hex>`, `https://www.notion.so/<workspace>/<32 hex>`, `https://<workspace>.notion.site/<slug>-<32 hex>` | `notion` `page` (`database` with `?v=`, unless `p=` names a page) |
| `https://linear.app/<workspace>/project/<slug>-<id>`                                                                                     | `linear` `project`                                                |

A shared drive's own link has the folder form: a folder link names a folder, read
without its subfolders, even when it is a shared drive's root; a recursive folder at a
drive's root is turned into a `shared_drive` item by the probe. A link of another host,
with no id, or to something the sync does not read (a spreadsheet, a single issue)
answers `unreadable` with the reason, as does an `open?id=` link, which names a folder
or a file alike. The parser takes a list and answers each link, so a paste of fifty
links shows which three it could not read. It is `knowledge.source.parse_links` (viewer;
no store request, nothing written), which agents use to preview pasted links; `add` and
`update` take links directly. A page link that turns out to be a database is reported by
the probe. A project link carries the project's short id, which `add` and `update`
resolve to the UUID the store's API takes, in one lookup before the probe.

### Wire shape

`knowledge.source.add` takes `items`, or `links` it parses (an unreadable link refuses the
call naming the first 10 with their reasons and counting the rest, `BAD_LINK`), and still
takes `config`, which it turns into items (`folder_ids` into `folder` items, and so on),
so an N-1 client keeps working. `list` and `inspect` answer `items`, and `config` in
today's form when the items can be written in it, else `{}`; a mirrored source answers
`config` `{}` to everyone. A filter has no owner field: it would keep a person's address
in the registry, which outlives their erasure. Its `name_contains` is an admin's text and,
like the source's name, stays in the registry and the audit log after an erasure.

`knowledge.source.update` takes `add_items`, `remove_items` (each also as links) and a new
`include`, probes what it adds with the stored credential (the same sample rule), and
writes the source at its next version under the namespace's source lease. Its audit row
names the namespace and the name; a shared source's also names the items added and removed
and the new `include`, and a crawl's counts the items beside its delegation proof. `add`'s
row names a shared source's items, none of a connected source's, and for a crawl only its
delegation proof, with the `subjects` as keyed hashes. Removing every item is refused
(`BAD_CONFIG`); `remove` ends a source. Changing `access` is a new source. For a `crawl`,
`update` also takes `crawl_options` (its new `subjects` and `directory_subject`). A crawl
update proves the operator before it compares the change and probes the delegation and the
directory instead of the items. Every `update` and `rotate` of a crawl needs the same
roles as `add`, since its credential reads every listed person's drive: a namespace admin
without an org-wide role cannot change whose drives it reads, what it reads of them
(items, `include`) or the key it reads with.

### One document, one owner

In a namespace, one document per address, as today, owned by one source: the source
whose `source:<name>` tag it carries, written by the sync worker (today's ownership
check). Only the owner rewrites the document when its file changes and retires it on
positive evidence (today's retirement rule), and a document another writer (a person, an
agent) wrote is never overwritten or retired by any source, as today. A mirrored
document also carries `source-id:<id>`, the id of the source that wrote it, and in a
mirror that tag, not the name, decides ownership: a later source of the same name owns
none of an earlier one's documents, and the cleanup of a stopped mirrored source retires
by it. Only N writes a mirror, so every mirror document carries the tag. Inside a mirror
a document's `source_uri` is its address with the source id appended
(`<address>#<source id>`; the address is the part before the last `#`, and citations and
answers use it), so each mirrored source writes its own copy with its own list under the
table's key, heads and document machinery as they are, and no source's write or
retirement touches another's copy. The legs answer the address itself, dropping
duplicates after the check ([below](#the-mirror)), and a `get` or `download` of an
address answers the namespace copy when the reader may see it, else the newest mirror
copy the reader may see. Only the owning source's turn writes a mirror document's list;
any other writer of a mirror row (a retention or tier move, a sweep, a reindex) writes a
tombstone or `unread`, never a list it carried. Only those writers and the erasure write
rows under a mirror's name; no request does. How a stopped source's documents and rows
are found and cleaned when several sources, builds or names meet is the implementing
pull request's to specify.

In a namespace, a second source that lists a file at an address where a document is
counts it `skipped`, as today, and fetches no content. No source reads whether another
is live: an address is free exactly when no document is there. Once the owner's document
is retired (by today's [retirement rule](../features/knowledge.md#document-sources), its
`remove` with `delete_documents`), the next source that lists the file writes it as a
new file under its own tag at its next full listing
(`knowledge_source_sync_full_interval_seconds`). A kept document (one a `remove` without
`delete_documents` left) is skipped by every source until `knowledge.delete` removes it,
as today.

So a file that two `namespace` sources reach is written once and read through one
document. Between the owner's retirement and the other source's next listing of the
file, the document is missing; that gap is the cost of keeping one owner per address
there. A mirror pays duplicate chunks for a file two mirrored sources reach instead.

A mirrored predecessor never makes `add` of its name answer `SOURCE_DELETE_PENDING`,
since mirror ownership goes by source id, and it counts toward no source quota while it
waits; its pending retirement shows to a platform admin only. `remove` with
`delete_documents` retires the source's documents, as today, and without it they stay as
kept documents, which `add` of the same name refuses to take over
(`SOURCE_DOCUMENTS_KEPT`, as today). A mirrored source's documents are always retired
([below](#the-mirror)).

## Credentials

A source has a `credential_mode`:

| Mode        | Credential                                                                                                 | Registers it                                                                        | Writes to                                            |
| ----------- | ---------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- | ---------------------------------------------------- |
| `shared`    | Today's: a service-account key, an integration token, an API key                                           | an `admin` of the namespace                                                         | the namespace, or its mirror when `access: mirrored` |
| `connected` | The registering person's own connected account for the kind's store                                        | a person named as `writer` or `admin` on the namespace itself; the source is theirs | that namespace's mirror                              |
| `crawl`     | A service account with domain-wide delegation that reads, as each listed person, what that person can read | an `admin` of the namespace who also holds `org_admin` or `platform_admin`          | the namespace's mirror                               |

The gate of `add`, `update`, `check`, `sync_now` and `remove` drops from `admin` to
`writer`. The handler then requires `admin` for a `shared` source, and for a `crawl`
source `admin` of the namespace with `org_admin` or `platform_admin` on every one of
those ops. A `connected` source's owner is named as `writer` or `admin` on the namespace itself: a
grant held through a group, or on a collection above the place, admits the person at the
gate but is not the owner's standing, which is read from the grants of the place under
the person's own spellings. Without it `add` answers `CONNECTION_UNAVAILABLE`, and a
source whose owner loses it stops. On a `connected` source only its owner adds items or changes `include`, since
the items read with the owner's account; its owner or an admin of the namespace may
`check`, `sync_now` and `remove` it, and only its owner, who sees them, removes its
items. `rotate` stays `admin` (for a crawl, also the org-wide role) and is refused for a
`connected` source, whose credential is its owner's connection. Owners are compared as
canonical subjects (`server/auth/aliases.py` `canonical_subject`), so a person's other
spellings are the same owner.

`LOOM_KNOWLEDGE_SOURCES_MAX_PER_NAMESPACE` (default 8) bounds a namespace's `shared` and
`crawl` sources, as today. `LOOM_KNOWLEDGE_CONNECTED_SOURCES_MAX_PER_PERSON` (default 8)
bounds a person's `connected` sources in one namespace, and
`LOOM_KNOWLEDGE_CONNECTED_SOURCES_MAX_PER_NAMESPACE` (default 64) all of a namespace's,
so writers cannot fill an admin's quota or the sync's passes. A crawl's credential reads
every listed person's drive, which is why it needs an org-wide role; a turn stops a
crawl whose registrant no longer holds `admin` on the namespace and an org-wide role, as
the owner check below stops a connected source.

### Connected accounts

A person connects their own account from the dashboard (Settings → Connected accounts)
or with `loom connect gdrive|notion|linear`. Connecting needs `LOOM_PUBLIC_BASE_URL`:
the redirect URI registered with the store is built from it, never from a request's
`Host`.

- The flow is bound to the browser that starts it, as SSO account linking binds its
  ticket (`_link_cookie` in `server/auth/oauth.py`). The dashboard's page calls
  `POST /v1/connect/<kind>/start` with its bearer token, which must carry a sign-in
  session (`sid`), which a service-account token lacks; the cookie below, not the token,
  is what ties the connection to one browser. The server keeps a single-use `state` in
  Keeper for 10 minutes, bound to the subject and to a random binding it sets in that
  browser as an HttpOnly, `SameSite=Lax` cookie, and answers the store's consent URL,
  which the page opens. The store redirects to `GET /v1/connect/<kind>/callback`, which
  stores the connection only when the request carries the cookie whose binding the
  `state` names; the subject is the one recorded at start. A consent URL sent to someone
  else attaches nothing: their browser has no such cookie. `loom connect` opens the
  dashboard's Connected accounts page for the kind, where the person signs in if they
  have not. PKCE where the store takes it; `include_granted_scopes=false`, so an earlier
  grant of the same client is not folded in.
  After consent succeeds, a callback whose HTTP `Accept` header prefers HTML returns
  a redirect to the fixed same-origin `/settings/connected-accounts` path. Other clients
  receive `{"connected": true}` as JSON. Both responses disable caching, carry
  `Referrer-Policy: no-referrer`, vary on `Accept`, and clear the browser binding cookie.
  The dashboard URL carries no code, state, token or caller-supplied return address.
- Scopes, the narrowest each store has:
  - `gdrive`: `https://www.googleapis.com/auth/drive.readonly`, `openid` and `email`
    (which the token answer spells `https://www.googleapis.com/auth/userinfo.email`).
    The Drive scope is a restricted one, so the operator registers an OAuth client that
    the store treats as internal to the org's workspace; a public client needs the
    store's verification first. `drive.file` with the store's file picker reads only
    files picked in a Loom page, never a folder's later files or the recordings folder,
    so it is not offered. The store's device grant does not issue Drive scopes.
  - `notion`: the public-integration OAuth, where the person picks the pages to share on
    the consent page. The operator registers read-content capability only, without
    write, comment or user-information capabilities. The OAuth flow has no documented
    scope parameter; token introspection can report an opaque scope, without a
    documented mapping to capabilities. Neither that value nor its absence proves the
    registration is read-only. The registration is the permission bound; a display
    email is optional because reading it needs a separate user-information capability.
  - `linear`: an OAuth application with the `read` scope and `actor=user`.
- `GET /v1/connect/<kind>/callback` exchanges the code. Each granted scope is mapped to
  its canonical name, and a granted scope outside the kind's set refuses the connection.
  The callback stores in `loom.connected_accounts` the canonical subject, the kind, the
  store account's id, optional display email, scopes and refresh token. The store id and
  email describe the connected account; neither changes the person's Loom identity or
  grants namespace access. A usable refresh token is required for ongoing sync,
  including for `notion`; a missing token refuses the connection instead of falling
  back to storing an access token. The refresh token is sealed under the purpose
  `connected_accounts.credential`, which `loom secrets reseal` covers. An access token
  is held in memory only. The optional display email is sealed separately under
  `connected_accounts.email`; neither value is copied into a source row.
- Refresh for a source retains its account generation and source binding across provider
  work. One reservation owns the account generation at a time. A successful rotation
  is sealed only while the owner, account fence and reservation remain current; source
  or requesting administrator loss then refuses delivery without discarding that rotation.
  Disconnect, replacement, erasure or deactivation cannot be undone by an older refresh. A cancellation or lost response
  does not prove the provider left its token unchanged, so a retry needs the provider's
  documented recovery guarantee. Missing expiry metadata does not justify an invented
  lifetime or permanent access-token fallback.
- Each native HTTP call receives an internal `CheckedAccess` checkout rather than an
  ordinary credential string. It retains the owner, source id and connection generation,
  rechecks standing after pacing and before dispatch, and rechecks after the bounded
  response stream closes. Its deadline covers those waits and the body read. It cannot
  be converted into a shared credential or serialized, and it forwards credentials only
  to the provider's fixed native API paths, without redirects. A source changed during
  the request discards the result.
- Provider token contracts differ:
  - `gdrive` can omit a replacement refresh token. Retain the existing refresh token in
    that case. Revoking a token affects the person's grant across the OAuth project's
    clients. Use a project dedicated to document connections; unrelated applications
    must not share that revocation boundary. Other affected connections stop when
    refresh is refused.
  - `notion` refresh replaces both access and refresh tokens. The authorization guide
    requires the pair, while the response reference permits a null refresh token; a
    reply without usable replacement material is unavailable. The documented REST flow
    supplies no token lifetime, PKCE or lost-response recovery guarantee to assume.
  - `linear` refresh replaces both tokens and renews the refresh token's 30-day lifetime.
    Track access expiry from `expires_in`. The provider documents a 30-minute recovery
    window for a lost successful refresh response, excluding revoked or replaced
    credentials; this does not permit retrying another provider's rotation.

  These contracts follow the stores' authorization references:
  [Drive](https://developers.google.com/identity/protocols/oauth2/web-server),
  [page-store authorization](https://developers.notion.com/guides/authorization/overview),
  [page-store refresh](https://developers.notion.com/reference/refresh-a-token),
  [capabilities](https://developers.notion.com/reference/capabilities),
  [token introspection](https://developers.notion.com/reference/introspect-token) and
  [tracker authorization](https://linear.app/developers/oauth-2-0-authentication).

- A connection belongs to the subject that made it, and only that subject's sources use
  it. `connection.list` and `connection.disconnect` act on the caller's own; an erasure
  of the person deletes its connections and retires their sources
  ([erasure](#erasure-and-audit)). An org admin sees in admin Users which kinds each
  person has connected, never a token or the store account's email.
- Connecting again with another store account replaces the connection and stops the
  sources that used the old one, as a disconnect does: their items were chosen for the
  old account.
- Every path that ends a connection (`connection.disconnect`, connecting again with
  another store account, a SCIM deactivation for every subject it revokes, an erasure of
  the person, a restore) ends it in one order: it unseals the credential into memory,
  clears the sealed credential and marks every source that uses it inactive (the part
  that fails closed), and only then revokes at the store with the token in memory, best
  effort, under a short timeout and outside any lease or claim, as SCIM revokes tokens
  past its leases; a revoke that hangs or fails leaves the credential cleared. Local
  disconnection is complete independently of remote revocation. The page store's
  [revocation reference](https://developers.notion.com/reference/revoke-token) documents
  access-token revocation, without promising refresh-token or whole-grant revocation.
  An access-token revoke therefore cannot be reported as invalidating its refresh
  family. If only refresh material is available, bounded refresh solely to obtain an
  access token for revocation may follow local inactivation; no replacement credential
  is persisted. An unavailable or unproven remote revocation remains so, and the person
  can remove the integration's grant at the store. The sync worker then retires those
  sources' mirrored documents. A turn also checks the owner: a
  source whose owner subject is revoked, deactivated, or no longer holds `writer` on the
  source's namespace is stopped (written inactive under the source lease,
  `status: owner_inactive`) and goes as a removed source does, so a missed hook fails
  closed.

A connected source reads the person's own files, the files and folders shared with them,
their recordings folder, and the pages and projects they can read. It reads no
directory, so it expands no group ([below](#who-may-read)).

### Org-wide crawl

A `crawl` source's credential is a service-account key whose client id the org's workspace
administrator granted domain-wide delegation for `drive.readonly`,
`admin.directory.group.member.readonly` and `admin.directory.user.readonly`. Its
`crawl_options` field holds `directory_subject` (a workspace administrator the directory
reads impersonate) and `subjects`: people (emails) and groups (group emails), whose
members the directory read lists at each turn, at most 2000 people, and at most 2000
member rows of any type in one group (neither a setting). For each person the sync
exchanges the key for a token that impersonates them (the JWT bearer grant with `sub`) and
lists the source's items as them. A typical config is a `filter` with `kinds: [docs]`
and `name_contains` over a group: every member's matching Docs, meeting notes among them,
without anyone connecting. Each turn's expansion leaves out every person SCIM has deactivated or deleted
([erasure](#erasure-and-audit)).

The probe checks that the delegation grants no write on what the crawl reads: it asks
for each of the three scopes, which must be granted, and for
`https://www.googleapis.com/auth/drive`, `admin.directory.user`, `admin.directory.group`
and the distinct `admin.directory.group.member` write scope, which the store must
refuse; a credential the store grants any of them is refused (`CREDENTIAL_REFUSED`). A
network failure, a rate limit, a 5xx or the registration's deadline answers
`BACKEND_UNAVAILABLE` instead, since the store refused nothing: retryable from `check`,
while `add`, `update` and `rotate` report `retryable: false` as non-idempotent ops,
although a failure before the commit wrote nothing. It cannot prove the delegation
grants nothing else (a mail scope, say), and the page says so to the admin who registers
it. The audit rows of `add`, `update` and `rotate` record the configured subjects as
keyed hashes (an HMAC under the root secret, as SCIM's audit rows hash a subject, so a
list of the org's addresses does not reverse them). Audit rows also record the scopes
granted and the number of members resolved: the audit trail outlives erasure and keeps
no crawled person's address.

Registration, update and rotation require a current org administrator who also
administers the source namespace. Each approval binds the signing-key lifecycle,
canonical registrant, exact selectors, items, credential hash, verified Workspace
customer and source generation. Workers recheck that authority after provider and
model waits and under the source lease. An indexed read uses the same local approval
without opening a credential or contacting Google. Only a complete union listing stamped
with the source generation admits copies; updating a registration cannot reuse its old
listing. A check reports delegation standing without document titles or counts.

An approval lasts as long as the credential that registered it: it ends when that
token expires, when its session or subject is revoked, or when its signing key
retires. The crawl then stops and its copies stop answering reads. While the
approval holds, any `knowledge.source.update` reapproves the source under the
caller's credential. Once it has ended, an administrator renews it with
`knowledge.source.rotate`, giving the service-account key again. Register with a
long-lived administrator token, not a sign-in session's access token, for a crawl
that must keep running.

A person SCIM has deactivated or deleted is left out of the expansion: each person's
Workspace addresses (primary and aliases) are checked against `scim_users` in one read,
since a SCIM id is the uuid5 of the email. The same read runs at every checkout of that
person's Drive grant, so a deactivation during a turn stops that person's reads and the
publication that would follow them. A reactivated person is expanded again on the next
turn. A selected person or group member the Workspace has suspended, archived or moved
to another customer is left out the same way; a selection whose every person is out
still registers, with no members. A selected address the Directory does not know
refuses each turn until an admin updates the selection, so a typo is not read as a
departure.

## Access follows the source

A source's `access`:

- `namespace`: every reader of the namespace reads every document, as today. The only
  mode for a `shared` source of a store whose permissions the sync does not read
  (`notion`, `recording`), and the default for `shared` `gdrive` and `linear` sources.
- `mirrored`: a document is shown only to a reader the store says may read it. Required
  for every `crawl` and every `connected` source.

`knowledge.source.list`, `inspect` and `add` state who reads a source's copies in
`access_rule` ([who reads a source's copies](../features/knowledge.md#who-reads-a-sources-copies)).
Its policy, reason, limits and `stores_copy` are a function of the source's kind,
credential mode and `access`, which every reader of the namespace is shown, and of the
two deployment switches named below; `later_matches` follows from the items and goes
only to a caller who is shown them. The rule reads nothing a mirror holds. One
function computes it (`access_rule` in `server/knowledge/domain/sources.py`), and the
sync writer asks the same predicate (`owner_only`) when it stores a document's list.
A source worker's registration takes its rule from its mode, reader policy and paused
flag ([the registration's access rule](mcp-source-worker-boundary.md#the-registrations-access-rule)),
and answers `later_matches` as `false` to every reader.

The model has four parts: mirrored documents live in a companion namespace no grant
opens; each document carries its permission list; every read through that namespace
checks the list and fails closed; and every complete listing reads the lists again. One
rule holds them together: nothing derived from a mirrored document (its address, title,
text, counts or existence) enters a Loom record outside the mirror or an answer to a caller. An op
that is not a checked leg (a source's probe, status or `remove`, an erasure's receipt)
therefore answers codes for what a mirror holds, never a count, title, file id or
address, and a code that depends on the mirror's rows (a residue failure) reads as the
same code for any cause. The exceptions are these:

1. A checked leg's answer to its reader, every field of which depends, of the mirror,
   only on the items that reader was admitted to, and otherwise only on the request and
   on whether the leg's reads succeeded.
2. The rows a marked request leaves, and every read of them (its own answer falls under
   exception 1, so a marked `memory.ask` still answers its `synth_*` fields to its
   caller):
   - Its spend (input, output and embedding tokens, and cost) depends only on what
     exception 1 lets the answer depend on: no model or embedding call runs, or is
     chosen, on a mirror candidate before the check. It counts in its namespace's totals
     and cap. Except to a verified platform admin without namespace-role restrictions,
     it shows only in the per-namespace-day total and in
     `cost.budget_status`'s live namespace or org total, and every other `cost.summary` dimension leaves
     it out. The fold carries ops, those tokens and cost only, and leaves marked
     requests out of `errors` and the latency figures. A viewer can still difference a
     live or daily total around another person's marked request and so learn that
     request's spend; that residual is accepted. Named-user caps also count marked
     spend. Their public status exposes the cap and whether the user or namespace
     ceiling is reached, but exact user spend and percentage are `null` except to that
     operator. User warnings expose the selected user, cap, warning share and threshold
     crossing, with exact spend withheld from every recipient, including an operator's
     configured inbox or webhook. Namespace warnings retain the allowed namespace
     total. These policy signals expose bounds; an admin changing caps can infer tighter
     bounds. That residual is accepted, not a claim of full noninterference or a grant
     to marked work, models or outcome fields.
   - Its work figures (statements, rows and bytes read, chunks injected, `llm_calls`,
     `response_tokens`, the stored duration), its `model` and the outcome fields a model
     call can change (`success`, `error_code`, `status_class`) go to a platform admin
     only, and the error-rate and model metrics leave marked requests out.
     The stored argument map keeps only numeric statement/read/injection work fields.
     Result identifiers, document tags, argument digests and error prose are omitted.
3. A connected source's per-item and per-file codes and `too_many_documents`, to its
   owner, and a source's listing state, as a code, which
   `knowledge.source.inspect` answers in `permission_evidence`: `fresh` (the read check
   holds a current listing for the source), `stale` (it holds none, so it admits nobody
   to the copies) or `unknown` (the state could not be read). `stale` is defined by its
   effect and is one code for any cause: no complete listing inside the stale bound, no
   single live mirror, the owner's connection not confirmed for the request, or a crawl
   whose approval is not current or whose listing is of an earlier generation.
   `unknown` depends on no row of the mirror, since every failed read answers it alike.
   Without it a failed read would answer `stale`, which claims that a sync brings the
   listing back, or `fresh`, which fails open. The code has two readers. A connected
   source's goes to its owner while their standing on the source holds, and to no other
   reader, an administrator of the namespace included: it says whether that person's
   account at the provider still lists the items, which is theirs to know. The state of
   a source no person owns (one read with a shared credential, or by a crawl) whose
   copies the provider's permissions decide goes to the administrators of its
   namespace: it says whether the namespace's copies are current, and nothing about one
   person's account at the provider. An administrator here is a caller whose admin
   grant on the source's namespace is verified, on a deployment that requires sign-in
   and on a request that can be marked; a grant that cannot be verified answers no
   state, and a reader who is no administrator gets `""`.
4. A platform admin's view of a mirror's sources (every mirrored source's status, the
   probe's sampled items and their codes, and the oldest listing start), its sync and
   spend, and its erasure counts, as codes and counts, through `loom doctor`,
   `knowledge.source.inspect` and the erasure ops.

The rule covers Loom's records, application logs, spans, metrics and caller-visible
answers. Database-native query, error, mutation, text, profile and trace logs remain
privileged deployment infrastructure, under the same trust as the plaintext tables
and backups. They can retain mirrored addresses, counts and values quoted in errors
after erasure; the database operator controls their access and retention, and any
export of them keeps that privileged boundary. This is the existing
[database-log boundary](assistant.md#stored-data-and-erasure) and
[erasure limit](../features/memory/retention-and-erasure.md#checking-an-erasure-yourself).
The SQL surface and analyst must refuse access to these logs. Loom's statement-capture
files, provider and extractor telemetry, and caller-readable exports remain subject to
the mirror rule.

A deployment with auth off (`LOOM_AUTH_REQUIRED=false`) has no reader identity to check.
It refuses to add a mirrored source with `AUTH_REQUIRED`, which wins over
`MIRRORED_SOURCES_OFF`, the answer of every deployment until
`LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED` is set. That setting turned off again once
mirrors exist makes the mirror legs answer nothing and stops the sync apart from the
cleanup of a stopped source. Auth turned off once mirrors exist does the same, and the
gate still refuses every mirror name; the cleanup only deletes.

### The mirror

A mirrored document is not stored in the source's namespace but in that namespace's
mirror: a namespace named `acl-<24 random hex>`, made under the namespace's source lease
with its first mirrored source and recorded in `loom.knowledge_mirrors` (org, namespace,
mirror). The gate admits no token to a name of that form (`acl-[0-9a-f]{24}`):
`check_authorized` and `CachedGate` refuse the name before any other rule, the auth-off
return included, and `namespace.register` and `namespace.restore` refuse the form.
`erasure.request` refuses an `acl-` name in its scope for every caller but a platform
admin with auth on, and `erasure.export` for every caller; with auth off both refuse it
for everyone. So no token searches, reads or exports a mirror, and the threat model's
rows hold for every token. A mirror has no directory row and appears in no namespace
listing or usage view; a deleted name keeps its mirror and counts as in use
(`namespace_census.in_use`, with the same code as any other reason, whatever the mirror
holds) until a namespace erasure, or the mirror-erase command, writes its
`loom.knowledge_mirrors` row `deleted`. A namespace erasure does that last, after the
mirror's rows (the row holds names only), so an erased name can be registered again and
gets a new mirror. An erasure of a name that has ever had a mirror covers every mirror
it had, a new owner's erasure included, since the registry keeps them. The migration
that enables the refusal first looks for namespaces of the reserved form, registered or
holding rows, and refuses to run, naming them, if it finds any.

A knowledge read taught the mirror adds a leg over the namespace's mirror, with the
check below, while the namespace's source list holds an active mirrored source (a fact
that list shows every viewer); a mirror with no active mirrored source in that list runs
no leg. Every other read path reads the namespace and finds nothing of the mirror. So a
new op, a context-pack leg or an export that nobody taught the check shows no mirrored
document; an N-1 replica has no mirror leg, and the rollback procedure keeps it off a
mirror that holds rows. A permission column on `loom.documents` read by every path would
make the opposite the default; [sharing](sharing.md#alternatives-not-taken) rejected
that for collections, since one missed path leaks.

Search discovers chunk keys and scores without returning chunk text. Each leg checks
candidates in batches of at most 64 until its admitted pool fills or its stream ends;
denied candidates consume no pool position or fusion rank. Content reads bind the
exact admitted namespace, address, chunk index, version and revision under the requested
embedding model. A missing key is omitted without substituting a later version.
Duplicate or unexpected rows discard all mirrored legs. Permissions are checked again
after content is fetched. Listing evidence and any group membership relied on must
still be fresh before the content leaves the checked leg. Independent email, owner, domain or public grants
can admit a document whose group evidence expired.

A marked private-first search gathers both possible passes from its authorized
namespace list and visibility settings before choosing which to return. It refreshes
all retained mirror permissions and reranks before applying the first-pass similarity
threshold. A provisional private hit that loses permission therefore cannot suppress
the public fallback. No reranking provider receives the provisional pools.

- **Legs with the check:** `knowledge.search`, `get`, `outline`, `list`, `download`,
  `synthesize`, `knowledge.inspect` (titles), `knowledge.source.inspect` (a mirrored
  source's documents), the `search.query` knowledge and repository-docs legs,
  `code.context`'s docs section, `context.pack`, `memory.stack`, `memory.ask` and the
  assistant (which calls the same handlers under its answer token, delegated from the
  caller's). A `get`, `outline` or `download` of a mirrored address the reader may not
  see answers `found=false`, as for an absent one.
- **Nothing to read:** decision mining and dataset extraction skip mirrored documents,
  since a decision row is a memory every reader of the namespace reads and a dataset is
  read by `knowledge.query` without the check.
- **A request that touches a mirror is marked.** Nothing a marked request writes outside
  the mirror depends on what the mirror holds, except as exception 2 allows: no cache
  shared across readers (the repository-docs listing cache, `memory.ask`'s precedents,
  the provider response and embedding caches) is read or written with text a mirror leg
  gave, and no field or row of its `agent_events`, trace, exposure, metric or span
  records, of recall credit (it writes none to `loom.memory_usage_events`), nor a
  generation's captured text, depends on the mirror. Every request that runs a mirror
  leg is marked, whether or not anything was admitted, since marking on admission would
  tell existence. The costs are accepted:
  - `knowledge.reads` names no address a marked request read, a namespace document's
    included;
  - every marked knowledge read drops out of `cost.summary` by `user_id`, `operation`
    and `agent`;
  - a marked request writes no recall credit or exposure row, so the usage signals
    (`recall_count`, `last_recalled_at`, the usage totals) leave out every marked read;
  - a marked request, and a call made inside one, records no
    [knowledge-gap miss](knowledge-gaps.md#recording-misses), so the gaps of a namespace
    with an active mirrored source form from the `memory.search` calls a caller invokes;
  - the assistant's support check reads a marked call as unknown, so a memory it cites
    from one gets the reason that the check could not run (`unchecked`), not
    `unsupported`;
  - the assistant's step list cannot say a marked tool call failed;
  - every session whose request runs a mirror leg is flagged, and a prompt-recall
    `context.pack` runs one, so while a namespace lists an active mirrored source every
    Loom hook of a session over it stops after its first recall, reads included, and a
    browser that has shown a flagged answer in the dashboard sends no `ui.vitals`
    ([the session rule](#the-session-rule)).

  The assistant front end's token record of a marked answer is a spend row under
  exception 2 that only the deployment's operator reads; the conversation itself lives
  with the caller (the dashboard's browser storage, or the message list an SDK or HTTP
  caller sends).

- **The flag.** The answer of every marked request carries `mirrored: true` as its first
  field or line, whether or not anything was admitted, for the same reason as the mark,
  and each admitted item carries it again, so a truncated copy still carries it. Every
  assistant answer on a namespace with an active mirrored source (the `assistant.ask` op
  and the chat route, `POST /v1/assistant/chat/completions`, which carries the flag in
  its stream's first event or its response's first field) is marked and flagged, since
  its answer is model text written from tool results and need not carry the field the
  tools answered. A mirror leg answers nothing to a client that does not declare it
  honours the flag. The declaration is a promise that text of a private source reaches
  nothing the client sends later on its own, so each client declares only where that
  holds:
  - The `loom` commands of the server package declare when standard output is a terminal
    and the command does not run as a workload agent (`LOOM_CLIENT_ID` with a workload
    token): a person reads the output and the process ends with nothing left to send. A
    host that sets `LOOM_SESSION_PROTECTION` decides instead: `v1` declares, with output
    piped too, and any other non-empty value does not, at a terminal too. Without the
    variable, piped or redirected output does not declare, whatever standard error and
    standard input are. `ingest-transcript`, `memory-search`, `import-recall` and `okf`
    send no declaration.
  - The dashboard declares on every request. A browser profile that has shown a flagged
    answer sends no `ui.vitals`, in any tab and for anyone who signs in, until its site
    data is cleared.
  - The `loom` commands of the SDK (`loom call` and the others that call the server)
    follow the same rule as the server package's, and a command that declares holds a
    capsule in a private temporary directory until it ends. `loom call --list` sends no
    declaration: it reads the public operation list.
  - The Python and TypeScript SDKs declare when the app passes the option
    (`declare_session_protection`, `declareSessionProtection`) with the capsule that
    stops automatic capture once an answer is flagged; the option without a capsule is
    refused when the client is built, and a capsule alone sends no declaration. The Go
    client declares when the application sets `Config.DeclareSessionProtection` with a
    `Config.SessionProtection` store; a store alone sends no declaration, and the
    declaration without a store is refused before any request. The Ruby client declares
    when the application passes `declare_session_protection: true` to `Client.new` with a
    `session_protection:` store; a store alone sends no declaration, and the option
    without a store raises `ArgumentError` when the client is built. The Rust client
    declares when the application calls `declare_session_protection(true)` on the
    builder with a `session_protection` store; a store alone sends no declaration, and
    the declaration without a store fails `build`. The Java client declares when the
    application calls `declareSessionProtection(true)` on the builder with a
    `sessionProtection` store; a store alone sends no declaration, the declaration
    without a store throws when the client is built, and its chat memory's writes stop
    once the store reads protected. The .NET client declares when the application sets
    `DeclareSessionProtection` with a `SessionProtection` store in `LoomClientOptions`;
    a store alone sends no declaration, and the declaration without a store throws when
    the client is built.
  - The plugins' hooks send no declaration.
  - The assistant's answer token declares the flag only when its caller's request did: a
    caller that does not declare gets no mirrored text through the assistant, and the
    assistant writes nothing from that turn into anything it shares.
- **The session rule** keeps a session that saw a mirrored answer from sending it on
  ([the session rule](#the-session-rule)).
- **The sync and the workers write nothing outside the mirror.** The mirrored sync's
  spend charges no namespace's cap, and
  `LOOM_KNOWLEDGE_SOURCE_MIRROR_DOCUMENTS_PER_PASS` bounds it. A mirrored source's sync
  state, the sync's audit rows, error text and per-file wait state are filed under the
  mirror's namespace and go with it when it is erased; whatever of a mirror leaves it (a
  source's status, a worker's pass notes, logs, spans and metrics, the extractor
  service's logs and traces) carries codes only (exceptions 3 and 4 apart).
  Worker pass summaries exclude mirrored turns' completed-source counts, document
  figures and cut flags. A failed mirrored turn contributes only `SYNC_FAILED` and
  counts as failed in the pass's per-org tally of turns, for every cause, a refused
  credential included, but one: a worker copy's turn whose owner disconnected the worker
  account is left out of the tally and of the errors
  ([stored copies and refresh](mcp-source-worker-boundary.md#stored-copies-and-refresh));
  returned turn details remain private. `ops.incidents`'
  `sources` counts no mirrored source. Mirrored per-file failures emit no log record,
  since the number of records would disclose a document figure.
  A sync turn enters its private diagnostic scope before taking its source lease or
  listing files; retirement enters it before reading its queue. That scope suppresses
  client and provider instrumentation, database
  work figures, shared metric calls and log records, including their volume. Provider
  health and embedding caches receive no private contribution. The extractor receives
  a generic filename; its service emits no per-request access, stderr or fault logs.
  A pass that touched private work records codes without duration, outcome figures or
  failure counters, including when invoked from the CLI. Its retry history cannot
  advance a later ordinary pass's diagnostic streak. Ordinary work keeps its own cost
  accumulator; private spend is written directly under the mirror, without entering
  the shared event queue or its statistics.
- **No scope reaches a mirror.** Every statement a request runs that reads a table
  holding mirror rows other than by a namespace the caller names leaves out the
  `acl-[0-9a-f]{24}` form; the workers named here are the exception, since they must
  reach the mirror's rows. `resolve_org_scope` (its auth-off filter included),
  `every_namespace_scope` and `rollup_member_namespaces` (`server/auth/context.py`)
  leave it out for a request's caller; the sync, the erasure saga, the mirror-erase
  command (which finds mirrors by the `acl-` form in every store, not only by their
  registry rows, so a restore that loses a `loom.knowledge_mirrors` row orphans nothing)
  and the maintenance workers (reindex and embedding-model rebuilds, tier and retention
  moves, the blob and originals sweeps, which keep a mirror's rows referenced) reach a
  mirror through the stores, never the gate, under the rule of the bullet "the sync and
  the workers write nothing outside the mirror". Every `sql_v1_` view (each replaced by
  a migration), the analytics export's statements and the org-wide reads of
  `erasure.export` (`Shown.clause` carries the form) and of a `user_id` erasure's steps
  and census leave it out too; a saga whose scope holds only `acl-` names is not found
  for anyone but a platform admin; every scope a saga answers to anyone else, and every
  audit row a saga writes, leaves `acl-` names out (a mirror-only saga's audit rows show
  only that a platform admin erased something); so `audit.list`, the insights, usage and
  cost reads, the SQL surface and a person's export name no mirror. `check_authorized`
  refuses the form before its auth-off return, so no id-addressed check (`row_reach`) or
  `audit.list` of a named namespace opens one. The deployment-wide admin reads
  (`/v1/admin/`, outside the gate) leave a mirror's ledger rows out whole: until the
  fold below carries a marked request's spend, a mirror's spend is in no fleet or
  consumer total.
- **Private events have separate physical storage.** Ordinary events stay in
  `agent_events`; marked requests and mirror workers write `agent_events_private`.
  The ordinary table's CHECK excludes marked rows and mirror namespaces. Analysts
  read ordinary events through a signed, namespace-scoped view. Their grants cover
  neither physical event table, so its storage metadata is also private.
  `loom ch-setup --apply-analyst-sql` verifies the native policy definitions in
  Loom's database before granting access to the views.
- **Private event reads are folded and masked.** The analytics export and
  `sql_v1_usage_daily` union both stores and fold marked spend into a namespace/day row
  with agent and operation `-`. `sql_v1_agent_events` and the signed
  `analysis_agent_events` view mask every field that can depend on an admitted item
  before predicates run: model, tokens, cost, work, `llm_calls`, success, error code
  and status class. Trusted budget and history-policy reads cover both streams too.
  User erasure scrubs both stores under `agent_events.scrub`; the private store has
  the ordinary ledger's retention and tiering policy. The
  [storage cutover](rolling-upgrades.md#analyst-event-storage-cutover) preserves
  ordinary analysis across builds. The [assistant boundary](assistant.md) describes
  the view and key-hiding requirements. Exception 2 accepts this fold beside
  `cost.summary`'s.

History predicates cannot use a marked call's outcome or projected arguments. A
potentially matching marked event in a rule's identity, operation and time scope makes
that leaf unknown before success or argument filters run. This includes an unresolved
argument reference and a negated condition. Breadth rules check marked participation
under the same principal pin because marked reads write no exposure row. The compiler
reads coarse participation and the ordinary aggregate in one statement. Protected
unknown carries one fixed reason and no count or timestamp; every affected enforcing
operation refuses, reads included. Shadow rules retain their non-enforcing behavior.
`policy.check` uses the same protected-history decision. Ordinary trace-backend errors
keep their existing read-availability policy.

A checked answer retains its access proofs through required policy witnesses and
other work that must finish before publication. All provider work for its complete
ordinary alternative finishes before cost and event snapshots. After required tail
work, publication renews the exact private dependencies of the already selected frame
and checks every retained deadline after the last renewal await. This boundary does
not render, rerank, call a provider or choose an ordinary alternative. A lost proof
refuses the whole frame; removing a citation from private prose is insufficient.
After awaiting the response headers, publication renews access again before sending
the body. A checked-proof or publication failure after headers aborts with a constant
failure and sends no unchecked body. Discarded candidate widths and optional sections
retain no publication guard; returned metadata, counts and cursor lookahead retain
their contributing proofs. A raw download owns the same required marked accounting
attempt as a registered operation. Cancellation and disconnects still propagate
through owned cleanup. These checks end at the server's response-send boundary.

The assistant's incremental stream has a terminal accounting boundary because final
usage is unavailable before its early text. Its server-owned first event is
`data: {"mirrored":true}` when marked. Partial text remains provisional until the
response closes and joins its producers, captures final usage and confirms its
required private cost row before `[DONE]` or a terminal error. Disconnect cleanup
retains and joins that required delivery. Whole answers and checked source frames
keep the accounting-before-publication boundary above. The answer token's distinct
`answer_mirrors` bit fixes mirror admission before model work, so a source activated
during a negative answer cannot introduce an unmarked tool leg. Missing admission is
false; ordinary delegation drops it. See the
[assistant boundary](assistant.md#each-callers-own-identity).

A multi-entry MCP batch refuses every response-bearing marked entry with the same
instruction to send it individually, including denied and empty entries. Notifications
remain silent. It discards each marked entry's complete frame before buffering it or
awaiting another entry. Single calls and one-entry arrays
retain checked reads. Each entry gets fresh local state before routing or screening;
the enclosing HTTP request keeps a monotonic mark through later ordinary entries,
streaming and cleanup. Middleware task boundaries do not clear that owner.

A mirrored source's documents are never kept past it: `remove` retires every one it owns
(`delete_documents` is implied), and so do a disconnect, a SCIM deactivation, the owner
check and every retirement of a namespace's sources. Each of them marks the source
inactive (in the request, or in the turn for the owner check) and leaves the deleting to
the sync worker, so no request's work depends on how much the mirror holds. The worker
retires a stopped source's documents by its `source-id:` tag outside the content bound,
with a per-pass bound of its own, so a large removal does not stall other sources'
content. In a mirror, ownership and every per-source document read go by the
`source-id:<id>` tag, not by name. The retention overrides give each mirror its
namespace's `retention_days` and `warm_days`.

Stopped-source deletion has a durable source-id queue in `code_index_state`, with keys
`knowledge_source_retire:<source id>`. An entry is filed under the source's home: its
mirror, or the namespace itself for a source assigned to a worker subject, whose copies
live there. A queue row contains only the original namespace, source name, kind and
registration id, the reason and the time it was queued. The request writes it under
the sources lease before inactivating the source. A replacement registration of a
mirrored source can reuse the name while the old queue row and copies remain; cleanup
uses the row's mirror and source-id ownership, independently of the current mirror
registry.

The `knowledge_source_retire` worker runs even with authentication or syncing off. It
shares the sync cadence, with its own deadline, cursor and
`LOOM_KNOWLEDGE_SOURCE_RETIRE_DOCUMENTS_PER_PASS` bound. Its cursor contains registration
metadata only. A queued source still active under the same id is left alone, so a crash
between enqueue and inactivation deletes nothing. Completion requires both no live owned
documents and no pending or parked publication while holding the source's turn lease;
an assigned source's entry completes by its own rule
([removing an assigned source](#removing-an-assigned-source)). Clearing the queue writes
an empty version row; erasure removes it with its home's other state. Cleanup exports no
document counts or cut flags.

A namespace source and a mirrored source that reach the same file own two documents, one
in the namespace and one in its mirror. The namespace copy is readable by every reader,
because an admin registered a source that makes it so; every leg answers the address
once, dropping duplicates after the check. When both copies matched and the reader may
see the namespace copy, the hit is the namespace copy's, with its own chunks and scores
and no item flag. When only a mirror copy the reader is admitted to matched, the hit is
that copy's, with the item flag. Otherwise the mirror copy is dropped.

### The session rule

A session-content op records a session's text, or a figure derived from it, that a hook
or client sends without the agent choosing it; an op the agent calls with text it chose
is the reader's own write. Each op declares
its class in the op registry (`server/operations/registry.py`), and an op both a hook
and an agent call is session content. They include `conversation.append` (which the
CLI's `ingest-transcript` calls), `conversation.save_message`, the `title` and
`metadata` of `conversation.create` and `conversation.update`,
`memory.set_from_messages`, `session.brief_save`, `observe.record`,
`observe.crystallize`, `working_memory.set`, `working_memory.append`, `run.begin`,
`run.complete`, `decision.record`, `code.outcome`, `cost.record_turns` and `ui.vitals`, and every read a
hook sends with a session's prompt, files or transcript (`context.pack`, `code.search`,
`code.impact`, `memory.for_file`, `namespace.validate`). Framework callbacks also send
the latest user message through `memory.search` and persist conversation items through
`memory.set`, so both are session content. Its coalesced delivery through
`memory.bulk_set` has the same class. Automatic tool interception also sends
`code.test_gate`, `code.symbol`, `code.outline`, `code.enclosing` and
`tracker.duplicate_check` with session-derived inputs. The rule decides; the
registry's classes and a test over what the shipped hooks send pin the full set.

Once a session has seen the flag, no Loom hook sends any op from it, reads included, and
no client sends a session-content op on its own; the calls the agent makes go on,
dual-use ops (`code.search`, `context.pack`) included. A session is also flagged when a
subagent or a child process it started saw the flag: the child records it in the session
state it shares with the parent, which the parent's hooks read, since the child's final
text, reworded, need not carry `mirrored: true`. A session resumed, forked or compacted
from a flagged one is flagged, and so is one started from a flagged session's process
(`claude -p` or `codex exec` run through its shell): the CLI and the hooks set an
inherited marker in the environment and read it, and keep the flag in the session's own
state beside what they keep for resume and fork. A worker an orchestrator starts outside
that process tree (through `tmux`, `ssh` or a job queue) inherits nothing; what its own
session records is the orchestrating agent's choice, out of scope ([threat
model](#threat-model)). The CLI's `ingest-transcript` posts stored session text and
sends no declaration, at a terminal too, so it is refused wherever mirrored sources are
on.

The refusal: from the first time `LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED` is set until
it is off again and the mirror-erase command has run, every session-content op refuses a
client that does not declare the flag, in every org, whatever mix of clients and tokens
a session runs (a process with the switch off sees the row written or deleted within 5
seconds, below); the declaration is the client's promise, carried by the transport and
never by an op argument a model fills in. The exact transport declaration is one
`X-Loom-Session-Protection: v1` header; missing, repeated or unknown values declare
nothing. An assistant answer token carries its caller's declaration in the Boolean
`session_protection` claim the bridge fixes at delegation. An answer or its descendant
cannot replace that claim with its own header, and ordinary delegation does not inherit
the claim. A client that does not make
it (a third-party MCP client connected straight to Loom) is refused like any other. The
condition is the one row of `loom.knowledge_mirror_latch` (under the Postgres authority,
its Postgres row, [below](#the-latch-under-the-postgres-authority)) or the process's own
switch: a process refuses while its switch is on, row or no row, and writes the row whenever
it reads the switch on and finds it absent, so neither a lost write nor a restore of a copy
without it lifts the refusal. Only the mirror-erase command clears the latch: under the
ClickHouse authority it deletes the row, and under the Postgres authority it sets `set_at`
to NULL and keeps the row. It runs last, once no namespace of the `acl-` form holds rows in
any store, and it refuses while any live process reports the switch on. The check fails
closed: a process that cannot read the row refuses within 5 seconds of its last read of it
(below), and the first mirrored `add` waits until every live process reports the switch on,
as the schema check does. Since the refusal lifts only then, it says nothing of when another
org's mirrors went.

A process with the switch on confirms durable protection before startup can admit
clients or start workers. Its existing instance heartbeat reasserts that state, so a
lost row is repaired without waiting for a session-content call. Startup refuses an
unconfirmed write. The common gate runs after token verification and the early rate
charge. HTTP checks once the body is parsed, before the body is checked or validated;
MCP checks after resolving the operation and before
content validation, identity defaults, history, replay or implicit session runs. Its fixed `SESSION_PROTECTION_REQUIRED` refusal is HTTP 409 and is not
retryable without changing the client or completing the documented cleanup. It answers
a latch that was read as set, and a proof that failed in any way but the two below. Under
the ClickHouse authority that is one that distrusts what it read (a wrong engine, a
changed Keeper identity, a nonce mismatch, a missing row), a connection failure, a lost
coordination session, a statement that met its own memory limit, and a state of the
latch's own store that may need an operator (Keeper unreachable or its session expired, a
read-only table, an insert of unknown status); under the Postgres authority, a missing
table, a statement Postgres refused (a data or privilege error) and a row of the wrong
shape. A request under an analyst identity or inside a coordination session is refused
this way in both.

A proof that ran past its 5-second deadline, or one of whose statements the store could
not run, ended without a decision about the latch, whichever statement of the proof met
it. Under the ClickHouse authority that is ClickHouse short of the memory its queries
share or at its limit of simultaneous queries, or, for the latch write a process sends
between its two sessions, every pooled connection of the process in use. Under the
Postgres authority it is Postgres unavailable: a lost or refused connection, a retryable
SQLSTATE (a statement timeout, a read-only node), a server short of a resource or in
recovery, or a standby wait cancelled or failed; a connection failure therefore answers
503 there. So did a request that waited 5 seconds from its arrival without an answer. The
gate refuses that request too, before the body is validated, with 503 `BACKEND_UNAVAILABLE`,
`Retry-After: 5` and `retryable: true`; over MCP it is a JSON-RPC error with the same
code and class. The answers differ because their remedies do: a 409 resent unchanged
cannot pass, while a busy store clears and the same request can then be admitted. The
hint is the proof's own deadline, because a resend waits for a whole new proof. Neither
answer admits the request or is kept for a later one. Worker setup and a live source read,
which require the same protection inside their handlers, answer the 503 for the same
condition. A proof's stages are timed, whatever it decides: the wait for a proof slot, the
channel open and the statements are the `stage` of `loom.knowledge.session_proof.duration`
([telemetry](../features/observability/telemetry.md#session-protection)), recorded after
the decision, and a refusal's log line names the stage it ended in.

Requests that wait at the same time share one proof. A request joins the group whose
proof has not started, or starts one. A group's proof starts when it takes one of the
process's four proof slots (under the Postgres authority, its one proof connection), and
from then no request joins it: every statement of the proof that answers a request was
sent after that request arrived, so a latch set and acknowledged before the request
arrived is always read by that proof. Outside the window
below, a request that arrives after a proof started waits for the next one, and with no
request waiting no proof runs. Each request keeps 5 seconds of its own from its arrival,
which cover the wait for a slot and the proof; the proof has 5 seconds from its start. A
latch read as set answers every request of the group with the 409 and is final. After a
proof that reached no decision, or distrusted what it read, a request with time left
waits for one more proof, which also starts after it arrived, and takes that proof's
answer.

For each kind of proof, `enabled` or `ensure`, a process keeps the last answer a proof
decided, absent or set, the heartbeat's `ensure` included, with the arrival of the latest
request that proof was started for. A proof can decide after one that began later, so
which answer stays follows three cases:

- a `set` always replaces an absence, kept from the set's own arrival;
- an absence replaces a `set` only once the set's window has closed at the absence's
  arrival;
- otherwise the later arrival wins.

A `set` inside its window wins in either order, so the process fails closed. A request
that arrives within 5 seconds of the kept arrival takes the kept answer at once; any
other request waits for a proof as above, so a stalled proof delays only the requests it
was started for. An `ensure` proof answers only `set`, so `ensure` never takes an
absence. A refused proof is not kept.

Requests start a proof only when no kept answer covers them: after each expiry at most
one per proof slot and one waiting for a slot, more after a refusal, and for `ensure` one
more each time its latch write frees a slot. `loom.knowledge.session_proof.kept` counts
the requests that took the kept answer
([telemetry](../features/observability/telemetry.md#session-protection)). A process with
the switch on writes the latch for its requests only through those `ensure` proofs, and on
every heartbeat whatever it read. Under the ClickHouse authority a proof that reads the
latch absent sends five statements with two KeeperMap writes; under the Postgres authority
a proof is one Postgres read, or for `ensure` one transaction. The window bounds them per
process.

A latch another process sets is read by every request that arrives 5 seconds or more
after the write was acknowledged, and a latch the mirror-erase command deletes refuses
for up to 5 seconds more. The window lets no mirrored content reach a client that does
not declare protection. The first mirrored `add` waits until every live process reports
the switch on, so a process with the switch off that is live beside mirrored content
started after that `add`, and its proofs read the row the processes with the switch on
wrote. Only a lost row, or a restore of a copy without it, lets such a process read an
absence beside mirrored content. A process with the switch on repairs the row at its
startup and heartbeat, and for its requests at most once in 5 seconds, so a repair by
requests can come up to 5 seconds after the first request that follows the loss. A process
with the switch off keeps an absence it read for up to 5 seconds after any repair. The
window thus adds up to 10 seconds to a repair by requests, and at most 5 seconds to a
repair at startup or heartbeat.

The proof runs in a task of its own that carries no request's context: no request's
traffic class, quota key or cancellation reaches it. A request that disconnects leaves
the proof to the others; a group whose requests have all left before its proof started
runs none, and a proof that has started finishes, answering nobody. A request under an
analyst identity, or inside a coordination session, is refused with the 409 before it
joins a group. A proof task that ends without a decision, as when the process disconnects
from ClickHouse, answers its requests the 503. Under the ClickHouse authority each
coordination session of a proof needs one of the four slots, so a process holds at most
four proof sessions at a time at any request rate: at most four `enabled` proofs, and
more `ensure` proofs only while some send their latch write, which holds no slot.
`loom.knowledge.session_proof.members` records the
requests each proof was started for that still waited when it decided ([why it drops while
traffic does not](../features/observability/telemetry.md#session-protection)).

Under the ClickHouse authority a proof holds a slot from the entry of each coordination
session to its exit. A group waits for a slot outside its proof's deadline and inside each
of its requests' own, so a request that gets no proof in time is refused with the 503
above. No other work holds
those slots: streamed reads, which keep theirs for as long as their clients read, the
request pool and the heartbeat each have a gate of their own
([the client's gates](clickhouse.md#statement-classes-deadlines-and-traffic-classes)).
Each statement of the session goes out on the session's own connection, with no
request-pool slot and no traffic-class settings, so a proof waits neither for a pool
full of slow reads nor behind reads of a higher traffic class. One read is the
exception: the first statement of the process to find the pending-migration set a
minute old, which may be a proof's, first reads the migration ledger through the
request pool. When that statement is a proof's, the read runs under no traffic class.
It waits up to `LOOM_CH_POOL_WAIT_MS` for a slot, inside the proof's deadline, and goes
on without the read when it gets none. A connection a proof returns is kept for the
next, up to four, and a process that never runs a proof opens none.

Under the ClickHouse authority the latch is one fixed `id = 0` KeeperMap row on the default
Keeper ensemble, with
`set_at` and no TTL, tenant identity or content. It is deployment protection, so tenant
erasure never removes it. A fresh negative check sends five statements in one checked
HTTP session under the service principal:

1. A read of the engines of the latch and lease tables, the Keeper client identity and
   the latch. It is the session's first statement, so it creates the session and names
   the server the proof runs on; every later statement requires that session. A latch it
   reads as set answers here, with this one statement.
2. An acknowledged nonempty strict write of a unique expiring lease key.
3. A read of the latch, ordered after that write, and of the key with its holder, its
   liveness and the server that wrote it.
4. The release of the key.
5. A read that finds the key gone and compares the Keeper client identity with the first
   statement's: the same live client wrote the key and read the latch.

Each read is one SELECT over one-row aggregates, and each KeeperMap read in it gets its
row by key. Setting the latch sends three: the first read, the latch write, and the first
read again in a second session, where the latch must read as set. Every proof SELECT
returns
its execution's server UUID, including an empty latch, and the barrier INSERT computes
the writer's UUID into its own lease row. The final exact holder and write UUID must
match. This matters because a retried initial HTTP session creation can leave the same
session name on two backends; the name alone does not pin execution. Query caches are
disabled within this protocol. Any missing metadata, changed identity, uncertain write,
expired nonce or cleanup failure refuses the negative decision. Only its exact own
lease is disposable; a cleanup fault leaves an expiring row and never admits a request.
A positive repair computes its fixed row key in the INSERT from a check of the writing
server's UUID against the validated backend. A differently routed write refuses; an
acknowledged strict insert or duplicate is followed by a fresh validated positive read.
A request takes the answer of a proof that started after it arrived, or of one that
started after a request that arrived less than 5 seconds before it ([the session
rule](#the-session-rule)). The named-session transport alone is not a Keeper proof.

Mirrored sources are off for a deployment until an operator turns them on, after every
Loom client and hook that sends session content honours the flag. Each pull request that
adds a mirror leg, writer, client or hook lists what it writes and tests each against
these rules.

#### The latch under the Postgres authority

Under the Postgres authority the latch is the one `id = 0` row of the Postgres table
`loom.knowledge_mirror_latch` (`server/knowledge/store/pg_mirror_latch.py`), and no proof
sends a ClickHouse statement. A missing row and a NULL `set_at` both read absent; an erase
clears `set_at` and keeps the row. A proof is one primary-key read. `ensure` is one
transaction that sets the row where it is absent and whose commit writes a logical message,
so it waits for the synchronous standbys whether or not it wrote: that is what confirms
durable protection here, since a row another commit left on the primary alone would be lost
by a failover. The window, the shared groups, the kept answers and the deadlines are the
ones above.

A proof waits for the process's one proof connection, a pooled connection beside
`LOOM_PG_POOL_MAX_SIZE` that no request takes ([connection
budget](../operations/postgres.md#connection-budget)): that wait is its gate, outside its
deadline and inside its requests', so proofs take the connection in turn and the requests
that arrive meanwhile join the one group that waits. A pool full of requests never refuses a
proof. While Postgres is unreachable, during a failover for example, every op the gate
covers answers the 503 above to a caller whose process must run a proof, the code-plane
reads that send no Postgres statement included
([failure](storage-authority.md#failure)); a declared caller with the switch off runs no
proof. Under the ClickHouse authority the same callers depend on Keeper instead, and an
unreachable Keeper refuses them with the 409.

A deployment upgraded from 1.4, or moved from the ClickHouse authority, may hold the latch
set in its KeeperMap row, which no build writes or deletes under the Postgres authority. A
boot that finds the Postgres row's `keeper_copied_at` unset reads the KeeperMap latch once
by the five-statement proof above and records it with the marker in one statement, before
the process serves (`server/knowledge/app/latch_boot.py`); a marked boot sends nothing to
ClickHouse. An eraser sets the marker as it clears `set_at`, so no boot copies a KeeperMap
latch back over an erasure. A Postgres restore takes back a latch set after its point, which
no other store keeps: `loom reconcile --restored postgres --apply` sets it again while
ClickHouse holds a live mirror (one in `loom.knowledge_mirrors` not written `deleted`), and
a process with its switch on sets it again at its boot
([backup and recovery](../operations/backup-and-recovery.md#restoring-one-store)).

### The permission list

Each mirrored document carries its permission list in an `access_json` column of its row
(`loom.documents`; under the Postgres authority it rides in the head's `row` jsonb, with
no Postgres migration), written by the turn of the source that owns the document:

- `emails`: the people the store grants any role on the whole file, lower-cased, and, by
  credential mode:
  - `connected`: the owner, whose account listed the file in that turn, entered as the
    source's `owner_subject` (an `owner` entry, never an email, and never the
    connection's store email), since the owner chose the item and can open it. When the
    store will not give the file's list, the list is the owner alone, not `unread`.
  - `crawl`: a person the crawl listed the file as, only when they own it or the
    permissions read as them name them, never from a read by an item or folder id or
    from a shared-with-me entry, which the store also gives a link-only share someone
    opened. An unreadable list holds the file's owner if a crawled person owns it, and
    is otherwise `unread`.
  - `shared`: nobody more; its service account is no reader, so its unreadable lists are
    `unread`.
- `groups`: group emails. A crawl's directory read expands the groups it selects, and the
  groups nested in them, into `loom.knowledge_group_members` (one row per source and
  group, with its members and `read_at`), keyed by the address the selection or the
  parent's member list gives. A group is selected by its primary address, the one Drive
  names on a permission; a group selected by an alias has its row under the alias, which
  no Drive permission names, and a group neither selected nor nested in a selected group
  has no row, so either admits nobody, and a file reached only through it shows only to a
  crawled person who owns it or whom its list names. A turn writes at most
  `LOOM_KNOWLEDGE_CRAWL_MAX_GROUPS` groups and tombstones at most that many of the groups
  it no longer reaches; with more stale groups left it records no listing, and the next
  turns tombstone the rest. Until a dropped group's tombstone lands, its row still admits
  its members. A connected or `shared` mirrored source reads no directory and expands no
  group, so a file shared with its readers only through a group shows only to the people
  whose own account listed it.
- `domains` and `anyone`: a domain or public permission the store marks discoverable. A
  link-only share (one the store marks not discoverable) is left out: it lets someone
  who holds the link open the file, not find it.
- `unread`: no current list is known; such a list carries no `owner`, `emails`,
  `groups`, `domains` or `anyone`, and admits nobody.

For `gdrive` the list is the file's `permissions`, read with the listing, or with
`permissions.list` when the listing leaves it out; for `linear`, the active members of
every team the project belongs to, a member of unknown state admitting nobody; for a
connected `notion` source, the owner alone, so only the owner sees a page. The list
lives and dies with its document: a retirement's tombstone carries no list, and no read
op returns the column.

### Who may read

A reader sees a mirrored document when all of these hold:

1. The reader holds `viewer` on the source's namespace (the ordinary gate).
2. The document's owning source (the registry row whose `source_id` matches its
   `source-id` tag) is active and has a last complete listing that started within
   `LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS` (default 3600) of now, read from its row in
   `loom.knowledge_source_listings`.
3. The person the token reads as (below) is the list's `owner` entry, compared through
   `canonical_subject`, or one of that person's verified emails is in the list's
   `emails`, or in the members of one of its `groups` from a members row of the
   document's owning source read within `LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS` (by
   its `source-id` tag), or that email's domain is in its `domains`, or its `anyone` is
   set.

The reader's verified emails are its subject's directory emails that
`VERIFIED_EMAIL_SQL` admits (an SSO account's or a linked one's,
`server/core/grant_sql.py`), and nothing else: a subject that merely spells an address
is not one, and neither is a connection's store email. The predicate's passwordless
arm covers nonempty contacts from verified SSO provisioning or operator linking.
Password signup hashes the supplied password before storing its claimed address;
ordinary namespace registration cannot write a contact address or password hash.
The internal reader resolver retains the uncached canonical subject independently of
verified emails and reads actual active contact rows for email proof.

Signed hosted-domain evidence lives in `sso_links.hosted_domain` and `issuer`, written
after the final SCIM check under the account ownership lock. A domain matches only
through a current linked row naming the active passwordless account's contact, with the
configured issuer and its signed hosted-domain claim. Empty defaults, missing claims,
issuer changes and generic link changes deny domain access. Neither a linked password
account's email nor a bare verified address proves domain membership. These identity
inputs alone expose no mirrored document.
A request keeps a monotonic mirror mark in its existing work bag, shared with child
legs. An unbound direct helper serves no mirrored content. Active registrations, mirror
bindings and listing starts are read in sequence before candidate permissions. A failed
unconditional read names `knowledge: mirror_unread` in the answer's `degraded`; a failed
candidate read invalidates the whole mirror plan without that marker. Checked adapters
cover search, get, outline, download and listing. Other readers, marked-request sinks
and session protections remain prerequisites to enabling mirrored sources.

`documents.access_keys` and its bloom index select coarse candidates under the
ClickHouse authority. Owner and group buckets retain candidates needing identity
resolution; Unicode buckets retain matches whose database and Python normalization
can differ. Every candidate still needs the current strict permission check. Under
the Postgres authority these keys do not filter candidates: an unpublished head may
widen permission. Both chunk-frequency views exclude mirrors, and a lexical-statistics
rebuild refuses their names before reading or writing statistics. Mirrored lexical
scores use fixed corpus constants.

The checked list projection reads title, description, tags, blob metadata and the
stored preview only at an admitted live document version and revision. Under Postgres,
the current head supplies these fields and computes only the first 220 content bytes
in the database, including for encoded text; no full body crosses into the list reader.
Chunk counts belong to that same storage copy and revision. They count distinct
embedding-model and section-index pairs, including sections awaiting embeddings. A
Postgres count also requires the head's recorded chunk version; a current revision
without recorded chunks counts zero. Permission and serving-state proofs must remain
current through the list's final read before any count or lookahead is returned.
Metadata discovery groups complete public address families before a public cursor or
limit. Postgres reads internal pages of 64 rows, releasing the connection before
permission checks; it reads every page without a candidate cutoff. Ordinary shadow
checks read bounded batches independently of public filters and cursors. They cover
the ordinary listing's published rows and its unpublished Postgres heads; requesting
superseded rows also lets an ordinary tombstone shadow a mirrored copy. Mirrored
candidates remain live-only.
Listing chooses the newest admitted complete copy of a public address, with a stable
storage-identity tie break, before applying public tags, URI prefixes or the cursor.
An ordinary copy wins its entire family before these filters. Selection retains only
one current family, bounded shadow batches and the requested page plus one lookahead.
After selected projections and counts are read, ordinary shadows, permissions, identity,
document versions and recorded chunk serving state are checked again for every retained
copy, including the lookahead. A lost proof drops the whole mirrored leg, so it cannot
leave a stale cursor or reveal a removed row through the page's continuation.

A token reads as one person, for both the `owner` entry and the emails, or as nobody:

- a person's own session token (a primary token whose own `sid` claim names a sign-in
  session, with no `creator` claim) reads as that person; a token minted for a subject
  without one reads as nobody;
- a token minted for one person alone that says so (a `reads_as_creator` claim, which
  only the person's own primary first-party sign-in session can mint through
  `POST /v1/me/personal_tokens.create`, for the dashboard's own-agent connection flow;
  delegation never copies it) reads as its creator;
- the assistant's answer token, delegated from the caller's for that answer alone,
  carries a reads-as claim that the bridge sets at delegation to the person the caller's
  token reads as, or to nobody, and reads as that; the check never infers it from the
  token's `jti` or consumer, and no token delegated from it reads as anyone;
- every other token (a service account made for tools, CI or a team, a bot, an end-user
  token, whatever their `creator`) and a request sent on behalf of another person
  (`X-Loom-On-Behalf-Of`) reads as nobody, so it sees only `anyone` documents.

The check fails closed. A stale listing, an `unread` list, an unexpanded or stale group,
a link-only permission, a permission the store marks deleted (its address may now belong
to someone else), a grant to one view of the file only (`view`), and a permission type
or role the sync does not know admit nobody. A missing registry or listing row admits
nobody. A leg whose per-request reads (the statements it issues whatever matched, the
reader's canonical subject and verified emails among them) fail shows no mirrored
document and lists `knowledge: mirror_unread` in the answer's `degraded`; a read it
issues only for candidates (the lists, the members rows, the heads) that fails drops
every mirrored result without the marker, so the marker says nothing about what matched.
For the same reason a repository-docs search, its renewal or a listing that passes
`knowledge_repo_docs_timeout_s` under a plan that reads mirrors is dropped without
`knowledge: repo_docs_dropped` or `repo_docs_unlisted`: its candidate checks run inside
that bound. Each leg reads the registry row and the listing row first and then the
members rows and the lists, under `sequential_reads()`, so a lagging replica cannot pair
a fresh listing row with an older list. It computes the addresses the reader may see
before its `LIMIT`, so a page is never cut short by the check, and caches no admitted
set. No score depends on a document the reader may not see: a mirror's chunks add
nothing to any corpus statistic (the lexical leg's document counts, lengths and term
frequencies), and a mirror leg scores its lexical hits with fixed corpus constants,
which depend on no document, so a namespace fed only by mirrored sources still ranks by
both legs. Under the Postgres authority each leg judges the addresses it is about to
answer by their heads, so a narrowing or a retirement committed and not yet published
already applies, and a missing head drops the address; a leg that cannot read the heads
shows no mirrored document. The implementing pull request measures the leg on a mirror
of a million documents under both storage authorities and puts the figures here.

### Every complete listing reads the lists again

Every complete listing of a mirrored source reads every file, metadata only (id,
revision, permissions): the store does not change a file's modification time when its
sharing changes, so an incremental listing would miss a permission removed. A listing
that reads a list unlike the stored one rewrites the document's row with the same
content and the new list, as `knowledge.update_metadata` without `reindex` does, so no
chunk or embedding is rebuilt; an unchanged list costs no write. A stored copy behind
its file's revision (a fetch deferred, given up or over the size bound) takes only the
entries both its stored list and the new one hold, since its text was shared under that
list (entry by entry, so a person the stored list admitted only through a domain or
`anyone` is dropped, which fails closed); the content write that brings it up to date
carries the wider one. A behind copy that once reads `unread` stays so until that write.
A stored document the complete listing no longer has is rewritten `unread`, with every
entry cleared, then retired on positive evidence, as today. The listing row's start
lands only once every changed list and every such `unread` rewrite of that listing is
written, so a row is never newer than the lists it vouches for. These rewrites are
outside the pass's document cap; the permission reads they need stop at half of what is
left of the listings' share when a turn starts them, so the turn's new and changed files
still get time. Content is fetched only for a file whose revision changed, and a content
write carries the list of the latest listing that read the file, so a fetch the pass
bound deferred never writes an older list; a listing row lands only once every document
written during that listing carries a list it read.

A pass runs the listings first, rotating across the mirrored sources (the one synced longest
ago first, and at a tie the orgs, then an org's namespaces, in turn), and gives them at most
a third of the time the pass starts work in (a quarter of
`knowledge_source_sync_max_pass_seconds`) and their own document bound, while the
namespace sources then have the rest of the pass under theirs. Mirrored files consume
none of the namespace sources' document bound. Their earlier work can reduce the time
left for namespace writes, so namespace progress can vary under the threat model's
timing exclusion. A listing that does not finish goes on from its cursor in the next
pass, and until it completes the source's listing row keeps its older start, so a large
source needs a stale bound longer than the time to list it all. `inspect` and `loom
doctor` report each source's oldest listing start, a mirrored source's to a platform
admin only (a connected source's owner, and the administrators of the namespace of a
source no person owns, read the listing state as a code, exception 3). A
stopped sync hides every mirrored document once the stale bound passes.

A crawl lists each eligible person's files with that person's access and publishes only
when every listing is complete: each copy keeps the file's own permission list, and a copy
retires only once every eligible presenter's complete listing no longer reaches it. A
copy's absence check spends one unit of the pass budget and asks every eligible presenter
within the pass's time; with no eligible presenter the copy stays, read by nobody.
Unlisted copies already read nobody, so retirement the pass cuts short resumes on the next
pass and the completed listing does not wait for it. A copy whose list is unchanged,
compared with the list the storage authority holds, is not written again; an unchanged
file takes no checkout or Drive grant; and one good read of a file revision's permission
list serves every person who lists that revision, and a failed read is tried again for the
next person. A listing is held back while a publication is owed when the copies are read
or at the end of the turn, and the crawl authority keeps a short margin past the pass's
budget so a turn cut during retirement still closes and records its listing. A removed or
retired source queues its copies for retirement under its mirror and source id, and its
row keeps no credential, selection or approval. An offline restore retires every crawl
source the same way and clears every stored approval, so no restored row admits a reader
until an administrator registers the source again. Every listed file is checked against
the source row, the registrant's cached approval and each presenter's standing before and
after its write, under the namespace's sources lease, which the file's write takes twice;
a turn at `knowledge_crawl_max_files` therefore makes on the order of a million local
reads and competes with that namespace's other source writes for the lease. Every selected
person must see every selected folder or shared drive: an item one of them cannot see
stops the turn, so adding someone without that access to a selected group stops the source
until the item is shared with them or they leave the selection. A turn lists every
eligible person within one pass and keeps no cursor between passes, so a selection is
bounded by what one pass can list as well as by the 2000-person ceiling. Registration, and
every `update` and `rotate`, expand the whole selection within
`LOOM_KNOWLEDGE_SOURCE_PROBE_TIMEOUT_S`, one Directory read and one SCIM read for each
member in turn, with the registrant's standing checked again around each member's reads,
so the selection they can admit is bounded by that timeout too, at a size not yet measured
against a live Workspace. `LOOM_KNOWLEDGE_SOURCE_PROBE_TIMEOUT_S` can be raised to at most
25 seconds; a selection over what it allows answers `BACKEND_UNAVAILABLE`.

### Threat model

| Threat                                                                            | Boundary                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Enforced by                                                                            |
| --------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| A connected person leaks a private file into a team namespace                     | Every connected source is mirrored; its documents live in the mirror, and a teammate sees one only when the store names them. `access` cannot change.                                                                                                                                                                                                                                                                                                                                                                                   | `add` and `update`; the mirror gate; `test_document_source_leakage.py`                 |
| A crawl's registrant reads crawled people's private files                         | No rule admits a source's registrant or owner as such; a registrant reads a file only when the store names them or their own connected account lists it.                                                                                                                                                                                                                                                                                                                                                                                | the access check                                                                       |
| An admin points someone's connected account at files they did not choose          | Only a connected source's owner adds its items or changes `include`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `update`                                                                               |
| A link-only share becomes a search hit for everyone                               | A permission the store marks not discoverable admits nobody.                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | the access check                                                                       |
| A person stops reading a file and Loom keeps showing it (stale ACL)               | Every complete listing of a mirrored source reads every file's list and rewrites a changed one; a source whose last complete listing is older than the stale bound admits nobody.                                                                                                                                                                                                                                                                                                                                                       | the sync's mirrored listing; the access check                                          |
| A person leaves a group and keeps reading through it (group churn)                | Groups are read with every complete listing into a members row with its `read_at`; a stale or unread group admits nobody.                                                                                                                                                                                                                                                                                                                                                                                                               | the access check                                                                       |
| Auth is switched off after mirrors exist                                          | The `acl-` refusal runs before the auth-off return; mirror legs answer nothing and the sync skips mirrored sources while auth is off.                                                                                                                                                                                                                                                                                                                                                                                                   | `check_authorized`; the mirror legs                                                    |
| A person leaves the org and their connected sources keep syncing                  | SCIM deactivation and disconnect stop the sources and clear the credential, then revoke it at the store; each turn's owner check skips a source whose owner is revoked, deactivated or no longer a writer.                                                                                                                                                                                                                                                                                                                              | `server/auth/scim.py`; the sync's turn                                                 |
| A crawl reads more than its registrant meant, or can write                        | An org-wide role to register, update, rotate, check, sync or remove; the probe requires the store to refuse a write scope; subjects and scopes in the audit row.                                                                                                                                                                                                                                                                                                                                                                        | the crawl probe; `loom.audit_log`                                                      |
| An id-addressed read confirms a mirrored document exists                          | `get`, `outline`, `download` and the inspects answer `found=false` or leave out an address the reader may not see.                                                                                                                                                                                                                                                                                                                                                                                                                      | the mirror legs                                                                        |
| A viewer or admin learns what a mirror holds from an op that is not a checked leg | A source's probe, status and `remove`, and an erasure's receipt, answer codes for a mirror; its counts go to a platform admin only.                                                                                                                                                                                                                                                                                                                                                                                                     | the source ops; the erasure handlers                                                   |
| A new read path shows mirrored documents to everyone                              | Mirrored documents live in a namespace no grant opens and no listing names; a path that does not read the mirror shows none, and no org-wide scope names an `acl-` namespace.                                                                                                                                                                                                                                                                                                                                                           | `check_authorized` (`acl-[0-9a-f]{24}`); the scope helpers ([the mirror](#the-mirror)) |
| An older build shows mirrored documents                                           | N-1 has no mirror leg, but its org-wide reads return `acl-` rows and so hand out a mirror's name, and its gate admits a wildcard admin token that names it. So no N-1 may serve while a mirror holds rows: the new modes wait for N everywhere, the rollback procedure erases the mirrors with every replica stopped first, and N reports an N-1 heartbeat while a mirror holds rows. An N-1 replica started without that procedure (a bare `helm rollback`) exposes mirror text to an org admin; that residual rests on the procedure. | the rollback procedure; `loom doctor`                                                  |
| A mirrored document's text reaches every reader through a derived row             | Decision mining and dataset extraction skip mirrored documents; a request that touches a mirror writes nothing derived from it outside the mirror.                                                                                                                                                                                                                                                                                                                                                                                      | the sync; the mark                                                                     |
| A store account is linked into another person's Loom account, either way          | The connection is stored only from the browser that started it, with that subject's own dashboard session and the `state` cookie. A connection's email is never a reader identity.                                                                                                                                                                                                                                                                                                                                                      | the connect routes                                                                     |
| A caller injects store query syntax through a filter                              | Filters are fields with patterns, escaped and built by the server; no raw query is taken.                                                                                                                                                                                                                                                                                                                                                                                                                                               | `server/clients/gdrive.py`                                                             |
| A stolen connected credential changes the store                                   | Only read scopes are accepted; the credential is sealed and never returned.                                                                                                                                                                                                                                                                                                                                                                                                                                                             | the connect callback; `server/core/secrets_at_rest.py`                                 |

Out of scope: response timing, and when a pass reaches the namespace sources, which the
mirrored sources' turns before them delay; under a plan that reads mirrors, whether
`degraded` lists the repository-docs leg's own render notes, which follows whether the
leg answered within its bound and so, like timing, can depend on documents the caller may
not see; a resource limit (memory, rows read) that a mirror's size can trip on a
per-request statement, which like timing depends on how much the mirror holds; how fast the shared pass gets to a connected owner's own source, which
its fresh or stale code and per-item status reflect; that a namespace erasure is still
retrying, which a namespace admin sees whatever its cause; a worker an orchestrating
agent starts outside a flagged session's process tree; a person who hands their own
`reads_as_creator` token to a team bot or a CI job, which then reads as them; a session
still open from before an operator lifted the refusal that saw mirrored text then; a
reader who already saw a document and kept its text in a record only they read, or one
their agent chose to write or sent in a call it chose (a follow-up `memory.search` whose
terms come from what it read, recorded in a trace log the namespace's viewers read),
which is that reader's write; that a person able to add a file where a mirrored source
lists can tell, by the file never appearing, that the source is over
`LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS`; the store itself reporting a wrong permission
list.

## Meetings through the shared-folder store

Meet transcripts and notes are documents in Drive. A `gdrive` source reads them as
files: a `folder` item with the meeting folder's link reads it, and individual
document links use the same source.

A transcript Doc in the recognized English export layout is tagged
`ingested_format: transcript` and written as a meeting item
(`discussion_writes.write_item`), dated by its last change, with a `marker` turn map
([discussion contract](discussion-contract.md)): a turn per speaker paragraph at the
time heading above it, with no end time. Its elapsed-time headings and speaker
paragraphs are retained unchanged; the document chunker uses those headings for timed
sections and citation context. The export supplies coarse elapsed points, rather
than a start and end time for each speaker turn. Loom does not infer missing
intervals or use the meeting-ended footer as an utterance endpoint. Edited,
untimed or unrecognized layouts, including meeting notes, remain ordinary Docs
with their content preserved and no turn map.

The source keeps its existing connected-account and mirrored-access checks. A
folder name, transcript shape or attendee paragraph does not grant access.

The `recording` source accepts Zoom only. A stored Meet source remains listed and
inspectable, and keeps its configuration and documents. Its `check`, `rotate`,
`sync_now` and `update` operations refuse with `BAD_CONFIG` and direct the caller
to `gdrive`. Its worker turn records `provider_removed`, contributes no pass
failure and preserves the cursor, pending full request and file waits. Removing
the source deletes documents only when requested. No stored configuration is
rewritten to a sentinel, and no native Meet API fallback remains.

## A Slack source

A `slack` source reads named public channels through the bot token of an internal app
the operator creates for its own workspace ([Slack channels](../guides/slack-channels.md)).
Its items are channels by id (`{type: channel, id: C…}`, 1 to 50), each stamped with the
time reading started (`read_from`, set by the server, never taken from a caller), and its
config holds `backfill_days` (0 to 365, fixed once the source is added) and the
workspace's `team_id`. A thread is read when its first message is at most
`backfill_days` before its channel's `read_from`.

`server/clients/slack.py` sends every request to `https://slack.com/api` and refuses a
redirect. `auth.test` is the first call of a probe and of every turn: a token is
accepted only while Slack's `x-oauth-scopes` names both `channels:history` and
`channels:read` and nothing outside those, `users:read`, `users:read.email` and
`reactions:read`, so a stored token can never read a private channel or a direct message,
or write. A token of an app installed for a whole Enterprise org, a rotating token
(`xoxe.`) and anything but a bot token (`xoxb-`, bare or as `{"bot_token": …}`) are
refused. Requests of one method on one token are paced at Slack's tier, and a
`Retry-After` holds that method on that token back for every caller in the process
until it ends, with no request sent. Errors carry the method and Slack's code, never a
body. Every channel id, message time and email is checked before it is sent.

A probe reads no message: it answers each channel's name and status
(`conversations.info`) and whether the token holds the scopes that name people
(`participants`, `missing_scope`). `add` refuses every channel that is not readable,
naming each, and an update refuses each added one. A real `add`, and an update that names
channels to add, needs `members_notified: true`, the caller's statement that the notice
`notice_text` builds was posted in each channel; without it the call answers the notice
(`detail.notice`) and writes nothing, even when every channel it names is already held,
so the dashboard's check can carry the mining switch the notice describes. MCP refuses
`members_notified: true` before any handler runs (`Operation.person_fields`), so every
recorded statement came over HTTP; the audit row records it with the SHA-256 of the
notice, never the text. A confirmed call whose notice cannot be built, because the
namespace's title was not read, answers 503 `BACKEND_UNAVAILABLE` before it writes.

The sync turn (`server/knowledge/app/source_sync_slack.py`) checks the token and
each channel and reads no message. A channel's status moves as follows:

| Stored status                                                                | Slack answers                                      | New status                                                 |
| ---------------------------------------------------------------------------- | -------------------------------------------------- | ---------------------------------------------------------- |
| `ok`, `archived` or none                                                     | public, unshared, the app a member, not archived   | `ok`                                                       |
| same                                                                         | archived                                           | `archived`                                                 |
| same                                                                         | the app is not a member                            | `not_in_channel`; the turn fails `not_in_channel: #<name>` |
| same                                                                         | private, or `missing_scope` naming `groups:`       | `channel_private`, `stopped_at` set                        |
| same                                                                         | shared with another organisation                   | `channel_external`, `stopped_at` set                       |
| same                                                                         | `channel_not_found`, confirmed by one history read | `channel_not_found`                                        |
| same                                                                         | `channel_not_found`, then any other answer         | unchanged; the turn fails                                  |
| `channel_private`, `channel_external`, `not_in_channel`, `channel_not_found` | not asked                                          | unchanged                                                  |

The app's channels come from `users.conversations` (at most five pages), so a channel
the list holds costs no lookup. A `Retry-After` ends the turn `rate_limited` and records
`next_due_at`, before which the next turn sends nothing. The sync state keeps
`slack_channels` (each channel's `read_from`, `name`, `status` and `stopped_at`; an entry
made for another `read_from` starts over) and `slack_config`, a copy of the row's config
that an older build's rewrite of the row leaves in place (`slack_sources.config_of`).
With no `team_id` in either, a turn takes the workspace of the documents stored, and the
token's only when none is stored, so another workspace's token is never recorded as the
source's.

Rejected: the Events API, which needs a public signed endpoint; the MCP source worker,
which lists no thread as JSON and is never mined; `conversations.list`, which names every
public channel of the workspace.

## Project-tracker issues

Feeding a project tracker's issues and comments into the tracker plane is a design of
its own, written in the pull request that builds it, after the items and access pull
requests. That design has to answer what this page found:

- The tracker plane reads a team's records live and copies none ([tracker
  plane](../features/tracker/overview.md)); issues with no team database would be kept
  by Loom, in its own tables, under the erasure census.
- The plane's statements filter by `repos` (and, in a standard namespace, by
  `is_private = 0`), never by org or namespace, so a Loom-kept table needs an (org,
  tracker namespace) predicate on every read.
- A source serves only with `github_issues`, `github_prs` and `edges` ([record
  contract](../features/tracker/record-contract.md)); the contract's `source_id` names a
  repository; and tracker namespaces belong to `LOOM_TRACKER_ORG` alone.
- An issue of a private team, or read through a person's connected account, is private
  (`is_private = 1`). The contract derives an item's id from `source_id`, which changes
  when an issue moves to another team; the design changes the contract to take the
  issue's own UUID, so a moved issue keeps its item.

## Surfaces

- **Ops.** `knowledge.source.add` takes `items` or `links`, `credential_mode` and, for
  `crawl`, `directory_subject` and `subjects`; `update`, `parse_links`,
  `connection.list` and `connection.disconnect` are new (a connection starts in the
  dashboard, `POST /v1/connect/<kind>/start`); `list` and `inspect` show items, modes
  and, through the check, the documents each owns. A mirrored source shows its document
  counts to nobody but a platform admin (exception 4), apart from what a checked leg
  lists to an admitted reader. A connected source's items and sync state go only to its
  verified owner; a namespace admin sees neither but can still check, sync and remove
  it, and reads who connected it: `list` and `inspect` answer a connected source's
  `owner_subject` to its owner and, on a deployment that requires sign-in, to an
  administrator of its namespace. The name is a column of the registry row, derived
  from no document, and is served on a marked request, so the request's stored
  arguments stay masked. Any other viewer sees a mirrored source's kind and, for a
  connected one, its owner as "a connected account", not its items, `config` or
  `created_by`; its error text
  carries codes only, for every viewer. `list`, `inspect` and `add` answer `access_rule`,
  the codes for who reads the source's copies. `inspect` answers the listing state in
  `permission_evidence` (exception 3): a connected source's to its owner, and that of a
  shared or crawl source whose rule is `source_permission_checked` to an administrator
  of its namespace. It is read from the plan the request already prepared, after the
  titles; every other source and caller gets `""`, which confirms nothing, and `list`
  answers no state. `knowledge.source.worker_assign` assigns
  a source to a worker subject and `knowledge.source.worker_assign_preview` says what
  that assignment would do, writing nothing
  ([assigned sources](#a-source-a-worker-syncs-for-an-agent)), and `list` and `inspect`
  answer its `uri_prefix`, the start of its copies' addresses
  ([a worker subject's turn](#a-worker-subjects-turn)), and in its `sync` block
  `copies_withheld_at`, `copies_delete_at` and `copies_withheld`; `list` answers
  `copy_counts.withheld_sources`
  ([copies of a connection nobody verified](#copies-of-a-connection-nobody-verified)).
  Python and TypeScript SDKs are regenerated.
- **CLI.** `loom knowledge source add|update|list --namespace <ns> --link <url>...`
  (`--credential-file`, `--connected`), `loom knowledge source assign` (`--dry-run`
  previews it), `loom connect gdrive|notion|linear`,
  `loom connection list|disconnect`, `loom knowledge mirror erase --all` ([restores and
  rollback](#rolling-upgrades)), and `loom doctor`'s line for the oldest listing start
  of each mirrored source (for a platform admin; a connected owner reads the listing
  state as a code with `loom call knowledge.source.inspect`).
- **Dashboard.** The Library's Sources section: paste many links, a preview of what each
  resolves to and which could not be read, Check, Add, edit items, who reads a source's
  copies in the words of its `access_rule` (Add waits for a check that states one), and
  each source's last sync (a mirrored source's status code only). Its add dialog picks
  the destination among the place in view and the collections the person writes, says
  who can see the pick from `grants.list` on it and on each collection above it, sends
  every call to the pick, and reads that audience again before Add, adding nothing when
  it changed or could not be read. A person's own Library, which holds no source, opens
  the dialog with no pick, after one `knowledge.source.list` on that place for whether
  the deployment adds sources. The dialog's New collection sends `collection.create` and
  picks what it answers; the first `grants.list` and `knowledge.source.list` on that
  collection are read again while they are refused or name no grant. It calls
  `collection.list`, `collection.create`, `grants.list`, `knowledge.source.list` and
  `knowledge.source.add` only, and each is authorized on the place it names. Settings → Connected
  accounts: connect, see, disconnect. The repository card keeps its own sources. A
  connected source's details word its listing state in a Permissions row, to its owner
  alone; any other reader is told the owner sees it. An administrator of the place
  reads who connected such a source on its card and in its details, and the Permissions
  row of a source no person owns. An assigned source whose copies are
  withheld says so on its row, with how many, since when and when they are deleted; the
  Library's Sources button carries a warning mark while a source of the place is
  withheld, and `?sources=open` opens the section. The subject that assigned a source
  edits its items and its document limit from the row's Edit assignment, which saves
  only an assignment the preview answered.
- **Agents.** Every op reaches an agent through `loom_op`. The mentor reference gains a
  line: handed a store link and asked to bring it in, call `knowledge.source.update`
  with `links` on the caller's connected source for that store, or `add` one; with no
  connection, `connection.list` answers the dashboard link
  `<public base>/settings/connected-accounts?kind=<kind>` to hand back.

## Data model

ClickHouse, additive migrations:

| Table                              | Key                                                           | Holds                                                                                                                                                                                                                                                                                                                                                               |
| ---------------------------------- | ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.knowledge_sources` (columns) | `(org, namespace, name)`                                      | `source_kind`, `credential_mode` (default `shared`), `access` (default `namespace`), `owner_subject`, `items_json`, `options_json` (a crawl's `directory_subject` and `subjects`; `mine_decisions: false` on a shared source whose mining is off), `secret_enc`                                                                                                     |
| `loom.knowledge_mirrors`           | `(org, namespace, mirror)`                                    | `deleted` (written once a namespace erasure or the mirror-erase command has erased the mirror); at most one live mirror per namespace                                                                                                                                                                                                                               |
| `loom.knowledge_mirror_latch`      | one row                                                       | `set_at`: the deployment once had the switch on; the mirror-erase command deletes it last. It holds no memory content. Under the Postgres authority it is a Postgres row, which also holds the boot copy's `keeper_copied_at`, and the erase clears `set_at` and keeps the row ([the latch under the Postgres authority](#the-latch-under-the-postgres-authority)). |
| `loom.documents` (column)          | as today; in a mirror `source_uri` is `<address>#<source id>` | `access_json`: a mirrored document's permission list (`emails`, `owner`, `groups`, `domains`, `anyone`, `unread`); empty elsewhere; under the Postgres authority it rides in the head's `row` jsonb, no migration                                                                                                                                                   |
| `loom.knowledge_source_listings`   | `(org, namespace, source_id)`                                 | `name`, `started_at` (the start of the source's last complete listing), `version`; `namespace` is the mirror                                                                                                                                                                                                                                                        |
| `loom.knowledge_group_members`     | `(org, namespace, source_id, group)`                          | `name`, `members`, `read_at`, `deleted`, `version`; `namespace` is the mirror                                                                                                                                                                                                                                                                                       |
| `loom.connected_accounts`          | `(org, subject, kind)`                                        | `connection_id`, `account_id`, `workspace_id`, `account_email_enc`, `scopes`, `credential_enc`, `active`, `refresh_id`, `connected_at`, `disconnected_at`, `version`                                                                                                                                                                                                |

This is an authentication control registry, keyed by canonical sign-in owner across
namespaces, like the sign-in and revocation registries. It is not a memory-content row:
`namespace`, `agent`, end-user `user_id` and `session_id` would falsely bind one provider
connection to one requesting session or namespace. Source registrations retain their
namespace and worker provenance; account changes use the authenticated actor in audit.
The explicit owner erasure axis covers sealed identity and credential history rather
than guessing a memory `user_id` from the sign-in subject. Auth invokes a required lifecycle
port; the HTTP and CLI composition roots bind its knowledge implementation before
accepting mutations. An unbound process refuses retirement rather than skipping it.

The account registry seals its optional display email in `account_email_enc`. Its
`workspace_id` distinguishes provider workspaces, `connection_id` fences replacement
and disconnection, and `refresh_id` reserves one rotating refresh. Source rows retain
that exact connection id with their canonical `owner_subject`; `created_by` remains
audit attribution and supplies no credential authority. Indexed mirror discovery retains
an exact source and account generation for each connected source. Preparing and refreshing
a read plan revalidates the owner's standing without refreshing a provider token. The
existing document permission list still decides which readers may see each copy; a
verified reader need not own its source. A replacement source is not added to a retained
plan. Worker publication checks owner and source standing again after extraction and
embedding, before committing documents or a complete listing.

The browser routes and account operations implement the connection backend, and the
dashboard's Connected accounts page starts, lists and ends a connection over them. The
CLI has no interactive connection flow. Connect routes are excluded from HTTP
tracing before request attributes or headers can be captured.

Account restore cleanup discovers raw account and connected-source history, including
replaced registrations and source-only orphan owners. It stops every proven random
Keeper key under its exact owner lease, queues every historical source id, clears only
matching current registrations, and physically deletes account and source history with
raw residue verification. Ordinary disconnect still refuses another live generation. The
cleanup runs before publication in `loom reconcile` for either restored store. For a
ClickHouse-only deployment, stop every serving process, restore its configured stores,
then run `loom restore-cleanup` and repeat with `--apply`. The
command accepts only the configured deployment and preserves its authority and cell
checks; it does not attach cleanup to the generic loader's arbitrary database or scratch
target. Recent background-worker activity refuses cleanup. Before it, both commands run
a worker-source step over every row that carries a source-worker marker, an assignment
excepted. Owner erasure writes no erasure ledger row, so the step reads the store the
restore did not touch, which already records it. After a ClickHouse restore that is the
Postgres account table: an account row stays, active or revoked, until an erasure
deletes it, and a registration names its account, so `loom reconcile` queues the copies
of a registration whose account is absent and deletes its rows, and keeps one whose
account exists. After a Postgres restore it is the directory's deleted user and the
owner's revocation, the inputs of the deletion itself: the reconcile deletes that owner's
worker accounts, challenges and reader links again by the same cutoff rule, and asks no
worker. After a ClickHouse restore a row that names no owner or no account refuses the
reconcile, and `loom restore-cleanup`, which has no second store, refuses any row that
names an owner
([backup and recovery](../operations/backup-and-recovery.md#connected-account-authority-after-a-restore)).
Native rows go because the cleanup deletes every connected row. Local completion precedes
bounded
best-effort provider revocation outside leases, and revocation failure cannot restore
credentials. Complete the separate mirror-content restore cleanup before serving;
account cleanup alone does not prove every mirror document, chunk, head and original was
erased.

A source N-1 can operate on (`shared`, `access: namespace`, with items today's config
can express) keeps today's columns as they are: `kind`, its credential in
`credential_enc` and its items in `config_json`, which N writes alongside `items_json`.
Every other source (mirrored, `connected`, `crawl`, or with an item today's config
cannot express) is stored with `kind` empty and its kind in `source_kind`, its
credential in `secret_enc` (purpose `knowledge_sources.secret`, which
`loom secrets reseal` covers) and its items in `items_json`, with `credential_enc` empty
and `config_json` `{}`. N reads `source_kind` first and `kind` when it is empty, and
`items_json` first and `config_json` when it is empty ([rolling
upgrades](#rolling-upgrades)). The mirror's documents and chunks live in
`loom.documents` and `loom.chunks` under the mirror's namespace, so the document
machinery (heads under the Postgres authority, deliveries, originals, the blob sweep)
applies unchanged. Each new table is placed in [storage layout](storage-layout.md) by
its placement rule, in the pull request that adds it: `loom.knowledge_mirrors` and
`loom.connected_accounts` are registrations read by key, so they follow
`knowledge_sources` to Postgres in wave 3; the listing and members rows are read by the
mirror legs beside the lists in `loom.documents`, so they stay in ClickHouse. An
implementing pull request that needs another table (for a stopped source's cleanup, or a
crawl's exclusions) adds it with its placement and erasure classification.

A source's record of held writes is three keys of the JSON `detail` of its sync state
row, with no column of their own: `checks_held` (at most 500 entries, by file id for a
source Loom syncs and by the end of the copy's address for an assigned source),
`checks_held_over` and, for an assigned source, `checks_held_over_pending`. They hold
addresses, hashes, suite names, states and counts, and no text, title or link.

## Erasure and audit

What every implementing pull request must hold; each specifies its steps, leases,
statements and census keys against these, and its tests pin each one:

- Every new table is classified in `server/erasure/store/census.py`, and every table
  that can hold a person's address or a document's text is covered by an erasure.
- A namespace erasure, `namespace.delete`, `collection.delete` and `code.repo.remove`
  retire the namespace's sources first, clearing their credentials, so no turn writes
  back what the erasure took. A `namespace` or `namespace_list` erasure covers each
  named namespace's mirrors as more names of the same erasure: a scope that holds a
  mirror is erased in one pass over the named namespaces and their mirrors, and the
  census counts it the same way. After the Loom steps that erase the mirrors' rows,
  `knowledge_mirrors.forget` writes the mirrors `deleted`, so the name registered again
  gets a new mirror; the registry keeps them, so a resume or a replay after a restore
  still reaches them. A `user_id` erasure touches no mirror row (the sync writes them
  as `-`), and its census and export name none.
- A source's record of held writes lives and dies with its sync state row: it is served
  by no op once the source is removed, reset when a source of the name is registered
  again, and deleted with the namespace's other rows of the table by the namespace's
  erasure. An assigned source's record is written only after the turn is proved again
  under the namespace's source lease, so none is written for a source a removal or an
  erasure retired. A `user_id` erasure has no step for it: an entry names no user and
  holds no content. A held put writes no audit row.
- Each namespace step resolves its mirrors once and persists `mirror_marked` in
  `loom.erasure_requests` and, under the Postgres authority, `loom.erasure_ledger`
  before counting or deleting that scope. Failure-tail verification does the same;
  if marking fails it counts nothing. The mark only moves from false to true and
  survives registry loss, resume, abandonment and restore replay. A restore promotion
  preserves the receipt, checkpoint time and pending-replay fence. Marked checkpoints
  use the high bit of their UInt64 version; they supersede stale unmarked writers
  even after a merge, while timestamps order marked writes.
- Marked `erasure.request` replies carry codes only for every caller, since the
  idempotent answer can be replayed after a role change. `erasure.status` and
  `erasure.list` carry codes only unless the current caller is a flat platform admin;
  namespace and org admins receive zero counts, empty residue, no census and no
  verification timestamp. These placeholders never prove verified absence. Masking
  the whole receipt prevents a caller subtracting its namespace's counts to discover
  a mirror's size. Ordinary receipts keep their counts. Marked completion and
  abandonment audit rows persist no counts. Failed marked receipts and audit rows
  answer `ERASURE_FAILED` for every cause and withhold step progress, so a residue
  failure reveals no special code or failed stage. Full internal evidence remains
  available for recovery and authorized
  platform-admin status reads.
- An owner's deletion and a namespace erasure remove the upstream token a person
  authorized for a source worker account, which the worker's secret mount holds: the
  worker deletes it before the account row that names it goes, and the erasure fails as
  retryable until every worker the routes file names has confirmed
  ([worker account stores](mcp-source-worker-boundary.md#worker-account-stores)).
- A person's connected accounts and the sources they own, with every mirrored copy those
  wrote, are erased when an org admin asks; afterwards no source row names them.
  Canonical-person deletion runs from the required SCIM lifecycle; it never infers that a
  memory `user_id` names a sign-in subject.
- Private canonical-owner cleanup uses the exact `(org, subject, kind)` key independently
  of namespace and end-user erasure. Disconnect and deactivation fence the generation,
  clear the current credential, queue every owned source for retirement, then physically
  delete historical provider identity and credentials. They retain only an empty inactive
  canonical-owner marker. SCIM deletion removes that marker too. The canonical-owner
  census counts all historical rows, including sealed values; a failed delete, missing
  census answer or residue refuses completion. The `user_id` erasure scope continues to
  mean an end-user principal and never guesses a sign-in subject from an id or email.
  Source retirement remains queued until the existing mirror retirement worker finishes;
  account cleanup alone does not certify that every source copy or crawl entry is erased.
  Native account cleanup and its census match native connected rows only, never a row
  carrying a worker marker (`source_kind`, legacy `kind` = `mcp` or `credential_mode` =
  `worker`): such a row belongs to a worker connection, not to the native account.
  Owner erasure, which SCIM user deletion runs, erases worker rows apart: after it stops
  and revokes every account it covers, it takes each owner whose worker rows it covers
  (an owner it names, one whose native account it found, or one a verified alias ties to
  it in that owner's org, including an owner with no native account), deletes the
  owner's Postgres worker accounts, challenges and reader links, then every raw version
  of the owner's worker rows, active or not, in each namespace of the org under that
  namespace's source lease, and counts what is left in every namespace with sequential
  consistency; a row left answers 503 and a retry runs it again. A registration holds
  the owner's account row, under the namespace's knowledge lock taken shared, until its
  registry write has landed or can no longer land, so the account delete, which takes
  that lock exclusively, either comes first and the registration is refused, or waits
  and the registry scan after it finds the row. A registration whose write went
  unanswered holds the row until the write can no longer land, at most the source
  lease's TTL and its send bound; an owner erasure meanwhile may answer 503 having
  deleted nothing, and succeeds on retry. The collection's enrollment and approval
  writers and its live reads can stall or be refused in that time too
  ([source registration](mcp-source-worker-boundary.md#source-registration)). The native
  rows go last. As for the Postgres rows, a source registered at or after the owner's
  revocation cutoff is kept (its `created_at`, carried to every version, decides), and
  an owner with no revocation keeps every row. A registration's `created_at` is taken
  before its last caller check, so a cutoff that lands after that check reaches its row.
  A team reader's link to an erased source is the reader's row: it names only the opaque
  source id and stays until the reader's own deletion or the namespace's erasure. Before
  it deletes a namespace's worker rows, owner erasure queues each registration's copies
  for the mirror retirement worker, as it does for a connected source; a copied source's
  sync state lives under the mirror, which the namespace's erasure takes.
  `knowledge.source.worker_register` creates active worker rows
  ([source registration](mcp-source-worker-boundary.md#source-registration)), which hold
  no credential; every other writer writes a worker row only inactive, clearing its
  credentials, since namespace retirement rewrites active rows only.
- A person SCIM deactivates or deletes is left out of every later crawl turn and cannot
  authenticate as a mirrored reader. The copies only they presented drop out of the
  union, so the next complete turn writes an empty permission list for them and they stop
  answering reads within one sync interval: the same bound the crawl accepts for any
  permission change. They retire once the people still selected confirm the files are
  gone. Three records can still name the person by address: a source's selection names a
  selected person until an admin updates it; the group membership rows name them until
  the next complete turn rewrites them; and a copy other people still present keeps the
  permission list Drive reports, which drops them when Drive does. None of these admits
  them, since they cannot sign in. Removing the source leaves its group membership rows
  until the namespace's erasure deletes them; they admit nobody once its copies retire.
- `erasure.request` refuses an `acl-` scope for every caller but a platform admin with
  auth on, and `erasure.export` refuses one for every caller (an export would read the
  mirror's chunks with no permission check); with auth off both refuse it for everyone.
- Audit rows: `add`, `update`, `rotate`, `remove`, `sync_now` as today, plus `update`'s
  item changes; `connect` and `disconnect` (subject, kind, scopes, never a credential);
  a crawl's subjects (as keyed hashes), granted scopes and member count; a SCIM-driven
  stop names the sources it stopped.

## Rolling upgrades

- **Clients.** A client built before `mirrored: true` declares nothing, so a mirror leg
  answers it nothing until it is upgraded, and [the refusal](#the-session-rule) refuses
  its session-content ops; a third-party MCP client is refused the same way. Mirrored
  sources stay off (`LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED`) until the operator has
  rolled out the plugins, CLI, SDKs and hooks that honour the flag.
- **N-1 cannot operate on a source it must not.** N-1 reads `kind`, unseals
  `credential_enc` and reads `config_json`, and knows none of the new columns. A source
  stored with `kind` empty is one N-1 cannot use: its `check`, `rotate` and sync turn
  fail before any request and retire nothing, and N-1 syncs only sources on a trunk
  namespace.
- **A Slack source waits for N everywhere.** `add` and `update` of a `slack` source
  answer 503 `OVERLOADED` until every live process runs `237_slack_source_gate.sql`
  (rule 284 of [rolling upgrades](rolling-upgrades.md)).
- **The new modes wait for N everywhere.** `add` and `update` answer 503 `OVERLOADED`
  (`retry_after_s`) for a source stored with `kind` empty while any live process of any
  deployment on the ClickHouse service reports a schema version below the migration that
  adds the columns, or no heartbeat has been read, as rule 24 does for namespace guides
  ([rolling upgrades](rolling-upgrades.md)).
- **Rollback and restores.** N-1 has no mirror leg, but its gate admits a wildcard admin
  token that names a mirror, its org-wide reads (insights, usage, cost, the analytics
  export) include `acl-` rows, and nothing on N-1 ages the lists. N reports the
  condition (`loom doctor`, and the schema heartbeat check above) when a process below
  the mirror migration heartbeats while `loom.knowledge_mirrors` holds a live mirror
  (one not written `deleted`), as a rolling rollback (a Helm rollback included) would
  start one. So the rollback procedure ([upgrades](../operations/upgrades.md)) stops
  every replica, stops every mirrored source and erases every mirror
  (`loom knowledge mirror erase --all`) before any N-1 replica starts. A restore of
  either store runs the same command before the deployment starts, since a restored copy
  cannot be trusted to say who may read; owners connect and add their sources again. The
  implementing pull request adds both steps and specifies the command.
- **Ownership.** In a namespace, one owner per address, found by its tag, is today's
  model, so N-1 and N agree on whose a document is; N-1 has no mirror leg.
- **Lists.** N-1 never meets a list: the build that adds the column writes none and
  carries none forward, and the first build that writes one runs beside it (rule 53).
- **`meet`.** N-1 still syncs a stored `meet` source on its turns; N skips it.
- **`cut_reason`.** A turn written by a build without the field shows no reason: that
  build moves `last_synced_at` and leaves `cut_at`, so the two differ
  ([which bound cut a turn](#which-bound-cut-a-turn)). Its list ignores both keys, and
  its pass writes `cut` alone.
- **Erasure.** N-1's erasure misses the mirror and the new tables (rule 14): run again
  with N every erasure completed while an N-1 replica served.
- **Exclusion lists.** The list is a row of a table both builds have, so it needs no
  migration. A build that does not read the row stores an excluded document a worker
  uploads through it; the next `knowledge.source.worker.claim` a build that reads the
  row answers retires that copy before the turn starts
  ([a source's exclusion list](#a-sources-exclusion-list)). A claim answered by a build
  without `excluded` names no id: the worker skips nothing in that turn and its uploads
  are answered by whichever build they reach. A worker without the field ignores it and
  uploads. A sync worker of a build that does not read the list stores a listed
  document of a source it reads itself; `knowledge.source.exclude` with that address in
  `add` retires the copy.
- **A held retirement.** The share rule adds keys to a state row both builds write and
  fields both builds accept, so it needs no migration. A commit answered by a build
  without the rule retires what it names, as that build does; it ignores `counts.absent`
  and answers no `absent_held`, which the worker reads as nothing held. That build
  names `accept_absent` in `ignored_args` and takes the request as one without the
  field: a full one only when `full` is sent with it, and none when a request already
  waits. The command line sends `full` too and reports that the field was not read. An
  acceptance that build leaves in the state row is never read, since the
  acceptance is read only as the stamp of the request that wrote it. A worker without
  `counts.absent` is held once its observations pass the share, so it retires at most
  the share in a turn. The observations a turn has carried are counted under the turn's
  id, so a commit of the same turn answered by a build without the rule leaves no count
  for the next turn.

Each implementing pull request adds its rule to [rolling upgrades](rolling-upgrades.md),
and pins this section's N-1 behaviour with a test that runs today's `check`, `rotate`,
`remove` and sync turn over a row N wrote with `kind` empty.

## Breaks

- Mirrored sources need `LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED`, which an operator
  sets once every Loom client and hook honours `mirrored: true`.
- While [the refusal](#the-session-rule) holds, every session-content op, the hook-sent
  reads included (`context.pack`, `code.search`, `code.impact`, `memory.for_file`,
  `namespace.validate`), refuses a client that does not declare `mirrored: true` in
  every org: an SDK app that has not opted in, and a third-party MCP client, which
  cannot.
- `recording` sources lose the `meet` provider.
- The gate of `add`, `update`, `check`, `sync_now` and `remove` takes `writer`, with
  `admin` checked by the handler for shared and crawl sources; `rotate` is refused for a
  connected source.

## Settings

| Setting                                              | Default | Meaning                                                                                                      |
| ---------------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------ |
| `LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS`            | 3600    | a source's listing or group members row older than this admits nobody                                        |
| `LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS`                | 50000   | a source's stored documents plus the new ones a turn writes, at most 200,000; at it a turn tries no new file |
| `LOOM_KNOWLEDGE_CONNECTED_SOURCES_MAX_PER_PERSON`    | 8       | a person's connected and worker sources in one namespace                                                     |
| `LOOM_KNOWLEDGE_CONNECTED_SOURCES_MAX_PER_NAMESPACE` | 64      | a namespace's connected and worker sources                                                                   |
| `LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED`            | false   | mirrored sources may be added; set once every Loom client and hook honours `mirrored: true`                  |
| `LOOM_KNOWLEDGE_SOURCE_MIRROR_DOCUMENTS_PER_PASS`    | 40      | documents a pass fetches, writes and retires for mirrored sources, apart from the namespace sources' bound   |
| `LOOM_KNOWLEDGE_SOURCE_ABSENT_SHARE_MAX`             | 0.10    | the share of an assigned source's copies one full turn may retire as `absent`; above it none is retired      |
| `LOOM_CONNECT_GDRIVE_CLIENT_ID`, `_SECRET`           | unset   | the shared-folder store's OAuth client; unset, those connections are off                                     |
| `LOOM_CONNECT_NOTION_CLIENT_ID`, `_SECRET`           | unset   | the page store's public integration                                                                          |
| `LOOM_CONNECT_LINEAR_CLIENT_ID`, `_SECRET`           | unset   | the project tracker's OAuth application                                                                      |

The redirect URI to register with each store is
`<LOOM_PUBLIC_BASE_URL>/v1/connect/<kind>/callback`.

## Rejected

- **Mirrored documents in the namespace itself, filtered by every read.** A missed path
  would show the document to every reader. The list sits on the document only inside the
  mirror, which no token opens.
- **A namespace per permission list.** A list changes with every share, which would move
  the document, its chunks and embeddings on each change.
- **A mirror name derived from the namespace.** Anyone could compute it, and a known
  name makes every error and refusal about it a probe.
- **A permission list per reading account within a source.** An account that read the
  list before a reader was removed would keep admitting them until its row aged out.
  Across sources each copy keeps its own list, bounded by the stale bound and dropped at
  its own source's next listing.
- **Resolving the store's groups through Loom's SCIM groups.** They hold a service's end
  users (`user:<id>`), not people's emails.
- **A separate meeting-store path.** The meeting store already saves transcripts and
  notes to the shared-folder store, with the participants' permissions.
- **`drive.file` with the picker.** It cannot read a folder's later files.
- **Incremental listings for mirrored sources.** A sharing change does not move a file's
  modification time.

## Invariants

- A mirrored document is read only through a leg that applies the permission check; no
  token reads or exports a mirror, and `erasure.request` takes a mirror's name only from
  a platform admin, with auth on.
- Every `crawl` and `connected` source is mirrored.
- Every permission the sync cannot trust admits nobody, and so does an `unread` list
  ([who may read](#who-may-read)).
- Every complete listing of a mirrored source reads every file's list again, and only a
  complete listing's start vouches for the lists.
- No caller-supplied host or query string reaches a store.
- A connected source stops on every path that ends its connection or its owner's
  standing ([connected accounts](#connected-accounts)), and its mirrored documents go
  with it.
- Nothing derived from a mirrored document leaves the mirror except as the four
  exceptions allow, and no mirrored source exists until
  `LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED` is set.
- N-1 never operates on a source it cannot honour: such a source is stored with `kind`
  empty.
- Only a proved turn on an assigned source writes as the sync worker's actor, and that
  copy names the worker subject that uploaded it
  ([a worker subject's turn](#a-worker-subjects-turn)).
- No copy of an assigned source is retired on the evidence of a listing that was
  partial, failed or empty.
- An agent's token claims no source outside the agent's own namespace, and a subject
  that is no agent's is assigned no source inside one
  ([where an assigned source lives](#where-an-assigned-source-lives)). A claim that
  reads the org answers only rows that name the caller's own subject.

## Source entry points

- `server/knowledge/domain/sources.py`: kinds, configs, items.
- `server/knowledge/domain/source_links.py`: the link parser.
- `server/knowledge/app/sources.py`: the ops.
- `server/knowledge/app/source_sync.py` and its kind modules: the sync.
- `server/knowledge/app/source_worker_turns.py`,
  `server/knowledge/domain/source_worker_schedule.py` and
  `server/knowledge/domain/source_worker_observations.py`: a worker subject's turn on an
  assigned source, when one is due, and the rules for an upload's payload and a
  commit's observations.
- `server/knowledge/app/source_exclusions.py`,
  `server/knowledge/domain/source_exclusions.py` and
  `server/knowledge/store/source_exclusions.py`: a source's exclusion list, its op, its
  row and what the turn ops ask of it.
- `server/knowledge/app/source_access.py`: the permission check and the mirror legs.
- `server/knowledge/app/connection_routes.py`: the browser consent routes.
- `server/clients/gdrive.py`, `notion.py`, `linear.py`, `recording.py`: the stores.
- `server/clients/connected_oauth.py` (`OAuthClient`): fixed-provider consent, code
  exchange, refresh, account metadata and revocation requests. Calls share the caller's
  deadline, cap response bodies, refuse redirects and never retry. The caller consumes
  browser-bound state before exchange, authorizes the Loom owner/source and commits
  refresh generations; this HTTP helper neither supplies nor bypasses those checks.

## Tests

Each implementing pull request lists its own; these pin the model:

- Unit: items, links and the sources' ops:
  - The link parser on every link form and every unreadable one.
  - Item validation.
  - The query builder escaping every field.
  - A non-owner admin's `list` and `inspect` of a connected source showing `config`
    `{}`.
  - A connected source's items, and its document counts beyond those a checked leg
    lists to that admin when admitted, hidden from an admin who is not its owner; a
    non-owner admin's `check` of a connected source answering no item ids.
  - A failed read of the reader's canonical subject or emails giving the same marker
    whether or not a candidate exists.
  - A mirrored source's probe (`check`, and the `add`, `update` and `rotate` probes,
    by a non-owner admin and a crawl registrant), status, `remove` answer and a
    namespace erasure's receipt carrying no count, title, file id or address of what
    the mirror holds.
  - A crawl `update` probe by any caller answering the same code whether or not the
    file exists.
  - A crawl's status carrying no `item <n>` code.
  - A non-owner admin's `remove` of mirrored sources of 10 and 10,000 documents
    leaving the same request-side figures.
  - `add` of a removed mirrored source's name answering as for a fresh name.
  - A mirrored `add` during an open namespace erasure refused with `ERASURE_RUNNING`.
  - The mixed-version refusal, and N-1's `check`, `rotate`, `remove` and sync turn
    over a row N wrote with `kind` empty.
  - A crawl `update` by an `admin` with an org-wide role who is not the registrant,
    adding a `file` or `filter` item, accepted whether or not any crawled person can
    read it.
- Unit: a Slack source (`tests/unit/test_slack_client.py`,
  `tests/unit/test_knowledge_source_slack.py`):
  - The scope rule, the token forms, the fixed host and the refused redirect, pacing
    and the shared hold-back after a `Retry-After`.
  - `add` refusing before any Slack request without the attestation, below the gate
    migration and for an option of another kind; every unreadable channel named.
  - An update adding a channel probing it and answering the notice without the
    attestation, writing nothing, and one naming only held channels with a switch
    writing nothing either; a channel removed as `list` answers it; `repo` on add and
    update; a lost config written back.
  - The turn's status table, its `next_due_at`, and the workspace check after an older
    build's rewrite of the row.
  - MCP refusing `members_notified: true` before the handler
    (`tests/unit/test_hidden_op_says_why.py`).
- Unit: the mirror and its gate:
  - The `acl-` gate in `check_authorized` and `CachedGate`, with auth on and off, and
    for a platform admin on a read op.
  - `namespace.register` and `namespace.restore` refusing the form.
  - `erasure.request` and `erasure.export` refusing an `acl-` scope with auth on and
    off.
  - `row_reach` and `audit.list` refusing an `acl-` name with auth off.
  - `row_reach`, `row_in_scope` and `namespace_for_id` opening nothing of a mirror
    with auth off.
  - `erasure.list` and `erasure.status` treating an `acl-`-scoped saga as not found
    for an org admin.
  - `erasure.status` and `erasure.list` by a viewer, and a saga that fails on mirror
    residue, showing no mirror count.
  - `resolve_org_scope` with auth off, `every_namespace_scope`,
    `rollup_member_namespaces`, `sql_v1_agent_events` under a `*` grant and the
    analytics export leaving out every `acl-` name.
  - The insights agents and cost reads leaving `acl-` names out.
  - `audit.list` after a connected `add`, by an admin who is not the owner, showing no
    item id other than its keyed hash.
  - `erasure.export` and a `user_id` erasure's census naming no `acl-` row.
  - No row carrying a reader's `user_id` under an `acl-` name after an admitted
    reader's `get`, `search` and `ask`.
  - An erased namespace's name registered again with a new mirror.
  - N reporting a below-schema heartbeat while a mirror holds rows.
- Unit: the list and who may read:
  - The access rule of each kind, mode and `access` under both switches, a worker row
    and an `access` this build does not write stating no rule, and no rule naming a
    reader the access check refuses (`tests/unit/test_source_access_rule.py`).
  - A reader who is not a connected source's owner getting the rule without
    `later_matches`, and two sources that differ only in hidden fields answering that
    reader one rule.
  - The access check on fresh and stale listings, `unread`, group, stale group,
    domain, link-only, anyone and unknown permissions, and for a delegated token, a
    bot and an end-user token.
  - An email-shaped subject with no verified directory email, and an inheriting
    service account, seeing no `emails` document.
  - A group matched only through the owning source's members row.
  - A connected source's unreadable-list entry admitting the owner through the list's
    `owner` entry, never an email or the connection's store email.
  - A crawl `file` item of a link-only file admitting no crawled person.
  - A verified email at a domain without the identity provider's domain claim refused
    a `domains` document.
  - A crawled person who opened a link-only file only through its link not admitted.
  - A deactivated team member admitted by no `linear` list.
  - Against an `emails` document: a person's own session token and a
    `reads_as_creator` agent token admitted, a Settings-made service-account token
    (with `creator`), a delegated child of a `reads_as_creator` token other than the
    assistant's answer token, and a request on behalf of another person not.
  - A permission the store marks deleted, whose address now belongs to another
    verified user, admitting nobody.
  - An answer token delegated from the listed person's session token admitted, an
    answer token delegated from a `reads_as_creator` token admitted as its creator,
    and a token delegated from an answer token refused.
  - An assistant answer token delegated from a Settings-made service-account token
    refused an `emails` document.
  - A token with consumer `loom-assistant` and an `assistant-answer-` id but no
    reads-as claim reading as nobody.
  - A caller of `assistant.ask`, `loom_assistant_ask` or the chat route that does not
    declare the flag getting no mirrored text; an `assistant.ask` and a chat-route
    answer on a namespace with an active mirrored source and no admitted item
    answering `mirrored: true`, the chat route in its stream's first event and,
    unstreamed, in its response's first field; a plugin session flagged once its
    `loom_assistant_ask` answer carries the flag; a marked `assistant.ask` and
    chat-route row folded and masked like a marked tool-call row.
  - A `knowledge.search`, `context.pack` and `memory.ask` on a namespace with an
    active mirrored source and no admitted item answering `mirrored: true` as the
    first field; the same reads after the last mirrored source is removed, and while
    the only one listed is inactive (its owner gone, its cleanup pending), answering
    no flag and running no mirror leg.
  - A marked `memory.ask` whose candidates are all hidden making the same model and
    embedding calls as one with no candidates.
  - A caller admitted to nothing seeing the same `cost.budget_status` change over 10
    and over 10,000 hidden matching documents.
  - A file another mirrored source holds, added by a second source, written as that
    source's own copy with its own list, so the adder sees what they would with no
    other source.
  - A hidden mirrored chunk holding the query term leaving an admitted hit's
    `lexical_score` and rank unchanged.
  - A namespace whose documents are all mirrored ranking by both legs.
- Unit: the check fails closed:
  - A leg that cannot read the listing row or the owning source's registry row showing
    no mirrored document, its `degraded` naming `knowledge: mirror_unread`, and one
    that cannot read the lists, the members rows or the heads dropping mirrored
    results without the marker.
  - The same `degraded` marker for a query that matches a hidden document and one that
    matches nothing while a mirror read fails.
  - A failed list, members or heads read with one hidden candidate answering exactly
    as a query with no candidate: no marker.
  - A leg on a lagging replica that sees a fresh listing row and an older list
    admitting nobody.
  - A document missing from a complete listing admitting nobody once its listing row
    lands.
  - A stopped source's documents admitting nobody before their retirement.
- Unit: every complete listing reads the lists again:
  - A turn that finds a narrowed list rewriting the row without rebuilding a chunk,
    and one that finds the same list writing nothing.
  - A listing row landing only after its changed lists.
  - A fetch the pass bound deferred writing no list older than the listing row that
    lands after it.
  - After a person's erasure, no source's next turn writing a list or members row that
    names them.
  - A namespace source's per-pass progress unchanged by a mirror's size.
  - A large removal leaving another mirrored source's content fetches unchanged.
  - A mirror's originals surviving a blob sweep and its chunks re-embedded after a
    model change.
- Unit: the rule and its exceptions:
  - Two readers of one namespace, one admitted to a mirrored document, through the
    repository-docs listing cache and `memory.ask`'s precedent fast path: the other
    gets none of it.
  - A request a mirror leg answered keeping no argument or result-side field the leg
    shaped in its `agent_events` row.
  - A marked request's trace and exposure rows unchanged by a hidden mirrored hit.
  - A marked request, and a call made inside one, recording no knowledge-gap miss.
  - A follow-up query a mirror leg shaped leaving the embedding cache untouched.
  - A generation over a mirrored chunk capturing no text.
  - The sync's audit rows, status, pass notes and log lines naming no mirrored file id
    or address.
  - No reader but a platform admin reading the work figures on a marked row.
  - A viewer's cost or insights read showing no per-request token spend of another
    person's marked request.
  - A viewer's `cost.summary` grouped by `user_id` and `operation` showing no single
    marked request's tokens.
  - `cost.budget_status` and `cost.summary` by a viewer reading the same before and
    after a mirrored sync pass.
  - A namespace-scoped SQL user reading `sql_v1_agent_events` and
    `sql_v1_usage_daily`, and the analytics export's `usage` rows, after another
    person's marked request, finding its spend and work only as the fold and the mask
    allow.
  - A mirrored source's document counts shown to nobody but a platform admin.
  - A connected source's listing state answered to its owner in standing and to no
    other reader, `unknown` and never `fresh` from a plan that was unread or failed,
    and read with no statement beyond the plan's.
  - A connected source's owner named to that owner and to the administrators of its
    namespace, and to no other reader, and the listing state of a source no person
    owns answered to those administrators alone: neither to an administrator with
    sign-in off, on a request that cannot be marked, or under a grant that cannot be
    verified.
  - `knowledge.reads` after an admitted reader's `knowledge.get` of a mirrored address
    not naming it, nor a namespace document's address read in the same marked
    request.
  - The dashboard's `knowledge.get` and the assistant's `memory.ask` of an admitted
    mirrored document answered with `mirrored: true`.
  - A later turn of a session that saw `mirrored: true` not captured, and a client
    that does not declare the flag answered nothing by a mirror leg.
  - A capture hook recording no turn whose answer carries `mirrored: true`.
  - A plugin session over a collection with an active mirrored source and no admitted
    hit flagged all the same, its next turn not captured.
  - `loom` CLI output holding an admitted mirrored item, and a subagent's mirror read,
    not captured into the parent session.
  - A `loom` CLI run through a shell and a prompt-recall injection carrying
    `mirrored: true` stopping every hook of the session.
  - The CLI's `ingest-transcript` sending no declaration, at a terminal too, and refused
    with nothing stored.
  - A dashboard view of an answer carrying `mirrored: true`, with or without an
    admitted item, sending no `ui.vitals`.
  - A forked or resumed session not captured after its parent saw the flag.
  - One test over every op the registry classifies as session content, each refusing a
    client that does not declare the flag from the first time
    `LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED` is set until it is off again and the
    mirror-erase command has run, in every org, with the switch on and off; and a test
    that collects every op the shipped hooks, their shared library and the CLI send
    without the agent choosing the content and asserts each is classed as session
    content.
  - A session with clients holding tokens for two orgs, one reading a mirror,
    capturing nothing into the other.
  - The session-content refusal holding once the switch was set with no mirror yet,
    when the deployment row cannot be read and on a replica whose view lags it, and
    lifting only once the switch is off and the mirror-erase command has deleted the
    row.
  - A mirror-erase run with the switch still on refused, a restore that loses the
    deployment row, and a mirrored `add` after either, with the refusal still holding.
  - A viewer's `insights.query` over `analysis_agent_events` after another person's marked
    request finding its tokens, cost, `model` and outcome fields only as the mask
    allows, the caller's own rows included.
  - A caller admitted to nothing seeing no work figure on its own marked row over a
    mirror of 10 and of 10,000 hidden documents.
  - A checked leg's every answer field unchanged by a hidden mirrored document.
  - The mirror-erase command cut short after deleting mirrors but before the latch
    row, with the refusal still holding.
  - An assistant memory citation from a marked `memory.ask` returned `unchecked`.
  - A viewer's `cost.budget_status` read before and after another person's marked
    request differing only by that request's folded spend, as exception 2 accepts.
  - The folded per-namespace-day row's `errors` count unchanged by a marked request
    that fails in the model call.
  - The session-content refusal of a hook-sent `context.pack` from a client that does
    not declare the flag.
  - An admitted mirrored item in `context.pack` writing no recall credit or exposure
    row.
  - A later `ingest-transcript` of a session flagged only by inheritance refused from
    an unflagged shell.
  - A session started from a flagged session's process (`claude -p` through its shell)
    flagged through the inherited marker, and a hook's `code.search` and
    `context.pack` sending nothing after the flag.
  - The owner's `reads_as_creator` token admitted to the owner-only list of a
    connected source; an on-behalf request for the owner and a token minted for the
    owner's subject without `sid` refused.
  - A `claude -p` child that read a mirror flagging its parent session, whose hooks
    then send nothing.
  - A namespace copy winning a dedupe carrying only its own chunks and scores; a
    reader only the namespace copy admits keeping it; a reader whose query matches
    only the mirror copy's revision getting that hit with `mirrored: true`.
  - A restore that drops a `loom.knowledge_mirrors` row while `acl-` rows stay in the
    documents, chunks, heads and bucket, then `loom knowledge mirror erase --all`
    deleting every one of them before the latch.
  - A non-owner admin's `sync_now` on a mirrored source with a refused item answering
    as on a clean source.
- Integration: `tests/integration/test_document_source_leakage.py`, beside
  `test_cross_principal_leakage.py`: for every leg with the check and every id-addressed
  op, a reader the list leaves out sees no mirrored document, its title, its address,
  its count or its existence, through the legs, `knowledge.reads`, `audit.list`, the
  org-wide rollups or a source's status (an admin who is not the owner included), under
  both storage authorities; a reader the list names sees it; a reader removed from the
  store's list stops seeing it after the next listing of every source that holds a copy;
  one mirrored source's retirement leaving another source's copy of the same address
  readable; a `shared` mirrored source's status, read by a viewer no list names, showing
  no per-file code.
- Integration: a `connected` source is mirrored wherever it writes; a SCIM deactivation
  and a disconnect stop the person's sources and retire their mirrored documents;
  `namespace.delete` and `collection.delete` retire the namespace's sources and clear
  their credentials.
- Unit and integration: `tests/unit/test_assigned_source.py`,
  `tests/unit/test_source_worker_ops.py`, `tests/integration/test_source_worker_turn_ch.py`
  and `tests/integration/test_cross_principal_leakage.py`: a subject that is no agent's
  is assigned a source only outside agents' namespaces and an agent's subject only in
  its own; a service account claims its sources in two namespaces with one registry
  read and one state read, and never another subject's; it is offered no source in a
  namespace its token cannot write, takes no lease there and is offered its next due
  source; a person named as worker subject claims nothing; a reader of the shared
  namespace finds the copy, and a principal of another namespace or org sees neither
  the source nor the copy.
- Unit: `tests/unit/test_source_uri_prefix.py`: an assigned source's `uri_prefix` is the
  start of every address `put` writes for it and selects no other source's copy; any
  other source answers `""`; the address example of the knowledge page is the address
  `put` writes for that source and document id.
- Integration: `tests/integration/test_document_worker_load.py`: 200 assigned sources of
  one org import, expire together, are retired by the queue and import again with no
  request refused by an org bucket; an org whose write bucket is empty does not refuse
  another org's sources; the statements of an upload that read `loom.documents` alone
  read at most its source's copies plus 1,000 rows beside 2,000 documents of another
  writer.
- Unit: `tests/unit/test_sync_write_hints.py`: a worker's `put` and the sync's own write
  run neither duplicate hint, and a caller's `knowledge.upsert` runs both.
- Unit: `tests/unit/test_source_worker_put_fields.py`: a `put`'s tags are stored after
  the copy's own three; a tag with a reserved prefix, a 33rd tag and a tag over 64
  characters are refused and write nothing; a source date outside 1970 to 2100 is left
  out and the copy is written; eight uploads of one document sent at once leave one
  live version whose tags are one upload's.
- Unit and integration: `tests/unit/test_source_worker_put_same_text.py` and
  `tests/integration/test_source_worker_turn_ch.py`: a new revision of a copy's title,
  text and tags writes one document row that names the upload's revision and link and
  keeps the copy's source date, with no embedding call and no chunk row; the next page
  of stored copies lists the copy as searchable at that revision; a changed text, title
  or tag, and a copy with no live chunks, are written whole; a turn that ended before
  the row is written writes nothing; eight uploads of one unchanged document sent at
  once under two revisions leave one live row over one chunk set.
- Unit and integration: `tests/unit/test_source_exclusions.py` and
  `tests/integration/test_source_exclusions.py`: an excluded document's copy is retired
  and its upload answers `unchanged` and writes nothing; a claim retires a held copy of
  a listed document; an exclude before, after and during an upload leaves no copy; a
  removed entry requests a full turn; an address that is no copy of the source, and a
  list past either bound, are refused and write nothing; a row that does not decode
  blocks the source and never reads as empty; removing the source, or retiring it with
  its namespace, removes its list; a `remove` made while a turn that a request started
  runs leaves that turn full and starts a full turn of its own; a caller without the
  writer role is refused by the namespace gate whether or not the source exists; a
  claimed turn names the upstream ids of the list as it is at that claim; a turn of a
  source the sync worker reads itself writes no document at a listed address and still
  retires a copy there.
- Unit: `tests/unit/test_knowledge_source_sync.py`: a sync worker's turn under a list
  that does not decode stores nothing, fetches nothing and keeps its stamp, and the turn
  after the list is written again stores the document.
- Worker: `source_worker/tests/test_sync_exclusions.py`: an excluded id is not fetched,
  uploaded or counted and takes none of the turn's uploads; it is never reported `gone`
  or `absent`; a claim answered without the field skips nothing; a second turn reads
  its own claim's list.
- Unit: `tests/unit/test_absent_share_guard.py`: a source of 1,000 copies whose listing
  loses 500 retires none and stays `ok`, with its uploads and its `gone` observations
  applied; a loss at the share is retired and one above it is held; a source of 19
  copies is not held; an engine that declares no total retires at most the share; an
  acceptance replaces a waiting request, asks for a full turn, is refused to anyone but
  the subject that assigned the source and a platform admin, and holds for one turn,
  whether that turn completes or fails; a listing that recovers clears the held count;
  the setting at 1 holds nothing.
- Integration: `tests/integration/test_service_worker_turn.py`: a source of 100 pages
  whose listing loses 50 keeps its 100 copies through two full turns, stores an edited
  page meanwhile, and retires the 50 in the turn after its registrant accepts.
- Worker: `source_worker/tests/test_sync_engine.py`: the commits that report absent
  documents declare the whole number the listing no longer names, and a turn told its
  retirement is held sends no further `absent` observation.

## Related

- [Knowledge: document sources](../features/knowledge.md#document-sources)
- [Document extraction](document-extraction.md)
- [Security](security.md)
- [Sharing knowledge](sharing.md)
- [Identities and namespaces](../concepts/identities-and-namespaces.md)
- [Rolling upgrades](rolling-upgrades.md)
