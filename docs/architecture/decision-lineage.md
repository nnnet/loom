# Decision lineage

The decision extractor mines decisions from knowledge documents
([extract decisions from a document](../features/tasks-and-decisions.md#extract-decisions-from-a-document),
[mining decisions](../features/knowledge.md#mining-decisions)) and from merged pull
request descriptions
([decisions in pull requests](../features/tasks-and-decisions.md#decisions-in-pull-requests)). Each decision it records
is a memory row; its lineage edge records the document the row was mined from, the
section, the quotes the model cited and what happened to the row since. This page
explains the edges, who writes them, how the extractor and the lineage worker read them,
when a decision stands behind a person rather than its document, how a decision whose
document is gone reads, how an erasure reaches the quotes, and how a decision's version
and digests are read.

| Term               | Meaning                                                                                                                                                                              |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Extractor decision | A `loom.memory` row with `memory_type = 'decision'`, agent `loom-decisions`, user and session `-`, whose `source_resource_id` is `knowledge:<doc_namespace>/<source_uri>#<section>`. |
| Lineage edge       | One row of `loom.decision_sources`: the decision `(namespace, memory_key)` was mined from the document `(doc_namespace, source_uri)`. Only extractor decisions have edges.           |
| Incarnation        | A decision key outlives its `memory_id`: a write over a tombstoned head draws a new one. Each edge carries the `memory_id` it was written for.                                       |
| Own edge           | An edge whose `memory_id` is the key's current row's.                                                                                                                                |
| Earlier edge       | An edge whose `memory_id` names an earlier incarnation of the key: the record that that incarnation was mined from that document.                                                    |
| Gone document      | A document whose head is deleted, or that has no head at all, read where its last write is (Postgres under the Postgres memory authority).                                           |

## The table

`loom.decision_sources` is a `ReplacingMergeTree(version)` keyed like `loom.memory`:
`(org, namespace, agent, user_id, session_id, memory_key, doc_namespace, source_uri)`, so
one key has one edge per document it was mined from. Besides the key, an edge holds the
row's `memory_id`, the cited `section` and `doc_revision` (0 when unknown), the
document's `origin`, `item_type` and `item_time` read from its metadata, the source's
name from its `source:<name>` tag, the uploader of the cited revision (`doc_user_id`, ''
when unknown), up to six verified quotes (`quotes`, JSON, outcome quote first, each at
most 600 characters), the support check's flags, and the edge's `state`, `cause`,
`kept_by`, `pass_id` and `judged_version`. Bloom filters on `source_uri` and `memory_id`
serve "the decisions of a document" and "the edge of a row".

| State     | Meaning                                                                                                                 |
| --------- | ----------------------------------------------------------------------------------------------------------------------- |
| `live`    | The decision is served, or standing and judged later; its document was live when the edge was written.                  |
| `kept`    | The document is gone and the row stays, frozen (below); `kept_by` says why. The decision reads "source gone".           |
| `retired` | The row was tombstoned with no content refusal; `cause` says why.                                                       |
| `deleted` | The row was purged. The edge holds no quote, flag, section, address or uploader: `source_uri` and `doc_user_id` are ''. |
| `refused` | The decision's content was refused. No extractor write, drop or backfill touches it.                                    |

The extractor writes `live` edges; the lineage worker's backfill writes `live` and
`kept`, its cascade (below) `retired`, `kept` and `live`; the decision purge writes
`deleted`. No writer sets `refused` yet; the store's `set_edge_state` writes every state,
and every reader above handles them.

## Writers and the version rule

Every rewrite of a stored edge lands only over the version its writer read, at that
version plus one: `set_edge_state` and `rewrite_edges` insert the new head from the stored
row with a condition on the version, read the answer back and report a head that moved
since. `drop_edges` deletes an edge only up to the version it read, by its full key and
with no state predicate, so a version written since (an erasure stamp) stays and an
older `kept` version cannot surface under `FINAL`. No writer rewrites an edge from its own
copy. Every list parameter is sliced to one form field (`ch_params.chunks`), so a few
hundred long addresses never exceed a field.

- **The extractor** (`server/memory/app/decision_extract.py`) reads its own rows on a
  document through their edges (`edges_of_documents`), pairing an edge with the key's row
  only when the edge names the row's `memory_id`. Before that read it gives each of its
  rows in the namespace it writes that cites the document with no own edge there the edge
  the lineage worker would (`decision_cascade.backfill_cited`), so a row an older build
  mined, or one revised from this document while its edge write failed, is revised or
  retired as its own. That read takes the namespace's extractor rows citing the document
  and anti-joins them with the edges at the document's address alone, which the
  `source_uri` bloom filter serves. A dry run writes no edge: it stops with an error when
  the backfill would write one. A row whose address holds an earlier incarnation's
  `refused` or erasure-stamped edge gets none, and the run reads it as another writer's.
  In the other namespace where an earlier run may have written the document's rows, the
  run writes no edge: it refuses when a row there cites the document through its own edge
  or would get one from the backfill, so a dry run and `--apply` give one answer. After
  its writes it records each row it wrote, revised or found unchanged
  (`decision_lineage.fresh_edge` for each, then one `decision_lineage.record_mined` over
  the pairs: one read of the rows' edges, one insert of the new edges, and one rewrite
  with its read-back per slice of the stored edges that changed): a new edge, or a rewrite
  of the key's edge at this document's address when that edge names another row, is
  retired while the row is served, or is live with other quotes, section, revision or
  source. The sync worker's `may_write` is asked before that write only when there is an
  edge to write, so a run with none is not stopped by it. A row's own `kept` edge stays,
  and so does its `retired` edge while the row is not served; a `refused` edge or one an
  erasure stamped is never rewritten; an edge at another address is never touched. When it
  deletes its own row it drops the row's `live` edge, unless an erasure stamped it
  (`drop_edges` keeps the stamp). A failed edge step lists its keys in the run's
  `edges_unwritten`, as edges that may not be written: the row stays written, and the next
  run or the lineage worker writes a missing edge. A rewrite that found the stored edge
  changed since the run read it (an erasure stamp, or another writer's rewrite) lists its
  key in `edges_moved`: the edge stays as stored, since nothing rewrites a stamped edge and
  the lineage worker never rewrites a row's own edge, so only another run on the document
  updates it. Neither is a refusal, so the sync does not mine the document again for it.
- **The lineage worker** (`decision_cascade`, below) writes the edge of each standing
  extractor row that has none of its own.

An earlier edge is kept, never dropped: the key's versions keep that incarnation's text
(`memory.history`), and an erasure of its document reaches that text through the edge.
The extractor's check for rows in another namespace (`_rows_elsewhere`) counts a live
row there that carries its own edge on the document, or that has no edge yet and would
get one from the backfill; an edge alone, or an earlier one, is no row.

## The frozen rule

A decision whose row a person or a process stands behind is frozen: the extractor does
not revise it from its document, and a removal of its document keeps it. The first match
names the reason (`lineage.frozen_reason`):

| Order | `kept_by`  | True when                                                                                                                                                |
| ----- | ---------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1     | `pinned`   | The row is pinned.                                                                                                                                       |
| 2     | `attested` | `memory.verify` attests the row's current content.                                                                                                       |
| 3     | `edited`   | The first version holding the row's current content was written by an actor other than the extractor's (`EXTRACTOR_ACTORS`).                             |
| 4     | `outcome`  | `decision.outcome` recorded an outcome (`decision:outcome-known`).                                                                                       |
| 5     | `restored` | The row's own edge is `kept` with `kept_by = restored` while one of its own documents is gone: a person restored the row after its document was removed. |

The author comes from `loom.memory_versions` (`decision_sources.content_authors`, the
actor of the first version holding the head's `content_sha256`). `EXTRACTOR_ACTORS` is
the sync worker's actor, the `loom decisions` commands' (`process:cli:decisions`),
read-back's (`worker:code-pr-decisions`) and '' (a row written before actors were
recorded): a new extractor caller under another actor must be added, or its rows read as
edited. An author that could not be read is never guessed: the extractor keeps the row
as it is, and the lineage worker writes no edge for it that pass. An earlier edge never
freezes a row: a person restored that incarnation, not this one. A restore freezes the
row only while one of its own documents is gone: once every one is live again the row
answers to them, so the cascade releases its edges, or purges it when the privacy mark
reaches it (R9).

The extractor reports a frozen row the document contradicts: it tags it
`source-changed`, counts it `flagged_pinned` and prints the body a maintainer may record,
with a note that names the reason. It reads a recorded outcome from the decision's
record rather than the tag, right after pinned and attested: recording an outcome
rewrites the row's text, so the rule reads its writer as an edit, and a re-record from
the document would drop the outcome. Such a row is kept by its record and has its own
report line ("its outcome is recorded; re-recording would lose it").

## Backfill

The `decision_cascade` worker (every 300 seconds) gives each standing extractor row that
has no own edge one: a row an older build mined, or one written while its edge write
failed. A pass visits the namespaces that hold edges and those a discovery read found
holding extractor rows (the discovery runs every six hours, 30 minutes after a failed
one), in key order from the cursor the worker supervisor stores. A namespace is
backfilled only when its write mark moved, its last run stopped at its row bound, or six
hours went by, so a quiet namespace costs no statement; no namespace starts past 80% of
the pass deadline. One namespace's turn runs under its lease
(`decision_cascade:<org>:<namespace>`) and reads at most 2,000 rows, in batches of 500
keys that hold no own edge (`unbacked_keys`), resuming after the last key it read.

For each row it parses the citation and reads the document's head:

- a citation that names no document gets no edge, with one warning per pass for the key;
- a live document, or a row that is not `active`, `conflicted` or `proposed`: a `live`
  edge with no quotes and `doc_revision` 0;
- a gone document and an `active`, `conflicted` or `proposed` row: the frozen rule
  decides: `kept` with `cause = unknown` and the reason, or `live` when nothing freezes
  the row;
- the key's earlier edge at the same address is rewritten over the version read; a
  `refused` edge or one an erasure stamped stays.

A new edge is written at the time the backfill read that the key had none, so an edge the
extractor writes for the row in the meantime, with its quotes, outranks it under `FINAL`.

The backfill writes edges only, never a memory row. Its status row counts `backfilled`
and `namespaces`.

## Pull request descriptions

Read-back runs the extractor over a merged pull request's title and description
(`pr_decision_extract.extract_pr`, `loom decisions extract-pr`). The source is not a
knowledge document, so `extract_document` loads a document into an `ExtractSource` and
`extract_pr` builds one for the PR, and one `extract_source` reads either.

- **Citation and edge.** A row cites `pr:<host>/<owner>/<name>#<n>`
  (`lineage.pr_citation`, parsed back by `parse_pr_citation`), which is also the edge's
  `source_uri`, with `doc_namespace` the repository's trunk code namespace where the rows
  go. The edge reads origin `document` and item type `pr_description`, so every read that
  serves `origin` keeps its closed list. Its `section` is '', `doc_revision` 0,
  `doc_user_id` `-` and `item_time` the merge time. Its quotes have no character range
  and no turn: the description is read stripped of its Loom block, comments, checkbox
  lines and CI blocks, which is no stored text a range could count in.
- **Own-edge backfill.** The lineage worker and the document backfill read `knowledge:`
  citations only, so before its read a PR's run gives each trunk extractor row whose
  citation is exactly this PR's and that has no edge at it (`unbacked_keys(exact=True)`)
  the `live` edge with no quotes (`_backfill_pr`); its own edge step then rewrites that
  edge with the quotes. A dry run stops with an error when such an edge is owed, and a
  failure of the backfill stops the run before any model call, as a failed read of the
  extractor's rows does. A row whose address holds a `refused` edge gets none.
- **Held candidates.** The support check reads, beside the extractor's stored rows, the
  lines of the PR's unedited Loom block (`block:<i>`), the statements of the team
  decisions the PR's linked runs recorded in the trunk (`run:<i>`, at most 5 runs and 50
  decisions), and the decisions a person deleted (`deleted:<i>`). A candidate it names as
  the same as one of them writes nothing and reports `already_in_block`,
  `already_recorded` or `deleted_by_person`. Those ids never enter the verdicts on stored
  rows, so the retire step never judges them.
- **Deleted by a person.** A tombstone carries the deleted row's own actor, so the
  edge and the trace tell who deleted the row: the extractor's own retire drops the
  row's edge, the cascade turns it `retired` or stamps its tombstone
  `decision_cascade:`, and the decision purge blanks its address. A key whose newest
  version (`decision_sources.last_versions`) is a tombstone of the row its `live` edge at
  the source names, under any other trace (`lineage.deleted_by_principal`), and whose
  outcome quote the source still holds, is a decision a principal deleted
  (`memory.delete`, `memory.apply`, `memory.move`, a blacklist sweep). A candidate under
  that key, or one the support check matches to it, writes nothing. A row the cascade
  deleted is written again while the source states it. A pipeline that comes to
  tombstone extractor rows must drop or mark their edges, or its deletes read as a
  person's. Documents follow the same rule.
- **Never gone.** A merged PR's description stays where it is and no knowledge document
  backs a `pr:` address (`lineage.is_pr_address`). The cascade's candidate statement
  reads such an edge live, as does its batch, so a row with a PR edge is never retired
  for a removed document, and R4 leaves the PR edge when another hand tombstoned the row,
  so read-back still tells that delete. `removal_effects` counts a row that also has a
  PR edge as live elsewhere, with no head read.

## Source gone

A decision whose own edge is `kept` reads as standing while its source is gone:

- `use_guidance` answers `freshness.source: missing` for it (one read of the kept edges
  by memory id; a failed read leaves the other states and records the degradation
  `use_guidance: lineage_unread`), so its guidance asks to recheck the source;
- the curator's stale list and the worklist's `evidence_changed` kind list it with
  `source_gone` ([a cited document](curator.md#a-cited-document)), read from the
  namespace's kept edges of served rows.

The extractor leaves a row's own kept edge, and the backfill skips a row that has one;
the cascade turns it back to `live` once a document it cites is live again.

## The cascade

A mined decision answers for its document: once the document leaves every read, the
decisions mined from it alone go too, and a document restored within 14 days brings
them back. This is the extractor contracting its own rows (the belief-revision lens:
Contract), so the cascade touches only extractor decisions, and never a row a person
stood behind. It runs in the `decision_cascade` worker after the backfill, as a sweep
over the edges rather than a hook in each removal path: a document leaves through
`knowledge.delete`, `bulk_delete`, `move`, a sync's retirement, a source's removal, a
TTL, an N-1 replica's delete or a privacy removal, and one reader of the edges sees all
of them, whichever build or authority wrote the tombstone.

### Candidates

One statement per namespace (`decision_sources.candidates`) selects the keys with work,
at most 2,001 so a cut page is seen, fresh keys first (an own `live` edge whose document
is gone) and the rest in an order that changes every five minutes, so a cut never
starves the same keys. It joins the namespace's edges that are not `deleted` to the
documents they cite, the key's head and the privacy records of the cited addresses (a
PR's address has no document and reads live), and selects a key when:

- an own `live` edge cites a gone document;
- a privacy removal reaches the key: an own `refused`, `retired` or `kept` edge, a `live`
  edge of a standing row that is not served, or an earlier edge in any state;
- an edge carries a privacy cause it has not acted on (the mark, below);
- a `kept` edge's document is live again, or the row changed since it was judged;
- an own `retired` edge's row is standing again, or its document is live again within
  14 days while the row is tombstoned.

Each arm selects only keys with work, and acting removes the key from every arm, so in
steady state the statement selects nothing: a key the cascade judged (`judge`, below)
records the head version on its edges and is selected again only once the row moves.

### Deciding

`lineage.decide` is pure (`server/memory/domain/lineage.py`): it takes the head, the
frozen reason (the frozen rule above), and each edge with whether its document is live
and the cause of a gone one, and answers one verdict: `retire`, `delete`, `keep`,
`revive`, `release`, `judge`, `drop` or `none`. Its rules, first match:

| Rule     | When                                                                                                 | Verdict                                                                     |
| -------- | ---------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| R0       | An own edge is `refused`, or the row is marked wrong (`rejected`).                                   | `delete` under a privacy removal, else `judge`                              |
| R1, R2   | No row is left.                                                                                      | `delete` under a privacy removal, else `drop`                               |
| R2p      | The row is tombstoned and the mark reaches it.                                                       | `delete`                                                                    |
| R3       | The cascade tombstoned it, every own document is live again, an own edge was retired within 14 days. | `revive`; `none` while another writer holds the key (R3r)                   |
| R3p      | The row is tombstoned and every own document was removed, one for privacy.                           | `delete`                                                                    |
| R4       | Another hand tombstoned it.                                                                          | `drop` (own `live` edges only; a PR edge stays)                             |
| R5       | The cascade's tombstone is in, every own document is gone and an own edge is still `live`.           | `retire` with no memory write                                               |
| R6p, R6  | A standing row that is not served (superseded, duplicate).                                           | `delete` under privacy; `release` once its documents are back; else `judge` |
| R7       | Served, every own document gone, an own edge `retired`: a person restored the row.                   | `keep` (`restored`)                                                         |
| R8       | Served and frozen, every own document gone or the mark reaches it.                                   | `keep` with the frozen reason                                               |
| R9       | Served, not frozen, every own document gone with one removed for privacy, or the mark reaches it.    | `delete`                                                                    |
| R10      | Served, every own document gone.                                                                     | `retire`                                                                    |
| R11      | Served, every own document live, an own edge `kept` or `retired`.                                    | `release`                                                                   |
| R12, R13 | Otherwise.                                                                                           | `none`                                                                      |

A decision that still has one live own document stays. Only own edges decide the
document set: an earlier incarnation's edge is a record, and counts only through the
mark (`M`): a privacy cause on it, or a privacy removal of its document, purges the key
whatever its row cites now, since the row's words may repeat the removed text. A row
written by an agent other than the extractor under the same key (`other_writer`) is
never revived over.

### Causes

Each gone edge gets one cause (`decision_causes.py`), first match: the edge's own privacy
cause; a privacy removal record of the gone head's `doc_id` (any document's when no row
is left); a restorable removal record of that `doc_id` (`source_retired`,
`store_retired`); the address's newest delete or move audit row within 60 seconds of the
tombstone (`moved`, or `store_retired` for the sync's own delete); any other tombstone
(`deleted`); no row: `ttl` where documents expire, else `unknown`. A `deferred` privacy
record is never a privacy cause: a held document stays restorable, and its decisions
retire like any deleted document's. `copy_expired` and `excluded` are causes only the
deleted list reads (`knowledge.list` `deleted_only`).

### Acting

- **Retire** tombstones the row with trace `decision_cascade:<cause>`, exactly over the
  head it read, with no content refusal: a restored or re-uploaded document is mined
  again. Own edges go `retired` with the version tombstoned as `judged_version`.
- **Keep** writes `kept` with the frozen reason each own edge whose document is gone or
  that carries its own privacy mark, and each earlier edge the mark names, with its own
  cause; under a privacy cause their quotes and check flags are emptied (section and
  address stay). An own edge whose document is live follows the document: a `kept` or
  `retired` one goes `live`, and a `live` one stays as it is. So a row kept only because
  an earlier edge's document was removed for privacy keeps the quotes of its own edges
  at live documents, and no arm selects the key again until the row moves; an own edge
  at a gone document takes that privacy cause and loses its quotes.
- **Revive** restores the row through `memory.restore` and turns its retired edges
  `live`. **Release** turns kept and retired own edges `live`. **Judge** records the
  head version on own edges. **Drop** deletes own `live` edges, each up to the version
  read; under R4 it leaves a PR edge
  ([pull request descriptions](#pull-request-descriptions)).
- **Delete** runs in two phases. Phase 1, in the same pass and never gated: every
  unmarked `live`, `retired` and `refused` edge of the key, own and earlier, is stamped
  with the privacy cause (state and `changed_at` kept), then a standing row is
  tombstoned with trace `decision_cascade:privacy:<cause>`, so the decision leaves every
  read at once and no person can restore it. Phase 2 calls `purge_decisions` with the
  vector copies left to the purge window, due 22 hours after the privacy record (or
  after the phase-1 tombstone for an erasure's mark). While `mutations_behind()` says a
  table holds two unfinished mutations, phase 2 waits for a later pass; the stamped
  cause keeps the key selected.

Every edge write passes the edges as read, versions included, and lands only over that
version; a short answer leaves the key for the next pass. Each action writes one audit
subject (`decision.cascade`) with the memory id, the action, `reason:
source_removed:<cause>` or `source_restored`, and the address's hash, never the address.
A worker pass writes it under the actor `worker:decision-cascade`; a restore made by a
request (`knowledge.restore`) writes it under the caller.

A revive goes through `memory.restore`, so a row whose text a person refused since (a
deletion's content refusal or a blacklist pattern) or redacted since stays tombstoned
with its edges `retired`, and is tried again only while the restore window lasts.

### Sweeping

A namespace is swept when its write mark moved, the newest version or row count of the
documents its edges cite moved (`document_fingerprints`, one read per org), its last
sweep left work, or six hours went by; otherwise it costs no statement. The fingerprint
moves on any document write, an upload or upsert included, and the write mark on any
memory write, so a namespace with ongoing writes runs the candidate statement every
pass. A sweep reads at most 2,000 keys in batches of 500. A cut page or a key left (a contended write, a
deferred or unconfirmed purge, an author not read) keeps the namespace behind, swept at
the next pass whatever its fingerprint; a cut page also marks the pass behind, so the
supervisor runs it again after `decision_cascade_behind_interval_seconds`.
`decision_cascade_enabled` (live) off stops the cascade at the next pass; the backfill
goes on.

### Restore

`knowledge.restore` of a document restores, after the document, every decision the
cascade retired from it alone within 14 days (`decision_lineage.restore_for_document`),
counted in namespaces the caller may read: `decisions_restored` counts them, and
`decisions_not_restored` says why the others stay (`expired`: retired more than 14 days
ago; `replaced`: a newer row or another writer's holds the key, or a person deleted,
blacklisted or redacted its text since). A restore that fails counts in neither, notes
the degradation `decisions_deferred`, and the worker revives the row within the window
(R3). An earlier incarnation's edge restores nothing, and a privacy-marked edge is
never restored. A decision restored on its own (`memory.restore`) while its document is
gone is kept with `kept_by = restored`.

`knowledge.inspect` `decisions_of` previews what removing up to 50 addresses would do:
per address, the served decisions mined from it alone that a removal would retire or
delete (`decisions_unfrozen`) and those it would keep (`decisions_frozen`). The
namespace report's `cascade` and `knowledge.source.inspect`'s `cascade` and `decisions`
count the cascade's edges by state.

### Metrics

`loom.decision.cascade` counts decisions acted on by action. `loom.decision.cascade.lag_s`
is the oldest of: a gone document a served decision still answers for, a namespace left
with work, a namespace no pass reached since its last visit. `loom.decision.purge.lag_s`
is the longest wait of a decision removed for privacy for its purge. M1, the served
extractor decisions with an own `live` edge whose every own document is gone, is
`decision_sources.orphans(org)` (namespace → count); it should read 0 once a pass ran.
Under Postgres `loom.documents` lags the heads by the delivery time: read it twice a
pass apart before trusting a count above 0.

## Erasure

Quotes are document text, so the erasure census counts the table:

- **Namespace** (`decision_sources.delete`): every edge of the namespace's decisions is
  deleted, then the edges of other namespaces' decisions that quote its documents are
  stamped. The census counts the namespace's edges and the other namespaces' edges that
  still hold text of its documents.
- **User** (`decision_sources.scrub`, before `documents.tombstone`): every edge quoting a
  document the user wrote is stamped with no uploader. The edges are found by
  `doc_user_id`, and through `loom.documents` (every version) while the documents exist,
  so an edge written before its uploader was known still counts.

A stamp rewrites the head as stored with no quote, flag or section and `cause =
'erasure'`, keeping its state and `changed_at`, at a version at least 1 second above every
version its round read, then deletes the older versions. Keys are chosen from every version, not
the `FINAL` head, so a head stamped over older text-bearing versions (a step stopped
between its insert and its delete, or a stale rewrite that landed under the stamp) is
chosen again. A key chosen by three rounds in a row fails the step, and the saga runs it
again. No extractor write or backfill rewrites an edge stamped `erasure`. The steps change
no decision row: a decision in another namespace mined from an erased document stays, as
[extract decisions from a document](../features/tasks-and-decisions.md#extract-decisions-from-a-document)
says of `--into repo`.

`loom erasure-re-verify --completed-since <time> --resume` repairs an erasure that a
build with no step for the table completed: it counts the edges the census would count
numbered before the saga's census and runs the same steps bounded to those versions. A
version is its writer's clock in nanoseconds, except a rewrite's, which is the version it
read plus one, so a rewrite made since the census of an edge first written before it
counts as before and is stamped or deleted, as the saga's own step would have done. Of an
edge whose head is numbered after the census, only the versions before the census are
deleted.

## Purge

A document removed for privacy (its retention ran out, its store deleted it, a rule or
a channel change excluded it, its author opted out, an erasure reached it) leaves every
read at once and loses every version and copy within 24 hours, under both storage
authorities. A document a legal hold covers is not removed: its record is `deferred` and
the document stays, restorable, until the hold's release decides.

### Removal records

`loom.document_removals` holds one record per address and removal: the address and the
sha256 of it, the document's `doc_id`, the kind (`privacy` or `restorable`), the cause,
the state, the source's name, the item's type and time, the numbers of the holds that
deferred it, and the change, rule and pass that wrote it. No title and no text. A record
moves `candidate` to `removed` to `purged`, `candidate` to `cancelled`, and from an open
state or `removed` to `deferred` while a hold covers its document; `set_state` refuses
any other move before it writes, and writes only a record still stored in the state it
was read in, so a cancellation that read a candidate never undoes a removal written over
it since. `changed_at` is when the record entered its state: a retried removal keeps it.
One open record (`candidate` or `deferred`) exists per address and cause, and a removal
writes over it, or over its own `removed` record of the same document when it is retried.
Only a privacy record in state `removed` or `purged` makes a privacy removal
(`removals.privacy_removal`): a `deferred` one never does.

`document_removals.privacy_remove` writes the records first, then a tombstone for each
live document through the document funnel (`knowledge.bulk_delete`'s path, review route
`internal:privacy-removal`, which no review policy refuses), so a removal that stops
between the two leaves a record the purge finds. It writes one
`knowledge.document.removed` or `knowledge.document.deferred` audit row per document,
naming it by `address_sha256`, never by title or upstream id.

Finished records (`purged`, `cancelled`, and a `restorable` record in `removed`) are
deleted by key, every version, 120 days after `changed_at`, past the 89-day restore
window. The table has no TTL: a TTL merge could leave an older version of a key the
`FINAL` winner, and a resurfaced privacy `removed` record would purge a document written
again at the address.

### The document purge

The `knowledge_document_purge` worker walks the privacy records in state `removed` in key
order and purges up to 16 batches a pass, each of at most 1,000 addresses of one
namespace, then reads the residue and writes `purged` for each address that reads clean.
It starts no batch past 80% of its 900-second deadline and stops while a mutation of a
table it purges is unfinished; a pass cut by the batch bound, a full page or the deadline
runs again after `knowledge_document_purge_behind_interval_seconds`. A batch that raises
(a bucket that refuses a delete, a store error) is noted on the pass and counted `left`:
its records stay `removed`, and the walk moves past it to the batches of the orgs after
it, so a cut pass still runs again after the behind interval, while a walk that ends with
a failed batch waits the 600-second interval before it reads those records again. After
its batches it deletes the finished records, selecting them at most every 6 hours; a
failed selection or delete of finished records runs again at the next pass, after the
interval.

`document_purge.purge_documents` reads, before any delete, every version of each address:
the revision of the live head when one is left, every `doc_id` the address held, and each
table's floor. A whole purge (no live head) takes every version that read saw: its floor
is one past the highest revision it read, and its version floors one past the highest
versions, so a version written while the purge runs numbers above them and stays. A live
head whose `doc_id` is one the record removed is never treated as written again: the
address is answered in `unremoved`, the worker tombstones it again (`tombstone_again`)
and purges it whole at the same pass. A live head of another `doc_id` is a document
written again, and only the versions below its revision go. Then, per slice of addresses
that fits one form field:

1. Under the Postgres authority, the document's heads, deliveries, jobs and datasets, in
   one transaction that keeps each `doc_id` as evidence (`loom.erased_documents`), so a
   commit from a removed document answers `DocumentErased` and nothing republishes what
   follows. A head that transaction locks and the floors did not account for (live, or
   written since the read) keeps its revision and what is newer
   (`pg_documents.locked_floors`), and the transaction answers its address as written
   since. A finished job goes only if it was created before the removal.
2. The chunks, then their postings.
3. The chunk supersessions: removed before the chunks, they would make those chunks live.
4. A request that the document index drop its copies at its next rebuild (below).
5. Parses (section paths hold transcript words), discussion turns, anchors, dataset rows
   and datasets.
6. On a whole purge only, the tables without a revision column: ingestions, marks, links
   and drafts. None of an address written since the read: one the Postgres transaction
   answered, or one with a `loom.documents` row step 0 did not see (checked just before,
   with sequential consistency). Of the ingestion jobs and drafts, which a new write at
   the address reaches before any `loom.documents` row (a re-upload, a draft of a new
   document), only those created before the address's removal: the worker passes each
   address's newest removal time.
7. The originals in the document bucket that no remaining version names.
8. `loom.documents` last, so a retry before it still finds every key.

An address the read found no head and no row of (an earlier pass deleted them and left a
mark or an open job) keeps the whole floor: a write over no head numbers revision 1, like
the rows a purge may have left, so no revision tells them apart. When the Postgres
transaction finds it written, every floor of it drops to 0 and no later step names it.
Otherwise its `loom.documents` delete is skipped when the check before step 6 finds it
written since, and a write that lands after the transaction, or under the ClickHouse
authority after the read, can lose its chunks and parses until it is written again.

Each delete names literal keys or a floor read before the first delete, so a repeat is a
no-op. `document_purge.residue_by_uri` counts what is left by the same floors in
ClickHouse and Postgres; a record stays `removed`, counted `left`, until its residue reads
clean. `tests/unit/test_document_purge_coverage.py` fails when a table with a
`source_uri` column is in neither `PURGED_TABLES` nor `NOT_DOCUMENT_CONTENT`.

### Vector copies

An HNSW index holds a copy of each vector until it is built again. An automatic purge
joins the namespace's purge window (`index_state.request_purge_within`): the first
request writes a `purge_due` row whose window closes 12 hours later, or at the caller's
`due_by` when that is sooner, and later requests write nothing while that window closes
in time. The write itself keeps a pending window's close while it is still to come, so
two writers that read the state at once never push the rebuild later, and a writer that
cannot read the state writes a `purge` row, which the next audit answers. The first
audit after the window closes rebuilds the index once for every purge of the window, and
the rebuild drops the partition holding the copies. The worker passes `due_by` as its
batch's oldest removal plus 22 hours, the 24 hours less an audit period and a rebuild. A
caller that asks for its copies to go now writes a `purge` row, which the next audit
answers.

### The decision purge

`decision_purge.purge_decisions` removes extractor decisions with every version, under
every `memory_id` the key ever held, and every derived copy (`DECISION_PURGE_TABLES`). Per
namespace, in groups of at most 500 keys:

1. Every id the key ever held is read from its history and its head, before any delete
   and on every call.
2. Inside the rule-256 fence a forget takes (the namespace's gate and every stripe), the
   Postgres authority's heads, revisions, deliveries, unconfirmed markers, followers,
   usage counters and content keys of every id, in one transaction with the commit's lock order (heads,
   generations, deliveries), each id kept as evidence, and the wait for the removed
   deliveries' leases (a delivery's send holds no stripe); then the embeddings and the
   memory index's purge request, records, conflicts, chunks, statistics, the entity rows,
   the graph rows no other key links, the key links, entity vectors, by-id references,
   cached answers and precedents, the history and the heads last.
3. Outside the fence: the consolidated summaries that cited a key are downgraded, a
   `memory.tombstoned` webhook for each live head, then the residue check, bound a part
   of the group at a time as the deletes are, so its keys and ids fit one form field.
   Under Postgres it also reads the keys' heads in the authority: a delivery's send holds
   no stripe, so a key committed again during the deletes, or under an id step 1 missed,
   can land between them, and its head keeps the key unconfirmed.

A transfer job whose payload carries one of the ids loses it in the same Postgres
transaction, every pair in one statement (`jobs.scrub_memories`).

`memory_versions`, `entity_edge_rows` and `entity_triple_rows` carry projections, so their
deletes are `ALTER TABLE ... DELETE` mutations that nothing waits for. The history names
every id until its mutation finishes, so it is sent only once no entity table holds a row
of the ids, and never while one of its own runs. An edge is written `deleted` only for a
key whose rows all read clean; a key with rows left is answered unconfirmed and its caller
calls again. The purge records no content refusal: a purged decision is not refused.
`decision_purge.mutations_behind` tells a caller to defer while a table holds two
unfinished mutations.

### Restore

`knowledge.restore` of a document a privacy removal deleted answers `restored: false`,
`reason: "purged"`, with `purge_cause` and `purged_at` (when the purge ran, or when the
document was removed while it is still to run), before `not_found` (a purged
document has no row left) and again under the source's claim, so a removal recorded
during the restore writes nothing back. A deferred removal answers nothing: its document
restores as any deleted one.

## A decision's version and digests

`server/memory/app/decision_targets.py` is the one read of a decision key's state
(`key_states`). It is the system's view, read over the whole namespace, and is never
served as it is.

| Field          | Meaning                                                                                                                                                                                                                                       |
| -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Ordinal        | The distinct record ids `loom.memory_record_versions` holds at the key. Each `decision.record` and each `decision.outcome` writes one, a re-record of the same text included.                                                                 |
| Claims digest  | 32 hex of a sha256 over the current record's scenario, outcome and reasoning and its alternatives in sorted order, each NFKC-normalized with every whitespace run one space and case kept (`server/memory/domain/decision_digest.py`).        |
| Outcome digest | The same over the realized outcome and `success`.                                                                                                                                                                                             |
| Live           | A decision row at the key is standing and neither ended nor expired; the shell an `anonymize` expiry leaves is not live. Under the Postgres memory authority a head the history does not hold yet counts as live, and the state says it lags. |
| Departure      | With no row live, how the last live row left: `superseded` (with the successor's key when it is a decision), `retired` or `expired`.                                                                                                          |

Stage, tags, a pin, a verification, the confidence, the decision maker, the run and
whitespace are outside both digests, so a change to them changes neither. The current
record is the key's active one, else the last one it held, so a withdrawn or superseded
decision keeps the digests of its last record. Liveness and departures follow the
upstream rule (`server/memory/domain/upstream.py`), the one memory notes use: a row that
lapsed in a span it was live in expired, else the version that ended it superseded or
retired it. A fingerprint over the versions read (each row version, the Postgres heads,
the ordinal and the newest record version) changes when a version reaches the history
after a newer one of the same key, though the newest version stays the same.

A caller is served a decision's text (`reader_view`) only when it holds the viewer role on
the namespace, a decision row at the key lies in its read scope, and the identity that
wrote the record served lies in that scope too: a key's one active record may be another
identity's than the row the reader holds, and no older text is served in its place.

Two reads find what changed in a namespace at the cost of its change rate, whatever number
of its keys a caller follows:

- `changed_since` answers the decision keys whose rows (`loom.memory_versions`) or records
  (`loom.memory_record_versions`) took a version after a cursor, oldest first by (version,
  key). The two statements are cut at their limit independently, and the answer stops at
  the smaller cut point, so a change only one of them sees is read by the next call. A
  cut inside one insert's run of equal versions resumes after the last key read.
- `lapsed_since` reads by range the keys whose live rows' `expires_at`, `valid_to` or
  `invalid_at` falls in a window, and the next such time after it: nothing writes a row
  when a stated end or an invalidation passes, so no version marks it. An expiry that
  demotes the row is no lapse, since the row stays served.

## Storage and rolling upgrades

The table is in ClickHouse under both memory authorities. The extractor's edge writes and
reads, the worker and the erasure steps run on build N only; a build N-1 neither reads
nor writes the table, and the worker backfills the rows N-1 mined
([rolling upgrades](rolling-upgrades.md), rule 296). `loom.document_removals` is in
ClickHouse under both authorities; the removal records, the document purge and the purge
window are N's (rule 311). The cascade, the deleted list and the decisions a restore
brings back are N's (rule 320).
