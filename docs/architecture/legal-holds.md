# Legal holds

A legal hold keeps a namespace's documents from being deleted or moved while a matter is
open. A namespace admin names what a hold preserves (a source's documents, or single
documents by address), and every path that deletes or moves a document asks the
namespace's active holds first. This page covers the table, what a hold covers, the
three layers that refuse, what a hold defers and how a release runs it, why a hold
refuses a table TTL, who sees a hold, why placement waits for every server, how an
erasure skips held documents and finishes when they are released, and what an erasure
does to a hold. The caller's side is in
[retention and erasure](../features/memory/retention-and-erasure.md#legal-holds).

A namespace admin places a hold with `knowledge.legal_hold.place` once every server runs a
release whose deleting paths, erasures included, all honour holds.
[Placement](#why-placement-waits-for-every-server) explains why.

## The row

`loom.legal_holds` is a `ReplacingMergeTree(version)` sorted by
`(org, namespace, hold_no)`. Every change writes a new version of the whole row, at
`version = max(now in nanoseconds, the old version + 1)`, so a change never sorts below
the row it replaced.

| Column                                   | Holds                                                                                                       |
| ---------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `hold_no`                                | The hold's number in its namespace, shown as `H-7`. Numbers restart in each namespace and are never reused. |
| `state`                                  | `active` or `released`.                                                                                     |
| `reason`                                 | The matter, as the admin wrote it.                                                                          |
| `targets`                                | `(kind, value, source_id)` tuples: `source` with the source's name, or `document` with an address.          |
| `placed_by`, `updated_by`, `released_by` | The admin subjects that placed, changed and released the hold, with their times.                            |
| `erased_at`                              | Set when the namespace's erasure ran while the hold was active.                                             |

Every hold write of a namespace takes the cluster lease `legal_holds:<org>:<namespace>`.
Reads take no lease: they read `FINAL`.

## What a hold covers

- A `source:<name>` target covers every address of the namespace whose head row carries
  the tag `source:<name>`, whatever other `source:` tags it has: live documents, and
  deleted ones still in their restore window, since a tombstone carries the tags of the
  head it deleted. It also covers documents the source writes later and the documents of
  a source added again under the same name, since a document carries no source id.
  This errs toward keeping evidence. To stop covering them, an admin removes the target.
- A `document` target covers one address, whatever its tags. It preserves a document that
  no source wrote, and a document whose tags changed before the hold.

Coverage reads the head row of each address (`loom.documents FINAL` in SQL,
`argMax(tags, version)` in Python), never an older version. `loom.documents` keeps one
row per address after a merge, so an older version is not lasting evidence: a hold
preserves what the address holds when it is placed, and the text of a rewrite made before
the hold is already gone.

A write that would drop a held document's `source:<name>` tag (`knowledge.add`,
`knowledge.upsert`, `knowledge.bulk_add`, `knowledge.update_metadata`, `knowledge.ingest`,
and a `knowledge.move` whose copy replaces a deleted document at its destination) is
refused like a delete, since the hold would stop covering it. Each checks before it
claims the source and again under the claim. An ingest job whose publish would drop the
tag fails with `error_code` `legal_hold`, worded for any reader of the job's status.

## Three layers

1. **The ops refuse up front.** `knowledge.delete`, `knowledge.bulk_delete`,
   `knowledge.move` and `knowledge.source.exclude` call `assert_not_held` before they
   write, and answer 423 `LEGAL_HOLD`. A bulk delete or a move with any held document
   writes nothing, and its `detail.held` names every held address of the call, in the
   namespace `detail.namespace` names (a move's destination for a deleted document
   there). A namespace admin's refusal names the holds (`detail.hold_ids`); anyone
   else's names none.
2. **The funnel refuses every tombstone.** `server/knowledge/store/documents.py`
   `insert_many`, which every document write goes through, reads the holds of each
   namespace it tombstones in and refuses a held address with the same 423. Under the
   Postgres memory authority this runs before the head commits.
3. **Internal callers keep the document.** The sync's retirement of an absent document,
   a removed source's retirement, a repository's document retirement and the undo of an
   interrupted restore catch the refusal, log it and leave the document as it is. The
   background deletions among them also record what waits
   ([What a hold defers](#what-a-hold-defers)). A
   restore whose undo is refused that way answers the failure that interrupted it
   (`PUBLICATION_PENDING` says the restore is committed), never that the restore was taken
   back. A move whose delete of the source is refused takes that document's copy back,
   and its other documents still move: the call answers the refusal for that document
   alone, worded so, with `detail.moved` naming the documents it moved.

## Fail closed

When the holds of a namespace can't be read, every document of it is held. The ops answer
503 `HOLDS_UNREADABLE` with nothing changed, except a move that meets it under one
document's claims, which keeps the other documents it moved (`detail.moved`); the funnel
refuses the tombstone the same way; the internal callers keep the document. A namespace
with more than 200 active holds, which the server never writes, also reads as unreadable.

## What a hold defers

A background deletion that meets a held document leaves it live and writes a `deferred`
record in `loom.document_removals`: the address, the cause, the source, the hold numbers
that covered it and, for a deletion that needs one, its change id. The record's id is
`hold:<cause>`, so a second deferral of one address for one cause is the same record.
The Legal holds page, `loom holds show` and `would_run` count these records by cause.

| Path                                                                   | Cause                                                         | After the release                                                                     |
| ---------------------------------------------------------------------- | ------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| A complete listing's retirement of a document gone from the store      | `store_retired`                                               | Retired, unless the store lists it again first (the record is cancelled then).        |
| The old address of a renamed document                                  | `store_retired`                                               | Retired.                                                                              |
| `knowledge.source.remove` with `delete_documents`                      | `source_retired`                                              | Retired while the source stays removed; cancelled when a source of that name is back. |
| An assigned source's copies retired by the retirement queue            | `source_retired` or `copy_expired`, change `retirement_queue` | Cancelled: the queue retries the copy and deletes it once the hold is gone.           |
| A source worker's report that a copy is gone, denied or absent         | `store_retired`                                               | Retired.                                                                              |
| The privacy purge of a removed document, and its repair of a live head | the removal's privacy cause                                   | Deleted for good once an evaluator for the cause is registered; until then it waits.  |

A sync turn reads the holds once and checks each document before it asks the store
whether the document is gone, and a document already recorded is not asked about again,
so a long hold costs no store lookup per document per listing. An address the listing
names again at its own address cancels its `store_retired` record. A removed source's
pending delete is cleared once only held documents are left. When the holds can't be
read, the turn retires nothing; a refused tombstone (a hold placed since the check) is
recorded with the numbers a fresh read gives, or with none when that read fails, and the
release leg evaluates it.

An exclusion writes no record: the exclusion list stays, and the next claim of the item
retires the copy once no hold covers it.

### Older versions and originals

Three purges delete rows that no tombstone guards, so each reads the active holds of the
namespaces it is about to purge (`namespaces_with_active_holds`, one keyed read) and runs
today's statement where none is active:

- The retired-version purge leaves every retired version of a held address: its
  statement gains `NOT IN` the held documents in a namespace with an active hold.
- The old-tombstone purge keeps the parses, anchors and open marks of a held deleted
  document. `loom.document_mark_events` still leaves by its partition TTL, which a hold
  can't stop; it holds no document text.
- The original-blob GC skips a namespace with an active hold. Once older rows merge away,
  nothing says which document an older original belonged to, so the whole namespace
  waits; this costs storage only.

When the holds can't be read, the org's namespaces of that batch purge nothing and the
pass notes a failure. The old-tombstone purge and blob GC read them again at their next
pass; the retired-version purge walks past them and reads them again at its next sweep.

## The release leg

Worker `knowledge_source_governance` runs what a release let go. Every 15 minutes, and
every 30 seconds while work is left (`knowledge_source_governance_behind_interval_seconds`),
it walks the namespaces that hold deferred records and runs, per namespace, up to 1,000
records that no active hold covers any more:

1. Each `(source, cause)` group goes to the evaluator registered for the source's kind and
   cause, which answers remove, cancel or keep. A cause with no evaluator is kept, never
   deleted.
2. A restorable remove retires only what the sync worker wrote: a head that carries the
   source's tag, was written by the sync and is older than the deferral. A head a person
   rewrote, a deleted head, or one the sync wrote again after the deferral is cancelled. The retirement is a
   bulk delete with a `knowledge.delete` audit row, and the documents stay restorable for
   89 days.
3. A privacy remove tombstones the live head through the privacy removal, which purges
   every version; a deleted head is marked removed for the purge.
4. A hold placed between the read and the delete keeps the record deferred. Unreadable
   holds run nothing in that namespace.

A namespace's 1,000 records take two bulk deletes of 500, about two seconds on a
250,000-document namespace, so a release that lets 200,000 documents go runs in about 200
passes, under two hours. A namespace whose holds can't be read, whose delete a sync turn
or an upload keeps busy, or whose statement fails is walked again next round, and the
others go on. Only a failed statement is noted on the pass as a failure, including one
refused because a pool is busy or ClickHouse is short of memory.

A pass reads up to 50 namespaces: those whose records or holds changed since the last
round first, in digest order and resumed where the last pass stopped, with at least 10
slots for the others, so a namespace that did not change is still reached. The cursor
holds no per-namespace state and stays under 100 characters. The leg also deletes the older versions of released holds
an erasure scrubbed, which keep the matter and its subjects until then.

`would_run` reads the same records. `deferred_deletions` counts, by cause, the records the
change lets go whose cause has an evaluator; `still_held` counts, per other active hold,
those it keeps; `decisions_*` count the decisions mined only from the first 1,000 of them.
`preview_sha256` covers each group's count and a digest of its addresses, so a record
added or swapped after the preview makes the confirm stale.

## Why a hold refuses a table TTL

A table TTL deletes rows by age inside ClickHouse, and no TTL expression can read a hold.
So a hold can't coexist with a TTL that reaches documents or chunks:

- `LOOM_RETENTION_DOCUMENTS_DAYS` or `LOOM_RETENTION_CHUNKS_DAYS` set on the deployment:
  `place` answers `BAD_CONFIG`, `detail.reason` `table_ttl`, `detail.ttl` `deployment`.
  The operator unsets them first. Nothing refuses setting them once a hold is placed, since
  a deployment setting is read at boot: the operator leaves them unset while holds are in
  use ([configuration](../reference/configuration.md#retention)).
- A namespace's `retention_days`, where it reaches `loom.documents` or `loom.chunks`
  (`server.storage.retention_overrides.namespace_retention_applies`): `place` answers
  `table_ttl` with `detail.ttl` `namespace`, and `namespace.register` refuses to turn it
  on or change it while a hold of the namespace is active. Both checks run under the
  namespace's directory row, so a placement and a retention change can't pass each other.
- `org.set_retention` needs no check: an org default exists only under the Postgres memory
  authority, where a retention reaches neither table
  (`tests/unit/test_legal_hold_ops.py::test_an_org_default_never_reaches_documents_or_chunks`).

A source's own retention is not a table TTL, and is the setting to use beside holds.

## Who sees a hold

Every hold op needs the admin role on the hold's namespace. `knowledge.get`,
`knowledge.list`, `knowledge.source.list` and `knowledge.source.inspect` add `on_hold`,
`hold_ids` and, for a source, `documents_on_hold` to a namespace admin's answer, and leave
them out of anyone else's. A writer whose delete is refused learns that a namespace admin
preserves the document, and nothing about the matter.

`knowledge.legal_hold.list` with `namespaces: ["*"]` lists the holds of every namespace of
the org that the caller may read. It needs an org admin, reads the visible namespaces
before its `LIMIT`, and answers `partial` when restricted namespaces or collections were
left out. When the server can't tell which namespaces are restricted, it refuses with
`AUTH_INSUFFICIENT`, `detail.reason` `classification_unavailable`.

MCP lists `place`, `list` and `get`, and hides `update` and `release`: a release lets
deferred deletions run, and a person decides that on the Legal holds page or with
`loom holds`.

## Changing and releasing

`update` adds or removes targets or rewrites the matter; `release` ends the hold. Both
answer `would_run`, what the change lets run: `documents_let_go`, the documents the hold
stops preserving, and `let_go_kept`, those another active hold still preserves. When
something waits on the hold, a dry run answers `would_run.preview_sha256`, and the change
applies only with `confirm` set to the hold id and that hash; a different answer under the
lease is 409 `PRECONDITION_FAILED`, `detail.reason` `preview_stale`, and the caller
previews again. When nothing waits, the change applies at once.

## Why placement waits for every server

A hold is only as strong as the oldest server still running: a server that predates holds
deletes a held document without asking, and one whose erasure steps predate them erases
it. So placement opens only once every server runs a build in which every deleting path,
erasures included, honours holds: `place_ready()` is `machines.fleet_at` at
`HOLD_WAITS_MIGRATION`, the migration of the erasure's waits. `list` answers which state
applies in `placement`: `rolling_out` (some server is older; `place`, and `update` with
`add_targets`, answer 503 `OVERLOADED`, `detail.reason` `holds_not_ready`) or `open`. A
server of an older release that cannot place holds answers `not_in_release` there, and
409 `PRECONDITION_FAILED` `holds_not_in_release` to a placement.

## Rolling upgrades

The table is migration `244_legal_holds.sql`. A build without it never reads the table.
`update` without `add_targets` and `release` answer 503 `OVERLOADED` until every server is
at that migration (`machines.fleet_at`). The erasure's waits are migration
`252_erasure_hold_waits.sql`, which placement and the erasure request gate wait for. A
rollback below either leaves rows nothing reads and documents deletable, so release holds
before rolling back. The rules are in [rolling upgrades](rolling-upgrades.md).

## Erasures and legal holds

An erasure never deletes a document a hold covers. Every step of an erasure that deletes
a document's rows (`DOCUMENT_STEPS`: Postgres knowledge rows, chunks, chunk terms, the
document index, documents and their originals, living documents with their marks and
links, document drafts, discussion turns) runs beside the holds of its scope
(`beside_holds`), for a namespace, a list of namespaces and a user alike, and the census
leaves what the holds keep out of its counts. The erasure completes; the documents it
skipped wait for their holds, and the release leg erases them once no hold keeps them.

A user's documents are those with a row of the user in any document table: rows the user
wrote, drafts the user wrote, decided or authorized, and document versions of any writer
that name the user as publisher, protector or hidden-passage reviewer. A held document of
another writer that names the user keeps the name until its hold is released, and the
release blanks it.

**The filter.** A mutation binds no subquery, so the held documents reach a statement as
bound lists of hashes (`server/erasure/domain/held_scope.py`): a document by
`cityHash64(namespace, source_uri)`, a chunk version by its `version_id` (chunk-term
posting rows store no address), an original by `(namespace, sha)`. `DOC_FILTER_KINDS`
names the kind of each document table; `DOC_FILTER_EXEMPT` names the census tables with a
`source_uri` column that the filter leaves alone and why
(`tests/unit/test_doc_filter_coverage.py` keeps both complete). Every statement of a
document step, `count_then_mutate` and the explicit reads and deletes alike, appends the
filter of its block (`doc_filter_sql`). A filter has three modes:

| Mode      | When                                                                                                             | A statement keeps                       |
| --------- | ---------------------------------------------------------------------------------------------------------------- | --------------------------------------- |
| `exclude` | the held lists fit four bound parameters each (about 10,000 held documents)                                      | every row but the held documents'       |
| `outside` | they do not: the step's first run                                                                                | every row outside the held namespaces   |
| `include` | then a page at a time of a held namespace's erasable documents, and the release runner's documents once released | only the rows of the documents it names |

Under `include` a table that holds no document of its own (rules, decision lineage,
configuration) is left alone: a page erases its documents, never the namespace's other
rows, which the `outside` run already erased.

**The index.** No statement deletes a `loom.chunk_vectors` row: the table is partitioned
by namespace and carries an HNSW index. A held namespace's index partitions are dropped
and the build refills them from the chunks the hold kept (`rebuild_document_index`), with
the index state kept; an unheld namespace's index is dropped with its state as before.

**The waits.** The step `erasure_hold_waits.record`, before `verify.residue`, writes one
`waiting` row per held document of the scope in `loom.erasure_hold_waits`, with the holds
that cover it and the source its head names. `erasure.status` and `erasure.list` answer
an admin of the namespaces `held_skipped`, the documents the erasure skipped, and
`waiting_on_holds`, per hold the documents not erased yet. An entry's `hold_id` is null
when no active hold keeps its documents any more: their hold was released, and the release
leg erases them on its next pass. `holds_partial` says the scope reaches namespaces whose
holds the caller may not read, so both count only the others.
`knowledge.legal_hold.get` answers `waiting_erasures` on the hold and `waiting_erasure` on
each document, and a release's `would_run.erasures` names the erasures it lets finish.

**The release.** The release leg (`hold_release.run_pass`) walks every namespace with a
waiting row too. `hold_waits.run_released` reads the waiting rows no active hold covers
and runs, per erasure and page, the erasure's release runner (`RELEASE_RUNNERS`, one per
scope type): the document steps again under the `include` filter of exactly those
documents, then their residue per address (`census.document_residue`). The index is
rebuilt once per call when any released document had vectors. A page whose documents
overflow one filter runs as two halves, down to one document. A finished row is written
`done`, with one `erasure.hold_wait.finished` audit row (an address hash, no user id); a
document left, or a runner that fails, stays `waiting` for the next pass. A pass stopped
early writes `done` only the finished rows whose vector copies need no rebuild. Done rows are
deleted 90 days after they finished, every version at or below the `done` one, never by
TTL: a TTL could leave an older `waiting` version for `FINAL`.

**Requests and removals.** An `erasure.request` whose scope holds a held document waits
until every server runs `HOLD_WAITS_MIGRATION` (503 `OVERLOADED`), and an unreadable hold
refuses it with 503 `HOLDS_UNREADABLE`, with nothing recorded. A namespace a hold is
active on is never removed: `namespace.delete`, `collection.delete` and `code.repo.remove`
answer 423 `LEGAL_HOLD` naming the holds, read under the lock a placement writes under;
`code.repo.remove` keeps a namespace a hold lands on during the removal
(`namespace_under_legal_hold`), `tracker.source.remove` keeps and names held namespaces
(`namespaces_under_legal_hold`), and `namespace_gc` skips them.

## Erasure and a hold

The namespace erasure's step `legal_holds.release_erased` runs after
`living_documents.delete`:

- A hold released before the erasure is written once more with its reason, targets and
  subjects scrubbed, and its older versions are deleted. Its number stays, so it is never
  reused.
- An active hold outlives the erasure by design: it is marked `erased_at` and kept. When it
  is released, the release writes it scrubbed, and the release leg deletes its older
  versions, with the matter and the subjects, on its next pass.

Org deletion (`org.delete`) is outside hold scope: it removes held documents and every
hold with the org's other rows. Preserve what a matter needs (`erasure.export`, the
store's own copies) before an org is deleted.

## Source entry points

- `server/knowledge/domain/legal_holds.py`: the hold, its targets, `HeldSet`, the coverage
  SQL (`HELD_DOCUMENTS_SQL`) and `would_run_sha256`.
- `server/knowledge/store/legal_holds.py`: every statement on `loom.legal_holds` and the
  coverage reads.
- `server/knowledge/app/legal_holds.py`: `held_set`, `held_documents`, `assert_not_held`,
  `assert_tags_kept`, `table_ttl_reason`, the five handlers and the admin-only fields.
- `server/knowledge/store/documents.py`: `_refuse_held`, the funnel's backstop.
- `server/knowledge/app/hold_release.py`: the release leg, its evaluators and its cursor;
  `server/knowledge/workers/source_governance.py`: the worker that runs it.
- `server/knowledge/app/document_removals.py`: the deferred records and the catches in
  `privacy_remove` and `tombstone_again`.
- `server/identity/app/namespace.py`: `_refuse_table_ttl_under_holds`.
- `server/erasure/app/saga_steps.py`: `_step_release_erased`, `DOCUMENT_STEPS`,
  `beside_holds`, `record_held_waits`, `rebuild_document_index`;
  `server/erasure/store/steps_ledgers.py`: `scrub_released_holds_by_namespace`.
- `server/erasure/domain/held_scope.py`: `DocFilter` and `HeldScope`;
  `server/erasure/store/steps_held.py`: the held reads of a scope and a release's keys;
  `server/erasure/store/mutations.py`: `DOC_FILTER_KINDS`, `DOC_FILTER_EXEMPT`,
  `doc_filter_sql`.
- `server/erasure/app/hold_waits.py`: `record_waits`, the request gate, the hold fields,
  `RELEASE_RUNNERS` and `run_released`; `server/erasure/store/hold_waits.py`: every
  statement on `loom.erasure_hold_waits`.

## Invariants

- No document a hold covers is tombstoned: every tombstone goes through the funnel, which
  reads the holds.
- An unreadable hold list holds every document of its namespace.
- A background deletion a hold stops is recorded on the hold, and after the release runs
  only if its cause's evaluator says so; with no evaluator it waits.
- A hold is placed only while no table TTL reaches documents or chunks, and a namespace's
  retention is not turned on or changed while one of its holds is active. The deployment's
  `LOOM_RETENTION_DOCUMENTS_DAYS` and `LOOM_RETENTION_CHUNKS_DAYS` are the operator's to
  leave unset.
- Only a namespace admin learns a hold's id or matter.
- An erasure skips every document a hold covers and finishes for it once no hold does; a
  namespace with an active hold is never removed.

## Related

- [Retention and erasure](../features/memory/retention-and-erasure.md#legal-holds)
- [Knowledge documents](../features/knowledge.md#replacing-editing-and-deleting)
- [Storage layout](storage-layout.md)
- [Storage authority](storage-authority.md)
