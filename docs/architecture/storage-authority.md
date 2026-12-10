---
seo:
  title: Postgres and ClickHouse storage authority
---

# Storage authority: Postgres for live memory, ClickHouse for search

Loom runs with one of two memory authorities, chosen per deployment by
`LOOM_STORAGE_AUTHORITY`. Under `clickhouse`, the default, on a ClickHouse server or on
embedded chDB ([Loom Lite](loom-lite.md)), ClickHouse holds everything, as described in
[memory architecture](memory-architecture.md). A deployment opts into `postgres` for its
write path at scale ([why two stores](#why-two-stores)). Under `postgres`, Postgres
holds the current content of every memory key, every committed revision and what each
revision still owes ClickHouse, and the head of every knowledge document ([knowledge
documents](#knowledge-documents)); ClickHouse keeps every vector, every search leg, the
history and the analytics. This page describes the Postgres authority: its tables, the
write and read paths, admission under concurrency, idempotency, erasure, failure, and
the two Postgres deployment profiles.

## Why two stores

A memory write needs ordered versions, compare-and-set, locks and pin checks. A
ClickHouse insert is a part, and a part costs a merge: committed one at a time, the
memory tables pay that per write, and two concurrent writers cannot see each other's
row before they decide their verdicts. Postgres gives a short transaction with row
locks; ClickHouse keeps doing what it is good at, scanning vectors and text.

| State                                                            | Store                                                                                 |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| Current memory content, versions, locks, pins, compare-and-set   | Postgres `loom.memory_current`                                                        |
| Revision journal and its delivery jobs                           | Postgres `loom.memory_revisions`, `loom.memory_deliveries`                            |
| Idempotency keys and replay answers                              | Postgres `loom.idempotency`                                                           |
| Scope generations (admission)                                    | Postgres `loom.scope_generations`                                                     |
| Knowledge document heads, their delivery jobs, deletion evidence | Postgres `loom.knowledge_heads`, `loom.knowledge_deliveries`, `loom.erased_documents` |
| Knowledge ingestion jobs                                         | Postgres `loom.knowledge_jobs`                                                        |
| The jobs of the queues that run under this authority             | Postgres `loom.jobs`, `loom.job_users`, `loom.job_memories`                           |
| Knowledge dataset catalog: serving snapshots, schema approvals   | Postgres `loom.knowledge_datasets`                                                    |
| Vectors, lexical and vector search, the searchable memory rows   | ClickHouse `loom.memory_embeddings`, `loom.memory`                                    |
| Revision history, the audit trail, usage                         | ClickHouse `loom.memory_versions`, `loom.audit_log`, usage tables                     |

Postgres stores no vector. ClickHouse's `loom.memory` and `loom.memory_embeddings` are
projections published from committed revisions.

A copy writer (a lock, a touch, a status mark, a delete's tombstone, an expiry) draws its
version after its read and above that head's (`rows.version_over`), so a head written on
a replica whose clock is ahead does not overtake it. The sensitivity sweep's relabel goes
above the head it scanned and only over that head, read strong by its key: one written
since holds text its detector did not read, or its writer's own label, and is left for
its next pass, or, when its delivery is parked, until the delivery is retried
([sensitivity sweep](security.md#sensitivity)). A head that moves after that read refuses
the commit under Postgres, and a `high` relabel's fence follows its commit, so a refused
one leaves no fence above that head; on ClickHouse one inserted below the relabel's
version is overtaken, as for any copy writer. The entity pass and a restore draw their
version before the read and lift it above the head read, so a write drawing a version
above theirs outranks them. A value written over a head (`memory.set`, `memory.bulk_set`,
`memory.update_by_id`) goes above that head as well, since under Postgres the commit
keeps the newer of the two. The consolidated summaries
of a deleted source are found and judged on the authority (their heads and their live
sources), and each tombstone or downgrade goes over a head that still cites the sources
judged, a copy since included, while a summary rebuilt from other sources is left. Their
vectors are written at each row's version, under Postgres within the commit's lease: a
tombstone retires them with no text, and a downgrade copies only those of its head's own
hash (none for a head written before hashes), so neither carries text a redaction of
another version may be purging. Under Postgres a downgrade owes its search document until
ClickHouse holds it, else the publication lanes build it; on ClickHouse a vector row the
copy left keeps its old status until `loom reconcile-status` mirrors it. A
supersession draws before its read and is not lifted: any head above that version keeps
the key, a write drawn later or one from a replica whose clock is ahead. A judged
supersession goes one above the version it read; its vector rows take a version the
status mirror draws (`mirror_status_to_embeddings(judged=True)`). Under the ClickHouse
authority every memory insert takes per-key Keeper fences. `memory.lock`,
`memory.unlock`, `memory.verify`, `memory.update` and `memory.update_by_id` compare the
rows they read inside those fences and answer 503 `ADMISSION_CONTENDED` without
inserting when a head has moved. Value writers
take the same fences, so another replica cannot insert between that check and the copy.
A promotion to `loom.shared`, and a repair of a shared row's vector, holds its source
key's `memory_insert/` fence while it checks the source head and sends the shared row, so
a value write of the source, such as a relabel to `high`, cannot land between the two.
The comparison includes the served value and persisted metadata: clock skew can make
two writers choose the same version. Derived usage fields (`recall_count`,
`evidence_count`, `last_recalled_at`) and JSON projection formatting are excluded
because they can differ without a version insert.
Expiry post-actions compare the source rows selected for planning inside those fences.
Before planning, the sweep keeps only selected heads that are still expired, including
equal-version replacements. Postgres can refresh a candidate to a still-expired rewrite.
A head changed after selection refuses the batch; the sweep re-reads it, removes moved
candidates and retries once with the same admission check. A second refusal leaves the remaining batch for the
next pass. Only accepted rows produce search mirrors and webhook events. Other copy
writers that do not request exact-head admission fence only their insert: a write with
a lower version between their source read and the fence is still overtaken.
Under Postgres the copy commits only
over the head it read (`heads_unchanged`), and a head written since refuses it.

The ClickHouse fences use `server/core/lease_writes.py`: uncertain inserts retain their
holders until every admitted send has finished or expired. Batches admit keys in bounded
waves and keep the earliest send deadline. Under the Postgres authority a delivery's sends
take none: a flush's memory rows, search documents and old vectors' retirement, and the
publication lanes', hold only the refusal locks and checks in Postgres
([publication](#publication)). Every other sender keeps its fence there, and so does every
sender under the ClickHouse authority. Memory rows commit before their embedding rows are
inserted, so a refused value write publishes no searchable text.
The timeout and send guard use absolute deadlines sampled before the remaining
holder budget is read, so a process suspension cannot extend its ownership window.
Contending writers wait within the effective write timeout's admission budget. A
partially admitted batch releases its holders before waiting and trying again.
A high-sensitivity write refused before admission leaves prior search data live;
an admitted memory send is still fenced if its outcome is unknown or cancellation
arrives during holder release.
Acknowledged copies record their commit before holder cleanup, and still run their
announcements and follow-ups when that cleanup is cancelled.
Point writes retain their hash-only receipt and announcement after an acknowledged
insert, including cancellation during holder release.
On ClickHouse, a successful `memory.set` insert requires an acknowledged audit receipt.
Receipt failure reports `BACKEND_UNAVAILABLE` for `memory.set.audit`, with
`outcome_unknown=true`, after completing the committed row's safety follow-ups.
The deferred error leaves graph reconciliation and high-sensitivity edge-drop
obligations intact; their ordered follow-ups finish even under cancellation.
The error says that memory was written: read the current row before retrying.
The memory and audit inserts are separate; a process loss between them is not an
atomic transaction. Postgres commits the revision receipt and delivery debt with the row.
These follow-up sequences and the high-sensitivity fence finish despite repeated
request cancellation, and propagate the original cancellation once they finish.
A fence over many keys takes them in waves: when no key of a wave is held, one holder
takes the whole wave with one read and one strict insert, which lands every key or none,
and releases it with one delete. A wave with a key another holder keeps live is refused
after that read, as that key alone would be, and admission retries it; a wave whose held
key is stale is taken key by key, which takes that key over. The names are the same
either way, so an eraser or an older build taking one key sees the wave.
A write's refusal stripes are not taken in waves: it reads its first wave of key fences and
the gate and all 32 stripes of each of its scopes in one statement, and inserts the free key
fences and one free stripe of each scope in one; its further key fences follow in waves.
A deletion takes the gates of its scopes, then their stripes in waves in sorted order,
keeping the free run of each wave and waiting for a held key alone while it holds the rest.
Holder release uses bounded waves too, so a batch does not exhaust its own connection
pool during cleanup. Large ClickHouse namespace restores insert bounded batches to
keep admission inside each batch's lease budget.
`LOOM_CH_WRITE_FENCE_CONCURRENCY` bounds each wave, capped by a bounded HTTP pool;
`LOOM_CH_RESTORE_BATCH_ROWS` bounds each restore insert.
A fence's own deadline answers 503 `BACKEND_UNAVAILABLE`; `outcome_unknown` is true
when an admitted send may have landed, and its holders stay until sends expire.
A busy fence or an unavailable
Keeper refuses the write with a retryable 503. A forget that meets a fence another write
left to expire, which frees later than its wait allows, answers 503 `BACKEND_UNAVAILABLE`,
"another write in this scope may still land, so the deletion stopped this time; it is safe
to retry once that write's hold expires", with `retry_after_s` the seconds until that fence
frees (1 to 60). A `memory.clear` admits each block of 16 keys on its own, so one refused
part-way keeps the blocks it already tombstoned, and resending it finishes the rest. An
erasure step that meets such a fence fails with the same text in its `failure_reason`, and
the saga runs the step again. The check covers version inserts, not in-place counter
updates or redaction mutations. A serving build without these fences does not participate;
during a rolling upgrade, the guarantee requires every writer to run a build that takes
them and every older writer's admitted send to have settled.
The [memory writer fence cutover](../operations/upgrades.md#memory-writer-fence-cutover)
stops serving and background writers, waits out bounded sends, and states when the
guarantee and optional settings apply. Both builds serve the same schema.
An older writer can still reproduce the unchecked expiry race during that transition.

## Atomic episodic appends

`memory.append_batch` appends 1–1,000 episodic occurrences under one identity tuple.
Every key must be distinct and absent, including from tombstoned heads. Equal values
remain separate rows. The handler requires the Postgres authority before memory or
provider mutation, then reuses bulk row preparation, blacklist checks, sensitivity,
provenance and policy admission. It runs no embedding, identity deduplication, entity
resolution or semantic supersession. Any refused entry aborts the entire batch.

The commit checks absence again under the authority's head locks, and again whenever
another commit lands in the namespace before its write. Heads, revision rows, hash-only
audit rows, delivery obligations and the bound idempotency result commit together. A
competing writer that creates one key refuses the complete append. Ordinary
`memory.bulk_set` keeps its per-entry verdicts and identity deduplication; its partial
selection is unsuitable for native history.

Publication follows the commit. `PUBLICATION_PENDING` means the batch is committed and its
remaining delivery belongs to the publication lanes. A replay of that request's idempotency
key returns the committed rows, without appending again. A lost commit acknowledgement
remains an uncertain outcome until that same request is resolved; clients must not
compensate with deletes or invent replacement keys.

The operation uses the existing episodic row format and erasure coverage, with no
schema migration. Older servers do not register it and refuse rather than accepting
an ignored atomicity flag. The ClickHouse authority refuses it; the operation catalogue
advertises availability, not the deployment's storage readiness. Existing history
reads, pops and clears keep their row format and behavior; this append operation does
not give them cross-process linearizability.

## The tables

The schema is `schemas/pg_migrations/` ([migrations](#migrations)). Every tenant primary
key leads with `org`, and so does every tenant index but the maintenance indexes of the
sweeps and claim scans ([storage layout](storage-layout.md#postgres)).
[Storage layout](storage-layout.md) places every table, of either store, and the wave
that moves it.

| Table                                   | Key                                                        | Holds                                                                                                                                                                                                                                                                                                                                                                                   |
| --------------------------------------- | ---------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.authority`                        | singleton                                                  | the recorded authority, its epoch and the deployment id                                                                                                                                                                                                                                                                                                                                 |
| `loom.authority_mover_scopes`           | `(org, namespace, source_table, partition_id)`             | each scope's fingerprint per ClickHouse partition at its last pre-copy, and the partition's part set ([authority migration](authority-migration.md)); truncated at the switch                                                                                                                                                                                                           |
| `loom.authority_mover_copy`             | one row                                                    | the id of the pre-copy this Postgres holds, which ClickHouse's `loom.authority_copy` marker names ([authority migration](authority-migration.md))                                                                                                                                                                                                                                       |
| `loom.scope_generations`                | `(org, scope)`                                             | the last revision number of a namespace, or a policy generation (`scope = '*'`, org `''` for the global one)                                                                                                                                                                                                                                                                            |
| `loom.memory_current`                   | `(org, namespace, agent, user_id, session_id, memory_key)` | the head of each key: its `loom.memory` row as JSON, without its default fields, with `memory_id`, `version`, `seq`, `content_sha256` beside it                                                                                                                                                                                                                                         |
| `loom.memory_revisions`                 | `(org, namespace, seq)`                                    | every committed row, append-only (a redaction scrubs one in place, and with `LOOM_PG_PAYLOAD_CLEAR_ENABLED` the clearing pass clears a delivered one's payload past the horizon: [payload clearing](#payload-clearing)), with its hash-only audit row and its metadata in typed columns ([revision metadata](#revision-metadata))                                                       |
| `loom.memory_deliveries`                | `(org, namespace, seq)`                                    | the targets a revision still owes ClickHouse (bits: 1 memory row, 2 search document, 4 audit row, 8 a deleted decision's record, 16 the old vectors), its lease and fencing token; deleted when the last target lands                                                                                                                                                                   |
| `loom.memory_unconfirmed`               | `(org, namespace, id)`                                     | on a replicated ClickHouse, the rows ClickHouse acknowledged that no confirm has seen on every replica: a table, a witness row's key and version, and the revision (`seq`) of a delivery's marker; keys and versions, no values ([confirmed publication](#confirmed-publication))                                                                                                       |
| `loom.memory_journal`                   | `(org, namespace, seq, committed_at)`                      | each commit's payload (its stored row and audit row) with its identity in typed columns, append-only, partitioned by the hour of the commit; written by no build yet ([the journal and the vector stage](#the-journal-and-the-vector-stage))                                                                                                                                            |
| `loom.memory_journal_floor`             | `(org, namespace)`                                         | the highest seq of a dropped journal partition; empty while none with rows is dropped                                                                                                                                                                                                                                                                                                   |
| `loom.memory_vector_stage`              | `(org, namespace, memory_id, version)`                     | UNLOGGED: a writer's vectors for one version until a send publishes them; written by no build yet                                                                                                                                                                                                                                                                                       |
| `loom.memory_redactions`                | `(org, memory_id, version)`                                | each redaction applied to ClickHouse history, with the redacted version's identity; written by no build yet                                                                                                                                                                                                                                                                             |
| `loom.content_keys`                     | `(org, namespace, key_id)`                                 | the random 32-byte key a memory's sealed rows in its namespace are encrypted under, hash-partitioned by `org` into 64 ([content keys](#content-keys)); written by no build yet                                                                                                                                                                                                          |
| `loom.memory_usage_counters`            | `(org, namespace, memory_id)`                              | the usage fold's `evidence_count`, `recall_count` and `last_recalled_at` of a memory, each only raised ([usage counters](#usage-counters))                                                                                                                                                                                                                                              |
| `loom.namespace_write_stamps`           | `(org, namespace)`                                         | when a searched delivery of the namespace was last cleared, on the Postgres clock, only raised ([delivery](#delivery))                                                                                                                                                                                                                                                                  |
| `loom.memory_held_writes`               | `(org, held_id)`                                           | a write held for a later admission ([held writes](#held-writes)): its key, op, validated input and the writer's claims (both cleared at its verdict), the hash of its value, the key's head `seq` and `memory_id` when held, its verdict and what it committed                                                                                                                          |
| `loom.idempotency`                      | `(org, key_hash)`                                          | an op's request digest, its state (`running`, `committed`, `done`), the revisions it committed, its answer, a lease and its token                                                                                                                                                                                                                                                       |
| `loom.erased_memories`                  | `(org, namespace, memory_id)`                              | deletion evidence: the namespace and id of each memory an erasure removed, when, and when its publishers are quiet; no content, kept `LOOM_PG_ERASURE_EVIDENCE_HOURS`                                                                                                                                                                                                                   |
| `loom.idempotency_fences`               | `org`                                                      | when an erasure last removed the org's replay answers: the bound of its residue census                                                                                                                                                                                                                                                                                                  |
| `loom.audit_outbox`                     | `(org, namespace, row_hash)`                               | the audit rows an erasure removed before ClickHouse had them, and those a claim deferred because the holder it replaced may still insert them, until the delivery pass publishes them; keys and ids, no values                                                                                                                                                                          |
| `loom.knowledge_heads`                  | `(org, namespace, source_uri)`                             | the head of each knowledge source: the complete `loom.documents` row ([knowledge documents](#knowledge-documents)), and the revision and version of the chunks it serves ([knowledge search](#knowledge-search))                                                                                                                                                                        |
| `loom.knowledge_deliveries`             | `(org, namespace, source_uri, version)`                    | what a document commit still owes ClickHouse (bits: 1 the document row, always set, 2 the older chunks' retirement; published whole), its row, lease and token                                                                                                                                                                                                                          |
| `loom.erased_documents`                 | `(org, namespace, doc_id)`                                 | deletion evidence: the `doc_id` of every version of each document an erasure removed, ClickHouse's included, refused at a commit; no content, kept `LOOM_PG_ERASURE_EVIDENCE_HOURS`                                                                                                                                                                                                     |
| `loom.knowledge_jobs`                   | `(org, namespace, ingestion_id)`                           | each ingestion job: its complete `loom.knowledge_ingestions` row, the queue's columns, the token that fences its run's reads and saves, the lease that holds it, and when a cancel was asked for ([ingestion jobs](#ingestion-jobs))                                                                                                                                                    |
| `loom.jobs`                             | `(org, id)`                                                | each job of a queue that runs under this authority: its kind, state, lease, fencing token and payload ([jobs](#jobs))                                                                                                                                                                                                                                                                   |
| `loom.job_users`                        | `(org, user_id, job_id)`                                   | the users whose content a job's payload carries, for erasure                                                                                                                                                                                                                                                                                                                            |
| `loom.job_memories`                     | `(org, namespace, memory_id, job_id)`                      | the memories whose content a job's payload carries and the user of each, for erasure and redaction                                                                                                                                                                                                                                                                                      |
| `loom.erasure_ledger`                   | `(org, id)`                                                | the erasures requested of the deployment: each one's scope, purge flag, urgency, request time, completion or abandonment time, and the Postgres steps that committed (`pg_steps`, each in its step's transaction), written before its first ClickHouse checkpoint, so a restore of either store runs again what it lost (`loom reconcile`); no content, kept `LOOM_ERASURE_LEDGER_DAYS` |
| `loom.knowledge_datasets`               | `(org, namespace, source_uri, doc_version, dataset_id)`    | each dataset's catalog row at a document version: the snapshot that serves it, its schema and approval ([datasets](#datasets))                                                                                                                                                                                                                                                          |
| `loom.mcp_worker_enrollment_challenges` | `(org, nonce)`                                             | an account enrollment challenge: owner (`subject`, the canonical sign-in subject), worker, profile digest, connection, generation, issue and expiry times, whether it was consumed, and provenance; no credential ([source worker boundary](mcp-source-worker-boundary.md))                                                                                                             |
| `loom.mcp_worker_accounts`              | `(org, connection_id)`                                     | a source worker account: owner (`subject`), worker, profile digest, generation, resource realm digest, whether it is active, the deadline of a link in flight (`link_until`), and provenance; no credential ([source worker boundary](mcp-source-worker-boundary.md))                                                                                                                   |
| `loom.mcp_worker_approvals`             | `(org, namespace, worker_id, profile_digest)`              | a collection's approval of a worker profile: allowed modes, team access, generation, whether it is active, and provenance ([source worker boundary](mcp-source-worker-boundary.md))                                                                                                                                                                                                     |
| `loom.mcp_worker_source_readers`        | `(org, namespace, source_id, subject)`                     | a team reader's link to a worker source: the reader (`subject`), selection generation, connection and its generation, link generation, whether it is active, and provenance ([source worker boundary](mcp-source-worker-boundary.md))                                                                                                                                                   |

A head is the row `loom.memory FINAL` would serve: a commit replaces it only when its
version is not older, as `ReplacingMergeTree(version)` decides. Holding the row
keeps every one of the write paths that build `loom.memory` rows unchanged
(`server/memory/store/rows.py`): they all reach the commit through the one insert
funnel, `insert_memory_versions`. The row keeps ClickHouse's precision (whole-second
naive UTC datetimes, Float32 confidence), so a read from Postgres returns what a read
from ClickHouse would.

A stored row (a head, or a revision's payload) may leave out a field at its
`loom.memory` default, the ones a first version may leave unset
(`rows.FIRST_VERSION_DEFAULTS`, `pg_memory.SPARSE_DEFAULTS`): every reader takes a
missing field as that default, `decode_row` in Python and `coalesce` (or a test that
holds for NULL) in SQL. Every other field is always stored, a default-valued one
included. A commit stores each row without the fields at their default
(`pg_memory.sparse_row`), which keeps it smaller: most of a row's fields hold their
default, and every stored field repeats its name. A writer that changes a stored row in
place (a redaction) merges fields into it, and may store a field at its default.

A head's identity, id, version and content hash are its typed columns, and every head reader
lays them over the stored row (`head_row`, `pg_memory.decode_head`), so it serves the same
row whether `row` repeats them or not. `memory_current` leaves a fifth of each page free
(`fillfactor` 80, `039_memory_current_fillfactor.sql`), room for the new version of a head's
update on the head's own page.

A stored row always carries `requires_review`, including false. When that field
is absent, decoding treats a proposed or rejected row as requiring review. Keeping
false explicit lets an ordinary rejected fact remain correctable without clearing
the review requirement of a proposal.

A memory id is not unique within an org: a namespace restored from another's snapshot
keeps the memory ids under newer versions. Every head read by id therefore names its
namespace (`reads.get_by_id`), and an op addressed by the id alone (`memory.get_by_id`,
`memory.update_by_id`, `memory.verify`) first finds the one namespace holding a live
head of it that the caller can reach (`id_namespace.namespace_for_id`). It answers not
found when the caller reaches more than one, counted by namespace access, so also when
its own-user read scope hides one of the copies, and when the grant of any holder could
not be read (the request is then the server's failure). A namespace restored into itself
under another agent holds the id under a second key; an op by id then acts on the newest
head holding it, so such a copy is addressed by its key. `memory.redact` names a
version, which only one row holds, and acts on that row's key.

Mutable delivery progress lives in `loom.memory_deliveries`, apart from the revision
payloads, so clearing a target never rewrites a revision's content.

### Usage counters

The usage fold raises a memory's `evidence_count`, `recall_count` and `last_recalled_at` in
`loom.memory_usage_counters`, keyed as `loom.memory_usage_totals` is, and never rewrites or
locks a head for them (`pg_memory.fold_usage`). Each batch folds both stores, each whatever
the other does: a failure of either fails the pass and holds the watermark and the saved
cursor, so the next pass, or a new leader starting from that cursor, folds the batch into
both again. The fold writes no `loom.memory` row: ClickHouse's readers take the three
counters from the row and the usage totals themselves (`server/core/usage_counters.py`).

A counter row lags its totals by one fold pass. The totals' `bumped_at` is the time an
event reached ClickHouse, so an event that lands late (a flush requeued while ClickHouse
refused inserts) is folded on the next pass too. A heads read under the Postgres authority
serves the row as it stands, `memory.get`, `memory.bulk_get` and `memory.list` by score
among them: their head statement reads the counter row, and no ClickHouse read of the totals
follows it. The score list orders its page by those counts. The newest-first `memory.list`,
`memory.outcome` and a merge's read of the row it absorbs into raise the row's counters to
the totals (`usage_counters.raised`) and do not lag.

A totals row a ClickHouse replica shows later than `usage_fold_visibility_lag_seconds`
after its stamp is behind the fold's watermark when it appears
([usage counters in ClickHouse](clickhouse.md)). The `usage_reconcile` worker, which runs
under the Postgres authority only, raises such rows. Once a
`usage_reconcile_interval_seconds` (a day) it walks `loom.memory_usage_totals` one key
slice of one org a step and checks the memories whose newest totals row was stamped in a
window that ends at the fold's saved cursor: a row past that cursor is still the fold's to
read. The window starts one interval before the previous walk's start or the end of its
window, whichever is earlier, so a row that appeared up to one interval late is checked by
one walk or the next, however long a walk takes. The walk sends each chunk to
`fold_usage`, which reads a memory's head only when its counter row is short, and `raised`
in its pass outcome counts the rows written. A non-zero `raised` means rows appeared later
than the lag, or an org returned to work within the window after the fold passed its rows
while it was refused. A row that appeared more than an interval late, or whose org stayed
refused longer than the window, is raised by its memory's next usage event.

A read that serves a head's counters or builds a revision from a head takes the greater of
each counter and the head's own: it reads the counter row beside the stored row, which
Postgres sends unchanged, and takes the greater in Python (`pg_memory._counted`). A read
that picks one head of a key or id among several copies joins the counters after the pick
(`pg_memory._counted_pick`), so a read costs one primary-key lookup more per head it serves,
whatever the row's size. A republished revision sends its row as committed, a cleared one
the head's stored row; ClickHouse's readers raise its counts to the totals, as for any
`loom.memory` row. The write paths' head reads take the counters, so a revision built from
a head carries them into its row and into `loom.memory`. The commit's lock, a
redaction, which rewrites the row in place, the restore reconcile's page of every head
(`pg_memory.head_page`) and a republish take the row as stored. The fold never creates or
raises a counter row for a memory with no live head. An erasure deletes a namespace's
counter rows, and in a user's scope those of each memory id it removed, locking them in key
order as the fold does. A fold that raced the erasure can add one back after it; the sweep
of the id's deletion evidence deletes that row (`pg_memory.sweep_erasure_evidence`).

### Revision metadata

A revision keeps its key (`agent`, `session_id`, `memory_key`), `status`, and its
redaction's time and reason in typed columns beside its payload (`row`). A trigger sets
them from `row` whenever a writer of any build sets it, each falling back to the
`loom.memory` column's default for a field `row` leaves out, and keeps them when `row`
is cleared, filling any still NULL from the payload being cleared. A revision written
before the columns existed has them NULL and its payload in place, so a reader takes
each from the column or, when it is NULL, from `row` (`pg_memory._meta`); the migration
rewrites no revision. Every reader of the journal but the profile reach (below) matches
on that metadata and reads `row` only for a revision's content, which may be NULL:

- an old version (`namespace.rollback`'s reinstated rows, `revisions_at`) is then
  ClickHouse's `memory_versions` row of the same key, served scrubbed when the columns
  say it is redacted, so a redaction ClickHouse's scrub has not reached yet is never
  served; a revision the journal no longer holds (erased) is not served;
- an admission's gap with such a revision is not cleared from the journal: the write
  reaches its verdict again on peers read anew;
- a redaction marks such a revision's columns, and ClickHouse's scrub reaches its text.

A profile revision keeps its payload for good: a redaction's reach into the profiles
folded from the memory matches on `row`, which the partial index
`memory_revisions_profile` serves.

Every commit sets a revision's payload; only the payload clearing pass clears it.

Sixteen maintenance indexes do not lead with `org`: `memory_deliveries (lease_until)` and
`knowledge_deliveries (lease_until)` `WHERE NOT settled` (the lanes' and the knowledge
delivery worker's queues across tenants), the same two `WHERE settled`,
`jobs (kind, org, lease_until)` (the claim's scan of a kind's orgs),
`memory_held_writes_queue` (the held write admission's queue across tenants),
`audit_outbox (due_at)`, `idempotency (expires_at)`, `erased_memories (erased_at)`,
`erased_documents (erased_at)`, `knowledge_jobs (updated_at)`, `jobs (kind, finished_at)`,
`jobs (kind, created_at)`, `erasure_ledger (requested_at)` and
`memory_held_writes (verdict_at)` (the sweeps), and `memory_revisions_payload` (the payload
clearing pass across tenants). All sixteen are local to a Postgres database, and a tenant's
rows are still found by their primary keys.

### Payload clearing

With `LOOM_PG_PAYLOAD_CLEAR_ENABLED` (off by default), the `pg_payload_clear` worker
clears the payload of a revision every ClickHouse backup a restore may use holds, keeping
its metadata. The journal then stays the size of its metadata, plus the payloads of the
last horizon, of the profile revisions, of revisions still owing a delivery and of
versions ClickHouse lacks, while ClickHouse's `memory_versions` serves the old versions'
content.

- **When a revision was delivered.** A completion that empties a delivery more than
  15 minutes after its revision's commit sets the revision's `delivered_at`, in the
  same statement that deletes or settles the delivery; one within 15 minutes leaves the
  journal untouched. A revision's delivery time is therefore at most
  `coalesce(delivered_at, committed_at)` plus 15 minutes; a build without the stamp
  breaks that bound for what it delivers late, which
  [rolling-upgrade rule 43](rolling-upgrades.md#the-rules) waits out.
- **What is cleared.** A pass clears a revision when all of these hold:
  - its delivery time is past the horizon;
  - it has no delivery row: a parked or repaired delivery, and a settled one until the
    retention worker sweeps it past the insert bound, keep the revision's payload;
  - it is not a profile revision;
  - `loom.memory_versions` holds its key and version with the same `memory_id` and
    content hash, read with sequential consistency. A redaction keeps the hash, so a
    redacted revision is cleared too.

  A version ClickHouse lacks is counted (`missing_in_clickhouse` in the worker's
  outcome) and kept. The pass reads the partial index `memory_revisions_payload` in
  delivery order from where the last pass stopped (its cursor in `loom.worker_status`,
  so a new process or colour continues it), a batch of `LOOM_PG_DELIVERY_BATCH_ROWS` at
  a time, until one comes back short or half its deadline has gone. It clears with
  `FOR NO KEY UPDATE SKIP LOCKED`, so a revision a redaction or an erasure holds is left
  for a later pass.

- **The horizon** is `LOOM_PG_PAYLOAD_RESTORE_HORIZON_MINUTES`, never under
  `LOOM_CH_BACKUP_INTERVAL_MINUTES` plus 60 nor under the insert bound plus 60.
  At 0 (the default) it is twice the backup interval plus 60. Both settings are LIVE and
  read at each pass. A process clears nothing until it has adopted the deployment's
  overrides. Why the horizon covers a restore, and the restore runbook that stops the
  pass first, are in
  [backup and recovery](../operations/backup-and-recovery.md#the-postgres-journal-and-a-clickhouse-restore).
- **After a restore.** A delivery of a cleared revision that is still its key's head
  sends the head's row from `memory_current`, the same version, so `loom reconcile`
  sends again every head ClickHouse lacks or holds older. A cleared revision since
  superseded has nothing to send: `loom reconcile` leaves it out of its holds, and a
  delivery that still reaches one (held as a pass cleared it) parks at its claim
  ([delivery](#delivery)).
- **Knowledge documents** are not cleared here: a document's superseded versions live
  only in ClickHouse once its delivery is swept.

### The journal and the vector stage

`loom.memory_journal`, `loom.memory_journal_floor`, `loom.memory_vector_stage`,
`loom.memory_redactions` and the deliveries' `committed_at` (nullable) and `isolate`
columns come with migration 042, and no build writes them yet: their erasers and the
redaction ship first, so a build serving beside their first writer leaves no row of it
behind.

The journal holds each commit's payload, which only a redaction rewrites, partitioned by
the hour of `committed_at` (`memory_journal_YYYYMMDDHH`, UTC) with no default partition,
so a commit whose hour has no partition fails. The `pg_journal_partitions` worker, which
runs under the Postgres authority only, keeps the partitions of the current hour and the
48 after it, on the Postgres clock, each with insert-triggered autovacuum off
(`autovacuum_vacuum_insert_threshold = -1`): its inserts alone start no vacuum, while
the dead rows a redaction or an erasure leaves still do, and the anti-wraparound vacuum
still freezes it. It creates each as a table and attaches it in one transaction under
`lock_timeout = '100ms'`. `ATTACH PARTITION` takes a lock no read or write of the
journal waits on, where `CREATE TABLE ... PARTITION OF` takes one that every statement
on the journal queues behind while it waits. A refused partition is tried again at the
next pass, 10 s later. No foreign key points at the journal, so its DDL locks no other
table. Each pass reports how far ahead the partitions run and how long past the horizon the
oldest one's hour ended, as its adds left them, for the alerts. Caught up, the first reads
between 48 and 49 hours, and with no partition added it falls a second each second, which is
how the alert on refused adds reads them; a pass that cannot read the tables reports
nothing, which the same alert reads as a worker that does not run
([monitoring](../operations/monitoring.md#retention-sweeps)).

A statement on the journal that does not name `committed_at` plans and locks every
partition, so the worker also drops each partition whose hour ended an hour or more ago
and that holds no row: no commit still open stamps a time that old. The detach,
`DETACH PARTITION ... CONCURRENTLY`, takes no lock a read or a write of the journal
waits on, then waits for every transaction that could still see the partition; one whose
wait timed out is finished by `DETACH PARTITION ... FINALIZE` at a later pass, before
any other detach begins, since Postgres refuses a second detach while one is pending.
The finish waits for every snapshot older than it, so it is retried each pass until a
long transaction ends. The partition is then dropped, or attached again if it gained a
row. Every step waits `lock_timeout = '100ms'` at most, on a session of its own that
holds the partition lock, so a second pass skips the drops. A partition holding a row
stays, and the floor stays empty.

The stage is UNLOGGED: no WAL and no standby copy, so it is empty after a crash or a
failover. A redaction's row records the redacted version and its identity.

An erasure page deletes the journal, stage and redaction rows of its memories in its
transaction ([erasure](#erasure)). The residue census counts each table by `user_id` or
namespace. The in-use check reads the stage and not the journal, since each journal row
has its revision, which it reads. It leaves out the redactions too, so a redaction does
not hold its namespace in use. A redaction scrubs the same versions in the journal's
payloads as in the revisions, and deletes the staged vectors of every version it scrubs,
in its transaction ([redaction](#redaction)). An org's deletion walks each table, and a
cell's org triggers guard the journal through its parent ([cells](cells.md)).

### Content keys

A stored memory row, a head's, a revision's or a journal payload's, holds its content
either plain or sealed. A sealed row keeps its metadata plain and replaces the fields a
redaction clears (`value`, `value_json`, `evidence`, `rejection_reason`, `entities`,
`concepts`) with `enc`, their JSON as AES-256-GCM ciphertext, and `value_len`, the
longer of `value` and `value_json` in characters, for the head filter on
`max_value_chars`, which runs in SQL. The key is one random 32-byte row of
`loom.content_keys` per memory in its namespace (`key_id` is the `memory_id`): a
namespace restored from another's snapshot keeps the memory ids, and its rows are sealed
under its own keys. The table is hash-partitioned by `org` into 64, so an org's keys
share one partition.

Every reader of a stored row selects the row's key beside it, in the same statement, and
opens the row in Python (`server/memory/domain/content_keys.py`); a sealed row read
without its key fails the read. A row lock that waited on a commit returns the row that
commit wrote, while the key subquery still reads the statement's snapshot, taken before
the commit inserted the key: a read that locks heads selects again, under the lock, the
key of each sealed head that came back without one (`pg_memory._with_keys`). A statement
that reads content in SQL reads it from a plain row only and takes a sealed row whole to
open it: the length filter reads `value_len`, a guidance read takes a sealed procedure's
whole body, and a redaction removes the ciphertext as it clears the fields. The delivery
claim opens a row before its ClickHouse insert, so ClickHouse rows stay plain.

An erasure page deletes, in its transaction and after its rows, the key of each of its
memories that no head or revision still holds ([erasure](#erasure)): a user's page leaves
the rows of a memory's other identities, and their key with them. The decision purge
(`pg_memory.delete_pg_memory_keys`, [decision lineage](decision-lineage.md#purge)) does
the same in the transaction that deletes its memories' rows, with the same statement
(`pg_followers.DELETE_CONTENT_KEYS_SQL`). The deleted key stays in its partition's dead
row until the partition is rewritten, and in the base backups and WAL archived before
then: the ciphertext left in freed pages, the WAL and base backups is unreadable once
that rewrite has run and those backups and WAL have expired. An org's deletion deletes
its keys after every table a sealed row lives in.

No build writes a key or a sealed row, or rewrites a key partition, yet: the readers and
the erasure come first. Knowledge payloads, replay answers and the requests of [held
writes](#held-writes) are not sealed yet.

### Rejected layouts

- **A typed table of every `loom.memory` column.** Each new column would be written
  twice and the two schemas would drift; the JSON row is the row the funnel already
  checks (`check_memory_rows`).
- **Postgres heads with content in ClickHouse.** Every point read would need a second
  lookup, and ClickHouse would stay on the write path.
- **A lock per namespace held across the conflict check.** It would hold a database
  connection, or a transaction, across inference and a ClickHouse query.

### A database per tenant

Tenants share one schema in one database per Postgres unit, every key and tenant index
led by `org`; a tenant that needs isolation gets a [cell](cells.md) of its own, not its
own database. A database per tenant was weighed by what each of its costs grows with:

| Cost                  | One database per tenant                                                                                                                                                                                                      | Shared schema                                                  |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| Connections           | a connection reaches one database ([Postgres](https://www.postgresql.org/docs/16/manage-ag-overview.html)); a pool per tenant per process: tenants × processes × 20 server connections at a pooler's usual default pool size | one pool per unit                                              |
| Change capture        | a logical slot decodes one database ([Postgres](https://www.postgresql.org/docs/16/logicaldecoding-explanation.html)): a slot and a walsender per tenant, each reading all of the WAL                                        | one per unit                                                   |
| Vacuum and wraparound | 3 autovacuum workers by default for the whole cluster, a launch per database per naptime, a `datfrozenxid` horizon per database ([Postgres](https://www.postgresql.org/docs/16/routine-vacuuming.html))                      | one set of tables                                              |
| Migrations            | applied once per database; a boot's advisory lock covers one database, a partial run leaves tenants on different schemas                                                                                                     | one transaction per file                                       |
| Isolation             | none: the WAL, buffers, IO, checkpoints and vacuum workers are the cluster's ([Postgres](https://www.postgresql.org/docs/16/manage-ag-overview.html))                                                                        | the same; a separate unit isolates                             |
| Moving a tenant       | one `pg_dump` of its database                                                                                                                                                                                                | out of scope ([cells](cells.md#operations))                    |
| Erasure               | `DROP DATABASE`, fast, but not in a transaction and refused while a slot uses the database ([Postgres](https://www.postgresql.org/docs/16/sql-dropdatabase.html)); backups and archived WAL keep the data either way         | delete by `org` under the scope's refusal and generation locks |

Its one advantage, moving a tenant with one dump, does not pay for the rest, and it
isolates nothing a shared database does not. A schema per tenant has the same
migration and catalog costs, and a transaction pooler refuses the `search_path` it
needs per connection. A dedicated database on a shared cluster for a regulated tenant
shares that cluster's WAL, IO and backups; a cell of its own does not.

### Postgres branching

Copy-on-write branches (a snapshot of the volume, a new Postgres on it in seconds)
were weighed for each place a copy of the authority is made:

| Use                                                      | Verdict                                                                                                                                                                                         |
| -------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The authority itself                                     | not a dependency: Loom runs on any Postgres 16+, and a new branch has one primary and no standby                                                                                                |
| Integration tests                                        | `postgres:16` and `postgres:18` containers with a synchronous standby, started per run, needs no account or network and tests the standby a branch lacks                                        |
| Restore in quarantine                                    | a copy at a recovery point that erasures are applied to before it serves: a Managed Postgres fork or a recovery cluster under the HA manager does it; a branch is a faster way to make the copy |
| Rehearsing a cutover or a migration on production's data | the strongest use: a full-size copy in seconds; it holds production data that later erasures do not reach, so it lives only for the rehearsal; a point-in-time fork is the same on any Postgres |
| A preview per pull request                               | not on production data: a copy per change multiplies what an erasure must reach                                                                                                                 |

So a branch is an optional way to make the copies these procedures need, never a
condition of them.

## The write path

```mermaid
sequenceDiagram
    participant W as memory.set
    participant P as Postgres
    participant B as publication batch
    participant C as ClickHouse
    W->>P: read the head (memory_current)
    W->>P: capture generations (published watermark)
    W->>W: embed
    W->>C: peer scan (nearest vectors)
    W->>P: the peers' heads, then the verdict
    W->>P: commit: refusal locks, erasure and refusal checks, judge (generations, heads), gap check, head recheck, guarded write (generation, head, revision, delivery, idempotency)
    P-->>W: committed (seq, lease token 1)
    W->>B: rows, audit rows, search document (the write answers)
    B->>C: one insert per table for every commit queued
    B->>P: clear the delivered targets
```

1. **Read.** The handler reads the key's head from Postgres
   (`memory_repo.get_by_key`, `get_by_id` and `memory_rows_by_identity_keys` read
   Postgres under this authority; an `as_of` replay reads ClickHouse's history).
   Guards (lock, pin, blacklist, char limit) run as on the ClickHouse authority.
2. **Capture.** The admission captures the policy generations and the namespace's
   published watermark: the last revision number below which every revision's memory
   row and search document are in ClickHouse, a parked revision's left out and a stub's
   document counted as in (`pg_memory.capture`), read from the index of the deliveries
   still owed ([search](#search)). Nothing waits here.
3. **Verdict.** The embedding and the conflict check run outside any transaction.
   Under this authority `memory.set` fetches its peer rows itself
   (`conflicts.peer_rows`: the writer's peers in `_writer_scope`, its user's rows when it
   names one, and every pinned one)
   and passes them to `check_on_commit`, so a later round can add to them. ClickHouse
   ranks the namespace's vectors; the rows of the peers in the writer's scope are then
   read from their heads (`pg_memory.heads_by_keys`), not from `loom.memory`, which
   trails them. The pinned peers outside that scope are ranked by a statement that
   joins their `loom.memory` rows to their vectors, and a read that passes 2,048 vectors
   without enough live peers takes the one-statement join, as under ClickHouse. A head
   that moved after the capture is a revision of the gap the commit examines (below).
4. **Commit.** A commit by a writer who is not a person whose rows the whole namespace
   would be served first takes the organisation's policy generations
   (`pg_memory.policy_generations`, unless the write's admission already holds them),
   then reads the namespace's review rule from ClickHouse
   ([the review rule](security.md#the-review-rule)), before the transaction and with no
   lock held. The transaction holds those generations (`check_policy`): a rule changed
   after the read moves one. A write whose admission captured them (`memory.set`) starts
   over from its guards; a commit that took them itself answers 503
   `ADMISSION_CONTENDED` for its caller to send again. A commit whose rows would serve
   content then reads the namespace's required regression suites from Postgres, also
   before the transaction
   ([a required suite](regression-suites.md#every-write-of-a-memory-row)); a commit of
   tombstones, rejections or proposals reads neither. Then one transaction
   (`pg_memory.commit_versions`), locks taken in one order (the namespaces' refusal
   locks and the users' `user_erasure` locks, tried together in one statement; then the
   users' refusal locks, sorted, shared except a forget's user scope, which it takes
   exclusively; then the policy scopes' advisory locks, sorted and shared; then heads by
   key; then generation rows by `(org, scope)`; then the [held writes](#held-writes) whose
   base it moves or whose verdict it records; then deliveries by seq; then the idempotency
   key's row; then the orgs' `loom.org_usage_counts` rows by org; then a forgetting commit's
   held writes, by `(org, held_id)` in each of its two statements). The generation rows and
   every lock after them but the held writes are taken by the commit's one write statement
   (below) and held through the COMMIT after it. A commit that may move a held write's base,
   or records an admission's verdict, takes the generation rows in a statement of their own
   and then those held writes, both before its write statement ([bases](#held-writes)); a
   forgetting commit takes the held writes it supersedes after that statement, and only when
   a write is held to its key. A commit of one namespace whose statement misses keeps its
   row while it judges again, without waiting for a head (below). A namespace's first commit
   inserts its generation row one statement earlier. The namespace and `user_erasure` locks
   are not waited for: only an erasure page takes them exclusively, and while one holds or
   waits for one of them the commit answers 503 POSTGRES_UNAVAILABLE at once
   (`refusals.RefusalLocked`). No commit takes the organization's refusal lock: erasure
   pages order among themselves on it ([erasure](#erasure)). Each later lock is waited for
   at most `LOOM_PG_COMMIT_LOCK_TIMEOUT_MS`:
   - the policy scopes are held shared to the commit (a blacklist or access change
     takes them exclusively, after the commits holding them and before the ones queued
     behind it), then their generations are read, in a statement of their own, and
     compared: a change since the capture sends the write back to its check;
   - before the commit judges (below): a row of a memory erased since its read answers 404
     ([erasure](#erasure)), then a verdict that links one sends the write back to its
     check. The refused-value check reads here too and its answer is held
     (`pg_memory._held_refusal`): 503 for an unfinished erasure that may reach the
     namespace, else 422 `forgotten` for a value a forget or an erasure refused. A
     commit that holds an answer takes no generation and checks no gap: it judges, is
     admitted over the heads it locked (below) and is then told the held answer, before the
     head recheck, so a write the review rule forbids answers the rule's 403 whether or
     not its value is refused, as `checked_write` orders the two under the ClickHouse
     authority. An erasure's Postgres step and a forget take the refusal locks
     exclusively before they write what these reads see, so those locks order the reads
     and need no generation row;
   - the commit judges in one statement (`pg_memory._JUDGE`): it reads each namespace's
     generation at the statement's snapshot, with no row lock, and locks the head of each
     checked key in key order: each written key, and each guard key, whose head the
     admission read only to authorize another row's write (`Admission.head_keys`). A head
     lock that waited for another commit returns the head that commit wrote, whose seq is
     past the generation read. When every checked key has a head, the commit then reads the
     generations again in a statement of its own, the heads held, so a write that waited for
     a head does not miss for it. When a key has none, nothing holds it, and a newer
     generation could hide a head created since: the write misses and the commit judges
     again. When a generation had moved past the captured one, the rows committed in the gap
     are read in this transaction and the admission's gap check runs on them
     ([admission](#admission-under-concurrency));
   - each written key's head, locked by the judgement, is rechecked against the row the
     write read: never a delete, a pin, a lock, a status or a redaction the write did not
     see. A `memory.set` or `memory.bulk_set` that found no live row is held to the
     tombstone it read, if any: a tombstone since, which its version would land under, sends
     it back. A plain write of either op may find a newer value there: of two unconditional
     writes of a key, the newer version wins, as in ClickHouse. A newer version that keeps
     the value of the live row the write read (a copy such as `memory.apply`'s label) sends
     back a write that changes that value, which would land under it
     ([write fence](memory-architecture.md#lifecycle)). A write of either op that
     restates a pinned row with no `if_match_sha256` (a pin or a plain write) keeps the pin
     and is held to the value and pin it read, so restatements do not refuse each other. A
     `memory.set` with `if_match_sha256`, a pin of either op that changes the value or adds
     the pin, and every write that commits over the heads it read
     (`insert_versions_over_heads`: a revision, a delete, an unpin, an Undo and the conflict
     resolver among them) are held to that very version (compare-and-set). A writer of
     `insert_versions_over_heads` that read no head is held only to there being no live
     head, so a tombstone committed since does not send it back. When the recheck fails, a
     `memory.set` or `memory.bulk_set` starts over, a `memory.delete_version` handles it as
     [lifecycle](memory-architecture.md#lifecycle) describes, and any other write answers
     503 `ADMISSION_CONTENDED`;
   - with these rechecks, the compare-and-set orders a conditional `memory.set`, a pin and
     a `memory.delete_version` (its tombstone, and a row it copies back above it only over
     that tombstone) against the other writes of the key. A writer that takes the key's
     write lock holds it in its own process alone: none takes a Keeper lease for its key,
     and the head's row lock orders the writes of two replicas ([rolling-upgrade rule
     151](rolling-upgrades.md#the-rules)). A key with no head has no row to lock, and its
     writers are ordered by the namespace's generation row, which a write takes only at
     the generation its commit judged (below). A delete of `memory.apply` is a
     `memory.delete` held to the version the call resolved: the recheck is its whole
     check, so it takes no key lock and owes no `memory.delete_version` check;
   - before that recheck, the rows are admitted over the locked heads
     (`admission.admit`): the pending-content permit, then the namespace's review rule
     read before the transaction, which refuses new shared content from a writer who is
     not a person with 403 `AUTH_INSUFFICIENT`, then the required suite's answer read
     before the transaction, which refuses new served content under a covered key with
     409 `CHECKS_REQUIRED` and nothing committed;
   - one statement (`pg_memory._WRITE`) locks each namespace's generation row where it
     still holds the judged generation and, only when every one does, advances them by
     the number of rows, upserts the heads, inserts the revisions and their deliveries,
     marks the idempotency key, if any, `committed` with the revisions under its lease
     token, and adds each org's change in live heads to `loom.org_usage_counts`
     ([usage](org-quotas.md#usage)). When a commit landed in one of the namespaces since
     the judgement, the statement writes nothing but keeps the generation rows it
     locked: Postgres keeps the lock on a row that fails its recheck after a wait. A
     commit of one namespace then judges again in the same transaction holding its row
     and heads, taking each head with `NOWAIT`: no other commit moves a row it holds, so
     its next write lands, and it never waits for a head while holding the row. When
     another transaction holds a head, and for a commit of several namespaces, which
     could deadlock holding one row while it waits for another, the commit rolls back to
     a savepoint taken before its judgement, letting go of the heads and generation
     rows, and judges again, so a try that waits takes heads before generation rows. A
     commit still missing after `LOOM_PG_ADMISSION_DEADLINE_MS` answers 503
     `ADMISSION_CONTENDED`.

   Four writers of what those reads see take no refusal lock: registering an erasure, its
   ClickHouse capture (`erasure.store.refusals._capture_source`), the copy back from the
   refusal twin after a Postgres restore (`erasure.store.refusals.copy_twin`) and an
   instance import (`cli.instance_import._write_refusals`). The capture runs while the
   erasure's ledger row is open, which the 503 covers. A user erasure registered after the
   commit's read may refuse a value the commit lands for another identity, which the erasure
   does not remove (it removes the user's rows and the consolidated rows they fed), and an
   import may refuse a value a commit running alongside it lands. Either way the commit
   counts as made just before that writer: the refusals stop later writes of the value and
   remove nothing the commit wrote.

5. **Publish.** The writer hands the committed rows, their audit rows and the search
   document it built to its process's publication batch ([publication](#publication)),
   which inserts them into `loom.memory` (whose materialized view keeps
   `loom.memory_versions`), `loom.audit_log` and `loom.memory_embeddings` together with
   every other commit queued, and clears those targets under each commit's lease token.
   A `memory.set` of a key with no live head (a new key, or one deleted since) that
   states no relations and is not `high` answers once the commit returns
   ([publication](#publication)); every other writer, `memory.bulk_set` included, waits
   for its flush, so what follows it reads its rows in ClickHouse, and answers 503
   `PUBLICATION_PENDING` with `committed: true` when the flush fails or its lease
   (`LOOM_PG_REQUEST_LEASE_SECONDS`, less `LOOM_PG_LEASE_MARGIN_SECONDS`) runs out
   first.

The transaction does no inference and no ClickHouse query. A write that failed before
its commit wrote nothing; one cut off after it is durable and its delivery is finished
by someone else ([delivery](#delivery)).

`memory.bulk_set` follows the same steps for a batch: it captures before its existing
lookup, commits every row in one transaction with each key's head rechecked, and gives
only the rows with a vector the search-document target.

### Pooled connections

A pooled connection's release sends nothing to the server unless a transaction was left
open, which it rolls back. Loom's own statements leave no pooled session state past their
transaction: a session-level `SET`, advisory lock or `LISTEN`, or a `WITH HOLD` cursor, runs
on a connection outside the pool. The one such connection Loom reuses is a source write's
lock session, after `pg_advisory_unlock_all` ended its locks; each hold sets its timeouts
again. `tests/unit/test_pg_pooled_session_state.py` counts these statements in each file; it
does not see a `SET` built elsewhere and passed by name, and a temporary table without
`ON COMMIT DROP` and an SQL `PREPARE` are left to review. The driver turns `jit` off for its
type lookups and restores the session's value after them; every Loom session starts with
`jit` off, so neither changes it.

Since a release sends nothing, a checkout costs no round trip, and the cost of a request's
Postgres work is its statements. A request's `Server-Timing` `pg` metric and its ledger
row's `out_pg_statements` and `out_pg_elapsed_ms` give the statements it ran on pooled
connections and their time, each from send to answer as the driver measures it. The ledger
row's `out_pg_wait_ms` is the request's time getting a pooled connection: the wait when the
pool runs out, and opening a connection when the pool replaces one that idled out or
expired; a wait that got none counts too. A cursor's statements and those on a connection
outside the pool are not counted. The figures cover the request up to its answer, while
`app` is the handler alone; storing the answer under an `Idempotency-Key` for a replay comes
after and is in neither. `pg` can exceed `app`: it counts the key's claim before the
handler, and statements on connections held at the same time each add their own time. A
`/v1/{op}` call sends `Server-Timing` only on success, so a wait that ended in a 503
`POSTGRES_UNAVAILABLE` shows only in its ledger row.

A searchable `memory.set` with no `Idempotency-Key` runs its statements on pooled
connections from four checkouts one after another: the head, the policy generations, the
watermark and the commit. A key, which the SDKs send, adds the claim of its row.
`tests/integration/test_pg_authority.py` pins both counts. A definition, a non-searchable
type or a high-sensitivity row skips the watermark read. A connection's first run of a
statement can add the driver's type lookups, whose time the statement's own time also
includes, so `pg` and `out_pg_elapsed_ms` count it twice. The namespace's first write, a
catch-up of a watermark far behind, a commit that lands in its gap and a restart after the
head moved add their reads, and the publication flush runs its own statements outside the
request.

### Publication

A ClickHouse insert of a version row is a fenced `INSERT … SELECT FROM input()`, which
ClickHouse cannot buffer ([batched inserts](clickhouse.md#batched-inserts)), so one
insert per write is one part per write. Each process therefore batches its commits'
publication itself (`server/memory/store/pg_batch.py`). A flush sends every commit
queued since the last one, whatever its namespace and org: one insert into each of
`loom.memory` and `loom.memory_embeddings`, split into blocks of at most 100 months of
`created_at` (ClickHouse Cloud pins `max_partitions_per_insert_block` at 100), and one
batched insert of the audit rows into `loom.audit_log`, then one Postgres transaction
clearing what landed. The month of `created_at` is the memory tables' partition key on a
deployment created under the ClickHouse authority; one created under this authority has none
([partitioning](clickhouse.md#partitioning-and-ttl)). Flushes start at most 1000 /
`LOOM_PG_PUBLISH_INTERVAL_MS` (250, so 4; capped at half `LOOM_PG_PROJECTION_WAIT_MS`) a
second on average, up to a second's worth (at least one) at once: a process that writes now
and then sends each write at once, and a busy one sends at most that many inserts a second
into each table. An insert makes a part for each partition its rows span, so the memory
tables get from writes 4 parts a second for each serving process (every web worker of every
replica, and the workers' process), and on monthly tables for each month of `created_at`
written, at the default, whatever the write rate; a flush's retirement of old vectors
(`OLD_VECTORS`), its second send of documents refused over a moved head, and a refused flush
sent again commit by commit add their own.

Measured, for merges alone: merges kept up with the parts per-process flushes make in
two-minute bursts, up to about five busy processes' worth. One leased publisher loop per
cell would replace those flushes only if merges fell behind (a table's active parts piling
up while processes write, and not merged down after); at what was measured it is not needed.
On one ClickHouse node, flush-shaped inserts with no server (about five busy processes at
the default pace) made two-minute bursts of about 21 new parts a second into one partition
of each memory table, peaking at 58 active parts, and merges brought the peak down to 9
within 30 seconds; 16 single-worker serving processes at 8 `memory.set` a second made at
most 7.9 new parts a second in each memory table. This settles merges only, not whether
every flush publishes under load. Not measured: such a load held past two minutes, past
about five busy processes, a cluster, `audit_log` past the 15.4 new parts a second the
16-process fleet run gave it, and a flush of updates to keys of older months, which also
makes a part in each older month it spans, since an update keeps its key's `created_at`. The
runs, their figures and the series left out are in
[results](../benchmarks/results.md#memory-at-scale).

The search document is built, and its vector computed, by the writer before its commit,
as on the ClickHouse authority; until its flush it is held in the writer's process, and
Postgres stores no vector. A process that stops before its flush loses the document, not the
write: a publication lane takes the delivery once its lease runs out and embeds the
revision's text again ([delivery](#delivery)). The shutdown drain sends what is queued
first. A flush sends a document only while its key's head still serves it: the revision it
was built from, or a newer copy of it with the same content (a pin, a touch, a conflict
mark) whose own delivery owes no document, onto which the flush carries the writer's vectors
with the copy's columns and version, so the text is not embedded again. One deleted,
rewritten or redacted since has its own retirement or document, which this one would land
live above. The flush ends its writer's lease on such a delivery at once
(`pg_memory.hand_over`), and on every delivery of a commit ClickHouse refused, so the
publication lanes, or a search waiting at its barrier, build the document from the head or
settle it without waiting out the lease. A flush that got no answer ends no lease: an insert
of it may still be running.

The flush reads the heads before it sends, and the send admits a document only while the
head it finds under its lock has the document's content and status. A document the send
refuses, because its head moved between the read and the send (a conflict mark changes
the status), has its head read once more, durably. Onto a copy as above the flush sends
the document a second time; any other head, a second refusal or a read that fails sends
nothing more, and the delivery is handed over. A second send that fails holds back only
the commits whose document it carried: what the first send landed is cleared, a commit
of a send ClickHouse refused is handed over, and one of a send that got no answer keeps
its lease. A flush with no document refused makes neither that read nor that send.

A fenced send treats any error after it passed its refusal fences (a timeout, a late start,
a ClickHouse refusal, even a refusal known to precede the send) as one that may have started
the insert, so it leaves its fences to expire, about 142 s at the defaults, and logs the
error that left it uncertain. A write that meets a stripe left to expire takes another
stripe of that scope. A deletion of that scope that meets one waits for it as for a write in
flight until the stripe has gone unrenewed past its holder's block deadline, about a minute
at the defaults. From then the deletion releases what it holds, so writes are not held back
meanwhile; when the stripe expires within its wait it waits for that and takes everything
again, and otherwise a forget answers 503 with `retry_after_s` and an erasure step fails
without spending one of the saga's attempts.

A flush takes no fence. Its memory rows, search documents and old vectors' retirement are a
delivery's sends (`refusals.publication(delivered=True)`), and so are the publication
lanes': each takes the refusal locks, rechecks the heads for a search document and checks
the refusals in its Postgres transaction, and sends its insert inside it. Its delivery lease
bounds the send (`pg_lease.leased`), and an erasure waits that lease out before
`memory.refusals.delivered` captures what it landed ([erasure](#erasure)), as the decision
purge does before its ClickHouse deletes; a delivery's send outside a lease raises before
any refusal lock or insert. A flush sends its search documents alongside its memory rows,
and after them only when one of its commits has a stub document, which the embedding worker
fills by the head ClickHouse holds. Each commit a flush leaves to the publication lanes is
logged with the stage and the cause that left it. The runs are in
[results](../benchmarks/results.md#memory-at-scale).

The server logs one warning for each memory write or deletion that these fences refused,
`lease_writes: admission refused: kind=<kind> fence=<id> waited_s=<s> side=publish` for a
write and the same with `side=delete passes=<n> slept_s=<s> restarts=<cause>:<id>,…` for a
deletion, and one for each deletion that released what it held and took it again,
`lease_writes: deletion waited again: passes=<n> slept_s=<s> waited_s=<s>
restarts=<cause>:<id>,…`. An erasure whose drain failed logs
`erasure <id> failed at step memory.refusals (transient, will retry, attempt not
counted)`, or `attempt counted`, followed by the fence's kind and id and, for a fence left
to expire, `frees_in_s`. A fence id is `<8 hex>/<n>` for stripe n of a scope and
`<8 hex>/gate` for its gate. The 8 hex characters start the SHA-256 of the scope written as
compact JSON, with non-ASCII characters escaped as `\uXXXX`: `["org","<org>",""]`,
`["namespace","<org>","<namespace>"]` or `["user_id","<org>","<user id>"]`. For example,
`printf '%s' '["user_id","acme","-"]' | sha256sum | cut -c1-8` gives the id of
organization `acme`'s user `'-'` scope. A `side=publish` line always reads
`kind=admission_deadline`: the write waited the whole write limit, 60 s at the defaults,
and sent nothing. What the rest of a line tells:

- A `/gate` id on `side=publish` is a write that a deletion of that scope held back for
  the whole wait. Resending it once the deletion ends is safe.
- A stripe of the organization's or user `'-'` scope on `side=publish` is a scope whose
  32 stripes were all held: by writes in flight, by stripes that earlier sends left to
  expire, whose `fences left to expire` lines name ids with the same 8 hex characters, or
  by stripes of a process that stopped while it held them. A full scope is always named by
  its stripe 0. The organization's write rate, or those sends' `cause=`, is what to look
  at.
- A stripe of a namespace's or a named user's scope on `side=publish`: on the ClickHouse
  authority it is usually a forget whose send was left uncertain. A forget holds all 32
  stripes of the scope its refusal binds (its namespace's at user `'-'`, its user's
  otherwise), and an uncertain send leaves them all to expire, so every write of that
  scope is refused until they do, about 142 s after the forget took them at the defaults.
  The forget's `fences left to expire` line lists those stripes, and its `cause=` says why
  the send was uncertain. Writes of the scope go through again once the stripes expire,
  and nothing needs repair. With no such line on any replica, the scope's own writes in
  flight filled it, and their stripes free as they finish, or a process stopped while it
  held stripes of the scope, and those free at their TTL. Under Postgres a forget takes no
  stripes, so the line reads as for the organization's scope.
- `fence=-` names no stripe or gate. The fence was a memory key's
  (`memory_insert/<sha256>`, taken on the ClickHouse authority only), whose id no line
  prints, held by another write of the same key or left to expire by an earlier send of
  it; that send's `fences left to expire` line counts it in `fences=` and leaves it out of
  `ids=`. Or the admission's last refusal named no fence: that take raced another taker,
  or no take had answered when the wait ended. Writes of one key sent at once, or a slow
  lease store, are what to look at.
- On `side=delete`, `kind=admission_deadline` is a deletion whose wait, 60 s at the
  defaults, ran out while it waited for `<id>`: a stripe a write in flight held, a `/gate`
  another deletion of the scope held, or `-` for a write of one of its keys. A forget is
  safe to resend; an erasure runs the step again, and that attempt counts.
- `kind=left_to_expire` names the fence that an earlier send left, which its
  `lease_writes: fences left to expire: … ids=` line lists with its `cause=`, or that a
  process left when it stopped, which logs no line. The deletion stopped: a forget is safe
  to resend after `retry_after_s`, and an erasure runs the step again without counting the
  attempt.
- `restarts=` lists each time a deletion released what it held and took it again, in
  order, as `<cause>:<id>`, with `-` for a memory key's fence. `restarts=none`, on a
  refused line only, is a deletion refused in its first pass.
- A `cap` restart is a pass that had reached `<id>` when the first lease it took had used
  half its work time, about 28 s at the defaults: it released everything and took it again
  at once. On a `deletion waited again` line nothing needs doing. On a refused line with
  `kind=admission_deadline`, what held `<id>` kept the deletion out for its whole wait:
  writes of the scope for a stripe or `-`, another deletion of the scope for a `/gate`.
  Their rate, or slow sends, is what to look at.
- A `left_to_expire` restart is a fence left to expire that expired within the wait: the
  deletion released everything, slept until it expired, which `slept_s` counts, and took
  everything again. An earlier send's `fences left to expire` line names `<id>` and why,
  or a process that stopped left it, which logs no line.

Only a first write of a key that states no relations and is not `high` answers before
its flush: it has no head of its own to revise and no relations to state, and its entity
projection, which runs beside the answer, waits for that flush itself. A later write of
the key in another session finds it all the same: the same-key reads (`newest_wins`
supersession, the resolver's owed mark for a key held elsewhere, the guard that refuses
a proposal over an accepted fact, and `memory.delete_version`'s check of the chunks the
key's values serve, the deleter's own newer head included) take the authority's heads
(`pg_memory.live_key_heads`). A bulk write's identity dedup finds a keeper of the same
bytes under another key among those ClickHouse holds and those it is still owed
(`pg_memory.unpublished_keepers`, read from the index of the deliveries still owed),
each checked against its head on the authority. A revision and a write with relations
wait for their own flush, since every edge close judges a pair by the rows in
`loom.memory`, and so does a `high` row, whose fence (`fence_high`) rechecks the head in
ClickHouse.

Every commit in a flush is sent under its own lease and token, as its writer would send
it alone, so the guarantees below hold unchanged: the flush runs under the earliest
lease among its commits and sends nothing for a commit whose lease ran out in the queue;
an erasure waits out those leases; a redaction's fence ends them; a target is cleared
only under the commit's token. A flush ClickHouse refuses is sent again commit by
commit, so a row it keeps refusing holds back only its own commit; one ClickHouse does not
answer is left whole to the publication lanes. A commit's stub (`embedding_dim = 0`) goes
only once the commit's rows have landed, since the embedding worker fills a stub by the head
ClickHouse holds: one held back goes on its commit's resend, or the delivery worker builds
the document. During a rolling upgrade a build N-1 that publishes each write alone serves
beside N: both send the same rows under the same leases. N-1's reads of ClickHouse that wait
at the barrier in N (below) do not wait, so until the rollout ends a key's first
`memory.set` answered by N can be missing from them on an N-1 replica for up to one flush.

Read-your-writes: `memory.get` and the other point reads answer from Postgres, current
at the commit. A search waits at the barrier ([search](#search)) for the flush, at most
a flush's wait and an insert after the write, and so do `memory.list`, `memory.history`,
`memory.definitions.disputes`, a `memory.get` or `memory.get_by_id` `as_of` replay and
`namespace.rollback`'s plan. The graph's fences project a write's edges and facts only
while the row holds its value (`graph_holders`):

- A fence on named values (`versions_held`, `edge_holders`) reads the heads in
  `memory_current`, current at the last commit, so it waits for no flush and sends
  ClickHouse no statement; the read is plain ([durable
  revisions](#only-durable-revisions-are-published)).
- An edge close reads the rest of its decision from ClickHouse (`value_ended_at`,
  `projections.end_edges`). Between another write's commit and its flush, a close the
  fence starts ends no edge while the old head in `loom.memory` is live, as a fence
  reading ClickHouse would until that flush. When that head is proposed, expired or past
  its `valid_to`, the close ends the edges at the fence's time, since
  `loom.memory_versions` holds no later version yet.
- Since every close judges a pair by the rows in `loom.memory`, a `memory.set` projects
  its edges after its own flush. A first write that states no relations and is not
  `high` answers at its commit, and its projection waits for its flush up to its lease
  (`pg_batch.own_write_published`); every other `memory.set` waits for its flush before
  it answers. A write whose flush misses its lease, `memory.bulk_set` included, projects
  its edges and facts all the same; until the flush lands, a close another write starts
  can end an edge its value names.
- The fences that join rows to their triple links read `loom.memory` once the request's
  own flush lands or its lease ends (`own_write_published`): when the flush does not
  land they find no row holding the value, as on a write whose publication is pending.
  They read any other write's row as ClickHouse holds it.

A write whose verdict writes copies of other heads (a conflict's marks, a supersession,
a refinement) waits for each copy's flush, which waits for the write's to end and, on a
busy process, for the pace. A read of ClickHouse alone (`memory.keys` and the others
[erasure](#erasure) names) shows the write once its flush lands.

Every other writer of `loom.memory` commits through `insert_memory_versions`: a new head
when its version is not older, a revision, a delivery, the audit row. A copy of a head it
read commits through `lifecycle.insert_versions_over_heads`, only over the version it
read; the writers that recheck no head are listed under [Redaction](#redaction). A
copy that writes a live row's search document (a rollback, a restore, an Undo) writes it
under its commit's lease and owes it until then, so the publication lanes build one the
lease or a failure cut off. A rollback sends a reinstated live row's stub with the
publish, after the row in the flush that settles it: the embedding worker judges a stub
by ClickHouse's head, which holds the old version until the row lands. A rollback that
applies first waits at the barrier for the namespace's rows and search documents, since
the stub takes the resolver mark of the vector row it replaces; a dry run waits for the
rows alone. A period digest's row, which rechecks no head, writes its document the same
way (`lifecycle.insert_documented_versions`), and links its lineage only when the row
and its document reached ClickHouse at its commit, where a user erasure reaches the
lineage through it; a row left pending, or whose document was refused, goes without its
lineage until a rewrite.
`memory.reject` and `memory.clear` write their changes as revisions, and their vectors
are re-emitted at the revision's version (a search document a writer still owes, at an
older version, lands under them). The table TTL a retention setting puts on
`loom.memory`, `loom.memory_versions` and `loom.memory_embeddings`
(`LOOM_RETENTION_MEMORY_DAYS`, `LOOM_RETENTION_MEMORY_EMBEDDINGS_DAYS`, a namespace's
`retention_days`) would delete ClickHouse's copies alone, so it is not applied to any of
the three under this authority, and the boot refuses the two settings.

### Audit

Every committed row's hash-only audit row (`memory.revision`: key, id, version, content
hash, source class, status, pin, tombstone, request id, and as actor the token's
principal, else the pipeline stage's actor, else `-` inside a request and `process:loom`
for Loom's own jobs, never the earlier writer a copy carries) is built once, stored
beside the revision in the same transaction, and delivered to `loom.audit_log`. It is
durable before the write answers. A delivery that retries skips audit rows already stored
by their hash. A write op that leaves its own row (`memory.set`, `memory.update`,
`memory.update_by_id`, `memory.bulk_set`) still does, with its verdict, beside this one.

## Admission under concurrency

A verdict reached in ClickHouse can be wrong by the time the write commits: a peer
created while the check ran is not among the rows it read. Checking only the returned
candidates' versions misses that peer, and a Postgres isolation level does not track a
predicate evaluated in ClickHouse. Loom tracks it with generations:

- every commit in a namespace advances the namespace's generation, in the same
  transaction, and numbers its revisions with it;
- a blacklist change advances the policy generation of its scope; an admission
  compares both at commit. Its blacklist check reads the patterns again when a policy
  generation it captured is newer than the process's copy covers, or the copy is past
  its TTL, and reads no `loom.blacklist_version` watermark.

When the namespace generation moved, the gap (the revisions committed after the captured
one) is examined inside the commit, through the generation the commit judged: a commit
that joins the gap later moves the generation again, and the commit's write, which takes
the generation row only at the judged generation, writes nothing and judges again. A seq
missing from the gap was erased, or was an erasure's or a redaction's own advance of the
generation, and has nothing left to be a peer; a verdict that links the written row to a
memory an erasure removed (its canonical, a conflict) is refused at commit and reached
again on peers read anew, whatever the gap:

- a row that cannot be a peer is ruled out: another memory type, the writer's own key
  (rechecked under its head lock), the key a `memory.move` renames, a row not live or
  not active (a delete or a retirement of a memory the verdict did not read), a row
  with no search document (a `sensitivity='high'` row is never a peer and a redacted one
  holds no value, though the peer read can return either until the retirement of the
  key's older vector is published), a row whose scope key is not the write's (for
  `memory.bulk_set`, the entry's), a row outside the writer's scope (`_writer_scope`)
  and not pinned, and a vector farther than the check reaches;
- vectors are measured on this process's copy of the vectors it committed, and only a
  row clearly out of reach (by a margin over ClickHouse's lower stored precision) is
  ruled out that way;
- a gap that changed one of the verdict's peers never clears: for `memory.bulk_set`, any
  row one of its entries' checks read.

A cleared gap commits at the new generation. A gap that does not clear on the local
vectors sends the write back to its verdict outside the transaction: `memory.set`
measures the gap rows that could be its peers on ClickHouse's copy, adds the ones within
reach to its peer rows (`pg_admission.absorb`) and reaches its verdict again on them,
without reading its peers anew; `memory.bulk_set` starts over at once when the gap
changed one of its verdicts' peers, else measures the rows that could be an entry's peer
the same way and starts over if one is within that entry's reach or holds no live vector
of the embedder's model to measure (deleted since, or not embedded yet under it). Before
measuring, a write waits for every gap revision of the measured keys to be published: a
revision that copies its key's content (an unpin, a status change) reuses the search
document of the one before it. Other keys' revisions are not waited for, so another
writer's unpublished write to another key does not hold the wait, which ends with 503
`PROJECTION_BEHIND` at the write's admission deadline (`LOOM_PG_ADMISSION_DEADLINE_MS`
from its first verdict, or from a batch's first commit); a `memory.set` that ends there is
held as one that reaches the deadline re-checking is (see Held writes). So is one whose
check starts with its namespace's ClickHouse copy more than `LOOM_PG_ADMISSION_GAP_ROWS`
revisions behind, which first waits for that copy to catch up, until the same deadline
(`pg_admission.capture`).

Writes that are each other's peers therefore commit one at a time, each seeing the
ones before it. A namespace whose admissions cannot keep up answers 503
`ADMISSION_CONTENDED` once a write has re-checked for `LOOM_PG_ADMISSION_DEADLINE_MS`:
excess work is refused, never queued without bound. A head that kept changing answers
the same after `LOOM_PG_ADMISSION_ROUNDS` starts. One namespace therefore commits no
faster than the deployment writes: once concurrent writers into it queue longer than
the deadline, the excess answers 503 with `retry_after_s`, where the ClickHouse
authority would answer it later. A longer deadline trades those refusals for latency;
more namespaces, or more replicas, raise the rate.

Time-based state is not tracked by a generation: a lock's or an expiry's passing is
judged at commit, on the head as it is then.

### Held writes

A `memory.set` that reaches `LOOM_PG_ADMISSION_DEADLINE_MS`, or a `memory.set` or
`memory.update_by_id` whose embedder is unreachable, is held instead of refused while its
bounds allow (see Bounds): it answers `admission: "held"` with a `held_id`, and
`loom.memory_held_writes` keeps its validated input, the writer's claims (no secret: its
signing key's identity sealed under the root secret, which `loom secrets reseal` seals again
after a rotation), the hash of its value and the `seq` of the key's head when it was held. A
held write is not a revision and owes no delivery, so nothing publishes it, and no read
serves its value: search and `memory.get` serve what the key held before, and `memory.get`
adds `held_version` (its id, time, hash and op), on an answer that found no head too: the
newest write held to the key under the reader's user, any agent's, in the sessions a delete
of the key forgets (any, or only its own for a token that reads its own session). The
`memory.get` op reads it with one more Postgres read, of the index of undecided held writes,
after the read itself, when its `fields` keep `held_version`; an in-process reader does not.
`memory.held_status` answers what became of one: `held`, then `admitted`, `merged`,
`refused` or `superseded`, to a caller that reads its namespace and its user and session. An
in-process caller of the write path, a dry run, a request whose JSON does not keep it (a NaN
or an infinity), a conditional `memory.set` or `memory.update_by_id` (`if_match_sha256`,
whose precondition is on a head the hold does not keep), a `memory.update_by_id` that sends
no value (the hold's refusal check reads the value), a write to the namespaces `*` or `''`
(the org's policy scope, which its commit refuses), text Postgres cannot store
(`pg.unstorable`, which its commit refuses too), a write that failed after its commit
(holding it would store a committed write a second time), `memory.update`,
`memory.bulk_set`, `memory.delete`, a pin (`memory.pin`, or a `memory.set` with `pinned`)
and a write labelled `high` are never held: a `high` value is not embedded, so it meets
neither the embedder nor the admission's rounds, and the held hashes `memory.get` and
`memory.held_status` serve are never a `high` value's, which a reader gets only with the
value. A held `memory.update_by_id` answers `updated: false`: a client that does not read
`admission` sees the update as not made, which it is not yet.

- **Bounds.** A namespace holds at most `LOOM_PG_HELD_WRITES_PER_NAMESPACE` writes (1,000 by
  default) and an org `LOOM_PG_HELD_WRITES_PER_ORG` (10,000), counted under the org's hold
  lock; past either the write answers the 503 it failed with, and nothing is stored, and 0
  holds none (the admission still runs, so a rollback drains the table this way first).
  Nothing is held while a live replica runs a build that does not admit the table's writes
  (a ClickHouse schema version below `252_memory_held_admission.sql`, as of the last
  heartbeat read; an unread fleet counts as one), whose commits neither supersede nor carry
  held writes as this build's do: its `memory.clear` and `memory.bulk_set` leave writes that
  this build's supersede, and its `memory.delete_version`, unpin and expiry pass carry no
  base, so a write this build keeps is superseded
  ([rule 324](rolling-upgrades.md#the-rules)). A hold takes that lock before any other,
  waiting for its turn up to `LOOM_PG_COMMIT_LOCK_TIMEOUT_MS` (or
  `LOOM_PG_STATEMENT_TIMEOUT_MS`, if shorter); one whose turn does not come by then answers
  the 503 its write failed with and stores nothing, so a hold waiting on a later lock (its
  user's, which a forget takes alone, or its namespace's generation row, which a commit or a
  redaction there takes alone) delays the org's other holds by up to that timeout. A hold
  whose scope an erasure holds answers 503 `POSTGRES_UNAVAILABLE` at once, as its commit
  would (`refusals.RefusalLocked`). A hold that cannot reach Postgres, or waits past the
  timeout on a later lock, answers 503 `POSTGRES_UNAVAILABLE` too, and one whose process's
  pool stays full answers 503 `OVERLOADED`
  ([connection budget](../operations/postgres.md#connection-budget)). A hold shares the
  namespace's generation row (made at 0 when the namespace has none), which each commit of
  the namespace takes alone in its write statement, so it waits for a commit that has
  written there and not yet ended, the first one included, and the next commit's write waits
  for it.
- **Replay.** The hold stores its answer as the request's idempotency answer in the same
  transaction, so a retry under the stored answer replays it; a claim a retry took over
  refuses the hold (`IDEMPOTENT_TAKEN_OVER`). A retry after an erasure in the org deleted
  the replay answers, or one without a key after a lost commit answer, holds a second copy,
  as a committed write's retry commits a second revision.
- **Revisions.** A `memory.update_by_id` is held only while the head it read is the key's; a
  commit since answers the 503 the write failed with.
- **Admission.** The `held_admission` worker leases up to
  `LOOM_PG_HELD_ADMISSION_BATCH_ROWS` held writes of one namespace, for
  `LOOM_PG_HELD_ADMISSION_LEASE_SECONDS` (at least 30: each admission gets a third of it or
  of the 60 s pass-deadline floor, whichever is shorter, which leaves a write's check its
  deadline and an embedding), and admits each in turn:
  1. Under the hold's locks it reads what decides a write before its commit. An erasure that
     covers it and ended after it was held drops it, and its text joins the refusals of each
     erasure that drops it (the hold is stamped by Postgres's clock, and the erasure's end
     by the replica that ran it but no later than Postgres's clock when it is recorded, so a
     write held after it ended is never dropped; an N-1 replica stamps its own clock, which
     during the upgrade widens the reach by that clock's lead); an erased memory it names
     drops it; an erasure still running in its scope defers it; a commit on its key since
     the hold supersedes it; an older write of its key still waiting makes it wait, its
     lease ended so a pass takes it again once that one is decided. While an erasure holds
     the scope's locks, the admission records nothing and counts no attempt
     (`refusals.RefusalLocked`), without queueing for them. The state model
     (`tests/unit/held_writes_model.py`) checks the blacklist before supersession; both are
     terminal, and here a write its key has moved past is superseded rather than refused.
  2. The writer's stored claims are checked against current storage as the verifier checks a
     token, failing closed. A revocation list, keyring, provisioning or store the process
     cannot read defers the write (the workers' process loads the token state too). Claims
     or a request this build does not read back as written (a field or a value it does not
     know, at any depth) wait, with no attempt, for a build that reads them: the build that
     held the write read them. A field they leave out reads as its default, as a token or a
     request without it would. A revoked token (an end user's by its org-scoped subject), an
     org admin role removed from a holder of a token that carries it, a signing key retired
     since (or none recorded while auth is required), an end-user issuer that no longer
     signs for the org (the org's own, once disabled or deleted), a person no longer
     provisioned or a grant that no longer writes to the namespace, read past the grant
     cache, refuse it, as do a gateway that wrote for a user and is no longer a trusted
     caller (`AUTH_REVOKED`) and a write held with auth off once auth is required
     (`AUTH_REQUIRED`); a token that expired since does not. Any other failure of the check
     counts an attempt, as below. The history policy is not judged again: the transports'
     gate judged the request before it was held, and a rule over a window of history judged
     later would count the write's own request and the time it waited, so a rate rule would
     refuse the write it let through and a read-before-write rule every write held through a
     long outage.
  3. The op runs again under those claims with no hold, its model calls made for the write's
     org, namespace, writer and user. Its first commit to the key judges the write once more
     and records `admitted` with the revision in its own transaction, so a head never moves
     without its verdict; the lease, checked under the held row's lock, fences a pass that
     lost it. The write path's other commits (a peer's conflict mark, a refined row's
     retirement) are its own, and a run that commits nothing to the key records `merged`,
     except an update that found no memory to write (`updated: false`), which waits and
     counts an attempt, or waits with none when its memory's grants could not be read; a
     step after the commit that recorded the verdict, failing, leaves it recorded. An update
     whose replay would write its memory under another key (an id a restore left under two
     keys) would not revise the head it was held over: that commit writes nothing, and the
     write is superseded. A merge reinforces the memory it merged into only once `merged` is
     recorded, so a pass that ends before then reinforces nothing twice; one that ends
     between them leaves it unreinforced, the bump being best effort as on a request.
- **Admission answers.** A 4xx about the write (the blacklist, an erasure's or a redaction's
  refused text) refuses it with its code. An outage, contention, a setting or what holds the
  org's model calls (so an org whose model calls are switched off keeps its writes held)
  defers it, as does a store the write path reads that does not answer (a ClickHouse network
  error, a timeout, ClickHouse's own time limit, a failed connection while ClickHouse
  answers no probe), with no attempt. Any other failure defers it too, and the write is
  refused with that failure's code after `LOOM_PG_HELD_ADMISSION_MAX_ATTEMPTS` of them, so
  it never holds back its key's newer writes for good. An admission that runs past its time
  is cancelled and waits with no attempt: the write was acknowledged, so a slow embedder,
  ClickHouse or model never refuses it. One whose commit recorded the verdict counts as
  committed, however long the steps after the commit take. One whose commit may have landed
  (its answer was lost, or its time ran out during the COMMIT) reads the held write back,
  past its time: it counts as the verdict it reads, as dropped when the write is gone, or
  waits while the write is still held. A write left waiting keeps its lease until it ends.
- **Admission order and time.** A pass leases one namespace's batch after another, and each
  admission, and the pass's starts, get a third of the lease or of the pass deadline's
  floor, whichever is shorter, so a pass ends within both; the writes a pass did not start
  are released, their leases ending then. A pass leases a write once: one it skipped behind
  its key's older write waits for the next pass. The namespace a pass leases next is the one
  with the write that could be leased longest ago (when it was held, or when its last lease
  ended or was released), a batch admits its namespace's writes in that order, and a pass
  passes over a namespace with a write still leased: passes choose one at a time, under a
  cell-wide advisory lock, so each sees the leases taken before it. So namespaces take turns
  by their earliest due write, across tenants: a turn leases up to
  `LOOM_PG_HELD_ADMISSION_BATCH_ROWS` of its namespace's writes, newer ones too, a namespace
  with a write still leased waits until that lease ends, and a write a pass leased is due
  again when its lease ends, as a write left waiting keeps it, or when it was skipped or
  released, behind every write due before then. An org whose writes keep waiting then delays
  another's write by the turns that try each of its writes due before that one, and a stream
  of new holds delays no write due before them. A write that runs out of time at every pass
  holds back its own key's newer writes, and delays its namespace's turn by up to its lease
  each time; a backlog left waiting in one namespace does not hold back the others. A key's
  writes still commit in the order they were held (by `held_at`, then by `held_id` for two
  held at one instant): a newer one waits while an older one is held. The writes of an org
  that is not active on its cell are neither leased nor admitted: they wait in place, with
  no attempt, until it is ([cells](cells.md), `org_registry.work_refused`).
- **Backlog.** Each pass reports the undecided held writes a pass may take (`held`), how
  long the oldest of them has waited (`oldest_held_s`) and the undecided writes of the
  suspended or deleting orgs (`held_inactive_orgs`) in its outcome
  (`/v1/admin/workers.status`); a pass whose cell gate is shut reports none of them. A
  deleted org's held writes are in neither count: they stay, as its other rows do, until its
  data is erased. A write that never completes holds its key's newer writes, and its
  namespace's count toward the bound, until a `memory.delete` of the key supersedes them.
- **Bases.** The admission of an older write, a `memory.delete_version`, a revision of
  Loom's own that nobody asked for (`update.revise_as_pipeline`) and the expiry sweep's
  commits move the base of the key's newer held writes over the head they replace to the
  head they commit, so none supersedes them, but for a held `memory.update_by_id`, which
  revises a live memory: one whose memory such a commit tombstoned (a
  `memory.delete_version` of its head, the expiry sweep) has none left to revise, as an
  update sent after that commit would not, and is superseded; a row a commit writes below
  the head's version moves no base, as it does not become the head; a write a commit has
  superseded since stays superseded. A commit supersedes the writes held over a head it
  replaces when the caller's write names that key (`supersedes_held`: a write on the set or
  update write path, or a `memory.bulk_set`), or when the head or the row it writes is a
  tombstone or the row's value differs from the head's, as a restore of a deleted key does;
  any other (an unpin, a lock, a touch, a peer's conflict mark) carries their base to the
  head it writes. A `memory.bulk_set` reads which of its keys a write is held to, in one
  indexed Postgres read before it reads their heads: an entry of such a key is written,
  superseding the held write, even when it restates the head or, for a key with no head, a
  peer, as it would be had the held write committed first. Every commit that carries,
  whether or not a write is held to its key, and the commit that writes the key of the held
  write it admits take their namespaces' generation rows first, in a statement of their own,
  as a hold does, so no write is held between the base a commit moves and the head it
  writes: an unpin or a lock of a key no write is held to sends that statement and the one
  that would move a base. When a generation has moved since the judgement, such a commit
  moves no base and records nothing, and its write misses and judges again. Any other commit
  takes those rows only in its write statement.
- **Sweep and retention.** The `held_erasure_sweep` worker (every
  `LOOM_PG_HELD_ERASURE_SWEEP_INTERVAL_SECONDS`, needing no embedder) deletes the held
  writes an erasure that ended after they were held covers, and records their text in its
  refusals and, before it commits, in the [refusal twin](#erasure), as an admission's drop
  does, reading up to `LOOM_PG_DELIVERY_BATCH_ROWS` pairs of a write and an erasure a pass,
  so a write an older replica held past that erasure's step is gone once the passes reach
  it. A pass takes the writer locks of the writes' scopes before their rows, as a commit
  does; the writes whose namespace's refusal lock or whose user's `user_erasure` lock an
  erasure page holds, and the rows another statement holds, wait for a pass after its cursor
  starts again. It deletes verdicts older than `LOOM_PG_HELD_VERDICT_RETENTION_HOURS`,
  skipping the rows another statement holds, after which `memory.held_status` answers
  `found: false`.
- **Erasure.** A hold takes its scope's admission locks, which each page of an erasure of
  the scope holds alone: a hold that commits before a page is deleted by that page or a
  later one, and one tried while a page holds them is refused (`RefusalLocked`). The hold
  checks the erasures' refusals as a commit does: text an erasure refused, or a scope an
  unfinished erasure may reach, is not held, so between pages the erasure's open ledger row
  refuses the hold. The step records the held text in the erasure's refusals, and in the
  [refusal twin](#erasure), before it deletes the rows, as it does a committed revision's,
  so a write sending that text again is refused. A page deletes the writes held over its
  memories, and a user erasure's over their dependents and the consolidated ones whose
  `src:` tag names a key of the page too; the last page also deletes every one left in the
  scope, those held while their key had no head. The table is in the residue census
  (`pg:loom.memory_held_writes`), and an org's deletion deletes its rows with the org's
  other Postgres rows. A reconcile after a Postgres restore counts the writes held after an
  erasure it would run again completed (`held_at`), as it counts revisions committed then
  ([backup and recovery](../operations/backup-and-recovery.md#after-a-postgres-failover)).
  `erasure.export` lists the scope's held writes and the verdicts kept (`held_writes`).
- **Delete.** A `memory.delete` that names no version supersedes the held writes to what it
  deletes: it marks them `superseded`, clears their requests and claims and refuses their
  text, in its tombstone's commit, after the write statement, and only when a read before
  the commit finds a write held to the key (a write held meanwhile may survive the delete,
  as a `memory.set` sent meanwhile may). Those are the writes held to the key of the head it
  deletes. For a key it deletes as such (a head the any-agent lookup found, or a delete as
  agent `*`), they are every agent's under the deleter's user in the sessions its lookup
  reads, except a write whose agent's live head is still the head it was held over (the same
  `seq`: a head a commit revised since is another head, unless that commit carried the
  write's base to it, as an unpin or a lock does, see Bases). That is more than a commit
  order would delete, where only the newest head goes: the deleter named the key, not a
  head, so a write held to the key with no head of its own goes with it rather than landing
  after the delete. Under the code namespaces' member rule a member's delete supersedes only
  the writes that member held. For a key with no head it first reads, with no lock, whether
  any write is held there; only when one is does it mark them in a transaction of its own
  under the user's admission lock, answering 503 `POSTGRES_UNAVAILABLE` at once while an
  erasure holds the scope, past `LOOM_PG_COMMIT_LOCK_TIMEOUT_MS` on a lock, and 503
  `OVERLOADED` when the process's pool stays full. It then looks the key up again and
  tombstones the head an admission committed there since its first lookups. A versioned
  delete (`memory.apply`'s) names that row alone, found or not, and supersedes no held
  write. `memory.clear` supersedes the writes held in its scope (its user and agent, any
  key) before it starts, but those held to a key whose head has a lock in force, which the
  clear leaves, and refuses their text, as it refuses its tombstones'; then it tombstones
  the scope, so a write an admission commits before the tombstones reach its key is a head
  they tombstone. A write held while the clear runs may survive it, as a `memory.set` sent
  meanwhile may. A lock added between the two loses the write held to that key; one lifted
  between them leaves it to be superseded by the tombstone. A clear whose tombstones fail
  after that answers the error with its held writes superseded: the caller resends it.
  `memory.delete_version` supersedes none itself: its tombstone carries their base (Bases),
  so a held `memory.set` stays held, and a held `memory.update_by_id` of the memory it
  tombstoned is superseded at its admission. The decision purge
  (`pg_memory.delete_pg_memory_keys`) leaves held writes to the admission: a write held
  over a head it purged is dropped, since the purge keeps that memory's id in
  `loom.erased_memories`, and keeps its text in its request until the pass that drops it.
- **Redaction.** A hold shares the namespace's generation row, which a redaction locks; a
  redaction refuses each held write of its key whose value is the redacted text, and clears
  its request and claims. It scrubs the heads in place, with no new seq, so a held write of
  other text keeps its base and is admitted over it.
- **Rolling upgrades.** A build without the table neither reads nor erases it
  ([rule 323](rolling-upgrades.md#the-rules)); one without the admission holds none
  ([rule 324](rolling-upgrades.md#the-rules)).

## Search

ClickHouse retrieves and ranks; Postgres says what is current
(`server/memory/app/search/pg_validation.py`).

- **Barrier.** A search captures, for each namespace it reads, the namespace's current
  generation, and retrieves once every revision through it is published. Usually none is
  pending, since a flush follows each write at once, or at the publication's pace on a busy
  process ([publication](#publication)), and the barrier is one statement. It reads
  `loom.memory_deliveries` through `memory_deliveries_owed`, which holds only the deliveries
  still owed and not parked, so settled and parked rows are not read. It stops at a listed
  namespace's first delivery owing a searched target. Owed rows that owe only other targets
  are still read: the index leaves `targets` out, so clearing a target stays a heap-only
  update. When a revision is pending, the search publishes what a stopped writer left,
  claiming its namespace's due deliveries through the same index, within
  `LOOM_PG_PROJECTION_WAIT_MS` for all its namespaces together, then answers 503
  `PROJECTION_BEHIND`. On a replicated ClickHouse the same statement, so the same snapshot,
  captures the newest unconfirmed marker of the namespaces it reads, all the org's when it
  reads them all ([confirmed publication](#confirmed-publication)). The search reads
  ClickHouse with sequential consistency when a delivery was owed or a marker stands, and
  every leg launched after the barrier inherits that. In the same statement a
  `memory.search`, and a `memory.search_trace`, which explains one, looks for a parked
  delivery in the namespaces it reads, through `memory_deliveries_parked`
  (`041_memory_deliveries_parked.sql`). A parked delivery is in no watermark, so nothing
  waits for it. Without a time field, one counts while it owes a searched target and its
  revision is still its key's live head (`memory_current`): ClickHouse lacks that key's
  current row. A superseded revision or a delete does not count, since the validation below
  drops a hit its key's head replaced or deleted. With a time field, any revision owing its
  memory row counts, except one parked with its payload cleared: a payload is cleared only
  once ClickHouse's history holds the revision. The answer names such a write in `degraded`
  as `memory.search: writes_parked`, where a 503 would refuse the whole namespace until an
  operator retries the delivery or a restore reconcile releases its hold. The probe is
  namespace-wide, so a search narrowed to one `user_id` or agent is flagged by another
  identity's parked write. A delivery the barrier waits for can park during the wait, when a
  claim finds it out of attempts, and the wait then ends without it: the namespaces waited
  for are probed again once it ends, a statement only a wait sends. A statement Postgres
  does not answer fails the search with 503 `POSTGRES_UNAVAILABLE`, with no plain read in
  its place. A marker read in a statement of its own could miss a delivery cleared, and
  marked, between the two, and a search over several namespaces that read only the addressed
  one's markers would miss a write to another (`tests/unit/test_search_barrier.py`). A
  `memory.search` with `namespace_scope: taken_up` captures the addressed namespace alone: a
  revision of a taken-up namespace that is not yet published is not found, and a marker of
  one does not make the search read sequentially. A taken-up hit is judged by the validation
  rule below, and one that fails it is dropped with no refill and no count in
  `stale_dropped`. Writes committed after the capture do not move the barrier: it promises
  coverage through it, not a snapshot across the two stores. A `memory.delete_version` check
  waits the same way for its own key's rows alone
  ([lifecycle](memory-architecture.md#lifecycle)): one pass over the namespace's owed
  deliveries through the same index, each matched to its revision by primary key, lists the
  key's owed revisions; the wait then reads and claims only those, by primary key.
- **Read-your-writes.** The barrier's statement is a search's only check that its reads see
  the writes answered before it. A write's rows are owed until a clear, which a confirm on
  every replica lets go with no marker and any other clear leaves marked; a direct write (a
  ClickHouse insert no delivery publishes) leaves its markers before it answers; on one
  server an insert is visible at its acknowledgement. So a write sets no KeeperMap write key
  and a search reads none (`loom.namespace_write_keys`, which ClickHouse alone keeps); a
  search reads no write stamp and does not re-run a pass whose newest hit is recent. One
  re-read stays: a pass whose pool is empty re-runs the search once under sequential
  consistency while the wall budget has time left (`LOOM_CH_READ_YOUR_WRITES`). Two reads
  fall outside the check, since both come before the barrier and read plain: the scope reads
  and the entity lookup on `entity_canonical_map`, which filters every leg. So a replica
  that lags an entity map insert can filter the legs without its row. A user erasure needs
  no key either: its Postgres step deletes the user's heads before any ClickHouse step, so
  validation (below) drops an erased hit a lagging replica still returns.
- **Validation.** A memory hit is served only when the head of its own key (org,
  namespace, agent, user_id, session_id, memory_key) is live, of the hit's type, neither
  rejected, `high` nor redacted, and the revision its document was built from, the
  newest at or below the document's version, has the head's content hash. A document
  that carries its row's content hash must also carry the head's, so the document of a
  commit a failover lost is dropped though the journal holds an older revision under its
  version. A parked page keeps that hash with each hit, and a later page compares it in
  the read of the head it makes for each of its hits: a hit whose head holds another
  hash, or whose head that read does not return, is dropped and counted in
  `stale_dropped`. A change of tags, confidence or expiry keeps the document; a hit on
  other content, on a deleted or expired memory, or whose identity the leg did not read
  is dropped. A hit showing a
  chunk's passage (a chunk made into its row's hit, judged by that row under any type,
  or a row lifting a chunk's excerpt) is served only when a live head of the chunk's
  writer and the parent key, under any session, still cuts its value into that chunk, as
  this build cuts it (a change of the chunker or of `LOOM_MEMORY_SET_CHUNK_MAX_CHUNKS`
  drops a passage until its key is written again); one whose row the leg did not name
  is judged by its passage alone. Both checks read the heads one asked key at a time by
  index (`pg_memory.live_versions`, `pg_memory.chunk_heads`), so their cost follows the
  page, not the org's number of heads. The recent-first and anchor-first tier rows are
  checked the same way, even under an `as_of` replay (they are current reads), and are
  not refilled; a tier does not count again a version the page's check dropped, and
  counts the rows it read, before its window. Promoted rows (`loom.shared`), standalone
  chunk hits (`source=chunk`), summaries, records, entity summaries, the current-state
  observation leg and `memory.timeline` are not checked, nor is the rest of an `as_of`
  replay, which reads ClickHouse's history. `memory.search_trace` waits at the same
  barrier, reads sequentially on the same decision and, outside an `as_of` replay, leaves
  out the candidates the authority no longer serves and counts them in its
  `stale_dropped`, with no refill. `memory.ask`
  judges its finished pool by the same rule, outside an `as_of` replay, and drops what
  fails with no refill and no count: its own legs (identifier injection, bridge and facet
  completion) read ClickHouse after the search's page was checked, and a row they add
  carries the identity and version it was read at. Its precedent fast path, which would
  answer before retrieval from ClickHouse's write marks, is off; a precedent is reused
  only against the checked pool.
- **Duplicates.** Whether a fact hit is a `duplicate`, and which canonical it names, is read
  from its key's head before the window is cut, so a duplicate verdict is hidden from its
  commit on. The canonical that takes the duplicate's slot is read from the heads by id, and
  validation judges it against its own head. A superseded hit's successor, and the canonical
  or successor `memory.get` and `memory.list` name, are read from the heads too. Each read
  applies its status and the reader's scope before it picks the newest copy of an id, as the
  ClickHouse statement does, so an id held under two keys answers alike in both modes.
- **Chunk parents, usage counters and set-chunk values** are read from the heads, not from
  `loom.memory`. The chunk leg reads its chunks' parent heads by agent, user, session and
  key, a blank user or session read as `-`: it drops a chunk whose parent has a head the
  read would not serve, and keeps one whose parent has none. A chunk whose session has no
  digest takes the newest dates over the live heads of its parent's key under any identity
  ([`memory.search`](memory-architecture.md#memorysearch)). `include_usage` reads the served
  keys' live heads by namespace and key, inside the reader's user and session, the evidence
  count the greater of the head's and its `loom.memory_usage_counters` row's. A set chunk is
  matched against its row's head. A failed head read leaves out the chunk rows, the counters
  or the set chunks it was for, noted in `degraded`, as a failed ClickHouse read does.
- **Refill.** Dropped hits are replaced from the ranked remainder, one round of at most
  a page, without the assembler's per-key, per-session and token caps; the response's
  `stale_dropped` counts them, so a short page says why. A parked page is checked the
  same way and reads on past its stale rows, up to four for each hit still missing; the
  rest is the next page's. Its total stays the parked list's. `memory.for_file` and
  `memory.stack` (its pinned and recent-recall sections) drop a row the authority no
  longer serves at the revision ClickHouse returned, with no refill, and count such rows
  in their `stale_dropped`.
- **Usage credit.** The row a usage event or a served row lands on, the newest live copy of
  each read key, is picked from the heads (`pg_memory.newest_live_ids`) through
  `memory_current_newest_live`, which holds the live heads by key, then `updated_at` and
  commit, then user and session. A served row is picked inside the reader's scope; the
  recall, cited-used, contradicted and acted credits are picked namespace-wide. A
  namespace-wide pick reads one index entry and one head per asked key, however many copies
  the key has. A scoped pick checks the reader's user and session on the index entries, so
  the newer copies it passes cost index entries, not heads: an old session's pick of a key
  with 10,000 copies reads about 100 buffers in 0.4 ms. A failed pick raises as any Postgres
  read does, and the request's credit is not written. The pick can name a head whose
  delivery is still owed. The usage fold raises the counters in
  `loom.memory_usage_counters` at once, since they need only the live head the pick named.
  Its ClickHouse writes, the counters in `loom.memory` and the boost in
  `loom.memory_reinforcement`, need the row in `loom.memory`, so a fold pass that runs
  before the delivery skips them. Each pass starts from the earliest total whose recall,
  evidence or last recall is ahead of its ClickHouse row, so a skipped recall or evidence
  credit lands there on the first pass after the delivery. A skipped `used`, `used_cited`
  or `harm` credit, which moves only the boost, lands the next time the row's totals move.
- **The index's cost.** Its key and predicate read `row`, so every write that changes `row`
  is not a heap-only update: a revision of an existing head and a redaction's scrub each
  write new entries in `memory_current`'s indexes. The usage fold writes its counters in
  `loom.memory_usage_counters` and never changes `row`. Without the index a pick reads every
  copy of the key while it holds a pool connection, a cost that grows with the key's copies
  and that commits queue behind; with it a pick reads one index entry per key. Any head read
  that filters on liveness may plan through the index. Dropping it re-plans those reads,
  prepared ones included, and none fails: the pick and the other key reads onto
  `memory_current_by_key`, a namespace page of live heads onto the primary key, the memories
  recount onto a scan of the org's heads. Keying on stored generated columns, as
  `memory_current_consolidated` does on its flag, would keep only the scrub heap-only, since
  it changes neither `updated_at` nor `tombstoned_at`; a revision changes `updated_at`. It
  is not done because adding a stored generated column rewrites `memory_current` under an
  `ACCESS EXCLUSIVE` lock that stops every read and write of the heads, and a column the
  writers fill would stay empty in rows a build N-1 writes.
- **After a rollback the index stays.** `021_memory_current_newest_live.sql` stays
  recorded, and a boot of a build that carries it refuses a recorded index that is absent.
  An index dropped anyway is rebuilt with that file's `CREATE INDEX CONCURRENTLY` statement
  before such a build boots: the runner never rebuilds a recorded file's index.

## Delivery

A delivery row is created with the commit, leased to the writer for
`LOOM_PG_REQUEST_LEASE_SECONDS` under token 1. A delivery whose lease ran out is taken under
the next token, with `FOR UPDATE SKIP LOCKED`, by:

- the publication lanes (`server.memory.app.pg_lanes`), oldest lease first;
- an admission that needs the namespace's backlog published
  (`pg_admission.wait_searchable`), for its own namespace, leaving the deliveries sent alone
  (isolated or taken over) to the lanes. Its help ends with its wait: a send still out then
  is cut and handed back as a send with no outcome (below), and the claims it had not sent
  are due again in 0.2 s.

**Lanes.** The publication lanes are the cell's delivery worker: it runs
`LOOM_PG_PUBLISH_LANES` of them (2). A lane is a slot, a row of `loom.leases`
(`publish_lane/<i>`, TTL 10 s). Each serving process keeps a presence row
(`publisher/<holder>`, TTL 10 s) and holds at most ceil(lanes / live presence rows) slots:
each second it takes a free slot while it holds fewer and gives one back while it holds
more, so no process holds every slot while another holds none. Any lane claims any due
delivery, so a dead process strands only the deliveries it claimed, for their lease, and its
slots free at their TTL. A lane passes every `LOOM_PG_PUBLISH_INTERVAL_MS`, at least 50 ms
apart, and claims up to `LOOM_PG_DELIVERY_BATCH_ROWS` deliveries under
`LOOM_PG_DELIVERY_LEASE_SECONDS`, and on top as many to send alone as its process has room
for (below). A pass that lands nothing and gets no outcome puts the lane in outage mode, a
tenth of the rows once a second, until a pass lands, so re-claims stay near lanes × a tenth
of a batch a second whatever the backlog. On a stop each lane ends its pass and the process
deletes its rows. Each check also reads `synchronous_standby_names` and logs an error when
the standbys it named are dropped; the lanes keep publishing. Before its first pass a
process reads each sent table's partition key (`system.tables`): a partitioned table's rows
go in blocks of at most 100 partitions, which is all one insert may span on ClickHouse
Cloud, and an unpartitioned one's in one insert. A process that runs no background work
(`LOOM_BACKGROUND_WORKERS` `off`, or `auto` outside the deployment) runs no lanes. For the
alerts, each check also reports how long a slot has had no live row and whether the standbys
are dropped under `LOOM_PG_DURABILITY=synchronous`
([alerts](../operations/alerts.md#loompublishlaneunheld)).

**A send** publishes from the committed revision: the memory row, the audit row and, for a
searchable write, the search document. The claim joins each revision's staged vectors
(`loom.memory_vector_stage`, matched on version and content hash and on the row's identity,
never for a redacted row) and the document carries them; a revision with none is embedded
from its own text unless ClickHouse already holds the document its writer built at that
version. A document built here is embedded from the revision's own text: a `memory.bulk_set`
entry whose writer embedded it with a contextual prefix gets the plain text's vector
instead, the one `memory.set` would have given it. The completion that clears a delivery
deletes its staged vectors, and the retention worker deletes any staged at least 10 s ago
that no delivery owes. A live, embedded row published here that owes no search document (a
`namespace.restore` batch whose request did not publish it) is queued for `embedding_worker`
once its memory row is in, as its request queues a batch it publishes itself; a queue that
fails leaves the publish as it is. A key whose newest revision in the publish gets its
document from a claim of the same publish (a `memory.set` and a pin of it, a restored row
under a `memory.set`) is not queued: the stub would land at that document's version. Between
a publish's memory insert and its document insert the row has no search document, whatever
the age of its version: `embedding_worker`'s orphan scan reads from Postgres, in one
statement for its batch, the keys whose search document a delivery that is not parked still
owes, and queues no stub for them, so the document lands with its conflict mark.

**Outcomes.** A pass sends its fresh claims of every namespace in one send, the suspects (a
delivery sent before with no outcome, or with an attempt counted) in two sends at once, half
the claims each, drawn at random each pass, and each isolated or taken-over delivery alone,
in a task beside the pass, at most four in flight a process. A pass claims no more of those
than its process has room for; one whose room another lane's pass took first waits 0.2 s for
a later pass. A send that ClickHouse or an erasure refuses goes again as two sends of half
its namespaces each, down to one namespace, then one by one, so a revision ClickHouse keeps
refusing holds back only itself. Each send is cut at its claims' deadline. A send with no
outcome (a state that clears on its own, no answer, a send cut at its deadline) is handed
back uncounted, fenced (`fenced_until`) at its claim's lease end, which an erasure, a
redaction and the next claim's audit deferral wait out, and due again a quarter of its age
later, 0.2 s to 5 s. Its suspects go again next pass, split anew, so the half beside a
revision that hangs lands and that revision is alone within about log2 n passes among n.
Whether a send with no outcome counts is the evidence rule: a write stamp of any namespace
raised since it started (`loom.namespace_write_stamps`, `server/core/write_stamps.py`) shows
that ClickHouse takes inserts. The transaction that clears a searched target raises its
namespace's stamp to `statement_timestamp()` in its last statement, unless the stamp is
within a second of that (`SLACK_S`), since a raise holds the row's lock through the commit's
standby wait. So any clear of a searched target raises one, by any process: mostly once
ClickHouse took rows, but also for a document it already held or a claim settled unsent. A
direct write raises none, and no search reads a stamp ([read-your-writes](#search)). A stamp
is never lowered and holds no content, so an erasure leaves it. With that evidence a
delivery sent alone silent again counts an attempt (`last_error` "no answer to a send of
this row alone while other inserts landed"), and a suspect silent again counts a silent send
on its delivery (`silent_sends`, migration 050): it is isolated from then on when that send
held it alone, or at its third. A split alone never parts four or more revisions that all
hang, nor helps a ClickHouse too slow for either half: at its third silent send a suspect is
isolated anyway, and a healthy one isolated beside them lands alone. Without that evidence,
as when ClickHouse is down or hangs every insert, or nothing else lands meanwhile, nothing
counts or is isolated: a revision that hangs alone in a quiet cell is retried uncounted
while the suspects beside it land. A healthy revision sent beside one that hangs is never
counted for it; a ClickHouse that times out one revision alone again and again while it
lands every other insert parks that revision. An erasure's refusal lock, or its unfinished
ledger row over the whole namespace, holds the namespace's claims back uncounted; a session
erasure's row releases each claim it reaches alone. At `LOOM_PG_DELIVERY_MAX_ATTEMPTS`
counted failures (a refused row, a refused Postgres statement, a send alone with no outcome
beside evidence) a delivery owing its search document and not its memory row publishes a
stub the embedding worker fills (a stub with no outcome after its last publish failed counts
that failure unparked, and the next pass sends only the stub); any other is parked: no
longer claimed, left out of the published watermark, and counted by `GET
/v1/health?include=postgres` (`postgres.parked_deliveries`); `loom deliveries release` makes
them due again ([Postgres operations](../operations/postgres.md#what-the-boot-checks)). A
delivery whose revision's payload was cleared ([payload clearing](#payload-clearing)) sends
its key's head row when the revision is still the head; otherwise it has nothing to send and
is parked at its claim, with `last_error` "payload cleared, nothing to send". A publish that
ends its process counts too: a claim is marked started just before its own publish and the
mark cleared with its outcome, so the next claim counts one still marked as an attempt,
publishes it alone, and parks it at the limit (a delivery owing only its search document
gets its stub instead, and is parked if that stub stops the process too). A lane stops
starting sends a lease into its pass, and an admission at the end of its wait: what the pass
did not send, and a claim whose send was refused and that waits for its split or its turn
alone, is due again in 0.2 s. A pass that ends without an outcome for a claim clears its
mark and counts nothing: one cancelled before that claim's publish started, or cut by a
Postgres outage. A publish a lane was running when its pass was cancelled keeps its mark and
counts, and so does a send it handed to a task beside the pass; an admission helping with a
namespace's backlog counts and isolates no send with no outcome. A second copy of a row is
harmless: both ClickHouse tables are `ReplacingMergeTree(version)` and every row keeps its
revision's version, so a copy collapses into the first and a late one never outranks a newer
write. Only the current token's holder clears a target, so an overtaken publisher cannot
mark a newer claim's work done.

A memory row reaches ClickHouse after its commit and carries the time it was written. The
`graph_relink` worker's later sweeps read the rows written since the sweep before began, so
a sweep begins no later than the commit of the oldest memory row Postgres still owes
ClickHouse (`pg_memory.oldest_owed_row_commit`). A row published after a sweep passed its
namespace is then read by the next one. A parked delivery counts too, since a retry sends
it, and holds every sweep's start back until it is retried or deleted (`parked_deliveries`
counts them); one parked because its payload was cleared never sends and does not count.
Deliveries of a suspended, deleting or deleted org do not count either, since no claim takes
them, and a sweep passes that org's namespaces. Making the org active again changes its
registry row, and a sweep after that reads every row of its namespaces
(`org_registry.changed_since`). Under the ClickHouse authority a write is in ClickHouse when
it answers, and a sweep begins at its own start.

### Confirmed publication

On a replicated ClickHouse an insert's acknowledgement does not mean every replica shows its
rows: a replica fetches the part some time later, and a search may read any replica. Under
the Postgres authority a cleared delivery therefore stands for rows every replica shows, or
leaves an unconfirmed marker (`loom.memory_unconfirmed`, `server/core/unconfirmed.py`) until
a confirm sees them there. On one server an insert is visible at its acknowledgement: no
confirm is sent and no marker is written.

- **The confirm** (`server/memory/store/visibility.py`) is one statement through
  `clusterAllReplicas` over `LOOM_CH_CLUSTER`, a block per table, each aggregated inside
  `view()` so a replica that shows none of the rows still answers, whatever a profile sets
  `empty_result_for_aggregation_by_empty_set` to. It runs with `skip_unavailable_shards = 0`
  and no sequential consistency, reads how many replicas (host and port) the cluster lists
  at that moment, and confirms nothing when fewer distinct servers (`hostName()` and
  `tcpPort()`) answer, so two servers on one host count twice. Each row is looked for by the
  columns that pick it (`unconfirmed.spec`: a carried table's sort key after org and
  namespace, so a search document's scope and embedding model too) at its version or newer.
- **A lane's send** holds back its memory rows' clear, sends its documents, then asks the
  confirm at once and every 25 ms. When every replica shows the send it clears the memory
  rows and the documents together with no marker, one clear a delivery; past
  `LOOM_PG_PUBLISH_CONFIRM_BUDGET_MS` (1000) it clears them with a marker each, in the same
  transaction. A send with nothing sent asks no confirm.
- **Every other clear** (a process's flush, a revision's own request publication, an
  admission's help, a reconcile, a copy's document settle) inserts a marker per cleared
  delivery and searched table in its own transaction. A search document's marker names the
  model it was built with; one ClickHouse already held was read on one replica and is marked
  under the held copy's model, and one not built because its key's head moved on sent
  nothing and is not. Every direct write (`write_stamps.mark_direct`) inserts one per table,
  namespace and partition of its insert, witnessed by its newest row there, found by the
  columns that pick its row (`unconfirmed.spec`), in the transaction of the
  `pg.transaction()` block it runs in, else in one of its own before it returns. A direct
  write none of whose rows carries those columns sends Postgres nothing.
- **The barrier** ([search](#search)) captures, in its one statement, the newest marker of
  the namespaces it reads: one backward probe of the primary key for each namespace, or of
  `(org, id)` for a search of all its org's namespaces. On SharedMergeTree a marker makes
  the read sequential, which sees every acknowledged insert. On self-managed replicas the
  search confirms itself, up to 1,000 at a time, the markers up to that one, and those of a
  revision through the generation it captured of a namespace it waited on, which its own
  publication of what was owed may leave. Searches of one scope in a process share one
  confirm at a time: one that finds a confirm running waits for its answer, then reads its
  markers again. It deletes what every replica shows and waits for the rest within
  `LOOM_PG_PROJECTION_WAIT_MS`, then answers 503 `PROJECTION_BEHIND`. Any other marker
  written after the capture is not waited for.
- **A replica that does not answer** fails the confirm (`skip_unavailable_shards = 0`), and
  counts as one that shows none of the rows: back in service it serves reads while it
  fetches the parts it missed, so a confirm without it would let a search miss a row there.
  A read-only replica (one that lost its Keeper session) answers with what it holds and
  counts like any other. While a listed replica is down, lane sends clear with markers,
  sweeps delete none, and on self-managed replicas a search of a namespace that holds
  markers answers 503 `PROJECTION_BEHIND` at its wait's end. The answer names a replica
  that did not answer when the last confirm the search saw end failed; a confirm the
  deadline cuts counts as lag and runs on. A search that answers 503 after a failed confirm
  logs one warning with its error code. To serve searches meanwhile, the operator takes the
  replica out of the load balancer and out of the cluster's list, which the next confirm
  reads ([operations](../operations/postgres.md#a-clickhouse-replica-that-does-not-answer)).
- **The sweep.** Each lane pass reads up to 1,000 of the oldest markers of its share (marker
  id modulo `LOOM_PG_PUBLISH_LANES`) and asks one confirm. A marker goes once every replica
  shows its row at its version or newer, or, once the insert bound (`pg.insert_bound_s`) has
  passed since it, once every replica gives the same answer: an older version or none (a row
  erased or redacted, or one never written).
- **Erasure** deletes the markers of the revisions it deletes, in the statement that deletes
  them (`pg_followers.UNMARKED_CTE`, which the decision purge's delete of revisions shares),
  and a namespace's erasure every marker of the namespace on its last page. In a
  user's scope a direct write's marker names no revision and stands for an insert other
  users' rows may share, so it is left to the sweep. The census
  (`pg:loom.memory_unconfirmed`, step `pg_memory.delete`) counts a revision's markers, and
  in a namespace scope every marker.
- **Boot** reads the engine of `loom.memory` (`system.tables`): under the Postgres authority
  a Replicated or Shared engine needs `LOOM_CH_CLUSTER` to name a cluster of one shard
  listing its replicas (`system.clusters`), at least as many hosts as a Replicated
  `loom.memory` has replicas (`system.replicas`), and the boot refuses otherwise, naming a
  Replicated database's own cluster. A process that reads the listing before `loom.memory`
  exists reads it again at its next use.

The write stamps are raised on every searched clear, confirmed or not: the delivery's
evidence rule reads them. Metrics: `loom.pg.publish_confirm_ms` `{outcome}`,
`loom.pg.publish_confirm_budget_total`, `loom.pg.unconfirmed_markers` and
`loom.pg.unconfirmed_oldest_age_s` ([telemetry](../features/observability/telemetry.md)).

### Only durable revisions are published

A commit whose synchronous-standby wait was cancelled (a client timeout, a cancel) is
committed on the primary alone and visible to every session there; a failover loses it
and the new primary numbers another revision with its `seq`. So a row reaches
ClickHouse only once the synchronous standbys hold it. A row becomes visible only after
its own commit's standby wait ended, so a later commit that writes WAL and returns from
its own wait covers every row its transaction read.

- A claim of a publication lane, the audit outbox or the knowledge delivery worker is an
  UPDATE of the rows it claims, so its commit waits for the standbys (the statement timeout
  does not cover a commit's standby wait); the client's command timeout cancels a wait that
  outlasts it and raises, and nothing claimed is sent.
- A writer's flush sends its own commits, which returned from their wait, and a
  document built onto a newer copy of its row, which it reads again durably first; a
  copy the durable read no longer finds goes to its `stale` list, for the delivery
  worker to decide.
- A key's head that is not the revision a delivery claimed (newer, redacted or gone),
  and the live decision writers a record retirement keeps, are other sessions' commits.
  They are read again in `pg.durable_transaction()`; its COMMIT carries a transactional
  logical message (prefix `loom.durable`), so it waits for the standbys on the
  connection that made the read. The document is built or settled from that read: a
  copy (a pin, a touch) has a document built onto it; a delete, other content, a
  redaction or an erasure settles the claimed document unsent.
  The read is made durable on its own connection because the settling commit, on
  another, could not cover it: after a failover it would mark the document done on a
  primary where the claimed revision is the head again.
- `decision.record` checks its writers this way after its record lands, and a delete of a
  decision retires its record this way in its flush, so each waits for one more standby
  round trip.
- Checks before a ClickHouse write read the heads this way: whether a row a write left
  `high` still is, before its links to entities it no longer declares are deleted (after the
  response), whether a copied vector's key is `high` or deleted, before the copy is
  tombstoned, and whether one writer still holds the two texts an allowed pair records,
  before `conflicts.resolve` writes the pair again. The vector check also runs inside
  requests, `memory.touch` and a proposal decision among them, and the pair check inside the
  resolve; each then holds a pooled connection through one standby round trip.
- A knowledge job version ClickHouse lacks is projected again by the ingest run only when
  `pg_jobs.get(..., durable=True)` returns the same version: one only the primary holds
  would come back through `pg_jobs.adopt` after a failover lost it.
- A graph fence (`graph_holders`) reads the heads of the values it names with a plain
  read: a durable one would add a transaction and a standby wait to every fence. What it
  sends is built from rows the caller committed or ClickHouse holds; the head only
  decides whether they still stand. In the fence's own request the head is that
  request's commit, and another session's head is visible only once its standby wait
  ended. A commit whose wait was cancelled is the one gap: a failover that loses it
  leaves the edges the fence kept or ended for it.

The rule for any other path: a ClickHouse send fed by a Postgres read sends only what
the caller committed or claimed, or reads durably first. A decision that only changes
Postgres state is covered by its commit when the transaction that commits it also made
the read.
`tests/unit/test_pg_durable_reads.py` pins every caller of a journal read with the reason
it holds.

The guarantee holds when a failover promotes a standby of the synchronous set holding
the highest flush position, which a strict HA manager does
([Postgres operations](../operations/postgres.md#self-hosted-postgres)). A manager that
is not strict empties `synchronous_standby_names` when its standby drops; commits are
then the primary's alone, as under `LOOM_PG_DURABILITY=local` with no standby named: a
failover may lose acknowledged writes and ClickHouse keeps their rows. The reconcile
after a restore removes none of them
([backup and recovery](../operations/backup-and-recovery.md)); the paragraph on the
reports under [Erasure](#erasure) says which reads still show them. Such a failover is
reconciled as a Postgres restore to the promoted node's last replayed commit, but that node
also holds what the deployment committed on it before it stopped. An erasure the failover
lost runs again by scope, with no bound in time, so the reconcile refuses when its scope
holds a write committed after it completed, and the copy is then restored from a backup to
the point instead
([after a Postgres failover](../operations/backup-and-recovery.md#after-a-postgres-failover)).

With the standby detached, a claim waits up to `LOOM_PG_STATEMENT_TIMEOUT_MS` plus one
second and the pass ends as a Postgres outage does; a claim whose wait was cut keeps its
rows leased until `LOOM_PG_DELIVERY_LEASE_SECONDS` ends after the standby is back, and
searches in those namespaces wait for it at the barrier. A redaction or an erasure locking
a claimed delivery waits behind that commit up to `LOOM_PG_COMMIT_LOCK_TIMEOUT_MS`, then
answers its retryable 503, as its own commit would while the standby is down.

### Retention sweeps

Rows that have served their time are deleted by two always-on workers, not by the
delivery passes: `pg_retention_sweep` deletes idempotency keys past their 24 hours,
erased memories' ids past `LOOM_PG_ERASURE_EVIDENCE_HOURS` (with the usage counter row
of each that no head holds) and taken-over settled deliveries past the insert bound;
`knowledge_pg_retention_sweep` deletes erased documents' ids, settled knowledge
deliveries and ingestion jobs no run has saved for 30 days. They run whatever
`LOOM_PG_DELIVERY_ENABLED` says, so switching delivery off around a ClickHouse incident
does not stop retention, on the delivery passes' busy and idle intervals, and run only
under the Postgres authority. Two workers, one per plane, because each plane's sweeps
live in its own store.

Each sweep is one statement in the module that owns its table (`DELETE ... WHERE ctid IN
(SELECT ... ORDER BY <time> LIMIT n FOR UPDATE SKIP LOCKED)`), batches of
`LOOM_PG_DELIVERY_BATCH_ROWS`, round-robin across a worker's sweeps until each comes
back short or half the pass deadline has gone (`server/workers/pg_sweep.py`). A batch
starts at the largest time the sweep has deleted, not at the head of its index: the
entries of deleted rows stay in the index until vacuum removes them, and while the
transaction horizon is held (a long transaction, a replication slot) vacuum cannot, so a
walk from the head reads every one of them again and soon outlasts the statement
timeout. That position is the pass's cursor in `loom.worker_status`, so a restart, a
deploy or a lease handover resumes it. Two copies of a pass during a handover are
harmless: each skips the rows the other holds.

Rows can arrive below a cursor (one a concurrent sweep skipped, a job imported with an
older update time, a delivery settled after its lease), so once every
`LOOM_PG_SWEEP_RESCAN_SECONDS` a sweep walks from the head again, until a batch comes
back short or reaches the cursor. A rescan batch that fails (under a held horizon it
times out) is a noted failure on the pass, not a failed pass: the sweep goes on from
its cursor and tries again after the interval, so a held horizon costs one timed-out
statement per sweep per interval. Deletes made while the horizon is held free no space
until it ends, and the rows below a cursor can wait for the first rescan after it. With
no cursor and no completed rescan (the cursor was lost and the rescan failed) a sweep
waits for that next rescan. A rescan counts as tried once its first batch is sent, so a
pass that ends before a sweep's turn leaves its rescan due. Any other batch that fails
fails the pass, once the worker's other sweeps have had their turns, so one table's
failure stops retention on none of the others.

One sweeper per table is the design: at the default batch a sweep deletes thousands of
rows a second of loop time, several times the idempotency keys a cell is sized for, and
a cell whose keys arrive faster than its sweeper deletes them is past its sizing for
other reasons first (the request path's commits and the transaction ids they use). Such
a cell shows a growing `loom.pg.sweep_backlog_age_s` and is closed to new orgs
([monitoring](../operations/monitoring.md#retention-sweeps)).

The swept tables (`idempotency`, its TOAST table, `erased_memories`, `erased_documents`)
and `audit_outbox` are vacuumed as queues, by 1000 dead rows rather than a fraction of
the table, with no cost settings of their own, so they stay in the shared autovacuum
cost balance at the cell's rate (`023` to `026` in `schemas/pg_migrations/`, one file
per table); `knowledge_jobs` and `memory_deliveries` already were. Postgres 16 skips the
index pass of a vacuum that finds dead items on under 2% of the heap's pages, so a small
threshold does not cost a full index scan per cycle. `idempotency` has `fillfactor` 90.
Partitioning is declined: `idempotency`'s primary key `(org, key_hash)` is what replay
relies on, and a takeover moves a key's expiry, so a key could exist in two daily
partitions.

## Idempotency

Under this authority an `Idempotency-Key` is a row of `loom.idempotency`, keyed by
`(org, sha256(v3, org, subject, op, key))` as on the ClickHouse authority, and it fails
closed (Postgres down is 503).

| The key's row                               | A request with the key gets                                                                                                                                                                                                                                  |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| none, or expired                            | it runs, holding the row (`running`, a 60 s lease, a token)                                                                                                                                                                                                  |
| another request digest                      | 409 `IDEMPOTENT_CONFLICT`                                                                                                                                                                                                                                    |
| `done`                                      | the stored answer                                                                                                                                                                                                                                            |
| `running` or `committed` under a live lease | 503 `IDEMPOTENT_IN_PROGRESS`, retryable                                                                                                                                                                                                                      |
| `committed`, lease over                     | 200 with the committed revisions' identity (`memory_id`, `version`, `content_sha256`, `memory_key`) and `idempotent_replay: committed`; for `memory.bulk_set`, `written` names the rows the batch committed, in their commit order, not one result per entry |
| `committed`, an erasure removed a revision  | 404 `RESOURCE_NOT_FOUND`, for the whole request                                                                                                                                                                                                              |
| `running`, lease over                       | it runs, under the next token                                                                                                                                                                                                                                |

The commit marks the key `committed` in the same transaction as the revisions, and only
under the token its request holds: a request a retry took over can no longer commit
under the key, and answers 503 `IDEMPOTENT_TAKEN_OVER`. A request that answers without
committing deletes its claim, so a retry runs at once. Keys are kept for 24 hours; a
retry after that is a new request.

## Erasure

The first step that erases is `pg_memory.delete` (`server/erasure/store/steps_pg.py`);
a namespace erasure only stops the namespace's document sources before it. The step
(`steps_pg._erase_once`) removes the scope in pages: transactions of at most
`pg_erasure_page_rows` heads and revisions (2,000 by default; a memory with more revisions
is a page of its own), so a page's hold grows with the page, not the scope, except a user
page's reads of its dependents, which scan the consolidated heads and the held writes of its
namespaces (no index on the tags bounds them), and the last page's delete of the held writes
left in the scope, decided ones included, which grows with the scope's held rows.
Each page is cut from what the scope still holds, with no cursor or list carried
between pages, so a rerun after a crash resumes where the last committed page left off.
Each page takes the scope's refusal locks exclusively (`refusals.lock_erasure`,
`refusals.lock_namespaces`). A namespace page takes its namespaces' locks. A user page
takes the user's `user_erasure` lock, which every commit of the user's rows tries, reads
its cut, then takes, in sorted order, the locks of the cut's namespaces, where the
consolidated rows the user's rows fed are; a commit of another user into another
namespace is not refused by the page's locks.
Erasure pages order among themselves on the organization's refusal lock, which no commit
takes: a namespace page shares it and a user page holds it exclusively, so no other
erasure removes rows of a user page's cut between its read and its namespace locks.
Between pages the erasure holds no lock: publishers and a migration's lock wait for at
most one page. The open ledger row of the erasure refuses every commit it may reach, on a
page and between pages: a user erasure's, every memory write of the organization
([memory consent](memory-consent.md)). A commit that has not taken its refusal locks yet
answers 503 POSTGRES_UNAVAILABLE at once, and its retry after the erasure refuses a write
of a memory the erasure removed, and a verdict in flight that links one is reached again.
A ClickHouse send is refused at once the same way: a flush whose send an erasure refuses
sends each commit alone, so only the erased scope's are left to the publication lanes; a
lane's pass releases that namespace's claims and sends the rest; and the embedding worker
leaves that namespace's stubs for its next pass. A send the open ledger row refuses
(`refusals.ErasureUnfinished`) is held back with no attempt counted: the flush sends each
commit alone; a delivery pass and the embedding worker hold back a namespace the row reaches
whole, as for the refusal lock. A namespace that only session erasures refuse is held back
in part: a delivery pass releases each claim the row refuses and publishes the others, and
the embedding worker sends that namespace's vectors again a session at a time, leaving only
the refused sessions' stubs for its next pass.
A commit that holds the locks makes the erasure wait, and the erasure removes what
that commit wrote in the erased scope. A user's page takes, before the user's own rows,
the consolidated rows those rows fed in their own namespace, so a user row leaves in the
same page as its summaries: a later page finds a summary only through the keys the user
still holds. Each page then advances the generation of every namespace it removes rows
from, after locking the page's heads, in a commit's lock order, so an admission that
captured the old one checks the gap again, a commit that judged it judges again, and a
redaction waits on it. It moves the audit rows ClickHouse does not have yet to
`loom.audit_outbox`, deletes the page's [usage counters](#usage-counters), journal rows,
staged vectors, redaction rows, revisions (and with them their deliveries) and heads,
then the [content key](#content-keys) of each of its memories that no head or revision
holds any more, then its [held writes](#held-writes), whose text it refuses first, and reads
the latest lease among the deliveries it removed. The last page also deletes every held
write left in the scope, and only it marks the saga's step, so a restore to a point between
pages runs the step again.
Between pages, a head read can find part of the scope removed and part still served.
After the last page the step waits until every publisher of a delivery any page removed
has stopped: a publisher sends nothing past its lease, every insert it sent starts on
the server within a transit allowance of the lease's end (a later one is refused,
carried table or not), and it runs for at most the write limit (the ClickHouse write
timeout, or 60 s when it is 0). What the wait covers is what the authority publishes:
the memory rows, search documents, audit rows, decision records and old vectors'
retirements its deliveries owe. A write's own
ClickHouse copies of search rows after its publish (a delete's or expiry's vector
retirement, a fence, a lift, a status or expiry mirror) and
what is derived from it (the graph projection, conflict judging, the background
workers) are writes like any other: one racing an erasure of its scope is the race it
is under the ClickHouse authority, and the erasure's ClickHouse steps and residue census
cover what lands before the census. A delivery another holder took over and finished is
kept settled until that bound has passed after both its lease and its `fenced_until`,
since the publisher it replaced may still be sending, so the erasure waits for it too;
a parked delivery is waited for by its `fenced_until`, the last moment a holder that no
longer holds it may send (the lease of its last holder when a claim parks it, or the
time of a failed publish). The ClickHouse steps run after that wait, which is part of
`erasure.request`'s answer when it runs the saga: about 80 s past the latest such lease
with the default settings. Between the wait and those steps, `memory.refusals.delivered`
records refusals from the scope's memory rows and search documents in ClickHouse, the one
capture of those two tables: `memory.refusals` reads neither under this authority, since a
delivery's send takes no fence for its drain to wait out. A replay after a restore does not
run it; a resumed saga that runs `pg_memory.delete` again runs it again too, and an erasure
requeued after a Postgres restore runs both captures again, which record only what
ClickHouse still holds. So each capture page's refusal rows also go to ClickHouse's
`loom.memory_refusals`, the refusal twin: a page of `memory.refusals` or
`memory.refusals.delivered` once its transaction has committed and before the step's
checkpoint, and a page of `pg_memory.delete`, whose commit removes the history its refusals
come from, before it commits, so a twin insert that fails rolls the page back.
`loom reconcile` copies an erasure's rows from there back into Postgres before any of its
steps runs again: a refusal the restore undid whose source rows the saga already removed
comes back too ([backup and
recovery](../operations/backup-and-recovery.md#restoring-one-store)). The twin holds
every row Postgres committed and is read only by that copy; a ClickHouse restore loses
those written after its point ([rolling-upgrade rule 265](rolling-upgrades.md#the-rules)
says what that leaves). Each removed id's evidence in
`loom.erased_memories` keeps `quiet_at`, when no publisher of what that run removed can
still land a row: a run that finds the rows already gone (an earlier one deleted them
and stopped before its wait) waits until then: for a namespace scope, that namespace's
evidence; for a user's, the org's, which names no user, so another erasure's wait in
the org is waited out too.
The idempotency step fences the org's claims in flight (a new token: none of them
stores an answer) and records when in `loom.idempotency_fences`, holding the org's claim
lock for those two statements only; a request that meets the lock answers
`IDEMPOTENT_IN_PROGRESS` and retries. It then deletes the answers claimed before that
time, which the census also counts; a retry that takes over a fenced claim restarts its
`created_at`, so its answer is not residue.

The audit trail outlives the memory, and the erasure does not wait for ClickHouse to
take it: the delivery pass publishes the outbox once no publisher of those rows can
still land them, one namespace at a time, skipping a row already in `loom.audit_log`,
and deletes what it published. A refused row is counted and retried, and parked after
`LOOM_PG_DELIVERY_MAX_ATTEMPTS`, by the claim after its last one's bound, once its last
send can no longer land (`postgres.parked_audits` in
`/v1/health?include=postgres`); an unavailable ClickHouse, or a claim that ran out,
counts nothing. The outbox holds keys and ids, never values, as `loom.audit_log`. A
delivery claimed within the insert bound of the lease (or fence) it replaced sends its
audit row the same way, due once that holder can no longer land it, so the claim's
read of `loom.audit_log` cannot miss a copy still in flight and write the row twice.

The same transaction keeps the namespace and id of every memory it removed in
`loom.erased_memories`; by namespace, since a namespace restored from another's snapshot
keeps its memory ids. A write built from a head read before the erasure (a touch, a pin,
a worker) is refused at its commit with 404, after the refusal locks the erasure held,
so it cannot bring the memory back. The evidence lasts `LOOM_PG_ERASURE_EVIDENCE_HOURS`,
judged by its age where it is read; the retention worker sweeps expired rows to reclaim
them, and a refusal never waits on that sweep. An erasure of an id whose evidence has
expired starts it again. A `namespace.restore` into the namespace leaves out the
snapshot's memories whose evidence is kept (their rows cannot be told from a stale
writer's), restores the rest, and counts the ones left out in `counts.erased_skipped`. A
replay of that `snapshot_id` writes nothing, so it does not bring them back (two
restores of one snapshot at once both write, and the evidence leaves the memories out of
each); a snapshot first restored after their evidence expires writes them, as every
restore does under the ClickHouse authority, which keeps no evidence. Deletion evidence
protects only the namespaces the erasure removed the memory from, and only while it is
kept: a snapshot taken before an erasure brings its memories back into any other
namespace, on either authority; re-run the erasure after such a restore. A restore
commits in batches of `LOOM_PG_RESTORE_BATCH_ROWS`, each within a request's lease; once
one batch's publication is pending, the rest are only committed, claimable by the
publication lanes at once, and the restore completes with `publication_pending`: until the
lanes have published them, a search or a semantic write in the namespace answers
`PROJECTION_BEHIND` past its wait. An erasure that lands between the restore's check and
a batch refuses that batch with 409 `PRECONDITION_FAILED`: the batches before it stay,
and the retry writes every memory again, without those. A memory the erasure did not
remove (one deleted before it ran) that a restore writes while the erasure is still
running is residue of the scope's own rows that fails the saga, which is run again.

The residue census counts `pg:loom.memory_current`, `pg:loom.memory_revisions` and
`pg:loom.idempotency` beside the ClickHouse tables, over the scope's own rows: an erased
id cannot come back while its evidence is kept, since its commit is refused. A user's
consolidated dependents (the summaries a `src:` tag pairs with a key the user wrote in
the row's namespace) are counted in ClickHouse, with their history, chunks, entity vectors
and graph links ([erasure saga](memory-architecture.md#erasure-saga)), and not in
Postgres. A Postgres table that holds no memory content is listed with its reason
(`PG_NO_MEMORY_CONTENT`). The source worker tables name a canonical sign-in subject and
never an end user (`user_id` is `-`), so only a namespace scope counts them
(`PG_NAMESPACE_ONLY`); an owner's deletion removes the subject's rows
(`pg_mcp_worker_enrollment.SUBJECT_TABLES`,
[worker account stores](mcp-source-worker-boundary.md#worker-account-stores)). An
account row names a token in its worker's secret mount, and the worker deletes it
before the row goes: a namespace erasure's `worker_credentials.revoke` step runs after
`memory.refusals.delivered` and before `pg_knowledge.delete`, deletes each account row
its worker confirmed, fails as retryable while one is unconfirmed, marks nothing in
`erasure_ledger.pg_steps` and is never part of a restore replay; an owner's deletion
makes the same pass before it deletes the subject's rows. Under the
ClickHouse authority the saga has no Postgres step and the census no Postgres rows.

A reader that must not keep or serve what an erasure removes checks a fence
(`server/erasure/app/ledger_reads.py`): the erasures unfinished since it started, all of an
organization's (`unfinished_since`) or those that may reach one namespace
(`unfinished_reaching`), or the namespace erasures that will still run
(`open_namespace_erasures`). Under the Postgres authority each fence is one read of
`loom.erasure_ledger` through the index `erasure_ledger_unfinished` on
`(org, completed_at)`: the rows with no completion, abandoned ones among them, and those
completed since the reader started, less the clock margin, are two ranges of it, and the
write path's reads of the open rows use it too. The row is written before the saga's first
step and completed after its last, so the fence holds while any step may run, and a
completion the saga could not record leaves the row open until the recovery pass copies it.
The row follows ClickHouse's: each `in_progress` checkpoint of a run clears an abandonment
after ClickHouse's checkpoint lands, so the recovery pass, which reads ClickHouse with
sequential consistency, finds none to copy back, and a completion replaces one.
`loom erasure-re-verify --resume` writes that checkpoint before the first step of an
abandoned saga it runs again. The recovery pass abandons a saga whose attempts are spent once
its row has had no checkpoint for 300 seconds, so a run whose step takes longer reads as
abandoned in either mode until its next checkpoint, as it does after a pass that read
ClickHouse just before one: for that time the fences that leave abandoned sagas out
(`unfinished_reaching` with `skip_abandoned`, `open_namespace_erasures`) miss the run. A
completed row is swept after `LOOM_ERASURE_LEDGER_DAYS`, an unfinished one only once
ClickHouse's ledger TTL (90 days) would drop it, since ClickHouse's fences hold on it until
then. Under the ClickHouse authority each fence reads `loom.erasure_requests` with `FINAL`
and sequential consistency.

Under the Postgres authority `namespace.snapshot` reads the heads the authority holds,
so a delete ClickHouse has not published, or never will (a parked delivery), is not
snapshotted. `namespace.inventory`'s memory counts read ClickHouse once it holds every
revision committed so far, at the same barrier as a search (503 `PROJECTION_BEHIND` past
its wait), and read it sequentially on the barrier's decision; a parked delivery is not
waited for.
`namespace.worklist` and `curator.status` read at the same barrier and fail the same
way; after its per-kind limit the worklist lists a row only while the row is its key's
live head at the version
ClickHouse read, in the same redaction state, so a row the authority no longer serves
leaves the list and stays in its kind's `total`. A call the barrier sends to sequential
reads shares the read of a kind of entries only with calls that read sequentially too, so
two reads of a kind can run at once for one namespace. The
diagnostic reports (`namespace.audit`, `namespace.validate`, `namespace.tune`,
`memory.inspect`, and `knowledge.inspect`'s decision counts and memory findings) start
at the same barrier, but a wait that runs out, or a Postgres that does not answer, does
not fail them: they read what ClickHouse holds and name `projection` in `skipped`, and
audit and validate also in `coverage`, which then is not `complete`. As a search's does,
the wait may publish another writer's lapsed deliveries. A finding cites a sampled row
only while it is its key's live head at the version ClickHouse read, in the same
redaction state, with the hash of the value `memory.get` serves there; a row rewritten,
deleted or redacted since is not cited.

After a failover that lost acknowledged commits, ClickHouse holds revisions the
authority no longer has, and `loom reconcile` removes none of them. A report then
lists and cites only what the authority's head still shows: a lost proposal leaves the
worklist, a finding on a lost value has no `evidence`, and no report holds a lost value
or a lost version number. Its counts may include a row ClickHouse kept (a kind's
`total`, the audit's summary, the inventory's sections). An audit finding lists a
sample read from the memory tables only while the authority holds a head under the
sample's key, live or deleted, judged in one statement for every finding
(`namespace_audit.drop_unheld_samples`): the sample of a key the authority never held is
left out, the finding keeps its count and answers `samples_complete: false`, and a
judgement Postgres does not answer leaves out every such sample and names `samples` in
`skipped`. The hot keys of `exact_key_store` are keys callers read, taken
from the call ledger, and are listed whatever the authority holds. `memory.get` answers
from the authority, and `memory.list` and `memory.inspect` return no row of a lost
revision. `memory.history` lists the versions the authority's journal holds under the
key's identity, in one statement for the page (`pg_memory.held_revisions`); it reads
ClickHouse again without a version the journal does not hold, so the versions on either
side of it are compared with each other and the newest one the authority holds has an
open `held_for`. `memory.search` drops a hit whose key has no live head, and, for a key
the authority still holds, a hit whose document carries another content hash than the
head: ClickHouse's document of a lost rewrite is not served, and the key is found again
once it is written. The reconcile changes none of these answers.

A `memory.set` of a key with no live head, a
copy of a head its writer read (`lifecycle.insert_versions_over_heads`: a tombstone, a
status, a pin, a touch, the supersessions and cascades of any write), `memory.reject`,
`memory.clear` and a period digest's row are done once committed, even when their
publication is pending: the publication lanes publish them, a search serves a hit only while
the authority's head shows its content, and a point read answers from the authority. The
write goes on as on the ClickHouse authority, where a row once inserted stands: what it
derived retires, its webhook is sent, and a ClickHouse follow-up that fails answers its own
error. A by-id write is confirmed by its commit, which keeps the newer version: a row older
than the head it was read from is overtaken. Every other write answers 503
`PUBLICATION_PENDING`. `memory.bulk_get` (and the OKF export, which reads values through it)
answers from the authority's heads, as `memory.get` does, and so does `erasure.export`'s
memory section. `memory.list`, in either order, starts once ClickHouse holds every memory
row the namespace committed, at a search's barrier (503 `PROJECTION_BEHIND` past its wait;
an `as_of` replay too, since the history it reads holds a write only once flushed), so a
write is listed once it answered. It serves a ClickHouse row only while it is the
authority's live head at that version, redacted or not alike (`lifecycle.served_rows`), so a
delete, a rewrite or a redaction ClickHouse has not published is not read back.
`memory.definitions.disputes` waits at the same barrier, finds in ClickHouse which
definitions share a name, and serves each from the authority's head, so it compares the text
`memory.get` serves.

The background reads whose rows go to a model, or onto a plain derived row, keep to the
same rule; two of them also keep ClickHouse's row while the authority's head is only a
copy of it. A period row takes a source's entities, as ClickHouse read them, only when
the authority's head is the row read or a copy of it with the same id and text, active
and not `high`; a period row written while a source is left out goes without that
source's entities until the period is rewritten, since a later pass skips a period
already written unless asked to rewrite it. Under Postgres a period counts as written
once the authority holds its head, before ClickHouse has the row. A pass that cannot read
a period's sources writes no period, and a later pass writes it. The observation
extractor's session context keeps ClickHouse's row, its dates included, while the head is
still an observation its statement selects (so not `high`) with the same id and text,
such as one an earlier pass marked DONE; the batch it distils is read from the
authority's heads, as a copy writer's is ([Redaction](#redaction)). The conflict resolver
sets aside a row with a flagged peer whose delivery ClickHouse has not published, with no
model call and no attempt counted, for `LOOM_PG_DELIVERY_LEASE_SECONDS` at a time. A
structured profile built short of the facts it counted reads as `stale` and is built
again after the cooldown, a model call each time while a fact stays behind. A structured
build that was served none of the facts it counted makes no model call: it replaces a
served profile with the all-`null` one, written again after each cooldown, and writes
nothing for a user with no profile served.

Until a parked delivery lands (`postgres.parked_deliveries` in
`/v1/health?include=postgres` counts them), the rows these rules leave out stay out of
the background reads, and so does a resolver row whose flagged peer is in that delivery.
A user with no profile served whose facts are all behind sorts with the other users that
have no profile under the schema, ahead of the rest, and a pass reads such a user's facts
once per scan of the namespace, with no model call. While those facts' deliveries are
parked, such users can fill that namespace's share of
`LOOM_STRUCTURED_PROFILE_MAX_USERS_PER_PASS`, and what the pass has left, on each pass
until the scan list moves past them; while they fill a whole scan, the namespace's other
users wait for the deliveries.

A recovery listing (`include_tombstoned`) checks deleted rows too, and lists a row the
authority has since only deleted (nothing it filters on changed: the columns it reads, a
trace or status filter; never under `as_of`) as that deleted head, with ClickHouse's
preview of the text (`lifecycle.recovered_rows`); a row restored, or changed otherwise,
since ClickHouse's copy joins either listing once ClickHouse holds it. Open against the
isolation gate: reads of ClickHouse alone, among them `memory.keys`, `memory.statuses`,
`memory.proposals`, `memory.related`, the graph walk's recent seeds and
`memory.aggregate`, show a write the authority holds once it is published. A decision
record's writer counts as live only if the authority holds its
decision head; whether a live decision is still proposed is read from ClickHouse alone.

The blacklist sweep waits until ClickHouse holds the memory rows committed in the
pattern's scope (503 `PROJECTION_BEHIND` past its wait), matches there with a sequential
read, then pages through the live heads whose memory row ClickHouse keeps refusing (a
parked delivery) in the deliveries' key order, so a sweep takes longer with the parked
backlog `GET /v1/health?include=postgres` reports. It judges each head the authority
holds with the same RE2 match before it tombstones it, and leaves a head whose version is
above the tombstone's. Its `matched` counts what ClickHouse matched and the parked heads
it tombstoned. A failed match query is answered in `error`. A failure while tombstoning
is the call's error until a row may have landed, and after that the sweep answers what
landed, with `error` set; `blacklist.add` reports either in `sweep_error` with the pattern
kept. A commit whose answer was lost may have landed: its tombstones are in the
authority, each with its audit row, and the answer does not count them; their
`memory.tombstoned` events and `memory_drops` count are not sent.

A deleted decision's record is retired once its tombstone is committed, as a target of
its delivery of its own (`DECISION_RECORD`, apart from the memory row a search waits on):
the request's publish or a publication lane retires it
(`pg_publish.retire_decision_records`), so a commit whose answer was lost loses its record
too. The retirement keeps a record whose writer the authority holds live and copies only
records below a version it draws just before reading the live writers (within the hosts'
clock skew, as every version is), so a decision recorded again since keeps its record. Its
ClickHouse copy starts by a deadline the server checks on its own clock, within the
transit allowance of the lease's end as every insert under a lease does, so it never
lands after an erasure has waited out its publisher. One that fails stays owed, is
counted and parks on its own at `LOOM_PG_DELIVERY_MAX_ATTEMPTS`. Under the ClickHouse
authority a delete retires the record itself, and `memory.clear`'s in-place update
retires none.

A commit whose row is not embedded (made 'high', or of a type that is not searchable)
over a head that was owes the retirement of that head's vectors the same way
(`OLD_VECTORS`), on every write path: the commit decides it from the head it locks,
whatever version the write read. The publish retires them once the rows are in and
clears the target; when that fails the answer is `PublicationPending`, and the delivery
worker retires them under its lease. Either way a redaction of the key may be purging
those rows while the retirement is in flight, so its tombstones keep only each row's sort
key and partition, with no text or vector, and running it twice changes nothing. A
`memory.restore` of such a key's deleted row mirrors a row with no text or vector, and an
`as_of` replay from before the retirement does not find the key's vector.
On the ClickHouse authority a retirement copies the retired rows as tombstones, so a
restore and a replay keep their vectors.

A publication lane builds a search document while the key's head is the revision, or a newer
live, embedded and unredacted copy of the same content (a pin, a touch, a status), which
owes no document of its own: the document is then built from that head's row, its status and
tags with it. Under any other newer head it builds none, since one would land live above
that head's retirement.

`memory.import` decides what to skip from the authority's heads.

## Redaction

`memory.redact` scrubs the version's text in the heads, the revision journal and the
journal's payloads, and deletes the staged vectors of every version it scrubs, in one
transaction (`pg_memory.redact`). The same transaction locks the deliveries of the
scrubbed revisions, reads how long their leases have left, and fences them: a new token
and an ended lease, so a publisher still holding one can neither renew nor complete it,
and the next claim publishes the scrubbed revision. The ended lease is kept
(`fenced_until`): its holder may still be sending the old text until then. A retry,
which also reads the deliveries of the copies the first call scrubbed, waits it out, as
does an erasure of the scope. The sweep keeps a settled delivery until its
`fenced_until` and the insert bound have passed. A parked delivery stays parked; its
`fenced_until`, the last moment its last holder may send, is what the wait covers, and
the ClickHouse scrub covers what ClickHouse already has. That scrub runs once every
holder is waited out, as an erasure waits (`pg.wait_out`): `memory.redact` answers after
that wait, which with the default settings reaches about 80 s past the lease of a
publisher that held a delivery of the key, the 30 s delivery lease included when the
publication lanes held it.

A redaction (it takes no refusal lock) acts on the key of the version it names (a namespace
restored from another, or into itself under another agent, keeps the memory's id under other
keys and fresh versions). It locks the key's heads, as a commit does, and checks the key's
live head again inside its transaction, under the head's row lock, with the locks it checks:
a head written or restored since answers 503. It then advances the namespace's generation,
before it changes anything, so no commit lands between its statements, and a commit that
judged the namespace before it judges again. A write that rechecks the head it read treats a
redaction since as a moved head: `memory.set`, `memory.bulk_set` and `memory.clear` start
over from the scrubbed head, and `memory.update_by_id` answers 503 `ADMISSION_CONTENDED`,
its retry reading the scrubbed head. A scrubbed head keeps its content hash, and search does
not serve it until it is written again; a new value written over it is not redacted.

A delete, a restore and every copy writer copy the head they read, so the versions of
the key right after the redacted one carry its text until the key holds other text (a
restatement of the same value is a copy too) or its live head is reached: they are
scrubbed with it (`redaction_lineage`), and a restore of a key so deleted answers
`redacted: true` and writes nothing. Text written anew later is reached by redacting
that later version. The named version takes the latest redaction's time and reason; a
copy keeps its first, unless it is redacted and still stores a rejection reason: that
copy is scrubbed again and takes the latest
([rolling upgrades](rolling-upgrades.md#the-rules)). A retry names every copy again, so
it reaches a store a failed call left, and `memory.redacted` is announced again for
each. The copy writers (a lock,
a touch, an unpin, a verify, a move, an expiry, a delete's tombstone, a status mark, a
supersession, a cascade tombstone, a label or demote by `memory.apply`, a proposal's
decision, an entity or crystallize tag, a restore) are built from the head the authority
holds (`lifecycle.current_heads` where the read was ClickHouse's, leaving out a row
whose head moved on since unless the newer head still qualifies) and commit only over
that very version: a value, a delete, a pin, a lock, a status or a redaction since
answers 503 `ADMISSION_CONTENDED`, for the whole call, and the retry reads the newer
head. A row of a `memory.apply` call whose head moved answers `refused` in the call's
answer, not a 503.
`namespace.rollback` commits a batch at a time over the heads read just before it,
so a head that moved answers 503 with the earlier batches written, which its audit row
counts. A retry plans again from the heads as they are: a key an earlier batch already
returned to its old content is written again, as a new version of the same content.
Under Postgres it plans from ClickHouse's history once ClickHouse holds every memory row
the namespace committed, and, for a rollback that applies, every search document too
(503 `PROJECTION_BEHIND` past the wait), so a key written just before is planned too,
and it reads each version it reinstates from the authority's revisions, which a
redaction scrubs before ClickHouse's copies, and its commit refuses (503) one a
redaction scrubbed since it read it. A version held redacted comes back redacted, with
no search document. A reinstated version is a new version of the key: a later redaction
of the old one does not reach it, so delete the key, then redact that version.

A `memory.restore` that undoes a retirement starts from the status of the key's newest
earlier version that is not `superseded` (`memory_repo.status_before`), matched by the
key as well as the memory id. It brings back `conflicted` only while a peer is still
conflicted and lists the row, and `duplicate` only while the original it repeats is
still served. Under Postgres that status is read from the authority's revisions:
ClickHouse's history may still lack one whose publication is owed.

A `high` row (`memory.set`, `memory.bulk_set`, `memory.update`, `memory.update_by_id`,
`memory.restore`, `namespace.rollback`, a consolidation's summary, the sensitivity
sweep's relabel) is fenced whenever its commit may have landed: its answer received,
lost, or the write cancelled from its COMMIT on. One whose answer was lost is judged by
its key's head read with `FOR SHARE` (`pg_memory.settled_head_versions`): a COMMIT still
waiting on the synchronous standby holds the head's row and is not yet visible to a plain
read, so the read waits for it, each head's lock within `LOOM_PG_COMMIT_LOCK_TIMEOUT_MS`,
in the commit's key order, and is rolled back, so it never waits on the standby itself.
The row is fenced when it is the head, or when the key has no head (a first write still
in flight, which no read can wait for); a head below it did not take the write, and one
above it belongs to a later write. When the heads cannot be read every row is fenced and
recorded as a `fenced_outcome_unknown` drop: one that did not land leaves its key's
previous head out of search until the key is written again. A restore whose answer was
lost reads its head back the same way: a head below it settles that it did not land
(heads only move up), answered as a retryable 503; a head above it or none leaves the
outcome unknown, answered as one with `outcome_unknown`. A sweep relabel whose commit may
have landed unanswered, its answer lost or its pass cancelled from its COMMIT on, is
fenced the same way. The fence runs to its end when the request is cancelled. A fence
that fails then answers as the commit does: its old vectors still retire with its
publication, or through the publication lanes when that fails (`OLD_VECTORS`), and a copy
still in flight goes unfenced until a later write to the key fences it; the drop ledger
records `fence_failed` with the key, or `fence_failed_outcome_unknown` when the commit's
own answer was lost. On the ClickHouse authority a failed fence is the write's error,
except a consolidation's summary, whose failed fence is recorded the same way.

The graph is judged from ClickHouse's rows, and no later scan reads a labelled row, so
the sensitivity sweep owes a 'high' relabel's facts (the triples and the edges its text
gave the graph) right before it commits, as `sensitivity_facts_owed` for the projection
repair. Once the relabel is in and ClickHouse holds it, the sweep closes them and
resolves the debt; otherwise (its publication pending, its answer lost, its pass
cancelled, its close failed) the repair closes them once ClickHouse's head of the key
reaches the relabel's version, a delete since included, and owes nothing when the
authority's head settled below it or the key holds no row. The repair leaves a debt
younger than ten minutes alone, as it does a follow intent; one whose close by the sweep
failed waits out those minutes, and one whose close by the repair failed is retried on
its next pass. The sweep and the repair read the authority's head with `FOR SHARE`
(`pg_memory.settled_head_versions`), so a COMMIT still waiting on the synchronous standby
is waited for rather than read as missing; a wait past `LOOM_PG_COMMIT_LOCK_TIMEOUT_MS`
leaves the debt for the next pass. The edge drop and the triple close each run whatever
the other does, and a fallback restate whose interval repair fails is owed on its own
(`triples_reconcile`, with the closes it made), as a reconcile owes it. A relabel that is
in and then fails or is cancelled is still announced; one whose answer was lost is not. A
`medium` relabel cancelled after its commit leaves its vectors untagged.

A writer that rechecks no head commits what it read, as on the ClickHouse authority: the
period digest (`loom period-digest`), `observe.record`, `namespace.restore`, the lesson
import, `memory.delete_version`'s write-back above its tombstone and the write fence's
lift. One racing a redaction can write the text back as a new version; delete the key,
then redact that version. A copy under another memory (`memory.copy`,
`memory.cross_promote`, a promotion to `loom.shared`) or under another key (a namespace
restored from this one, or into itself under another agent) is not reached by a redaction
of its source: redact it too. A `namespace.restore` or a lesson import writes the text
its payload carries, so a payload taken before a redaction brings the old text back.
`memory.consolidate` merges only the rows the authority serves, and commits its summary
over the head of the summary's key, with the merged rows as its sources, each still its
key's live head at the version read: a merged row deleted, written again, pinned, locked,
redacted or erased since the read refuses the cluster. Merged rows that keep moving
through `LOOM_PG_ADMISSION_ROUNDS` reads while they are retired stay live beside the
summary (`retire_contended` in the drop ledger), as does one held since the read
(`merged_row_left_live`). The summary's vector is written under the commit's lease, and left
owed to the publication lanes when it fails. A redaction of a merged source after the merge
does not reach the summary: redact it too.

The key's search rows that do not hold the live head's text are scrubbed after the
versions, from a read of the head; a redacted head counts as no live head. An embedding
row with a real content hash (64 lowercase hex) is judged by it against the live head's,
read from the authority, so under Postgres an older row ClickHouse still serves as the
key's live one goes; one with none or the placeholder `'0'` cannot be matched to a write
and is judged by its excerpt, whenever it landed. A hashed embedding row stamped after
the redaction began (a version stamp taken before it read the head, from that replica's
clock) is a newer write's and stays, unless it carries the redacted version's content
hash, as a restore's mirror of the old excerpt does; a write of the redacted text racing
the redaction therefore loses its search row until it is written again. A profile head
the redaction dropped bounds nothing: every profile row of the key is judged, and a fold
racing the redaction loses its search row until the next fold. Chunk rows carry no
version. Under Postgres the chunks of a long `memory.set` value are judged by the chunks
the key's live heads write, in any session, read from the authority: an older value's
chunks go though ClickHouse still holds them as live, and a write landing meanwhile
loses its chunks until it is written again. Any other chunk of the key (a conversation
chunk an extraction linked to it), and every chunk on the ClickHouse authority, is
judged by the chunks ClickHouse holds as live. On the ClickHouse authority a
`memory.set` chunk of the redacted value that a later write failed to retire still reads
as live and stays; deleting the key before the redaction removes it. An embedding writer
that holds no delivery lease (the embedding worker, a re-embed, the chunks of a long
value still being embedded) and read the text before the redaction can land its row
after the scrub, as can a copy of a key's live vector rows that read an older version's
row before the purge (a status mirror, a touch, a verify, a tag, the re-check after a
'high' write's fence). A later write hides that row from search, but only a retry of the
redaction removes its text: a chunk's tombstone keeps the content it retires.
Under Postgres the kept chunks are planned by the chunker of the build that redacts, and
a key written under a higher chunk cap keeps all its chunks. A fence row (no excerpt,
terms or vector) holds no text and stays. A restore racing a redaction ends by
authority: under Postgres the redaction answers 503 and its retry leaves the restored
head live, to be deleted and redacted again; on the ClickHouse authority, which holds no
lock on the key, a restore that lands before the redaction reads the copies is scrubbed
with them, and one that lands after keeps the text.

Under Postgres a reject copies only the vector rows of the head's own content hash, none
of a redacted, unhashed, 'high' or unsearchable head, and retires every other row below
its version with no text. It reads each key once (sequentially consistent on ClickHouse
Cloud), under its commit's lease and before its publish, so a redaction waits the copies
out; the copies sit at the reject's version, below any later 'high' write's fence, and
the key's entity vectors stay as they are. Until the publish lands, `memory_embeddings`
reads the key as rejected while `loom.memory` does not. `loom reconcile-status` holds
back a row whose key's head in Postgres is newer than `loom.memory`'s row, or gone (an
erasure not yet in ClickHouse), and counts it. Held-back rows count against its
`--limit`, so a namespace whose deliveries are parked can fill it. A reject that commits
after a pass reads the heads, and whose copies land before the pass's mirror re-reads
the vectors, can still be reverted by that pass; a later `loom reconcile-status`, run
after the publish, mirrors it back. A reject whose copy fails leaves the old rows live,
which search outside an `as_of` replay drops as stale until a later write retires them.

Outside the scrub, the redacted text stays where Postgres keeps old row images: the dead
tuples a scrub's `UPDATE` leaves until vacuum, the WAL, its archive and base backups. A
stored idempotency answer (`loom.idempotency`, kept 24 hours) may quote an excerpt until
it expires.

## Knowledge documents

`loom.knowledge_heads` holds the head of every knowledge source, keyed by
`(org, namespace, source_uri)`: the complete `loom.documents` row a read serves, with
its version, revision and whether it is deleted, and the revision and version of the
chunks it serves ([knowledge search](#knowledge-search)). `loom.knowledge_deliveries`,
keyed by `(org, namespace, source_uri, version)`, holds what a commit still owes
ClickHouse (bits: 1 the `loom.documents` row, 2 the retirement of the source's older
chunk versions), its own copy of the row, a lease and its token
(`schemas/pg_migrations/002_knowledge_documents.sql`, `004_knowledge_chunk_heads.sql`).

Every document write reaches Postgres through one funnel,
`documents.insert_one` / `insert_many` (`server/knowledge/store/documents.py`), which
takes the version its writer read (`over`, 0 for none). It first refuses a tombstone of a
document a [legal hold](legal-holds.md#three-layers) covers, reading the holds from
ClickHouse under either authority; then:

1. The writer refuses a row whose source URI or writer's id holds text Postgres cannot
   store (422 `VALIDATION_FAILED`; other text is kept exactly, in base64 inside the
   stored row), then inserts the new version's chunks into ClickHouse. ClickHouse reads
   them as live from the moment they land; search serves them once the commit makes
   them the head's ([knowledge search](#knowledge-search)). A write whose document does
   not land retires them (deletes them when an erasure removed what it was built from).
2. The commit locks the sources' heads in key order and replaces each only when it is
   not newer than the version the writer read (one behind it is adopted) and the new row
   is above both. Every writer stamps its version past the one it read, so a host whose
   clock runs behind still writes above the head. A head that moved refuses the whole
   commit (`HeadMoved`, 409 `PRECONDITION_FAILED`): the writer retires its own chunk
   version and the caller starts over from a fresh read. Two writes of one source
   therefore never both publish, and each revision number is taken once; a bulk add
   that names a source twice is refused (422) before anything is written. Every writer
   holds the source's claim from its read of the head to its commit
   ([living documents](living-documents.md#concurrent-writes)), so a head moves under a
   commit only when a writer that takes no claim, one of a build a release behind
   during a rolling upgrade, wrote the source. A write with `expected_revision` answers
   that refusal as `outcome: conflict`, naming the head it reads again, instead of 409.
3. Under its lease the writer inserts the `loom.documents` row and retires the source's
   older chunk versions (every writer that inserts chunks, and a delete; search serves
   the head's alone), then deletes the delivery under its token. A writer stopped after
   the commit answers 503 `PUBLICATION_PENDING`; the `knowledge_pg_delivery` worker takes
   the delivery once its lease ran out and publishes it from the stored row, parking it
   after `LOOM_PG_DELIVERY_MAX_ATTEMPTS` refusals
   (`postgres.parked_knowledge_deliveries` in `GET /v1/health?include=postgres`);
   ClickHouse unavailable counts no attempt.
   A second copy collapses into the first (`ReplacingMergeTree(version)`), and a
   repeated retirement retires nothing more.

A delete is a head whose row carries `superseded_at`; its delivery retires every older
chunk version, so a delete that loses the head to another write leaves that write's
chunks alone. A tombstone's retirement runs before its row is published, so once a
delete is visible its chunks are retired already, and `knowledge.restore`, which reads
the delete under the source's claim, answers a retryable 503 while a publication of the
source may still land (one owed, or one the worker took over and settled within the
insert bound of its lease): the delete's retirement could otherwise land after the
restore brought the chunks back.

`knowledge.get` and the writers' reads (`get_one`, `get_many_by_uris`) read each
source's head and its latest `loom.documents` row, and serve the newer version: the head
serves a commit ClickHouse does not have yet, and ClickHouse a row a build that commits
no heads wrote (one written before the namespace had heads, or by an older replica
during a [rolling upgrade](rolling-upgrades.md)). At one version ClickHouse's copy
answers: it differs from the head only by a stamp made in place, such as an older
build's erasure tombstone or an erased original. The source's next commit inserts or
replaces the head over that row: a commit is refused only by a head newer than what its
writer read, and of two concurrent first commits the second is refused. A head that owes
ClickHouse nothing while ClickHouse holds no row at its version (an erasure can leave
older writers' rows), confirmed by a sequentially consistent read (exact on ClickHouse
Cloud and a single server; a replicated cluster sends every Loom process to one replica,
[ClickHouse](clickhouse.md)), was purged by such a build; the read deletes it instead of
serving it. The retention TTL on `loom.documents` (`LOOM_RETENTION_DOCUMENTS_DAYS`, a
namespace's `retention_days`) would delete ClickHouse's copy alone and leave the text in
the head, so it is not applied under this authority, and the boot refuses the setting.
A namespace's `retention_days` leaves the document's chunks in `loom.chunks` as well, so
search still finds a document that stays.
A document whose source URI or writer's id holds text a Postgres key column cannot store
has no head: it is read from ClickHouse, and any write of it (a delete, a metadata edit,
a restore) is refused (422), so only an erasure removes it.

`knowledge.citations.check` reads the same two places twice. Its first read takes each
cited source's revision, version and text size, without the text, from the newer of the
head and the latest `loom.documents` row; its second is `get_many_by_uris` for the
documents it compares. A quote is therefore checked against a commit ClickHouse does not
have yet, and a document whose delete is committed answers `missing` before the delete
is published.

Neither ClickHouse read uses sequential consistency: every write that made a document
live committed its head, and the head answers for the caller's own write. A source with
no head (a commit taken back, an erasure, a head the read deleted, a document written
before the namespace had heads, a key Postgres cannot store) can only have moved toward
deleted, absent or an earlier row. So when a read finds such a source live, it reads
that source again with sequential consistency; the text read does so in the statement
that already confirms a head ClickHouse does not show.

Every document read that must see the caller's own write reads the same way (`own_write`
in `server/knowledge/store/documents.py`), inside the op's own sequential scope too: a
get, a delete or a restore of a document, a write's read of the heads under its source's
claim, the heads a proposal cites. A delete or a restore still reads the document's
chunks and parse record, and a delete its datasets, with sequential consistency, since
Postgres holds no copy of them. Under the ClickHouse authority each of these reads is
sequentially consistent.

A namespace costs at most four ClickHouse statements and two Postgres reads, plus one
head delete for each head that confirmation does not find. A request costs at most 16
ClickHouse statements, 8 of them sequential.

A source with no head that a lagging replica shows deleted or absent is not read again
and answers `missing`, even when it has an earlier live row: `missing` grants nothing,
and the window is that replica's lag.

`knowledge.inspect`'s document sections (the totals by format and scheme, the chunks,
the listed documents) read ClickHouse, so they can miss a commit it does not have yet.
The report reads the namespace's unsettled deliveries once (a delivery whose row landed
but whose older chunk versions are not retired yet counts). Any owed or parked delivery
is counted in `skipped` (`documents.projection: …`). When the deliveries read, the job
comparison or the listing check gets no answer, the first to do so adds
`documents.projection: POSTGRES_UNAVAILABLE: …` (covering the memory sections too,
which then do not wait), and Postgres is not asked again in the call; the job sections
say so under their own name when their jobs were not compared. An owed or parked
delivery or the outage makes `listed_complete` false; the job lines do not. An outage
the memory sections' own wait finds first is named `projection: …`. A listed row is
kept only while `get_many_by_uris` serves it at the version ClickHouse listed, live; a
document rewritten or deleted in Postgres since leaves the listing, counted in
`skipped` (`listed.heads: …`).

The removal of an assigned source and its sync turn ask which of the source's copies
have a newest commit that still waits on its publication (`pg_documents.owed_heads`,
`owed_heads_at`; [removing an assigned source](document-sources.md#removing-an-assigned-source)).
The statement's shape, not the planner's statistics, fixes the order of that read and
keeps it off the owed queue's index: a head is looked up only after its delivery, at the
delivery's address, and `settled` is tested after the delivery is read, so the index
that holds every tenant's owed deliveries cannot serve the scan. The planner still
chooses among the indexes that lead with the organization: with statistics taken while
both tables were empty, a head lookup can read the organization's heads. The read of the
heads at given addresses (`pg_documents.heads`, behind `get_one` and
`get_many_by_uris`) and the removal of a head that owes nothing (`drop_unbacked`) keep
`settled` off their delivery scan the same way: each reads it from the deliveries it
finds by the head's key. `heads` looks each address up on its own, so the length of the
list is no part of what the planner prices: read in one scan, a list longer than the
average organization's count of heads costs less through the index by user, which reads
every head of the caller's organization.

An erasure's `pg_knowledge.delete` step, after `pg_memory.delete`, runs on a connection
of its own in one transaction:

1. It takes each namespace's document lock (`pg.KNOWLEDGE_LOCK_KEY`) alone, which every
   commit holds shared, so no commit lands in a locked namespace between its read and
   its delete. A user's scope locks every namespace holding the user's heads, deliveries
   or dataset catalog rows (an approval adding a first Postgres row elsewhere is found
   by the residue census), reading again until no namespace more holds one. The user's
   namespaces that hold only ClickHouse rows are read for evidence without a lock: a
   commit there during the step makes a head carrying the user's id, which the residue
   census finds, so the saga fails and runs again. Until the transaction ends, a
   knowledge write in the locked namespaces, any user's, waits
   `LOOM_PG_COMMIT_LOCK_TIMEOUT_MS` and answers 503, so a scope with a long ClickHouse
   history holds them for its whole evidence read.
2. It locks the scope's heads in a commit's key order, deletes the deliveries, the heads,
   a namespace's source worker metadata
   ([worker account stores](mcp-source-worker-boundary.md#worker-account-stores)) and,
   last, the ingestion jobs ([ingestion jobs](#ingestion-jobs)) and the dataset
   catalog rows ([datasets](#datasets)), and keeps the `doc_id` of every version of the
   scope's documents, those ClickHouse holds included, in `loom.erased_documents` for
   `LOOM_PG_ERASURE_EVIDENCE_HOURS`. A row built from a read of a document keeps its
   `doc_id` (a delete's tombstone, a metadata edit), and a write that carries a live
   document's original or author names it (`built_from`), so a commit built from a
   removed one is refused (`DocumentErased`, 404), read after the heads' locks the
   erasure holds. A write built from a version a later write replaced before the erasure
   keeps that version's id and is refused too; one that reads after the erasure carries
   none (a new version takes a fresh id, and a deleted document lends none) and commits.
   A version a merge folded away before the erasure leaves no id.
3. It waits out the leases of the deliveries it removed, and of an earlier run's
   (`quiet_at`). A parked delivery has no lease of its own: the wait covers the send
   that parked it, from its `fenced_until`. A delivery the worker took over
   and finished is kept settled, its lease ending then, until the insert bound has
   passed (the request it replaced may still have an insert in flight), so the wait
   covers it too, by its own `user_id` for a user's scope, as for memory.

The ClickHouse steps then remove the documents and chunks. A source written before its
namespace had heads has no head to lock: a write of it racing the erasure is the race it
is under the ClickHouse authority. The knowledge retention worker sweeps expired
evidence.

A privacy removal's purge (`knowledge_document_purge`,
[decision lineage](decision-lineage.md#purge)) runs the same statements for its
addresses before any ClickHouse delete (`pg_documents.delete_pg_knowledge_by_uris`): in
one transaction under the namespace's document lock, below each address's floor, it
deletes the deleted heads (never a live one), their deliveries, the finished ingestion
jobs created before the removal (a whole purge only) and the dataset catalog rows, keeps
every removed `doc_id` in `loom.erased_documents`, so no write built from a purged
revision commits, then waits out the removed deliveries' leases. It answers the
addresses whose locked head was written since the purge read them, maybe not yet in
ClickHouse, and the ClickHouse deletes leave those addresses' rows without a revision. A
deadlock with a concurrent erasure runs the transaction again, three times in all.

### Knowledge search

ClickHouse reads a chunk as live until something retires it, so it also reads as live
the older version's chunks while their retirement is owed, a deleted document's while its
tombstone is, and the chunks a write inserted before its commit: one still to commit, one
refused, or one whose cleanup failed. The head says which of them are served. A commit
whose write inserted chunks (an add, an upsert, a bulk add, an ingest's publish) records
their revision and version on the head (`chunks_revision`, `chunks_version`,
`schemas/pg_migrations/004_knowledge_chunk_heads.sql`); a delete, a metadata edit or a
restore inserts none and keeps them. A chunk is served when its source has no head (a
document written before its namespace had heads), or when the head is not deleted, the
chunk is of the head's revision, and, while `chunks_revision` is that revision, of
`chunks_version` (`server/knowledge/domain/serving.py`). The version tells apart two
writes that numbered one revision, the second refused; a chunk that recorded no revision
is judged by the version alone while `chunks_revision` is the head's revision, and
served otherwise.

`knowledge.search` checks each page of candidates in one Postgres read
(`server/knowledge/app/pg_serving.py`) before it reranks, collapses or cuts it. A full
page that left a candidate out (a stale one, or a second served version of one chunk) is
fetched once more, twice as deep, with a second read, and `stale_dropped` counts the
stale ones. A hybrid search ranks the hits only its BM25 leg found without their rows,
and a chunk's revision is in its row: the check judges those hits by their version
first, and again when the rows of the page's hits are read, with one more read for each
round of that row read, three at most
([a hybrid search reads rows after fusion](clickhouse.md#rank-then-read-rows)). Until
its row is read such a hit takes no chunk's place on the page, so a version the check
then leaves out does not displace the served one ranked after it. Stale
chunks are a passing state under this authority: every write that
inserts a source's chunks over an earlier version retires that version's. Fusion keys a
chunk by its version too, so a stale chunk and the served one at the same index are two
candidates, and the page keeps one hit per chunk. `knowledge.outline`, the chunks
`knowledge.synthesize` reads and `memory.stack`'s knowledge section take the same check,
and `context.pack` and `memory.ask` read through `knowledge.search`; `knowledge.get`
serves the head itself. A search, outline or synthesis read that cannot reach the heads
fails closed, 503 `POSTGRES_UNAVAILABLE`, rather than serve what it cannot check;
`memory.stack` then leaves its knowledge section out. What counts chunks without serving
them reads every chunk ClickHouse reads as live: `knowledge.inspect`, `knowledge.list`'s
`chunk_count`, `knowledge.dedup_list` and an upsert's `duplicate_chunk_count`.

Under the ClickHouse authority no head says which version is served, and the same
function decides from the candidates alone: for each `(namespace, source_uri)` it serves
the passages of the highest `doc_version` among the candidates and leaves the older ones
out (`behind_newest` in `server/knowledge/domain/serving.py`). Every write that stores a
new version at an address retires the older versions' chunks once its document row is
stored, so two live versions are the state of a write in flight, of a write of a build one
release behind, or of an insert whose outcome was not confirmed. A candidate is left out
only when a newer one of its address stays, so no address leaves a page by this rule. A
search of a namespace with assigned sources also checks the wider pools its legs ranked,
which rank the checked copies: the page and the pools are judged apart
(`keep_served_apart`), so a newer version that ranks in a pool and not on the page takes
no address off the page. A full page that left one out is fetched once more, twice as
deep, `stale_dropped` counts what was left out, and fusion keys a chunk by its version
under this authority too. The rule reads nothing: a search whose ranked addresses each
hold one live version leaves nothing out and sends the statements it sends without the
rule. An address that still holds an earlier version's live chunks, as an add of a build
one release behind leaves it, costs a full page that ranks both one more fetch until a
write of the address retires them; `knowledge.inspect` lists such addresses as
`mixed_live_versions`. `knowledge.outline`, the chunks `knowledge.synthesize` reads and
`memory.stack`'s knowledge section take the same check. A search serves the newest
version among the passages it ranked, so a query that only the older version matches
returns the older one until its retirement lands. Under the ClickHouse authority the
rule compares the versions among the hits, not the published one: chunks left by a write
that failed before its document row, and whose cleanup also failed, are served in place
of the published version until the address is written again.

Two searches are outside the rule under the ClickHouse authority. A search ordered by
date keeps one hit a document itself, the row dated latest, and a later page takes any
live version at or before its position as the document's answer: a version left out for
one written later and dated earlier would leave the document on no page. A search with
`known_as_of` serves every ingestion live at the time asked, each version's passages as
hits of their own in every mode, as `knowledge.get` with `known_as_of` returns the
passages of every ingestion live then; under the Postgres authority the newest
ingestion at that time stands for the document in both.

The statements do not decide it. A newest-version term in the ranking and row-read
statements costs every search, covers the lexical leg alone, and returns no passage of
an address whose ranking ran before the new version's postings and whose row read ran
after them. Building the page a second time when a row read comes back short adds
statements and leaves the window open for a faster row read. A document row cannot
decide it either: `loom.documents` holds one row an address, a rewrite that stores no
chunks takes a new `version`, and the row does not record the version its chunks were
stored at.

## Ingestion jobs

`loom.knowledge_jobs` holds each `knowledge.ingest` job under this authority, keyed by
`(org, namespace, ingestion_id)`: its complete `loom.knowledge_ingestions` row, revised
in place, and beside it the columns the queue reads
(`schemas/pg_migrations/005_knowledge_jobs.sql`, `server/knowledge/store/pg_jobs.py`).
`knowledge.ingest` commits the job, `knowledge.ingest_status` and
`knowledge.ingest_cancel` read it, and the ingest worker's queue reads the table with
the rules `ingestions.due` describes, one org a statement and the orgs in turn: each pass
reads the first org with a job to offer past the one the process read last, wrapping to the
first. A pass reads the open jobs of every org from the cursor to the org it picks, in org
order, and probes `knowledge_jobs_open` for each due job, for an earlier open job of its
source, and again for each of the picked org's due jobs. When one org has a job to offer, or
none does, that is every open job of the cell, and each probe of a due job waiting behind
its source's oldest open job (leased or waiting out a retry) also reads the oldest job's
row. The due jobs ClickHouse's queue reads that Postgres holds open come after this queue's
org, so a worker that loses a take to another process still has other orgs' jobs to try.

- **Projection.** Once a version commits it is also inserted into
  `loom.knowledge_ingestions`, which reports and `knowledge.inspect` read. The insert is
  best effort: every version carries the whole row, so the next save repairs a version
  that did not land, and a run that finds ClickHouse behind a job's last version (an
  ended job has no next save) projects it again, from a durable read
  ([only durable revisions are published](#only-durable-revisions-are-published)): a
  version only the primary holds would otherwise come back through ClickHouse after a
  failover lost it. `knowledge.inspect` compares the versions of up to 1,000 of the
  namespace's open jobs and its 1,000 most recently saved non-pending ones with
  ClickHouse's, each read in its partial index's order, and counts in `skipped` the
  jobs ClickHouse holds at an older version or not at all
  (`ingestions.projection: <n> ingestion job(s) …`): the ingestion sections and the
  listed jobs may miss those or show them at an older state. When either read finds
  more than its page, `ingestions.projection: at most … were compared …` says the
  comparison stopped short; otherwise every live job was compared. ClickHouse is read
  at the default consistency, as the job sections read it: on one server or a
  replicated cluster (one replica per Loom process) a lag can only overcount, while
  where reads may reach another replica a section can show a job older than the
  comparison found. When the comparison failed, `ingestions.projection: <reason>: …`
  says nothing was compared (`POSTGRES_UNAVAILABLE` when Postgres did not answer). The
  originals sweep and a user erasure's shared-originals check also read the open jobs'
  originals from Postgres (`owed_originals`), so a job whose projection has not landed
  keeps its original.
- **Fencing.** A run holds its job by the row alone, with no KeeperMap lease on its id
  (`pg_jobs.JobLease`): the take claims the job only once its `lease_until` has passed,
  raises its `lease_token` and sets `lease_until` a lease's TTL ahead on the Postgres
  clock; the run renews it while it runs and clears it when it ends, and the queue offers
  no job whose lease is ahead. Each read of the job the run acts on, and each save, names
  that token: one that finds another token stops the run (`LeaseLost`), and one that finds
  no row stops it as erased (`JobGone`). A run whose lease lapsed while it ran therefore
  saves nothing more and retires no chunk version of a later taker; between those reads,
  its chunk and document inserts are guarded by the lease (`lease.held`), as under
  ClickHouse. A job only ClickHouse holds runs under a lease row on its id
  (`loom.leases`).
- **Cancel.** A cancel sets `cancel_requested_at` on the job, and is also written to
  `loom.knowledge_ingest_cancels` with who asked; a run reads both.
- **Erasure.** `pg_knowledge.delete` deletes the scope's jobs with its heads and
  deliveries; a run's next read, save or lease renewal finds no row and stops. Until
  `documents.tombstone` deletes the ingestion rows, a run finds the job in ClickHouse
  alone and runs it there, as under the ClickHouse authority; Postgres never holds a job
  again once it is deleted. Nothing then holds a job whose run the erasure overtook, so
  until that run's next renewal or save stops it, a run of ClickHouse's copy can run beside
  it. A projection that lands after `documents.tombstone` (an insert that timed out and
  landed late) is found by the residue census, and the saga runs again.
- **Expiry.** The knowledge delivery pass deletes a job no run has saved for 30 days,
  as `loom.knowledge_ingestions`' TTL drops it, whether or not the ingest worker runs.
  Until the pass reaches it, no read of either store offers or waits on such a job
  (ClickHouse's TTL drops its rows only at a later merge), and a take leaves it alone
  rather than projecting it back.

A build that predates the table keeps its jobs in ClickHouse alone, so a read takes the
newer version of the two stores, a run of a job Postgres holds first takes ClickHouse's
version when it is the newer, and a job only ClickHouse holds runs there
([rolling upgrades](rolling-upgrades.md#the-rules), rule 40).

## Datasets

`loom.knowledge_datasets` holds the dataset catalog under this authority, keyed by
`(org, namespace, source_uri, doc_version, dataset_id)`: each catalog row, the complete
`loom.datasets` row, says which snapshot of `loom.dataset_rows` serves a dataset of a
source at a document version, and its schema and approval
(`schemas/pg_migrations/007_knowledge_datasets.sql`,
`server/knowledge/store/pg_datasets.py`).

- **Writes.** Every catalog write (an ingest's publish, an approval, a metadata edit's
  carry) commits there, over an older version of the row only, as
  `ReplacingMergeTree(version)` decides, then is inserted into `loom.datasets`, best
  effort, for a build that predates the table and a rollback to one. A dataset's rows
  are written before the catalog row that names them, as under ClickHouse.
- **Approval.** `knowledge.dataset_approve` commits in one transaction, under the
  namespace's lock a document commit shares and an erasure holds alone, that holds the
  source's head (`FOR SHARE`). The switch lands unless the head has moved past the
  document version reviewed (a later version, or that version deleted), an erasure
  removed that document (`loom.erased_documents`), or a write of the catalog row
  followed the one the approver read; otherwise it answers 409 `PRECONDITION_FAILED`
  with nothing written. A source with no head (written before its namespace had heads)
  is approved the same way. The source's claim still keeps an approval apart from an
  ingest's publish, which checks that no approval landed while it ran.
- **Reads.** Every read of the catalog (`datasets_repo.at_version`) takes Postgres's
  rows, and the rows only ClickHouse holds ([rolling
  upgrades](rolling-upgrades.md#the-rules), rule 42, lists its callers).
- **Deletes.** A later publish, a delete and a failed run remove their catalog rows
  there first, then the ClickHouse rows and the snapshots' rows, using the datasets
  either store names, so a dataset whose projection never landed loses its rows too.
- **Keys Postgres cannot store.** A source written before its namespace had heads may
  hold a source URI or an uploader Postgres cannot store: its catalog stays in
  ClickHouse alone, read and approved as without this authority.
- **Erasure.** `pg_knowledge.delete` deletes the scope's catalog rows with its heads,
  deliveries and jobs, the catalog rows last. A publish's catalog write reads its job's
  row in the same transaction (`pg_datasets.upsert`), so it writes nothing once the
  erasure deleted the job, and an erasure that comes after waits for it and deletes what
  it wrote. A metadata edit's carry, a publish of a job only ClickHouse holds and an
  approval of a dataset only ClickHouse held have no Postgres row to read: one that
  lands between the erasure's Postgres step and its end is found by the residue census,
  and the saga runs again.

A build that predates the table keeps its catalog rows in ClickHouse alone, so a read
also takes those, the newer version of a dataset winning, and an approval of a dataset
only ClickHouse holds commits it to Postgres through its approval's commit ([rolling
upgrades](rolling-upgrades.md#the-rules), rule 42).

## Jobs

`loom.jobs` holds the jobs of the queues that run under this authority, keyed by
`(org, id)`, and `loom.job_users` and `loom.job_memories` index the users and memories each
job's payload carries (`schemas/pg_migrations/046_jobs.sql`, `server/core/jobs.py`).
[Storage layout](storage-layout.md#jobs) states the protocol: claims, fencing, erasure (the
step `pg_cell_jobs.delete`), redaction and retention. A ClickHouse-only deployment has no
such table and runs no statement on it.

## Failure

| Failure                                              | Effect                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ---------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Postgres unreachable                                 | writes, point reads, idempotent replays, the reads of ClickHouse that wait at the barrier (`memory.list`, `memory.history`, `memory.definitions.disputes`, the `as_of` replays, `namespace.rollback`'s plan), the knowledge reads that check heads (`knowledge.search`, `knowledge.outline`, `knowledge.synthesize`, `knowledge.citations.check`) and the dataset ops (`knowledge.dataset_get`, `knowledge.dataset_approve`, `knowledge.query`) answer 503 `POSTGRES_UNAVAILABLE`; nothing falls back to ClickHouse's copy |
| A commit's answer lost                               | 503 `POSTGRES_UNAVAILABLE` with `outcome_unknown: true`; a retry with the same idempotency key replays what committed                                                                                                                                                                                                                                                                                                                                                                                                      |
| ClickHouse unreachable before a commit               | a commit that reads the namespace's review rule ([the write path](#the-write-path), step 4) answers 503 `OVERLOADED` with nothing committed; the required regression suites are read from Postgres                                                                                                                                                                                                                                                                                                                         |
| ClickHouse unreachable after a commit                | the write is durable; its delivery is published once ClickHouse answers; semantic admissions, searches and the reads that wait at the barrier in the namespace answer 503 `PROJECTION_BEHIND` until then                                                                                                                                                                                                                                                                                                                   |
| A writer dies after its commit                       | its lease runs out within `LOOM_PG_REQUEST_LEASE_SECONDS`; the next admission in the namespace, or the worker, publishes the revision                                                                                                                                                                                                                                                                                                                                                                                      |
| Two publishers of one delivery                       | both copies collapse; only the current token clears the target                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| A row ClickHouse keeps refusing                      | parked after `LOOM_PG_DELIVERY_MAX_ATTEMPTS` failed publishes; the namespace's other revisions publish, and while the parked revision is its key's live head a `memory.search` of the namespace answers with `memory.search: writes_parked` in `degraded`                                                                                                                                                                                                                                                                  |
| A write built from an erased memory                  | 404 `RESOURCE_NOT_FOUND`, nothing committed: the erasure's deletion evidence refuses it at the commit                                                                                                                                                                                                                                                                                                                                                                                                                      |
| A string holding a NUL character or a lone surrogate | 422 `VALIDATION_FAILED` before the commit: Postgres text and jsonb cannot store it (a knowledge document keeps such text in base64, and refuses it only in a source URI or a writer's id)                                                                                                                                                                                                                                                                                                                                  |
| An erasure's idempotency fence                       | a request with an `Idempotency-Key` in that org answers 503 `IDEMPOTENT_IN_PROGRESS` while the fence's two statements run, and retries                                                                                                                                                                                                                                                                                                                                                                                     |

## No impact between modes

A Postgres-authority request sends ClickHouse no KeeperMap statement, no FINAL read
and no sequential read that only the ClickHouse authority needs, beyond what a named
item still has to move, and it never answers from ClickHouse's copy when Postgres fails.
A ClickHouse-authority server opens no Postgres connection. Two tests hold this:

- `tests/integration/test_write_statement_shapes.py` runs against each authority's CI
  server and compares each op's statements with its file under
  `tests/snapshots/mode_shapes/<authority>/`. Under the Postgres authority it then
  flags, over every request it sent, the setup's included, each KeeperMap statement (by
  table, or by a lease's name prefix), each FINAL read (by table) and each sequential
  read (by the code that entered its sequential scope, which
  `LOOM_CH_LOG_COMMENT_SEQ_SITE` writes into `log_comment`). A registry's refresh read
  is not flagged, except the blacklist's version watermark: the test waits out its check
  interval, so a write that read it would send it. Nor is a scan a process caches, named
  by its statement, so another FINAL read of its table is flagged. Each flag must match
  an entry of `tests/mode_shapes.py` for the op of its request: `P_ALLOWED` names the
  change that takes the statement off the path and the release it lands in, `P_KEPT` a
  statement kept for good, with its reason. A flag no entry names fails, an entry no
  request of its op matches fails, so the change that takes a statement off the path
  deletes its entry, and an entry whose release the build has reached fails. An entry
  for a read a process caches, or for a step only some writes reach, is not held to
  every request: whichever request finds the cache cold sends it, whatever its op. It
  fails when no request of the whole run matches it, unless it is for a step a race
  between two writes decides. Under the ClickHouse authority `memory.set` must show its
  insert fences, which shows the flags see a KeeperMap statement; CI's ClickHouse server
  has no `LOOM_PG_DSN`, so a Postgres statement on one of these paths fails its request.
- `tests/unit/test_pg_down_no_fallback.py` refuses every Postgres connection: each op it
  sends answers 503 `POSTGRES_UNAVAILABLE` and writes ClickHouse nothing but a lease.
  Every other memory and knowledge op is exempt with its reason.

Code reads the mode one way: a decision calls `pg.enabled()` on the module, never a by-name
import of it, and code that shows or compares the mode's name calls `pg.authority()`, which
`enabled()` decides. A unit test that patches `pg.enabled` then reaches every mode branch.
`tests/unit/test_mode_reads.py` fails on a read of `storage_authority` (an attribute or a
`getattr`) outside `server/core/pg.py` and `server/settings/`, on a by-name import of
`enabled` from `server.core.pg`, on `pg.authority()` compared or matched with a literal, and
on either call in an `api/` or `domain/` package.

## Recorded authority

At first boot a deployment records its authority, under the deployment-wide lease
`storage_authority`: in ClickHouse (`loom.storage_authority`, read by every replica of
either profile) and, for Postgres, in `loom.authority` with the same deployment id and
epoch. A replica refuses to start when:

- it is configured for ClickHouse and the record says Postgres, or the reverse;
- it is configured for Postgres and this ClickHouse already holds memory under the
  ClickHouse authority;
- its Postgres records another deployment, or none while ClickHouse records Postgres;
- its first read of the cell state rows fails, with no Postgres migration pending
  ([cells](cells.md#the-tenancy-check-and-placement),
  [troubleshooting](../operations/troubleshooting.md#a-process-with-loom_cell-unset-is-gated)).

The refusals on a ClickHouse deployment that holds memory name `loom authority migrate`,
which moves it to the Postgres authority, and a record of `migrating` names its
`--apply` and `--abort` ([authority migration](authority-migration.md)).

A process with `LOOM_BOOT_MIGRATE=0` applies no migration of either store and writes no
record: it checks the record there is. A ClickHouse one serves without the table when
it is not migrated yet; a Postgres one refuses to start until a boot with migrations on
has recorded the authority. The Postgres files it skips are logged and listed in
`/v1/health` `pending_migrations` with a `pg:` prefix (a ledger it cannot read as
`pg:<ledger unreadable>`), and keep `/v1/health/ready` not ready: a skipped file until
the process restarts after it is applied, as a skipped ClickHouse file does, and an
unreadable ledger until a readiness probe reads it; a ledger that disagrees with the
build refuses the boot.

A CLI command compares its configured authority with ClickHouse's record before it runs
and refuses on a mismatch (exit 2), or when it is configured for Postgres and ClickHouse
records none; under Postgres, its first connection, pooled or the dedicated one an
erasure step opens, also checks that the database `LOOM_PG_DSN` names records this
deployment, before any statement. An erasure or an import run from a shell configured
for another store would leave or write that store's rows. A command that never touches
memory, such as a token revocation, opens no connection, so it runs while Postgres is
down.

An outage never moves writes between authorities, and neither does a setting: a
ClickHouse deployment that holds memory keeps the ClickHouse authority.

## Migrations

`schemas/pg_migrations/NNN_*.sql` follows the [ClickHouse journal's rules](../development/migrations.md):
numbered, additive, never edited once merged. The boot and `loom migrate` apply the pending
files after ClickHouse's preflight and before its files, under a Postgres session advisory
lock, each in one transaction with its row in `loom.pg_migrations` (the file's SHA-256).
Before them, a deployment's ClickHouse record is checked against the database `LOOM_PG_DSN`
names (`pg_profile.check_recorded_deployment`): the provider configuration lock that fences
ClickHouse's files is a `loom.leases` row, so a wrong DSN would take it beside a rebuild
running on the deployment's own. A fresh install records none and is not checked. An applied
file that changed, or a ledger row for a file this build lacks below its last number,
refuses the boot; a newer build's files are served with a warning, so builds N-1 and N run
on N's schema.

The migrations run on a connection of their own with no statement timeout, so a long
DDL runs to its end, and with `lock_timeout = 5s`: a file that cannot take its lock is
retried rather than holding every read and write of the table behind it. A boot that
finds another migrating waits on the advisory lock for as long as that takes.

## Deployment profiles

The Postgres connection is one DSN (`LOOM_PG_DSN`; a deployment of several
[cells](cells.md) has one per cell), the pool sizes (`LOOM_PG_POOL_MIN_SIZE`,
`LOOM_PG_POOL_MAX_SIZE`) and the caps on the sessions Loom opens outside the pool
(`LOOM_PG_DEDICATED_MAX_SESSIONS`, `LOOM_PG_DEDICATED_LONG_MAX_SESSIONS`).
`max_connections` must cover what every Loom process can open
([connection budget](../operations/postgres.md#connection-budget)). Postgres 16 or
newer, core features only; no extension is required. Every connection sets
`synchronous_commit = on`. At boot Loom reads `synchronous_standby_names` and
`pg_stat_replication`:

| `LOOM_PG_DURABILITY`    | No synchronous standby configured | A standby configured, none attached |
| ----------------------- | --------------------------------- | ----------------------------------- |
| `synchronous` (default) | refuses to start                  | warns (commits wait for one)        |
| `local`                 | warns                             | warns                               |

The server's own `synchronous_commit` default does not matter: Loom's sessions set it.

|                               | ClickHouse Managed Postgres                   | Self-hosted Postgres                                                                                                               |
| ----------------------------- | --------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| Acknowledged-write durability | two HA standbys (one standby is asynchronous) | a synchronous standby in another failure domain: `synchronous_standby_names`, set by the HA manager in its strict synchronous mode |
| Promotion                     | the service's failover                        | the HA manager, fencing the old primary                                                                                            |
| What Loom checks              | the same boot check                           | the same boot check                                                                                                                |

Both are the operator's configuration, not code ([Postgres operations](../operations/postgres.md)).

## The source worker's secret mount

One store holds state outside Postgres, ClickHouse and the document bucket: the KV v2
mount of a [source worker](mcp-source-worker.md#credentials), which keeps the upstream
credential of each account the worker reads through. Loom has no client for it. A worker
account row names a connection and its generation and never a credential, and every read
needs a grant Loom signs from that row.

- **Writers.** An operator writes a connection's record by hand. A worker whose profile
  has an authorization block writes a binding record, created once, and a token record
  beside it, both under its own worker id; it deletes only token records and revokes
  only binding records it wrote. Loom writes nothing there.
- **Erasure.** A namespace erasure and an owner's deletion remove the account rows, the
  challenges and the reader links in Loom's stores
  ([worker account stores](mcp-source-worker-boundary.md#worker-account-stores)) and send
  the worker nothing. The record and its token stay in the mount until the operator
  revokes or deletes them at the backend; with the account row gone, Loom signs no grant
  for the connection and the worker reads nothing through it.
- **A restore of Postgres.** No Postgres or ClickHouse backup holds the mount, and a
  restore changes nothing in it. A record written after the recovery point has no
  account row, so no grant names it. An account row the restore brings back answers by
  the record's present state: `denied` for one revoked since, `reconnect` for one
  deleted since
  ([restores](../operations/backup-and-recovery.md#connected-account-authority-after-a-restore)).

## Cells

A deployment can spread its orgs over several cells, each a complete deployment with its
own Postgres unit, ClickHouse service and bucket; every guarantee on this page holds
within one cell. How an org is placed and routed is in [cells](cells.md).

## Release gates

Each gate's threshold is fixed here before it is measured; the deployment profile for
local qualification is one host, ClickHouse latest in Docker, `postgres:16` with one
synchronous standby, the fake embedder, concurrency 5, 30 s per op
(`scripts/ops/benchmark.py`). Control: the ClickHouse authority on the same build.

| Gate                       | Threshold                                                                                                                                                                                                                                              |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Isolation and correctness  | no disclosure, lost acknowledged write, skipped protection, duplicate logical effect or resurrected erased content in the suites                                                                                                                       |
| Semantic admission         | concurrent writes of one fact under different keys: exactly one new fact                                                                                                                                                                               |
| `memory.get` latency       | p99 at most the control's, p50 at most 15 ms                                                                                                                                                                                                           |
| `memory.set` latency       | p99 below the control's                                                                                                                                                                                                                                |
| `memory.bulk_set` latency  | p99 at most 1.10 × the control's                                                                                                                                                                                                                       |
| Parts                      | new parts of `loom.memory` and `loom.memory_embeddings` while `memory.set` runs: at most 1000 / `LOOM_PG_PUBLISH_INTERVAL_MS` a second each, per serving process and month of `created_at` written                                                     |
| `memory.search` latency    | p99 at most 1.15 × the control's                                                                                                                                                                                                                       |
| Errors                     | no 5xx but explicit overload answers                                                                                                                                                                                                                   |
| Delivery drain rate        | revisions the lanes publish a second: below 116 fails; 116 to 347 passes below peak, recording (347 − rate) × 3,600, the backlog a peak hour adds; 347 or more keeps up at peak                                                                        |
| Namespace write contention | the mixed concurrent-write profile at 2 and at 4 serving processes, each search-document send slowed 100 ms: every op under 1% 503s, no `ADMISSION_CONTENDED`, no lock wait over 200 ms on `memory_current`, `scope_generations` or `org_usage_counts` |

The delivery drain rate is read over 20,000 new keys' deliveries interleaved over 500
namespaces, so each claim batch spans 500 namespaces, from the first lane pass until nothing
is owed (no delivery a search waits for and no audit outbox row), the waits between passes
included, at the default `LOOM_PG_DELIVERY_*` and `LOOM_PG_PUBLISH_*` settings on this
release's publish path, with the harness alone on stores it does not saturate ([how it is
measured](../benchmarks/results.md#delivery-drain-rate)). It is a drain, not an op mix: the
concurrency and time per op do not apply, and it has no control, since its thresholds are
absolute. They are a cell's write rate: a billion requests a day, a fifth of them writes,
over 20 cells is 116 a second, and 347 at a peak of three times that.

The namespace write-contention gate runs two profiles, writes spread over user ids and every
write's user id left at `'-'`, each at 2 and at 4 serving processes behind a round-robin
client, each run on fresh stores; a run in which ClickHouse refused a statement for memory,
or on a host whose 1-minute load reached its core count or that stalled on memory, does not
pass ([how it is measured](../benchmarks/results.md#namespace-write-contention)). Its
control runs the same profile under the ClickHouse authority, judged without the lock-wait
bar, since that authority's writes wait on KeeperMap fences, not on Postgres rows. A wait
over 200 ms on `scope_generations` or `memory_current` is a commit queued behind another's
generation row or heads: a commit takes its namespace's generation row in its write
statement or, when it carries, whether or not a write is held to its key, or admits a held
write, before the statements that do so ([bases](#held-writes)), so a wait on it lasts those
statements, the write statement and the COMMIT after it, or, behind a write that missed
after waiting for the row, that commit's next judgement and write too, and one on a head
lasts the commit holding it. One on `org_usage_counts` is a commit queued behind another's
counter row: the row is one of its organization's 16 and is held to the end of the commit,
so the commits of every namespace of the organization can wait on it. A 503 or an
`ADMISSION_CONTENDED` is a write refused under load that a caller has to retry.

The write-contention gate bars no latency. A forget keeps out every write its refusal
could miss, and the refusal binds only the writes of its own namespace and user id, each
of which takes one stripe of its namespace's and of its user's `memory_refusal/` fence. Under the ClickHouse
authority a forget therefore takes every stripe of one of the two (`refusals.forget_fence`):
its user's, or its namespace's at user id `'-'`, the default agents share across namespaces.
Every write of either build holds a stripe of each of its scopes, so a forget of build N-1 or N
waits for the writes of either. This helps an organization whose `'-'` writes spread over several namespaces, as
the `'-'` runs' `memory.delete` p99 shows; it does not change a fleet that writes to one
namespace at `'-'`, where the refusal binds every write in that namespace and a forget waits
for all of them in flight. It costs a namespace that mixes named user ids with `'-'`: a
`'-'` forget there waits for every named-user write in flight, `memory.bulk_set` among them,
and holds the next ones back, though its refusal binds none of them; no run measures that
mix. A scope of the (namespace, user id) pair that writers also take a stripe of would
remove the trade; it changes what writers take, so it falls under the rolling-upgrade rules.
Under Postgres a forget takes its user's advisory lock exclusively
(`refusals.lock_postgres`), and that cost stays open: a writer only tries its namespace's
lock and answers `RefusalLocked` while another holds it exclusively, so a forget holding the
namespace lock would refuse those writes instead of queueing them.
