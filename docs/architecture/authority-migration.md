# Moving a deployment's memory authority to Postgres

`loom authority migrate` moves a deployment from the ClickHouse memory authority to
the Postgres memory authority ([storage authority](storage-authority.md)). A deployment
picks its authority at first boot. Without this command, a ClickHouse deployment that
holds memory can never become a Postgres one.

The mover copies with the source's writes stopped. Online pre-copy passes beforehand keep
that window short. There is no online fence, no dual write and no arbiter state machine.
Every state is either "ClickHouse is the authority" or "Postgres is the authority". The
switch is one durable record write after verification, and it is the only step that
cannot be undone.

## Status

| Part                                                                      | In this build |
| ------------------------------------------------------------------------- | ------------- |
| Preconditions, scope fingerprint, `--precopy`, `--status`                 | yes           |
| The copy of the memory heads and revisions                                | yes           |
| The copy of `knowledge_heads`, `knowledge_datasets` and `memory_refusals` | yes           |
| `--apply`'s freeze and fence, and `--abort` before or after them          | yes           |
| `loom ch-setup` refusing on a `migrating` record                          | yes           |
| `--apply` as a command (the fence wait, delta, switch)                    | no            |

A build refuses to boot, and a CLI command that connects to the stores for the org it writes
refuses to run, on a ClickHouse record of an authority other than the configured one. On a
`migrating` record, every refusal says to finish with `--apply` or undo with `--abort`, the
only commands that connect past it. Every other mismatch says to set
`LOOM_STORAGE_AUTHORITY` to match, and a process configured for the Postgres authority also
names this command on a `clickhouse` record.

## Command

```
loom authority migrate --precopy    # online, repeatable; writes its marker and pass event
loom authority migrate --apply      # fences writes, copies the changed units, switches
loom authority migrate --status
loom authority migrate --abort      # undoes a pre-copy, and --apply's freeze and fence
```

The mover runs under a ClickHouse user of its own and the deployment's `LOOM_PG_DSN`.
Besides what the copy reads, that user holds `ALTER DELETE` on `loom.authority_copy`, for
`--abort`'s delete of the marker's row; `INSERT` on `loom.storage_authority`, for
`--apply`'s freeze and `--abort`'s thaw; `ALTER USER` for the fence and its lift, and
`DROP USER` for the switch; on several replicas `READ ON REMOTE`, to read each of them, and
on a cluster `CLUSTER`, to run statements `ON CLUSTER`; `SYSTEM FLUSH LOGS`; and `SELECT` on
the `system` database, whose tables its checks read. Each command checks the grants it needs
before it changes anything. `loom instance export` and `import` are not a mover: they
rewrite `source_class` and `actor`, and they admit through `memory.bulk_set`.

## Preconditions

`--precopy` checks these, and `--apply` checks them again:

- **Postgres is empty, or holds this mover's own copy.** Either `loom.authority` is
  absent and Postgres holds no row of a table the copy fills, or `loom.authority`
  records `migrating` with this deployment's id. Before writing anything, `--precopy`
  applies the Postgres migrations itself (`pg_migrate.migrate`, under its advisory
  lock).
- **A second ClickHouse user exists for the Postgres deployment.** It is SQL-managed and
  holds the same `loom.*` privileges. The mover connects as it and checks that
  `CHECK GRANT INSERT ON loom.memory` returns 1. The switch never unlocks the fenced
  user, so the deployment starts on Postgres with the second user's credentials.
- **Loom's ClickHouse user can be locked.** On every server it is SQL-managed, in local
  or replicated access storage (not XML, LDAP or another storage `ALTER USER` cannot
  change), may insert into Loom's database (`INSERT` or `ALL` there or on `*.*`, held
  directly, with no partial revoke of it there), holds no privilege that changes users
  (`ALL`, `ACCESS MANAGEMENT`, `ROLE ADMIN`, `ALTER USER`, `CREATE USER` or `DROP USER`
  on `*.*`, or `IMPERSONATE` on any user), holds no role, which could carry one, and is
  not the mover's user: a user that can alter users could give itself its hosts back.
  The cluster the mover reads every replica through does not log in to its servers as
  that user (`system.clusters`): it uses an interserver secret or another user, as the
  lock would otherwise refuse the reads that check and undo it. A `Shared` database
  needs `LOOM_CH_CLUSTER`: with no cluster the mover would reach the connected server
  alone.
- **One Postgres primary holds everything the copy fills.** The mover estimates the
  bytes from ClickHouse's uncompressed bytes of each copied table (`loom.memory`,
  `loom.memory_versions`, `loom.documents`, `loom.datasets`, `loom.memory_refusals`),
  each grown by the factor measured for it, with a margin: a jsonb row repeats each
  column's name, a refusal's primary key indexes seven columns and two more indexes
  cover them again, `memory_current` keeps a fifth of each page free, and text Postgres
  cannot store is kept in base64 (`authority_mover.GROWTH`). It refuses when the
  estimate plus 30% headroom exceeds the free space the operator gives
  (`--pg-capacity-gb`). The count covers those five source tables and not `loom.chunks`:
  no Postgres table holds a row per chunk, and the chunks and their vectors stay in
  ClickHouse under either authority. An integration test pins each table's factor
  against the measured Postgres size. A deployment too large for one primary has no
  path.
- **No TTL that deletes rows and no retention setting on the memory content tables**
  (`loom.memory`, `loom.memory_versions`, the document heads). The mover reads
  `system.tables.create_table_query`: a table TTL element that only moves parts
  (`TO VOLUME`, `TO DISK`, which tiering sets and the Postgres authority keeps) or
  recompresses them passes; any other, and any column TTL (it clears values in place,
  which no fingerprint sees), refuses. It refuses the retention settings as the Postgres
  authority's boot does.
- **ClickHouse reads are bounded.** `LOOM_CH_TIMEOUT_READ_S` is more than 0: it bounds
  how long a copy that stopped holds the org's lock (see "Within a copy").

`--apply` also checks the following after its fence wait. An erasure that runs during a
pre-copy only makes its scopes copy again.

- No unfinished mutation on a copied table.
- No erasure that is queued, in progress or failed. If one is, `--apply` lifts the fence
  and says to start the deployment and let it finish.

## Table classification

Every table the Postgres migrations create has a class, and a unit test
(`tests/unit/test_authority_mover.py`) fails when a table has none.

| Postgres table                                                                           | Class                          | Source                                                                                                                                                                                                                                                                                                                |
| ---------------------------------------------------------------------------------------- | ------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `authority`                                                                              | mover record                   | `migrating` from the first pre-copy, `aborting` from an `--abort`'s emptying until its last step, then `postgres` at the switch                                                                                                                                                                                       |
| `scope_generations`                                                                      | derived at the switch          | each namespace's row is its highest seq; each org's `'*'` row and the global `''` row are 0                                                                                                                                                                                                                           |
| `memory_current`                                                                         | copied, scope unit             | `loom.memory FINAL` heads, live and deleted, every column, the usage counters raised to the usage totals; `seq` points at the head's revision                                                                                                                                                                         |
| `memory_revisions`                                                                       | copied, scope unit             | `loom.memory_versions FINAL`, `seq` 1..n per namespace in `(version, memory_id, agent, user_id, session_id, memory_key)` order; `committed_at` from the version's time; `audit` `{"migrated": true}`; the payload kept only where `CLEARABLE` excludes the row; the typed metadata columns always set                 |
| `memory_deliveries`                                                                      | empty by design                | a delivered revision has no row                                                                                                                                                                                                                                                                                       |
| `memory_unconfirmed`                                                                     | empty by design                | a marker is written by a clear or a direct write under the Postgres authority only                                                                                                                                                                                                                   |
| `memory_journal`, `memory_journal_floor`, `memory_vector_stage`, `memory_redactions`     | empty by design                | a migrated revision is delivered and its vectors are in ClickHouse, no journal partition was dropped, and a redaction under the ClickHouse authority scrubbed its history there                                                                                                                                       |
| `memory_usage_counters`                                                                  | empty by design                | the usage fold writes it under the Postgres authority only; each copied head carries its counts                                                                                                                                                                                                                       |
| `content_keys`                                                                           | empty by design                | the copy stores its rows plain, and a plain row has no key                                                                                                                                                                                                                                                            |
| `namespace_write_stamps`                                                                 | empty by design                | a stamp is raised by a write under the Postgres authority only                                                                                                                                                                                                                                                        |
| `org_usage_counts`                                                                       | empty by design                | a count is raised by a commit under the Postgres authority only; the `org_usage_recount` worker counts each org after the switch                                                                                                                                                                                      |
| `org_oidc_connections`, `org_token_issuers`                                              | empty by design                | an org's admin sets a row with `org.sso.set` or `org.issuers.set`, and both refuse under the ClickHouse authority                                                                                                                                                                                                     |
| `graph_inflight`, `graph_writes`                                                         | empty by design                | each projection and graph write after the switch records its own row; the switch runs with every writer fenced, so no projection is in flight                                                                                                                                                                         |
| `org_scan_slots`                                                                         | empty by design                | a search claims its scan slot rows under the Postgres authority only, and a claim that finds none adds them                                                                                                                                                                                                           |
| `leases`                                                                                 | empty by design                | a lease row is taken under the Postgres authority only, and a lease holds no state a switch copies                                                                                                                                                                                                                    |
| `budget_warning_claims`                                                                  | empty by design                | a warning is claimed under the Postgres authority only, and its sender still reads the stored event, so a warning stored before the switch is not sent again                                                                                                                                                          |
| `suite_revisions`, `suite_result_sets`, `suite_drafts`, `suites_backfill`, `suite_sends` | empty by design                | the switch runs with every writer fenced; the first boot under the Postgres authority copies the ClickHouse suite rows before it serves                                                                                                                                                                               |
| `idempotency`                                                                            | copied in the window           | rows unexpired at the read                                                                                                                                                                                                                                                                                            |
| `idempotency_fences`                                                                     | empty by design                |                                                                                                                                                                                                                                                                                                                       |
| `erased_memories`, `erased_documents`                                                    | empty by design                | every writer is stopped and fenced before the switch, so no removal of the Postgres authority has run                                                                                                                                                                                                                 |
| `erasure_ledger`                                                                         | copied in the window, org unit | finished requests unexpired at the read                                                                                                                                                                                                                                                                               |
| `audit_outbox`                                                                           | empty by design                | the audit trail stays in ClickHouse                                                                                                                                                                                                                                                                                   |
| `knowledge_heads`                                                                        | copied, scope unit             | `loom.documents FINAL`, the row as a commit stores it; `committed_at` from the version's time; no chunks recorded; a deleted head an erasure reached left out ([document heads](#document-heads))                                                                                                                     |
| `knowledge_deliveries`                                                                   | empty by design                |                                                                                                                                                                                                                                                                                                                       |
| `knowledge_jobs`                                                                         | drained first                  | `--apply` refuses while one is unfinished                                                                                                                                                                                                                                                                             |
| `jobs`, `job_users`, `job_memories`                                                      | empty by design                | a queue moves onto `jobs` under the Postgres authority only                                                                                                                                                                                                                                                           |
| `knowledge_datasets`                                                                     | copied, scope unit             | `loom.datasets FINAL`, the row as `pg_datasets.upsert` stores it                                                                                                                                                                                                                                                      |
| `memory_refusals`                                                                        | copied, org unit               | `loom.memory_refusals`, one row per Postgres key, only added; the org's deletion removes the org's ([refusals](#refusals-an-org-unit-only-added))                                                                                                                                                                     |
| cell and tenancy tables                                                                  | empty by design                | a migrated deployment is a single deployment                                                                                                                                                                                                                                                                          |
| MCP worker tables                                                                        | empty by design                | the feature is off under the ClickHouse authority                                                                                                                                                                                                                                                                     |
| `authority_mover_scopes`                                                                 | mover state                    | each unit's fingerprint at its last copy, a scope's or an org's refusals'; the switch truncates it                                                                                                                                                                                                                    |
| `authority_mover_copy`                                                                   | mover state                    | the id of the pre-copy this Postgres holds, which the ClickHouse marker names; once `--apply` froze the deployment, the epoch it wrote `migrating` at (`frozen_epoch`); once it fenced Loom's user, that user, the host lists it could connect from, and the ClickHouse time every server had locked it (`fenced_at`) |

Vectors, chunks, history projections, audit and analytics stay in ClickHouse.

## The copy unit: a scope, replaced whole

The unit is one `(org, namespace)`: its memory heads and revisions, its document heads
and its dataset catalog rows. Copying a scope deletes its rows of the four Postgres
tables and inserts them again from one ClickHouse read, in one Postgres transaction,
with one set of mover rows. A catalog approval compares the row's document version with
the source's head, so the two move together. The refusals are keyed by org and have a
unit of their own ([refusals](#refusals-an-org-unit-only-added)). There is no watermark.
A version is a wall-clock time taken before the embed, so a write that started earlier
can land later, below any watermark. Erasures, redactions and merges change rows without
a new version.

**Change detection** reads ClickHouse only, so neither store reproduces the other's hash.
For each copied table, the mover runs one `GROUP BY org, namespace` over its `FINAL` read,
one partition at a time, computing:

- `count()`;
- `uniqExact` of the sort key;
- `sum(cityHash64(...))` over the identity columns, `version`, `content_sha256` and the
  small columns. It reads no content bytes, and the `sum` makes a duplicate count.

For `loom.documents` the key is `source_uri` and the hash covers the version, revision,
`doc_id`, `content_sha256`, `superseded_at`, `blob_erased_at`, the author columns and
`ingestion_id`: an erasure stamps the two times in place, keeping the version. For
`loom.datasets` the key is `(source_uri, dataset_id, doc_version)` and the hash covers
the version, `snapshot_id` and `user_id`; the table has one partition, so any change
reads it whole. For `loom.memory_refusals` the unit is the org: `count()` and a hash over
every column of every row, with no `uniqExact`.

The result is compared only with the fingerprint recorded at that scope's last copy. A
partition whose active part set is unchanged since the last pass is skipped; a merge only
causes a harmless re-check.

One read covers a whole partition, so it runs under `--fingerprint-timeout` (an hour by
default) instead of `LOOM_CH_TIMEOUT_READ_S`. With no Postgres transaction open while it
runs, a long read holds nothing an erasure waits on. On a partition of 20 million heads
at 4 threads it took 6 s and 2 GiB of memory, and both grow with the partition's rows:
about 100 bytes a row, which the mover's ClickHouse user's `max_memory_usage` must allow
for the largest month. The mover process holds each table's (scope, partition) pairs
while it fingerprints: what a pass keeps, and on a later pass the mover rows it read, came
to about 1 KB a pair at its peak on synthetic rows, so ten million pairs in a table need
about 10 GB on the mover's host. Recording each partition's part set takes the org's
lock, one org at a time, as a change to a scope's mover rows does.

**The order.** The fingerprint recorded for a scope is the one computed before its copy
read. A write landing between the two then shows as a change on the next pass.

**A lightweight update** (`UPDATE … SET`) writes patch parts under a partition id of
their own, `patch-<hash>-<partition>`, and leaves the data partition's parts as they
were. The part set of a partition counts its patch parts, so the partition is read
again. The fingerprint leaves out `evidence_count`, `recall_count` and
`last_recalled_at`, which usage changes without a new version.

**The usage counters.** The usage fold does not write them to `loom.memory`; a read
raises the row's to the usage totals (`server/core/usage_counters.py`). The copy does
the same for each head it reads, so a Postgres head carries the counts ClickHouse served
at the copy. It reads the scope's totals once, before the heads, and holds them by
memory_id while it copies: about 450 bytes of the mover's memory per memory with usage,
450 MB for a scope of a million such memories. A read per page of heads by their ids
would read most of the namespace's totals for every page, since a page's ids spread over
all of them. Usage after a scope's last copy is not in them: a memory's counter row takes
it at the memory's next usage event under the Postgres authority, when the usage fold
folds its totals. The answer check before the switch leaves the counters out.

**Within a copy**, the mover reads the scope's heads before its revisions. A write's
revision lands with its head, through `loom.memory_versions_mv`, so on the server that
took the insert a head read first finds its revision among those read later; on another
replica the two parts arrive by separate fetches, and a head's can come first. A live
head that finds none rolls the copy back, which counts as a failed verification, and
the next try waits for the replica to fetch the revision. A head an older build's
ClickHouse-authority erasure tombstoned in place has lost its own revision (the erasure
deletes the history it covers, and a summary that quoted the user may keep older ones);
a Postgres-authority erasure deletes such a head, so the copy leaves it out.

The mover reads a scope a page at a time in sort-key order, each page after the last
one's key spelled as nested comparisons that the primary index narrows on, and stages
the pages in temporary tables of its transaction, so its memory is bounded by the page
size. A document holds up to tens of MB of text, so a page of documents also stops at 64
MB: the mover reads the keys and text lengths first, then the rows up to the last key
that fits, at least one. Each probe asks for at most twice the documents the last one
fitted, and one more, so a scope of large documents is sized a few at a time. A length
read under `FINAL` reads the text itself, not its size stream, so the probe reads the
text it sizes: a page of documents reads its text about three times, twice in the probes
and once in the page, and a scope's first 1,000 documents (`PAGE_ROWS`, the first
probe's size) about four times. The probe bounds the mover's memory, not its reads, and
`--apply`'s build measures what those reads cost in the window. One scope is still one
Postgres transaction, so the largest namespace bounds how long a copy holds its locks
and how much WAL it writes at once.

**Every read names its server.** Each statement of a pass returns `hostName()`; one that
can answer no rows is joined to a row naming its server, so an empty answer names it
too. The pass refuses when two servers answer it: a fingerprint read on one replica and
a copy read on another could record a fingerprint the copy does not hold. The mover's
client must address one ClickHouse server: `LOOM_CH_HOST` names one server of the
cluster, not a load balancer that fails over between replicas.

**Every read answers whole.** Each ClickHouse read of the mover, and the marker's read,
carries the settings the cell scan's reads carry (`cell_ch.WHOLE`), so a user's profile
cannot make it answer part of its rows, or rows a delete removed: no `limit` or
`offset`, no table or result filter, no parallel replica's share or cached result, the
deleted mask and the patch parts applied (`apply_deleted_mask`, `apply_patch_parts`), an
aggregate over no rows answering its one row, and every limit's overflow mode `throw`,
so a limit exceeded stops the run instead of leaving rows uncopied behind a verified
fingerprint.

**The bookkeeping.** A copy writes the scope's mover rows, in its own transaction, as
pending fingerprints; a scope that verifies promotes them. A pass that stops at any point
leaves the scope's rows pending, which no fingerprint matches, so the next pass copies the
scope again. Each partition's part set is recorded only when every changed unit of the pass,
a scope or an org's refusals, verified. One pass runs at a time: a pass holds a Postgres
advisory lock and a second one refuses, as does a first pass binding Postgres while another
one binds it. The lock is a session's, so a pass whose connection went (an idle timeout, a
failover) holds it no more. Each of a pass's Postgres transactions therefore first reads
`loom.authority` `FOR SHARE` and checks that this Postgres still records the move and holds
the pass's copy, and the first pass writes the ClickHouse marker inside such a transaction,
kept open as long as the insert waits for its quorum, its reads before it and its one retry
after a failure included; `--abort` takes that row `FOR UPDATE`, empties the copy and
records `aborting`, so such a pass writes nothing after an abort, and a marker written
before is one the abort deletes. A Postgres failover while the insert is retried ends that
transaction early, and a retry that lands after an abort leaves a marker no Postgres holds:
every erasure, redaction and org deletion then fails closed until the operator deletes the
marker's row by its copy id. Nor does the lock's command unlock it: closing its session
frees it, and an unlock on a session that went would replace the command's refusal with an
error.

**An erasure, a redaction or an org's deletion during the pre-copy.** The first pass draws a
copy id, which the Postgres keeps in `loom.authority_mover_copy`, and sets a marker naming
the deployment and that id, `loom.authority_copy` in ClickHouse, before the copy holds any
memory. The marker is a quorum insert, so a sequentially consistent read on any replica sees
it. A later pass refuses a Postgres that does not hold the marked id. `--abort` removes the
marker after it has emptied the copy and recorded `aborting` in `loom.authority`; between
the two, every erasure, redaction and org deletion fails closed, saying the abort has not
finished. While the marker is set, an erasure (a saga step after every step that removes
memory content) and a redaction under the ClickHouse authority also delete the namespaces
they touch from the copy's memory heads and revisions, document heads and catalog rows, and
mark those namespaces to be copied again. Refusals stay, as an erasure under the Postgres
authority keeps them. An org's deletion (the `org_delete` worker), once ClickHouse holds
none of the org's rows, deletes all of them from the copy, its refusals first, then marks
all its mover rows, in transactions of at most `LOOM_ORG_DELETE_BATCH_ROWS` rows walked in
primary-key order, each org in its share of the pass's time, never less than one Postgres
statement's bound (`LOOM_PG_STATEMENT_TIMEOUT_MS`) while the pass has that much left. Its
count step counts the copy's rows of the org too, sending the org round again while any
remain. Each wait of theirs, for a long Postgres session, the record or the org's lock, and
the statement after it run only while the time left lasts; both go on at the next pass once
it runs out or every long Postgres session of the process is in use, and a deletion that
cannot reach the copy otherwise counts a round and is not closed. Each transaction of a
removal:

- refuses unless `loom.authority` records `migrating` for the marker's deployment and
  the Postgres holds the marker's copy id, so a `LOOM_PG_DSN` naming another database,
  or another copy of the deployment, loses nothing;
- takes the per-org advisory lock a copy holds to its commit, so a copy that read
  ClickHouse before the erasure or the org's deletion has committed, and a user's
  namespaces are looked up after it;
- deletes and marks, for an erasure or a redaction, or deletes or marks one batch, for
  an org's deletion.

A process without `LOOM_PG_DSN`, or with one naming another database, fails the step,
which the saga retries; the census counts the copy's rows too (`copy:loom.<table>`,
under the same lock) and reopens the step while they remain. A removal from the copy
waits for its org's copy in flight, a scope's or the org's refusals, so the largest
namespace, or the org's refusals, bound that wait too. A build before this one has
neither the marker nor the step: `--precopy` refuses while a live process of any
deployment sharing the database runs one, every replica runs this build with
`LOOM_PG_DSN` set to the mover's Postgres before the first pass, and no command of an
earlier build (an erasure resumed from an older install, say) runs until the move ends.

Two first passes started at once, each on its own Postgres, both mark. Each reads the marker
again after writing it: the one that reads both rows refuses, and the other may finish its
current pass. While two rows stand, every later pass, erasure step, redaction and org
deletion fails closed. The operator keeps one and undoes the other with `--abort`, its
`LOOM_PG_DSN` naming the other's Postgres, which empties that copy before its marker row
goes; only when that Postgres is gone does the operator delete the row by hand. A changed
scope whose org or namespace holds text Postgres cannot store refuses the pass before any
copy, naming it; `--status` lists such scopes.

An erasure or an org's deletion on another replica waits for its own mutation, then
removes the rows from the copy, so a copy after that must not read rows its server has
not rewritten yet. Under the lock, a copy, a scope's or an org's refusals, checks that
its server applies no mutation of a copied table or of `loom.chunks` (whose erased
chunks name the document heads an erasure reached) and that its replicas of them are
neither read-only nor without their Keeper session (such a replica never loads a
mutation another one applied); when one is applying or a replica is degraded, it leaves
the unit for the next pass, and that pass records no part set, so the unit's partitions
are read again. A pass first waits for both to clear, refusing after 10 minutes and
naming the mutation and its last failure or the degraded replica, so its copies rarely
meet one. A writer's own delete (a dataset's retirement, the retired-chunk purge, a
restore's undo) is a mutation too, and `system.mutations` does not say which statement
issued one, so the copy waits on it as on an erasure's: a deployment that deletes
steadily defers more copies and waits longer, and copies nothing wrong. On a healthy
ReplicatedMergeTree replica, a mutation shows in `system.mutations` once the replica has
fetched it from Keeper, within moments; a copy in that gap after an erasure's removal
holds the erased rows until the next pass, whose fingerprint sees the mutation's new
parts, or `--apply`'s delta. A refusal copy in that gap after an org deletion's removal
adds the org's refusals back, which the deletion's count finds once the insert bound has
passed, sending the org round again. The copy, verification and the read of the mover's
rows each use a Postgres connection of their own, without the pool's statement timeout;
the copy's transaction stays open across the ClickHouse reads, and a statement on it
follows each read, so it is never idle across more than one, however many pages store
nothing. Its idle-in-transaction timeout covers one read with its retries twice over: a
mover that stops mid-copy releases the org's lock, which removals from the copy wait on,
within that time. Promoting a unit's verified mover rows takes the org's lock too, as a
removal from the copy marks the same rows. An org's refusal copy holds the same bound
and the org's lock, which the org's deletion takes to remove its refusals: a copy that
read them before the deletion commits before the removal. The pass's reads use
`select_sequential_consistency`, and `FINAL` folds a key's rows across partitions (a
delete and a later write of a key put its heads in two months).

**Verification** is the mover's alone. It hashes, with one canonical form, every row it
stored from its ClickHouse read and every row it reads back from Postgres after the
copy's commit, heads and revisions both; the two must match. This proves the Postgres
round trip, not the ClickHouse read: the fingerprint of the next pass and the answer
check before the switch cover that. Document heads and catalog rows are hashed the same
way. It also checks structure: each head's `seq` exists among the scope's revisions, the
revisions are numbered 1 to n in `seq` order, and the scope has no memory or knowledge
delivery row. A scope that fails verification is copied again; three failures in a row
stop the run, naming the scope.

### Document heads

A document head is `pg_documents.encode_row` over the `loom.documents FINAL` row, with
the version, revision, deleted flag (`superseded_at` set) and user a commit writes, and
`committed_at` from the version's time. It records no chunks: `chunks_revision` and
`chunks_version` stay NULL, and serving judges such a head by its revision alone
([knowledge search](storage-authority.md#knowledge-search)). That is a lasting state, "a
migrated head, until its next write that inserts chunks", not one a later build repairs.
It differs from the ClickHouse authority in one way: a `knowledge.add` without `replace`
there keeps the older revisions' chunks served until something retires them, and after
the switch those are never served again. The runbook names this, and the answer check
before the switch counts it as expected.

A deleted head an erasure reached is left out, as a Postgres-authority erasure deletes
the head. A ClickHouse-authority erasure deletes the scope's document rows too, but
first stamps some in place (`blob_erased_at` on those whose originals it erased, and a
user's erasure `superseded_at` on another writer's versions the user's replaced), and an
older build's erasure stamped `superseded_at` in place and kept the text until
`loom erasure-re-verify --purge --resume` deletes it. So the copy leaves out a deleted
head when any chunk of its source has `doc_superseded_at` set, `blob_erased_at` is set,
`superseded_at` is later than the second of its version (a writer's tombstone takes its
time before its version), or an erasure ClickHouse still lists covers it: one of its
namespace or user, unfinished, or finished later than 60 seconds (the ledger's clock
margin) before the document's last ingest (`ingested_at`). The pass reports the count. A
head left out because a ledger request may cover it is served as ClickHouse serves it, a
source with no head, and its delete is not reasserted by `loom reconcile` after a
restore of a ClickHouse backup older than the delete. A source tombstone
`knowledge.move` wrote before this build took its time after its version; when a second
began between the two (a few microseconds of each second), it reads as an erasure's
stamp, and its head is left out and served the same way. A deleted head with no chunk,
no original and no stamp after its version, erased by a request the ledger has expired,
is copied as a writer's tombstone: a deleted head the Postgres authority does not serve.

A changed scope whose org or namespace holds text Postgres cannot store refuses the pass
before any copy, naming it, and `--status` lists such scopes: leaving the scope out
would drop its memory unseen, and erasing or moving it clears the refusal. Within a
scope, a document whose key columns (`source_uri`, `user_id`) hold text Postgres cannot
store, or whose revision does not fit an `integer`, has no head under the Postgres
authority either: the copy skips it and counts it. The same holds for a catalog row
`pg_datasets.storable` refuses. Other text Postgres cannot store is kept in base64, as a
commit keeps it.

### Refusals: an org unit, only added

A refusal's Postgres key is `(org, scope_kind, scope_value, user_id, kind, units, digest)`,
with no namespace, and ClickHouse's `loom.memory_refusals` is a `MergeTree` that can hold
one key twice. Only an org's deletion deletes a refusal, under either authority, and under
the ClickHouse authority it deletes the org's rows from the copy too; the Postgres authority
inserts a refusal with `ON CONFLICT DO NOTHING`. So the unit is the org, its mover rows
recorded with namespace `''`, and its copy only adds: one row per key, the earliest by
`created_at`, ties broken by the other columns, so a copy taken again picks the same row. A
key the copy holds keeps its row. Each page's insert adds, in the same transaction, the
`unmarked` hint beside each long literal whose mark neither the page nor the table holds, as
every Postgres writer of the table does ([memory consent](memory-consent.md)); a literal's
mark sorts before it, so it is in the same page or an earlier one. Verification hashes the
keys other than the hints that Postgres holds for the org and compares them with the keys
the copy read; as the copy only adds, a key Postgres holds that the read lacks is one the
server this pass read has not fetched yet (an earlier pass may have read another replica),
or one of a deleted org whose deletion has not removed it from the copy yet (the
`org_delete` worker needs `LOOM_PG_DSN` to), and the org is copied again after the torn-read
wait. Three failures in a row stop the run, naming the org and both causes, and the
fingerprint is recorded only once the whole org verified. A row whose `scope_value`,
`user_id` or another key column Postgres cannot store is skipped and counted: no write the
Postgres authority accepts can match it. Text Postgres cannot store in a column no match
reads (namespace, agent, session_id, actor, source_class) is stored as `'-'`, and the row is
counted. An org whose name Postgres cannot store cannot hold a refusal under the Postgres
authority either, and only the org's deletion clears its refusals: the pass skips the org's
refusals and goes on, counting the org apart from the changed ones, and `--status` lists it
whenever a pass reads the refusals again.

**The answer check before the switch.** `--apply` samples 10,000 random keys, plus 10%
of the scopes copied in its window. It compares `memory.get` as Postgres serves it with
the ClickHouse authority's answer, and each sampled key's revisions in Postgres with
`loom.memory_versions FINAL` field by field (`memory.history` reads ClickHouse under
either authority), using 16 concurrent readers. For sampled document heads it compares
the version, revision, deleted flag, user and `access_json` with `loom.documents FINAL`,
and the chunks each head serves with those ClickHouse serves, counting an older
revision's chunks as the expected difference. A difference stops the run before anything
irreversible.

## `--precopy`

`--precopy` runs online and can repeat:

- Its first pass writes `loom.authority` as `migrating` with the deployment id, which
  binds the Postgres to this deployment.
- It runs under a ClickHouse `max_threads` cap (`--threads`, 4 by default) and reports
  rows copied per second of copying.
- For each scope, and each org's refusals, it computes the fingerprint. If that differs
  from the recorded one, it copies the unit and verifies it.
- It records each unit's fingerprint per partition, and the active part set it was read
  at, in `loom.authority_mover_scopes`.

Each pass shrinks the set of changed units (scopes, and orgs for the refusals) to those
written since the last pass.

## `--apply`

1. **Freeze.** Check that the mover may run the fence's `ALTER USER`, and on a cluster
   `CLUSTER` for `ON CLUSTER`. Record the next epoch on the copy's row, then, holding
   `loom.authority` `FOR SHARE` (an `--abort` that took it first leaves no copy to freeze
   for), write ClickHouse's record as `migrating` at that epoch on a majority of the
   replicas (`insert_quorum = 'auto'`), and read it back. A run after a stop keeps a
   `migrating` record at the copy's epoch, and refuses one at another epoch, which another
   Postgres's `--apply` wrote. Both builds of a rolling upgrade already refuse to boot on an
   authority other than the configured one, and a CLI command that connects to the stores
   for the org it writes refuses to run, so no new memory writer starts.
2. **Fence.** Record on the copy's row, in a transaction of its own, Loom's user and the
   host lists it can connect from, read on every server and the same on each, once the mover
   gave the user those lists again and read them back unchanged: ClickHouse lists some
   networks in a form it does not parse back (`::ffff:0.0.0.0/96` as `::ffff:/96`), and a
   list the lift could not give back refuses here, before the lock. A user with no host is
   refused, as a lock already. Then, in a second transaction holding `loom.authority`
   `FOR SHARE`, lock it (`ALTER USER … HOST NONE`) on every server; its grants stay. The
   record commits before the lock, so a lock that lands and then fails to answer
   (`ON CLUSTER`'s wait, the client's deadline) is given back by `--abort`, and a run again
   locks with the lists the first run recorded. Loom's clients speak HTTP, and ClickHouse
   authenticates every HTTP request, so from then on no new statement of the old user
   starts, whatever is granted to it later: an admin who runs `loom ch-setup --print-sql`'s
   grants during the move changes nothing, and `loom ch-setup` itself refuses while
   ClickHouse records `migrating`, as it would change users and grants under the lock; a
   pre-copy leaves ClickHouse's record at `clickhouse`, so `loom ch-setup` still runs during
   one. The mover checks on every replica, through `system.users`, that the user has no host
   left, then records ClickHouse's time on the copy's row (`fenced_at`). A statement that was
   running at the lock, or a native-protocol session opened before it, is what the wait and
   the switch's checks cover. Then:
   - wait out a write lease, then until no statement of the old user runs on any replica
     (`system.processes`, by `user` or `initial_user`); past a bound it refuses, naming the
     replica and the query id, and never kills one;
   - require `system.asynchronous_inserts` to be empty on every replica;
   - sync the replicated copied tables on the server the mover reads.
3. **Delta.** Check the mutation and erasure preconditions, then run one fingerprint pass
   per table. Copy again and verify every unit that changed since its last verification.
   Copy the window-only tables, then run the answer check.
4. **Switch.** Check on every replica that the old user still has no host, that no statement
   of it runs, and, after `SYSTEM FLUSH LOGS`, that `system.query_log` holds none of it
   since `fenced_at`; a replica without the log refuses. Then, in one Postgres transaction,
   write `loom.authority` as `postgres` at the epoch after the freeze, seed
   `scope_generations`, and truncate the mover's table. After that:
   - write ClickHouse's record as `postgres` at the same epoch;
   - drop the old user on every server (`DROP USER IF EXISTS`). A session of it still open
     then fails on its next statement instead of writing through the ClickHouse authority's
     path.
5. The operator starts the deployment configured for the Postgres authority, with the
   second ClickHouse user's credentials.

**After a crash**, the operator runs `--apply` again. Steps 1-3 are idempotent. Step 4
reads `loom.authority` first. If that already says `postgres`, it only writes ClickHouse's
record.

**An idempotent write in flight at the fence.** A write whose memory insert landed before
the fence and whose idempotency row the fence refused answers as stored, and a retry runs it
again on the Postgres authority. This is the ClickHouse authority's own rule for any
idempotency row whose insert fails.

**`--abort`** undoes a move that has not switched. It refuses when ClickHouse or Postgres
records `postgres`, when `loom.authority` names another deployment, when ClickHouse records
`migrating` at an epoch this Postgres's copy did not freeze, or this Postgres holds no
pre-copy (another Postgres's `--apply` froze it), and when the ClickHouse marker names a
copy this Postgres does not hold, or several copies none of them its own; of several, it
undoes its own and leaves the others. A Postgres without Loom's tables holds nothing to
undo. It checks only the settings it needs (the ClickHouse authority configured and
`LOOM_PG_DSN`), and holds the pass lock, so no `--precopy` or `--apply` runs beside it on
this Postgres. Before it changes anything, it reads which replicas step 2 waits for, checks
the mover's grants, with `ALTER USER` and on a cluster `CLUSTER` when the copy's row records
a fence, and runs step 2's read once, so a replica down or a login the replicas refuse stops
it there, and runs step 2's delete once for a copy id no row holds, so a profile or a
replica that would refuse it (read-only, or without its Keeper session, which still answers
reads) stops it there too; a missing grant, or a statement that ClickHouse refuses or does
not answer, refuses with nothing changed. It applies no Postgres migration, which could
build an index on a full copy, or fail on a full disk, before the copy empties. Then:

1. in one Postgres transaction, it truncates every copied table, the derived ones, the
   mover's scope rows and `memory_deliveries` (empty before the switch, its rows reference
   the revisions), each that exists (a Postgres an earlier build bound lacks the later ones,
   which hold nothing to undo), and records `aborting` in `loom.authority`, which keeps the
   deployment's id, refusing, with nothing changed, if this Postgres holds another copy than
   the one it read first, if the copy's row records a freeze or a fence its first read
   did not (an `--apply` beside it), or, when that read was not already `migrating`, if
   ClickHouse now records `migrating` at an epoch this copy did not write. It waits for the record's lock without a bound, until
   no removal from the copy holds it: one that starts while it waits goes ahead of it, so
   removals that keep overlapping hold it back. It waits at most 5 s for another session
   holding a table, such as a dump, as every erasure step, redaction and org deletion waits
   on the record meanwhile: past that it refuses with nothing changed. An erasure step, a
   redaction or an org deletion that meets the copy from then on fails closed, saying the
   abort has not finished, and the erasure's step and the org deletion retry: an org
   deletion that fails three passes in a row goes stuck, and `loom org erase` runs it again
   once the abort has finished;
2. it deletes the copy's marker row on every replica, whether or not it read one (a pass
   that lost its lock may have written it since, and on several replicas a row short of its
   quorum is one the wait reads and an erasure, a redaction or an org deletion does not),
   leaving a marker another Postgres's first pass wrote meanwhile, and waits until no
   replica reads it, through the configured cluster when it lists several servers, else the
   one a Replicated database is named after, which logs in with the database's cluster
   credentials as the view cutover does. Otherwise, on one server or on ClickHouse Cloud's
   `Shared` database with no cluster configured, it reads the connected server with
   sequential consistency, which loads the parts the delete left. A run again waits again.
   The delete waits for a row short of its quorum to reach it. A replica still reading it
   past the wait is named; a delete or a read that a replica does not answer, or that times
   out, refuses with the error, and the run again goes on. Erasures, redactions and org
   deletions then leave the copy alone;
3. if the fence ran, it gives the old user back exactly the host lists the fence recorded,
   on every server, and checks them on every replica through `system.users`, refusing while
   one differs;
4. if the copy's row records a freeze, it writes `clickhouse` at the epoch after it on a
   majority of the replicas (`insert_quorum = 'auto'`) and reads it back, so the deployment
   boots on the ClickHouse authority again. It writes also while ClickHouse still reads the
   record from before the freeze, as a freeze whose write did not answer can land later and
   the later epoch outranks it; a record above the freeze is a run before's thaw, and
   `migrating` at another epoch refuses;
5. it deletes the copy's row, its id and the fence with it, and `loom.authority`, leaving
   the Postgres empty.

The copy goes before the marker, so no moment passes in which an erasure, a redaction or an
org deletion skips a copy that still holds memory. Each step can repeat: after a crash the
operator runs `--abort` again, and it resumes from the state it finds. Once the record reads
`aborting`, it checks the record's deployment against ClickHouse's and no longer checks the
marker, as a first pass on another Postgres may have marked its own copy since, and deletes
only its own copy's row. A `--precopy` and `--status` refuse the Postgres a stopped
`--abort` leaves until `--abort` has run to the end. When the copy's Postgres is gone,
neither command can run on it, and every erasure, redaction and org deletion fails closed
while the marker names the copy: the operator deletes the marker's row by its copy id, as
for two markers. After a freeze, the operator also inserts `clickhouse` into
`loom.storage_authority` at the epoch after the freeze's, and after a fence gives Loom's
user back the host lists the runbook had them record. The user's host lists go back before
the record, so a deployment that boots on `clickhouse` again finds its user able to connect.

## The window

The window is the freeze, the fence wait, one fingerprint `GROUP BY` per table, and the
copy of the changed units. The fingerprint reads no content bytes and skips partitions
whose part set did not change, so its cost follows the changed partitions, not the
content. The target is 15 minutes at a billion heads, when at most 1% of scopes changed
since the last pre-copy pass; `--apply`'s build measures it on a synthetic deployment
before it ships. The runbook has the operator run pre-copy passes until the changed-unit
count predicts a window inside the budget; `--status` prints that prediction. A full
verification of every scope never runs inside the window.

## After the move

The deployment runs on the Postgres authority. Its ClickHouse record says `postgres`, so
a build configured for the ClickHouse authority refuses to boot on it.

The ClickHouse authority stays supported, and `clickhouse` stays the default value of
`LOOM_STORAGE_AUTHORITY`: no release removes its path. A deployment on ClickHouse alone,
including [Loom Lite](loom-lite.md), keeps running on it. A deployment moves when it
wants the Postgres write path at its scale
([why two stores](storage-authority.md#why-two-stores)).

## Observability and runbook

The runbook's order:

1. backups;
2. this build on every replica, with `LOOM_PG_DSN` set to the mover's Postgres: once
   the marker is set, a redaction on a replica without it answers an error after
   scrubbing ClickHouse, an erasure's step fails until it has it, and an org deletion's
   removal from the copy fails each pass and, after three, stays stuck until it is run
   again by `loom org erase --org <org>`;
3. the second ClickHouse user, created before the first `--precopy`, which refuses without
   it: an administrator creates it and runs the grants `loom ch-setup --print-sql` prints
   for it;
4. pre-copy passes;
5. stop the deployment, close every native-protocol session as Loom's user, and record its
   host lists (`SHOW CREATE USER`), which give it back its hosts by hand if the copy's
   Postgres is lost;
6. `--apply` (not in this build; see [Status](#status)).

From the first `--precopy` until the move ends: no grant to Loom's ClickHouse user, and no
change to its host list. The fence's lift and `--abort` give back the lists the fence
recorded, and a privilege that changes users would let the user give itself its hosts back.

After the switch, a document's older revisions that a `knowledge.add` without `replace`
kept serving are served no more ([document heads](#document-heads)).

`--status` refuses a Postgres the mover has not bound to this deployment, and prints the
changed-unit count per table (scopes, or orgs for the refusals), the last pass's rate
and the predicted window. A `--precopy` pass prints the scopes and orgs it copied and
the scopes and orgs left for the next pass, the deleted document heads it left out, the
rows Postgres cannot store and the refusals it read with such text in a column no match
reads (that column stored as `'-'` where new), and records an
`authority.migrate.precopy` event in `loom.agent_events` with those counts, whose copy
rate `--status` reads.
