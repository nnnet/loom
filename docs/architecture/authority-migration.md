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

| Part                                                                      | In this build                           |
| ------------------------------------------------------------------------- | --------------------------------------- |
| Preconditions, scope fingerprint, `--precopy`, `--status`                 | yes, for the memory heads and revisions |
| The copy of `knowledge_heads`, `knowledge_datasets` and `memory_refusals` | no                                      |
| `--apply` (freeze, fence, delta, switch) and `--abort`                    | no                                      |
| `loom ch-setup` refusing on a `migrating` record                          | no                                      |

A build refuses to boot, and a CLI command that connects to the stores for the org it
writes refuses to run, on a ClickHouse record of an authority other than the configured
one. On a `migrating` record, every refusal says to finish with `--apply` or undo with
`--abort`. Every other mismatch says to set `LOOM_STORAGE_AUTHORITY` to match, and a
process configured for the Postgres authority also names this command on a `clickhouse`
record.

## Command

```
loom authority migrate --precopy    # online, repeatable; writes its marker and pass event
loom authority migrate --apply      # fences writes, copies the changed scopes, switches
loom authority migrate --status
loom authority migrate --abort      # only while Postgres does not record `postgres`
```

The mover runs under a ClickHouse user of its own and the deployment's `LOOM_PG_DSN`.
`loom instance export` and `import` are not a mover: they rewrite `source_class` and
`actor`, and they admit through `memory.bulk_set`.

## Preconditions

`--precopy` checks these, and `--apply` checks them again:

- **Postgres is empty, or holds this mover's own copy.** Either `loom.authority` is
  absent and Postgres holds no memory head or revision, or `loom.authority` records
  `migrating` with this deployment's id. Before writing anything, `--precopy` applies
  the Postgres migrations itself (`pg_migrate.migrate`, under its advisory lock).
- **A second ClickHouse user exists for the Postgres deployment.** It is SQL-managed and
  holds the same `loom.*` privileges. The mover connects as it and checks that
  `CHECK GRANT INSERT ON loom.memory` returns 1. The switch never grants back to the
  fenced user, so the deployment starts on Postgres with the second user's credentials.
- **Loom's ClickHouse user can be fenced.** It is SQL-managed (not defined in XML),
  holds no access-management privilege, holds its `loom.*` privileges directly rather
  than through a role, and is not the mover's user.
- **One Postgres primary holds every head and revision.** The mover estimates the bytes
  from ClickHouse and refuses when the estimate plus 30% headroom exceeds the free space
  the operator gives (`--pg-capacity-gb`). A deployment too large for one primary has no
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

| Postgres table                                                                           | Class                          | Source                                                                                                                                                                                                                                                                                                |
| ---------------------------------------------------------------------------------------- | ------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `authority`                                                                              | mover record                   | `migrating` from the first pre-copy, then `postgres` at the switch                                                                                                                                                                                                                                    |
| `scope_generations`                                                                      | derived at the switch          | each namespace's row is its highest seq; each org's `'*'` row and the global `''` row are 0                                                                                                                                                                                                           |
| `memory_current`                                                                         | copied, scope unit             | `loom.memory FINAL` heads, live and deleted, every column, the usage counters raised to the usage totals; `seq` points at the head's revision                                                                                                                                                         |
| `memory_revisions`                                                                       | copied, scope unit             | `loom.memory_versions FINAL`, `seq` 1..n per namespace in `(version, memory_id, agent, user_id, session_id, memory_key)` order; `committed_at` from the version's time; `audit` `{"migrated": true}`; the payload kept only where `CLEARABLE` excludes the row; the typed metadata columns always set |
| `memory_deliveries`                                                                      | empty by design                | a delivered revision has no row                                                                                                                                                                                                                                                                       |
| `memory_journal`, `memory_journal_floor`, `memory_vector_stage`, `memory_redactions`     | empty by design                | a migrated revision is delivered and its vectors are in ClickHouse, no journal partition was dropped, and a redaction under the ClickHouse authority scrubbed its history there                                                                                                                       |
| `memory_usage_counters`                                                                  | empty by design                | the usage fold writes it under the Postgres authority only; each copied head carries its counts                                                                                                                                                                                                       |
| `content_keys`                                                                           | empty by design                | the copy stores its rows plain, and a plain row has no key                                                                                                                                                                                                                                            |
| `namespace_write_stamps`                                                                 | empty by design                | a stamp is raised by a write under the Postgres authority only                                                                                                                                                                                                                                        |
| `org_usage_counts`                                                                       | empty by design                | a count is raised by a commit under the Postgres authority only; the `org_usage_recount` worker counts each org after the switch                                                                                                                                                                      |
| `org_oidc_connections`, `org_token_issuers`                                              | empty by design                | an org's admin sets a row with `org.sso.set` or `org.issuers.set`, and both refuse under the ClickHouse authority                                                                                                                                                                                     |
| `graph_inflight`, `graph_writes`                                                         | empty by design                | each projection and graph write after the switch records its own row; the switch runs with every writer fenced, so no projection is in flight                                                                                                                                                         |
| `org_scan_slots`                                                                         | empty by design                | a search claims its scan slot rows under the Postgres authority only, and a claim that finds none adds them                                                                                                                                                                                           |
| `leases`                                                                                 | empty by design                | a lease row is taken under the Postgres authority only, and a lease holds no state a switch copies                                                                                                                                                                                                    |
| `budget_warning_claims`                                                                  | empty by design                | a warning is claimed under the Postgres authority only, and its sender still reads the stored event, so a warning stored before the switch is not sent again                                                                                                                                          |
| `suite_revisions`, `suite_result_sets`, `suite_drafts`, `suites_backfill`, `suite_sends` | empty by design                | the switch runs with every writer fenced; the first boot under the Postgres authority copies the ClickHouse suite rows before it serves                                                                                                                                                               |
| `pg_copies`, `auth_attempts`, `auth_attempt_slots`                                       | empty by design                | the switch runs with every writer fenced; the first boot under the Postgres authority copies the attempt counts each kind still counts before it serves, and the new-key slots start empty                                                                                                            |
| `oauth_signin_state`                                                                     | empty by design                | the switch runs with every writer fenced; the first boot under the Postgres authority copies the KeeperMap's unexpired keys before it serves and drops every key from Keeper                                                                                                                          |
| `signing_keys`                                                                           | empty by design                | the switch runs with every writer fenced; the first boot under the Postgres authority copies every key and retirement before it serves, then deletes the copied rows from ClickHouse                                                                                                                  |
| `service_accounts`, `machine_identities`                                                 | empty by design                | the switch runs with every writer fenced; the first boot under the Postgres authority copies every token and bot before it serves, revoked and disabled ones too                                                                                                                                      |
| `namespace_invites`                                                                      | empty by design                | the switch runs with every writer fenced; the first boot under the Postgres authority copies, before it serves, every invitation the ClickHouse TTL still keeps, up to a week past its expiry                                                                                                         |
| `revoked_tokens`, `oauth_state`                                                          | empty by design                | the switch runs with every writer fenced; the first boot under the Postgres authority copies every unexpired revocation, OAuth clients registered within 90 days, unexpired refresh grants and owed revocations before it serves, then drops ClickHouse's refresh grants                              |
| `scim_users`                                                                             | empty by design                | the switch runs with every writer fenced; the first boot under the Postgres authority copies every SCIM user before it serves, deactivated and deleted ones too, every text stored escaped                                                                                                            |
| `idempotency`                                                                            | copied in the window           | rows unexpired at the read                                                                                                                                                                                                                                                                            |
| `idempotency_fences`                                                                     | empty by design                |                                                                                                                                                                                                                                                                                                       |
| `erased_memories`, `erased_documents`                                                    | empty by design                | every writer is stopped and fenced before the switch, so no removal of the Postgres authority has run                                                                                                                                                                                                 |
| `erasure_ledger`                                                                         | copied in the window, org unit | finished requests unexpired at the read                                                                                                                                                                                                                                                               |
| `audit_outbox`                                                                           | empty by design                | the audit trail stays in ClickHouse                                                                                                                                                                                                                                                                   |
| `knowledge_heads`                                                                        | copied, scope unit             | the ClickHouse document heads `FINAL`                                                                                                                                                                                                                                                                 |
| `knowledge_deliveries`                                                                   | empty by design                |                                                                                                                                                                                                                                                                                                       |
| `knowledge_jobs`                                                                         | drained first                  | `--apply` refuses while one is unfinished                                                                                                                                                                                                                                                             |
| `jobs`, `job_users`, `job_memories`                                                      | empty by design                | a queue moves onto `jobs` under the Postgres authority only                                                                                                                                                                                                                                           |
| `knowledge_datasets`                                                                     | copied, org unit               |                                                                                                                                                                                                                                                                                                       |
| `memory_refusals`                                                                        | copied, scope unit             |                                                                                                                                                                                                                                                                                                       |
| cell and tenancy tables                                                                  | empty by design                | a migrated deployment is a single deployment                                                                                                                                                                                                                                                          |
| MCP worker tables                                                                        | empty by design                | the feature is off under the ClickHouse authority                                                                                                                                                                                                                                                     |
| `authority_mover_scopes`                                                                 | mover state                    | each scope's fingerprint at its last copy; the switch truncates it                                                                                                                                                                                                                                    |
| `authority_mover_copy`                                                                   | mover state                    | the id of the pre-copy this Postgres holds, which the ClickHouse marker names                                                                                                                                                                                                                         |

Vectors, chunks, history projections, audit and analytics stay in ClickHouse.

## The copy unit: a scope, replaced whole

The unit is one `(org, namespace)`. Copying a scope deletes its Postgres rows and inserts
them again from one ClickHouse read, in one Postgres transaction. There is no watermark.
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
lock, one org at a time, like every other change to the mover's rows.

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
size. One scope is still one Postgres transaction, so the largest namespace bounds how
long a copy holds its locks and how much WAL it writes at once.

**Every read names its server.** Each statement of a pass returns `hostName()`, and the
pass refuses when two servers answer it: a fingerprint read on one replica and a copy
read on another could record a fingerprint the copy does not hold. The mover's client
must address one ClickHouse server: `LOOM_CH_HOST` names one server of the cluster,
not a load balancer that fails over between replicas.

**The bookkeeping.** A copy writes the scope's mover rows, in its own transaction, as
pending fingerprints; a scope that verifies promotes them. A pass that stops at any
point leaves the scope's rows pending, which no fingerprint matches, so the next pass
copies the scope again. Each partition's part set is recorded only when every changed
scope of the pass verified. One pass runs at a time: a pass holds a Postgres advisory
lock and a second one refuses, as does a first pass binding Postgres while another one
binds it.

**An erasure or a redaction during the pre-copy.** The first pass draws a copy id, which
the Postgres keeps in `loom.authority_mover_copy`, and sets a marker naming the
deployment and that id, `loom.authority_copy` in ClickHouse, before the copy holds any
memory. The marker is a quorum insert, so a sequentially consistent read on any replica
sees it. A later pass refuses a Postgres that does not hold the marked id. This build
has no command that removes the marker, and `--abort` will; an operator who abandons the
pre-copy before then truncates `loom.authority_copy` and discards the copy's Postgres (a
pass refuses a Postgres holding a copy with memory that no marker names), which erasures
stop reaching. While the marker is set, an erasure (a saga step after every step that
removes memory content) and a redaction under the ClickHouse authority also delete the
namespaces they touch from the copy's heads, revisions and document tables and mark
those namespaces to be copied again. Refusals stay, as an erasure under the Postgres
authority keeps them. The removal runs in one Postgres transaction that:

- refuses unless `loom.authority` records `migrating` for the marker's deployment and
  the Postgres holds the marker's copy id, so a `LOOM_PG_DSN` naming another database,
  or another copy of the deployment, loses nothing;
- takes the per-org advisory lock a copy holds to its commit, so a copy that read
  ClickHouse before the erasure has committed, and a user's namespaces are looked up
  after it;
- deletes and marks.

A process without `LOOM_PG_DSN`, or with one naming another database, fails the step,
which the saga retries; the census counts the copy's rows too (`copy:loom.<table>`,
under the same lock) and reopens the step while they remain. A redaction or an erasure
of an org waits for that org's copy in flight, so the largest namespace bounds that wait
too. A build before this one has neither the marker nor the step: `--precopy` refuses
while a live process of any deployment sharing the database runs one, every replica runs
this build with `LOOM_PG_DSN` set to the mover's Postgres before the first pass, and no
command of an earlier build (an erasure resumed from an older install, say) runs until
the move ends.

Two first passes started at once, each on its own Postgres, both mark. Each reads the
marker again after writing it: the one that reads both rows refuses, and the other may
finish its current pass. While two rows stand, every later pass, erasure step and
redaction fails closed. The operator keeps one and deletes the other's row, so no
moment passes with no marker. A changed scope whose org or namespace holds text Postgres
cannot store refuses the pass before any copy, naming it; `--status` lists such scopes.

An erasure on another replica waits for its own mutation, then removes the namespaces,
so a copy after that must not read rows its server has not rewritten yet. Under the
lock, a copy checks that its server applies no mutation of `loom.memory` or
`loom.memory_versions` and that its replicas of them are neither read-only nor without
their Keeper session (such a replica never loads a mutation another one applied); when
one is applying or a replica is degraded, it leaves the scope for the next pass, and
that pass records no part set, so the scope's partitions are read again. A pass first
waits for both to clear, refusing after 10 minutes and naming the mutation and its last
failure or the degraded replica, so its copies rarely meet one. On a healthy
ReplicatedMergeTree replica, a mutation shows in `system.mutations` once the replica has
fetched it from Keeper, within moments; a copy in that gap after an erasure's removal
holds the erased rows until the next pass, whose fingerprint sees the mutation's new
parts, or `--apply`'s delta. The copy, verification and the read of the mover's rows
each use a Postgres connection of their own, without the pool's statement timeout; the
copy's transaction stays open across the ClickHouse reads, so its idle-in-transaction
timeout covers two reads in a row (the heads' last page, then the revisions' first), each
with its retries: a mover that stops mid-copy releases the org's lock, which erasures and
redactions wait on, within that time. Promoting a verified scope's mover rows takes the
org's lock too, as a removal from the copy marks the same rows. The pass's reads use
`select_sequential_consistency`, and `FINAL` folds a key's rows across partitions (a
delete and a later write of a key put its heads in two months).

**Verification** is the mover's alone. It hashes, with one canonical form, every row it
stored from its ClickHouse read and every row it reads back from Postgres after the
copy's commit, heads and revisions both; the two must match. This proves the Postgres
round trip, not the ClickHouse read: the fingerprint of the next pass and the answer
check before the switch cover that. It also checks structure:
each head's `seq` exists among the scope's revisions, the revisions are numbered 1 to n
in `seq` order, and the scope has no delivery row. A scope that fails verification is
copied again; three failures in a row stop the run, naming the scope.

**The answer check before the switch.** `--apply` samples 10,000 random keys, plus 10%
of the scopes copied in its window. It compares `memory.get` as Postgres serves it with
the ClickHouse authority's answer, and each sampled key's revisions in Postgres with
`loom.memory_versions FINAL` field by field (`memory.history` reads ClickHouse under
either authority), using 16 concurrent readers. A difference stops the run before
anything irreversible.

## `--precopy`

`--precopy` runs online and can repeat:

- Its first pass writes `loom.authority` as `migrating` with the deployment id, which
  binds the Postgres to this deployment.
- It runs under a ClickHouse `max_threads` cap (`--threads`, 4 by default) and reports
  rows copied per second of copying.
- For each scope, it computes the fingerprint. If that differs from the recorded one, it
  copies the scope and verifies it.
- It records each scope's fingerprint per partition, and the active part set it was read
  at, in `loom.authority_mover_scopes`.

Each pass shrinks the set of changed scopes to those written since the last pass.

## `--apply`

1. **Freeze.** Write ClickHouse's record as `migrating` at the next epoch. Both builds of a
   rolling upgrade already refuse to boot on an authority other than the configured one,
   and a CLI command that connects to the stores for the org it writes refuses to run, so
   no new memory writer starts.
2. **Fence.** Revoke `INSERT` and `ALTER` on every copied ClickHouse table from Loom's
   user. The mover's own user keeps them. Then check the effective privilege with Loom's
   own credentials: `CHECK GRANT INSERT ON loom.memory` must return 0, and a probe insert
   into a fenced scratch table must be refused. `loom ch-setup` refuses to run while the
   record says `migrating`, so an install or an upgrade cannot grant back. Then:
   - wait out a write lease;
   - require `system.asynchronous_inserts` to be empty on every replica;
   - sync the replicated copied tables on the server the mover reads.
3. **Delta.** Check the mutation and erasure preconditions, then run one fingerprint pass
   per table. Copy again and verify every scope that changed since its last
   verification. Copy the window-only tables, then run the answer check.
4. **Switch.** Check the fence again with the old user's credentials. Then, in one Postgres
   transaction, write `loom.authority` as `postgres` at the epoch after the freeze, seed
   `scope_generations`, and truncate the mover's table. After that:
   - write ClickHouse's record as `postgres` at the same epoch;
   - lock the old ClickHouse user (`ALTER USER … HOST NONE`). Loom reaches ClickHouse over
     HTTP, which authenticates every request, so the lock takes effect at once;
   - drop the old user once `--status` shows no query from it since the lock. A process
     the operator missed then fails on every statement instead of writing through the
     ClickHouse authority's path.
5. The operator starts the deployment configured for the Postgres authority, with the
   second ClickHouse user's credentials.

**After a crash**, the operator runs `--apply` again. Steps 1-3 are idempotent. Step 4
reads `loom.authority` first. If that already says `postgres`, it only writes ClickHouse's
record and locks the old user.

**`--abort`** reads `loom.authority` first, and refuses when it says `postgres` or cannot
be read. Otherwise it:

- truncates every copied table, the derived ones and the mover's table;
- deletes `loom.authority`;
- grants back to the old user;
- writes ClickHouse's record as `clickhouse` at a higher epoch.

## The window

The window is the freeze, the fence wait, one fingerprint `GROUP BY` per table, and the
copy of the changed scopes. The fingerprint reads no content bytes and skips partitions
whose part set did not change, so its cost follows the changed partitions, not the
content. The target is 15 minutes at a billion heads, when at most 1% of scopes changed
since the last pre-copy pass; `--apply`'s build measures it on a synthetic deployment
before it ships. The runbook has the operator run pre-copy passes until the
changed-scope count predicts a window inside the budget; `--status` prints that
prediction. A full verification of every scope never runs inside the window.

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
   scrubbing ClickHouse, and an erasure's step fails until it has it;
3. the second ClickHouse user, created before the first `--precopy`, which refuses
   without it;
4. pre-copy passes;
5. stop the deployment;
6. `--apply` (not in this build; see [Status](#status)).

`--status` refuses a Postgres the mover has not bound to this deployment, and prints
the changed-scope count per table, the last pass's rate and the predicted window. A
`--precopy` pass prints the scopes it copied and left for the next pass, and records an
`authority.migrate.precopy` event in `loom.agent_events`, whose copy rate `--status`
reads.
