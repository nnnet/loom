# Backup and recovery

A Loom backup is a ClickHouse backup, plus the document bucket while any catalog row
names an object in it, and under the Postgres authority a backup of Postgres too.
ClickHouse holds the originals' catalog (`loom.document_blobs`, and on the default store
their bytes), the token signing keys (`loom.signing_keys`) and the admin runtime
overrides (`loom.runtime_overrides`). These sit outside ClickHouse:

- `LOOM_JWT_SECRET`, the root secret. It seals the stored credentials and the signing
  keys, so a backup restored without it opens neither. Keep it with the env config.
- the code index's git mirrors under `var/code_repos`, a cache of the remotes recorded in
  ClickHouse. A host without a mirror clones it again.
- `LOOM_DOCUMENT_S3_BUCKET`, holding the bytes of the originals written while
  `LOOM_DOCUMENT_OBJECT_STORE=s3` (switching back keeps them there); ClickHouse keeps
  each object's location.

Loom Lite keeps all of it in one data directory: [Loom Lite](#loom-lite).

## Choosing a backup

| Method                                                                  | Covers                                                    | Consistent snapshot          | Use for                                                                                                      |
| ----------------------------------------------------------------------- | --------------------------------------------------------- | ---------------------------- | ------------------------------------------------------------------------------------------------------------ |
| ClickHouse Cloud backups                                                | every table of the service                                | yes (service-level)          | disaster recovery on Cloud                                                                                   |
| `BACKUP DATABASE loom TO Disk(...)` / `S3(...)`, or `clickhouse-backup` | every `loom.*` table                                      | yes                          | disaster recovery on self-managed OSS                                                                        |
| `BACKUP DATABASE loom_telemetry TO ...`                                 | the SLI rollup (`loom_telemetry.sli_minute`)              | yes                          | keeping SLO history past the 31 days a refold of the ledger recovers                                         |
| `dev/backup_loom.py` portable dump                                      | every Loom table (below)                                  | per table, not across tables | moving a deployment, an org or a namespace (originals in a bucket: [below](#the-portable-dump)); cold copies |
| `namespace.snapshot`                                                    | one namespace's curated memory, types, grants, audit tail | one call                     | copying or freezing a namespace through the API                                                              |

## The portable dump

`dev/backup_loom.py` writes one `JSONEachRow` file per table, then a `manifest.json`
with the source database and, per table, the file, row count, byte size, SHA-256 and
`CREATE` statement (or the error that stopped it). Exit 1 means a table failed
(`complete: false`); exit 2 means bad arguments, no ClickHouse target, or an out-dir
that already holds a backup.

It dumps every MergeTree-family table of the database, read from `system.tables`. It
leaves out the migration runner's `_`-prefixed tables, `.inner` tables, the KeeperMap
leases (live coordination, not data) and views, which `loom migrate` creates. The
manifest's `backup_version` is 3. `--org` filters every table with an `org` column and
skips the tables without one (`idempotency`, `signing_keys`, ...), which hold every org's
rows.

`dev/restore_loom.py` verifies every file against the manifest (size, row count,
SHA-256), prints the plan, creates the target database and missing tables from the
recorded `CREATE` statements, then loads each file into a staging copy of its table and
attaches the staged parts to the table. An attach fires no materialized view, so a
restored row is not copied again into a table the backup also restores (`memory_versions`
would otherwise hold every version twice), and the views keep running for the writes of a
live database. Restore into a database `loom migrate` prepared (the views exist) or into a
scratch database (tables are created from the recorded DDL). A backup holding a coded
vector table (`Quantized(` in its recorded `CREATE`) is refused before anything is
written, `--dry-run` included, where the target's codec settings cannot be read or
`enable_quantized_codec` cannot be on; where it can, the table loses a general codec after
`Quantized` if `allow_suspicious_codecs` cannot be on
([gated settings](../architecture/clickhouse.md#gated-clickhouse-settings)). The insert runs with
`optimize_on_insert = 0`, so every dumped row lands, duplicates of a
`ReplacingMergeTree` key included, and the table collapses them at its own merges.
Each table prints `… attaching <table>` before its attach and `✓` after it: if a run
is cut off, its last line names the table it was in; check that table's count before a
rerun with `--into-nonempty`, which would append it again.

The manifest records each insert-fired materialized view's source and target table.
Because an attach fires no view, restore refuses a selection that holds one end of a view
without the other: `memory` without `memory_versions` (and `memory_code_link_queue`) would
leave `memory.history`, `memory.redact` and `namespace.rollback` blind to the restored
versions, and `code_term_freq` without `code_chunks` would be filled again when the code
is re-ingested. No view joins `documents` and `document_blobs`, but restore refuses one
without the other too: documents without their originals answer 410 on every download, and
originals without their documents are what the originals sweep deletes. Both tools take
`documents` before every other table, so with `--into-live` and workers running, the sweep
never sees a restored original row before the document that names it (for the bucket's
objects, see below). Select both ends, or pass `--allow-view-split` when the target
already holds the rows. `dev/backup_loom.py --exclude t1,t2` leaves out tables a pass
rebuilds, together with every table a view fills from them (`code_chunks` takes
`code_term_freq` and `code_doc_stats` with it); `restore_loom.py --exclude` leaves tables
of a backup out.

Document originals (`document_blobs`) are binary. The dump writes them as raw bytes and
sets `output_format_json_validate_utf8 = 0` itself, so a profile that validates UTF-8
cannot replace them; a binary original takes about 1.6 times its size in the dump.

A row written with `LOOM_DOCUMENT_OBJECT_STORE=s3` holds only the object's location, and
the bytes are in the bucket. Back the bucket up with its own versioning or replication,
and restore it, into the bucket of the same name (each row names it), after the
ClickHouse backup that names its objects, or with `LOOM_DOCUMENT_BLOB_GC_ENABLED=false`
until both are back: a restored object may keep its old modification time (it depends on
how it is restored), so the bucket walk would delete each one whose `document_blobs` row
has not landed yet.

A versioned bucket keeps every deleted object as a noncurrent version, and replication
does not replicate deletes by default, so erased and swept originals stay in the bucket
(or its replica) until a lifecycle rule (`NoncurrentVersionExpiration`, and expiry on the
replica) removes them. That rule's window is how long an erased original can still be
restored, as a ClickHouse backup's retention is for rows.

A dump carries no original's bytes for such rows, so it cannot move them: rows restored
into another deployment still name the source bucket, its erasure refuses them as outside
its bucket and prefix, the source's sweep deletes the objects once the source's rows are
gone, and a target pointed at the source's bucket and prefix would sweep every object of
the source that the target's catalog does not name. Move them by re-uploading the
documents into the target, or move the whole deployment with the source stopped.

The staging copy repeats its table's engine, except that a replicated engine in a
database that is not `Replicated` becomes its local form with the same parameters (a
copy would claim the table's Keeper path again); the attach then replicates the parts.
A replicated table the restore creates keeps its recorded Keeper path only in the
backup's own database, and only once nothing replicates on that path any more (it refuses
while live replicas remain). In another database it gets an independent one: the server's
`default_replica_path` under a fresh UUID, or the database's own in a Replicated database.
It refuses when the server lacks the macros that default needs.
Each run names its staging tables `_restore_<run id>_<table>` and prints the run id
first, and each drops only its own. Restores into one database (say, two orgs) run one
at a time: a run claims `default._loom_restore_lock_<db>` (waiting up to five minutes
for another run's claim), looks at the target again, and applies the refusals below to
what the previous run left, so a second restore of the same scope refuses instead of
attaching rows that fold into the first's. The claim is a table in `default`, so on a
self-managed cluster it only orders runs through the same server: point every restore
at one. A run that crashed leaves its staging tables and its claim behind;
`restore_loom.py --database <db> --drop-staging <run id>` drops them, once no process of
that run is left.
Nothing is written before the insert step; `--dry-run` stops after the
plan. It refuses:

- the live database (`loom`, or the database the server config names) without
  `--into-live`;
- a table that already holds rows in the backup's scope without `--into-nonempty`. Inserts
  append, so the plain MergeTree tables (`audit_log`, `agent_events`) would hold every row
  twice.

Both tools resolve their ClickHouse target like the server (`LOOM_CH_*` from the
environment or `.env`, each overridable by `--host`, `--port`, `--user`, `--database`,
`--secure`), refuse to run when no host is named, and read the password from
`LOOM_CH_PASSWORD` only.

```bash
python dev/backup_loom.py --out-dir ./backups/$(date +%F) [--org acme] [--tables memory,namespaces]
python dev/restore_loom.py --in-dir ./backups/<date> --database loom_restore --dry-run
python dev/restore_loom.py --in-dir ./backups/<date> --database loom_restore --skip-idempotency
python dev/restore_loom.py --in-dir ./backups/<date> --into-live \
  --tables memory,memory_versions,memory_code_link_queue   # one end of a view needs the other
./scripts/ops/backup_drill.sh [--full-restore] [--postgres]   # round trip into scratch databases
```

`scripts/ops/backup_drill.sh`, which needs bash 5 or later and `jq`, dumps the live
database to a temporary directory and checks the manifest against a row-count snapshot.
With `--full-restore` it restores into a scratch database `<db>_drill`, compares every
table's row count, and drops the scratch database on exit. A table that collapses rows of
one key (`ReplacingMergeTree`, `AggregatingMergeTree`, ...) may merge in the scratch
database right after its attach; fewer rows there is a warning once a merge has run, and
a failure otherwise. It only reads the live database. Run the drill on a schedule.

The dump is per table, not a snapshot across tables. Use it to move data between
clusters, not for disaster recovery.

With `--postgres` the drill also times a dump and restore of a cell's Postgres. It runs
against a restored copy or point-in-time clone of that Postgres named by
`LOOM_PG_DRILL_DSN`, never the serving database: a dump holds a lock on every table and one
snapshot until it ends, which fails a rollout's migrations and holds back vacuum. In one
repeatable-read snapshot it counts every table of schema `loom`, dumps that snapshot with
`pg_dump --schema=loom`, restores it with the cell's tenancy marker into `<dbname>_drill` on
the copy's server (the logical restore of [restoring one store](#restoring-one-store)),
compares every count and drops the scratch database on exit. It refuses a
`LOOM_PG_DRILL_DSN` with the host, port and database of `LOOM_PG_DSN` (of any of its hosts),
and a database another session is connected to. Its role needs `CREATEDB`, the privileges of
`pg_read_all_stats` (`GRANT pg_read_all_stats TO <role>`, or `pg_monitor`), without which
other roles' sessions are hidden from it, and read access to schema `loom`, its sequences
included, which `pg_dump` reads:

```sql
GRANT USAGE ON SCHEMA loom TO <role>;
GRANT SELECT ON ALL TABLES IN SCHEMA loom TO <role>;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA loom TO <role>;
```

`psql`, `pg_dump` and `pg_restore` at least as new as the server must be on `PATH`;
`PG_JOBS` sets their parallel jobs (default 4). The ClickHouse dump is removed before
`pg_dump` starts, so the temporary directory (`TMPDIR`) needs room for the larger of the
two dumps, not both. The drill ends with one line per stage giving its time.

## Connected-account authority after a restore

Stop every server and worker before restoring a deployment. Under the Postgres authority,
`loom reconcile --apply` clears restored connection authority before publishing held
documents, for either restored store; a cleanup failure leaves publication held. Its
live override does not skip the connected-account offline check.

For a ClickHouse-only deployment, record the removals to issue again while the current
store still serves, before the stop above, as [step 1 of restoring Lite](#restoring-lite)
does. Then restore the configured stores and run the following (Loom Lite runs it as
`loom lite --restore-cleanup`, [below](#loom-lite)):

```bash
loom restore-cleanup
loom restore-cleanup --apply
```

Use the deployment's normal configuration. This maintenance entry accepts no arbitrary
host or database remapping: a generic loader's scratch restore must not clear another
deployment's accounts. Dry run validates the bounded history inventory without changing
it. Apply fences historical connection keys, queues owned source ids, clears credentials
and verifies deletion of historical account and source rows. Failure refuses completion;
keep the deployment stopped and rerun after resolving the cause. Owners establish their
connections again. Remote revocation is bounded and best effort after all local cleanup.

Both commands run a worker-source step before this cleanup. A source assigned to a
worker subject names no owner, so no owner's deletion can have removed it: no restore
check counts it, and it is left as restored. Every other source worker row is verified
against the store the restore did not touch
([document sources](../architecture/document-sources.md)):

- `loom reconcile --restored clickhouse` reads, for each registration in the restored
  registry, whether Postgres holds its worker account. An account row stays, active or
  revoked, until an erasure deletes it, so a registration whose account Postgres does not
  hold is ended for good: its copies are queued for retirement and every version of its
  registry rows is deleted, in the cleanup step, before any erasure runs again and before
  publication. A registration whose account exists is kept untouched. A row left after
  the delete fails the step with publication held, and a rerun finishes it.
- `loom reconcile --restored postgres` neither reads nor changes the registry. For each
  owner the identity provider deleted over SCIM who holds a worker account, an enrollment
  challenge or a reader link in the restored copy, it deletes those rows again by the
  rule the deletion ran under: an outright revocation deletes every row, a cutoff the
  rows written before it. An owner who was only deactivated, and one with no revocation,
  keeps every row. No worker is asked to delete a token.
- `loom restore-cleanup` has no second store, so it refuses, dry run included, a
  deployment that holds a worker row naming an owner, and no rerun clears it. Under the
  Postgres authority run `loom reconcile`.

The dry run prints `worker sources whose owner's account is gone, to remove: <n> in <m>
namespaces`, or after a Postgres restore `worker rows of deleted owners, to delete again:
<n> owners`; `--apply` prints one line for each namespace it cleared and the total, or
the rows it deleted. The lines hold counts, organizations and namespaces, never an owner,
a source name or a connection.

After a ClickHouse restore the reconcile refuses, before it holds anything and in its dry
run too, when a worker row that is no assignment names no owner, or a connection id that
is not the id of a worker account as a registration writes it; the refusal gives the
count, and no rerun clears it, since no account can vouch for such a row. It refuses the
same way when the worker rows or the accounts cannot be read, which a rerun clears once
the store answers, and when the registry names more accounts than
`LOOM_KNOWLEDGE_CONNECTED_REGISTRY_SCAN_LIMIT` reads, which a higher limit clears. After a
Postgres restore it refuses when the worker tables, the directory or the revocations
cannot be read, and when more owners hold a worker row than that limit reads.

A registration the reconcile removes may be one its owner made after their cutoff on an
account the deletion removed, or one whose account was linked after the point of an
earlier Postgres restore: either way the account is gone, the copies are retired, and the
owner registers again on a new account. Two cases are left to what follows the
reconcile. An account its owner disconnected while the deletion ran is kept by that
deletion, so after a ClickHouse restore its registration is kept too, unserved, until the
identity provider sends its delete again. After a Postgres restore a person the provider
deleted after the point and provisioned again before the reconcile keeps the worker rows
of the restored copy, whose accounts answer `reconnect` because their tokens are deleted
at the worker.

No step completes or undoes a person's account link whose row Postgres holds in flight,
restored or not: its row counts as an account row, so after a ClickHouse restore it is an
account Postgres holds, after a Postgres restore a deleted owner's is deleted again with
the owner's other rows, and any other is left for the `worker_account_link_sweep` worker,
which undoes a link past its deadline once the workers run
([worker account stores](../architecture/mcp-source-worker-boundary.md#worker-account-stores)).

After a Postgres restore the reconcile cannot tell a deletion a worker never confirmed
from a finished one. When the provider's delete was still failing on an unreachable
worker at the restore, the reconcile deletes that owner's account rows, the only record
of where the worker holds the token, and the provider's retry then asks no worker. The
token record is then one no account in Loom names: delete it in the worker's mount
([source worker](../../source_worker/README.md#a-persons-own-authorization)).

This step does not certify erasure of every mirror document, chunk, head or original.
The [mirror restore procedure](../architecture/document-sources.md#rolling-upgrades)
remains required before serving mirrored content.

`loom restore-cleanup` ends restored connections and crawl sources. A `memory.delete`
or `memory.clear` made after the backup is not in the copy: the value is served again
and its refusal is absent. A `blacklist.add`, an erasure or a `grants.revoke` made
after the backup is absent from the copy too. After the cleanup, start the server with its
workers off (`LOOM_BACKGROUND_WORKERS=off`), on an address no client is configured for,
and issue each recorded removal again as [step 4 of restoring Lite](#restoring-lite)
does: the same delete, an `erasure.request` with the same scope, a `blacklist.add` with
the same pattern, a `grants.revoke`. With the workers off, none acts on a restored row
before that removal is issued. Stop the process and start the deployment as usual once
they are issued.

Token revocations, signing keys and bots live in ClickHouse under either authority, so a
restore of ClickHouse loses those written after the backup: a revoked token, a disabled or
replaced bot and a retired key work again, and so do the tokens a subject cutoff (an SSO
adopt, an admin revoke, an org admin removal) or a SCIM deactivation ended. With sign-in on,
once every process has stopped and before the restore, record them with the deployment's
configuration as [step 2 of restoring Lite](#restoring-lite) does:
`loom revoke-token --list --json`, `loom signing-key list` and `loom bot list`. After the
restore, before the deployment serves, issue each again by its `kind`, as steps 3 and 4
there do: `loom revoke-token`, `loom bot disable` or the bot's last `loom bot create`, and
`loom signing-key retire` from the command line, then each other cutoff, SCIM deactivation
and org admin removal through the server started with its workers off on an address no
client is configured for, as above.

## Verifying the audit log after a restore

`python dev/verify_audit_chain.py [--org X] [--ts-since YYYY-MM-DD] [--json]` recomputes
every `audit_log` row's content hash and exits 1 on a mismatch, 2 when it could not
verify (bad arguments, no target, a failed query), 0 otherwise (zero rows is a pass). A
mismatch report names the row by partition, timestamp and request id, never its actor,
subject or namespace. The `audit_verifier` worker runs the same per-row check on a
schedule. The check is per-row tamper detection, not a hash chain over rows; the hourly
checkpoints are chained separately ([audit](../features/observability/audit.md)).

## Undoing changes inside a namespace

These operations undo a bad write, a misbehaving agent or a wrong import without a
ClickHouse restore. Each is scoped to one namespace. `namespace.snapshot`,
`namespace.restore` and `namespace.rollback` are not on the MCP `all` listing; call them
by name or over HTTP, or use the [dashboard](../features/dashboard.md)'s Health →
Repairs tab, where a namespace admin downloads a snapshot, restores one and rolls back.

| Operation            | Role                                                   | Does                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| -------------------- | ------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory.restore`     | `WRITER`                                               | reverses one automatic tombstone when no refusal exists                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `namespace.snapshot` | `ADMIN`                                                | freezes a namespace's memories, types, grants and an audit tail (`include_audit_tail_n`, default 1000) as a JSON payload; `include_embeddings=false` (the default) lets the target re-embed under its own model                                                                                                                                                                                                                                                                                             |
| `namespace.restore`  | `VIEWER` on a fresh target, `ADMIN` on an existing one | writes a snapshot payload into `target_namespace` (optionally `rebind_agent`); idempotent by `snapshot_id`. Rows keep `version`, `content_sha256` and the attestation columns, so `verified_by` stays; a payload value its column cannot hold (a memory id that is not a UUID) is refused with 422, and so is a memory value nested more than 100 arrays and objects deep, which `memory.set` refuses too: that 422 names the memory. A collection is refused: its snapshot restores into a plain namespace |
| `namespace.rollback` | `ADMIN`                                                | returns every memory head (or `memory_keys`) to the version it had at `as_of`: reinstates the older version as the new head, tombstones keys created after it. Dry run by default (`dry_run=false` applies); at most `max_keys` per call (`truncated` says when to call again)                                                                                                                                                                                                                              |

Under the Postgres authority a restore leaves out a memory an erasure removed from the
target while its [deletion evidence](../architecture/storage-authority.md) is kept, and
counts it in `counts.erased_skipped`. The evidence covers only the namespaces the
erasure removed the memory from, so a snapshot from before an erasure restored
elsewhere brings the erased memories back: re-run the same erasure (its scope) after
such a restore.

`namespace.rollback` and `memory.history` read `loom.memory_versions`, the mirror of
every insert into `loom.memory` (merges drop superseded versions from `loom.memory`
itself). The mirror keeps every version unless a
[memory retention window](../features/memory/retention-and-erasure.md#configured-retention)
is in force, which removes a key's versions one window after the key's first write.
Rollback:

- refuses an `as_of` older than the namespace's retained history or in the future;
- refuses an `as_of` before the start of the retention window in force, and names the
  earliest instant it accepts;
- leaves a key the retention window has passed
  ([the plan under a window](../features/memory/history-and-provenance.md#rolling-a-namespace-back-namespacerollback));
- skips hard-deleted keys (`skipped_no_head`);
- leaves the embedding worker to re-embed the reinstated heads.

```bash
AS_OF=$(date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%SZ)   # GNU date; the instant before the bad writes
curl -s -XPOST http://localhost:7777/v1/namespace.rollback -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"support","as_of":"'"$AS_OF"'"}' | jq '{dry_run, reinstate, remove, truncated}'
```

## Under the Postgres authority

With `LOOM_STORAGE_AUTHORITY=postgres`, live memory, its revision journal, the
knowledge heads, the ingestion jobs and the dataset catalog are in Postgres ([storage authority](../architecture/storage-authority.md)),
and a deployment has two stores to back up: Postgres and ClickHouse.

| Store      | Holds alone                                                                                                                                                                                                   | RPO                                                                                                                                                                                                                                                                                                                                                                                                  | Backed up by                                                   |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| Postgres   | every memory head and revision, knowledge heads, ingestion jobs, the dataset catalog, idempotency answers                                                                                                     | 0 for acknowledged writes across a failover to the synchronous standby; a point-in-time restore loses what followed its point                                                                                                                                                                                                                                                                        | the HA manager's or the service's base backups and WAL archive |
| ClickHouse | search documents and vectors, the chunks of knowledge documents and of long memory values, history past what Postgres keeps, analytics, traces, audit rows, the marks of document sections whose code changed | the time since its last backup, for what only it holds; memory revisions and knowledge documents Postgres holds are published again, but not their chunks nor their datasets' rows: `loom reconcile` names each knowledge source to re-chunk, or past 20 its namespace (`loom rechunk`), and each source to ingest again, and a long memory value is searchable by its excerpt until it is set again | the methods above                                              |

The recovery time of a restore is the store's own restore time plus `loom reconcile`,
which runs again what the restored store lost of the other's record. For Postgres, the
store's restore time is what the chosen restore takes on the cell's size: the drill's
`postgres restore:` line on a copy of the cell for a logical restore, and the service's
time from the request until the new instance accepts connections for a managed
point-in-time restore. The total adds every step of
[restoring one store](#restoring-one-store), `loom migrate`, `loom cell restore` and
`loom reconcile` included. `loom reconcile` ends with `step times:`, a line for each step it
ran with its seconds and, where it counts them, the rows it handled. With `--json` it prints
them as one JSON object on stdout, each step with its start and end too, and the report on
stderr; a step that fails still prints the times of the steps before it.

### Restoring one store

Before a ClickHouse restore with `LOOM_PG_PAYLOAD_CLEAR_ENABLED` on, stop the payload
clearing and choose the backup as
[the Postgres journal and a ClickHouse restore](#the-postgres-journal-and-a-clickhouse-restore)
says. Once a clearing pass has run, run step 4's `loom reconcile` with a build that carries
`010_revision_delivered_at.sql`, and start the deployment on that build in step 5
(rolling-upgrade [rule 43](../architecture/rolling-upgrades.md#the-rules)); then:

1. Stop every server and worker of the deployment.
2. Restore the store from its backup, and note the backup's time from the backup's own
   metadata (for ClickHouse, the start of `BACKUP`; for Postgres, the recovery target).
3. For a cell, run `loom migrate` with the cell's configuration and `loom router migrate`
   with the router's, close the cell to new orgs with
   `loom cell limit --cell <cell> --closed` if it is open, then run
   `loom cell restore --cell <cell>` with its configuration and the router operator
   credential, keeping every process stopped. It repairs cell metadata and pending cell
   Postgres schema before reconciliation
   ([cell restore](../architecture/cells.md#restoring-a-cell)). A backup taken while a
   model change was pending restores that change, and `loom migrate` on a later build
   then refuses: restore with the build the backup was taken on, settle the change in
   Admin › Models once the restore is done, then upgrade. A failed one that stopped
   before publication can instead be discarded by
   `loom migrate --discard-failed-model-change`.
4. Run `loom reconcile --restored clickhouse --point <time>` (or `--restored postgres`),
   which prints what it would run again; then the same with `--apply`. After a Postgres
   restore, `--apply` first empties `loom.leases`, since no process holds a lease across the
   restore, and moves its token sequence above every token drawn before it
   ([leases](../architecture/storage-layout.md#leases)).
5. Start the deployment. For a cell step 3 closed, reopen it with
   `loom cell limit --cell <cell> --open` with the router operator credential, after attach
   for a cell that is still attaching
   ([when to reopen](../architecture/cells.md#restoring-a-cell)).
6. After a ClickHouse restore, run each `loom rechunk` the reconcile printed, and upload and
   ingest again each source it names under "to ingest again": a knowledge document's chunks
   and a dataset's rows live in ClickHouse alone.

A [cell](../architecture/cells.md)'s Postgres carries org triggers that refuse a row for an
org the cell holds no tenancy row for, and a `loom.tenancy` guard that refuses a tenancy
row, from a session that does not mark itself. A logical restore into a cell is such a
session: with every process of the cell stopped, run it as one command with the marker,
`PGOPTIONS='-c loom.tenancy_checked=on' pg_restore ...`, then run `loom cell restore` while
it stays stopped. That command applies pending Postgres schema and verifies the triggers
before reconciliation and startup. A data-only `pg_restore --disable-triggers` into an
existing schema ends by enabling every trigger as an origin trigger, which leaves
`loom.cell_first`'s two triggers off under `session_replication_role = replica`;
`loom cell restore` sets them back to `ALWAYS`, and `loom doctor` names them until it does.

On the Helm chart ([Kubernetes](kubernetes.md)), with release `loom`:

1. Stop it: `kubectl scale deploy/loom --replicas=0`, and with `workers.enabled`
   `kubectl scale statefulset/loom-workers --replicas=0`, which deletes the workers' claims
   (they clone their mirrors again after the restore); suspend the analytics export, if it
   is on: `kubectl patch cronjob loom-analytics-export -p '{"spec":{"suspend":true}}'`.
2. A managed service restores into a new service: point the release at it with
   `helm upgrade ... --set replicaCount=0 --set workers.replicaCount=0 --set autoscaling.enabled=false`
   (and the new `clickhouse.host` or `postgres.host`), so no pod starts. The point is the
   start time the service lists for the backup, or the Postgres recovery target. On a
   release that clears payloads, this upgrade and step 3's also carry
   `--set-string env.LOOM_PG_PAYLOAD_CLEAR_ENABLED=false`
   ([stopping the clearing](#the-postgres-journal-and-a-clickhouse-restore)).
3. The Job below runs the release's image. Once a clearing pass has run and the release is
   on a build without `010_revision_delivered_at.sql`, first
   `helm upgrade ... --set image.tag=<a build that carries it>` (or `image.digest`, which
   wins when set) with step 2's new host and its three `--set` overrides, so no pod starts,
   and keep that image in step 4. Run the reconcile in a Job made from the web pod's own
   spec, so it has the release's environment, Secret and Postgres CA, its own component
   label (the NetworkPolicy selects it, the Service does not), and no probes. For a cell,
   first run `loom router migrate` where the router runs, with its configuration, and
   `loom migrate` in the same kind of Job. Then run `loom cell limit --cell <cell> --closed`
   if the cell is open, and `loom cell restore`, each in the same kind of Job with the
   router operator credential (`LOOM_ROUTER_OPERATOR_TOKEN`) added from a Secret, while
   every process stays stopped:

   ```bash
   kubectl get deploy/loom -o json | jq '{apiVersion: "batch/v1", kind: "Job",
     metadata: {name: "loom-cell-restore"}, spec: {backoffLimit: 0, template: {
     metadata: {labels: (.spec.selector.matchLabels
       | .["app.kubernetes.io/component"] = "reconcile")},
     spec: (.spec.template.spec | .restartPolicy = "Never" | .containers |= [.[0]
       | del(.livenessProbe, .readinessProbe, .startupProbe)
       | .env += [{name: "LOOM_ROUTER_OPERATOR_TOKEN", valueFrom: {secretKeyRef:
           {name: "<operator-secret>", key: "<key>"}}}]
       | .command = ["loom", "cell", "restore", "--cell", "<cell>"]])}}}' \
     | kubectl apply -f -
   kubectl logs -f --pod-running-timeout=10m job/loom-cell-restore
   kubectl wait --for=condition=complete --timeout=10s job/loom-cell-restore
   ```

   Follow and rerun it as the reconcile Job's notes below describe. Then run the reconcile:

   ```bash
   kubectl get deploy/loom -o json | jq '{apiVersion: "batch/v1", kind: "Job",
     metadata: {name: "loom-reconcile"}, spec: {backoffLimit: 0, template: {
     metadata: {labels: (.spec.selector.matchLabels
       | .["app.kubernetes.io/component"] = "reconcile")},
     spec: (.spec.template.spec | .restartPolicy = "Never" | .containers |= [.[0]
       | del(.livenessProbe, .readinessProbe, .startupProbe)
       | .command = ["loom", "reconcile", "--restored", "clickhouse", "--point", "<time>"]])}}}' \
     | kubectl apply -f -
   kubectl logs -f --pod-running-timeout=10m job/loom-reconcile
   kubectl wait --for=condition=complete --timeout=10s job/loom-reconcile
   ```

   Use `"postgres"` after a Postgres restore. A `wait` that fails while the Job is still
   active (`kubectl get job loom-reconcile -o jsonpath='{.status.active}'` reads `1`; a
   dropped log stream ends `logs -f` early) means it is still running: follow its logs
   again. A Job that failed (`.status.failed` reads `1`) exited non-zero: read its
   output, delete the Job, and run it again. After a clean dry run, run it with
   `"--apply"` appended.

4. Start it again: `helm upgrade` with the release's values file, carrying step 2's new host
   and step 3's `image.tag` or `image.digest` if step 3 set one, and without step 2's three
   `--set` overrides or the clearing switch's `--set-string` (unless rule 43 keeps the
   switch off), and resume the analytics export. Run each `loom rechunk` the reconcile
   printed with `kubectl exec deploy/loom -- loom rechunk ...`, and upload and ingest again
   each source it names under "to ingest again". For a cell step 3 closed, reopen it with
   `loom cell limit --cell <cell> --open`, after attach for a cell that is still attaching
   ([when to reopen](../architecture/cells.md#restoring-a-cell)).

`loom reconcile --apply`:

- runs again every erasure the other store records as completed after the point (from
  the point's whole second, as the ledgers keep whole seconds), with no census (the
  other store holds what the user wrote after the erasure), and without the steps the
  restored copy shows ran before the point: the steps of the last ClickHouse checkpoint
  written before the point (a `BACKUP` copies its tables one after another from its
  start, so only those deletes are in every table it copied; a row merged away leaves
  every step to run) less those its census reopened, or the Postgres steps the ledger
  row records in the transaction each committed in (a step a process of the previous
  build ran is not recorded, and runs again), which run again would delete what the user
  wrote after them. Its restored ledger row reads completed once every step ran; until
  then, after a ClickHouse restore, it reads `failed` with "replay after a restore
  pending", a row neither the recovery worker nor `loom erasure-re-verify --resume`
  runs. One whose restored row read completed before the point, or that an earlier run
  completed, is not run again. Its replay answers' step drops the org's whole replay
  cache in both stores, as any erasure does. An erasure with no terminal state is left
  to the recovery worker, its checkpoint written again with the steps the restore undid
  reopened; after a ClickHouse restore, one whose restored row shows it completed or
  abandoned has its Postgres ledger row marked so instead. The resumed saga runs as any
  does, its census included, which counts what the user wrote in its scope since; so
  does one that completed after the point while its Postgres ledger row missed the
  completion, an edge the recovery pass closes at its first pass ten minutes after the
  request, or after the completion if that is later. An abandoned one is never run
  (`loom erasure-re-verify` owns it). A session erasure runs again after a ClickHouse
  restore, which holds the session's turns, and has nothing to run after a Postgres
  restore; `loom erasure-re-verify` counts a failed one by its session, and `--resume`
  runs it again;
- after a ClickHouse restore: first holds, as deliveries that are not yet due, every
  knowledge head committed after the point (less a writer's lease and an insert's bound, the
  margin a write drawn before the point may still commit after it) and every knowledge head
  ClickHouse holds at an older version; then runs the erasures, skipping their Postgres
  steps (they hold, and running them again would delete what the user wrote after the
  erasure); republishes the memory revisions ClickHouse may lack, in bulk
  ([republication](#republication)), and publishes the held knowledge deliveries; then runs
  again every redaction Postgres records after the point, which scrubs what ClickHouse
  restored and the cached answers and precedents quoting it;
- after a ClickHouse restore, in the cleanup step: removes again each source worker
  registration whose account Postgres does not hold
  ([above](#connected-account-authority-after-a-restore));
- after a Postgres restore, in the cleanup step: deletes again the worker accounts,
  enrollment challenges and reader links of each owner the identity provider deleted;
- after a Postgres restore, before any erasure runs again: copies back into Postgres the
  refusal rows the captures of each erasure it lists recorded, and of each abandoned since
  the point or left pending by a replay, from ClickHouse's `loom.memory_refusals`, where
  each capture page writes them. It reads every row of the erasure's scope, whatever its
  time, and keeps a row Postgres holds. A capture run again reads only what ClickHouse still
  holds, so without these rows the value of a memory written after the point and then erased
  could be written again. If the copy fails, nothing else runs, and the reconcile exits 1. A
  ClickHouse restore loses the twin rows written after its point, and nothing writes them
  again: a memory written and erased after that point keeps its refusals in Postgres alone,
  which a later Postgres restore to a point between the write and the erasure loses
  ([rolling-upgrade rule 265](../architecture/rolling-upgrades.md#the-rules));
- after a Postgres restore: runs the erasures' Postgres steps and the replay answers'
  on the restored copy, and every redaction ClickHouse records after the point; a
  redacted version that is the copy's live head again (the write that replaced it was
  lost) is scrubbed in place. What was written after the point is lost, as with any
  point-in-time restore; ClickHouse still holds copies of it. Search serves none under a
  key Postgres no longer holds; under a key it still holds, a hit and `memory.history`
  can show the lost rewrite
  ([storage authority](../architecture/storage-authority.md#erasure)).

A dataset's rows are in ClickHouse alone, and only an ingest builds them: after a
ClickHouse restore, a dataset whose rows were written after the point (a publish, or an
approval that retyped a column) reads with rows missing, since its catalog row, in
Postgres, names them. `loom reconcile` names, in its dry run too, each source with a
catalog row written after the point, to upload and ingest again; that includes a row
an approval or a metadata edit wrote over rows that survived.

Knowledge ingestion jobs need no step of their own: a job's reads take the newer of
Postgres's row and ClickHouse's, and a job Postgres holds is projected again when a
queue offers it. A job that ended after a ClickHouse restore point is not offered again,
so `knowledge.inspect`, which reads ClickHouse, does not list it until its row expires.

A replay that did not finish leaves its ClickHouse row `failed` with "replay after a
restore pending"; run `loom reconcile` again until it exits 0 before starting the
deployment, and before rolling back to a build that predates the reconcile, whose
recovery worker would resume that row with a census.

It refuses before writing anything when the point is later than now, when a worker reported
a pass within two workers-lease terms (`LOOM_SUPERVISOR_LEASE_TTL_S`, a minute by default),
with `--allow-live` after a ClickHouse restore (the republication holds no lease an erasure
waits on) or on a cell, when the point is older than `LOOM_ERASURE_LEDGER_DAYS`
(ClickHouse's ledger reads keep 89 days), when a source worker row cannot be verified or
read ([above](#connected-account-authority-after-a-restore)), after a Postgres restore when
Postgres holds a write committed after an erasure it would run again completed, in that
erasure's scope ([after a Postgres failover](#after-a-postgres-failover)), and for
`--restored both`: erasures and redactions made after both restore points are in neither
store, and must be issued again from the audit export. Both ledgers keep an erasure by when
it was requested, so a point within the longest an erasure runs of that edge can miss one
requested before the edge and completed after the point: keep backups younger than the
ledger's days by that much. It reads the code repository registry before it writes, and
refuses when that read fails. Every step it runs is idempotent, so a reconcile cut off, or
one that exits 1, is run again whole before the deployment starts; the knowledge deliveries
it held are listed as parked by `GET /v1/health?include=postgres` until a run completes.

### Republication

After a ClickHouse restore, once the erasures ran again (a row republished before one ran
would be deleted with it), `loom reconcile --apply` republishes memory from the Postgres
journal in bulk:

1. One `COPY` streams the journal's rows a restored copy may lack into the scratch table
   `loom.restore_backlog`: those committed after the point less the margin and 15 minutes,
   and those delivered late after the point less the margin. A delivery more than 15 minutes
   after its commit stamps the journal row, and the partition worker carries a stamped row
   into the current hour while its stamp is within the journal's horizon. A row whose
   delivery is parked owing its memory row is left out: ClickHouse refused it before the
   restore too, and `loom deliveries release` sends it once what refused it is fixed.
2. One `INSERT ... SELECT` a table, or one per 100 of its partitions, publishes them (the
   search documents, and the retirements of step 3, one for each batch of namespaces of up
   to a million rows): the memory rows (`loom.memory_versions` follows through its view);
   for each head that serves a search document ClickHouse lacks at the head's version, the
   document it holds of the head's content copied with the head's status, tags and other
   mirrored columns, or else a stub without a vector; and each revision's audit row
   ClickHouse lacks, its verifier window queued again first, since a republished row keeps
   the time of its first commit
   ([verifier](../features/observability/audit.md#the-verifier-worker)). The embedding
   worker embeds the stubs once the deployment starts, so search can miss a republished
   memory until it has. With the conflict resolver on, each stub of the window owes it a
   judgement, as a delivery's does.
3. Each head that serves no search document (deleted, redacted, of high sensitivity or of a
   type search leaves out) has the vectors ClickHouse holds below it retired, and a deleted
   decision its record.

When the journal may lack part of that window, every head Postgres holds is republished too,
in the same way, a deleted one included; its stubs owe the conflict resolver nothing. Each
namespace's floor (`loom.memory_journal_floor.through_at`) holds the latest time a dropped
partition may have held a commit or a late delivery of, or the upgrade's time for a floor
the journal started with: the window is covered when it starts at or after the latest of
them. The dry run says which it does.

The run drops the table when it starts and when it ends, and each of its statements has six
hours. A run cut off leaves the table with the rows it copied, which `loom doctor` reports
until the next run, or the next server's boot, drops it; no erasure step reaches it, since
it holds memory content only while no erasure runs.

### After a Postgres failover

A failover promotes a standby. It keeps every write Loom answered only when three things
held: the synchronous requirement stayed in place through it, the promoted standby held
every acknowledged commit, and a standby, not the primary alone, acknowledged each commit.
Only the service's or the HA manager's own record shows that for the whole window:
`LoomSyncStandbysDropped` ([alerts](alerts.md#loomsyncstandbysdropped)) is sampled once an
export period and misses a shorter drop. Unless the service or the HA manager confirms all
three for this failover, treat it as a restore of Postgres to the promoted node's last
replayed commit:

1. Stop every server and worker of the deployment. Loom's `LOOM_PG_DSN` follows the
   manager's primary endpoint, so the deployment commits on the promoted node from the
   promotion until this stop. The stop also ends the publication lanes, which would
   otherwise keep publishing revisions whose erasure the failover lost.
2. On the promoted node, before anything restarts it, read the time of the last commit it
   replayed, `SELECT pg_last_xact_replay_timestamp()`, which the promotion leaves as it was:
   that is the restore point. If it reads NULL, use the time of the last backup: an earlier
   point only runs more again.
3. Run `loom reconcile --restored postgres --point <that time>`, which names each erasure it
   would run again with its scope, then the same with `--apply`. `loom reconcile` refuses
   while a worker reported a pass within two workers-lease terms.
4. Start the deployment.

The promoted node keeps what the deployment committed on it between the promotion and the
stop. The reconcile refuses when one of those writes is in the scope of an erasure it would
run again and was committed after that erasure completed: running the erasure again would
delete the write, which no writer asked for. The refusal names each such erasure. Then
restore Postgres to the restore point from a backup instead ([restoring one
store](#restoring-one-store)) and run the reconcile on that copy: what was written after the
point is lost, as after any restore. A source worker approval keeps no write time, so the
reconcile sees one given on the promoted node only through the worker's enrolment that
followed it, and an erasure run again can delete every approval of its namespaces. Before
`--apply`, list on the promoted node the `loom.mcp_worker_approvals` rows (`org`,
`namespace`, `worker_id`) of the namespaces of each `namespace` or `namespace_list` erasure
the dry run names; after the reconcile, approve again those that should stay.

ClickHouse may hold rows of answered commits that Postgres lost. The reconcile removes none
of them, and an erasure still reaches them, since its ClickHouse deletes select by user or
by id. The deployment serves nothing from step 1 to step 4. With an asynchronous standby
(`LOOM_PG_DURABILITY=local`) every failover takes these steps.

## What is and is not recoverable

| Situation                                                | Recoverable?                     | How                                                                                                                                                                                      |
| -------------------------------------------------------- | -------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A memory tombstoned by `memory.delete` or `memory.clear` | no, while the refusal remains    | `memory.restore`, `namespace.restore` and a reimport of the value stay refused. A backup from before the delete restores the value ([below](#a-backup-from-before-a-delete))             |
| A memory overwritten by a later version                  | yes                              | `memory.history` shows the versions; `namespace.rollback` reinstates one                                                                                                                 |
| An erasure, or an erased bench namespace                 | no, while the ledger row remains | the erasure deleted the stored content; the refusal blocks `memory.restore` and `namespace.restore`. A backup from before it is [below](#a-backup-from-before-a-delete)                  |
| A newer build's schema, after rolling back the image     | not needed                       | migrations are additive; the previous build reads the newer schema ([upgrades](./upgrades.md#rollback))                                                                                  |
| An earlier schema                                        | from a backup                    | there are no down-migrations; restore a backup taken before the upgrade                                                                                                                  |
| A single-node ClickHouse OSS server's disk               | from a backup                    | no replication and no point-in-time recovery: the node is durable only to its own disk                                                                                                   |
| Code index tables                                        | rebuildable                      | `loom code backfill` re-derives them from the git mirror ([code index operations](./code-index-operations.md#first-index))                                                               |
| Document parse records and anchors                       | rebuildable                      | the `code_doc_anchors_reconcile` worker parses every document again whose record is missing or behind its text                                                                           |
| Marks of document sections whose code changed            | from a backup                    | `loom.document_open_marks`, `document_marks` and `document_mark_events` record what code did while nobody looked and who handled it; a re-parse raises no mark, so nothing rebuilds them |
| The documents a page was built from                      | from a backup                    | `loom.document_links` records each page's sources and the revisions it used, which no text holds; `document_link_targets` comes back with it                                             |
| Rows removed by an opt-in retention TTL                  | no                               | TTL deletes are final; only a backup taken before them                                                                                                                                   |
| An org `org.delete` deleted, on a cell                   | no                               | the router keeps its name retired, and `loom reconcile` erases again the rows a restore brought back ([cells](../architecture/cells.md#restoring-a-cell))                                |
| An org `org.delete` deleted, with no router              | from a backup                    | a restore from before the deletion rewinds the org's directory row with its rows; delete it again                                                                                        |

On a single self-managed OSS node, schedule `BACKUP DATABASE` (or `clickhouse-backup`)
to storage off the host. ClickHouse Cloud replicates and backs up the service itself, so
the portable dump there is for moving data, not for durability.

## A backup from before a delete

`memory.delete` and `memory.clear` write the refusal into the same store as the
tombstone. While that refusal is present, `memory.restore`, `namespace.restore`,
`memory.set`, `memory.bulk_set` and `memory.import` refuse the value. A backup taken
before the delete holds the value and holds no refusal for it, so restoring that store
brings the value back as of the backup.

Under the Postgres authority the refusal and the tombstone revision are in Postgres. A
ClickHouse restore leaves both in Postgres. `loom reconcile`
([restoring one store](#restoring-one-store)) publishes that tombstone into the restored
ClickHouse again. A Postgres restore to before the delete holds neither that revision
nor its refusal. `loom reconcile` runs again the erasures and redactions the other
store records, and a point deletion is not among them: issue the delete again.

On Loom Lite, issue the removal again in [step 4 of restoring Lite](#restoring-lite).

On a ClickHouse-only server, issue deletes, refusals and erasures again by hand, the
same way as that step
([connected-account authority after a restore](#connected-account-authority-after-a-restore)).

An erasure's ledger row and its refusal sit in the stores the erasure wrote. Under the
Postgres authority `loom reconcile` runs again an erasure the other store records as
completed after the point, and after a Postgres restore copies its refusals back from
ClickHouse first. On a ClickHouse-only server and on Lite, a backup from before the erasure
brings the scope back until `erasure.request` is sent again with the same scope.

## The Postgres journal and a ClickHouse restore

Under the Postgres authority, the journal (`loom.memory_journal`) holds each revision for
at least the horizon below after its commit, and every revision that still owes
ClickHouse a delivery
([the journal](../architecture/storage-authority.md#the-journal-and-the-vector-stage)).
After a ClickHouse restore, the versions committed since the backup are in the journal
and not in the restored `memory_versions`, and `loom reconcile` publishes them again from
the journal. The journal's partition worker stops with the deployment at step 1 of
[restoring one store](#restoring-one-store), so choose a backup that started less than the
horizon minus 60 minutes before that stop. Older history is in ClickHouse alone.

`loom.memory_revisions` holds every revision too, which no restore reads. With
`LOOM_PG_PAYLOAD_CLEAR_ENABLED`, the `pg_payload_clear` worker clears the payloads of the
versions every usable backup holds
([payload clearing](../architecture/storage-authority.md#payload-clearing)). Leave it off
when ClickHouse is not backed up, or keeps only its newest backup (ClickHouse Cloud's
default): when that backup fails, no backup holds the cleared versions.

**The horizon.** Set `LOOM_CH_BACKUP_INTERVAL_MINUTES` to how often a ClickHouse
backup starts. The pass clears a version only once it was delivered to ClickHouse more
than the horizon ago. The horizon is `LOOM_PG_PAYLOAD_RESTORE_HORIZON_MINUTES`:

- At 0 (the default), it is twice the interval plus 60. A restore can then fall back one
  backup when the newest one failed, if the one before started on schedule.
- It is never under the interval plus 60, nor under the insert bound plus 60. A value set
  lower is raised to the larger of the two.
- A value from the interval plus 60 to just under twice the interval plus 60 covers the
  newest backup only, if it started on schedule.

Both settings are LIVE. A change takes effect at the first pass after the process
re-reads the overrides (every `LOOM_RUNTIME_OVERRIDES_REFRESH_SECONDS`); a pass already
running keeps the horizon it started with.

**Why the margin.** The 60 minutes cover what a backup's start time does not show:

- the replica a backup reads lagging the replica that took the insert;
- clock skew between Postgres and the backup host.

Every cleared version was delivered more than the horizon before clearing stopped, so a
backup that started less than the horizon minus 60 minutes before that moment holds
every cleared version while lag and skew together stay under 60 minutes. A backup that
started late shows it in its own start time, which step 4 below checks: at the smallest
horizon the newest backup passes when it started on schedule, and a late one may not.
`BACKUP ... ON CLUSTER` takes every shard at once. With a per-node tool, count a
backup's start as its earliest node's start.

**Before a restore, stop the clearing.** Do this before choosing the backup, while
ClickHouse may still hold versions the backup lacks:

1. Set `LOOM_PG_PAYLOAD_CLEAR_ENABLED=false` in the deployment's env. The setting is not
   LIVE, and a restore of `loom.runtime_overrides` cannot turn it back on.
2. Restart every Loom process with that env. Remove any stopped instance that could be
   started again, or recreate it with the new env.
3. Confirm from the orchestrator that every Loom process running or able to start has
   the switch explicitly `false`. Left unset, the switch takes its value from a dotenv
   file (`LOOM_ENV_FILE`, by default `.env` in the working directory) or a settings file
   the environment or that dotenv names (`LOOM_SETTINGS_FILE`), either of which can turn
   it on.
4. Choose the backup only then, one that started less than the horizon minus 60 minutes
   before the confirmation in step 3 above (the time the clearing stopped). If the
   horizon was lowered, use the smallest horizon that was in force at any time in the
   last horizon. With the default horizon that allows the newest backup or the one
   before, if they started on schedule. An older backup may lack a version whose payload
   is already cleared, and that version's content is then lost.
5. Turn the switch back on when the deployment starts again at step 5 of
   [restoring one store](#restoring-one-store), and not before: by then
   `loom reconcile --apply` has published again every revision committed after the point
   ([republication](#republication)). First check `LOOM_CH_BACKUP_INTERVAL_MINUTES` and
   `LOOM_PG_PAYLOAD_RESTORE_HORIZON_MINUTES` against the backup schedule: the restore
   brought back their overrides from the backup's time, so re-apply any changed since. A
   version ClickHouse still lacks after the restore keeps its payload, and each pass that
   reaches it counts it in `missing_in_clickhouse`, which can stay above zero. When step 5
   of [restoring one store](#restoring-one-store) starts a build that carries
   `010_revision_delivered_at.sql` on a deployment that served one without it, the switch
   stays off until one clearing horizon after that build serves alone
   ([rule 43](../architecture/rolling-upgrades.md#the-rules)).

On the [zero-downtime pair](./deployment.md#zero-downtime-pair):

1. Edit `.env`.
2. Run `./redeploy.sh --force` from a checkout that is not behind `origin/main`.
3. Whether the redeploy succeeded or failed, stop and `docker rm` every
   `loom-*-workers` container, running or exited, whose
   `docker inspect -f '{{.Config.Env}}'` does not show
   `LOOM_PG_PAYLOAD_CLEAR_ENABLED=false`. The web containers run no workers, and with the
   previous colour's workers container gone, `--rollback` keeps the current workers.
4. If that leaves no workers container, fix the cause and run step 2 again.

On the Helm chart, where the settings file turns the switch on
([payload clearing on a cell](clickhouse-cloud.md#payload-clearing-on-a-cell)), the
environment ranks above it:

1. Run `helm upgrade` with the release's values files and
   `--set-string env.LOOM_PG_PAYLOAD_CLEAR_ENABLED=false`.
2. Wait for `kubectl rollout status deploy/loom` and, with `workers.enabled`,
   `kubectl rollout status statefulset/loom-workers`.
3. Confirm that every pod of the release shows the variable `false`, hook Jobs and the
   analytics export included (`loom-test-health` runs no Loom process):

   ```bash
   kubectl get pods -l app.kubernetes.io/instance=loom -o json | jq -r '.items[]
     | .metadata.name + " " + ([.spec.containers[].env[]?
       | select(.name == "LOOM_PG_PAYLOAD_CLEAR_ENABLED") | .value] | join(","))'
   ```

Every later `helm upgrade` of [restoring one store](#restoring-one-store) carries the same
`--set-string` until the one that starts the deployment again: an upgrade renders the env
from the values it is given, so one without it, and without `--reuse-values`, brings back
the settings file's `pg_payload_clear_enabled: true` for any pod or hook Job it starts.

A restore that skips these steps can lose the content of the versions committed between
the backup and the restore; their metadata stays in the journal.

## The rollback colour

In a [zero-downtime pair](./deployment.md#zero-downtime-pair), `redeploy.sh` stops the
previous colour's containers (`loom-<colour>`, `loom-<colour>-workers`) instead of
removing them, and tags the previous image `loom:prev`. `./redeploy.sh --rollback`
starts them, health-checks them and swaps the proxy back. If the previous colour's
container is gone, the rollback refuses ("the previous build is gone"); redeploy a
known-good commit instead.

> **Warning.** Never run `docker container prune` or `docker system prune` on a host
> that runs the pair: it removes the stopped rollback colour. Free disk with
> `docker builder prune` and `docker image prune`. Never name a throwaway container
> `loom-blue` or `loom-green`: removing it by name removes a colour.

After a rollback, the rolled-forward colour's web container keeps running until you stop
it (`docker stop -t 75 loom-<colour>`, as the rollback prints). Its workers container was
already stopped before the swap, so the workers lease is with the rolled-back colour; only
when that colour has no workers container does the rolled-forward one keep running them.

## Moving a deployment

A new Loom process pointed at the same ClickHouse (and Postgres, under
`LOOM_STORAGE_AUTHORITY=postgres`), or at a moved or restored one, gets back every
feature. To land some orgs in another deployment that keeps serving its own, see
[moving orgs into another deployment](consolidation.md). Under the Postgres authority,
stop the source before copying either store; restoring one store from a backup taken at
another time is a [one-store restore](#restoring-one-store). Carry these:

- ClickHouse: the same service, a copy with its Keeper state, or a `dev/backup_loom.py`
  dump restored into a ClickHouse that `loom migrate` prepared;
- Postgres, under `LOOM_STORAGE_AUTHORITY=postgres`: the same service, or a copy;
- the env config (`.env` or the container environment);
- `LOOM_JWT_SECRET`. Without it no token verifies, and the stored credentials and
  signing keys do not open;
- while any catalog row names an object in it, `LOOM_DOCUMENT_S3_BUCKET` under the same
  name and prefix: the same bucket reached from the new host, or a bucket of that name on
  another endpoint (`LOOM_DOCUMENT_S3_ENDPOINT_URL` is not part of a row's location).
  Every row names its bucket, and Loom has no tool to rewrite it: a copy under another
  name leaves every download and erasure pointed at the old one.

Everything else comes back from ClickHouse: document originals stored in it, signing keys,
runtime overrides, the supervisor lease, revocations, sign-in attempt counts and
graph-walk invalidation marks. Git mirrors re-clone from their recorded remotes on the
next ingest pass, or on the first history read on the new host.

Bounded exceptions:

- The events stream (budget violations) is drained on `SIGTERM`. A `SIGKILL` or OOM loses
  at most one flush interval of that telemetry, never audit or memory rows.
- Provider reconfiguration waits on a process until guarded retirement or exact
  physical-death proof with settled queries. On its trusted host, run
  `loom participant retire --participant <id>`. Pod deletion and heartbeat expiry
  are insufficient. If its identity is unknown, keep the row until the
  [physically quiescent lifecycle recovery](../architecture/cells.md#participant-lifecycle-baseline).
- Rate-limit bucket fill is per host. It refills in seconds, so a new host starts with
  full buckets.

## Loom Lite

Loom Lite keeps everything in one data directory (`--path`, else `LOOM_CHDB_PATH`, else
`~/.loom/lite`): the engine's tables with its Keeper's log and snapshots, the document
originals while `LOOM_DOCUMENT_OBJECT_STORE` keeps its default, and `loom.key`, the root
secret that signs Lite's tokens and seals the provider keys saved in the dashboard. A
backup is a copy of the whole directory taken with Lite stopped: the tables alone lose
the Keeper's rows, and a directory without its key opens none of the saved keys.

The settings Lite starts with belong to the backup when they live outside the directory:
the settings file it reads (`<dir>/loom.env`, or the file `LOOM_ENV_FILE` names in its
place) and the `LOOM_*` variables of the shell or application that starts it. A set
`LOOM_JWT_SECRET` is the root secret, and Lite then writes no `loom.key`. A restore
needs the embedding model and width of the stored vectors, the document store that holds
the originals and the root secret that sealed the keys. With
`LOOM_DOCUMENT_OBJECT_STORE=s3`, the bucket belongs to the backup as on a server. The
local embedding model in `~/.loom/models` does not: a start fetches it again.

### Backing up Lite

1. Stop Lite: Ctrl-C in the terminal that runs `loom lite`, or, for a Lite an
   application started with `loom.lite.start`, SIGTERM to the `pid` in
   `<dir>/lite.json`. Wait for `lite.json` to go: Lite removes it once its server and
   extractor have exited.
2. Check that no process holds the directory: `lsof +D ~/.loom/lite` prints nothing. The
   engine keeps its files open while it runs, so this also finds a server still
   starting, which has no `lite.json` yet, and one that a killed `loom lite` left
   running. Stop any process it lists and check again. `loom lite --path <dir>` is not
   that check: it waits for a start in progress, and on a free directory it starts Lite,
   which writes to it.
3. Copy the directory with its modes, and the settings with it, to storage off the
   machine:

   ```bash
   cp -a ~/.loom/lite ~/loom-lite-backup-$(date +%F)
   ```

   `lite.json`, `lite.lock`, the logs and `tmp/` may come along: a start ignores a
   `lite.json` that names no running server and empties `tmp/`. `var/code_repos` is a
   cache of the remotes the tables record, as on a server, and may be left out.

A directory copy is Lite's whole-state backup; the ClickHouse methods
[above](#choosing-a-backup) need a server. `namespace.snapshot` copies one namespace
through the API, and `loom instance export` and `import`, run with Lite stopped, move
its orgs into a server or another Lite ([moving orgs](consolidation.md)).

### Restoring Lite

A copy holds the state of its time. Restored, it brings back what was deleted, erased,
refused or revoked after it was taken, and the connections and crawl sources an owner
removed since. The restore ends both before any client reaches it:

1. While the current directory still starts, record what to issue again. For each org it
   holds (the sign-up org, `LOOM_SELF_SIGNUP_ORG`, `dev` by default, and any org an
   import brought in), list its namespaces (`namespace.list`, every page) and read in
   each the refusals (`blacklist.list`) and the grants (`grants.list`, every page); then
   read the org's erasures (`erasure.list`) and its audit since the backup (`audit.list`
   with `since`, every page). Read as the caller that sees the whole org: with sign-in
   off, any caller; with it on, an org admin whose namespace claim is `*`. Another
   member sees only its own namespaces, and a restricted namespace the admin holds no
   grant for is not listed: its own admin reads it by name. The audit names the
   memories and documents an op removed, but it keeps a refusal's pattern and an
   erasure's scope value only as digests, and its rows are written best effort, so the
   values come from the current state and from the writer's own record of what it
   removed; the audit is a cross-check. When the current directory is lost, the writer's
   record is all there is.
2. Stop Lite and check that no process holds the directory, as for a backup. With sign-in
   on, record the token revocations, the signing keys and the bots too:
   `loom revoke-token --list --json` prints every unexpired revocation,
   `loom signing-key list` every key with its `retired_at` and `loom bot list` every bot,
   active or disabled, run on the directory with the settings file Lite reads (a
   `LOOM_ENV_FILE` you set in place of `loom.env`); none needs the root secret. The `loom`
   command comes with Lite, and uvx runs it as
   `uvx --python 3.13 --from clickhouse-loom-lite loom`:

   ```bash
   export LOOM_STORAGE=chdb LOOM_CHDB_PATH=~/.loom/lite LOOM_ENV_FILE=~/.loom/lite/loom.env
   loom revoke-token --list --json
   loom signing-key list
   loom bot list
   ```

   Move the directory aside, copy the backup to its path with `cp -a`, and put its
   settings back.

3. With Lite still stopped, run the restore cleanup, then the same with `--apply`. The
   `loom lite` command takes the same flags:

   ```bash
   clickhouse-loom-lite --path ~/.loom/lite --restore-cleanup
   clickhouse-loom-lite --path ~/.loom/lite --restore-cleanup --apply
   ```

   It migrates the copy to this release first, dry run included, as a start would, then runs
   [the ClickHouse-only cleanup](#connected-account-authority-after-a-restore) under
   Lite's settings and `loom.key`: the connections and crawl sources that came back stop
   working, and their owners connect and register them again. It refuses while another
   `loom lite` holds the directory, and on a directory with no `loom.key` when no
   `LOOM_JWT_SECRET` is set. Just after a stop it refuses while a worker's last pass is
   within two lease terms (a minute by default): run it again. A directory whose worker
   sources are all assigned to a worker subject is cleaned up, and those sources are left
   as restored. A directory with a source worker row that names an owner is refused and
   no rerun clears it, as on a server, so this procedure cannot restore it. A copy taken
   while a model change was pending refuses the migration
   on a later release: restore it with the release it was taken on, settle the change in
   Admin › Models, then upgrade. A Lite that turned mirrored sources on follows the [mirror restore
   procedure](../architecture/document-sources.md#rolling-upgrades) before serving.

   Then, with sign-in on, issue again under the same settings each revocation step 2
   recorded whose `revoked_at` is later than the backup (the list also holds the rows
   the copy has), each by its `kind` ([revoke and
   rotate](../guides/tokens-and-grants.md#revoke-and-rotate)):

   - `revocation`: `loom revoke-token` with its jti or subject, its `issued_before` when
     it has one, and its `expires_at` unless that reads 2105-12-31, the date of a
     revocation for good, which takes no `--expires-at`.
   - `cutoff`: written by a bot disable or replace, an SSO adopt, or an admin revoke up to
     an instant, as its `reason` says. Never issue it with `loom revoke-token`, which writes
     the subject's own row and would replace it. The copy holds each bot as it was at the
     backup: compare its `loom bot list` with the one step 2 recorded. For a `sa:<name>` row
     with reason `bot disabled`, run `loom bot disable --name <name>` when the copy holds
     that bot; a bot it does not hold needs no disable. With reason `bot replaced`, run
     again, from your own record, the exact `loom bot create` command that last saved the
     bot, with `--replace` added when it had none, every flag included, and
     `--public-key <its public key PEM file>` in place of `--generate-key`
     (`openssl pkey -in <its private key> -pubout` prints that key). A flag left out takes
     its default, and without the replace the key or trust it replaced proves again. Each
     writes its own cutoff. A bot active in the recorded list that the copy does not hold
     was created after the backup: register it again the same way, with the last command
     that created or replaced it. A platform admin sends every other cutoff again in the
     next step.
   - `scim`: a SCIM deactivation. The identity provider's SCIM connection points at the live
     URL, so until the copy serves there it holds the user active. A platform admin ends the
     user's tokens in the next step; once the copy serves on its URL, an admin pushes that
     user from the identity provider again, or reactivates and then deactivates the user
     there, so the provider sends the deactivation again and the copy holds the `scim` row.
   - `org_admin`: an org admin removal, issued again in the next step.

   Then, for each key the copy holds whose `retired_at` is later than the backup,
   `default` included, run `loom signing-key retire <kid>`, or every token it signed
   verifies again. It needs the root secret: when the settings set no `LOOM_JWT_SECRET`,
   pass `LOOM_JWT_SECRET="$(cat ~/.loom/lite/loom.key)"`. A retire that would leave the
   copy no key to sign with is refused: `loom signing-key rotate` first, and retire once
   the new key signs (after `--activate-in`, five minutes by default). A key rotated in
   after the backup is not in the copy: the tokens it signed stop verifying, and their
   holders get new ones.

4. Start the copy with its workers off, on a port no client is configured for, and issue
   again every delete, erasure, refusal and grant revocation recorded in step 1: the same
   delete, an `erasure.request` with the same scope, a `blacklist.add` with the same
   pattern, a `grants.revoke`. A platform admin, a handle in `LOOM_PLATFORM_ADMINS` or a
   token from `loom mint-token --platform-admin` ([platform
   admins](sso.md#platform-admins)), sends each other `cutoff` row of step 2 again with
   `POST /v1/admin/revoke_subject`, its subject, `org` an org the subject signs in to, and
   `issued_before` six seconds before the recorded one: the route adds six seconds for clock
   skew, so this writes the recorded cutoff beside the subject's own row. For each `scim`
   row it sends the same route with its subject, `org` an org the user signs in to, and
   `issued_before` set to now, which ends every token the user holds on a cutoff that a
   later SCIM reactivation does not lift. For each `org_admin` row it reads the org's
   `version` with `org.get`, then calls `org.update` with that `version` and the same
   `remove_org_admin`.

   ```bash
   LOOM_BACKGROUND_WORKERS=off clickhouse-loom-lite --path ~/.loom/lite --port 7799
   ```

   With the workers off, none acts on a restored row before its removal is issued again
   (a scheduled copy rule would copy a memory deleted after the backup); an erasure runs
   within its request. Keep stopped any application that starts Lite with
   `loom.lite.start` on this directory: it returns the server `lite.json` names,
   whatever its port. Run the release that wrote the backup or a newer one, which
   migrates the copy; with no down-migrations, the directory keeps the newer schema. The
   refusal and erasure rows of the [table above](#what-is-and-is-not-recoverable) hold
   for a restored copy only once its removals are issued again.

5. Stop it as for a backup, and start Lite as usual.

Loom never reaches a copy outside its directory: an erasure's
[receipt](../features/memory/retention-and-erasure.md#the-receipt) does not cover
backups, so a copy keeps what was later erased until it is deleted.

## Related

- [Upgrades](./upgrades.md): the rollback procedure and the additive-migration rule
- [Maintenance](./maintenance.md#erasure): erasure sagas and their recovery
- [History and provenance](../features/memory/history-and-provenance.md): what
  `memory.history` returns
- [Failure and recovery](../architecture/failure-and-recovery.md): how the system
  behaves when a component fails
