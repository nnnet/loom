# Upgrades

An upgrade replaces the image (and the document extractor's, which holds no state) and
applies the migrations the new build carries. No other state moves: everything durable
is in ClickHouse (and in the document bucket, for originals written with
`LOOM_DOCUMENT_OBJECT_STORE=s3`), and the code mirrors are mounted unchanged. This page
is the operator side. How a client sees unknown and removed fields is in the [HTTP API
reference](../reference/http-api.md#unknown-and-removed-fields). Which releases get fixes, and which
SDK works with which server: [supported versions](./supported-versions.md).

## How migrations run

The journal, numbering, runner directives and the rules for writing a migration are in
[migrations](../development/migrations.md). What an operator needs:

- **At boot.** The server applies pending files before it reports ready or starts workers
  (`LOOM_BOOT_MIGRATE=true`, the default). Every process, in any container, takes the
  `KeeperMap` lock in `loom._migration_lock`, so each file applies once. A server without a
  Keeper is refused. Under the Postgres authority, the boot and `loom migrate` apply
  Postgres's files after ClickHouse's preflight and before its files, on every run that
  applies files (not `--status` or `--dry-run`), whether ClickHouse has files pending or
  not: the provider configuration lock below is a row of its `loom.leases` table. Before
  those files, they refuse a `LOOM_PG_DSN` that names another database than the deployment
  ClickHouse records; a fresh install records none.
- **Provider rebuilds.** No file applies while a model change is pending. A boot or
  `loom migrate` with files pending takes the provider configuration lock (one Keeper key,
  or a `loom.leases` row under the Postgres authority) and refuses while a change is
  pending, a failed one included, naming the build to settle it on. A boot refuses a
  pending change before it enrolls, so it leaves no participant behind; otherwise it
  enrolls as a provider participant and holds the lock for the check only. The files then
  apply under the migration lock alone, and a reconfiguration started meanwhile waits
  until the booting process acknowledges it. `loom migrate` is not a participant: it holds
  the lock until its files end, so no change starts or advances beside them. Ctrl-C waits
  for the files to end, and further interrupts are ignored until they do, a lost lock
  included.
- **A failed model change** counts as pending until it is retried to the end or
  discarded, so settle it on the running build before upgrading. One that stopped
  before publication (Admin › Models shows the step: drain, snapshot, rebuild or
  verify) can instead go with the upgrade: `loom migrate --discard-failed-model-change`
  applies every pending file and then discards it under the same lock, so no retry
  runs between the two. It goes without `--status`, `--dry-run`, `--target` and
  `--migrations-dir`, and runs the CLI write gate before it takes the lock: with
  `LOOM_CELL` set, it refuses stores another cell holds. One that stopped at publish or later
  is retried to the end first.
- **A container killed while it migrates or reconfigures** blocks the others only for a
  while. The migration lock is taken over once its holder stops renewing it (`ttl_s`).
  The provider lock (TTL 60 s, renewed every 10 s) is taken over once it expired and its
  holder's participant row expired too: no heartbeat for 60 s (one every 10 s) and no
  query tagged with its id in `system.processes` on any node. A boot or `loom migrate`
  waits for the provider lock up to `LOOM_BOOT_MIGRATE_LEASE_WAIT_S` (default 900 s)
  instead of failing, and names each holder it waits on; `loom migrate`'s refusal when the
  wait runs out names the last. A lock whose holder has no participant row, such as a killed
  `loom migrate`, is freed with `loom provider-lock clear --holder <holder>` once that
  process is confirmed stopped; the command refuses while the holder renews, heartbeats
  or has a query running.
- **Mutations.** A file is recorded only once its mutations are done. A failed mutation,
  or one running past `LOOM_MIGRATE_MUTATION_WAIT_S` (default 600), fails the file and
  stops the boot with the file named in the log. The next boot finds a mutation still
  running in `system.mutations` and waits on it instead of issuing its statement again
  ([migrations](../development/migrations.md)).
- **Key changes.** A migration that changes a sort or partition key rebuilds an empty table
  itself and fails the boot on one with rows. Run `scripts/ops/table_rebuild.py` for that
  table before the deploy; the strict dry run catches it. Loom Lite copies the rows at boot
  instead: the boot takes time in proportion to the table and needs free disk about its
  size ([Loom Lite](../architecture/loom-lite.md#one-code-path)).
- **Postgres files under a vacuum or a dump.** Under the Postgres authority each file of
  `schemas/pg_migrations/` applies in one transaction under a 5 s `lock_timeout`, tried
  five times, about 35 s in all. Every schema change a file makes to an existing table
  waits for an anti-wraparound or manual vacuum, a `VACUUM FULL`, a `CLUSTER` or a
  manual `ANALYZE` of that table, none of which yields to it. A running `pg_dump` holds
  every table it dumps until it ends, so an `ALTER TABLE` other than a storage-parameter
  change (`023` to `026` change only those) waits for it too. A process that boots
  during any of them fails its Postgres migrate after about 35 s, naming the file, and
  exits; it restarts and fails the same way until the holder ends. The files before it
  stay applied, so the next boot resumes at the one that failed, and the old build keeps
  serving. While it waits, a `CREATE INDEX`, a `CREATE TRIGGER` or an `ALTER TABLE`
  other than a storage-parameter change holds back the table's writers too, which answer
  503 after `LOOM_PG_COMMIT_LOCK_TIMEOUT_MS`, and an `ALTER TABLE` its readers as well.
  A concurrent index build (`CREATE INDEX CONCURRENTLY`) does not fail: it waits for
  any of these holders without a limit. Step 3 of the
  [upgrade procedure](#upgrade-procedure) checks for them before the deploy.
- **Fresh install.** A fresh install and an upgrade are one path: the server replays
  whatever the ledger lacks. On an empty database that is the whole journal and takes a
  few minutes.
- **Stranded ledger.** A database whose ledger stopped partway through the files a
  baseline replaces is refused (`stranded`): migrate it with a build from before that
  baseline first.
- **Renumbered files.** A ledger row whose file the repository no longer has is
  `ledger-only`, and `--strict` exits 1 on it, except when its recorded SHA-256 is a
  current file's: that is the same file under a new number. The runner reports it as
  renamed, records the new name without running it again if it is pending, and
  `--strict` passes. A file edited after it ran under its old name has another SHA-256,
  so it stays ledger-only: its new name runs as a pending file, and the old row is
  removed by hand ([troubleshooting](./troubleshooting.md#migrations-pending-or-checksum-drift)).
  `/v1/health` lists the old row under `schema.ledger_only` until then.

The CLI runs the same runner by hand:

```bash
loom migrate --status              # applied and pending; changes nothing
loom migrate --dry-run --strict    # pending files; exit 1 on ledger-only rows (not renames) or checksum drift
loom migrate                       # apply pending migrations
loom migrate --target N            # apply through file number N only
```

`make migrate`, `make migrate-status` and `make migrate-dry` run the same module from a
checkout.

## Memory writer fence cutover

For the ClickHouse authority, moving from a build without memory insertion fences to
one that takes them requires a write pause. Schema compatibility during a rolling
upgrade does not make older writers participate in those fences
([storage authority](../architecture/storage-authority.md)).

1. Pause memory write ingress, scheduled jobs and maintenance commands. Inventory
   every process that can insert memory versions: serving replicas, their background
   workers, standalone workers, CLI jobs and scripts. Prevent older images or jobs
   from restarting. Keep replacement writers stopped while earlier sends settle.
2. Stop those older writers gracefully, allowing active requests and background work
   to drain, and confirm that every older process has exited. Removing a replica from
   the load balancer alone does not stop its background workers. Record when the last
   older writer stops and the carried query-id prefixes of the retired processes.
3. From that last stop, wait at least `15 + W + 5` seconds: the guarded insert's transit
   allowance, its largest server execution bound `W`, and the settlement margin.
   Use the largest effective `max_execution_time` among retired writers, including
   per-statement overrides; the write class uses `LOOM_CH_TIMEOUT_WRITE_S`, or 60
   seconds when that setting is zero. These bounds are defined by
   `server/core/rmt_carry.py` (`send_bound_s`) and `server/core/ch.py`
   (`write_limit_s`). A successful client response or an early empty process list
   does not replace this wait: a timed-out send may still start within its allowance.
4. After the bound, inspect `system.processes` on every ClickHouse replica for the
   retired processes' `loom-carry/<process-id>/` query-id prefixes. None may remain.
   If a replica cannot be checked, a writer's execution bound is unknown, or a writer
   bypasses guarded inserts, keep writes paused until its queued and running work is
   accounted for; elapsed time alone does not establish settlement for that writer.
5. Deploy only fence-aware serving and background writers, check their image versions
   and readiness as in the upgrade procedure, and then resume jobs and write ingress.
   The source-head guarantee starts only after all earlier sends have settled and
   every active writer takes the fences. Configure optional
   `LOOM_CH_WRITE_FENCE_CONCURRENCY` and `LOOM_CH_RESTORE_BATCH_ROWS` only on that fleet.
   A rollback to writers without fences loses this guarantee; remove settings those
   builds do not accept before starting them.

## The org registry

On a [cell](../architecture/cells.md#the-org-directory) of a router, the router migrates
first (`loom router migrate`), then the cells. Until every router replica runs the new build
the org ops answer 503, and a name that is another spelling of a placed org can still be
placed. Setting `LOOM_ORG_REGISTRY_REQUIRED=true` makes the registry required once every
live process of the cell runs its gate and the `org_backfill` worker has registered the orgs
placed there; `loom doctor`'s `org_registry_switch` line says when `backfilled_at` is set.
Between the switch and that line's `required and backfilled`, run no org-writing CLI
command: a CLI connected before `required_at` is not covered by the closing pass's wait.
Once required, the registry stays required, and a build below the gate's migration (166)
must not start again on the cell: `loom doctor` names such a process.

## The chart's workers StatefulSet

On the [Helm chart](./kubernetes.md#separate-workers) the workers run as a StatefulSet, each
pod on a claim of its own. The upgrade from a chart that ran them as a Deployment:

- Helm deletes the workers Deployment and creates the StatefulSet under the same name,
  without waiting for its pods. The old leader stops and gives up the lease while the new
  pods provision their claims and boot, so no workers pass runs for a pod start, and the
  compiler tiers then wait while the empty claims clone the mirrors. One leader holds the
  lease throughout ([rolling upgrades](../architecture/rolling-upgrades.md), rule 6).
- A `workers.cache` value is refused: move it to `workers.claim` (`storageClassName`,
  `size`). An upgrade with `--reuse-values` keeps no `workers.claim` and no
  `podSecurityContext.fsGroupChangePolicy`: upgrade with `--reset-then-reuse-values`, or set
  both. Both flags keep a `workers.cache` the release was installed with (an earlier
  `values-eks.yaml` set one), and `--reuse-values` keeps it even past
  `--set workers.cache=null`: upgrade such a release with
  `--reset-then-reuse-values --set workers.cache=null`.
- `values-eks.yaml` now runs two workers pods of 13 CPUs and 64Gi, each on a 1Ti claim
  ([on EKS](./kubernetes.md#on-eks)): give the node pool room for them first, or the pods
  stay `Pending`.
- With `workers.claim.storageClassName` unset the claims take the cluster's default
  StorageClass. On a cluster without one they stay `Pending`, no workers pod starts, and
  Helm still reports the upgrade done: name a class first.
- The claim template is fixed from then on: grow a claim through its PVC
  ([the workers' claims](./kubernetes.md#the-workers-claims)).
- With `workers.replicaCount: 1` every later rollout stops the workers while the pod is
  replaced: run 2.
- With `postgres.connectionBudget` set, this upgrade also counts the workers Deployment's
  figure ([connection budget](./postgres.md#connection-budget)).
- A workers claim the operator made for the Deployment stays where it is: the chart did not
  create it and does not delete it. Once the StatefulSet's pods are ready it is unused, and
  it still holds mirrors and transfer scratch: delete it.

A `helm rollback` to a revision before this chart creates the Deployment again and deletes
the StatefulSet, and with it every workers claim. The rolled-back pods start on their
pod-lived cache, and the next upgrade makes new claims, which clone again. No data is lost:
a claim holds only what a pod derives again from the remotes and ClickHouse
([rolling upgrades](../architecture/rolling-upgrades.md), rule 9).

## The stub index on memory_embeddings

Migration 173 adds a minmax index on `memory_embeddings.embedding_dim` and builds it for
the parts the table already has, so the `embedding_worker`'s stub read skips every granule
whose rows all carry a vector. Below ClickHouse 26.8, where Loom turns the query condition
cache off, the read otherwise takes the column of the whole table on every pass. From 26.8
the cache skips those granules on a repeated pass over unchanged parts, and the index
covers what the cache does not: the first pass after a restart, every part written or
merged since the last pass, and entries the cache has evicted.

The build reads the two-byte `embedding_dim` column of each part and rewrites no column.
On 50 million rows in five parts of 10 million, with the data in memory, it took about 3 s
and read 95 MiB before compression: about 15 s and 480 MiB for 250 million rows. A build
that runs past `LOOM_MIGRATE_MUTATION_WAIT_S` fails the boot and the next boot waits on it;
during a rolling upgrade the old build keeps serving
([how migrations run](#how-migrations-run)). Raise the setting for this upgrade when a
slower store or many more parts make that likely. The build is the
`MATERIALIZE INDEX embedding_dim_minmax` row in `system.mutations`: `parts_to_do` shows how
far it has got, and `is_done` is 1 once it has run.

## The spelling roll-up

Migration 217 adds `loom.memory_spelling_freq`, the spelling counts a whole-namespace
`memory.search` reads for its query spelling, and its refresh view. The view's first pass, a
minute after the migration, folds every served row `memory_embeddings` already holds: it
reads `content_excerpt` of each row once, and later passes read only the rows written since.
Until that first pass commits, such a search finds no spelling and embeds its query as
typed. `SYSTEM WAIT VIEW loom.memory_spelling_freq_refresh` returns once a running pass has
finished, and `system.view_refreshes` shows the view's last success.

The same migration drops the word columns and text indexes migration 185 added to
`memory_embeddings` (`content_excerpt_cased`, `content_excerpt_plain`), which no release
reads.

## Session search's word indexes and statistics

Two migrations add what `conversation.search` ranks words with
([searching past sessions](../features/conversations-and-sessions.md#searching-past-sessions)).

The first adds a text index on `loom.conversations` (`content_text`, on
`lowerUTF8(content)`) and one on `loom.memory_evidence` (`content_lc_text`), and creates
`loom.session_term_freq` with the two views that fill it on insert. It changes metadata
only. Parts written before it stay without the indexes until they are built, out of band,
a partition at a time; until then the search reads those parts by scan, and `loom doctor`
and `ops.health` print a `partial: session word search` line with the count of those parts:

```bash
python -P -m scripts.ops.materialize_partitions --table conversations --index content_text --yes
python -P -m scripts.ops.materialize_partitions --table memory_evidence --index content_lc_text --yes
```

Each build reads the partition's text once and writes only the index files.

The second fills the statistics of the turns written before the views, in two
statements that each stop after 240 seconds. Before it runs, the migration runner counts
the rows of both tables from part metadata (every row, deleted and tool turns included).
Past one million it refuses the boot with a message naming the command below, and the
previous build keeps serving. Run it with this build's CLI against the same database:

```bash
loom lexical-stats-rebuild --backfill
```

It fills one namespace and month at a time, prints `k/N namespaces` as it goes, and
marks each namespace when it is done, so a stopped run resumes where it stopped. It ends
by writing the mark the migration reads; migrate again, and the migration then reads
nothing and is recorded.

## The refresh grant at boot

Every Loom process refuses to boot when its ClickHouse user lacks `SYSTEM REFRESH VIEW` on
the Loom database ([deployment](./deployment.md)): an erasure waits on the refresh of the
spend rollup and of the spelling roll-up. Before the upgrade, check the grant as
that user: `CHECK GRANT SYSTEM REFRESH VIEW ON loom.*` must answer 1 (name the database
`LOOM_CH_DATABASE` sets), or run `loom doctor` from the new image with the deployment's
settings, whose `clickhouse_preflight` line fails with the `GRANT` to run. A
`GRANT CURRENT GRANTS ON loom.*` from an admin covers it.

Without it, the new pods stop at their preflight:

- A rolling update of the web Deployment stalls while the old pods keep serving, until its
  `progressDeadlineSeconds` marks the rollout failed.
- With `cache.volume: existingClaim` the web Deployment uses the `Recreate` strategy: the
  old pod stops first, and no op is served until an admin grants it.
- With `workers.enabled` the workers StatefulSet has no progress deadline. Its pods are
  replaced one at a time and the first new one stops, and with `workers.replicaCount: 1`
  no background loop runs (erasure recovery, retention, embeddings, code indexing) until
  an admin grants it.

## The document extractor

The extractor holds no state, and a server reads only the capabilities and artifact fields it knows. When a release
adds an extractor capability, such as hidden-text detection (`hidden_text`), upgrade the Loom servers first and the
extractor after them, so every server that reads what the extractor writes knows it. The Helm chart rolls both images
in one upgrade: pin `extractor.image.tag` to the running version for the server rollout, then raise it.

Documents extracted before the extractor checked for hidden text stay not checked until they are checked again from
their stored originals. Once every server and the extractor run the new release, run
`loom docs recheck-hidden --org <org>` to count them and add `--apply` to check them
([hidden text](../features/knowledge.md#hidden-text)); before the rollout ends the server refuses it with 503
`rollout_incomplete`.

## Document protection

Migration 238 adds the columns that hold a document's protection and a namespace's
protected prefixes ([protected documents](../features/living-documents.md#protected-documents)).
A build without them writes past protection, so a person can turn protection or a
prefix on only once every live replica runs the migration: until then the call answers
503 `rollout_incomplete` with `retry_after_s: 30`. Finish the rollout, then protect.
Protection also needs sign-in, or a single-user server: on a server that requires no
sign-in, turning it on answers 422 `signed_out`.

## Agent drafts

Migrations 241 and 242 add a namespace's Agent drafts setting, the drafts table and a
revision's change note ([Agent drafts](../features/living-documents.md#agent-drafts)).
A build without them publishes agents' writes, so a person can turn Agent drafts on only
once every live replica runs migration 241: until then the call answers 503
`rollout_incomplete`. A revision an older replica writes keeps the previous revision's
change note until the next write by the newer build.

## Upgrade procedure

Upgrading to the first release after 1.4 does not roll: it is
[a full stop](#the-full-stop-from-14), which replaces the deploy of steps 3 and 4.

1. Read the release's [GitHub Release](https://github.com/ClickHouse/loom/releases) notes
   for operator steps (new settings, backfills a deployment must run) and the
   client-visible wire changes.
2. From the new build's checkout, against the production ClickHouse, run
   `loom migrate --dry-run --strict`. It lists what the boot will apply and stops on
   ledger problems ([troubleshooting](./troubleshooting.md#migrations-pending-or-checksum-drift)).
   If the release declares a table rebuild, run `scripts/ops/table_rebuild.py` for that
   table now. A deployment of the Postgres authority moving to a build that keeps
   knowledge document heads in Postgres unsets `LOOM_RETENTION_DOCUMENTS_DAYS` now, by
   hand: the newer build refuses to boot with it set, and under that authority no
   retention TTL reaches `loom.documents`, and a namespace's `retention_days` does not
   reach `loom.chunks` either
   ([rolling upgrades](../architecture/rolling-upgrades.md), rule 38). A
   [cell](../architecture/cells.md) moving to a build that marks its sessions and
   carries the org triggers (rule 47) first points its `LOOM_PG_DSN` straight at
   Postgres, past any pooler ([Postgres](./postgres.md)), and a later cell prepared and
   then backed out by unsetting `LOOM_CELL` is cleared first
   ([troubleshooting](./troubleshooting.md#a-process-with-loom_cell-unset-is-gated)):
   the newer build gates its processes on its state. On a later cell already prepared,
   the newer build's first migrating boot creates the org triggers, so an older pod
   still running there has every insert of a tenant org's row refused (an unmapped
   error to its callers) until it is replaced: roll the cell out in one step.
3. Complete the write pause and settlement steps of the
   [memory writer fence cutover](#memory-writer-fence-cutover) before starting a
   fence-aware build over writers that do not take those fences.

   A deployment of the Postgres authority checks, just before the deploy, that no vacuum,
   analyze or `pg_dump` holds a lock the new build's Postgres files wait for
   ([Postgres files under a vacuum or a dump](#how-migrations-run)). The pending files
   are those of the new build's `schemas/pg_migrations/` that
   `SELECT filename FROM loom.pg_migrations` does not list; note every `loom.<table>`
   they name, whatever the statement. Run the check as a role with the privileges of
   `pg_read_all_stats`, for which
   `SELECT pg_has_role(current_user, 'pg_read_all_stats', 'USAGE')` returns true. Without
   them the query lists no vacuum or analyze at all: Postgres hides the table of another
   role's progress row, and every autovacuum runs as another role:

   ```sql
   WITH progress AS (
     SELECT pid, relid, 'vacuum' AS command, phase,
            heap_blks_scanned AS blks_done, heap_blks_total AS blks_total
     FROM pg_stat_progress_vacuum WHERE datname = current_database()
     UNION ALL
     SELECT pid, relid, lower(command), phase, heap_blks_scanned, heap_blks_total
     FROM pg_stat_progress_cluster WHERE datname = current_database()
     UNION ALL
     SELECT pid, relid, 'analyze', phase, sample_blks_scanned, sample_blks_total
     FROM pg_stat_progress_analyze WHERE datname = current_database()
   )
   SELECT p.pid,
          CASE WHEN a.backend_type = 'autovacuum worker' THEN 'anti-wraparound vacuum'
               ELSE 'manual ' || p.command END AS holder,
          c.relname, p.phase, p.blks_done, p.blks_total, a.xact_start
   FROM progress AS p
   JOIN pg_class AS c ON p.relid IN (c.oid, c.reltoastrelid)
   JOIN pg_namespace AS n ON n.oid = c.relnamespace AND n.nspname = 'loom'
   JOIN pg_stat_activity AS a ON a.pid = p.pid
   WHERE a.backend_type <> 'autovacuum worker'
      OR a.query LIKE '%(to prevent wraparound)'
   UNION ALL
   SELECT pid, 'pg_dump', NULL, NULL, NULL, NULL, xact_start
   FROM pg_stat_activity
   WHERE datname = current_database() AND application_name = 'pg_dump'
   ORDER BY holder, relname;
   ```

   Deploy once it lists no holder of a noted table and no `pg_dump`. A vacuum of a
   table's TOAST data is listed under the table's name, since a migration of the table
   can wait for it too. A regular autovacuum or auto-analyze yields to a migration's
   lock request, so the query leaves it out. If a boot fails with
   `LockNotAvailableError` after its five tries, or stays unready in a concurrent index
   build while the query lists a holder of that index's table or a `pg_dump`, take the
   new build out and start again once the holder has ended: `helm rollback` on the
   chart, or on the pair
   `docker stop -t 75 loom-<new colour> loom-<new colour>-workers`, since `redeploy.sh`
   did not swap and the new colour's containers restart and retry until stopped. The
   four `waited too long for a lock` lines before that error are retries: a boot whose
   wait clears on a later try is a normal boot. A concurrent build waits without a limit
   and logs nothing until the startup probe stops the pod; the next boot waits until
   Postgres has ended the stopped boot's session (its dead-client checks,
   [Postgres](./postgres.md#connection-budget)), then drops the invalid index it left
   and builds it again. The old pods keep serving meanwhile.

   Deploy the new image. The first container to boot applies the migrations; the others
   wait for it and then find nothing pending.

4. Wait for `/v1/health` to report `status: ok` and an empty `schema.pending` before routing
   traffic to it. The [zero-downtime pair](./deployment.md#zero-downtime-pair) does steps 2
   to 4 for you except the by-hand actions in steps 2 and 3 that apply to your deployment,
   which you do before `./redeploy.sh`. Its preflight runs only the strict dry run, and it
   swaps only after the new colour is ready.

   Across a [memory writer fence cutover](#memory-writer-fence-cutover) the old colour may
   not serve while the new one starts, so nothing serves until the new colour is ready.
   Build the target first, while the old colour serves, from the target's clean checkout,
   for the colour `./redeploy.sh --status` does not mark serving (blue on port 7781, green
   on 7782):

   ```bash
   LOOM_COLOUR=<idle> LOOM_COLOUR_PORT=<idle port> LOOM_BUILD_COMMIT=<full sha> \
     docker compose -p loom-<idle> --env-file .env -f dev/docker-compose.colour.yml build
   ```

   Then, as the cutover's steps 1 and 2, stop `loom-proxy` and both colours' web and workers
   containers (`docker stop -t 75`), finish its steps 3 and 4, and run
   `./redeploy.sh --target-commit <full sha>` as its step 5. Its build reuses the image just
   built, so the pause lasts the cutover's steps and the new colour's boot. With `:7777`
   free its preflight passes the port check, and it starts only the new colour, waits for it
   to be ready, then starts the proxy and points it at that colour, which resumes ingress.
   Resume scheduled jobs and maintenance commands once it exits 0. If it exits non-zero,
   keep the old colour stopped and do not run `--rollback`, which starts it; stop
   `loom-proxy` if it is running, fix the cause and run it again.

5. Run the release's backfills, if any ([maintenance](./maintenance.md#backfills-and-repairs)).
   Where `LOOM_CH_USER` cannot manage access entities, also run
   `loom ch-setup --apply-analyst-sql` in the environment of a server running the new
   build, with `LOOM_CH_USER` and `LOOM_CH_PASSWORD` set to a user with access
   management, so the new build's entities and its `insights.query` caps are written:
   that server never writes the analyst user, and the probe does not flag an older
   stored version, so an upgrade can need it with no finding
   ([provisioning](../architecture/assistant.md#provisioning)).
6. Update client plugins when the release mentions a plugin change: hooks run on the
   client machine and change only through the client's plugin manager
   (`claude plugin update clickhouse-loom@loom` for Claude Code; an install listed as `loom@loom`
   gets no updates and is replaced as [the Claude Code page](../features/integrations/claude-code.md)
   says), never through a server deploy.
7. Once the last old replica has stopped, re-verify the erasures completed during the
   rollout: `loom erasure-re-verify --completed-since <when step 3 began> --resume`. An
   old replica's saga does not know the tables the new build added
   ([rolling upgrades](../architecture/rolling-upgrades.md), rule 14). The command
   deletes five things in each erasure's scope: orphan row links (rows of
   `entity_triple_rows`, `entity_edge_rows` and `entity_type_rows` whose memory has no
   live row and no row written since the erasure's census), read receipts that landed
   after that census ([read receipts](../architecture/read-receipts.md#erasure)), the
   rows of the history of shared copies stamped before that census
   ([rolling upgrades](../architecture/rolling-upgrades.md), rule 158), the parse
   records and anchors of documents written before it, which an old replica's erasure
   left (rule 247), and the lineage edges of mined decisions written before it, which it
   deletes or stamps (rule 296). Without `--resume` it counts them and exits 1 if any are
   left. Data
   written after the erasure stays. A run that stops on a store error has not checked
   the erasures after it ([maintenance](./maintenance.md#erasure)).
8. Turn on a feature the previous build cannot honour only once every replica runs
   the new build: `memory_extract_agent_learnings`, since the previous build does not
   erase `loom.learnings_supporters`
   ([rolling upgrades](../architecture/rolling-upgrades.md), rule 23);
   `LOOM_DOCUMENT_OBJECT_STORE=s3`, since the previous build reads a bucket row's empty
   `data` and answers its download `410 BLOB_GONE` (rule 9); and
   `LOOM_PG_PAYLOAD_CLEAR_ENABLED`, no sooner than one clearing horizon after the new
   build serves alone, since the previous build does not stamp a late delivery (rule 43);
   and `LOOM_CODE_COMPILER_SHARE_MIRROR_PACKS`, since the previous build's git jobs
   could write the mirror's packs through a tier checkout (rule 64). Save a local
   embedder in Admin › Models only then as well, when the previous build cannot read
   one: a process of that build refuses to start on one, and one already running stops
   applying model changes (rule 177).
9. A deployment with `LOOM_CODE_ASK_MEMORY_NAMESPACE` set, now or at any time before,
   that moves from a build whose cached `code.ask` answers do not name the memory they
   quoted (one before `086_code_answer_memory_scope.sql`) to one that does, a roll
   forward after a rollback included: once the newer build serves alone, with no
   provider rebuild running, clear the answer cache with
   `TRUNCATE TABLE <LOOM_CH_DATABASE>.code_answers` (`loom.code_answers` by default). The
   old build's answers and tombstones name no memory, and an erasure or redact it ran
   during the rollout did not know the table
   ([rolling upgrades](../architecture/rolling-upgrades.md), rule 36), so no saga can find
   what they hold. A rebuild publishes its copy of the table over it, so one running
   across the truncate brings the rows back. A truncate drops the parts at once, on every
   replica of a replicated table, with no mutation to wait for, and the loom user holds
   the grant. Each cleared question costs one synthesis on its next ask.
10. Moving to a build whose user erasure reaches what a consolidated summary of the
    user's memories fed, a roll forward after a rollback included: once the newer build
    serves alone, request again each user erasure without `purge` requested before then
    (the `user_id` rows of `loom.erasure_requests`, kept 90 days), including one the newer
    build finished: an older build's saga left the summary's history, chunks, vectors,
    graph rows and shared copies ([rolling upgrades](../architecture/rolling-upgrades.md),
    rule 37).
    The new saga also erases what the user wrote since: request it for a user with no
    live memory row, or only where that is wanted. A user purge an older build completed
    left the same rows, and no later user erasure finds them: the user's keys are gone.
    One it ran past `shared.tombstone` also left the search rows of shared copies of the
    user's own memories, whichever build finished it. A shared copy an older build
    promoted with `agent="*"` names `*` for its source agent, and no erasure of the
    user it copied may find it. List them, and review each, with `memory.demote` for one
    that holds an erased user's text:

    ```sql
    SELECT org, namespace, memory_key FROM loom.shared FINAL
    WHERE tombstoned_at IS NULL AND arrayExists(x -> splitByChar('/', x)[3] = '*', promoted_from)
    ```

11. A deployment of the Postgres authority that moves to a build keeping knowledge
    document heads in Postgres (`002_knowledge_documents.sql`), a roll forward after a
    rollback included: once the newer build serves alone, run again every erasure that
    completed while a replica of an older build served since the newer build first
    served. An older build's erasure removes no head or delivery: an erased document's
    text stays in `loom.knowledge_heads` until the erasure runs again, and a delivery it
    left is published again by the delivery worker
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 38). Do it before
    retrying a parked delivery.
12. A deployment of the Postgres authority that moves to a build keeping knowledge
    ingestion jobs (`005_knowledge_jobs.sql`) or the dataset catalog
    (`007_knowledge_datasets.sql`) in Postgres, a roll forward after a rollback
    included: once the newer build serves alone, run again every erasure that completed
    while a replica of an older build served since the newer build first served. An
    older build's erasure removes no job from `loom.knowledge_jobs` and no catalog row
    from `loom.knowledge_datasets`: the newer build's worker projects such a job back
    into `loom.knowledge_ingestions` and runs it, and the catalog rows stay until the
    erasure runs again ([rolling upgrades](../architecture/rolling-upgrades.md), rules
    40 and 42). Step 11's runs cover the heads, the jobs and the catalog rows alike; one
    run per erasure is enough. Ask again, too, each `knowledge.delete` and
    `knowledge.bulk_delete` an older build answered in that window: it removed the
    sources' datasets from `loom.datasets` alone.
13. Moving to a build that keeps document sources on any namespace, a roll forward
    after a rollback included: once the newer build serves alone, retire the sources an
    older build's `namespace.delete`, `collection.delete` or namespace erasure left
    active ([rolling upgrades](../architecture/rolling-upgrades.md), rule 44). The
    sources on a deleted namespace:

    ```sql
    SELECT s.org, s.namespace, s.name
    FROM (SELECT org, namespace, name FROM loom.knowledge_sources FINAL WHERE active) AS s
    INNER JOIN (SELECT org, namespace FROM loom.namespaces FINAL WHERE NOT active) AS n
        ON s.org = n.org AND s.namespace = n.namespace
    ```

    and the sources registered before a namespace erasure completed that it did not
    retire (one an older build ran, or one an older build added while a newer build's
    erasure ran):

    ```sql
    SELECT s.org, s.namespace, s.name, e.id
    FROM (
        SELECT org, namespace, name, active, created_at, updated_at
        FROM loom.knowledge_sources FINAL
    ) AS s
    INNER JOIN (
        SELECT id, org, completed_at,
               arrayJoin(if(scope_type = 'namespace', [scope_value],
                            if(JSONType(scope_value) = 'Array',
                               JSONExtract(scope_value, 'Array(String)'),
                               JSONExtract(scope_value, 'namespaces', 'Array(String)')))) AS namespace
        FROM loom.erasure_requests FINAL
        WHERE scope_type IN ('namespace', 'namespace_list') AND status = 'completed'
    ) AS e ON s.org = e.org AND s.namespace = e.namespace
    WHERE s.created_at <= e.completed_at AND (s.active OR s.updated_at > e.completed_at)
    ```

    For the first query, remove each listed source (`knowledge.source.remove`), or
    delete its namespace again with the newer build, which retires it. For the second,
    remove each listed source with `knowledge.source.remove` and
    `delete_documents=true`, which retires the documents it wrote back (it accepts a
    source already retired, by a later delete of its namespace for one), and delete with
    `memory.delete` the decision rows mined from them. A namespace erasure with the
    newer build does both, but it also erases everything written to the namespace since
    the first erasure; request it again only for a namespace nobody has written to
    since. A source registered after the erasure is not listed: the erasure never
    covered it. The second list is a worklist to act on once: a source removed as above
    stays listed, since its removal row is newer than the erasure.

    A namespace erasure an older build started and the newer build finished needs
    nothing here: its final census finds the documents and decisions its source wrote
    back and reopens their steps, so the saga completes only once they are gone.

14. Moving to a build whose namespace erasure reaches `loom.shared`, a roll forward after a
    rollback included: once the newer build serves alone, clear the promoted rows an older
    build's namespace erasure left ([rolling upgrades](../architecture/rolling-upgrades.md),
    rule 45). The query below lists each namespace that a `namespace` or `namespace_list`
    erasure in the ledger (kept 90 days) reached and that holds a promoted row, with the
    time the last one without a purge (`erased_at`) and with one (`purged_at`) ran its
    census. The statements below take rows promoted before that second, so a row promoted
    after the census stays, and so may one promoted earlier in the census's own second,
    which `promoted_at`'s whole seconds cannot tell apart; the newer build's step already
    took such a row in an erasure it ran.
    Only a `namespace_list` purges, and an older build's `namespace` row may hold the flag
    it was asked for.

    ```sql
    SELECT org, namespace,
           maxIf(counted_at, NOT purged) AS erased_at,
           maxIf(counted_at, purged) AS purged_at
    FROM (
        -- The census's time: a row promoted after it was never in the erasure's reach.
        SELECT org, ifNull(verified_at, completed_at) AS counted_at,
               scope_type = 'namespace_list' AND purge AS purged,
               arrayJoin(if(scope_type = 'namespace', [scope_value],
                            if(JSONType(scope_value) = 'Array',
                               JSONExtract(scope_value, 'Array(String)'),
                               JSONExtract(scope_value, 'namespaces', 'Array(String)')))) AS namespace
        FROM loom.erasure_requests FINAL
        WHERE scope_type IN ('namespace', 'namespace_list') AND status = 'completed'
    )
    -- Only a namespace that holds a promoted row has anything to clear.
    WHERE (org, namespace) IN (SELECT org, namespace FROM loom.shared)
    GROUP BY org, namespace
    ```

    For each, run what the newer build's step runs, over every version promoted before the
    erasure's census, a version a later promotion of the same key hides from `FINAL`
    included. Where `purged_at` is set, delete them:

    ```sql
    ALTER TABLE loom.shared DELETE
    WHERE org = '<org>' AND namespace = '<namespace>' AND promoted_at < '<purged_at>'
    SETTINGS mutations_sync = 2
    ```

    and where `erased_at` is set, tombstone the live ones left:

    ```sql
    ALTER TABLE loom.shared UPDATE tombstoned_at = toDateTime('<the time you run it>')
    WHERE org = '<org>' AND namespace = '<namespace>' AND tombstoned_at IS NULL
      AND promoted_at < '<erased_at>'
    SETTINGS mutations_sync = 2
    ```

    The setting waits for each statement on every replica. The time is written as a
    literal, as the step binds it, because a replicated table refuses a mutation that calls
    a non-deterministic function such as `now()`. A namespace erasure requested
    before the ledger's 90 days is not listed, and the promoted rows it left cannot be told
    apart from a live namespace's; they stay as the older build left them.

15. Moving to a build where every CLI command declaring an org (a code-index command, an
    import) checks its deployment: under either authority its ClickHouse user needs
    `SELECT` on `loom.storage_authority`, and the command refuses against a deployment that
    records another authority. Under the Postgres authority it also needs `LOOM_PG_DSN`
    and reads the cell state (with `LOOM_CELL` unset, on a session of its own). With
    `LOOM_CELL` set, a command that writes for no org but changes the cell's stores
    (`loom settings set`, `loom secrets reseal`, `loom code compact` and the rest) or
    revokes access checks its deployment the same way and reads the cell's `first` row on
    a session of its own. Grant the Postgres role it connects as:
    - with `LOOM_CELL` unset, `USAGE` on schema `loom`, `SELECT` on `loom.cell_first`,
      `loom.tenancy_mode` and `loom.authority`, `SELECT (updated_at)` on `loom.cell_self`
      and `SELECT (since)` on `loom.tenancy` (the column grants keep the fingerprints and
      the orgs out of its reach), and a `CONNECTION LIMIT` at least what one process can
      open ([connection budget](postgres.md#connection-budget)) times the number of such
      commands that run at once, since each opens its own pool and sessions for its writes
      (the state read retries a full limit briefly, then refuses);
    - with `LOOM_CELL` set, the same with `SELECT` on `loom.cell_self` and `loom.tenancy`
      in full, and, to record a new org while the first cell is `recording`, `INSERT` on
      `loom.tenancy` and `UPDATE (since)` on `loom.tenancy_mode`; revoke both with
      `LOOM_CELL_ROUTER_TOKEN` when the cell attaches. Its document bucket settings
      (`LOOM_DOCUMENT_S3_BUCKET`, `LOOM_DOCUMENT_S3_PREFIX`) equal the servers'.

    A write that a role holding only the column grants makes on a cell past `recording` is
    refused as a permission error (SQLSTATE 42501) rather than `LT001`.

16. Before a first cell's attach, every CLI and CI image runs a build with that state read,
    and every CLI that writes for an org has `LOOM_CELL` set. A CLI publishes no instance
    or cell heartbeat for attach to read, so attach cannot check either, and a CLI of an
    older build is not refused on an `enforced` cell
    ([cells](../architecture/cells.md#failure-modes)).

17. Moving to a build whose first-cell processes read their cell's state from the router on
    a timer: every router replica (`loom router serve`) runs this build before any cell's
    processes do. Each process of a prepared first cell asks the router's state route from
    its first cell-state read until it reads `serving`, and a router of an earlier build
    reads the directory on every such call: about one read per server process per
    `min(LOOM_INSTANCE_HEARTBEAT_SECONDS, LOOM_TENANCY_MODE_CACHE_S)`, so 1,600 reads a
    second for a thousand pods of eight workers at the defaults; a router of this build
    answers them from one read per replica per `LOOM_ROUTER_DIRECTORY_CACHE_S`
    ([cells](../architecture/cells.md#the-heartbeats-keys)).

18. Before a first cell's attach, once `LOOM_CELL` is set on every process and every CLI and
    CI configuration of the cell (step 16), rotate the ClickHouse credential they write
    with: a new user or password for the cell's servers and CLIs, the old one dropped. A
    CLI publishes no instance or cell heartbeat for attach to read, so attach cannot see a
    job still configured with `LOOM_CELL` unset; the rotation cuts off any the rollout
    missed before it can write an org's rows
    past attach's last scan. Name the new user with `--ch-allow-user`
    ([attaching a cell](./cell-attach.md)).

19. Moving to a build whose erasure reaches the usage labels' principal and run
    (`120_usage_label_provenance.sql`), a roll forward after a rollback included: once the
    newer build serves alone, run again each erasure that completed while a replica of an
    older build served since the newer build first served. An older build's saga does not
    know the label columns and its census does not count them, so it verifies clean while a
    user erasure leaves the user's principal and run on the labels the newer build stamped
    in `loom.memory_usage_events`, and a namespace erasure leaves the namespace's events
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 72). As in step 10, a
    user erasure requested again also erases what the user wrote since. This counts the
    labels one user's principal is still on, for each spelling the erasure covers, where
    `<person>`, `<end user>` and `<service account>` are `human:<spelling>`,
    `human:user:<spelling>` and `process:<spelling>` (a service-account token under the
    user's spelling, such as a trusted caller acting for the user or a
    `loom mint-token --subject <spelling>` token), case-folded as a label stamps them
    (`python3 -c 'print("human:<spelling>".casefold())'`). ClickHouse's `lowerUTF8` is not
    case folding: it keeps `ß`, and lowers a capital sigma at a word's end to `ς`.

    ```sql
    SELECT count() FROM loom.memory_usage_events
    WHERE org = '<org>' AND actor IN ('<person>', '<end user>', '<service account>')
    ```

20. Moving to a build whose SCIM user delete erases the user's worker sources: once the
    newer build serves every replica, send again each delete an older replica answered
    409 ([rolling upgrades](../architecture/rolling-upgrades.md), rule 73). The older
    build answers it for a user who owns worker sources and finishes none of the user's
    source erasure, and the 409 is not retryable, so a provider does not send it again.
    Send `DELETE /scim/v2/Users/<id>` again with the SCIM token for every delete the
    older build answered 409. The query below lists the deleted users whose recorded
    subject itself owns a worker source; an owner a verified alias ties to a deleted
    user is found only from those refused deletes. A delete sent again for a deleted user
    finishes the erasure and answers 404.

    ```sql
    SELECT DISTINCT u.id FROM loom.scim_users AS u FINAL ARRAY JOIN u.subjects AS subject
    WHERE u.deleted = 1 AND subject IN (
        SELECT owner_subject FROM loom.knowledge_sources
        WHERE source_kind = 'mcp' OR kind = 'mcp' OR credential_mode = 'worker')
    ```

21. Moving to a build whose first cell lets the router place created orgs on later cells:
    every `loom router serve` replica runs it before any first cell's processes do. A first
    cell of that build sends `any_cell` on every create, which a router of the build before
    answers 400, so out of order every `org.create` and every verified self-service sign-up
    on that first cell answers 400 until the last router replica runs it, and nothing is
    written. Every later cell runs it before the first cell too: a later cell of the build
    before refuses `org.update(remove_org_admin)` as not the first cell, while the first
    cell of this build answers 409 and names the org's own cell, so out of order no cell
    revokes an org admin of a created org placed on that later cell until it runs this
    build. A first cell of the build before sends no `any_cell`, and the router keeps its
    creates on the first cell. The next release treats every create as `any_cell` and
    ignores the key, and requires every first cell on this build first; the release after it
    drops the key ([where new orgs go](../architecture/cells.md#where-new-orgs-go)).
22. A deployment of the Postgres authority that moves to a build writing the `unmarked`
    hint rows of `loom.memory_refusals` (`031_memory_refusals_unmarked.sql`) upgrades
    from v1.4.2 or later, and never rolls back to v1.4.1 or older afterwards. Those
    builds store a deleted text longer than eight tokens without its `anchored` mark,
    and the migration that gives each such row its hint runs once, before the newer
    build serves: a row an older build stores after it has no hint
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 185). From v1.4.1 or
    older, upgrade to v1.4.2 first, except by [the full stop](#the-full-stop-from-14).
23. Moving to a build whose every erasure deletes its scope's rows: once the newer build
    serves alone, a roll forward after a rollback included, run
    `loom erasure-re-verify --purge` and then `loom erasure-re-verify --purge --resume`
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 249). An older build
    tombstoned the rows of an erasure that did not ask for `purge`, and of every
    single-namespace erasure, so the rows' content stayed in the tables. The run counts
    the rows each such saga stamped and deletes them, and nothing written since
    ([maintenance](./maintenance.md#erasure)).
24. Moving to a build with the document anchor worker (`code_doc_anchors` and
    `code_doc_anchors_reconcile`, on by default with `LOOM_CODE_DOC_ANCHORS_ENABLED`;
    migration `222_document_marks.sql`): once it serves, its reconcile parses again every
    document that has no parse record or an older one, one page of each org at a time,
    and raises no mark while doing so. Plan on about 2 hours at 500,000 documents and 35
    hours at 10 million; a large org's anchor baselines finish some hours after. Each
    org's first cycle pages on its own, its trunks' namespaces first, so a large org's
    backfill holds no other org back.
    The `document_anchors_behind` health problem and the
    `loom.knowledge.anchor_repos_behind`, `anchor_repos_failing` and
    `anchor_mark_lag_p95_seconds` gauges start with it. The previous build has no erasure
    step for the three mark tables: step 7's re-verify deletes their rows in each
    erasure's scope with the parse records and anchors
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 253).
25. Moving to a build with the content checks (`near_duplicate_sections`,
    `document_over_budget`, `section_over_budget`; migration
    `232_document_check_columns.sql`): its reconcile parses every document again to store
    its sizes, as in step 24, and until then the budget findings count it as not checked.
    Under the Postgres memory authority, a write the previous build commits during the
    rollout drops a document's `check: false`: once every process runs the new build, set
    it again with `knowledge.update_metadata` on the documents that need it
    ([rolling upgrades](../architecture/rolling-upgrades.md), rule 279).

While a migration applies, the old build keeps serving: every migration is additive.
The rules that let the two builds serve side by side are in
[rolling upgrades](../architecture/rolling-upgrades.md).

## The full stop from 1.4

Upgrading from 1.4 to the first release after it stops every process of the old build before
any process of the new one starts, under the ClickHouse authority and the Postgres authority
alike. A patch carries no migration, so every 1.4 build, v1.4.0 to v1.4.2, ends at migration
119, the `schema_version` its processes write into `loom.instances`, and the release after
the line starts at 120. The new build's first boot applies the migrations, as on any
upgrade. The rolling-upgrade
[rules](../architecture/rolling-upgrades.md#the-first-release-after-14-needs-a-full-stop)
spread some changes over several releases, and that release ships them whole, so a 1.4
process serving beside it would read tables the new build no longer writes. Nothing serves
from the stop until the first new process is ready. Later releases roll again.

The full stop starts from any 1.4 build. Step 22 of the upgrade procedure, which asks a
deployment of the Postgres authority to start from v1.4.2, does not apply to it: that step
guards against rows a v1.4.1 or older process stores after its migration, none runs then,
and the rollback below returns to a backup taken before it. From a release before 1.4,
upgrade to v1.4.2 first with the [upgrade procedure](#upgrade-procedure), which runs the
[memory writer fence cutover](#memory-writer-fence-cutover) these steps leave out.

1. While the old build serves, run steps 1 and 2 of the
   [upgrade procedure](#upgrade-procedure).
2. Pause the scheduled jobs and maintenance commands that run `loom` (cron jobs, CI,
   scripts), and keep the old image from starting again.
3. Stop every process of the old build, each with its grace period so it drains:
   - **Helm**, with release `loom` in namespace `loom`: scale the web Deployment to zero,
     and with `workers.enabled` the workers Deployment too (a 1.4 chart runs the workers as
     a Deployment). With the analytics export on, suspend it and delete its Jobs: a running
     export reads the tables the new build migrates, for up to three hours, and step 6
     exports again the days the stop skips. With `autoscaling.enabled` the HPA leaves a
     Deployment at zero alone, and the upgrade sets it back to `minReplicas`.

     ```bash
     kubectl -n loom scale deploy/loom --replicas=0
     # With workers.enabled:
     kubectl -n loom scale deploy/loom-workers --replicas=0
     # With analyticsExport.enabled:
     kubectl -n loom patch cronjob loom-analytics-export -p '{"spec":{"suspend":true}}'
     kubectl -n loom delete job -l app.kubernetes.io/instance=loom,app.kubernetes.io/component=analytics-export

     # Then:
     kubectl -n loom get pods -l 'app.kubernetes.io/instance=loom,app.kubernetes.io/component in (web,workers,analytics-export)'
     ```

     The last command lists no pod once every one has exited, within
     `terminationGracePeriodSeconds` (95 s by default).

   - **The installer**:

     ```bash
     docker compose --project-directory "${LOOM_INSTALL_DIR:-$HOME/.loom}" stop loom
     ```

     With `compose.yaml` from a checkout, `docker compose stop loom` there.

   - **The zero-downtime pair**: build the target for the idle colour while the old one
     serves, as step 4 does across a
     [memory writer fence cutover](#memory-writer-fence-cutover), then stop `loom-proxy` and
     both colours' web and workers containers (`docker stop -t 75`).
   - **A router**: stop its `loom router serve` replicas with the cells.
   - Any other Loom process on the same ClickHouse, such as a server run from a checkout.
4. Confirm that nothing of the old build runs. Every server and workers process beats into
   `loom.instances` every `LOOM_INSTANCE_HEARTBEAT_SECONDS` (10 s by default) and marks its
   row stopped as it exits; a row not renewed for three beats is not live. Three beats after
   the last stop this answers no row. Its interval is three default beats: with another
   `LOOM_INSTANCE_HEARTBEAT_SECONDS`, write three times that value there.

   ```sql
   SELECT host, label, build_commit, schema_version
   FROM loom.instances
   WHERE stopped = 0 AND heartbeat_at > now64(3) - INTERVAL 30 SECOND
   ```

   Under the Postgres authority, every Loom process names its sessions
   `loom-participant/<id>`, a `loom` command's included, and a build without those names
   uses `loom`. This answers no row once they are all gone:

   ```sql
   SELECT pid, usename, application_name
   FROM pg_stat_activity
   WHERE datname = current_database()
     AND (application_name LIKE 'loom-participant/%' OR application_name = 'loom')
   ```

   A router's sessions on the directory's database (`LOOM_ROUTER_PG_DSN`) are named
   `loom-router`: run the same check there for that name.

5. Take a backup of ClickHouse, of Postgres under the Postgres authority, and of a router's
   directory database (`LOOM_ROUTER_PG_DSN`)
   ([backup and recovery](./backup-and-recovery.md)). A rollback restores them.
6. Start the new build. Under the Postgres authority, first run the lock check of step 3 of
   the upgrade procedure until it lists no holder, then the new build's `loom migrate`: it
   also copies the document sources' sync states into Postgres, which a boot would do under
   the startup probe's budget, and no sync state is read before that copy ends
   ([rolling upgrades](../architecture/rolling-upgrades.md#the-rules), rule 322, gives the
   query that sizes it). A router runs `loom router migrate` and
   starts on the new build before the cells ([the org registry](#the-org-registry)). Then,
   before any process of a cell with `LOOM_JWT_END_USER_ISSUERS_JSON` set starts, stage the
   new build's fingerprint of its unchanged configuration, which no longer lists its
   end-user issuers: run the new build's `loom cell update --cell <cell> --config <file>`
   with the cell's settings and a file of `version: 1` alone
   ([rolling upgrades](../architecture/rolling-upgrades.md#the-rules), rule 254). Without it
   the cell's processes stay unready, their reason naming that command. A platform end-user
   issuer's token for an org placed nowhere now goes to the first cell, which places the org
   on itself, where a later cell that alone listed the issuer placed it before: set every
   platform end-user issuer on the first cell too, with the value the other cells have,
   before its processes start, or such an org's first sign-in answers 401. If the first boot
   fails or stalls, never start the old build to take the new one out, as step 3 of the
   upgrade procedure does on a rolling upgrade: the old build would serve on a partly
   migrated schema. Stop the new build as rollback step 2 does, then start it again once the
   cause is fixed, or roll back (below).
   - **Helm**: `helm upgrade` with the new `image.tag`, `--wait` and a `--timeout` above the
     startup budget (15 minutes) plus `minReadySeconds` (the grace period, with
     `postgres.connectionBudget` set), and never with `--atomic` or a deploy tool's
     automatic rollback: like a `helm rollback`, they start old pods on that schema. The
     upgrade scales the web Deployment back and replaces the workers Deployment with a
     StatefulSet whose pods each get a claim: first set what
     [the chart's workers StatefulSet](#the-charts-workers-statefulset) asks for. Then
     resume the analytics export:
     `kubectl -n loom patch cronjob loom-analytics-export -p '{"spec":{"suspend":false}}'`.
     Export again, with `--day`, each day whose run step 3 deleted or whose scheduled time
     passed more than an hour before this resume: the CronJob skips a run that misses its
     start window (`startingDeadlineSeconds`) and does not run it later
     ([analytics export](./analytics-export.md#on-kubernetes)).
   - **The installer**: run the new release's installer. With `compose.yaml`,
     `docker compose up -d` with the new `LOOM_VERSION`.
   - **The zero-downtime pair**: `./redeploy.sh --target-commit <full sha>`. With `:7777`
     free it starts only the new colour, then the proxy pointed at it. Run
     `./redeploy.sh --rollback` only after the restore of a rollback (below): it starts the
     old colour.
7. Wait for `/v1/health` to report `status: ok` and an empty `schema.pending`, resume what
   step 2 paused, and run the steps after step 4 of the upgrade procedure that apply. A step
   that waits for the newer build to serve alone runs now. On each cell step 6 staged, run
   `loom cell update --cell <cell> --finish --wait 600`
   ([finish or revert](./cell-update.md#finish-or-revert)).

A rollback returns the stores to step 5's backups. Every write the new build accepted is
lost, and every removal it made comes back: a `memory.delete` or `memory.clear`, a
`blacklist.add`, an erasure, a `grants.revoke`, a token revocation, a subject cutoff (a bot
disable or replace, an SSO adopt, an admin revoke, an org admin removal), a SCIM
deactivation, a signing key's retirement, and the connections and crawl sources owners
removed. 1.4 has no org suspension, so an org the new build suspended serves again. Starting
the old build on the new build's schema is not a rollback for this upgrade: the release's
migrations change tables 1.4 reads, and the rules that let an older build serve on a newer
schema do not hold across it. To roll back:

1. While the new build still serves, record the removals made since step 5 of the full stop,
   to issue them again, as
   [step 1 of restoring Lite](./backup-and-recovery.md#restoring-lite) does.
2. Pause the jobs and keep the new image from starting, as step 2 of the full stop does,
   then stop every process of the new build as its step 3 does, except on Helm and the pair:
   - **Helm**: the new chart runs the workers as a StatefulSet. Scale the web Deployment to
     zero, delete the StatefulSet without its pods and claims, then its pods, and stop the
     analytics export as step 3 of the full stop does. Orphaning keeps the claims, so the
     new build's next start finds its mirrors; a scale-down would delete them
     ([the workers' claims](./kubernetes.md#the-workers-claims)). Rollback step 4 keeps them
     or frees their disks.

     ```bash
     kubectl -n loom scale deploy/loom --replicas=0
     # With workers.enabled:
     kubectl -n loom delete statefulset loom-workers --cascade=orphan
     kubectl -n loom delete pod -l app.kubernetes.io/instance=loom,app.kubernetes.io/component=workers

     # Then:
     kubectl -n loom get pods -l 'app.kubernetes.io/instance=loom,app.kubernetes.io/component in (web,workers,analytics-export)'
     ```

     The last command lists no pod once every one has exited, within
     `terminationGracePeriodSeconds` (95 s by default); start rollback step 3 only then.

   - **The zero-downtime pair**: stop only the new colour's web and workers containers
     (`docker stop -t 75 loom-<new colour> loom-<new colour>-workers`) and leave
     `loom-proxy` running: `./redeploy.sh --rollback` reloads it.
3. With every process stopped, as the checks of step 4 of the full stop confirm, and with
   sign-in on, record with the new build the token revocations, the signing keys and the
   bots: `loom revoke-token --list --json`, `loom signing-key list` and `loom bot list`
   ([after a restore](./backup-and-recovery.md#connected-account-authority-after-a-restore)),
   and keep the output until the server below has issued them again. Restore the backups of
   step 5 of the full stop. Run every command after that with the old build:
   - For cells behind a router, start the 1.4 router on its restored directory before any
     cell. For each cell, close it if it is open (`loom cell limit --cell <cell> --closed`)
     and run `loom cell restore --cell <cell>` with the router operator credential, as
     [step 3 of restoring one store](./backup-and-recovery.md#restoring-one-store) does: it
     checks the cell's stores against the directory and copies its placements back.
   - End the connected-account authority the backups bring back:
     `python dev/restore_connected_accounts.py`, then the same with `--apply`, under either
     authority, since `loom reconcile`, which runs it after a restore of one store, refuses
     `--restored both`.
   - Start the server with its workers off (`LOOM_BACKGROUND_WORKERS=off`) on an address no
     client uses, issue again what rollback steps 1 and 3 recorded, as
     [after a restore](./backup-and-recovery.md#connected-account-authority-after-a-restore)
     says, and stop it. 1.4 has no org admin removal: send an `org_admin` row as a `scim`
     row is sent, by `POST /v1/admin/revoke_subject` with `issued_before` set to now.

   Each path runs those commands so:
   - **Helm**: each in a Job made from the web pod's spec, as
     [restoring one store](./backup-and-recovery.md#restoring-one-store) runs the reconcile:
     the record while the release is on the new build, the rest after a `helm upgrade` to
     the old release's chart, `image.tag` and values, with the restored services' hosts if
     the restore made new ones, and with
     `--set replicaCount=0 --set workers.replicaCount=0 --set autoscaling.enabled=false`, so
     no pod starts. `loom cell limit` and `loom cell restore` also need
     `LOOM_ROUTER_OPERATOR_TOKEN`, as there: pass its Secret and key after the command. With
     no command, the Job runs the server, which the Service does not select:

     ```bash
     # job NAME [COMMAND [SECRET KEY]]: the web pod's spec with its workers off, plus
     # LOOM_ROUTER_OPERATOR_TOKEN from KEY of SECRET if given; no COMMAND runs the server.
     job() {
       kubectl -n loom get deploy/loom -o json | jq --arg name "$1" --arg cmd "${2-}" \
           --arg secret "${3-}" --arg key "${4-}" '
         {apiVersion: "batch/v1", kind: "Job", metadata: {name: $name}, spec: {
           backoffLimit: 0, template: {metadata: {labels: (.spec.selector.matchLabels
             | .["app.kubernetes.io/component"] = "reconcile")},
           spec: (.spec.template.spec | .restartPolicy = "Never" | .containers |= [.[0]
             | del(.livenessProbe, .readinessProbe, .startupProbe)
             | .env = ([(.env // [])[] | select(.name != "LOOM_BACKGROUND_WORKERS")]
                 + [{name: "LOOM_BACKGROUND_WORKERS", value: "off"}])
             | if $secret == "" then . else .env += [{name: "LOOM_ROUTER_OPERATOR_TOKEN",
                 valueFrom: {secretKeyRef: {name: $secret, key: $key}}}] end
             | if $cmd == "" then . else .command = ["sh", "-c", $cmd] end])}}}' \
         | kubectl -n loom apply -f -
     }
     job loom-rollback-record 'loom revoke-token --list --json && loom signing-key list && loom bot list'
     kubectl -n loom logs -f --pod-running-timeout=10m job/loom-rollback-record
     kubectl -n loom wait --for=condition=complete --timeout=10s job/loom-rollback-record
     kubectl -n loom logs job/loom-rollback-record > rollback-record.txt
     # After the restore and the helm upgrade to the old release, for each cell:
     job loom-cell-restore 'loom cell restore --cell <cell>' <operator-secret> <key>
     kubectl -n loom logs -f --pod-running-timeout=10m job/loom-cell-restore
     # Then:
     job loom-rollback-cleanup 'python dev/restore_connected_accounts.py'
     kubectl -n loom logs -f --pod-running-timeout=10m job/loom-rollback-cleanup
     job loom-rollback-serve
     kubectl -n loom port-forward job/loom-rollback-serve 7799:7777
     ```

     Follow each Job and delete it once it is done, as the reconcile Job's notes there say,
     before a second run under its name, such as the cleanup's with `--apply`. Deleting the
     record's Job deletes its log: save it to `rollback-record.txt` first, once the `wait`
     shows the Job complete. The server answers on `localhost:7799` until it is deleted
     (`kubectl -n loom delete job loom-rollback-serve`).

   - **The installer**: the record runs in the new image, before the old installer, and
     exits non-zero if one listing fails:

     ```bash
     dir=${LOOM_INSTALL_DIR:-$HOME/.loom}
     docker compose --project-directory "$dir" run --rm --no-deps -T loom \
       sh -c 'loom revoke-token --list --json && loom signing-key list && loom bot list' \
       > rollback-record.txt
     ```

     After the restore, follow
     [downgrading an installer install](#downgrading-an-installer-install), with
     `LOOM_SKIP_START=1` in front of `sh`, so the old installer writes its stack files and
     starts nothing. The old image ships `dev/`: run the cleanup with
     `docker compose --project-directory "$dir" run --rm --no-deps loom python dev/restore_connected_accounts.py`.
     For the server, add `LOOM_BACKGROUND_WORKERS=off` and a `LOOM_PORT` no client uses to
     `.env`, in place of any `LOOM_PORT` line there, and run
     `docker compose --project-directory "$dir" up -d`. With `compose.yaml` from a checkout,
     run the same in the old release's checkout, with its `LOOM_VERSION` in `.env`.

   - **The zero-downtime pair**: in the checkout, run the record in the new colour's image,
     saved to `rollback-record.txt` as on the installer, and the cleanup in the old
     colour's, as `redeploy.sh` starts a colour:

     ```bash
     LOOM_COLOUR=<colour> LOOM_COLOUR_PORT=<its port> docker compose -p loom-<colour> \
       --env-file .env -f dev/docker-compose.colour.yml run --rm --no-deps -T loom <command>
     ```

     For the server, `docker start loom-<old colour>`: that web container runs with its
     workers off, on a loopback port the proxy does not point at.

4. Start the old build. On Helm, run the `helm upgrade` of rollback step 3 again without its
   three `--set` overrides, then resume the analytics export and export again the days it
   skipped, as step 6 of the full stop does. The old chart's workers keep their cache on pod
   storage, so the claims that rollback step 2 kept stay unused until a later upgrade's
   StatefulSet adopts them. To free their disks (`workers.claim.size` each), delete them:
   `kubectl -n loom delete pvc -l app.kubernetes.io/instance=loom,app.kubernetes.io/component=workers`.
   That frees the disks only on a StorageClass with `reclaimPolicy: Delete`. With `Retain`,
   the released volumes keep the mirrors and the transfer scratch, which nothing sweeps,
   until they and their disks are deleted too
   ([the workers' claims](./kubernetes.md#the-workers-claims)). On the installer, put back
   the `.env` lines rollback step 3 changed and run
   `docker compose --project-directory "$dir" up -d`. On the pair,
   `./redeploy.sh --rollback` starts the stopped old colour. Once it serves, reopen each
   cell that rollback step 3 closed (`loom cell limit --cell <cell> --open`, on Helm in a
   `job` with the operator Secret), and resume what rollback step 2 paused, on the old
   image.

## Proposals stored as active rows

A build that holds every [proposal](../features/memory/writing.md#proposals) for review
stores each `memory.set(proposed=true)` as `proposed`, whatever its type or sensitivity. A
build without that hold stores such a write as an ordinary active row when its type is
`episodic` or `profile`, or when its value is labelled `high`: `status = 'active'`,
`requires_review = 0`, served with no review. An upgrade rewrites no stored row, so those
rows stay served. This procedure lists them in one namespace after an upgrade.

No store holds the `proposed` argument as a column. A request event keeps a digest of the
whole argument object (`args['_sha256']`, `server/observability/event_args.py`), which
proves the argument only for a write whose arguments can be rebuilt exactly. So the
statements list candidates: the served rows of those kinds that a write of such a build
created. They read keys, ids, types, labels and writers, never a value, and write nothing.
They are an operator's read on the database, outside Loom's API and its tenant check: bind
`org` and `ns` every time.

### Which builds hold every proposal

One write tells the builds apart. In a namespace made for the check:

```bash
loom call memory.set memory_key=review-probe memory_type=episodic value=probe proposed:=true --namespace <scratch>
loom call memory.delete memory_key=review-probe --namespace <scratch>
```

The write answers `"status": "proposed"` on a build that holds every proposal for review
and `"status": ""` on one that does not. `/v1/health` reports the serving build's
`build_commit`, and every request event records it.

### The oldest event and the builds

The first statement answers one row for each build commit the namespace's events name.
The first row's `first_event` is the oldest event the namespace still holds:

```sql
SELECT build_commit,
       min(ts) AS first_event,
       max(ts) AS last_event,
       count() AS events
FROM loom.agent_events
WHERE org = {org:String} AND namespace = {ns:String}
GROUP BY build_commit
ORDER BY first_event
```

Take two values from it for the next statement:

- `fixed_builds`: the commits that pass the check above. Every other recorded commit
  counts as a build that does not hold every proposal, and an empty list counts every
  recorded commit so.
- `fixed_since`: for events whose build was not recorded (`build_commit = ''`), the time
  from which only builds that pass the check served writes, in UTC. Bind any time when no
  such row is listed.

The statements answer `first_event`, `last_event`, `created_at` and `updated_at` in the
ClickHouse server's time zone. Run each with `--session_timezone=UTC` on the command line
to read them in UTC, the zone the time parameters are bound in.

### Candidates the events name

A write's event names the row it wrote in `args['out_memory_id']`. `memory.pin` is read
beside `memory.set` because it shares the write path and takes `proposed` too:

```sql
SELECT agent, user_id, session_id, memory_key,
       toString(memory_id) AS memory_id,
       memory_type, sensitivity, actor, created_at, updated_at
FROM loom.memory FINAL
WHERE org = {org:String} AND namespace = {ns:String}
  AND tombstoned_at IS NULL
  AND status IN ('active', 'conflicted')
  AND requires_review = 0
  AND (memory_type IN ('episodic', 'profile') OR sensitivity = 'high')
  AND ({any_writer:UInt8} = 1 OR actor IN (
        SELECT actor FROM loom.memory_versions
        WHERE org = {org:String} AND namespace = {ns:String}
          AND status = 'proposed' AND actor != ''))
  AND toString(memory_id) IN (
        SELECT args['out_memory_id'] FROM loom.agent_events
        WHERE org = {org:String} AND namespace = {ns:String}
          AND operation IN ('memory.set', 'memory.pin') AND success
          AND build_commit NOT IN {fixed_builds:Array(String)}
          AND (build_commit != '' OR ts < {fixed_since:DateTime64(3, 'UTC')}))
ORDER BY created_at, memory_key
```

`any_writer = 0` keeps the rows of writers that hold a proposed version in the namespace,
from any time: a writer that never proposes did not send `proposed`, and its plain writes
are left out. A writer whose every proposal was of the kinds above, and which stopped
writing before the upgrade, holds no proposed version; `any_writer = 1` lists every
writer and finds it. The writer compared is the one that wrote the row's newest version
(`memory.set` and `memory.pin` stamp their caller), so a row that a principal with no
proposed version has set or pinned since is also found only with `any_writer = 1`. Save
the statement to a file and bind its parameters on the command line:

```bash
clickhouse-client --session_timezone=UTC --param_org='<org>' --param_ns='<namespace>' \
  --param_fixed_builds="['<commit>']" --param_fixed_since='<YYYY-MM-DD hh:mm:ss>' \
  --param_any_writer=0 --queries-file stored-active.sql
```

### Candidates by time and writer

The statement above cannot see a period whose events are gone, nor a write that made no
request. Events are kept `LOOM_RETENTION_AGENT_EVENTS_DAYS` days, or the namespace's
`retention_days` when it sets one (with neither, for good), and an erasure scrubs them.
The server's own steps that propose make no request event:
the session contrast step writes as `process:session_contrast`. A mirror's events are
kept in `loom.agent_events_private` and name no key or id. For those, the third statement
replaces the event condition with the versions written in a period, `since` to `until` in
UTC:

```sql
SELECT agent, user_id, session_id, memory_key,
       toString(memory_id) AS memory_id,
       memory_type, sensitivity, actor, created_at, updated_at
FROM loom.memory FINAL
WHERE org = {org:String} AND namespace = {ns:String}
  AND tombstoned_at IS NULL
  AND status IN ('active', 'conflicted')
  AND requires_review = 0
  AND (memory_type IN ('episodic', 'profile') OR sensitivity = 'high')
  AND ({any_writer:UInt8} = 1 OR actor IN (
        SELECT actor FROM loom.memory_versions
        WHERE org = {org:String} AND namespace = {ns:String}
          AND status = 'proposed' AND actor != ''))
  AND memory_id IN (
        SELECT memory_id FROM loom.memory_versions
        WHERE org = {org:String} AND namespace = {ns:String}
          AND updated_at >= {since:DateTime('UTC')} AND updated_at < {until:DateTime('UTC')}
          AND status IN ('active', 'conflicted') AND requires_review = 0
          AND (memory_type IN ('episodic', 'profile') OR sensitivity = 'high'))
ORDER BY created_at, memory_key
```

It takes `--param_since` and `--param_until` in place of `--param_fixed_builds` and
`--param_fixed_since`. A row pinned or tagged after the period still matches by its
version written in the period; `any_writer = 0` then compares the writer of the newer
version.

### What the lists hold and prove

- Every row of the shape above that the events (second statement) or the period (third
  statement) cover is listed, and no proposal held for review is: a held proposal has
  `requires_review = 1`.
- A plain write of the same kind, by a listed writer, from a build that does not hold
  every proposal, is listed too. So is a row that a sensitivity sweep labelled `high`
  after it was written, and a row that was rejected, proposed again and accepted since;
  `memory.history` shows the acceptance.
- An empty list from the second statement proves nothing before the oldest event of the
  first statement. For that time the third statement is the read, and its list is wider.
- The second statement does not see a write that made no request event. Run the third
  over the whole time before `fixed_since` to include the server's own proposing steps.
- Under the Postgres memory authority the statements read ClickHouse's copy of the
  committed rows. Run them when `/v1/health?include=postgres` reports no parked delivery:
  a parked revision is missing from the copy ([Postgres](./postgres.md)).

### What to do with each row

Keep it when the fact is one the namespace would have accepted: it stays served and
nothing is written. Otherwise put it back under review, as
[independent proposal approval](../architecture/rolling-upgrades.md#independent-proposal-approval)
describes:

1. Read the complete value with `memory.get`, under the row's `agent`, `user_id`,
   `session_id` and `memory_key`. The read of a `high` row is
   [audited](../architecture/security.md#sensitivity).
2. Mark the row rejected with `memory.reject`, under the row's `agent`, `user_id` and
   `memory_key`. The reject covers the key's live rows in every session of that agent and
   user: read each of them first (step 1) and propose each again (step 3).
3. Write the complete value as a proposal with `memory.set(proposed=true)`, under the same
   identity and key. A key that another identity of the namespace holds as an accepted
   fact answers 409 `KEY_HOLDS_FACT`: write the proposal under a new key.

The proposal then waits for an administrator other than the one who proposed it. Do not
clear the review bit by hand, and do not treat a passing grade as approval. The statements
change no row: each of these steps is a person's call through an operation, with its
audit.

## Rollback

From the first release after 1.4 back to 1.4, roll back as
[the full stop](#the-full-stop-from-14) says: restore the backup taken during the stop.

Redeploy the previous image; with the pair, `./redeploy.sh --rollback`. Before rolling
back to a build without the document vector index, turn the index off and wait until
its table is empty: an erasure that build runs does not reach the index's rows. Set
`knowledge_vector_index_max_namespaces_per_org` to `0` (`loom settings set`, or
`LOOM_KNOWLEDGE_VECTOR_INDEX_MAX_NAMESPACES_PER_ORG=0` and a restart), then run
`SELECT count() FROM loom.chunk_vectors` until it answers 0; the index build drops each
index about 90 seconds after it reads the setting, and needs the `knowledge_vector_index`
worker running. The chosen methods stay stored, and each index is built again once the
newer build serves alone and the setting is raised
([rolling upgrades](../architecture/rolling-upgrades.md), rule 141). The memory vector
index takes the same step before a rollback to a build without it: set
`memory_vector_index_max_namespaces_per_org` to `0`, then run
`SELECT count() FROM loom.memory_vectors` until it answers 0, with the
`memory_vector_index` worker running (rule 173). Before rolling back to a build without
`LOOM_RETENTION_MEMORY_USAGE_EVENTS_DAYS` while it is above 0, set it to 0 on every
running process and wait until the table carries no TTL (rule 231):

```sql
SELECT position(engine_full, ' TTL ') > 0 AS has_ttl FROM system.tables
WHERE database = 'loom' AND name = 'memory_usage_events'
```

Then delete the rows the readers had left out, with `<days>` the value it had, and roll
back once the delete has finished:

```sql
DELETE FROM loom.memory_usage_events
WHERE credited_at < now() - INTERVAL (<days> - 1) DAY
```

Before rolling back to a build that
cannot read a local embedder saved in Admin › Models, reset the model settings to the
environment (Admin › Models, or `POST /v1/admin/models/reset`), once any model change in
progress has finished: a queued, validating, rebuilding or failed change refuses the
reset. A failed one is retried (Retry rebuild in Admin › Models, or
`POST /v1/admin/models/retry`) until it commits, or discarded when it never switched
stored vectors (Discard change, or `POST /v1/admin/models/discard`). The reset compares the saved model with
the environment each process started with, not an edited `.env` file. Where that
environment already names the saved local model and its width (the standalone stack's
`LOOM_EMBEDDING_MODEL=local`), the reset rebuilds nothing; otherwise it queues a rebuild
to the environment's embedder, and the rollback waits for it to finish. The reset drops
the keys saved with the configuration, so the environment's LLM keys apply. Until it
commits, a process of the previous build refuses to start (rule 177). Before rolling back to
a build that does not admit held writes, set `LOOM_PG_HELD_WRITES_PER_NAMESPACE` and
`LOOM_PG_HELD_WRITES_PER_ORG` to `0` (live settings: `loom settings set`, or the environment
and a restart), keep the `held_admission` worker running (`LOOM_PG_HELD_ADMISSION_ENABLED`),
and wait until its pass's outcome reports `held` and `held_inactive_orgs` 0
(`/v1/admin/workers.status`). A write that keeps waiting (its embedder still down, a setting
that defers it) does not drain on its own: a `memory.delete` of its key supersedes it, and
an erasure of its scope drops it. `held_inactive_orgs` counts the writes of a suspended or
deleting org, which no pass takes: a suspended org's drain once it is active again, or an
erasure of its scope drops them, and a deleting org's go with its data. A deleted org's
writes are not counted. Unset both bounds in the previous build's environment: the build
that adds the held table refuses to start with either above 0, and an older one ignores them
(rule 324). A rollback to a build that does not know a curator's drafted answers is not
supported while a `curator_draft` row is in `loom.learnings_queue`: set `curator_mode` to
`off` in every namespace and delete those rows first ([drafted
answers](../architecture/curator.md#rolling-back)). Before rolling back to a build without
assistant-turn learnings, turn `memory_extract_agent_learnings` off and delete the rows of
`loom.learnings_supporters` and the `assistant_turn` rows of `loom.learnings_queue`
([extraction](../features/memory/extraction.md#rules-the-assistant-states-about-itself)).
The previous build serves a promoted bot rule to every agent in the namespace, not only
its bot. To prevent that, delete the documents tagged `source-kind:assistant_turn` with
`knowledge.delete` before rolling back; otherwise accept the wider serving.
A namespace erasure the previous build runs once namespace guides exist leaves that
namespace's guide; run the erasure again once the newer build serves
([rolling upgrades](../architecture/rolling-upgrades.md), rule 24). A namespace erasure
the previous build runs once skills exist leaves that namespace's skills; run the
erasure again once the newer build serves alone (rule 84). A rollback to a
build without regression suites leaves the suites stored and unserved, and a namespace
erasure that build runs leaves the namespace's suites; run the erasure again once the
newer build serves (rule 86). The same holds for the result sets recorded for a suite's
cases, when the rollback is to a build without `knowledge.suites.submit_results`
(rule 91), and for the draft cases filed for a suite, when the rollback is to a build
without `knowledge.suites.add_draft` (rule 86). A build that does not check a required
suite accepts proposals on its keys unchecked; nothing is turned off before the
rollback, and the stored requirement applies again once the newer build serves
(rule 102). A publish that build serves writes no `knowledge.suites.requirement` audit
row: a key, a prefix or a case it removes from a required suite shows only in the
counts of its `knowledge.suites.publish` row. A namespace erasure the previous build
runs once session word search exists leaves the namespace's rows of
`loom.session_term_freq`, hashed terms and counts; run the erasure again once the
newer build serves (rule 212). The previous build leaves the contract facts of the
files it re-indexes, deletes or renames as they were; run
`loom code backfill --contract-facets` per namespace once the newer build serves
(rule 214). Before rolling back to a build without session erasure, let
every session erasure finish: the previous build reads an unfinished one as an erasure of
every namespace, so the org's memory intake waits, and its conflict resolution and
projection repair pause, until its recovery worker abandons the saga. Run
`loom reconcile` and `loom erasure-re-verify` for a session erasure on the newer build,
and request again each session erasure the previous build abandoned once the newer build
serves (rule 219). A namespace erasure the previous build runs leaves the
namespace's promoted rows live; step 14 of the upgrade procedure lists them once the newer build serves again (rule 45).
After a rollback to a build without bot token maximums, every bot's tokens last an hour,
and a bot that build saves keeps 3600 as its maximum; reapply a shorter or longer one
once the newer build serves
([rolling upgrades](../architecture/rolling-upgrades.md), rule 26).
A user erasure the previous build runs leaves what a summary of the user's memories
fed; request again each one run without `purge` once the newer build serves, as in step
10; a purge it completed is not found again (rule 37).
An erasure the previous build runs leaves the user's principal and run on the usage
labels, or the namespace's usage events; run it again once the newer build serves, as in
step 19 (rule 72).
An erasure the previous build completes once entity types exist leaves the type rows in
its scope, which hold entity names from the erased memories; once the newer build serves
again, run `loom erasure-re-verify --completed-since <rollback start> --resume`
(rule 206).
The knowledge gaps, read receipts, knowledge reports and corrections steps below delete
a table's rows twice: before the rollback, and again once every process of the newer
build has exited and the send bound has passed since the last one exited. Removing a
replica from the load balancer alone does not stop its background workers, and a
process leaves the list of live replicas before its shutdown drains send their last
rows, so record when the last newer process exits. The send bound is 15 s plus the
largest write limit among the newer processes (`LOOM_CH_TIMEOUT_WRITE_S`, or 60 s when
that setting is zero) plus 5 s, 80 s by default (`send_bound_s` in
`server/core/rmt_carry.py`). Knowledge-gap rows and read receipts are not guarded
inserts, so elapsed time alone does not settle them, and a waited async insert whose
query timed out or was killed leaves `system.processes` while its rows stay queued.
Before the second delete of those tables, confirm that on every ClickHouse replica
neither `system.processes` nor `system.asynchronous_inserts` shows an insert into the
table, and wait for one that does to end: killing it leaves its rows queued, and
`SYSTEM FLUSH ASYNC INSERT QUEUE` on that replica (or `ON CLUSTER <LOOM_CH_CLUSTER>`)
sends the queued ones at once.
Before rolling back to a build without knowledge gaps (one before
`095_knowledge_gaps.sql`), turn `LOOM_KNOWLEDGE_GAPS_ENABLED` off where it is on (read at
startup: restart each newer process) and run
`TRUNCATE TABLE <LOOM_CH_DATABASE>.search_misses SETTINGS max_table_size_to_drop = 0`
and the same for `knowledge_gaps`, then run both again once every process of the newer
build has exited, the send bound (80 s by default) has passed since the last one exited
and the check above finds no insert into either table: that build's erasure has no step
for either table
([knowledge gaps](../architecture/knowledge-gaps.md#rolling-upgrades), rule 48).
Before rolling back to a build without read receipts, turn `read_receipts_enabled` off
for the deployment (`loom settings set read_receipts_enabled false`, which every replica
applies within `LOOM_RUNTIME_OVERRIDES_REFRESH_SECONDS` and which wins over a replica's
environment) and run
`TRUNCATE TABLE <LOOM_CH_DATABASE>.read_receipts SETTINGS max_table_size_to_drop = 0`
(`loom.read_receipts` by default; without the setting ClickHouse refuses to truncate a
table above its `max_table_size_to_drop`, 50 GB by default), then run it again once
every process of the newer build has exited, the send bound (80 s by default) has passed
since the last one exited and the check above finds no insert into the table, for the
rows written in between. That build's erasure has no step for the table
([read receipts](../architecture/read-receipts.md#rolling-upgrades), rule 75).
Once the newer build serves alone again, `loom settings reset read_receipts_enabled` turns
receipts back on.
Before rolling back to a build without knowledge reports, delete the rows of
`loom.knowledge_reports`
(`TRUNCATE TABLE <LOOM_CH_DATABASE>.knowledge_reports SETTINGS max_table_size_to_drop = 0`),
then again once every process of the newer build has exited and the send bound (80 s by
default) has passed since the last one exited, for the rows written in between: that
build's erasure has no step for the table, so an erasure it completes leaves the erased
user's or namespace's rows in the table
([knowledge reports](../architecture/knowledge-reports.md#rolling-upgrades), rule 101).
Before rolling back to a build without corrections, do the same for `loom.corrections`
([corrections](../architecture/corrections.md#rolling-upgrades), rule 122). The deletes
are permanent: once the newer build serves again, every org's reports and corrections
are gone, open reports and plans awaiting review included.
An erasure a build without stewardship runs leaves the namespace's rows in
`loom.stewardship_events`, or the user as steward and actor on them: that build's
erasure has no step for the table. Run again each erasure that completed while it
served, once the newer build serves alone
([stewardship](../architecture/stewardship.md#rolling-upgrades), rule 87).
An erasure a build without schema checks runs leaves the namespace's rows in
`loom.knowledge_schema_checks`, or the user as actor on them: that build's erasure has
no step for the table. Run again each erasure that completed while it served, once the
newer build serves alone
([schema checks](../architecture/schema-checks.md#rolling-upgrades), rule 135).
A build without the `query_log` column drafts from every stored query-history
registration, a source registered for schema checks only included. Before a rollback to
it, remove those registrations with `knowledge.query_history.remove`; `.list` names
them with `query_log` false (rule 136).
After a rollback to a build without copy rules, the stored rules stay and nothing reads
them. A namespace erasure the previous build runs leaves the rules stored in that
namespace or reading from it: namespace names, conditions and the owner's subject, no
memory value. Run the erasure again once the newer build serves
([copy rules](../architecture/copy-rules.md#rolling-upgrades), rule 92).
Do not roll back past the build that adds the document bucket while any catalog row
names an object in it: an older build answers those downloads `410 BLOB_GONE`, its
erasure deletes the rows and cannot reach their objects, and its sweep never walks the
bucket ([where originals are stored](../features/knowledge.md#where-originals-are-stored)).
After a rollback to a build before `086_code_answer_memory_scope.sql` with a memory
namespace bound to `code.ask`, clear the answer cache as in step 9 twice: once the older
build serves alone, and again once the newer build serves again. The migration is already
in the ledger, so the roll forward applies nothing that would prompt the second.
Before rolling back to a build without `LOOM_CODE_COMPILER_SHARE_MIRROR_PACKS`, turn it
off and remove the compiler tiers' checkouts; the previous build recreates them with
their own objects (rule 64).
A build that does not read an entry's `indexer` treats an entry of
`LOOM_CODE_REPOS_JSON` that another Loom instance indexes as its own: it clones the
remote, and indexes the entry from its indexed commit once it has one, or reports its
fetch tier failing where it cannot reach the remote. Remove such an entry before the
rollback to avoid the clone (rule 152).
Turn `LOOM_PG_PAYLOAD_CLEAR_ENABLED` off before rolling back, and on again no sooner
than one clearing horizon after the newer build serves alone again; once a clearing pass
has run, run `loom reconcile` only with a build that carries
`010_revision_delivered_at.sql`, start the deployment on that build after it, and roll
back only once the newer build owes no claimable delivery for a cleared revision, which
this returns as 0 (rule 43):

```sql
SELECT count(*) FROM loom.memory_deliveries d
JOIN loom.memory_revisions r USING (org, namespace, seq)
WHERE r.row IS NULL AND NOT d.settled AND d.lease_until <> 'infinity';
```

Until it does, let the newer build deliver them. The previous build never claims a
parked delivery, so a parked one may stay. While the previous build serves, a retry
leaves out the cleared revisions
([Postgres operations](postgres.md#what-the-boot-checks)), and no `loom reconcile` runs:
it would release reconcile's holds to the previous build.
Before rolling a prepared cell (one with a `loom.cell_first` row) back to a build
without the [cell](../architecture/cells.md) org triggers, stop every pod of the newer
build, then run only the trigger drop of
[A process with LOOM_CELL unset is gated](troubleshooting.md#a-process-with-loom_cell-unset-is-gated),
not its state transaction (the cell stays prepared), and run it again if a newer pod
boots with migrations on before the rollback ends: the older build's sessions send no
tenancy marker, so once the newer build has created the triggers and the `loom.tenancy`
guard, each of its writes for an org the cell holds no tenancy row for is refused (on a
later cell before attach, every tenant org), as is its tenancy row for each newly placed
org, and its other writes pay the triggers' state read.
There is no migration to undo: the previous build reads and writes the newer schema.
Its version writes to `loom.memory` and the other `ReplacingMergeTree` memory tables
keep the columns it does not know
([rolling upgrades](../architecture/rolling-upgrades.md)).

A build without [document protection](#document-protection) enforces none of it: an
agent's write through it passes. Under the ClickHouse authority the documents it
rewrites keep their protection, as the memory tables keep their columns, except the
copy a move makes; under the Postgres authority a document it rewrites while a newer
build still serves can lose it (rule 285 of
[rolling upgrades](../architecture/rolling-upgrades.md)). Before rolling back to one,
list what is protected in each org, so a person can check those documents and protect
them again after the next upgrade; the namespaces with protected prefixes:

```sql
SELECT namespace FROM loom.document_rules FINAL
WHERE org = {org:String} AND notEmpty(protected_prefixes)
```

and the protected documents:

```sql
SELECT namespace, source_uri FROM loom.documents FINAL
WHERE org = {org:String} AND protected_by != ''
```

A build without [Agent drafts](#agent-drafts) publishes agents' writes again and serves
none of the stored drafts. Before rolling back to one, list the namespaces with Agent
drafts on, and the drafts waiting for review:

```sql
SELECT namespace FROM loom.document_rules FINAL
WHERE org = {org:String} AND document_review != 'off'
```

```sql
SELECT namespace, source_uri, draft_id, actor FROM loom.document_drafts FINAL
WHERE org = {org:String} AND state = 'open'
```

A build that keeps no links on drafts publishes a draft's text without the links it
carries ([rolling upgrades](../architecture/rolling-upgrades.md), rule 308). Before
rolling back to one, publish or reject the open drafts that carry links:

```sql
SELECT namespace, source_uri, draft_id, replaces, derived_from FROM loom.document_drafts FINAL
WHERE org = {org:String} AND state = 'open' AND (notEmpty(replaces) OR derived_from != '')
```

Such a build's revision history also gives the change note and publisher of each
published draft that applied links alone to the revision it linked, which an earlier
write made, until the draft is deleted 30 days after its decision. These are the rows it
misattributes:

```sql
SELECT namespace, source_uri, draft_id, published_revision FROM loom.document_drafts FINAL
WHERE org = {org:String} AND state = 'published' AND published_revision = base_revision
```

Nothing is turned off before or after rolling back to a build without decision review
records ([rolling upgrades](../architecture/rolling-upgrades.md), rule 318). Once the
newer build serves alone, repeat the revokes, the `correction_requested` and
`needs_evidence` stewardship reviews, and the confirmations a later attestation
overwrote, that the previous build made on decisions that have review records: its audit
log's `memory.verify` and `stewardship.review` rows since the rollback name them. Run
`loom erasure-re-verify --completed-since <rollback start> --resume` for the namespace and
user erasures it ran. Then delete the records of the decisions it purged. A decision keeps
its records while any row of it is left, and a deleted one keeps its tombstoned head, so
only the records of a decision purged whole match:

```sql
DELETE FROM loom.decision_reviews
WHERE agent = 'loom-decisions' AND user_id = '-' AND session_id = '-'
  AND (org, namespace, memory_id) NOT IN (
      SELECT org, namespace, memory_id FROM loom.memory
      WHERE agent = 'loom-decisions' AND user_id = '-' AND session_id = '-'
      UNION ALL
      SELECT org, namespace, memory_id FROM loom.memory_versions
      WHERE agent = 'loom-decisions' AND user_id = '-' AND session_id = '-')
```

There are no down-migrations. To return to an earlier schema, restore a backup taken
before the upgrade ([backup and recovery](./backup-and-recovery.md)).

### Downgrading an installer install

Each installer bundle names the ClickHouse release it was built with, so installing an
earlier Loom version also runs an earlier ClickHouse on a volume the newer one wrote,
which it may not read. To roll back Loom alone, keep the newer ClickHouse: before running
the earlier installer (it starts the stack at once), pin the image ClickHouse runs now
in the install directory's `.env`. This prints the line to put there, replacing any
earlier `LOOM_CLICKHOUSE_IMAGE` line:

```bash
dir=${LOOM_INSTALL_DIR:-$HOME/.loom}
echo "LOOM_CLICKHOUSE_IMAGE=$(docker inspect -f '{{.Config.Image}}' \
  "$(docker compose --project-directory "$dir" ps -q clickhouse)")"
```

Then run the earlier release's installer naming its version, as an older installer over a
newer install refuses otherwise:

```bash
curl -fsSL https://github.com/ClickHouse/loom/releases/download/vX.Y.Z/install.sh -o loom-install.sh && LOOM_VERSION=X.Y.Z sh loom-install.sh && rm loom-install.sh
```

Run it from your home directory, or another
[directory only you can write to](../getting-started/quickstart.md#fast-path-released-image-no-clone).

The installer keeps `.env`, so the pin holds ClickHouse through later upgrades too:
delete the `LOOM_CLICKHOUSE_IMAGE` line before installing a newer Loom version, and do not
leave `LOOM_CLICKHOUSE_IMAGE` exported in the shell, since the installer writes a value it
is given back into `.env`. To go
back on both, restore a backup taken before the upgrade.

## What stays the same across an upgrade

Across the upgrade to the first release after 1.4, [a full stop](#the-full-stop-from-14),
the previous build neither runs on the new schema nor serves beside the new build: the first
and last rows below do not hold there.

| Across an upgrade                           | What holds                                                                                                          | Enforced by                               |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| The previous build against the new schema   | keeps reading and writing every table it knew, so a rollback needs no schema step                                   | `tests/unit/test_migrations_additive.py`  |
| An applied migration file                   | never edited or deleted; a correction is a new file                                                                 | the ledger checksum; `--dry-run --strict` |
| A client sending a field the server dropped | served; the field is named in `ignored_args`                                                                        | `server/transport/arg_check.py`           |
| The previous and new build serving together | each reads what the other wrote, new columns included, except a feature switched on only after the rollout (step 8) | `make test-mixed-version`                 |

An upgrade can change or remove operations and fields. Check what a deployment serves
with the capability catalogue
([HTTP API](../reference/http-api.md#discovering-what-a-deployment-serves)), and list what
changed between two builds with `scripts/codegen/wire_changelog.py <previous> <new>`
([code generation](../development/code-generation.md#wire-changelog)).

## Related

- [Deployment](./deployment.md#zero-downtime-pair): the pair that makes an upgrade a swap
- [Migrations](../development/migrations.md): the rules a new migration follows
- [Rolling upgrades](../architecture/rolling-upgrades.md): the rules for builds N-1 and N
- [Troubleshooting](./troubleshooting.md#migrations-pending-or-checksum-drift)
