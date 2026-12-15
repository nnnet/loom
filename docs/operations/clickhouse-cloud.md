# ClickHouse Cloud and Managed Postgres

This guide runs Loom on Kubernetes over two managed services: ClickHouse Cloud for
projections, vectors, history and analytics, and ClickHouse Managed Postgres as the memory
authority. It covers the services, the chart's `postgres` values, the checks after the
install, a multi-org deployment, rotating the Postgres password and the CA, and the SQL
surface user. The chart itself is in [Kubernetes](kubernetes.md), the authority in
[Postgres memory authority](postgres.md).

The overlay `deploy/helm/loom/values-clickhouse-cloud.yaml` layers on the EKS one. It is for
a deployment on an empty ClickHouse: the authority is chosen at a deployment's first boot,
and on a ClickHouse that already holds memory the pods refuse to start, as no migration
moves memory from the ClickHouse authority to Postgres.

## The services

- **ClickHouse Cloud**: a service with a database named `loom` and a user for Loom, its IP
  access list allowing the cluster's NAT addresses ([Kubernetes, On EKS](kubernetes.md#on-eks)).
- **ClickHouse Managed Postgres**: a service with **two HA standbys**, a database and a role
  that owns it, and the **direct** endpoint on port 5432
  ([Postgres, ClickHouse Managed Postgres](postgres.md#clickhouse-managed-postgres)). Grant
  the role `pg_read_all_stats`, so Loom can see which standbys are attached and time another
  role's open transaction ([long transactions](postgres.md#long-transactions)):

  ```sql
  GRANT pg_read_all_stats TO loom;
  ```

## Secrets

The overlay reads two Secrets beside `loom-secrets`: `loom-postgres`, key `password`, with
the role's password, and `loom-postgres-ca`, key `ca.crt`, with the CA bundle. Make them the
same way as `loom-secrets`, each with an ExternalSecret of its own.

`ca.crt` holds every root certificate the service's CA currently publishes, concatenated as
PEM; the driver loads the file as a bundle and trusts nothing else. Take the roots from the
CA's published list (the "CA Issuers" URL in the server certificate names the CA);
`openssl s_client -starttls postgres -showcerts` usually prints the chain without its
root. Convert a root fetched as DER first:

```bash
openssl x509 -inform DER -in root.der -out root.pem
```

Concatenate the `root.pem` files into `ca.crt`, the file the Secret holds. Check it against
the chain the server sends, trusting nothing but the bundle, as the driver does: `leaf.pem`
is the first certificate `s_client -showcerts` prints and `chain.pem` the rest
(`-no-CAstore` needs version 3 of `openssl`):

```bash
openssl verify -no-CApath -no-CAstore -CAfile ca.crt -untrusted chain.pem \
  -verify_hostname <postgres host> leaf.pem
```

A certificate the bundle does not cover fails closed: a pod that boots with it does not
start, and its log shows `SSLCertVerificationError`; in a running pod, every new
connection fails. When the CA announces a change to its hierarchy, update the bundle under
a new Secret name (below).

## Install

```bash
helm install loom deploy/helm/loom -n loom \
  -f deploy/helm/loom/values-eks.yaml -f deploy/helm/loom/values-clickhouse-cloud.yaml \
  --set publicBaseUrl=https://loom.example.com \
  --set clickhouse.host=<service>.<region>.aws.clickhouse.cloud \
  --set postgres.host=<postgres direct host>
```

With `postgres.host` set, the chart gives every pod that runs Loom (web, workers, the hook
Jobs and the analytics export):

- `LOOM_STORAGE_AUTHORITY=postgres` and `LOOM_PG_DURABILITY` from `postgres.durability`;
- the connection sizes of each process, from `postgres.poolMaxSize`,
  `postgres.dedicatedMax` and `postgres.dedicatedLongMax`, and on the workers pods from
  `workers.pg*` ([connection budget](postgres.md#on-kubernetes));
- `LOOM_PG_DSN` with no password,
  `postgres://<user>@<host>:<port>/<database>?sslmode=verify-full&sslrootcert=/etc/loom/pg-ca/<key>`,
  so the password never sits in the pod spec;
- `PGPASSWORD` from `postgres.passwordSecret`, which the driver reads when the DSN has none;
- `postgres.caSecret` mounted read-only at `/etc/loom/pg-ca`;
- with `networkPolicy.enabled`, egress to `postgres.port`.

The chart refuses to render a `postgres` block it cannot pass on as written, and any of
the names it renders set a second time in `env`, `extraEnv`, `secrets.extra` or
`settingsFile`; each refusal names the value to fix, and the block's comments in
`deploy/helm/loom/values.yaml` state the rules. Its values win over the same names in
`existingSecret` and `envFrom`.

### Connections

The pods open at most what the chart counts, and with `postgres.connectionBudget` set it
refuses values that would not fit through a rollout ([connection
budget](postgres.md#connection-budget)). The overlay sets `webWorkers` to 2, what the image
picks for the chart's 2-CPU limit: three web pods of 2 processes at 11 connections each and
the EKS overlay's two workers pods ([on EKS](kubernetes.md#on-eks)) at 13 open 92. A rollout
adds two web pods, 44 (the new one and an old one still exiting), and no workers pod, since
the workers StatefulSet stops each pod before it starts the replacement; with a hook Job,
the workers election's one session and the operator reserve that is 162. The upgrade that
replaces a workers Deployment with the StatefulSet counts every new web pod beside the old
ones and the Deployment's 13, and needs 197 (in a render without the cluster, set
`postgres.previousConnections: 79` for it). Set `postgres.connectionBudget` to what the
service's `max_connections` leaves for Loom. Raising `webWorkers` needs
`resources.limits.cpu` and memory (1 GiB per process) to match.

## After the install

- Loom refuses to start when the service's `synchronous_standby_names` is empty. It
  starts with fewer standbys attached than it names, logging the WARNING
  `Postgres durability: fewer synchronous standbys are attached than required`. A commit
  then waits for them up to `LOOM_PG_STATEMENT_TIMEOUT_MS` plus one second, and answers
  503 `POSTGRES_UNAVAILABLE` with `outcome_unknown`
  ([what the boot checks](postgres.md#what-the-boot-checks)).
- `GET /v1/health` reports `storage_authority: postgres` and `pg_ok`.
  `GET /v1/health?include=postgres` adds a `postgres` block with `standby: synchronous`;
  the block is missing whenever `pg_ok` is false, when the check's `SELECT 1` fails for
  any reason or takes longer than 2 s.
- A role without `pg_read_all_stats` still starts, with two boot WARNINGs. With the first,
  `Postgres durability: cannot see pg_stat_replication; standbys are unverified`, `standby`
  reads `null`. With the second, `Postgres: this role lacks pg_read_all_stats, ...`,
  `LoomSnapshotHeld` misses a long transaction of any other role. The WARNINGs are the
  reliable sign; `standby` is also `null` when its read fails or takes longer than 2 s.
- The document vector index uses two server settings of the ClickHouse service,
  `vector_similarity_index_cache_size` and
  `max_build_vector_similarity_index_thread_pool_size`
  ([document vector index](deployment.md#document-vector-index)). They are the
  service's, and Loom's user cannot change them. Loom reads the cache size and refuses
  `hnsw` for a namespace whose graph would not fit in 80% of it beside the graphs
  already served, so the cache bounds how many chunks a service can index. No namespace
  has an index until its administrator sets the method.

## A multi-org deployment

A cell that holds many orgs behind `loom router serve` ([cells](../architecture/cells.md))
adds `deploy/helm/loom/values-cell.yaml` over the two overlays, and
`deploy/helm/loom/values-cell-postgres.yaml` last, as its header shows. The last one sizes
the web pods and Postgres connections for a cell's design peak, on a Postgres with
`max_connections` 4000 ([sizing a cell's web
tier](cell-administration.md#size-a-cells-web-tier)). The cell names its bucket with
`--set settingsFile.document_s3_bucket=...`: `values-cell.yaml` leaves it empty, so an
install without one refuses to start. The cell's name and the router's URL are set per cell
([attaching a cell](cell-attach.md)). A ClickHouse-only deployment that holds many orgs with
no router ([with no router](../architecture/cells.md#with-no-router)) takes
`values-cell.yaml` over the EKS overlay alone and names its bucket the same way; the web
sizing, the router's limit, the Postgres parameter, payload clearing and the extractor's and
the embedding worker's sizes below do not apply to it.

ClickHouse advises keeping a table under about 1,000 partitions. A cell runs under the
Postgres authority, and there the runner creates the memory tables and the tables
`schemas/schema.sql` partitions by tenant (`namespaces`, `user_state`, `shared`,
`working_memory` and the rest) with no partition key
([partitioning](../architecture/clickhouse.md#partitioning-and-ttl)). The index tables keep
their tenant partitions: `knowledge_vector_index_max_namespaces_per_org: 1` keeps
`chunk_vectors` at one partition an org, and `memory_vectors` holds no partition while
`memory_vector_index_max_namespaces_per_org` keeps its default, 0.

A ClickHouse-only deployment, and a cell whose ClickHouse already held those tables, keep
their partitions: one an org in the tables that partition by org, and one for each namespace
that holds a row in `shared` and `working_memory`. No value here bounds the last two: 500
orgs with three namespaces that share memory give `shared` 1,500. Watch their partition
counts in `system.parts`: they pass the advice first where orgs keep many namespaces.

Before the cell takes its first org, load it with document indexes of the size it will hold,
search them, and run the document half of the [vector index
check](deployment.md#check-the-vector-indexes-at-cell-scale): every replica's cache must
hold the cell's document graphs.

Originals go to the bucket, so no ClickHouse backup carries their bytes: the pod role needs
S3 rights on `document_s3_prefix`, and the bucket versioning with a
`NoncurrentVersionExpiration` rule ([backup and
recovery](backup-and-recovery.md#the-portable-dump)). Sign-up stays off, both for
namespaces and for new orgs: an org a sign-up makes is one no operator chose, and the org
count is what keeps `chunk_vectors` and any table that still partitions by org within the
advice, on a cell through the placement limit below ([storage
layout](../architecture/storage-layout.md#cells)). `cache.cloneMirrors: false` leaves the
git mirrors to the workers pods' claims, so a rollout of the web pods loses no clone ([cache
and git mirrors](kubernetes.md#cache-and-git-mirrors)).

The overlay keeps `agent_events` and `agent_events_private`, one row per op, for 90 days
(`retention_agent_events_days`), in both modes. The 90 days are the tables' default, not
a cap: a namespace's own `retention_days`, or under the Postgres memory authority its
org's default from `org.set_retention`, replaces them on both ledgers, so an org that
keeps memories 365 days keeps its op rows 365 days too. `namespace.audit`,
`namespace.tune`, the mentor and `memory.inspect` read at most 90 days back, and the cost
roll-up refolds two months. The [SQL surface](../reference/sql-surface.md),
`pg_clickhouse` and `erasure.export` read the ledgers with no time bound, so they see 90
days, or a tenant's own window. Cost history stays in `agent_cost_rollup_daily`, which no
retention reaches. At 50 million ops a day, and with no tenant above 90 days, a deployment
keeps about 4.5 billion rows rather than growing by 1.5 billion a month. Rows expire in
TTL merges, each of which rewrites the parts of a month's partition that it selects, and
both tables allow a partition one a day (`merge_with_ttl_timeout`, 4 hours by default). A
month whose rows expire over 30 days takes about 30 such merges, each rewriting what the
partition still holds: about 15 row writes per expired row, or 750 million rows a day at
that rate, against about 90 per row at the default.

Measured on ClickHouse 26.9 with 10 million rows of the ledger's definition in one
partition, merged into one part, expiring over 600 s: with the timeout at 60 s the
partition took 10 TTL merges, which read 59 million rows and wrote 49 million; at 10 s it
took 51, which read 250 million and wrote 240 million. The merges grow with the expiry
span over the timeout, and each reads about half the partition. Erasure, not retention,
is the deletion guarantee: a row stays up to a day past its expiry.

On a ClickHouse-only deployment each namespace with its own `retention_days` or
`warm_days` is a branch of every managed table's TTL, so their number is bounded by the
server's `max_query_size`, a few thousand at the default, and `namespace.register` answers
409 past it
([configured retention](../features/memory/retention-and-erasure.md#configured-retention)).
Count them with:

```sql
SELECT count() FROM loom.namespaces FINAL WHERE retention_days > 0 OR warm_days > 0
```

Under the Postgres memory authority the TTLs read each row's stamps once the
`retention_backfill` worker has run, and their size does not grow with that count.

Under the Postgres memory authority the overlay also sizes the entity extractor for a cell's
write rate, through `settingsFileWithPostgres` ([settings file](kubernetes.md#install)):
passes of 2,000 rows 1 s apart, with up to 32 model calls of 20 values in flight and a 600 s
deadline (`entity_extract_max_pass_seconds`). A pass sends new groups of values to the model
in the first half of its deadline, cuts the calls still running at three quarters and writes
what the finished ones extracted; the rows of a cut call wait for a later pass. It raises
`default_daily_cost_cap_usd` to $5.00, a namespace's model spend over the last day with
every model call counted. A pass reads the cap before its calls; the rows of a namespace
past it wait for a later pass, and a namespace with its own `daily_cost_cap_usd` keeps that
cap. A ClickHouse-only deployment keeps the defaults: 40 rows a pass 60 s apart, one call at
a time, and $1.00.

It sizes the embedding worker for re-embedding after a restore: passes of 4,000 stubs back
to back with four embedding calls in flight, where the defaults embed 100 stubs a pass 5 s
apart, one call at a time
([sizing](cell-administration.md#size-a-hosted-cells-re-embedding)).

Two settings are not the chart's. After attach, bound the cell at half of that advice with
the router operator credential:

```bash
loom cell limit --cell <cell> --placements-max 500
```

On the Managed Postgres service, set the server parameter `autovacuum_work_mem` to `1GB`.
The default (`-1`) takes `maintenance_work_mem`, 64 MB. Up to Postgres 16 a vacuum keeps
6 bytes a dead row, so one of `loom.memory_current` with 50 million dead rows needs about
300 MB and at the default scans every index about five times; at 1 GB it scans each once.
Loom's role cannot set it ([vacuum and wraparound](postgres.md#vacuum-and-wraparound)).

A fresh deployment installs with the overlay and the bucket at once. A deployment that
already serves takes the bucket in two upgrades ([rolling
upgrades](../architecture/rolling-upgrades.md), rule 9): first one with the overlay, the
bucket and `--set settingsFile.document_object_store=clickhouse`, so every replica can
read and erase bucket objects, then, once that rollout has finished, one without that
override, which leaves the overlay's `s3`. A replica without the bucket answers a new
original's download 410, and in a user's erasure deletes its row but not its object.
`loom knowledge migrate-originals` moves the older originals afterwards
([where originals are stored](../features/knowledge.md#where-originals-are-stored)).
Run the vector codes check below before adopting the overlay.

### Payload clearing on a cell

The overlay turns on
[payload clearing](../architecture/storage-authority.md#payload-clearing) with
`ch_backup_interval_minutes: 1440`. Past the horizon, twice the interval plus 60 (2,940
minutes), the journal keeps a revision's metadata and audit row and drops its payload,
which the newest ClickHouse backup or the one before holds
([the horizon](backup-and-recovery.md#the-postgres-journal-and-a-clickhouse-restore)).
At a cell's write rate that keeps `loom.memory_revisions` about half the size it would
reach with every payload. On a fresh install the first payloads go one horizon after the
first deliveries; on an upgrade, clearing starts at the first pass, from the oldest revision
delivered more than a horizon ago. So two steps the chart cannot do come before the install,
or before the first upgrade that carries this overlay:

- The Postgres service runs 17 or later (`SHOW server_version_num`; Managed Postgres
  creates 18), with `autovacuum_work_mem` at `1GB` as above. Each clear leaves a dead row
  version, and Postgres 16 holds at most 1 GB of a vacuum's dead row ids (about 179
  million), so an anti-wraparound vacuum at a cell's write rate scans the revision
  table's five indexes twice rather than once. Postgres 17 has no such cap.
- The ClickHouse service backs up every `ch_backup_interval_minutes` and keeps each backup
  at least twice that long (daily, kept 2 days). Under the service's default, one daily
  backup kept 24 hours, a failed newest backup leaves no backup that holds the cleared
  versions, and a ClickHouse restore loses their content.

Otherwise install or upgrade with `pg_payload_clear_enabled: false` under `settingsFile`
in the deployment's own values file (`cell-a.yaml` below), and remove it once both hold;
where either cannot hold at all, keep it there. A schedule change keeps the setting at or
above the real interval: raise `ch_backup_interval_minutes` before lengthening the
schedule, and lower it after shortening it. `loom doctor` on the cell names a Postgres
that misses the first step, and the interval and horizon the workers clear with
(`cell_payload_clearing`); Loom cannot read the service's backup schedule. A deployment
that served a build without `010_revision_delivered_at.sql` turns clearing on no sooner
than one horizon after a build with it serves alone
([rolling upgrades](../architecture/rolling-upgrades.md), rule 43). Before a ClickHouse
restore, the chart's override stops it
([the runbook](backup-and-recovery.md#the-postgres-journal-and-a-clickhouse-restore)).

### Vector codes on a multi-org deployment

The overlay stores a deployment's vectors coded and keeps its reads at full precision
until they are measured. It does so in both modes: the coded tables, the codes-first reads
and the 200 ms budget of a full-precision search are all in ClickHouse, whether or not
Postgres holds live memory. A deployment without the overlay keeps the defaults.

- `vector_codec_required: true` makes `loom migrate`, and so the boot migration, refuse
  before any statement while new vector tables would be created plain: a plain table is
  coded only by a rebuild with every writer stopped.
- `vector_search_quantized_codes: false` holds codes-first reads off.
- `namespace_scan_ceiling_rows: 25000` flags writes to a namespace whose full-precision
  search no longer fits 200 ms.

Before the first install, turn on `enable_quantized_codec` (on ClickHouse Cloud, with a
settings-profile override for the service) and `allow_suspicious_codecs` for Loom's user,
run the check query of [recommended settings](deployment.md#recommended-clickhouse-settings),
then:

```bash
LOOM_VECTOR_CODEC_REQUIRED=true loom migrate --dry-run
```

It exits 1, naming the remedy, while new vector tables would be created plain, whether
or not a file is pending. The overlay assumes a coded install. On a deployment that
already serves, run the same check first; on exit 1, either code its vector tables with
`scripts/ops/vector_codec_rebuild.py` in a maintenance window
([recommended settings](deployment.md#recommended-clickhouse-settings)) or adopt the
overlay with `vector_codec_required: false` in the deployment's own values file, below.
Otherwise the next release that carries a migration fails the boot migration on every new
pod and the rollout stalls. A coded deployment whose server loses the codec setting
refuses the same way at its next migration; turning it back on clears it.

The hold ends one deployment at a time (on cells, one cell at a time), when a run of
`scripts/ops/vector_codes_recall.py` without `--org` exits 0 on that deployment ([measure
codes-first recall](deployment.md#measure-codes-first-recall)). Then add both values, with
the ceiling the run's last line prints, to the deployment's own values file, passed at every
upgrade (on a cell, the one that sets its `LOOM_CELL` and router URL; `cell-a.yaml` below):

```yaml
settingsFile:
  vector_search_quantized_codes: true
  namespace_scan_ceiling_rows: <ceiling>
```

and pass it after the overlay at this and every later upgrade of the deployment:

```bash
helm upgrade loom deploy/helm/loom -n loom -f deploy/helm/loom/values-eks.yaml \
  -f deploy/helm/loom/values-clickhouse-cloud.yaml \
  -f deploy/helm/loom/values-cell.yaml -f deploy/helm/loom/values-cell-postgres.yaml \
  -f cell-a.yaml \
  --set publicBaseUrl=https://loom.example.com --set clickhouse.host=... \
  --set postgres.host=... --set settingsFile.document_s3_bucket=...
```

A ClickHouse-only deployment leaves out the Cloud and Postgres cell overlays and
`postgres.host`. A one-off `--set` of either value is lost at the next upgrade that does not
repeat it, and the overlay's hold comes back. The shared overlay keeps the hold for every
deployment not yet measured. Change both only in the deployment's Helm values, never with
`loom settings set`. Run the tool again at each upgrade, and with `--org` and `--namespace`
where a write reports `namespace_over_scan_ceiling`, raising the ceiling to what passed;
when a read fails, set the switch back to `false`.

## Rotating the password and the CA

The password, in this order, back to back:

1. Update the password in the secret store and confirm `loom-postgres` has synced.
2. Run `ALTER ROLE loom PASSWORD '…'` on the service.
3. Run `kubectl rollout restart` on the web Deployment and the workers StatefulSet together.

Connections already open keep working. Between steps 2 and 3, a call whose pod must open a
new connection (the pool closes connections idle for 300 s) answers 500, and the server
log shows `InvalidPasswordError` (SQLSTATE 28P01); retrying does not help until the pod
restarts. A pod that starts between steps 1 and 2 (a scale-up, an eviction, the analytics
export or a hook Job) fails to boot until step 2, and boots on its next restart.

The CA: create the new bundle under a new Secret name and `helm upgrade` with
`postgres.caSecret.name` set to it. The pod spec changes, so the pods roll. Delete the old
Secret only once the rollout has finished and no revision you might roll back to names it.

## The SQL surface user

An org reads its agents' memory as SQL through a ClickHouse user that
`loom sql-access grant` makes ([SQL surface](../reference/sql-surface.md)). Run it in a web
pod with a ClickHouse admin credential that may create users, passing the admin password
from a file, never typed at an echoing terminal:

```bash
web=$(kubectl get deploy -n loom -o name \
  -l app.kubernetes.io/instance=loom,app.kubernetes.io/component=web)
kubectl exec -i -n loom "$web" -- sh -c \
  'read -r LOOM_CH_PASSWORD; export LOOM_CH_PASSWORD LOOM_CH_USER=default;
   exec loom sql-access grant --user acme_sql --org acme --namespaces support,research' < admin.pass
```

The command prints the SQL user's password once, to the terminal only: an exec stream is not
a container log. `--namespaces '*'` also covers namespaces made later; never give it on an
org that sign-ups share ([access](../reference/sql-surface.md#access)). `--all` instead of
`--org … --namespaces …` fits a deployment whose data belongs to one org. Revoke the user
before uninstalling: `loom sql-access revoke --user acme_sql`, run the same way.

## Restoring a service

A restore of either service is followed by `loom reconcile`, run in a Job made from the
web pod's spec while the release is stopped ([restoring one
store](backup-and-recovery.md#restoring-one-store)).

## Related

[Kubernetes](kubernetes.md) · [Postgres memory authority](postgres.md) ·
[Deployment](deployment.md) · [SQL surface](../reference/sql-surface.md) ·
[Query Loom from Postgres](../guides/query-from-postgres.md)
