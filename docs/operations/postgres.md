# Postgres memory authority

This guide sets up a Loom deployment whose live memory and knowledge document heads are
held in Postgres, on ClickHouse Managed Postgres or on a self-hosted Postgres, and covers
what to check before it serves. How it works inside is in
[storage authority](../architecture/storage-authority.md).

The authority is chosen once, at a deployment's first boot. A ClickHouse that already
holds memory keeps the ClickHouse authority; start a Postgres deployment on an empty
ClickHouse.

## Requirements

- Postgres 16 or newer, on a platform other than Windows, for this database and a router's
  directory database alike (every session sets `client_connection_check_interval`, which
  Postgres on Windows refuses). No extension is needed.
- A database and a role that owns it (Loom creates the `loom` schema in it).
- The role may run `pg_logical_emit_message` (the public may by default; the boot refuses
  otherwise and names the `GRANT`).
- The role may create temporary tables (`TEMP` on the database; an owner can by default):
  each boot checks a partial index's predicate on an empty temporary copy of its table.
- The role has the privileges of `pg_read_all_stats` (`GRANT pg_read_all_stats TO <role>`),
  so Loom sees which standbys are attached and another role's open transaction ([long
  transactions](#long-transactions)); without it Loom starts, and the boot warns.
- For `LOOM_PG_DURABILITY=synchronous` (the default): at least one synchronous standby
  in another failure domain, so an acknowledged write survives the loss of the primary.
- `wal_level = logical` if the database will also feed a replication tool; Loom itself
  does not need it.

## Settings

| Setting                                                                 | Value                                                                                                                                                                                                                   |
| ----------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_STORAGE_AUTHORITY`                                                | `postgres`                                                                                                                                                                                                              |
| `LOOM_PG_DSN`                                                           | `postgres://loom:<password>@<host>:5432/<database>?sslmode=verify-full&sslrootcert=<CA file>`, the direct endpoint, never a transaction pooler                                                                          |
| `LOOM_PG_POOL_MIN_SIZE`, `LOOM_PG_POOL_MAX_SIZE`                        | pooled connections per Loom process (0 and 20); count them with the sessions below in the [connection budget](#connection-budget)                                                                                       |
| `LOOM_PG_DEDICATED_MAX_SESSIONS`, `LOOM_PG_DEDICATED_LONG_MAX_SESSIONS` | sessions per process outside the pool (4 and 1): request-bounded ones (a source write's lock, on a session kept for later writes; a capacity read), and ones with no statement timeout (an erasure, the boot migration) |
| `LOOM_PG_ACQUIRE_WAIT_MS`                                               | how long a request waits for a pooled connection or a session (250) before it answers 503 `OVERLOADED`                                                                                                                  |
| `LOOM_PG_DURABILITY`                                                    | `synchronous` (refuse to start without a synchronous standby) or `local`                                                                                                                                                |

Name the server's certificate authority and require `sslmode=verify-full`: it checks
the certificate and the host name, so nothing on the path can pose as the authority and
read the memory or the password. `require` and below encrypt without checking whom,
for a local development server only.

Loom pools its own connections. Point `LOOM_PG_DSN` past any pooler that hands a
client a different server connection per transaction (transaction pooling): Loom's
migrations hold a session advisory lock and its driver prepares statements, and such a
pooler keeps neither across transactions. A [cell](../architecture/cells.md)'s
`LOOM_PG_DSN` points straight at Postgres, with no pooler of any mode: its processes
mark each session with the startup parameter `loom.tenancy_checked`, which a session
pooler refuses or drops (its org triggers then refuse Loom's own writes for an org the
cell holds no row for, and the `loom.tenancy` guard its tenancy row for each newly placed
org), and `loom doctor` names a session that lost it. Scripts and bulk loaders never set
`session_replication_role = replica` on a cell: it skips the org triggers and the guard.
No role is granted `SET` or `ALTER SYSTEM` on `session_replication_role`, `ALTER SYSTEM`
on `loom.tenancy_checked`, or membership in `pg_write_server_files` or
`pg_execute_server_program` on a cell: `loom cell attach` refuses such a role, and
`loom doctor` warns on one ([attaching a cell](cell-attach.md)).

Every replica of the deployment, and its worker process, sets the same values. The full
list, with the admission and delivery settings, is in the
[configuration reference](../reference/configuration.md).

## Connection budget

A cell's Postgres serves every Loom process of the cell, so its `max_connections`, less
the server's own reserve, is a budget the processes share. No connection pooler sits in
front of a cell's Postgres (the tenancy marker above, and participant retirement counts
the backends of a process by name), so connections scale by keeping each cell within
its budget and by attaching more cells.

One process opens at most

```text
pool + short sessions + long sessions + 1
```

and a web process 2 more, the pool's [tenant
reserve](../architecture/failure-and-recovery.md#tenant-reserve), which it opens only while
`LOOM_TENANT_POOL_RESERVE` is above 0 and only for an org holding fewer than 2 pooled
connections once the rest of the pool is in use. The pool is `LOOM_PG_POOL_MAX_SIZE`,
opened on first use. A request that finds every connection in use waits
`LOOM_PG_ACQUIRE_WAIT_MS` and answers 503 `OVERLOADED` with a `Retry-After`. One for an
org with no row waits up to a second for the cell state read and three of its own waits,
then answers 503 `BACKEND_UNAVAILABLE`, which `loom.pg.overloaded_total` does not count
([the org registry](../architecture/cells.md#the-org-registry)). Background work, and an
erasure that holds its long session, wait up to `LOOM_PG_STATEMENT_TIMEOUT_MS`. Opening a
connection is bounded apart, by the statement timeout, and a connect that fails answers
503 `POSTGRES_UNAVAILABLE`, never `OVERLOADED`. Boot refuses a pool of fewer than 2, which
one request can hold at once.

Sessions outside the pool take a place of their class first, waiting as above (the
election's without a wait: a renewal that finds its place held fails at once):

| Class    | Cap                                   | Sessions                                                                                                                                                                                                                                             |
| -------- | ------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| short    | `LOOM_PG_DEDICATED_MAX_SESSIONS`      | a document source write's lock, on a session kept idle for up to 5 minutes after the write unless a task needs its place; a regression suite write (publish, submit_results, add_draft, dismiss_drafts); the capacity read; a CLI command's sessions |
| long     | `LOOM_PG_DEDICATED_LONG_MAX_SESSIONS` | an erasure's steps (the regression suites' step included), an erasure's or redaction's removal from a pre-copy and its census count, the boot migration and its copy of the regression suites, a pre-copy pass's lock                                |
| proof    | 1                                     | the participant retirement proof, at shutdown and for a stopped process                                                                                                                                                                              |
| election | 1                                     | the workers election's renewals and release, on the process that holds it: one per deployment, so its 1 is counted once, beside the processes' figures                                                                                               |

The election's session opens with the holder's first renewal and closes at its release, at a
renewal that fails (the next one opens another) and at one that finds the row taken over or
gone. A holder that lost its lease by time had its renewals fail, so its session is closed
before another process can take the election; only a process whose event loop stalled keeps
its idle session until it resumes and its next renewal finds the row taken over. So a pool
every request holds cannot cost the holder its lease. Its calls still run on the process's
event loop, and each one's bound ([what the boot checks](#what-the-boot-checks)) includes
its wait for that loop: a holder that serves requests and whose loop stalls past the bound
at two renewals in a row loses its lease. Its takes, and every process's read of the holder,
use the pool.

Work with no statement timeout takes the long class, except in a CLI process: nothing
else in it competes for its short places, so the reads and copies of a `loom authority
migrate` pre-copy take short ones. The pass holds its lock on a long place, so they
still open under a short cap of 1.

A regression suite write holds its short place for its namespace lock's wait (2 s at
most) and its Postgres reads and insert. A publish that changes a suite's requirement
also waits there for its audit row's ClickHouse insert, so a slow ClickHouse holds that
one longer. Suite writes and document source writes share the short places, and nothing
reserves one for either: the chart's three are sized for a source write beside two suite
writes, and a request that finds all of them in use waits `pg_acquire_wait_ms` and
answers 503 `OVERLOADED`. A suite write refused this way sends nothing.

`loom.pg.overloaded_total` counts each wait that ran out by `kind`: `pool` and a class
name for requests and background work, and `proof` for a retirement proof that waited
past its deadline, which answers no request.

A source write's lock session is reused: once every advisory lock on it is released, it
stays open on its short place for the next write, for 5 minutes at most. A task that needs a
short place ends an idle one at once, and a release that finds a task waiting for a place
closes its session instead, so the cap and the waits above do not change. The backends open
do: a process that wrote a document source in the last 5 minutes keeps one or more open.
`loom.pg.dedicated.idle_locks` counts these idle sessions, which `loom.pg.dedicated.in_use`
includes.

The `loom.pg.*` gauges are exported whenever `LOOM_PG_DSN` is set, under either
authority.

An erasure takes its long session before it records anything: `erasure.request` and
`collection.delete` on a process whose long sessions are all open answer 503
`OVERLOADED` and leave no erasure behind, and the caller retries, likely on another
process. The recovery worker leaves such a saga for its next pass. A step that still
finds the pool full after the statement timeout fails without spending one of the
saga's attempts, so overload never abandons a deletion; `loom.pg.overloaded_total` shows
it. A repository's removal registers its erasure after it retired the repository,
so that erasure is never refused: its saga waits the statement timeout for its session,
and when none frees up, the recovery worker resumes the recorded erasure.

Under the ClickHouse authority, an erasure or a redaction also removes what it erases
from a pre-copy ([authority migration](../architecture/authority-migration.md)) on a
long place. Its own writes have committed by then, so it waits for that place up to the
statement timeout, as background work does. Past that wait a redaction answers 503
`OVERLOADED`, and an erasure's saga fails at its `authority_copy.forget` step, which the
recovery worker resumes.

Every session sends TCP keepalives (30 s idle, then three probes 10 s apart) and sets
`client_connection_check_interval` to 10 s, so Postgres ends the backends of a pod that
vanished (a lost node, a killed process) in about a minute. The keepalives alone reach
only a backend waiting for its client; the check also stops one in the middle of a
statement, such as an erasure's step, which has no statement timeout. Until then the
backends count against `max_connections` beside the replacement pods' own: keep a
margin for that window when nodes come and go often.

### On Kubernetes

The chart sets every size and counts what the release can open:

| Value                                                                           | Default | For                                                                        |
| ------------------------------------------------------------------------------- | ------- | -------------------------------------------------------------------------- |
| `postgres.poolMaxSize`, `postgres.dedicatedMax`, `postgres.dedicatedLongMax`    | 4, 3, 1 | each web process (11 connections, the reserved 2 included) and Job pod (9) |
| `workers.pgPoolMaxSize`, `workers.pgDedicatedMax`, `workers.pgDedicatedLongMax` | 8, 2, 2 | each workers process, a workers pod's or the web leader's child: 13        |
| `postgres.connectionBudget`                                                     | unset   | the connections the release may open; set, the render checks it            |
| `postgres.operatorReserve`                                                      | 16      | `kubectl exec` commands, each at its pod's values                          |
| `postgres.previousConnections`                                                  | unset   | the running release's figure, for a render that cannot read the cluster    |

A web pod runs `webWorkers` processes (the chart counts 8, the image's most, while it is
unset, and a set budget requires it). With `workers.enabled` false the web pod that leads
the workers also runs their child process at the workers sizes. With `postgres.host` set,
the web Deployment and the workers StatefulSet record what their pods can open in the
`loom.clickhouse.com/pg-connections` annotation, and each pod its own processes' figure (the
workers child, which one pod at a time runs, counts once, in the Deployment's); the web
Deployment also records the pods it counts in `loom.clickhouse.com/pg-pods`:

```text
web      = pods x webWorkers x web process  (+ one workers process with workers.enabled false)
workers  = workers.replicaCount x workers process
jobs     = (1 + 1 with analyticsExport.enabled) x job process  (a web process less its 2)
election = 1, the workers election's session, which one process of the release holds
```

No annotation carries `election`: the holder of the workers election opens it, a web or a
workers process, one at a time, so the budget counts it once.

`pods` is `replicaCount`, or `autoscaling.maxReplicas` with autoscaling on. A rollout runs
more web pods than that. Kubernetes starts `maxSurge` new pods beside the old ones and stops
old ones as new ones become available, `maxUnavailable` ahead of them, and a stopping pod
keeps its connections until it exits without counting against the surge. With
`postgres.connectionBudget` set the web Deployment's `minReadySeconds` is its pods'
`terminationGracePeriodSeconds`: a new pod becomes available, and lets the next old ones
stop, only once the ones stopped before could exit. So a rollout holds at most

```text
rollout pods = pods + min(pods, 2 x maxSurge + maxUnavailable)
```

each as Kubernetes rounds it (a percentage of `pods`, up for the surge and down for the
rest, and an unset one at Kubernetes' 25%), and a publish, which surges every pod, twice the
pods. With the budget set, every render refuses values that do not fit, and names each term:

```text
web through a rollout + workers + jobs + election + operator reserve <= budget
running pods + new web pods + workers peak + jobs + election + operator reserve <= budget
```

The first covers the next rollout from these values: the rollout pods at the web figure a
pod, with a second leader's workers child, while the workers StatefulSet runs at most one
pod an ordinal and deletes the old pod before it creates the new one. The second covers this
rollout. The running pods are the figures the live Deployments recorded, plus each pod
outside a Deployment's current ReplicaSet or terminating (an earlier rollout's, a
scale-down's), at its own figure, plus the StatefulSet's pods at or past both its size and
the new one (an earlier, larger size's, still terminating). The web term there is what the
new pods add to the old: the whole new `web`, unless the live web Deployment records its
pods and its pods exit within the new `minReadySeconds`. Then old and new pods together are
the rollout pods of the larger count at the larger pod figure, or each pod at its own
figure, whichever is less, beside both leaders' workers children. The old pods count the
live Deployment's replicas where they are more, and so do the new ones with autoscaling on:
an HPA takes a lowered `maxReplicas` only at its next sync, and the new Deployment keeps the
live count until then.
The workers peak is per ordinal while the StatefulSet is live: the larger of its size and
the new one, times the larger of the pod figure its template or any of its live pods records
and the new one. Before it is live (an install, the upgrade that replaces a workers
Deployment, a render without the cluster) it is the new `workers` figure. A pod that has
ended (evicted, completed) holds no connection and is not counted. The chart reads them with
`lookup`, which needs the right to list the namespace's Deployments, ReplicaSets,
StatefulSets and Pods.

With `webWorkers: 8` and the other defaults (3 pods, `maxSurge: 1`, the workers child, one
hook Job and the reserve) the release opens 3 x 8 x 11 + 13 = 277, a rollout's web pods 2 x
88 + 13 more, and it needs 277 + 189 + 9 + 1 + 16 = 492. A budget of 900 holds 7 such pods.
With nothing changed, the two totals are equal.

With a set budget the chart also refuses `LOOM_WEB_WORKERS`, `LOOM_BACKGROUND_WORKERS`
and `LOOM_WORKERS_PROCESS` in `env`, `extraEnv`, `secrets.extra` and `settingsFile`,
since they change how many processes a pod runs, and renders `LOOM_WORKERS_PROCESS` on
the web pods itself. Beside `postgres.host`, it always refuses the sizes it renders
there; `LOOM_PG_POOL_MIN_SIZE`, which the budget does not count, stays yours to set. A
`kubectl edit` or `kubectl set env` on a live object is outside every render: the count
holds only for what the chart rendered.

Limits of the check:

- The first upgrade to a chart with the budget: the running Deployments record no
  figure, and their sessions are uncapped. Upgrade once with
  `postgres.connectionBudget` unset, then set it; the render refuses it before.
  `helm upgrade --reuse-values` from an earlier chart keeps its `postgres.poolMaxSize`
  of 20 and renders the sizes it lacks at their defaults; upgrade with
  `--reset-then-reuse-values` to take the new pool size too.
- `helm template`, `--dry-run=client` and Argo CD render without the cluster, and `lookup`
  reads nothing. Set `postgres.previousConnections` to the sum of the running Deployments'
  `loom.clickhouse.com/pg-connections` before an upgrade that lowers a size, or the check
  counts the old pods at the new values: the web Deployment's, plus a workers Deployment's
  in the upgrade that replaces it with the StatefulSet. With it set, the check counts every
  new web pod beside the old ones, since it cannot see the old pods' count, figure or grace
  period. A budget sized to a rollout's count, as `values-cell-postgres.yaml`'s is, then
  refuses the upgrade: check it against the cluster with `helm template --dry-run=server`,
  and render the upgrade that applies it without `previousConnections`. Before an upgrade
  that lowers `workers.replicaCount` or a workers size, add the running StatefulSet's figure
  too, an upper bound on its per-ordinal peak.
- `helm rollback` and `kubectl rollout restart` apply manifests without rendering them,
  and a render without the cluster cannot see an earlier rollout's pods. For those, run
  one rollout at a time: the next upgrade, rollback or publish only after
  `kubectl rollout status` returns and no pod of the release is terminating.
- Evictions. The web PodDisruptionBudget counts ready pods against the Deployment's
  replicas, so while a rollout's surge pods are ready a node drain or a consolidation can
  evict as many web pods at once, and a pod not yet ready at any time. Each evicted pod
  keeps its connections for its grace period while its replacement starts. A node
  autoscaler acts on its own, and a rollout empties nodes step by step, so before a cell
  with a budget rolls, pause voluntary disruption of its nodes (for example a disruption
  budget of zero nodes on the node pool) and drain none by hand. Lift the pause once
  `kubectl rollout status` returns and no pod of the release is terminating.
- A cell whose workers alone exceed the budget needs a larger Postgres or another cell
  ([attaching a cell](cell-attach.md)).

### When a cell nears its budget

A cell's web Deployment fits the most `pods` for which

```text
rollout pods x webWorkers x web process + 2 x workers child
  <= budget - workers - jobs - election - operator reserve
```

where `workers child` is one workers process with `workers.enabled` false, else 0: the web
figure counts it, and a rollout runs two leaders. A Postgres cell at its design peak is
sized this way ([sizing a cell's web tier](cell-administration.md#size-a-cells-web-tier)).

Past that, or with the cell's Postgres near its storage or write rate, the cell takes no
more load, and what to do depends on which cell it is:

- **A later cell** places only its own configured, JIT and end-user orgs. Close it with
  `loom cell limit --cell <cell> --closed`, or bound it with `--placements-max` at its
  placed count: its issuers' new orgs then answer 503, the intended stop, and the next
  later cell takes new issuers ([attaching a cell](cell-attach.md#a-later-cell)).
- **The first cell, signing in with passwords, with later cells that do too or none yet**:
  created orgs (`org.create`, self-service sign-up) go to the open cell with the most room
  ([where new orgs go](../architecture/cells.md#where-new-orgs-go)). Attach a later cell
  that signs in with passwords if none is open, then close the first cell or bound it with
  `--placements-max`: created orgs go to the open later cells, and the first cell's own JIT
  and end-user new orgs answer 503.
- **The first cell, signing in through an IdP (`oauth_login_provider='oidc'`), or beside
  later cells that all do**: created orgs have no later cell to go to, since a later
  cell's IdP application admits only the people assigned to it. Closing the first
  cell makes every `org.create` and every verified sign-up answer 409 `CELL_FULL`, and its
  own JIT and end-user new orgs 503. So never close it: limit it with headroom,
  `--placements-max` above its placed count by the created and JIT orgs it must still take,
  and attach later cells for the orgs they place themselves. This deployment has no close
  step for the first cell.

Attaching a cell does not move load: the orgs a cell holds, and their growth, stay on it,
since a placement never changes and this release has no move of an org between cells. An
open cell below its `placements_max` also keeps its share of created orgs by room: a cell
at 30,000 of 50,000 beside a new one at 0 of 50,000 takes them again once the ratios meet.

This applies under the Postgres authority with a router. A ClickHouse-only deployment
has no cells and no Postgres budget; its limits are in
[failure and recovery](../architecture/failure-and-recovery.md#capacity).

## ClickHouse Managed Postgres

1. Create the service with **two HA standbys**. With one standby the service
   replicates asynchronously, and an acknowledged write can be lost with the primary.
2. Create the database and the role, grant the role `pg_read_all_stats` so Loom can
   see which standbys are attached and time another role's open transaction, and take the
   **direct** connection string, on port 5432, from the service's connection details, not
   the pooler's: the service's pooler runs in transaction mode.
3. Set the [settings](#settings) and start Loom. Check that
   `GET /v1/health?include=postgres` reports `postgres.standby` `synchronous`: the boot
   refuses an empty `synchronous_standby_names` and warns when fewer standbys are
   attached than it names ([what the boot checks](#what-the-boot-checks)).

Failover, standby placement and the old primary's fencing are the service's; what Loom needs
after a failover is in [after a Postgres
failover](backup-and-recovery.md#after-a-postgres-failover). On Kubernetes, the chart's
`postgres` values set the [settings](#settings) ([ClickHouse Cloud and Managed
Postgres](clickhouse-cloud.md)).

## Self-hosted Postgres

Run Postgres under an HA manager that keeps a synchronous standby, fences the old primary on
promotion and promotes only a standby that holds every acknowledged commit. Configure it in
its strict synchronous mode: at least one synchronous standby required, and writes refused
rather than acknowledged by the primary alone when none is attached. A manager that is not
strict empties `synchronous_standby_names` when its standby drops, and commits are then
acknowledged by the primary alone. A failover then, or under `LOOM_PG_DURABILITY=local`, can
lose an acknowledged take of the workers election: the old holder and a new one both run the
background workers until the old one's next renewal finds no row, at most two thirds of
`LOOM_SUPERVISOR_LEASE_TTL_S` after its last acknowledged one ([background
workers](../architecture/failure-and-recovery.md#background-workers)).

Loom checks the standby setting at boot, and `GET /v1/health?include=postgres` reports
`postgres.standby` while it serves: `synchronous` when the standbys a commit waits for
(`n` of `FIRST n`, `ANY n` or `n (...)`, else one) are attached; `primary_only` when none
is named, so the primary alone acknowledges commits; `waiting` when fewer are attached,
so commits wait until they are; `null` when the state could not be read, because
Postgres did not answer or the role cannot see `pg_stat_replication`.

Point `LOOM_PG_DSN` at the manager's primary endpoint (the service or address that
follows the leader), never at one host, so a promotion moves Loom with it.

Participant retirement also uses that endpoint. A process can remain unretired
after it exits if an attributed backend, including an idle one, is still present
or the store pair cannot be verified. Retry recovery after the backend is absent;
transport abort and heartbeat expiry are not settlement evidence. During an
upgrade, generic `loom` sessions from clients without participant tags must all
drain before their identities can be recertified. See the
[participant lifecycle baseline](../architecture/cells.md#participant-lifecycle-baseline).

A primary with one standby and no manager, as `dev/ci_start_postgres.sh` starts for
tests, shows the settings:

```text
synchronous_commit = on
synchronous_standby_names = 'FIRST 1 (loom_standby)'
```

## What the boot checks

| Check      | Refuses to start when                                                                                                                                                                                                                                                                                                                                   |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Connection | `LOOM_PG_DSN` is empty or Postgres does not answer                                                                                                                                                                                                                                                                                                      |
| Migrations | an applied file of `schemas/pg_migrations/` was edited, or one this build lacks is older than its last; the role may not create temporary tables (the boot names the `GRANT`)                                                                                                                                                                           |
| Durability | with `LOOM_PG_DURABILITY=synchronous`, `synchronous_standby_names` is empty; under any value, the role may not run `pg_logical_emit_message`                                                                                                                                                                                                            |
| Authority  | the deployment recorded the ClickHouse authority, this ClickHouse holds memory under it, or this Postgres belongs to another deployment                                                                                                                                                                                                                 |
| Replicas   | `loom.memory` is Replicated or Shared and `LOOM_CH_CLUSTER` is unset, lists no host in `system.clusters`, lists fewer hosts than a Replicated `loom.memory` has replicas, or holds more than one shard: a write is published once every replica it lists shows it ([confirmed publication](../architecture/storage-authority.md#confirmed-publication)) |
| Cell state | the first read of the cell state rows (`loom.cell_first`, `loom.tenancy_mode`, `loom.cell_self`, `loom.tenancy`) fails; with Postgres migrations pending the process boots gated and unready until a read lands ([troubleshooting](troubleshooting.md#a-process-with-loom_cell-unset-is-gated))                                                         |

A migration file and the key and predicate check of an online index with a jsonb field key
or a predicate each wait at most 5 s for a lock and are tried five times; the check waits
only behind a session that holds or is waiting for its table's ACCESS EXCLUSIVE lock (such
as an `ALTER TABLE` queued behind a long transaction). A boot that logs
`... waited too long for a lock` four times for one of them (the line names the file, or the
index with `key and predicate check`) and then fails with `LockNotAvailableError` found a
long transaction, a running `pg_dump` (`pg_stat_activity` names either) or a vacuum or
manual `ANALYZE` of the table: start again once it has ended. A concurrent index build
waits without a limit, blocking no reader or writer, for a vacuum or analyze of its table
and for every transaction that writes its table or is older than the build, whatever table
that transaction reads; a boot that stays in a build waits for one of them. An
anti-wraparound or manual vacuum and a manual `ANALYZE` yield to neither wait, so step 3 of
the [upgrade procedure](upgrades.md#upgrade-procedure) checks for them, and for a
`pg_dump`, before the deploy. A boot that finds another boot migrating waits for it,
without a limit, and starts once its migrations are done.

Every Loom connection sets `synchronous_commit = on` itself, whatever the server's
default. The boot warns when fewer standbys are attached than a commit waits for, when its
role cannot see `pg_stat_replication`, and when the role lacks `pg_read_all_stats`, without
which another role's open transaction escapes the [snapshot alert](#long-transactions).
While the standbys are not attached a commit waits for them, up to
`LOOM_PG_STATEMENT_TIMEOUT_MS` plus one second, and then answers 503
`POSTGRES_UNAVAILABLE` with `outcome_unknown`: the cancelled wait leaves the commit on
the primary alone. The delivery worker publishes it to ClickHouse only once the standbys
hold it, so a failover in between leaves nothing of it in ClickHouse
([storage authority](../architecture/storage-authority.md#only-durable-revisions-are-published)).
A publisher that sends another session's commit reads it again in a transaction that
commits a transactional logical message with the prefix `loom.durable`, so a
change-data-capture consumer of the database receives one per such read; the boot
refuses a role that may not write one.

The workers election's calls wait for the standbys too, but are cut at a twelfth of
`LOOM_SUPERVISOR_LEASE_TTL_S` (2.5 s at the default 30). While the standbys' flush lags more
than that, no process runs the background workers: the holder's renewals are cut, so it
stops them, and no other process can take the election, since each cut renewal still commits
on the primary and keeps its row live. A request's commit waits longer, so requests still
commit, and the workers run again once the lag drops. The holder's `/v1/health` names the
cut in `workers_lease_unreachable`. A larger `LOOM_SUPERVISOR_LEASE_TTL_S` widens the bound
and delays the takeover after a holder dies.

Every Loom connection to this database also turns `jit` off. Its statements are index
lookups that run in milliseconds, and one that binds a page's worth of users or
fingerprints is estimated past `jit_above_cost`: compiling it would take longer than
running it.

`GET /v1/health` reports `storage_authority` and, under Postgres, `pg_ok`; with
`?include=postgres` also a `postgres` block of `standby`, `parked_deliveries`,
`parked_audits`, `parked_knowledge_deliveries` and `backlog` (each source's pending
and parked deliveries counted up to `LOOM_PG_BACKLOG_COUNT_CAP`, `capped` past it, the
oldest one's age and the reading's,
[pipeline SLOs](monitoring.md#pipeline-slos)), statements the default answer leaves
out of a liveness probe. `pg_ok` is false when a query on the request pool got no answer
within two seconds, every pooled connection busy included. `/v1/health/ready` does not
wait for Postgres: a replica that cannot reach it still serves the planes that do not
use it. It answers 503 `POSTGRES_UNAVAILABLE` for memory ops, for every knowledge op
that reads a document's current row from its head or commits one, for search and the
reads that check heads (`knowledge.search`, `knowledge.outline`,
`knowledge.synthesize`), and for the dataset ops, which read or commit the dataset
catalog there (`knowledge.dataset_get`, `knowledge.dataset_approve`, `knowledge.query`).
The knowledge ops that read or write ClickHouse alone, such as `knowledge.list` and
`knowledge.dedup_resolve`, keep serving. `knowledge.ingest`, `knowledge.ingest_status`
and `knowledge.ingest_cancel` answer 503 too, as each reads or commits its job there
(`loom.knowledge_jobs`); a run stopped by an outage counts that attempt and runs again
once Postgres answers.

`parked_deliveries` counts every memory delivery with an endless lease: revisions
committed in Postgres that ClickHouse refused `LOOM_PG_DELIVERY_MAX_ATTEMPTS` times, the
superseded versions whose cleared payload left nothing to send (below), and the
deliveries `loom reconcile` holds (`last_error` `held by loom reconcile`) until it
releases them. One whose `targets` holds none of 1, 2 and 4 has its memory row in
ClickHouse (its search document too when it gets one), its audit row there or in
`loom.audit_outbox`, and owes only retirements: 8, its deleted decision's record, which
`decision.chain` still serves until it is retired; 16, the vectors of the version it
replaced, which search still finds until they are retired (for a `high` row, its fence
hides the served model's vectors meanwhile). One out of attempts is not retried; its
`last_error` in `loom.memory_deliveries` holds the error's type and its ClickHouse code,
HTTP status or Postgres SQLSTATE, never its text, which may quote the memory. Until it is
retried or released, one that still owes its memory row (`targets` holds 1) and has a
payload to send starts every `graph_relink` sweep no later than its commit, so each sweep
reads every row written since then
([delivery](../architecture/storage-authority.md#delivery)). While one owes its memory row
or search document (`targets` holds 1 or 2) and its revision is its key's live head, a
`memory.search` of its namespace answers with `memory.search: writes_parked` in `degraded`;
a search with a time field does so for any revision that owes its memory row (`targets`
holds 1) and whose payload is not cleared
([search](../architecture/storage-authority.md#search)). Once what refused them is fixed,
`loom deliveries release --apply` makes the parked deliveries due again with their
attempts at 0 (`--org`, and `--namespace` with it, narrow it; without `--apply` it counts
them). It leaves out the deliveries `loom reconcile` holds, which it releases itself, and
those whose payload was cleared (below).

A publish that ends its process (out of memory on a huge value) counts as an attempt when a
lane takes its claim over (`last_error` `stopped mid-publish`): at the limit the revision is
parked, or, when all it still owes is its search document, gets a stub the embedding worker
fills.

A send that ClickHouse does not answer by its deadline counts nothing unless the revision
was sent alone and ClickHouse took other rows meanwhile, from any process (a namespace write
stamp raised since the send started; `last_error` `no answer to a send of this row alone
while other inserts landed`), so a ClickHouse that is down or hangs every insert parks no
revision ([delivery](../architecture/storage-authority.md#delivery)).

One parked with `last_error` `payload cleared, nothing to send` is a version whose
payload the [payload clearing](../architecture/storage-authority.md#payload-clearing)
pass cleared and that a later version of its key has replaced: ClickHouse serves the
key's head, and that version's content is gone (a restore that skipped the
[runbook](backup-and-recovery.md#the-postgres-journal-and-a-clickhouse-restore)). Its
audit row is not sent again either: it stays in the revision's `audit` in
`loom.memory_revisions`. Retrying the delivery cannot succeed; once noted, delete its row:

```sql
DELETE FROM loom.memory_deliveries
WHERE lease_until = 'infinity' AND last_error = 'payload cleared, nothing to send';
```

The knowledge delivery worker publishes one delivery at a time, each retirement its own:
up to two inserts per delivery and `LOOM_PG_DELIVERY_BATCH_ROWS` deliveries a pass,
within one `LOOM_PG_DELIVERY_LEASE_SECONDS` lease, which on a backlog usually ends the
pass first. A pass the lease's end cuts short releases the rest uncounted, and the next
pass takes them.

`parked_knowledge_deliveries` counts knowledge documents committed in Postgres whose
`loom.documents` row ClickHouse refused `LOOM_PG_DELIVERY_MAX_ATTEMPTS` times: the head
serves `knowledge.get` and search, which leaves out the older version's chunks that
ClickHouse reads as live until the delivery's retirement runs
([knowledge search](../architecture/storage-authority.md#knowledge-search)). A parked
delete's retirement runs before its row: `knowledge.get` answers it deleted, search
serves none of its chunks, and `knowledge.restore` answers 503 while a publication of the
source may still land: until the delivery lands, and for the insert bound after. The
originals sweep keeps the original a parked live document names, and so does the erasure
of a user other than its writer. Its `last_error` in `loom.knowledge_deliveries` holds
the error's type and code. A delivery of a scope an older build erased during a rolling
upgrade is not retried: run that erasure again first ([rolling
upgrades](../architecture/rolling-upgrades.md)). This statement retries one:

```sql
UPDATE loom.knowledge_deliveries SET attempts = 0, lease_until = now() WHERE …
```

`parked_audits` counts the rows of `loom.audit_outbox` that ClickHouse refused as many
times, left there with their `last_error`: an erasure's audit rows, and those a claim
deferred because the holder it replaced may still insert them. This statement retries
one:

```sql
UPDATE loom.audit_outbox SET attempts = 0, due_at = now() WHERE …
```

An audit row retried by the `loom.memory_deliveries` or the `loom.audit_outbox` statement
keeps the time of its first commit, in a window the audit verifier may have passed: its
publisher queues that window to be verified again
([verifier](../features/observability/audit.md#the-verifier-worker)).

## A ClickHouse replica that does not answer

On a replicated ClickHouse a write is published once every replica of the cluster
`LOOM_CH_CLUSTER` names shows it
([confirmed publication](../architecture/storage-authority.md#confirmed-publication)). A
listed replica that is down or unreachable fails every confirm: the publication lanes clear
their sends with unconfirmed markers, their sweeps delete none, and
`loom.pg.unconfirmed_oldest_age_s` grows. On self-managed replicas a search of a namespace
that holds markers waits `LOOM_PG_PROJECTION_WAIT_MS`, then answers 503 `PROJECTION_BEHIND`
with `a replica the cluster lists did not answer in time`, or with
`not on every replica yet` when a replica hangs and the wait ends before the confirm fails.
A search that answers 503 after a failed confirm logs one warning with its ClickHouse error
code; the lanes log `unconfirmed markers not swept`. A rolling restart of the ClickHouse
servers does the same while each one is down. On SharedMergeTree a search with markers reads
sequentially instead, and waits on no replica.

To serve searches while a replica is out:

1. Take it out of the load balancer, so no read reaches it.
2. Remove it from the cluster's `remote_servers` entry on every ClickHouse server, which
   reloads the file without a restart. A confirm reads the cluster's list each time, so
   searches and sweeps confirm on the other replicas from then on.
3. Once it is back and has caught up (`system.replicas`: `queue_size` and `absolute_delay` 0
   for the `loom` tables), list it again, then return it to the load balancer.

While the list holds fewer hosts than `loom.memory` has replicas, a Loom process that starts
refuses to boot ([what the boot checks](#what-the-boot-checks)); drop a replica gone for
good from Keeper (`SYSTEM DROP REPLICA`) instead. A Replicated database's own cluster always
lists every replica of the database, so taking one out this way needs `LOOM_CH_CLUSTER` to
name a `remote_servers` cluster of the same replicas.

## Vacuum and wraparound

Loom sets no autovacuum cost parameters on any table: every table stays in the shared
cost balance at the server's `autovacuum_vacuum_cost_limit` and
`autovacuum_vacuum_cost_delay` (on a managed service, its server parameters). Raising
them raises the WAL rate of each index vacuum pass, and every Loom commit runs with
`synchronous_commit` on and waits for the standby to flush past the WAL queued before
it: size them against the cell's WAL and replication budget, and raise them only when
the dead-tuple gauges show a table vacuum does not keep up with
([monitoring](monitoring.md#retention-sweeps)). The queues and swept tables vacuum by a
fixed count of 1000 dead rows.

Each idempotent request commits at least twice on `loom.idempotency`, so a busy cell
passes `autovacuum_freeze_max_age` (200,000,000 by default) about daily and every table
of the database, `memory_revisions` included, takes an anti-wraparound vacuum that often.
Postgres stops taking writes when the database's transaction id age nears 2^31. The
retention workers read the ages (`loom.pg.database.xid_age`, `mxid_age`,
`loom.pg.table.xid_age`), and `LoomTransactionIdWraparound` fires above 1,000,000,000; a
healthy database stays under about 400,000,000 at the default freeze age. They also read
what holds the xmin horizon (`loom.pg.database.oldest_xmin_age` by `holder`), and
`LoomXminHorizonHeld` fires above 10,000,000: a long transaction, an inactive replication
slot or a forgotten prepared transaction stops vacuum from removing dead rows in every table
and, held long enough, from freezing. End the transaction, drop or advance the slot, or
commit or roll back the prepared transaction. A running VACUUM and a logical walsender are
not counted. These transaction id reads need no grant beyond the server's role.

## Long transactions

A snapshot held on the primary (an open transaction, a prepared one, or the `xmin` of a
replication slot or of a standby's feedback) keeps vacuum from removing the dead rows of the
delivery queues, and the publication lanes' claims read past them and slow down as it ages.
The retention workers read the oldest one's age in seconds
(`loom.pg.database.oldest_snapshot_age_s` by `holder`), and `LoomSnapshotHeld` fires past 60
seconds ([alerts](alerts.md#loomsnapshotheld)). A session is timed from its `xact_start`,
which Postgres shows for another role's session only to a role with `pg_read_all_stats`:
grant it to Loom's role (`GRANT pg_read_all_stats TO <role>`), or another role's open
transaction reads as no snapshot held. The boot warns when the role lacks it. Keep these
guards on the cell's primary:

- Every role that connects to the database has a transaction bound, on Postgres 17 and newer
  `ALTER ROLE <role> SET transaction_timeout = '60s'`, on Postgres 16
  `ALTER ROLE <role> SET idle_in_transaction_session_timeout = '60s'`, which bounds only the
  time a session sits idle in a transaction. Each applies to the role's new sessions. The
  roles Loom's servers, workers and commands connect as (`LOOM_PG_DSN`, for `loom migrate`
  and `loom cell attach` too) are left out: an erasure page or a migration's index build
  runs past 60 seconds. `LoomSnapshotHeld` reports such a transaction; nothing ends it.
- Analytics, `pg_dump` and a replication tool's initial snapshot run against a replica or a
  restored copy, never the primary: ClickHouse already holds the copies analytics read.
- Standbys and read replicas run with `hot_standby_feedback = off`, so a query on one holds
  no snapshot on the primary.

## Rolling upgrades and rollback

Every replica must run a build that records the authority. A deployment of the
Postgres authority does not roll back to a build without it: such a build reads no
record and writes `loom.memory` directly ([rolling upgrades](../architecture/rolling-upgrades.md)).

## Backup

Back up Postgres with the provider's or the manager's tooling, and ClickHouse with its
own. A restore is of one store, followed by `loom reconcile`, which runs again in it
what the other records past the restore point ([restoring one
store](backup-and-recovery.md#restoring-one-store)). A Postgres from another deployment
refuses to start. `scripts/ops/backup_drill.sh --postgres` times a dump and restore of a
restored copy of a cell's Postgres
([the backup drill](backup-and-recovery.md#the-portable-dump)).
