# Alerts

The Helm chart ships alert rules for the Prometheus Operator, one `PrometheusRule` named
`<release>-alerts`, when `alerts.prometheusRule.enabled` is set, for a deployment that
exports Loom's metrics over OTLP into Prometheus ([kubernetes](kubernetes.md#alert-rules)).
Each section below is one rule's runbook: what it means, the first step, and where to look
next. The [telemetry](../features/observability/telemetry.md) page lists the metrics they
read. [What to alert on](monitoring.md#what-to-alert-on) gives each rule's signal, and its
[Watch](monitoring.md#watch) table the signals no rule reads, each with the reason.

## How the rules read Loom's metrics

- **Series names.** The rules use the names Prometheus's OTLP receiver gives by default
  (`UnderscoreEscapingWithSuffixes`): dots become underscores, a unit adds its suffix (`s`
  gives `_seconds`, `ms` `_milliseconds`, `By` `_bytes`, a braced unit such as `{entry}`
  nothing), a gauge of unit `1` ends in `_ratio`, a counter in `_total`, and a histogram
  gives `_bucket`, `_count` and `_sum`. So `loom.process.open_fds` is
  `loom_process_open_fds_ratio` and `loom.pg.oldest_pending_age_s` is
  `loom_pg_oldest_pending_age_s_seconds`. A receiver set to another translation stores
  other names, and the rules then match nothing.
- **One release, one job.** The receiver sets `job` to `loom/<service.name>`. The chart
  sets each pod's `LOOM_OTEL_SERVICE_NAME` to `otelServiceName`, by default
  `<fullname>.<namespace>`, and every selector and every alert carries that job, so
  releases that share a Prometheus never mix their series or their alerts. A deployment
  outside the chart exports `service.name` `loom` unless `LOOM_OTEL_SERVICE_NAME` says
  otherwise; rules copied from the chart then select the job `loom/<that name>`.
- **No tenant label.** No rule groups or matches by an org, a namespace or any other
  caller's value: one shared cause pages once, not once per tenant. The per-tenant
  drill-down each section names is where a tenant's share shows.
- **Readings every process exports alike** (fleet counts, backlogs, sweep and database
  readings) are read with `max`, never `sum`; per-process readings (pools, descriptors)
  are read by `instance`, the process's `service.instance.id` (`host:pid`).
- **A booting release stays quiet.** A process exports `loom.process.open_fds` within one
  export period of starting, before its startup probe passes, so LoomTelemetryAbsent holds
  15 minutes for a new release's pods to be scheduled, pull their image and export once. A
  rule that fires on a missing reading fires only while the release exports
  `loom.process.open_fds` and also exported it a startup probe's budget ago
  (`probes.startup.periodSeconds` times `failureThreshold`, 15 minutes by default), so a
  release that exports nothing pages once, as LoomTelemetryAbsent.
- **Groups.** `requests`, `objectives`, `clickhouse`, `process`, `workers`, `code-tiers`,
  `vector-index`, `auth`, `retention` and `meter` always render; `postgres` and `delivery`
  render with `postgres.host`, under the Postgres memory authority. The thresholds are
  starting values: the ones the chart takes from `alerts.prometheusRule` state their formula
  in `values.yaml`.
- The usage meter's rules (the `meter` group) cover server and worker processes. A `loom`
  command exports no metrics: its lost meter increments are in its own ERROR line
  ([billing](billing.md#what-can-be-lost)).
- The HyperDX and ClickStack alerts in `deploy/dashboards` are separate from these: each
  names the rule it mirrors or is a [Watch](monitoring.md#watch) row.

## LoomInstanceBackendUnavailable

One pod answers more than 20% of its requests with 503 `BACKEND_UNAVAILABLE`, at least 5
in 10 minutes, and four times the share of the other pods: its own path to ClickHouse is
broken (its node, its DNS), not ClickHouse. The rule takes the pod from the host part of
`instance` (`host:pid`) and adds up its web workers, which share that path and fail
together. A ClickHouse outage raises every pod's share together, so this rule stays quiet
and LoomServerFaultFastBurn fires instead; with one replica it never fires.

First step: the alert's `pod`, its log for the ClickHouse error, and `GET /v1/health` on
that pod. Restarting it moves it off the broken path; if the next one fails the same way,
look at the node.

## LoomSliRollupMissedRows

`loom.sli.rollup_missed_rows` reads above its low of the last 30 minutes: more request rows
reached the ledger after the SLI rollup's mark had passed them. Their insert committed more
than 70 seconds after ClickHouse took the rows, so `loom_telemetry.sli_minute` never counts
them, and `ops.incidents` and the SLO dashboards undercount those minutes; the objective
rules read Prometheus's request counters, not the rollup. The storage probe counts the rows
of the last day every five minutes on the workers-lease holder, so a count holds for a day
after its rows and falls as they leave the day. Against the 30-minute low, new missed rows
fire while older ones leave, and rows leaving alone do not.

First step: the slow ledger inserts in `system.query_log` around those minutes, the
`INSERT`s into `loom.agent_events` that ran over 70 seconds, and the ClickHouse server that
ran them. A small count can be left alone. A refold of the rollup counts the rows, but it
truncates `sli_minute`, which keeps 400 days, and reads back only the last 31 days of the
ledger: back up `loom_telemetry` first or lose the older minutes, and expect the newest
minutes to read empty for the 12 hours it runs
([the SLI rollup's database](../architecture/clickhouse.md)).

## LoomLatencyBudgetFastBurn

Over the last hour and the last 5 minutes, more than 14.4% of one SLO class's `ok` requests
ran past their op's latency budget, with at least 20 `ok` requests in the hour: the class
spends 2% of the [latency objective](monitoring.md#request-objectives)'s 30-day error
budget an hour, against the 1% of requests over budget the objective allows. It is a
warning: no production deployment has confirmed the op budgets.

First step: the class's ops by their over-budget rate, with the alert's job and class:

```promql
sum by (loom_operation) (rate(loom_requests_total{job="loom/<name>",
  loom_slo_class="<class>", loom_status_class="ok", loom_over_budget="true"}[1h]))
```

Then the slow op's request rows in `loom.agent_events` with `latency_ms > budget_ms`: the
work keys in their `args` (`out_ch_elapsed_ms`, `out_ch_share_wait_ms`, `out_pg_wait_ms`)
say where the time went, and `log_comment` in `system.query_log` names the op's slowest
statements ([query attribution](monitoring.md#logs-traces-and-query-attribution)).
`POST /v1/admin/budget.violations` gives the same requests per namespace, sampled. A Loom
far from its ClickHouse misses every budget by the round trip:
`LOOM_LATENCY_BUDGET_MULTIPLIER` scales them.

## LoomLatencyBudgetSlowBurn

Over the last 6 hours and the last 30 minutes, more than 6% of one SLO class's `ok`
requests ran past their op's latency budget, with at least 20 `ok` requests in the 6 hours:
the class spends 5% of the latency objective's 30-day error budget in 6 hours. A steady
regression rather than an incident.

First step: as for LoomLatencyBudgetFastBurn, over `[6h]`.

## LoomServerFaultFastBurn

Over the last hour and the last 5 minutes, more than 1.44% of requests failed on the
server, with at least 5 failures in the hour: 2% of the 99.9% objective's 30-day error
budget an hour. The share is the [server-fault ratio](monitoring.md#server-fault-slo),
which counts server-class requests, bearers refused because the revocation list is not
loaded, and requests a process refused before any route ran. A pod whose ClickHouse fails
stays in rotation and answers 503 `BACKEND_UNAVAILABLE`, so a ClickHouse outage shows here.

First step: `GET /v1/health` on a pod names the failing dependency. Then the server-class
codes, with the alert's job:

```promql
sum by (loom_error_code) (
  rate(loom_request_errors_total{job="loom/<name>", loom_status_class="server"}[1h]))
```

and `loom_process_refusals_total` by `loom_error_code` for a process that refuses everything
(`CONFIG_DRIFT`, `AUTH_UNAVAILABLE`). A planned model change refuses with
`MODEL_CHANGE_IN_PROGRESS` and fires both server-fault burns: silence
`alertname=~"LoomServerFault(Fast|Slow)Burn"` from its start until 30 minutes after it ends,
when the slow burn's short window no longer holds its refusals.

## LoomServerFaultSlowBurn

Over the last 6 hours and the last 30 minutes, more than 0.6% of requests failed on the
server, with at least 5 failures in the 6 hours: 5% of the 99.9% objective's 30-day error
budget in 6 hours.

First step: the server-class codes, as for LoomServerFaultFastBurn, over `[6h]`; a code
that stands out is a dependency failing now and then. A planned model change fires this
alert too, up to 30 minutes after it ends: silence it with the fast burn.

## LoomClickHousePoolSaturated

A process has had statements waiting for a ClickHouse pool slot for 10 minutes and refused
some with 503 `OVERLOADED`: it runs out of connections.

First step: the process's `loom_ch_pool_in_use_ratio` against its pool size, and
`system.processes` on ClickHouse for slow statements tagged with its workers or ops
([query attribution](monitoring.md#logs-traces-and-query-attribution)). Slow statements
hold the slots; otherwise the traffic is past the pool, and more web replicas spread it.

## LoomSearchScanPoolHeld

Under the Postgres authority, at least 80% of the cell's pool of search scan slots
(`LOOM_MEMORY_SEARCH_CELL_POOL_SLOTS`) has been held for 5 minutes. An org claims the pool
only once its own slots (`LOOM_MEMORY_SEARCH_ORG_VECTOR_SLOTS`) are all held, so one or a
few orgs search well past their own share; once the pool is full their searches wait for a
slot or answer 429 `RATE_LIMITED`, while orgs within their own slots are not refused
([search cost per tenant](../architecture/failure-and-recovery.md#search-cost-per-tenant)).

First step: the orgs holding the pool, from the cell's Postgres:

```sql
SELECT holder_org, count(*) AS held
FROM loom.org_scan_slots
WHERE org = '' AND held_until > clock_timestamp()
GROUP BY holder_org ORDER BY held DESC;
```

An org that holds most of the pool for long searches past what the cell was sized for: hold
it to its own request cap ([set one org's request
cap](cell-administration.md#set-one-orgs-request-cap)), or place it on a cell with room. A
pool held by many orgs at once means the cell as a whole is past its peak ([scan
slots](cell-administration.md#size-a-cells-search-scan-slots)).

## LoomTelemetryAbsent

No process of this release has exported `loom.process.open_fds` for 10 minutes, and the
rule holds 15 minutes. Every process exports it each period whatever its traffic, so the
release is down, its OTLP export fails, or its pods export under another `service.name` than
the rules select. A new release, or one whose job changed with `otelServiceName`, exports
nothing until its pods are scheduled, pull their image and export once.

First step: the pods' state, then a pod's log for the OTLP exporter's errors and its
`LOOM_OTEL_EXPORTER_OTLP_ENDPOINT`, and the job the receiver shows for its series.

## LoomFileDescriptorsHigh

A process holds more than half its soft file-descriptor limit for 10 minutes. A count that
keeps rising is a leak; at the limit every new connection and file open fails with
`EMFILE`.

First step: the process's `loom_process_open_fds_ratio` over a day. A steady rise points
at a leak: `ls -l /proc/<pid>/fd` in the pod shows what is open. A level count near the
limit needs a higher limit for the container.

## LoomWorkerFailing

A supervised worker failed three passes in a row; the supervisor logs
`<worker>: DEGRADED`. A streak counts passes, so an hourly worker fires on its third failed
pass. A process that loses the workers lease exports a streak of 0 from then on, so the
new holder's passes decide.

First step: `/v1/admin/workers.status` (a platform admin's token) names the worker's last
pass, the process that ran it and its error
([worker status](monitoring.md#worker-status),
[troubleshooting](troubleshooting.md#a-worker-fails-every-pass)).

## LoomWorkerFailingOften

A worker failed at least 5 passes in 30 minutes, over half of its passes, without three
in a row: a frequent worker failing on and off, whose streak keeps resetting.

First step: the worker's passes in `/v1/admin/workers.status` and its log lines, which
name the errors; an intermittent failure is often a timeout against ClickHouse or
Postgres at a busy hour.

## LoomAuditVerifyBehind

Audit rows older than four hours are not verified yet, for 30 minutes. The runbook is in
[monitoring](monitoring.md#audit-verifier-behind).

## LoomIntegrityInvariantBroken

One of the `loom.integrity.*` gauges that read 0 on sound data is above 0: the integrity
census, which walks every org on the workers-lease holder, found stored data that breaks an
invariant. The defect already happened and will not drain; the gauge holds until a repair
clears it, and drops within two walks of the repair. `graph_facts_unlinked`,
`divergent_entities`, `tombstone_status_drift`, `active_past_valid_to` and
`orphan_graph_namespaces` are left out: they read above 0 on ordinary data ([integrity
invariants](monitoring.md#integrity-invariants)).

First step: the gauge that reads above 0, then its repair in the
[integrity table](monitoring.md#integrity-invariants).

## LoomCodeTiersFailing

Many entries of one code-index tier fail for a cause the operator owns or may own, across
several orgs: a host, the egress path, a git proxy credential or an indexer image. The
ratio and floors are the chart's `codeTier*` values
([when a tier fails](code-index-operations.md#when-a-tier-fails)).

First step: the code plane dashboard's failing-tiers tile splits the entries by kind and
owner. Per tenant, `/v1/health` (`code_tier_failing`) and `code.repos` `tier_health` give
each entry's fix.

## LoomCodeTiersFailingRose

More entries of a tier fail for an operator-side or shared cause than an hour ago, by at
least the chart's rise ratio of the tier's entries, across several orgs: a new correlated
failure.

First step: as for LoomCodeTiersFailing; the kind that rose names the cause.

## LoomCodeTiersFailingFarBehind

Many entries of a tier fail and are also at least `LOOM_CODE_TIER_FAILING_ERROR_LAG_COMMITS`
behind their fetched tip, so what the tier answers is far from the branch.

First step: as for LoomCodeTiersFailing.

## LoomCodeTiersBehind

Many measured entries of a tier trail their branch by more than
`LOOM_CODE_STALE_AFTER_COMMITS`, with no failure recorded: the tier's worker stopped or
falls behind its entries.

First step: the tier's worker in `/v1/admin/workers.status`; `code.status` gives one
entry's lag.

## LoomCodeTierLagsUnmeasured

Many entries of a tier have no known lag: the ingest pass has not fetched them within two
of its passes. It falls behind its entries, their fetches fail, or nothing runs it.

First step: the `code_ingest` worker in `/v1/admin/workers.status`.

## LoomCodeTierSweepHigh

One sweep of a compiler tier on one process, over the entries that ran in the last 7 days,
takes more than 3.5 hours for 8 hours: each of those entries waits that long between runs
of the tier.

First step: in Postgres mode, raise `workers.replicaCount`; each workers pod runs the
entries it owns ([entry shards](code-index-operations.md#entry-shards)). ClickHouse-only,
one process runs every entry: lower the tier's work with its `LOOM_CODE_SCIP_*` settings.

## LoomCodeMirrorClaimFilling

The bytes used on a workers pod's mirror disk plus the most that one other workers pod would
hand it, were that pod lost, pass 80% of the disk, for 30 minutes. A peer's share counts the
checkouts and build output that move with its mirrors.

First step: grow the pod's claim ([the workers claims](kubernetes.md#the-workers-claims))
or add workers pods, which take entries from every pod.

## LoomMemoryCodeLinksBehindRose

More repositories' memory links trail their indexed head than an hour ago: the memory link
pass fails, is cut or is skipped, so memories keep the link states of older commits.

First step: `/v1/health` (`memory_links_behind`) names the cause, and the
`memory_code_links` worker's partial failures name the repositories.

## LoomCodeContentDrift

More entries than the chart's floor and share of the ingest tier's entries have more
stale paths than one reconcile pass heals (`LOOM_CODE_RECONCILE_HEAL_PER_PASS`), for 3
hours: content drifts faster than the hourly reconcile repairs it, or the heal fails, so
positional answers (`code.symbol` lines, `code.enclosing`) are wrong for those files.
Every tier lag can read 0 meanwhile, since a watermark counts commits walked, not rows
refreshed.

First step: the `code_ingest` worker's log for a failing heal.
`loom code reconcile --namespace NS` lists an entry's stale paths and `--heal`
re-ingests them ([repairs](code-index-operations.md#repairs)). Heals that succeed and
still fall behind need a larger `LOOM_CODE_RECONCILE_HEAL_PER_PASS`.

## LoomVectorIndexCacheTooSmall

A vector index build failed with `cache_too_small`: the graphs of the ready indexes and
this one would fill more than 80% of ClickHouse's `vector_similarity_index_cache_size`,
and a graph the cache cannot hold is loaded again by every read. `index` names the index
table: for `chunk_vectors` the document namespace's searches rank by the exact scan
meanwhile, correct and slower; no memory search reads `memory_vectors`. The worker takes
the check again on each pass and builds the index once it fits, so the alert holds while
the cache stays too small.

First step: the build row in the index's state table (`loom.chunk_vector_state`,
`loom.memory_vector_state`) carries both figures, `graph_bytes` and `cache_bytes`. Raise
`vector_similarity_index_cache_size` on every replica
([document vector index](deployment.md#document-vector-index)); a document namespace set
back to `brute_force` gives its graph's room to the others.

## LoomDocumentIndexCacheMisses

On one ClickHouse replica, the document searches of the last 10 minutes (the statements
that read `loom.chunk_vectors`, outside the workers) missed the vector index cache more
often than `documentIndexCacheMissesPerRead` (0.5) per search, with at least 20 searches,
for 30 minutes: the document graphs do not stay in that replica's
`vector_similarity_index_cache_size`, so a search loads its graphs from disk again and
takes seconds instead of milliseconds. The census probe reads every replica's
`system.query_log` through `clusterAllReplicas` over `LOOM_CH_CLUSTER`, once a minute on
the workers-lease holder.

First step: the cache size and the graphs' bytes on that replica. The other replicas'
figures tell a replica whose cache was restarted or set smaller from one that is too
small for every graph ([document vector index](deployment.md#document-vector-index)).

## LoomAgentTrustSurging

`loom.auth.trusts_surging` reads above 0: a workload trust made
`LOOM_OTEL_TRUST_SURGE_AGENTS` (50) agents or more in the last
`LOOM_OTEL_TRUST_SURGE_WINDOW_S` (600 s), faster than a fleet grows: a leaked issuer key or
a runaway control plane.

First step: name the trust with the [drill-down query](monitoring.md#agent-trusts-surging)
and compare its `auth.agent_provisioned` audit rows (`audit.list` in its org) with the
agents its control plane started. If they differ, `loom bot disable --name <trust>` and
rotate the issuer's key.

## LoomSignupFlood

Self-service sign-ups created more orgs in the last hour than `signupOrgsPerHour` (500),
faster than any real onboarding: a scripted sign-up across many mailboxes and domains. The
limits per address, mailbox and mail domain hold each sender, and nothing limits the
deployment as a whole.

First step: set `LOOM_SELF_SIGNUP_NEW_ORG=false` (a runtime override), which stops new
sign-ups at once and leaves every existing org serving, then list the new orgs with
`org.list(origin="self_service")`.

## LoomJitOrgFlood

Platform sign-ins created more personal orgs in the last hour than `jitOrgsPerHour` (500),
faster than any real onboarding: scripted sign-ins with many addresses the identity
provider verified. The limit per address holds each sender, and nothing limits the
deployment as a whole.

First step: set `LOOM_OIDC_JIT_ORG_MODE=fixed` and restart the first cell, which stops new
personal orgs and leaves every existing org serving, then list the new orgs with
`org.list(origin="jit")`.

## LoomRetentionRestampBehind

A table's oldest retention change is not on the rows written before it after two days.
The runbook is in [monitoring](monitoring.md#retention-restamp-behind).

## LoomRetentionHoldUnapplied

A lengthened namespace or org default has been missing from a table's installed TTL for
10 minutes, so its rows can expire by the shorter value they carry. The runbook is in
[monitoring](monitoring.md#retention-restamp-behind).

## LoomRetentionTtlUnapplied

The reconcile pass has not installed a table's planned TTL for 30 minutes. The runbook is
in [monitoring](monitoring.md#retention-restamp-behind).

## LoomDocumentPurgeBehind

The oldest document removed for privacy has waited more than 6 hours for its purge, for
30 minutes (gauge `loom.knowledge.purge.lag_s`). The `knowledge_document_purge` worker
deletes every version and copy of a removed document within 24 hours, and runs again
`knowledge_document_purge_behind_interval_seconds` (30 s) after a pass that left work.

Three causes: an unfinished mutation of a purged table (another writer's, or the purge's
own postings delete), which ends each pass early; purge batches slower than 60 s, so a
pass handles fewer than 12 of them; a record whose residue never reads clean, which the
worker counts as `left` and retries every pass.

First steps: `system.mutations` for unfinished mutations on the `loom` tables, and the
worker's `last_outcome` in `loom workers status`: `stopped` names `mutations` or
`deadline`, and `left` counts the records that did not read clean.

## LoomDocumentPurgeStalled

A privacy removal has waited more than 12 hours for its purge, for 30 minutes: half of
the 24-hour bound is gone and the vector copies still have to leave. The causes and
first steps are those of LoomDocumentPurgeBehind.

## LoomErasureCompactionBehind

No compaction pass without a failed mask has run for more than two hours past
`LOOM_ERASURE_COMPACTION_INTERVAL_HOURS`, so rows a lightweight delete masked, erased ones
among them, may still be in a table's parts and in every backup taken of them, and the
receipts of the erasures whose saga deletes from that table wait for `storage_clear_at`. The
gauge reads the interval each time the worker looks, so a changed interval needs no change
to the alert.

The `erasure_reclaim` worker runs the compaction pass on the process that holds the workers'
lease, which alone reports the gauge ([the compaction
pass](../features/memory/retention-and-erasure.md#the-compaction-pass)). Read its passes in
`workers.status`:

- Partial passes: a table's mask failed, and the pass's first failed leg names the table
  (`mask of <table>`). A ClickHouse error there is the mask's own, or a server of the
  cluster that still did not answer 90 minutes into the pass (a replica of the Replicated
  database, or of `LOOM_CH_CLUSTER` elsewhere), and "the mask stopped before it finished"
  means it was killed. "A mask sent before the last pass still runs on this table" means a
  mask, or a mutation it waits behind, has not finished in an interval: find it in
  `system.mutations` (`is_done = 0` and its `latest_fail_reason`) and fix its cause, or
  kill it.
- Passes that fail or time out before the end of their tables: the error is on the pass's
  row and in the worker's log. On a Replicated database, code 497 ("Not enough
  privileges") from a remote replica means the user of the database's cluster lacks the
  grants of step 4 in [replicated MergeTree
  tables](deployment.md#replicated-mergetree-tables).

A mask still running when the pass stops waiting, 90 minutes in, is not a failed leg, and
neither is a younger mask still running when a table's turn comes: the mask goes on after
the pass, and the worker stamps the receipts it clears once it has finished.

## LoomPostgresPoolSaturated

A process uses 90% or more of its pooled Postgres connections for 10 minutes. Requests
that find no free connection wait, then answer 503 `OVERLOADED`.

First step: `GET /v1/health?include=postgres` on the pod, and `pg_stat_activity` for long
transactions from its host. Slow statements hold the connections; otherwise the pool is
too small for the traffic ([connection budget](postgres.md#connection-budget)).

## LoomPostgresOverloaded

Waits for a pooled Postgres connection or a dedicated session of one `kind` ran out for 5
minutes running, and the requests answered 503 `OVERLOADED`.

First step: as for LoomPostgresPoolSaturated, for the pool or session class `kind` names.

## LoomSweepBehind

A retention sweep's backlog has been older than `sweepBehindSeconds` (900 s) for 15
minutes: caught up it reads about one pass and its interval. The runbook is in
[monitoring](monitoring.md#retention-sweeps).

## LoomSweepRescanStale

A retention sweep has not completed a walk from the head of its index in twice
`LOOM_PG_SWEEP_RESCAN_SECONDS`: rows below its cursor go uncollected, usually because the
rescans fail under a held vacuum horizon.

First step: `rescans_failed` and the noted failures on the worker's passes in
`/v1/admin/workers.status`, then LoomXminHorizonHeld.

## LoomSweepReadingsStopped

No process has read a table's sweep backlog in twice `LOOM_PG_SWEEP_RESCAN_SECONDS`, or
none exports the reading while the release exports its telemetry: the backlog reads
fail, or no retention pass runs.

First step: the `backlog of ... not read` warning in the `pg_retention_sweep` and
`knowledge_pg_retention_sweep` workers' logs, then their status.

## LoomPostgresStatsReadingsStopped

No process has read the vacuum statistics for 5 minutes, or none exports the reading
while the release exports its telemetry: the read fails, or no retention pass starts.

First step: the `vacuum statistics not read` warning in the retention workers' logs, then
their status.

## LoomTableBloat

A swept table has had more than 10,000 dead rows, over a fifth of its rows, for 30
minutes: vacuum is not keeping up with it.

First step: `pg_stat_progress_vacuum`, LoomXminHorizonHeld, then the autovacuum cost
parameters ([Postgres operations](postgres.md#vacuum-and-wraparound)).

## LoomTransactionIdWraparound

The database's, or a swept table's, oldest unfrozen transaction or multixact id is a
billion old: freezing is falling behind toward the 2^31 limit at which Postgres stops
taking writes.

First step: [Postgres operations](postgres.md#vacuum-and-wraparound).

## LoomXminHorizonHeld

A `holder` has kept the database's vacuum horizon more than 10 million transactions back
for 5 minutes; while it does, vacuum removes no dead row in any table.

First step, by `holder`: `pg_stat_activity` (`backend_xmin`, `xact_start`, `state`) for
`backend`, `pg_replication_slots` (`xmin`, `active`) for `replication_slot`, or
`pg_prepared_xacts` for `prepared_xact`.

## LoomSnapshotHeld

A `holder` has held the oldest snapshot on the Postgres primary for more than 60 seconds, by
the holders of LoomXminHorizonHeld: a session's open transaction or a standby's feedback
(`backend`), a replication slot's xmin (`replication_slot`), or a prepared transaction
(`prepared_xact`). A session is timed from its `xact_start`, which Postgres shows for
another role's session only to a role with `pg_read_all_stats` (the boot warns when Loom's
role lacks it); a prepared transaction from its prepare; a standby's or a slot's xmin from
the first retention pass that found it behind every running transaction, so it starts again
at 0 when the workers move. While it does, vacuum leaves the dead rows of the delivery
queues, and the publication lanes' claims read past them and slow down.

First step, by `holder`: for `backend`, the session in `pg_stat_activity` with the oldest
`xact_start` among those with a `backend_xmin` (`usename`, `application_name`, `state`,
`query`), then end it with `pg_terminate_backend(pid)` unless it is Loom's own and about to
finish, or a standby's walsender in `pg_stat_replication` (`backend_xmin`): a standby
running with `hot_standby_feedback` on; for `replication_slot`, `pg_replication_slots`
(`xmin`, `active`): a slot whose consumer stopped; for `prepared_xact`, `pg_prepared_xacts`,
committed or rolled back by its owner. The standing guard is the role setting in [Postgres
operations](postgres.md#long-transactions).

## LoomSyncStandbysDropped

A process's lane check read an empty `synchronous_standby_names` under
`LOOM_PG_DURABILITY=synchronous`: the HA manager dropped the synchronous requirement, and
the primary alone acknowledges commits. A failover now can lose writes Loom already answered
and published.

First step: the HA manager's or the service's state of the standbys, then restore the
requirement. Until it is back, any failover follows the [failover
runbook](backup-and-recovery.md#after-a-postgres-failover).

## LoomJournalPartitionRefused

No memory journal partition has been added for at least 6 hours: the partitions run less
than 42 of their 48 hours ahead, or no process has read them in the last 6 hours. A
caught-up journal holds the current hour and the 48 after it, so it runs between 48 and 49
hours ahead, and with no partition added that falls a second each second: it reads under 42
hours 6 to 7 hours after the last add. The worker's DDL is refused pass after pass by its
100 ms lock timeout, its reads fail, or it does not run. It retries every 10 seconds, so
commits still have hours of partitions.

First step: the `pg_journal_partitions` worker's status in `/v1/admin/workers.status`. With
no reading, whether a process holds the workers lease and runs the worker, and the errors of
its passes. Otherwise its `journal partition ... a lock was not taken` warning, which names
the partition, then what holds it, and end that transaction: a lock on `loom.memory_journal`
or the partition (`pg_locks` joined to `pg_stat_activity` on `relation`: a DDL, a manual
`VACUUM` or `ANALYZE`, an index build, a `LOCK TABLE`), or, when the partition's detach is
pending (`pg_inherits.inhdetachpending`), the oldest snapshot, which its `DETACH PARTITION
... FINALIZE` waits for, held by any long transaction on any table: LoomSnapshotHeld names
its holder, the session with the oldest `xact_start` in `pg_stat_activity`.

## LoomJournalPartitionsShort

The memory journal's partitions have run less than 24 hours ahead of the Postgres clock for
5 minutes: the partition worker is not adding them. A commit whose hour has no partition
fails.

First step: the `pg_journal_partitions` worker's status and passes in
`/v1/admin/workers.status`, then LoomJournalPartitionRefused.

## LoomJournalPastHorizon

The oldest memory journal partition's hour has ended more than 2 hours past the horizon
(`LOOM_PG_PAYLOAD_RESTORE_HORIZON_MINUTES`, by default twice
`LOOM_CH_BACKUP_INTERVAL_MINUTES` plus 60 minutes) for 5 minutes: the partition worker has
not dropped it. The journal keeps growing and every statement that does not name
`committed_at` plans one more partition.

First step: the `pg_journal_partitions` worker's status, then whether the partition still
holds rows (`SELECT count(*) FROM loom.<partition>`), which keep it. One that holds none
waits on its detach, which waits for every snapshot older than it: the oldest snapshot's
holder (LoomSnapshotHeld, the oldest `xact_start` in `pg_stat_activity`), or a lock on the
journal as for LoomJournalPartitionRefused.

## LoomSearchWaitDeadline

Reads that found earlier writes not yet in ClickHouse waited past
`LOOM_PG_PROJECTION_WAIT_MS` and answered 503 `PROJECTION_BEHIND`, for 5 minutes running
([pipeline SLOs](monitoring.md#pipeline-slos)).

First step: ClickHouse reachability, then `loom.pg.backlog` and the `pg_delivery` worker's
passes. The ops that waited, with the alert's job:

```promql
sum by (loom_operation) (increase(
  loom_pg_search_wait_ms_milliseconds_count{job="loom/<name>", outcome="deadline"}[5m]))
```

## LoomDeliveryBehind

The oldest pending memory delivery has been older than `deliveryOldestPendingSeconds` (2 s)
for a minute: writes are not reaching ClickHouse. A write's own flush lands within
`LOOM_PG_PUBLISH_INTERVAL_MS` and its insert, and the publication lanes take what a stopped
writer left once its lease ends, so a backlog this old for a minute means ClickHouse
refuses, hangs or does not answer the inserts, or no lane runs. Searches in namespaces that
owe rows answer 503 `PROJECTION_BEHIND` after `LOOM_PG_PROJECTION_WAIT_MS`; writes keep
committing.

First step: ClickHouse's health and its errors for `loom.memory` inserts, then `GET
/v1/health?include=postgres` (`postgres.backlog`) and LoomPublishLaneUnheld. Once ClickHouse
takes inserts again the lanes publish the backlog with no other step.

## LoomDeliveryParked

A delivery is parked for 5 minutes: ClickHouse kept refusing it, or a restore reconcile
holds it.

First step: the delivery's `last_error`, which says which
([storage authority](../architecture/storage-authority.md#delivery)), and
`parked_deliveries` in `GET /v1/health?include=postgres`.

## LoomDeliveriesIsolated

More than 100 owed memory deliveries have been sent alone (isolated) for 5 minutes: each
went unanswered in a send of its own while other inserts landed, which points to a
row-specific or partial ClickHouse failure rather than an outage
([delivery](../architecture/storage-authority.md#delivery)).

First step: the oldest isolated deliveries' `last_error`, then ClickHouse's errors for the
tables they owe:

```sql
SELECT org, namespace, seq, attempts, last_error FROM loom.memory_deliveries
WHERE isolate AND NOT settled ORDER BY lease_until LIMIT 20;
```

## LoomPublishLaneUnheld

A publication lane slot (`publish_lane/<i>` in `loom.leases`) has had no live row for more
than 20 seconds, twice its TTL, on some process's check: fewer than `LOOM_PG_PUBLISH_LANES`
lanes publish what writers left. Each process that runs background work keeps a presence row
(`publisher/<holder>`) and takes free slots up to its share of the lanes, counted over the
live presence rows; a slot stays free when a process whose presence row renews does not take
its share, because its checks fail.

First step: the logs of the processes that run background work for `pg_lanes: slots not
checked`, which names the Postgres error, and their rows in `loom.leases` (`SELECT name,
holder, renewed_at FROM loom.leases WHERE name LIKE 'publisher/%' OR name LIKE
'publish_lane/%'`): restart the holder with a presence row and fewer slots than its share.

## LoomUnconfirmedMarkersOld

The oldest unconfirmed marker the lanes' last sweeps read is older than 60 seconds: a
replica of the replicated ClickHouse has not shown a published row for a minute ([confirmed
publication](../architecture/storage-authority.md#confirmed-publication)). Searches in that
namespace wait for the marker, then answer 503 `PROJECTION_BEHIND`, or read sequentially on
SharedMergeTree.

First step: the oldest markers' tables and namespaces, then the replicas that
`LOOM_CH_CLUSTER` lists: `system.replication_queue` and `system.replicas` (`is_readonly`,
`absolute_delay`) on each.

```sql
SELECT tbl, org, namespace, marked_at FROM loom.memory_unconfirmed
ORDER BY marked_at LIMIT 20;
```

## LoomBacklogNotRead

No process has exported a delivery backlog reading for `backlogNotReadSeconds`, three
export periods, while the release exports its telemetry: the backlog read fails, no
delivery pass starts, or two passes start further apart than two export periods.

First step: the `backlog not read` warning in the `pg_delivery` and
`knowledge_pg_delivery` workers' logs.

## LoomMeterUnlanded

`loom.meter.unlanded_s` of one process has stayed above 600 s for 5 minutes: none of its
usage-meter flushes to `loom.usage_meter` has landed for ten intervals at the default 60 s
interval. Billing reads that process's totals late; it keeps them in memory, and loses them
if it stops before a flush lands.

First step: the process's log for `usage_meter: flush of … keys failed`, which names the
ClickHouse error. Then the insert path to ClickHouse from that process: its pool
(`loom.ch.pool.*`), the service's health, and `system.query_log` for inserts tagged
`usage_meter.flush`.

## LoomMeterLost

`loom.meter.lost_total` rose: usage-meter increments that never reached the table, so an
invoice built from it is short. `reason` says how:

- `final_flush`: the process's last flush, at shutdown or exit, failed or ran out of
  time. Its log has one `usage_meter: final flush failed` line per org with the process
  and the running total of each (day, meter) holding increments it had not landed. A flush
  that seemed to fail may have landed anyway: ClickHouse keeps an insert it received after
  the process stopped waiting.
- `dropped_day`: the process's clock went back across midnight, to a day whose totals it had
  already landed and dropped; the increment was refused rather than restarting that day's
  total from zero.

First step: for `final_flush`, the process's log just before the ERROR line. A
`usage_meter: final flush timed out after 5 s` WARNING means ClickHouse did not answer in
time; `usage_meter: flush of … keys failed` or `usage_meter: final flush could not run`
names the error; no line before it means the shutdown's own budget cancelled the flush.
Then the same ClickHouse checks as LoomMeterUnlanded, at the time the process stopped. For
`dropped_day`, the host's clock sync. Billing adjusts by the ERROR line
([billing](billing.md#what-can-be-lost)).

## LoomMeterNoOrgSpend

`loom.meter.unattributed_cost_nano_usd{reason="no_org"}` rose: a model call was made for no
org and was not the deployment's own, so its spend is billed to nobody.

First step: the ledger's cost rows with no org (`loom.agent_events` with `org` `-` or empty
and `upstream_cost_usd` above 0) name the operation or worker that made the call. A
background job must name the org of the rows it works on (`server.llm.customer.for_org`),
and a call for the deployment itself must run as `customer.system()`.

## LoomMeterUnadmittedRequests

`loom.meter.unmetered_requests{reason="no_admission"}` rose: a route answered requests `ok`
without going through the op gate's admission, so the usage meter bills none of them.

First step: the `ok` request rows of the alert's window in `loom.agent_events`, grouped by
`operation` and `transport`: the route that wrote them is one that authorizes outside
`gates.authorize` and must record its admission (`request_work`'s `admitted`) as the op gate
does.

## Related

- [Billing](billing.md)
- [Monitoring](monitoring.md)
- [Kubernetes](kubernetes.md#alert-rules)
- [Telemetry](../features/observability/telemetry.md)
