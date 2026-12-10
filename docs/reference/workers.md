# Workers reference

A worker is a supervised background loop: one pass function run on an interval
by the worker supervisor. Workers do the work a request should not wait for:
filling missing vectors, extracting entities, verifying the audit chain,
resuming interrupted erasures, ingesting code and tracker data. The table at
the end of this page is generated from the registry, so it lists every worker
the code at this commit declares.

## How workers run

```mermaid
flowchart LR
  R["registry.py _WORKERS rows"] -->|"enabled_workers()"| S["WorkerSupervisor"]
  L["leader lease (flock)"] -->|"held"| S
  S --> T1["task: worker A"]
  S --> T2["task: worker B"]
  T1 -->|"one row per pass"| WS["loom.worker_status"]
  T1 -->|"pass that spent or failed"| AE["loom.agent_events"]
  WS --> A["/v1/admin/workers.status"]
```

**Workers are rows.** `server/workers/registry.py` holds one `_Worker(...)` per
loop in `_WORKERS`: the name, the module that holds its `run_pass`, the settings
flag that switches it on (none means always on), the settings field that holds
its interval, and optionally a second required flag (`also_requires`), an idle
interval, a pass deadline, a first-pass hook and the tables it owns.
`enabled_workers()` turns the enabled rows into `WorkerSpec`s and imports a
worker's module only then, so a disabled worker's optional dependencies are
never loaded. Settings are read when the supervisor starts: a change to a
worker flag or interval takes effect on the next restart of the process that
runs the workers.

**One task per worker.** `WorkerSupervisor` (`server/workers/supervisor.py`)
starts one asyncio task per enabled spec and owns its loop:

- **Boot stagger.** The first pass waits `crc32(name) % interval` seconds (zero
  for intervals under 2 s), so the workers do not all query ClickHouse in the
  same boot tick. The hash is stable across processes and restarts.
- **First pass due.** A worker whose output is missing runs at once instead.
  The check is the worker's own `first_pass_due` hook, or the generic rule
  derived from its `owned_tables`: due when an owned table holds no row for a
  namespace in scope (`server/workers/first_pass.py`). The check is bounded at
  30 s and reads "not due" on any error.
- **Overdue.** A worker whose last recorded pass is older than its interval
  starts within a 300 s spread of boot instead of after its full stagger, so
  frequent restarts cannot keep pushing a daily pass back.
- **Deadline.** Each pass runs under a timeout: the row's `max_pass_seconds`,
  else four intervals clamped to between 60 s and 900 s
  (`default_max_pass_seconds`). A pass past its deadline is cancelled and
  counted as a failure. A second before it, a pass still running logs where its
  tasks wait, at WARNING
  ([a pass runs to its deadline](../operations/troubleshooting.md#a-worker-pass-runs-to-its-deadline)).
- **Failure and backoff.** A failed pass is retried after an exponential
  backoff of 1, 2, 4 … seconds, capped at 60 s. A pass cut at its deadline, or
  a worker whose interval is longer than its deadline (the daily and weekly
  ones), waits its full interval instead: a quick retry would spend the same
  database time again. From the third consecutive failure the supervisor logs
  `<worker>: DEGRADED — N consecutive failures` at ERROR and marks the worker
  degraded in the status registry.
- **Partial passes.** A pass that finishes while one of its legs failed
  (`pass_context.note_failure`) counts toward the failure streak. On a worker
  whose interval is longer than `LOOM_WORKER_PARTIAL_RETRY_S` (an hour), the
  next pass runs after that long, doubled for each further failing pass in a
  row, up to the interval. A failed leg of such a worker is retried after an
  hour, and a leg that keeps failing reaches its third failing pass, and
  DEGRADED, about three hours after the first. The retry is the whole pass,
  work that succeeded included; the doubling bounds how often it reruns. A
  worker whose interval is no longer than that setting keeps its interval, and
  so does a pass whose worker reaches its failed legs again in its own order
  (`pass_context.skip_partial_retry()`). A pass that did work in a private
  source scope (`private_sync.scope`) leaves the failure streak as it was and
  is never DEGRADED.
- **Idle interval.** A clean pass that found nothing to do
  (`pass_context.mark_idle()`) waits the row's idle interval when it has one,
  so a worker whose work arrives in bursts polls often while there is work and
  seldom while there is none.
- **Shutdown.** Stopping the server cancels each task (a pass in flight is
  cancelled, not finished), waits up to 10 s for the tasks to exit
  (`WorkerSupervisor.stop_all`), then flushes pending status rows.

Every pass runs in the `background` traffic class (lower ClickHouse priority
and capped threads, so a pass never competes with production reads on equal
terms) and tags its queries `worker.<name>` in `log_comment`.

## Which process runs the workers

`LOOM_BACKGROUND_WORKERS` decides whether a process starts the supervisor
(`server/workers/leader.py`):

| Value            | Behaviour                                                                                                                                                                                         |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `auto` (default) | The process of the deployment that holds the `workers_supervisor` lease (a Keeper key in `loom._migration_lock`) runs the supervisor; the others contend for it and take it over once it expires. |
| `on`             | Always run the supervisor (a single-process container, or a dedicated workers container); under the Postgres authority, only while the cell gate lets the process serve.                          |
| `off`            | Never run it (a pure web replica).                                                                                                                                                                |

One lease for the whole deployment, so N replicas with `uvicorn --workers N`
each run one copy of every worker between them, not one per process. A leader
that dies leaves its key to expire after `LOOM_SUPERVISOR_LEASE_TTL_S`.

Under the Postgres authority, a process that serves no traffic, contends for the lease
(`auto`) and runs its workers in process (a workers pod) also runs the code workers whose
work is per entry and reads the entry's git mirror, leader or not, each over the code
entries it owns: `code_ingest`, the five compiler tiers, `memory_code_links`,
`code_doc_anchors`, `code_pr_history`, `code_backport_gaps` and `code_coverage_notify`
([entry shards](../operations/code-index-operations.md#entry-shards)). Of
`code_pr_history`, only the history walk stays with the leader, over every entry, since
its hourly share of GitHub reads is one process's. Every other worker runs on the leader
alone. An operator command run in a workers pod is not sharded.

The shipped compose files split the two roles into containers from one image.
`dev/docker-compose.cloud.yml` runs the `loom` service (container
`loom-server`, the web tier, `LOOM_BACKGROUND_WORKERS=off`) and `loom-workers` (one process, `on`, no
published port). `dev/docker-compose.colour.yml` runs `loom-<colour>` (`off`)
and `loom-<colour>-workers` (`auto`), and only the workers containers contend
for the shared lock, so during a blue/green overlap the old colour keeps the
workers until it stops and the new colour takes them within one retry
interval. **Why a separate container:** a process that runs a long pass on the
same event loop as request handling serves its keep-alive clients slower at the
tail; keeping workers off the web tier removes that cost at the price of one
more container. See [Deployment](../operations/deployment.md).

`jwt_revocation_refresh` is always on where the supervisor runs. Every process,
leader or not, also loads the token revocation list at boot, so a web replica
without workers never accepts a revoked token.

## Turning a worker on or off

1. Find the worker's switch in the **Switched on by** column below and set it
   (`LOOM_<NAME>_ENABLED=true` or `false`) on the container that runs the
   workers. A worker with a second flag (`+ LOOM_…` in the column) runs only
   when both are on: `code_backport_gaps` needs `LOOM_CODE_PR_HISTORY_ENABLED`,
   `code_coverage_notify` needs `LOOM_CODE_INTEL_ENABLED`.
2. For a configurable worker, change its cadence with the **Cadence setting**.
3. Restart that container, then confirm the worker's state (below).

Turning on an LLM-backed worker (`profile_consolidation`, `reflection_distill`,
`observe_extract`, `code_summary`, and the default-on `entity_extractor`,
`conversation_titler` and `conflict_resolver`) needs more than the flag:

1. Configure a real LLM provider. With the fake provider the worker runs on
   fake output; `conversation_titler` skips its pass; `conflict_resolver` is off
   unless its flag is set, and then leaves the rows the conflict check marked owed
   until a real provider with a key is configured. `loom doctor`'s `llm_provider` line
   warns when the resolved provider has no key.
   See [Deployment](../operations/deployment.md#providers).
2. Set the worker's flag on the one container that runs the workers.
3. For per-namespace workers, opt the namespace in through
   `namespace.register` or the namespace's settings: `consolidation_enabled`
   gates `profile_consolidation` (and selects namespaces for the non-LLM
   `entity_communities` pass, beside those whose graph was walked recently). You can roll a worker
   out to one namespace first.

Each namespace has a daily spend cap over the current hour and the 24 before
it, `LOOM_DEFAULT_DAILY_COST_CAP_USD` (default `1.0`; `0` disables it),
overridden per namespace by `daily_cost_cap_usd` (editable on the dashboard's
**Usage** view). Over the cap, the
[guarded workers and request paths](../features/observability/cost-and-usage.md#daily-spend-caps)
skip their model work or refuse. Plain reads and writes are never refused for
cost.
`cost.summary` and `cost.budget_status` report spend; see
[Cost and usage](../features/observability/cost-and-usage.md).

## Seeing what the workers did

```bash
curl -s -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://localhost:7777/v1/admin/workers.status | jq
loom workers status            # each worker's state, last pass and what it counted
loom workers status --failing  # the degraded and stalled workers alone
```

`GET /v1/admin/workers.status` (a platform admin's token) lists every registered
worker, disabled ones included, with `enabled`, its interval and, for a disabled
worker, `disabled_reason: disabled_by_setting` with the cause in `disabled_detail`;
`outside_mode` names the mode (`postgres`, `clickhouse` or `cell`) a disabled worker
runs under when the process that answers is not in it.
It merges this process's in-process registry with the latest `loom.worker_status` row
per worker, so a web-only container still reports the passes the workers container
ran; its `store` block says how many rows came from the table and which instances
reported them. The dashboard's **Health** view shows the same to a platform admin, and
`/v1/health?include=workers` adds the supervisor's view of the process it asks.

Each worker's row carries `state`, the first of these that holds:

| State      | Holds when                                                                                                                                                                                                                         |
| ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `disabled` | The worker is off in the process that answers.                                                                                                                                                                                     |
| `degraded` | Its failure streak is above 0, or its last pass failed, timed out or finished with a failed leg.                                                                                                                                   |
| `waiting`  | No pass is reported.                                                                                                                                                                                                               |
| `stalled`  | Its last pass ended longer ago than three of its waits, or than one wait and its pass deadline when that is longer. A wait is the longer of the worker's interval and its idle interval; a worker with neither is never `stalled`. |
| `healthy`  | None of the above.                                                                                                                                                                                                                 |

- `disabled` is the configuration of the process that answers: a web container with a
  worker's flag off answers `disabled` while the workers container runs the worker.
- `waiting` also covers a worker with no pass in the 7 days the route reads.
- `degraded` starts at the first failed pass. The supervisor's `DEGRADED` log line and
  the `worker` incident of `ops.incidents` start at three in a row.

The row also carries `description`, the worker's sentence in the [table](#workers), and,
when its freshest report is a stored pass, what that pass counted: `items_planned`,
`items_done`, `rows_written`, `llm_calls`, `spent_usd` and `partial_failures`.
`loom workers status` prints the state, the counts that are not zero and the numbers of
the pass's outcome; `--failing` also lists a worker the server answered no state for.

Every finished pass, idle ones included, writes one `loom.worker_status` row.
A pass that spent LLM or embedder money, or failed, also writes one
`loom.agent_events` row with operation `worker.<name>.pass`, so maintenance
spend appears in the same ledger as request spend. The runbook for a worker
that keeps failing is in [Troubleshooting](../operations/troubleshooting.md).

The entries a deferred extraction did not write are not on its queue row. The
`extraction_queue` worker's log holds one `bulk_set: skipped` line for each kind, with
the count and the keys: a pinned key, a locked key, a text a required regression suite
holds, and a key that holds a fact where the namespace requires independent review
([under the review rule](../features/memory/extraction.md#under-the-review-rule)). The
counter `loom.memory.writes` counts the pinned, the locked and the review-rule skips
under the outcome `rejected`.

## Reading the table

| Column              | Meaning                                                                                                                                                                                                                                                                                |
| ------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Worker**          | The registry name. It appears in `workers.status`, in `worker.<name>` query tags and in the `DEGRADED` log line.                                                                                                                                                                       |
| **What it does**    | The first sentence of the worker module's docstring, or of its pass function's for a second row that runs a module another row runs. The status route answers the same sentence as the worker's `description`.                                                                         |
| **Switched on by**  | The environment variable of the row's `enabled` field (plus `also_requires`), or "always on", followed by the one mode the row runs under (`runs_under`), when it has one: outside it the worker is not started.                                                                       |
| **Default**         | That setting's value as it loads with a real LLM provider and nothing else set (a validator resolves some: the conflict resolver is off with the fake provider). A deployment's `.env` can differ; the stock stack is described in the [quickstart](../getting-started/quickstart.md). |
| **Cadence setting** | The interval's environment variable, or `fixed` when the registry supplies a constant.                                                                                                                                                                                                 |
| **Default (s)**     | The default or fixed interval in seconds.                                                                                                                                                                                                                                              |

The generator (`scripts/codegen/docs_reference.py`, `render_workers`) reads
`_WORKERS` and the settings defaults; `make lint` fails when this page is stale.
Settings that tune a worker beyond its switch and cadence (batch sizes, lease
lengths, per-worker limits) are in the
[configuration reference](./configuration.md#workers) and its per-plane
sections.

## Tests that pin the worker set

- `tests/unit/test_worker_registry_snapshot.py` builds the supervised list under
  four settings profiles (every switch at its default, every `*_enabled` flag
  on, and a production profile of switches, each under the ClickHouse authority,
  and every flag on again on a Postgres cell) and compares every `WorkerSpec`
  field (order, cadence, deadline, idle interval, first-pass hook, the pass
  callable) with `tests/unit/snapshots/worker_registry.json`. Regenerate it only
  for an intended change:
  `LOOM_UPDATE_WORKER_SNAPSHOT=1 python -m pytest tests/unit/test_worker_registry_snapshot.py`.
- `tests/unit/test_worker_registry_parity.py` switches every `*_enabled` flag
  on under the ClickHouse authority and on a Postgres cell, and asserts that the
  two sets `enabled_workers()` (what the supervisor runs) builds together name
  every worker `worker_meta()` (what `workers.status` renders) lists.

[Adding a worker](../development/adding-a-worker.md) covers writing a pass and
adding its row.

## Workers

<!-- BEGIN GENERATED: workers -->
<!-- Generated by `python scripts/codegen/docs_reference.py`; edit the source, not this region. -->
<!-- prettier-ignore-start -->

| Worker | What it does | Switched on by | Default | Cadence setting | Default (s) |
| --- | --- | --- | --- | --- | --- |
| `adoption_telemetry` | Send live domain snapshots and completed adoption reports to the event collector. | `LOOM_ADOPTION_TELEMETRY_ENABLED` | True | fixed | 300 |
| `audit_verifier` | Audit tamper-detection worker. | `LOOM_AUDIT_VERIFIER_ENABLED` | True | `LOOM_AUDIT_VERIFIER_INTERVAL_SECONDS` | 3600 |
| `code_backport_gaps` | Nightly set-wide backport report: for every merged trunk PR of the last `LOOM_CODE_BACKPORT_GAPS_DAYS` that the maintainers labelled for backport (`pr-must-backport*` on loom's ledger, QA's… | `LOOM_CODE_BACKPORT_GAPS_ENABLED` + `LOOM_CODE_PR_HISTORY_ENABLED` | True | `LOOM_CODE_BACKPORT_GAPS_INTERVAL_SECONDS` | 86400.0 |
| `code_calibration` | Calibration for the code plane: a namespace gets its own thresholds once it is embedded, again when the embedder changes, and again when a row taken from the fixed corpus is outgrown by the… | `LOOM_CODE_CALIBRATION_ENABLED` | False | `LOOM_CODE_CALIBRATION_INTERVAL_SECONDS` | 3600 |
| `code_coverage_import` | Daily measured-coverage import (`server.code.app.index.coverage_import`). | `LOOM_CODE_COVERAGE_IMPORT_ENABLED` + `LOOM_CODE_INTEL_ENABLED` | False | `LOOM_CODE_COVERAGE_IMPORT_INTERVAL_SECONDS` | 86400.0 |
| `code_coverage_notify` | Coverage-watch delivery. | `LOOM_CODE_COVERAGE_NOTIFY_ENABLED` + `LOOM_CODE_INTEL_ENABLED` | True | `LOOM_CODE_COVERAGE_NOTIFY_INTERVAL_SECONDS` | 60 |
| `code_crossref` | SQL <-> C++ crossref for each C++ entry whose `git_head` moved since its last run: `code_test_map` rows linking test queries to the files that register the functions and settings they use. | `LOOM_CODE_CROSSREF_ENABLED` | True | `LOOM_CODE_CROSSREF_INTERVAL_SECONDS` | 1800 |
| `code_doc_anchors` | The document anchor follow pass checks each trunk whose head moved or whose anchors a write changed, and marks the sections whose code changed (`server.knowledge.app.anchor_pass`). | `LOOM_CODE_DOC_ANCHORS_ENABLED` | True | `LOOM_CODE_DOC_ANCHORS_INTERVAL_SECONDS` | 60 |
| `code_doc_anchors_reconcile` | The document anchor reconcile pass checks the pages built from other documents, then re-parses the documents whose parse record is behind them. | `LOOM_CODE_DOC_ANCHORS_ENABLED` | True | `LOOM_CODE_DOC_ANCHORS_INTERVAL_SECONDS` | 60 |
| `code_embed_recovery` | Embedding recovery for the code plane (mirror of the memory plane's embedding worker). | `LOOM_CODE_EMBED_RECOVERY_ENABLED` | False | `LOOM_CODE_EMBED_RECOVERY_INTERVAL_SECONDS` | 30 |
| `code_graph_stats` | Weekly graph statistics: PageRank over the include graph, per-file degrees, and the test↔source map. | `LOOM_CODE_GRAPH_STATS_ENABLED` | False | `LOOM_CODE_GRAPH_STATS_INTERVAL_SECONDS` | 604800 |
| `code_ingest` | Per-merge fast-tier ingest for the code plane. | `LOOM_CODE_INGEST_ENABLED` | True | `LOOM_CODE_INGEST_INTERVAL_SECONDS` | 120 |
| `code_pr_history` | Merged-PR history sync from the GitHub REST API, or a Forgejo host's (cursor-resumable). | `LOOM_CODE_PR_HISTORY_ENABLED` | False | `LOOM_CODE_PR_HISTORY_INTERVAL_SECONDS` | 900 |
| `code_scip_apply` | Apply staged SCIP deltas to the compiler-grade tier. | `LOOM_CODE_SCIP_APPLY_ENABLED` | False | `LOOM_CODE_SCIP_APPLY_INTERVAL_SECONDS` | 60 |
| `code_scip_delta` | Per-merge compiler-tier freshness: scip-clang deltas. | `LOOM_CODE_SCIP_DELTA_ENABLED` | True | `LOOM_CODE_SCIP_DELTA_INTERVAL_SECONDS` | 300 |
| `code_scip_full` | C++ full re-index, one entry per pass. | `LOOM_CODE_SCIP_FULL_ENABLED` | True | `LOOM_CODE_SCIP_FULL_INTERVAL_SECONDS` | 900 |
| `code_scip_go_delta` | Per-merge compiler-tier freshness for Go. | `LOOM_CODE_SCIP_GO_DELTA_ENABLED` | True | `LOOM_CODE_SCIP_GO_DELTA_INTERVAL_SECONDS` | 900 |
| `code_scip_py_delta` | Python compiler-tier deltas per merge. | `LOOM_CODE_SCIP_PY_DELTA_ENABLED` | True | `LOOM_CODE_SCIP_PY_DELTA_INTERVAL_SECONDS` | 600 |
| `code_scip_ts_delta` | Per-merge compiler-tier freshness for TypeScript. | `LOOM_CODE_SCIP_TS_DELTA_ENABLED` | True | `LOOM_CODE_SCIP_TS_DELTA_INTERVAL_SECONDS` | 600 |
| `code_summary` | Weekly LLM file/module summary cards for code.map orientation. | `LOOM_CODE_SUMMARY_ENABLED` | False | `LOOM_CODE_SUMMARY_INTERVAL_SECONDS` | 604800 |
| `conflict_resolver` | Judge the writes the conflict check marked, one LLM call per row, up to `memory_conflict_resolver_concurrency` at once, and act on the verdicts (`memory.app.conflict_resolver`). | `LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED` | True | `LOOM_MEMORY_CONFLICT_RESOLVER_INTERVAL_SECONDS` | 10.0 |
| `conversation_titler` | Conversation-titler worker. | `LOOM_CONVERSATION_TITLER_ENABLED` | True | `LOOM_CONVERSATION_TITLER_INTERVAL_SECONDS` | 1800 |
| `copy_rule_runs` | The copy rule schedule worker: every 15 minutes, one pass that runs each copy rule whose schedule is live and due (`copy_rule_unattended.run_unattended`, the run a service account asks for). | always on |  | fixed | 900 |
| `curator` | The curator's scheduled pass and its stored requests for opinions: once a cadence, in each namespace whose mode is not `off`, count what `curator.status` reports, store the namespace's finding counts… | `LOOM_CURATOR_ENABLED` | False | fixed | 300 |
| `decision_cascade` | Lineage backfill, decision cascade and review reconcile: gives each standing mined decision with no lineage edge of its own the edge its citation names, retires, deletes or keeps the decisions whose… | always on |  | fixed | 300 |
| `delete_version_check` | Finish the checks memory.delete_version owes after its tombstone. | `LOOM_DELETE_VERSION_CHECK_ENABLED` | True | `LOOM_DELETE_VERSION_CHECK_INTERVAL_SECONDS` | 60 |
| `document_blob_gc` | Document-original sweep: `loom.document_blobs` rows no live document names, and bucket objects no row names. | `LOOM_DOCUMENT_BLOB_GC_ENABLED` | True | `LOOM_DOCUMENT_BLOB_GC_INTERVAL_SECONDS` | 3600 |
| `embedding_worker` | Embedding recovery worker. | `LOOM_EMBEDDING_WORKER_ENABLED` | True | `LOOM_EMBEDDING_WORKER_INTERVAL_SECONDS` | 5 |
| `entity_communities` | Entity-communities worker (default-off). | `LOOM_ENTITY_COMMUNITIES_ENABLED` | False | `LOOM_ENTITY_COMMUNITIES_INTERVAL_SECONDS` | 21600 |
| `entity_extractor` | Entity extraction worker. | `LOOM_ENTITY_EXTRACT_ENABLED` | True | `LOOM_ENTITY_EXTRACT_INTERVAL_SECONDS` | 60 |
| `entity_redecide` | The one-time identity pass (`server.memory.app.entity_redecide`): keys every stored name, repairs graph rows written under joins the map no longer agrees with, then flattens the map, heals the joins… | always on |  | fixed | 60 |
| `erasure_reclaim` | Erasure reclaim worker: the bytes of rows an erasure or the retired-version purge deleted leave the disk. | `LOOM_ERASURE_RECLAIM_ENABLED` | True | `LOOM_ERASURE_RECLAIM_INTERVAL_SECONDS` | 3600 |
| `erasure_recovery` | Erasure Saga recovery worker. | `LOOM_ERASURE_RECOVERY_ENABLED` | True | `LOOM_ERASURE_RECOVERY_INTERVAL_SECONDS` | 60 |
| `extraction_queue` | Replays deferred `memory.set_from_messages` requests. | `LOOM_EXTRACTION_QUEUE_ENABLED` | True | `LOOM_EXTRACTION_QUEUE_INTERVAL_SECONDS` | 15 |
| `graph_relink` | Relink worker: row links for the facts rows hold by their key's link alone, and their row's sort key for the row links stored without one. | always on |  | fixed | 60 |
| `held_admission` | Held write admission: commits the writes the Postgres authority held, or records why not. | `LOOM_PG_HELD_ADMISSION_ENABLED` under the Postgres memory authority | True | `LOOM_PG_HELD_ADMISSION_INTERVAL_SECONDS` | 2 |
| `held_erasure_sweep` | Held write erasure sweep: deletes the held writes an ended erasure covers, and the held writes' verdicts past their retention. | always on under the Postgres memory authority |  | `LOOM_PG_HELD_ERASURE_SWEEP_INTERVAL_SECONDS` | 60 |
| `identity_index_reconcile` | Rewrites the router's email-to-org index for each org this cell holds (`server/identity/app/identity_reindex.py`), a round over every org in name order about once a day. | always on with LOOM_CELL set |  | fixed | 86400 |
| `instance_transfers` | Runs the exports, uploads and imports a platform admin queues over the API, one a pass. | always on |  | `LOOM_INSTANCE_TRANSFER_INTERVAL_SECONDS` | 30 |
| `keeper_sweep` | Delete the KeeperMap keys a process died holding (`server.core.leases.DEAD_KEYS`): leases and claims an hour past their expiry, and graph projection slots a day old; in Postgres mode also the… | always on |  | `LOOM_KEEPER_SWEEP_INTERVAL_SECONDS` | 3600.0 |
| `knowledge_chunk_terms` | Postings fill: completes each namespace's postings, checks them hourly and removes the postings of chunks that are gone. | always on |  | fixed | 60 |
| `knowledge_document_purge` | Purge of documents removed for privacy (docs/architecture/decision-lineage.md, "Purge"): every version and copy of each document whose privacy record reads `removed`, within 24 hours of its removal. | always on |  | fixed | 600 |
| `knowledge_gaps` | Once a day, group each namespace's recent misses into the gaps `knowledge.gaps.list` serves. | `LOOM_KNOWLEDGE_GAPS_ENABLED` | False | `LOOM_KNOWLEDGE_GAPS_INTERVAL_SECONDS` | 86400 |
| `knowledge_ingest` | Runs ingestion jobs (`server/knowledge/app/ingest_run.py`). | `LOOM_KNOWLEDGE_INGEST_ENABLED` | True | `LOOM_KNOWLEDGE_INGEST_INTERVAL_SECONDS` | 0 |
| `knowledge_pg_delivery` | Knowledge delivery worker: publishes the knowledge documents a request committed to the Postgres authority but did not publish to ClickHouse (`server.knowledge.app.pg_delivery`). | `LOOM_PG_DELIVERY_ENABLED` under the Postgres memory authority | True | `LOOM_PG_DELIVERY_INTERVAL_SECONDS` | 2 |
| `knowledge_pg_retention_sweep` | Postgres retention worker for the knowledge plane: deletes erased documents' ids past LOOM_PG_ERASURE_EVIDENCE_HOURS, settled deliveries past the insert bound, and the ingestion jobs no run has saved… | always on under the Postgres memory authority |  | `LOOM_PG_DELIVERY_INTERVAL_SECONDS` | 2 |
| `knowledge_retired_purge` | Retired-version purge: deletes the replaced chunk versions of documents of class `imported`, once past `knowledge_retired_version_purge_seconds`; its pass record counts the versions read, purged and… | always on |  | fixed | 3600 |
| `knowledge_source_governance` | The source governance worker: runs what a released legal hold let go (the release leg, `server.knowledge.app.hold_release`; docs/architecture/legal-holds.md, "The release leg"). | always on |  | fixed | 900 |
| `knowledge_source_push` | Renew bounded Drive channel sets; ordinary source polling remains independent. | `LOOM_KNOWLEDGE_SOURCE_PUSH_ENABLED` | False | `LOOM_KNOWLEDGE_SOURCE_PUSH_INTERVAL_SECONDS` | 300 |
| `knowledge_source_requests` | Starts the sync turn of each document source a sync request waits on (`server.knowledge.app.source_requests`). | `LOOM_KNOWLEDGE_SOURCE_SYNC_ENABLED` | False | fixed | 60 |
| `knowledge_source_retire` | Finish queued source deletions, and queue the copies of an assigned source nobody verified within the copy age bound, even when source syncing or authentication is off. | always on |  | `LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS` | 900 |
| `knowledge_source_sync` | Pulls each registered document source's changed files into its namespace's documents (`server.knowledge.app.source_sync`). | `LOOM_KNOWLEDGE_SOURCE_SYNC_ENABLED` | False | `LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS` | 900 |
| `knowledge_vector_index` | Build, verify and drop the document vector index of each namespace whose method asks for one. | always on |  | fixed | 60 |
| `mcp_session_run_sweep` | Idle run sweeper: completes an MCP session's implicit run, and a run its client opened and never completed, once no request reaches it within its idle window. | always on |  | `LOOM_MCP_SESSION_RUN_SWEEP_INTERVAL_SECONDS` | 60 |
| `memory_code_links` | Code link pass: link the memories written since the last pass to the code they name (and, on the first pass or after falling behind the queue, the ones written before) and keep the PRs and issues… | `LOOM_MEMORY_CODE_LINKS_ENABLED` | True | `LOOM_MEMORY_CODE_LINKS_INTERVAL_SECONDS` | 60 |
| `memory_expiry_sweep` | Memory expiry sweep worker. | `LOOM_MEMORY_EXPIRY_SWEEP_ENABLED` | True | `LOOM_MEMORY_EXPIRY_SWEEP_INTERVAL_SECONDS` | 300 |
| `memory_vector_index` | Select the namespaces whose memory vectors get an HNSW index, then build, verify and drop each namespace's index. | always on |  | fixed | 60 |
| `memory_webhook_deliver` | Memory webhooks: POST the outbox's due events to their webhooks. | `LOOM_MEMORY_WEBHOOK_DELIVER_ENABLED` | True | `LOOM_MEMORY_WEBHOOK_DELIVER_INTERVAL_SECONDS` | 5 |
| `namespace_gc` | namespace_gc worker — a registered bench namespace nobody writes to leaves. | `LOOM_NAMESPACE_GC_WORKER_ENABLED` | True | `LOOM_NAMESPACE_GC_INTERVAL_SECONDS` | 3600 |
| `namespace_reminder` | The reminder worker: once an hour, one pass over the namespaces that named a reminder inbox (`server.memory.app.reminders`). | always on |  | fixed | 3600 |
| `oauth_signin_state_sweep` | Sign-in state that changes once, kept in ClickHouse Keeper. | always on |  | `LOOM_OAUTH_SIGNIN_STATE_SWEEP_INTERVAL_SECONDS` | 300 |
| `observe_extract` | Deferred-extraction worker for the ambient-capture (observe) plane. | `LOOM_OBSERVE_EXTRACT_ENABLED` | False | `LOOM_OBSERVE_EXTRACT_INTERVAL_SECONDS` | 300 |
| `org_backfill` | org_backfill — registers in the router's org directory the orgs placed on this cell before it, and makes the cell's org registry required (docs/architecture/cells.md, "The org directory"). | always on with LOOM_CELL set |  | fixed | 60 |
| `org_delete` | org_delete: each pass of the job that erases the orgs org.delete moved to `deleting` (`server/erasure/app/org_delete.py`; docs/architecture/cells.md, "Deleting an org"). | always on |  | `LOOM_ORG_DELETE_INTERVAL_SECONDS` | 3600 |
| `org_directory_sync` | org_directory_sync — a cell's copy of its orgs' rows in the router's org directory (docs/architecture/cells.md, "The org directory"). | always on with LOOM_CELL set |  | fixed | 2 |
| `org_usage_recount` | org_usage_recount — counts each org's live memories and live knowledge sources under the Postgres authority and corrects its usage counters (`server.core.usage_counts`… | always on under the Postgres memory authority |  | fixed | 60 |
| `orphan_vector_reconcile` | Orphan-vector reconcile worker. | `LOOM_ORPHAN_VECTOR_RECONCILE_ENABLED` | True | `LOOM_ORPHAN_VECTOR_RECONCILE_INTERVAL_SECONDS` | 600 |
| `pg_delivery` | Postgres delivery worker: publishes the audit outbox and reads the backlogs for the pipeline gauges. | `LOOM_PG_DELIVERY_ENABLED` under the Postgres memory authority | True | `LOOM_PG_DELIVERY_INTERVAL_SECONDS` | 2 |
| `pg_journal_partitions` | pg_journal_partitions — keeps the memory journal's hourly partitions (`loom.memory_journal`) 48 hours ahead of the Postgres clock and drops the past ones that hold no row (storage-authority.md, "The… | always on under the Postgres memory authority |  | fixed | 10 |
| `pg_payload_clear` | Postgres payload clearing: drops the payload (`row`) of a memory revision once every ClickHouse backup a restore may use holds it. | `LOOM_PG_PAYLOAD_CLEAR_ENABLED` under the Postgres memory authority | False | `LOOM_PG_PAYLOAD_CLEAR_INTERVAL_SECONDS` | 60 |
| `pg_retention_sweep` | Postgres retention worker for the memory plane: deletes idempotency keys past their retention, erased memories' ids past LOOM_PG_ERASURE_EVIDENCE_HOURS, settled deliveries past the insert bound… | always on under the Postgres memory authority |  | `LOOM_PG_DELIVERY_INTERVAL_SECONDS` | 2 |
| `profile_consolidation` | Profile-consolidation worker. | `LOOM_PROFILE_CONSOLIDATION_ENABLED` | False | `LOOM_PROFILE_CONSOLIDATION_INTERVAL_SECONDS` | 21600 |
| `projection_repair` | Projection repair worker. | `LOOM_PROJECTION_REPAIR_ENABLED` | True | `LOOM_PROJECTION_REPAIR_INTERVAL_SECONDS` | 300 |
| `query_history` | Opt-in query groups become private drafts; the supervisor persists source rotation. | `LOOM_KNOWLEDGE_QUERY_HISTORY_ENABLED` | False | `LOOM_KNOWLEDGE_QUERY_HISTORY_INTERVAL_SECONDS` | 3600 |
| `recalibration` | Recalibration worker — re-runs the embedder calibration probe so threshold values stay aligned if the vendor silently revises the embedder. | `LOOM_RECALIBRATION_ENABLED` | True | `LOOM_RECALIBRATION_INTERVAL_SECONDS` | 604800 |
| `reflection_distill` | Reflection distillation worker (default-off). | `LOOM_REFLECTION_DISTILL_ENABLED` | False | `LOOM_REFLECTION_DISTILL_INTERVAL_SECONDS` | 3600 |
| `retention_backfill` | Retention backfill worker: sets every row's retention stamps from the directory before a table's TTL reads them, then lets the reconcile pass switch that table to the clause that reads them. | `LOOM_RETENTION_RECONCILE_ENABLED` | True | `LOOM_RETENTION_RECONCILE_INTERVAL_SECONDS` | 300 |
| `retention_recalc` | Retention recalculation worker: the partitions holding a lowered namespace's rows recalculate the expiry their parts record. | `LOOM_RETENTION_RECONCILE_ENABLED` | True | `LOOM_RETENTION_RECONCILE_INTERVAL_SECONDS` | 300 |
| `retention_reconcile` | Retention reconcile worker. | `LOOM_RETENTION_RECONCILE_ENABLED` | True | `LOOM_RETENTION_RECONCILE_INTERVAL_SECONDS` | 300 |
| `retention_restamp` | Retention restamp worker: writes each namespace's (and org default's) retention change onto the rows written before it, on every backfilled table. | `LOOM_RETENTION_RECONCILE_ENABLED` | True | `LOOM_RETENTION_RECONCILE_INTERVAL_SECONDS` | 300 |
| `sensitivity_sweep` | Daily sensitivity sweep. | `LOOM_SENSITIVITY_SWEEP_ENABLED` | True | `LOOM_SENSITIVITY_SWEEP_INTERVAL_SECONDS` | 86400 |
| `structured_profile` | Structured-profile worker. | `LOOM_STRUCTURED_PROFILE_ENABLED` | True | `LOOM_STRUCTURED_PROFILE_INTERVAL_SECONDS` | 120 |
| `task_lease_sweep` | Task inbox sweeper. | `LOOM_TASK_LEASE_SWEEP_ENABLED` | True | `LOOM_TASK_LEASE_SWEEP_INTERVAL_SECONDS` | 60 |
| `task_webhook_deliver` | Signed webhooks for the task inbox plane (wake-up layer). | `LOOM_TASK_WEBHOOK_DELIVER_ENABLED` | True | `LOOM_TASK_WEBHOOK_DELIVER_INTERVAL_SECONDS` | 5 |
| `tracker_embed` | The `tracker_embed` pass: every thirty minutes (the leg's query-time catch-up covers the gap on the call), for EVERY configured tracker namespace (`configured_namespaces()` — the source map; a… | `LOOM_TRACKER_EMBED_ENABLED` | True | `LOOM_TRACKER_EMBED_INTERVAL_SECONDS` | 1800.0 |
| `tracker_links` | Daily issue–PR link recovery: for every issue opened in the last `LOOM_TRACKER_LINKS_ISSUE_DAYS` of each configured tracker namespace, rank the merged trunk PRs of the window after it by BM25F over… | `LOOM_TRACKER_LINKS_ENABLED` | True | `LOOM_TRACKER_LINKS_INTERVAL_SECONDS` | 86400.0 |
| `tracker_test_daily` | The per-test daily roll-up of the public CI history. | `LOOM_TRACKER_TEST_DAILY_ENABLED` | True | `LOOM_TRACKER_TEST_DAILY_INTERVAL_SECONDS` | 1800 |
| `usage_cost_rollup` | Under the Postgres authority, meters each org's share of the cell's ClickHouse work and of each store's bytes. | always on under the Postgres memory authority |  | fixed | 600 |
| `usage_fold` | Usage fold-back worker. | `LOOM_USAGE_FOLD_ENABLED` | True | `LOOM_USAGE_FOLD_INTERVAL_SECONDS` | 300 |
| `usage_reconcile` | Usage reconcile walk: under the Postgres memory authority, raises the counter rows the usage fold passed short of their totals. | `LOOM_USAGE_FOLD_ENABLED` under the Postgres memory authority | True | fixed | 300 |
| `worker_account_link_sweep` | Undo a person's source worker account link that did not complete in 120 seconds: the source worker deletes the connection's token, or an audit row names the connection, and the account row is removed. | always on under the Postgres memory authority |  | fixed | 60 |

<!-- prettier-ignore-end -->
<!-- END GENERATED: workers -->

## Related

- [Configuration reference](./configuration.md): every worker's tuning settings.
- [Monitoring](../operations/monitoring.md): health checks, metrics and the worker gauges.
- [Troubleshooting](../operations/troubleshooting.md): a worker failing in a loop.
- [Code index operations](../operations/code-index-operations.md): the code-plane workers and backfills.
- [Adding a worker](../development/adding-a-worker.md).
