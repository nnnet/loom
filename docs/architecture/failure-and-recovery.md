# Failure and recovery

The primary write and every access decision fail closed. Derived data and telemetry fail
open and are repaired. A request that returns success has durably stored what it
promised; anything projected beside it is caught up by a worker. The last section,
[Capacity](#capacity), covers what scales how and where the limits are. Symptom runbooks
are in [troubleshooting](../operations/troubleshooting.md).

## Errors, retries and idempotency

| Boundary             | Behaviour                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| ClickHouse client    | A transient network failure of an idempotent statement is retried once on a fresh connection. A replica-bound server error (codes 10, 242, 999) is retried on up to two new connections. Anything else raises.                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Statement deadlines  | Past its class deadline (`LOOM_CH_TIMEOUT_READ_S`, `_WRITE_S`, `_DDL_S`) a request fails with 504 `BACKEND_TIMEOUT`, not retried.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Write deadline       | An admitted call's writes start within 600 s of its admission; a later one fails with 504 `REQUEST_DEADLINE` ([the write deadline](#the-write-deadline)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| Pool admission       | No free slot within `LOOM_CH_POOL_WAIT_MS`: 503 `OVERLOADED` with `Retry-After: 1`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| Inserts              | A retried INSERT carries the same `insert_deduplication_token`, so a committed batch is not written twice. Without the token, an insert is not retried. The `loom.memory` insert pins `deduplicate_blocks_in_dependent_materialized_views = 1`, so its retry is also deduplicated in the tables its views fill and completes a view write that failed ([the mirror](clickhouse.md#the-memory_versions-mirror)). A batched insert shares ClickHouse's flush with concurrent inserts into the same table, a flush that fails as a whole fails each of them, and each retry lands once under its own token ([batched inserts](clickhouse.md#batched-inserts)). |
| Unsupported settings | A replica that rejects the quantized-codes read setting makes the client drop it for the process and retry.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Point reads          | Reads after the caller's own write use sequential consistency; a miss right after a write re-reads once (`LOOM_CH_READ_YOUR_WRITES`); a search on a namespace written within 20 s reads sequentially.                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| Schema skew          | A statement naming a table a pending migration would create is refused with 503 `SCHEMA_PENDING` (below).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| Op idempotency       | Ops declared `idempotent` accept `Idempotency-Key` (HTTP) or `_idempotency_key` (MCP). The answer is kept in `loom.idempotency` for 24 hours, keyed on org, subject, op and key. A duplicate while the first runs gets a 409.                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Primary write        | The fact row and its vector row are awaited committed inserts. A failure fails the request.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Postgres authority   | Under `LOOM_STORAGE_AUTHORITY=postgres` the write is the Postgres commit; its ClickHouse rows are published from it and repaired by the `pg_delivery` worker. Postgres down fails writes and point reads closed (503 `POSTGRES_UNAVAILABLE`) ([storage authority](storage-authority.md#failure)).                                                                                                                                                                                                                                                                                                                                                           |
| Projections          | Graph, chunks, evidence and supersession side tables fail open and are repaired by workers.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| Telemetry            | `agent_events` and the events stream are queued in process; an `agent_events` flush is a batched insert, an events-stream flush a committed one. Neither fails a request; a crash can lose the unflushed queue.                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| Workers              | A failing pass is retried with backoff. Work is written as absolute values or new versions, so a repeated pass converges.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| Erasure              | `erasure.request` is a checkpointed saga. `erasure_recovery` resumes it, and a residue census over every table decides success.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |

**Retryable answers.** `OVERLOADED`, `AUTH_UNAVAILABLE` and `RATE_LIMITED` carry
`Retry-After` (and `retry_after_s`); retry after the hint. `SCHEMA_PENDING` clears when an
operator applies the named migration. `EMBED_TIMEOUT`: a raw HTTP or MCP
caller retries once; an SDK caller has already retried (idempotent ops), so it backs off.
`BACKEND_TIMEOUT` is retryable only for an `idempotent` op, with an idempotency key for a
write. The full list is in the [errors reference](../reference/errors.md).

**Why the idempotency cache is best effort:** a cluster-consistent cache needs a lock per
request. The ops that use it write the same content on a duplicate run into a
`ReplacingMergeTree`, so a race costs a second handler run, not a second effect. Ops whose
repeat would double an effect (`memory.set_from_messages`) are non-idempotent and bypass
it.

### The write deadline

A call's write deadline is drawn as a check admits the call for an org, just before that
check reads the org: the process's monotonic clock plus 600 s. Every such check of a request
draws one: the op gate's on both transports and those of the routes outside the op registry
(`tenancy.acted_for_and_held`, or the route itself where it checks an org with no
principal). A call keeps the first one drawn, and an MCP batch draws one per call
(`server/core/write_deadline.py`). It lives in a context variable, so every task the handler
spawns carries it. These check it before they start, on a ClickHouse server, on chDB and
under the Postgres authority alike:

- each attempt of a ClickHouse insert, a retry's included;
- a Postgres statement that adds rows (`pg.execute`, `pg.fetch`), and a Postgres commit
  (`pg.transaction`), whose statements are not read one by one;
- the post-handler rows: the budget, audit and replay rows.

Past the deadline the write fails with 504 `REQUEST_DEADLINE` and a transaction is rolled
back; a write that started in time lands within the insert bound. A statement that deletes
or updates adds no row an erasure would miss, so outside a transaction it runs in either
mode, and a call answered 504 still gives up its idempotency claim. Nothing else is cut: the
handler and its reads, a stream's included, run on. The check reads a clock and sends no
statement.

An erasure a call runs, in its handler or in a task it spawned, stops its steps a minute
before the deadline, as a recovery pass stops at its own deadline, and does not start them
with less left (`saga.run_saga`). The call then answers `in_progress` with the steps done so
far, and the recovery worker resumes the erasure from its last checkpoint once its row is
stale. The minute left is for the writes that follow the steps: the erasure's terminal rows
when its steps ended, `collection.delete`'s removal of the collection, and the audit and
replay rows. For the same reason `code.repo.remove` answers 504 with a minute or less left,
before its first write: past the repository's registry row a retry would find no
repository, so the namespace delete and the purge's registration after it must not be
refused. `code.repo.remove_all` checks each branch the same way and answers a branch it
reaches too late in `refused` with `REQUEST_DEADLINE`, untouched. `memory.reindex` stops
embedding its page a minute before the deadline too, and with a minute or less left does
not start it and answers 504. A page it stops writes the memories embedded by then and
answers a `next_cursor` at the last memory it embedded or left out, so the next call goes
on from there instead of failing the same page again; one that neither embedded nor left
out a memory answers 504.

Three writes are not held to the deadline (`write_deadline.lifted`):

- the registration of the purge `code.repo.remove` or `code.repo.remove_all` starts after
  retiring the repository or its branches, since a retry would find no repository to
  purge; it writes only the erasure's ledger rows and audit row, which an org's deletion
  keeps;
- a marked call's own ledger row, which its answer waits for;
- the process's carry acknowledgement, a row of the process rather than of the call.

A call's other ledger rows, read receipts and exposures go out through per-process batches
outside the deadline.

The deadline gives an erasure or an org deletion a bound to wait for. A process refuses a
stopped org's calls once its view of the org catches up, within the stale bound ([the org
registry](cells.md#the-org-registry)), so the last write of a call admitted before the stop,
but for the three above, lands within that bound plus the deadline plus the insert bound.
Such a wait relies on every process keeping to 600 s, so it is not a setting. A worker pass,
the boot and a CLI command draw none: a pass is bounded by its own pass deadline. A task
started with `background.detached_task` belongs to no request and carries none.

## Consistency boundaries

Cross-table writes are not transactional. The fact and its vector land together; derived
data catches up:

| Derived data                              | Catches up                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ----------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| BM25 statistics                           | Refreshable views every minute; search reads a live tail, so ranking stays exact (`LOOM_MEMORY_SEARCH_BM25_LIVE_TAIL`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Usage counters, reinforcement             | One `usage_fold` pass (every 300 s).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| Entity-graph projection                   | Shortly after the response. A `facts.traverse` of the same namespace that starts after the response waits for it (at most 3 s) on every process of the deployment: each projection in flight is recorded in `loom.graph_projections` (Keeper keys where the server has a Keeper), or under the Postgres authority in `loom.graph_inflight` instead, and its end records the namespace's graph write before clearing it, on that store's clock. A process that dies mid-projection leaves its record for at most 15 s: each process waits it out once (3 s), and until the record goes stale, walks of that namespace there are read fresh, never served from or kept in the memo. Past 32 projections of one namespace at once in the KeeperMap, the extra ones are not waited on; each counts as a graph write before its `memory.set` answers and again at its end. |
| Single-valued relation after a retirement | Shortly after the response. A delete or a rejection ends none of the row's facts; a task of the process that wrote the row to ClickHouse then states again the newest value a live row still holds for each single-valued relation the row links. A write that makes a row `high` through `memory.set`, `memory.update`, `memory.bulk_set` or the sensitivity sweep ends the facts no other live row holds and keeps one value current itself. The task has no record. A process that dies between the tombstone and the task leaves the relation empty: no read serves the retired value, and none serves the older one, until the next write that touches the relation (a retirement of a row that links a value of it, a revision that drops a value of it, or a new value).                                                                                       |

A graph read serves a fact only while a live row links it at the value the row holds
now ([what a graph read serves](../features/entity-graph.md#what-a-graph-read-serves)),
so the graph has two windows in which a fact that should be served is not. Both fail
closed: neither serves a fact of a retired row or of a replaced value.

- **The settle of a single-valued relation** (the table's last row). Between a delete
  or a rejection and its settle, and for good when the process dies before the settle
  runs, the relation reads as having no value until the next write that touches it.
- **A revision's links.** `memory.update` writes the row, then the links of its new
  value, before it answers. A process that dies between the two leaves a row whose
  current value has no link: no read serves the facts of the replaced value, and none
  serves the facts of the new one. A link insert that fails is recorded and
  `projection_repair` replays it; a death records nothing. The `graph_relink` worker's
  next sweep links the facts the row still holds from the value before, and a fact the
  new value states for the first time is served once a later write states it.

**Why not transactions:** ClickHouse has none across tables, and emulating them adds a
round trip and a failure mode to every write. A durable primary pair plus idempotent repair
keeps the write to one round trip.

## Backpressure

No request waits unboundedly on a shared resource unless a setting turns its bound off:

- **ClickHouse pool:** a bounded wait, then `OVERLOADED`
  ([ClickHouse client](#clickhouse-client)); a statement of a review brief's stored sections
  first waits for the pool's share up to its class deadline (no ceiling at 0).
- **Document bucket:** 8 transfers and 4 streams per process, each a bounded wait
  (`LOOM_CH_POOL_WAIT_MS`), then `OVERLOADED`; listings and deletes (erasure, the sweep)
  wait for one of 4 slots of their own.
- **Rate limits:** 429 `RATE_LIMITED` with `Retry-After`. Over MCP the transport waits once
  for a short hint (`LOOM_MCP_RATELIMIT_RETRY_MAX_WAIT_S`) and re-checks.
- **Search embeddings:** `LOOM_MEMORY_SEARCH_EMBED_BOUND_S` (2.5 s) per attempt on every
  embed a memory search makes and on a knowledge search's query embed, retried
  `LOOM_MEMORY_SEARCH_EMBED_BOUND_RETRIES` times (1). Then a query embed answers 503
  `EMBED_TIMEOUT`, `memory.ask` answers without its knowledge read, a sub-query,
  set-expansion phrase or date-difference operand drops its leg, and an entity drops its own
  boost; each leg says so in `degraded`.
- **Search reranker:** `LOOM_MEMORY_SEARCH_RERANK_TIMEOUT_S` (8 s) for the provider call,
  connect included, of every reranker kind; past it the search keeps its input order and
  says so in `degraded`.
- **Telemetry queues:** the `agent_events` emitter (10,000 rows) and the events stream
  (20,000) drop and count rows when full (`dropped_queue_full`, `dropped_flush_failed`),
  logging the first drop and every 1000th. Delivery is at most once.
- **Workers:** every pass is bounded by batch size and deadline.
- **Budgets:** an op over its `budget_p99_ms` still answers and leaves a `budget.violated`
  row (at most one per op per `LOOM_BUDGET_VIOLATION_AUDIT_INTERVAL_S`, 60 s).

## `SCHEMA_PENDING`

A server built from a newer commit than its schema (a branch server with
`LOOM_BOOT_MIGRATE=false`, or a colour that booted before its migrations) can name a table
that does not exist yet. `server/core/ch_schema_guard.py` (`guard_pending_schema`) refuses such a statement
with 503 `SCHEMA_PENDING`, naming the table and migration. A retrieval leg that treats a
failed read as optional continues without it, and the ledger row records the table. DDL is
never refused.

The pending set comes from the migration ledger (`server/core/schema/status.py`),
cached 60 s per process. When the ledger reports
nothing applied or more than 25 pending files, the guard goes idle with one warning.
`/v1/health` reports `schema.pending`, and a blue/green switch waits for it to be empty.

## Worker supervision

`server/workers/supervisor.py` runs each enabled worker as its own asyncio task:

- **Stagger.** The first pass waits `crc32(name) % interval`, except that a worker whose
  output table is empty runs at once, and a worker whose last pass is older than its
  interval starts within 300 s of boot.
- **Deadline.** A pass past `min(4 × interval, 900 s)`, floored at 60 s (unless the worker
  declares its own), is cancelled and counted as a failure.
- **Backoff.** A failed pass waits `min(60 s, 2^(n-1) s)`. A pass cut at its deadline, or a
  failed pass of a worker whose interval is longer than its deadline, waits the interval.
- **Degraded.** Three consecutive failures log `DEGRADED`; the streak is
  `loom.worker.consecutive_failures{worker}`, and a pass with a failed leg counts in
  `loom.worker.partial_failures`.
- **Status.** Each pass writes a `loom.worker_status` row (`GET /v1/admin/workers.status`);
  a resume cursor lets a new colour continue a long scan.
- **Shutdown.** `stop_all` cancels the tasks, waits up to 10 s, then flushes status rows.

A worker's exceptions stay in its task. Workers write absolute values or new versions, so
a pass that runs twice converges.

## Repair workers

| Worker                    | Repairs                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | Guarantee                                                                                                                                                                                                                                       |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `projection_repair`       | Replays failed projections (evidence links, chunks, graph side tables, the expiry sweep's search mirror) logged in `loom.memory_projection_failures`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | Unsupported entries stay for inspection.                                                                                                                                                                                                        |
| `entity_extractor`        | Extracts entities onto rows that have none; re-emits `memory_embeddings` rows whose `entities` diverge from `memory`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | Every searchable row eventually carries its entities.                                                                                                                                                                                           |
| `orphan_vector_reconcile` | Tombstones embedding and entity-vector rows whose memory is tombstoned or gone, after a grace period.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | No vector outlives its fact.                                                                                                                                                                                                                    |
| `embedding_worker`        | Embeds `embedding_dim = 0` stubs newest first; re-embeds stubs from an older model. Its orphan scan is the repair, not the path: it queues a memory older than the grace (`orphan_vector_reconcile_grace_seconds`) whose key holds no live embedding row (a write that failed before its stub, a row written by a build one release behind). A pass that reads only the memories created in the last `embedding_worker_orphan_recent_seconds` also queues one whose key holds live embedding rows, none of them the memory's text under the served model: a copy over a key that held a vector, whose stub write failed. A younger one may be a write between its memory insert and its embedding insert, and is left alone. Under the Postgres memory authority a memory whose search document a delivery still owes is left to that delivery at any age; one whose delivery is parked is queued. The scan reads its oldest candidates first, so while every one of them is owed a document, a memory behind them waits until each of those deliveries stores its document or, at `pg_delivery_max_attempts` failed publishes, publishes a stub in its place or is parked; a pass that counts no attempt (ClickHouse answering with a state that clears on its own) extends the wait by as long as that state lasts. One that only a windowed pass queues is not queued once it has left the window. The repair queues a stub and retires nothing. A vector of other text under a memory created before that window stays until the key is written again or `memory.reindex` runs with `force`. | A row that fails 5 times is marked `embed_failed_at` and skipped; `memory.reindex` re-embeds it.                                                                                                                                                |
| `erasure_recovery`        | Resumes sagas stuck `in_progress` or `failed` from `steps_completed`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | After `max_attempts` (5): terminal `failed` plus an `erasure.abandoned` audit row. An attempt that found a credit-retraction claim held by another erasure, or whose worker-credential step deleted account rows and left more, is not counted. |
| `task_lease_sweep`        | Returns expired leases to `todo`, or `blocked` after their attempts; resumes deferred tasks.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | A crashed agent's task is not lost.                                                                                                                                                                                                             |
| `audit_verifier`          | Recomputes audit hashes and verifies the checkpoint chain.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | Tampering is reported, not repaired.                                                                                                                                                                                                            |

## Fail-closed choices

These refuse instead of degrading, because degrading would widen access or lie about a
deletion:

- **Revocation.** Until a process has loaded the revoked-token set once, every token gets
  503 `AUTH_UNAVAILABLE`. After that, a ClickHouse outage keeps the last snapshot.
- **Authorization.** A failed read of the subject's grant map answers 503, unless the
  process holds a cached entry younger than `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS`
  (600 s) that no grant change has superseded, which it serves
  ([tokens](security.md#tokens)). The single grant lookup
  (`authz.grant_role_for`) counts a failed read as no grant. A restricted namespace whose
  classification cannot be read is denied.
- **Boot migrations.** A failed migration stops the process before any worker starts.
- **Erasure.** A federated backend that cannot confirm deletion fails its step; residue
  anywhere in scope fails the saga.
- **Dev signing secret.** A deployment that requires auth refuses to start with the
  checked-in secret.

These fail open, counted or logged, because refusing would take the service down for an
availability control: traffic classification, the rate limiter, the idempotency cache read,
the audit insert (except the two restores in [data-loss boundaries](#data-loss-boundaries)),
boot calibration, the embedding caches and every telemetry write. See
[security](security.md).

## When a dependency is down

| Down                  | What happens                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| ClickHouse            | `/v1/health` answers 503 and `ops.incidents` lists a `readiness`/`clickhouse` error; `/v1/health/live` stays 200. `/v1/health/ready` stays 200 on a replica that passed its startup gates: with auth required until the revocation snapshot or the signing keyring is older than `jwt_revocation_max_stale_seconds`, with auth off for the whole outage. A replica still starting stays unready. Requests that cannot reach ClickHouse answer 503 `BACKEND_UNAVAILABLE` with `Retry-After` (a stalled one `OVERLOADED` or `BACKEND_TIMEOUT`). Tokens verify on the last revocation snapshot. Workers fail their passes and back off.                                                                                                                                                                                                                                                                                                                                                                                                           |
| Embedding provider    | `memory.set` and `memory.bulk_set` fail with 503 `PROVIDER_UNAVAILABLE` once the client's tries are spent: no fact is stored without its vector. Paths that can wait store a stub for `embedding_worker` in the same call: `memory.promote`, chunk embeds, and the writes that store a memory without its vector (`memory.copy_to`, `memory.cross_promote`, a copy rule's run, `namespace.restore`). A conversation turn is stored with its embed error recorded and stays unembedded (nothing retries it); `conversation.compact` writes no summary and tombstones no turn (`embed-failed`). Unless the query's vector is in the embedding cache, `memory.search` and `knowledge.search` fail with 503 `EMBED_TIMEOUT` when the provider hangs past the search's bound and with 503 `PROVIDER_UNAVAILABLE` when it answers errors, and `memory.ask` answers without its knowledge read. A hung provider sets no health flag (the log shows `search embed exceeded`); one that answers errors shows `provider_failing:<name>` on `/v1/health`. |
| Embedding key missing | The process serves the fake embedder, with an error log and a `problems` entry; searches match only rows written under the fake model.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| LLM provider          | Each call retries (four attempts). Fail-open stages (HyDE, rerank, the extraction verifier, titles) are skipped; extraction and `memory.ask` synthesis have no substitute, and the ask answers 503 `PROVIDER_UNAVAILABLE`. `LOOM_LLM_FALLBACK_MODEL` hands an outage to a second model.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Document bucket       | Uploads and downloads of originals kept in the bucket answer 503 `BACKEND_UNAVAILABLE`, and a download of one that is gone 410. An erasure step that reaches the bucket fails closed and `erasure_recovery` retries it. The originals sweep records the pass's failure and its bucket walk resumes from its cursor on the next pass.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| Langfuse, ClickStack  | Tracing and export drop; requests are unaffected. A configured erasure backend that is down fails its saga step, and recovery retries it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |

**Why `memory.set` fails instead of storing a stub:** a stub is invisible to every search
leg until embedded, so a caller told "stored" would not find its own write. Failing lets it
retry with its idempotency key.

## Blue/green rollback

`./redeploy.sh` starts the idle colour and switches only after its `/v1/health` reports
`status: ok`, ClickHouse reachable, `schema.pending` empty, no degraded provider and no
embedding width mismatch, within `LOOM_REDEPLOY_READY_TIMEOUT_S` (a script variable, 180 s).
The old colour is stopped, not removed, and its image tagged `loom:prev`.
`./redeploy.sh --rollback` starts it and switches back. Every migration is additive
(`tests/unit/test_migrations_additive.py`), so the previous build runs against the newer
schema. See [upgrades](../operations/upgrades.md).

## A replica that dies mid-migration or mid-reconfiguration

Every process is a provider participant: one row in `loom._provider_participants`, written
every 10 s from a thread of its own, and a User-Agent naming its id on every ClickHouse
query it sends. A participant counts as stopped when it retired, or when its last heartbeat
is older than 60 s (server clock) and `system.processes` shows no query of its own on any
node. Nothing else counts: an unreachable process is not a stopped one.

- **Killed mid-migration.** Migrations hold the migration lock only (`ttl_s`, renewed while
  they apply), never the provider lock, which a boot holds just to check that no rebuild is
  unfinished. A second container takes the migration lock over once it expired and applies
  what is left.
- **Killed holding the provider lock** (a rebuild step, a saved configuration). The key's
  TTL is 60 s, renewed every 20 s; a contender takes it over once it expired and the
  holder's participant counts as stopped. `loom provider-lock clear --holder <holder>`
  frees one whose holder has no participant row, which never counts as stopped.
- **Killed mid-reconfiguration.** An expired heartbeat remains a blocker until the
  exact process dies or completes guarded shutdown. A trusted local process can
  verify its PID, namespace, boot and start identity, then retire it after all
  cross-replica queries settle. Use `loom participant retire --participant <id>` on
  that trusted host. Pod deletion or replacement and namespace changes alone do
  not prove death. The workers leader prunes only certified permanent retirements
  older than a day; unknown legacy rows remain visible.
- **A boot that fails after enrolling** remains nonretired unless all its actual
  producers and writes stop. A shutdown deadline does not turn cancellation into
  a retirement certificate.

A process frozen past its heartbeat (a stopped container, a VM pause) holds the
transition until it resumes and drains, or an operator retires it.

## Data-loss boundaries

- **Acknowledged writes.** A successful `memory.set` has committed both its rows.
- **Telemetry and audit rows.** A crash loses the unflushed `agent_events` queue (flushed
  every 100 ms), events-stream queue (every `LOOM_EVENTS_STREAM_FLUSH_INTERVAL_S`, 1 s) and
  read batch (sent every half second), which holds the exposure and read-receipt rows a read
  leaves after its answer ([read receipts](read-receipts.md)). The events stream carries
  budget violations only. Audit and search-trace rows are inserted directly; a failed audit
  insert is logged and fails only the two ops that depend on their record, a
  `memory.restore` that undoes a retirement and `namespace.restore`
  ([audit limits](../features/observability/audit.md#limits-and-failure-modes)). Retrieval
  reads none of them.
- **After-response projections** lost in a crash are rebuilt by the repair workers.
- **ClickHouse OSS single node.** No replication and no point-in-time recovery. ClickHouse
  Cloud, or a replicated OSS cluster, is the production path. Back up with ClickHouse
  `BACKUP` or native backups; `dev/backup_loom.py` moves a deployment, an org or a
  namespace, it is not disaster recovery. See [backup and recovery](../operations/backup-and-recovery.md).
- **Files outside ClickHouse.** Document originals are in ClickHouse
  (`loom.document_blobs`), or, for those written with `LOOM_DOCUMENT_OBJECT_STORE=s3`,
  in an S3-compatible bucket, which is backed up with the bucket's own versioning or
  replication; a lifecycle rule bounds how long those copies keep erased originals. Code
  mirrors live on a volume and re-clone from the remote ClickHouse records on a host
  without them. Provider reconfiguration keeps nothing on the host
  ([provider reconfiguration](provider-reconfiguration.md)).
- **A move to another host or ClickHouse.** Carry ClickHouse, the env config,
  `LOOM_JWT_SECRET` and, while rows name objects in it, the document bucket; everything
  else comes back
  ([moving a deployment](../operations/backup-and-recovery.md#moving-a-deployment)).

## Capacity

A server process keeps no durable state, so web capacity scales by running more processes.
ClickHouse does the retrieval work (vector scans, text indexes, graph walks), so capacity
past the Python tier is ClickHouse capacity. The workers do not scale by replication: one
supervisor runs them. Procedures are in [deployment](../operations/deployment.md) and
[performance tuning](../guides/performance-tuning.md).

| Tier                       | Scales by                                                  | Bounded by                                                                |
| -------------------------- | ---------------------------------------------------------- | ------------------------------------------------------------------------- |
| Web (HTTP, MCP, dashboard) | More containers behind a load balancer; `LOOM_WEB_WORKERS` | Python CPU per process; the per-process pool; per-replica rate limits     |
| Background workers         | One supervisor per deployment; a larger workers container  | Pass duration against interval; provider quota for LLM and embedding work |
| Retrieval and storage      | ClickHouse compute, memory and storage                     | Rows scanned per tenant read; merge pressure under ingest                 |
| Providers                  | Provider quota and batch sizes                             | Provider rate limits; `loom.embed.pending` shows the embedding backlog    |

Those tiers hold in both deployment modes. A ClickHouse-only deployment, the default for
smaller deployments, scales by ClickHouse compute, memory and storage and by more web
replicas; past one ClickHouse service and one worker supervisor its next step is the move
to the Postgres authority, which lands with `loom authority migrate --apply`, not available
in this build ([authority migration](authority-migration.md#status)). Under the Postgres
authority with a router, a deployment also grows by cells: each cell is a whole deployment
with its own Postgres and ClickHouse, and a later cell places its own configured and JIT
orgs ([cells](cells.md#a-later-cells-attach)). Created orgs go to the open cell with the
most room among the first cell and the later cells that, like it, sign in with passwords,
and stay on the first cell when it signs in through an IdP
([where new orgs go](cells.md#where-new-orgs-go)).

### Web tier

| Knob                             | Effect                                                                                                                                                                                                                                       |
| -------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| More web replicas                | N identical replicas behind a load balancer, all with `LOOM_BACKGROUND_WORKERS=auto`.                                                                                                                                                        |
| `LOOM_WEB_WORKERS`               | uvicorn processes per container; unset, the image starts one per CPU the container may use, at most one per GiB of memory and at most 8. Each process runs its Python on one core; the local embedder gives each an equal share of the CPUs. |
| `LOOM_REPLICA_COUNT`             | Floor of the replica count that divides each rate-limit bucket's rate (the live serving `loom.instances` rows, below).                                                                                                                       |
| `LOOM_LATENCY_BUDGET_MULTIPLIER` | Scales every op's `budget_p99_ms` before a budget violation fires (default 1.0).                                                                                                                                                             |

A new replica serves once `/v1/health/ready` answers 200: ClickHouse has answered and a
successful ledger read found no migration pending (both checked until they first pass,
and not again in that process), the revocation snapshot and signing keyring are loaded
and fresh, the tracker registry and runtime overrides have loaded once (boot waits up to
`LOOM_BOOT_WARMUP_TIMEOUT_S` for both), the similarity calibration is adopted, its
configuration matches the deployment's, and the sandbox runs where it is required. On
SIGTERM it answers 503 there and keeps serving for `LOOM_SHUTDOWN_READY_DELAY_S` before
its port closes. Read-your-writes across processes is handled by the stores, not process
affinity: by ClickHouse's waited inserts, committed or batched, and sequential re-reads, and
under the Postgres authority by the search barrier's one statement over the deliveries still
owed and the unconfirmed markers ([storage authority](storage-authority.md#search)).

### ClickHouse client

`server/core/ch.py` gives each process one pool and one admission semaphore of the same
size, and a share of half the pool, at least one slot, that the review brief's stored
sections wait for first.

| Setting                                         | Default | Effect                                                                                                                                                              |
| ----------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_CH_POOL_MAXSIZE`                          | 64      | Connections and concurrent statements per process; a batched insert holds one for its wait and flush.                                                               |
| `LOOM_CH_POOL_WAIT_MS`                          | 500     | Wait for a slot; past it 503 `OVERLOADED` with `Retry-After: 1`, except that a statement in the share waits once more 1 s later. 0 disables the gate and the share. |
| `LOOM_CH_TIMEOUT_READ_S`                        | 30      | Read deadline.                                                                                                                                                      |
| `LOOM_CH_TIMEOUT_WRITE_S`                       | 60      | `INSERT` / `UPDATE` deadline.                                                                                                                                       |
| `LOOM_CH_TIMEOUT_DDL_S`                         | 300     | DDL, `OPTIMIZE`, `SYSTEM` deadline.                                                                                                                                 |
| `LOOM_CH_BATCHED_INSERTS`                       | true    | Batch the inserts written on every request, each holding a connection for its wait; false commits them, one part each.                                              |
| `LOOM_CH_BATCHED_INSERT_WAIT_MIN_MS`            | 10      | Shortest wait of a batched or waited async insert, what a lone insert waits; the connection is held for the wait.                                                   |
| `LOOM_CH_BATCHED_INSERT_WAIT_MAX_MS`            | 50      | Longest wait of a batched or waited async insert a request waits on; the connection is held for it.                                                                 |
| `LOOM_CH_BATCHED_INSERT_BACKGROUND_WAIT_MAX_MS` | 200     | The same for the usage-event flusher's ticks and drain and the write-mark flush.                                                                                    |

**Why a bounded wait:** when ClickHouse slows, an unbounded queue turns every request into a
client timeout after the work was queued anyway. A short wait fails fast with a 503 the
client retries. The gauges `loom.ch.pool.in_use`, `waiters`, `overloaded_total` and
`timeouts_total` show which side is saturated, and `share_in_use` and `share_waiters` show
the pool's share, where the review brief's stored sections wait
([the pool's share](clickhouse.md#statement-classes-deadlines-and-traffic-classes)).

### Traffic classes

Every call has a class: `production`, `interactive` (default), `bench` or `background`
(set by the supervisor, never by a request). It comes from the token claim, else the
namespace registry, else the request hint. It changes scheduling, never results:

- ClickHouse read settings per class (`LOOM_CH_SETTINGS_BY_TRAFFIC_CLASS`): `production`
  priority 1, `interactive` 2, `background` 5 with 3 threads, `bench` 10 with 4 threads.
- Rate-limit buckets (`LOOM_RATELIMIT_CLASS_FRACTIONS`; `bench` gets half).
- LLM policy per class (`LOOM_LLM_POLICY_BY_TRAFFIC_CLASS`).

A fresh `bench-…` namespace is classed `bench`, so a load test does not starve production.

### Rate limits

`server/core/ratelimit.py` keeps token buckets per (namespace, op class) and per (org, op
class); the org tier is three times the namespace tier. A subject tier per (org,
credential, op class) takes a fraction of the org bucket (`LOOM_RATELIMIT_SUBJECT_FRACTION`,
default 1.0, the org bucket's size). An optional per-actor tier takes a fraction of the
namespace bucket (`LOOM_RATELIMIT_ACTOR_FRACTION`, 1.0 = off). For the two worker classes
(`source.worker.poll`, `source.worker.write`) a trust-domain tier per (org, trust of the
calling agent, op class) divides the org's limit among the trust domains active in the
last minute; it is drawn and given back with the org bucket
([many sources in one org](document-sources.md#many-sources-in-one-org)). A call must pass
every bucket, and a refusal decrements none.

A call draws its buckets in two charges:

- **Early, from the token.** Once the token is verified and the body parsed, and before
  session protection, branch resolution, validation, authorization or the MCP screen read
  or write anything, the call draws its org bucket and its credential's subject bucket,
  both or neither. The class is what is known without a read (the token claim, the cached
  registry class, the request's hint or bench prefix). An early refusal is ledgered with
  the token's identity and no body; on MCP it is a tool result at once, with no
  server-side wait.
- **Late, after authorization.** The namespace and actor buckets, drawn before the
  `namespace.restricted_access` audit row and the first-write registration, so a call the
  namespace tier refuses leaves neither. An op that names no namespace draws nothing late,
  except the org bucket of a wildcard-org token (below).

A call refused before its handler starts gets its org token back; the subject token stays
spent, paying for the gate work the call caused. A token that earns only refusals
therefore empties its own subject bucket and leaves its org's full, and a client retrying
into one empty namespace spends no org budget the org's other namespaces draw.

The credential is the bearer's own subject: an end-user issuer for its users' tokens, so an
issuer rotating user ids shares one bucket. A trusted caller (`LOOM_TRUSTED_CALLERS`) acting
for its users draws no subject bucket, and its refused calls keep their org token, so its
org bucket bounds every call it relays, admitted or not. A wildcard-org service account
draws only its subject bucket early, and its org bucket in the late charge against the
target org, whether or not the op names a namespace. With auth off there is no subject tier.

`knowledge.upload`, `knowledge.download` (as `knowledge.get`), `task.watch` (as
`task.updates`, once per stream) and the assistant's chat route take the same two charges.

| Op class                    | Covers                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | Capacity | Refill / s |
| --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- | ---------- |
| `memory`                    | `memory.*`, `conversation.*` (except the exact-key reads and `memory.import`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | 100      | 17         |
| `memory.read`               | Exact-key reads: `memory.get`, `bulk_get`, `history`, `working_memory.get`, …                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | 300      | 50         |
| `memory.import`             | `memory.import`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | 10       | 2          |
| `knowledge.search`          | `knowledge.search`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | 20       | 3          |
| `knowledge.query`           | `knowledge.query`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | 20       | 3          |
| `knowledge.read`            | The other `read_only` `knowledge.*` ops, `knowledge.inspect`, `knowledge.schema_checks.list`, `knowledge.grep` and `knowledge.citations.check` aside (`knowledge.get`, `knowledge.list`, …), the writer reads `knowledge.corrections.get`, `knowledge.corrections.list` and `knowledge.source.worker_resources`, and the admin reads `knowledge.suites.get`, `knowledge.suites.list`, `knowledge.suites.results`, `knowledge.gaps.list`, `knowledge.query_history.list`, `knowledge.source.worker_profiles`, `knowledge.source.push_status` and `knowledge.source.worker_assign_preview` | 50       | 10         |
| `knowledge.citations.check` | `knowledge.citations.check`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | 10       | 1          |
| `knowledge.add`             | Every other `knowledge.*` op, `knowledge.inspect`, `knowledge.schema_checks.list`, `knowledge.grep`, `knowledge.synthesize` and `knowledge.dedup_list` included                                                                                                                                                                                                                                                                                                                                                                                                                          | 10       | 2          |
| `code`                      | `code.*` (except `code.outcome`, which draws from `memory`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | 60       | 10         |
| `insights.query`            | `insights.query`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | 20       | 3          |
| `assistant.ask`             | `assistant.ask` and the assistant's chat route                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | 10       | 1          |
| `skill.delete`              | `skill.delete`: each one queues a rewrite of the skills table                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | 10       | 1 / 60     |
| `run.progress`              | `run.progress`: a client's reports of its run's live state                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | 100      | 50         |
| `default`                   | Everything else                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | 50       | 10         |

These are the namespace-tier defaults (`DEFAULT_LIMITS`, `op_class_for`):

- **Per replica.** Buckets live in the process or host. Each replica's bucket refills at
  the rate divided by the hosts with a live serving `loom.instances` row, so the
  replicas' sum approximates the rate. It keeps the whole capacity, except
  `skill.delete`'s, which is divided too
  ([replicas](../operations/replicas.md#rate-limits)). `LOOM_REPLICA_COUNT` is the floor
  of that count, and the count while the rows cannot be read.
- **Within a host.** With `LOOM_WEB_WORKERS > 1`, processes share one bucket table in a
  memory-mapped file (`LOOM_RATELIMIT_SHARED=auto`, `LOOM_RATELIMIT_SHARED_PATH`,
  `LOOM_RATELIMIT_SHARED_SLOTS`). `/v1/health` reports `ratelimit.backend`.
- **Fail open.** A limiter error admits the call and is counted.
- **Bounded.** A process on its own buckets keeps at most 10,000 per tier and evicts the
  least recently used; the shared table evicts the least recently used slot in its probe
  window and keeps a per-process memo of at most 10,000 keys. Past the live capacity the
  org and subject tiers are approximate for keys active within their refill time.

**Why local buckets:** a ClickHouse round trip per admission would put the database on
every request's path to protect the database.

### Background workers

One supervisor runs per deployment. In `auto` mode every process of the deployment
(`LOOM_DEPLOYMENT=1`) contends for one lease, `workers_supervisor`: under ClickHouse-only a
key of the Keeper lock table `loom._migration_lock` (strict KeeperMap), its expiry judged on
the ClickHouse server's clock; under the Postgres authority a row of `loom.leases`, judged
on the Postgres clock (below). Outside the deployment (an iso or branch server on the same
store) `auto` runs no workers and the boot log says so; `on` runs them there, but only the
deployment's holder does the leader's work (retention ALTERs, tracker namespace rows, the
published configuration, the provider participant sweep). With T =
`LOOM_SUPERVISOR_LEASE_TTL_S` (default 30 s, at least 24):

| Step   | When                                                                         | Why                                                                                                                  |
| ------ | ---------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| Renew  | every T/6; a failed renewal is retried every T/12                            | Several failures fit before the holder gives up                                                                      |
| Lose   | T/2 after the last renewal that landed was sent                              | Measured from the send, so the server's stamp is never earlier                                                       |
| Stop   | at that deadline, even while a renewal call is still blocked                 | A hung call cannot keep the workers running; each call is sent once, cut at max(1, T/24) s (a Postgres call at T/12) |
| Drain  | up to T/6, so the workers are stopped by 2T/3                                | A workers child still running then is killed                                                                         |
| Expiry | T after the server stamped the last renewal; then another process takes over | T/3 of margin after the drain                                                                                        |

A holder that missed its renewals starts no new pass until it renews (a paused process
resuming does not run one beside the new holder), and one whose key or row still names it
takes the lease back at once instead of waiting out the TTL. A holder that finds the lease
taken stops its workers; when the holder dies, another process takes over after T. A process
that becomes the holder after boot does the leader's boot work too (tracker namespace rows,
published settings, `LOOM_RETENTION_*_DAYS`).

Stopping the workers cancels each pass at its next `await`. Work the cancel cannot reach (a
thread such as the PageRank or community computation, a pass that resumes after a pause
before its lease loop runs) stops at the pass's next `pass_context.check_stop()`, which the
long loops call between batches: the ingest legs, the SCIP delta rounds, `code_pr_history`,
`code_graph_stats` and `entity_communities`. It raises once the pass was stopped or the
lease is no longer fresh, so the pass sends no further write. A statement already sent still
lands: a KeeperMap key has no fencing token, and no write checks the Postgres row's.

Under the Postgres authority each take draws a token from `loom.lease_tokens`, larger for
every later term, and the holder passes it to its workers child. Takes and every process's
read of the holder use the pool; the holder renews and releases on a session of its own, one
per deployment ([connection budget](../operations/postgres.md#connection-budget)), so a pool
every request holds cannot cost it the lease. A renewal that finds no row (a `loom reconcile
--restored postgres` emptied the table) ends the term, and the round that ends it takes no
new one, so the workers stop before a later round takes a new term. Each call runs on the
serving event loop and is cut at T/12, its wait for that loop included, so a holder that
serves requests and whose loop stalls past T/12 at two renewals in a row loses the lease. A
renewal stays a synchronous commit, so a synchronous standby whose flush lags more than T/12
stops the workers in every process until it catches up: the holder's cut renewals still
commit on the primary, so the row stays live and no other process can take it
([durability](../operations/postgres.md#what-the-boot-checks)). One holder at a time holds
under `LOOM_PG_DURABILITY=synchronous` with an HA manager that keeps the synchronous set
([self-hosted Postgres](../operations/postgres.md#self-hosted-postgres)). Under `local`, or
a manager that empties `synchronous_standby_names` when its standby drops, a failover can
lose an acknowledged take, and two processes run the workers until the old holder's next
renewal finds no row, at most 2T/3 after its last acknowledged one; so can `loom reconcile
--restored postgres --allow-live`, for up to T/6 plus the drain.

A process stands aside (the holder stops its workers and gives the key up; a contender
does not ask) while:

- it drains after SIGTERM, so another process takes over during its ready delay;
- its configuration differs from the deployment's published one (it is not ready, and
  could write vectors in the wrong space or sign with the wrong root);
- a live `loom.instances` row of a newer build contends for the same lease.

The last is the rolling-upgrade hand-over. Each row carries its build's schema version
(its last migration number) and the lease it contends for right now: none while that
process drains, has drifted or gave the lease up, so such a row never makes an older
build yield. The hand-over fires only when the schema versions differ, so a code-only
release never hands over: the old holder keeps the workers until it stops. Once no
newer build is live (a rollback), the older one contends again. A process whose workers
child keeps failing to start gives the lease up for five minutes (below).

So:

- Several hosts can run in `auto`; one of them runs the workers. `on` skips the election.
- A second copy of the maintenance workers wastes ClickHouse work; a second copy of the LLM
  workers doubles their scans and spend.
- The holder runs the workers in a child process (`LOOM_WORKERS_PROCESS=child`), so a
  long pass does not share the event loop that serves its requests (passes on the
  serving loop roughly doubled request p90: `memory.get` 148 ms against 74–79 ms during
  a `code_ingest` pass). The child runs the
  supervisor and what its workers use (the ClickHouse client, the provider configuration,
  the event emitter, the tracker and repository registries), not the serving lifespan.
  It reads the lease deadline from its parent every second; the deadline stops moving
  once the lease is not fresh. The child is gone by that deadline plus T/6: it exits by
  itself then, its parent kills it then, and the kernel kills it when the parent dies
  (`PR_SET_PDEATHSIG`). The child's event loop beats to its parent every second, and
  `/v1/health` shows a child with no beat for 15 s as not alive. A draining process
  (SIGTERM) stops its workers, inline or in a child, and gives the lease up while it
  still serves. A child that exits within 60 s of starting five times in a row makes its
  process give the lease up and report `workers_lease_given_up`; another process takes
  the workers, and this one asks again five minutes later.

Worker work is not partitioned across processes. A worker keeps up through bounded passes:
a batch or time budget per pass (for example `embedding_worker` embeds up to
`LOOM_EMBEDDING_WORKER_BATCH_SIZE` (100) stubs; `usage_fold` folds up to 1000 memories
within 120 s) and the deadline above. The embedding worker starts no call in the second half
of its deadline and cuts the calls still running at three quarters of it, so a slow pass
writes the vectors and per-stub errors its calls found by then. A pass that routinely hits
its deadline means the workers container needs more CPU or the provider more quota.

### Process admission

Each server process caps what it takes at once (`server/core/admission.py`, applied to
every request by `server/transport/body_limit.py`). A request over a cap gets 429
`SERVER_BUSY` with a jittered `Retry-After` of 1 to 3 s and runs nothing. The Python,
TypeScript, Go, Rust and Ruby SDKs resend it for any op, as any 429; the Java and .NET SDKs
raise it with `retry_after`. Health checks take nothing.

| Pool         | Setting (default)                                                                             | Counts                                                                                                                                                                                                                               |
| ------------ | --------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Requests     | `LOOM_MAX_IN_FLIGHT_REQUESTS` (512)                                                           | Every request that is not held, an upload or a `POST /mcp`, until its last byte is sent; on `/mcp`, each JSON-RPC entry of a batch for its own run                                                                                   |
| Held calls   | `LOOM_MAX_IN_FLIGHT_HELD` (1024)                                                              | `task.watch`, assistant answers and `knowledge.download` for as long as they stream; `task.pull` and `task.updates` with `wait_seconds` above 0, once their input validates; an MCP call while it waits out its namespace rate limit |
| Body bytes   | `LOOM_MAX_IN_FLIGHT_BODY_BYTES` (192 MiB)                                                     | A JSON body's bytes as they arrive (a chunked one in 1 MiB steps until its last chunk, then its size), then its parsed size before it is parsed                                                                                      |
| Upload bytes | `LOOM_MAX_IN_FLIGHT_UPLOAD_BYTES` (0: one `LOOM_KNOWLEDGE_UPLOAD_MAX_BYTES` file at its peak) | `knowledge.upload` bodies at 5x their size, their measured peak with headroom                                                                                                                                                        |
| Uploads      | `LOOM_MAX_IN_FLIGHT_UPLOADS` (4; 1 on Loom Lite)                                              | `knowledge.upload` calls reading or storing a body                                                                                                                                                                                   |

- **Held calls have their own pool** because they last: a long-poll waits up to 30 s and
  a stream up to 10 minutes, re-reading ClickHouse every few seconds. In the request pool,
  agents waiting on their inboxes would refuse every other op. When the held pool is full
  a long-poll keeps its request slot and waits there; it is never refused or cut to an
  immediate answer, which would turn each client's inbox loop into back-to-back calls. A
  stream past the pool gets 429.
- **A JSON body reserves its parsed size.** The parsed objects and the validated model
  outweigh the wire for small values (over 100x for a list of empty items), so before
  parsing the transport tops the reservation up to 3x the wire plus 320 bytes per JSON
  value, counted from the body's `,`, `[`, `{` and `:` bytes. Both constants are measured
  by `tests/unit/test_admission.py`. A body whose reservation exceeds the pool less its
  [tenant reserve](#tenant-reserve) gets 413 `PAYLOAD_TOO_LARGE`: at the defaults, a body
  with more than about 600,000 values.
  The op transports, the assistant route, OAuth client registration and SCIM reserve it;
  the admin routes' small bodies, which FastAPI parses itself, count their wire bytes only.
- **Uploads have their own byte pool**, so concurrent uploads can refuse only other uploads.
  The peak factor is measured on the process's resident high-water mark against a ClickHouse
  server by `tests/integration/test_upload_peak_memory.py`, which holds chDB to the same
  factor where chdb is installed. A file larger than the pool allows gets 413; at the
  default the pool admits one full-size file per process, or several smaller.
- **Bytes are reserved when the route first reads the body**, which an op route and an
  upload do after verifying the bearer; `POST /mcp` reads its body first, to know whether
  its methods need a token. A body that stalls keeps its reservation; the bundled proxy
  buffers request bodies, and Loom Lite listens on loopback.
- **A request made inside an admitted one** (an assistant's tool call through the
  in-process transport) takes no slot, reserves no bytes and takes no tenant slot, so an
  answer admitted once is not refused at a later tool call. Its rate limits still apply.
- **Memory.** At startup the server warns, and still starts, when the two byte pools exceed
  half of a process's share of memory: the cgroup limit (else MemTotal) over the web
  workers, or on chDB half of it, the other half being the engine's. The defaults, 192 MiB
  and 5x 64 MiB, take half of the 1 GiB the image sizes each web process by, so a stock
  image does not warn. The pools bound request bodies, not what a handler builds from them.
- **Telemetry.** `loom.admission.in_use` (by pool) and `loom.admission.refused_total` (by
  reason: the pool, `tenant_reserve` when the pool had room and its [tenant
  reserve](#tenant-reserve) refused the org, or `too_large` for a 413).

### Tenant slots

Each process also counts every org's calls (`server/core/tenant_slots.py`), so one org
cannot take a process's pools. A call over its org's share gets 429 `RATE_LIMITED`.

| Count      | Per process                                                                                                                    | Counts                                                                                                                                                                                                                                                                                             |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Requests   | `LOOM_TENANT_MAX_CONCURRENT_REQUESTS` (256) over replicas × web workers, at least `LOOM_TENANT_MIN_IN_FLIGHT_PER_PROCESS` (16) | Every call that is not held, from its early rate charge until it ends (on MCP, each `tools/call` entry), uploads included. A call whose token names no org (a wildcard-org token's, or one with no token) is counted from its authorization, against its target's org (on an org host, the host's) |
| Held calls | `LOOM_TENANT_MAX_CONCURRENT_HELD` (256) over replicas × web workers, at least 1                                                | `task.watch` and `knowledge.download` until their last byte, assistant answers, long-polls moved to the held pool, and MCP calls moved there while they wait out a namespace rate limit                                                                                                            |

- **Held calls do not take request slots.** An org whose agents wait on their inboxes keeps
  its whole request share for its other ops. A long-poll, or an MCP call waiting out a
  namespace rate limit, moves only when both its process's held pool and its org's held
  share have room; otherwise it waits as a request and is never refused. A stream past
  its org's held share gets 429.
- **The held share's floor is one, not 16,** because each held call re-reads ClickHouse
  every 2 s while it waits and is charged once: one org's held re-reads come to at most
  the larger of `LOOM_TENANT_MAX_CONCURRENT_HELD` and the process count, over 2, reads per
  second across the deployment. Across
  all orgs the bound is `LOOM_MAX_IN_FLIGHT_HELD` × processes / 2; a watch of a busy
  inbox reads again at once only after a read that returned events.
- **The request share has a floor** because the org and subject rate tiers bound an org's
  request rate across the deployment; the floor only bounds how many run at once. An
  org's deployment-wide in-flight bound is the larger of
  `LOOM_TENANT_MAX_CONCURRENT_REQUESTS` and 16 × processes (5,120 across 320 processes),
  while on each process it holds at most 16 of the 512 request slots. A strict
  deployment-wide count would put a store round trip before every op.
- **One org's own request cap** (`/v1/admin/tenant_inflight.set`, a `tenant.inflight` row
  in `loom.runtime_overrides`) replaces its request share on every process, on every
  deployment shape, held to the request pool less its [tenant reserve](#tenant-reserve);
  its held share stays the formula's
  ([cell administration](../operations/cell-administration.md#set-one-orgs-request-cap)).
- At one replica the shares are 256, 64 and 32 per org at 1, 4 and 8 web workers. On a
  single process four orgs at their held share fill the 1024 held slots; past that a
  long-poll waits as a request and a stream gets 429 `SERVER_BUSY`.

### Tenant reserve

Shares and caps bound each org, but orgs within their shares can still fill a process's
pools together, and every pool hands a freed unit to whoever asks first. With
`LOOM_TENANT_POOL_RESERVE` above 0 (0 by default; a quarter in the [cell
values](../operations/clickhouse-cloud.md#a-multi-org-deployment)) every per-process pool
keeps that share of itself for orgs that hold little of it (`server/core/tenant_pool.py`):

| Pool                        | Size S                                                            | Reserve R   |
| --------------------------- | ----------------------------------------------------------------- | ----------- |
| Requests                    | `LOOM_MAX_IN_FLIGHT_REQUESTS`                                     | S x reserve |
| Held calls                  | `LOOM_MAX_IN_FLIGHT_HELD`                                         | S x reserve |
| Body bytes                  | `LOOM_MAX_IN_FLIGHT_BODY_BYTES`                                   | S x reserve |
| Uploads                     | `LOOM_MAX_IN_FLIGHT_UPLOADS`                                      | S x reserve |
| ClickHouse slots            | `LOOM_CH_POOL_MAXSIZE`, and half of it for a `bulk_share()` block | S x reserve |
| Postgres pooled connections | `LOOM_PG_POOL_MAX_SIZE` + 2                                       | the 2 added |

A unit counts against the org of the request that takes it: for the process pools the
verified token's org, else the org of its tenant slot; for ClickHouse and Postgres the org
of its tenant slot, and `-` outside a request.

- **The rule.** Any org takes units while the pool, with them, holds at most S - R. Past
  that only an org holding at most f = R / 8 units (rounded up, at least 2 for Postgres
  connections, which one request holds two of) with them may. Orgs holding more than f units
  therefore hold at most S - R together, and an org holding nothing is refused only when
  about 8 other light orgs fill the reserve, however many heavy orgs there are. A pool that
  refuses (the admission pools) answers as it always does, 429 `SERVER_BUSY`, counted as
  `tenant_reserve` when the pool had room; a pool that waits (ClickHouse, Postgres) hands a
  freed unit to the waiting org that holds the fewest, the oldest waiter among equals, and
  answers 503 `OVERLOADED` past its wait.
- **Before the org is known.** A request takes its slot on arrival, and `POST /mcp` reads
  its body, before a token is verified: those units count in the pool's total alone, and the
  request claims them for its org once the token is verified or its tenant slot is held,
  which the rule may refuse with 429 `SERVER_BUSY`. `POST /v1/{op}` and the assistant route
  claim at the token, before the body is read. A `POST /mcp` batch's body counts as its
  first entry's org's, and each entry's slot as its own org's.
- **One body takes no reserve.** A body that needs more than S - R bytes gets 413 with
  `limit_bytes` S - R, 144 MiB at a quarter.
- **An org's own request cap** is held to S - R of the request pool, 384 of 512 at a
  quarter, so no override lets one org into the reserve.
- **Postgres adds, ClickHouse carves.** Carving 2 of a small Postgres pool would refuse a
  lone org's bursts, so a web process opens up to 2 more connections, which the chart's
  [connection budget](../operations/postgres.md#connection-budget) counts. Adding to the
  ClickHouse pool would let every process send more statements to the shared service, so
  its reserve comes out of the pool: an org alone runs up to 48 of the default 64 at once.
- **Upload bytes keep no reserve.** One full-size upload's peak is the whole pool, so the
  first upload past it is refused whatever its org holds.
- **Where it is kept.** Only a process that serves requests keeps the reserve; the workers
  child and a command run no request. At 0 every pool admits as before, room only and first
  come first served, and nothing in the reserve sends a statement or waits on a store.

### Batch sizes and queues

| Path                              | Bound                                                                                                                         |
| --------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| Request body                      | `LOOM_MAX_REQUEST_BYTES` (32 MiB); 413 above it, or above the body pool once parsed ([process admission](#process-admission)) |
| `memory.bulk_set`                 | Up to 1000 entries in one `embed_many`; conflict checks up to `LOOM_BULK_CONFLICT_CHECK_MAX_ENTRIES` (200)                    |
| `memory.bulk_get`                 | Up to 1000 keys                                                                                                               |
| `memory.set_from_messages`        | Up to 400 messages                                                                                                            |
| Embedding requests                | OpenAI: up to 2,000 inputs and 300,000 tokens a request, counted as UTF-8 bytes without tiktoken; Gemini: up to 100 inputs    |
| `agent_events` emitter            | Queue of 10,000 rows, flushed every 0.1 s or 500 rows                                                                         |
| Events stream (budget violations) | Queue of 20,000, flushed every `LOOM_EVENTS_STREAM_FLUSH_INTERVAL_S` or `_FLUSH_BATCH` rows                                   |
| Worker status rows                | Flushed every 15 s or 200 rows                                                                                                |

### Vector cost

A memory stores up to two vectors (value and key) of `Array(BFloat16)`: 6 KiB at 1536
dimensions, 12 KiB at 3072. Storage and scan bytes grow linearly with `LOOM_EMBEDDING_DIM`.
There is no HNSW index, so a read scans every vector of the tenant's namespace and latency
grows with namespace size. Quantized codes shrink the scan where the codec can be on
([gated settings](clickhouse.md#gated-clickhouse-settings)).
Details are in [ClickHouse](clickhouse.md#vector-storage).

### Search cost per tenant

With no vector index a search costs the size of the namespaces it reads, so one org can take
the vector scans every other org waits on. These bounds keep that cost per tenant
(`server/core/tenant_slots.py`, `server/core/scan_slots.py`,
`server/memory/app/scan_ceiling.py`):

- **Vector-scan slots.** An org starts no new request scanning memory vectors while
  `LOOM_MEMORY_SEARCH_ORG_VECTOR_SLOTS` of its requests scan, across the deployment (default
  128, half the in-flight cap; 0 = no cap); each process takes its share, divided by
  replicas × web workers as `LOOM_TENANT_MAX_CONCURRENT_REQUESTS` is. A request holds one
  slot while any of its scans runs, and only its first scan of each org can be refused, so a
  wide search is not cut off halfway. Every read of `memory_embeddings` or `memory_chunks`
  in distance order on a request's path counts (`tenant_slots.vector_scan`), the summary
  legs and entity boosts aside; a search checks the share before its model calls, so a
  refused one spends none. A refusal answers 429 `RATE_LIMITED` with `Retry-After: 1`,
  unless the op drops the part that searched, as it does on any failure. An assistant answer
  is admitted or refused when it opens, and its tool calls are not refused after that. A
  write's checks against stored rows are not counted, as a refusal there would store a
  duplicate or miss a forget, and a worker's search is not capped. A `code.ask` enrichment
  from the deployment's bound memory namespace takes the asking org's slot, not the bound
  org's, so other orgs' asks do not fill its share; it holds that slot for the whole search,
  its query embed included. How a request's scans share the slot is in
  `server/core/tenant_slots.py`. That is the ClickHouse authority's bound; under the
  Postgres authority the next one replaces it.
- **Scan slots across the cell** (Postgres authority, `server/core/scan_slots.py`). A
  per-process share is one slot at a cell's process count, and a search runs many
  statements, several at once, so the share bounds neither how many of an org's statements
  run nor how many threads they take. Instead the cell counts each org's slots in the
  UNLOGGED Postgres table `loom.org_scan_slots`: the org's own rows,
  `LOOM_MEMORY_SEARCH_ORG_VECTOR_SLOTS` of them, and under org `''` the cell's pool of
  `LOOM_MEMORY_SEARCH_CELL_POOL_SLOTS` (default 0), which an org claims only once its own
  are all held. Every ClickHouse read of a memory search (`memory.search`, `memory.ask`, an
  assistant's tool call), a `knowledge.search`, a conversation search, a `loom_search`, a
  `memory.stack`'s procedure match and knowledge layer, and a `context.pack`'s search
  sections (memories, procedures, knowledge, conversations) counts, its side legs', nested
  passes' and spawned tasks' included. A `loom_search`, a `memory.stack` and a
  `context.pack` each count on one claim, a pack's stack on the pack's; a `code.ask`
  enrichment counts on the asking org, and a search a worker runs outside a request counts
  too. A request keeps one claim, which its first statement sends and its concurrent
  statements await; once its last statement ends the claim lingers
  `LOOM_MEMORY_SEARCH_SLOT_LINGER_MS` (25), so a statement that starts within it sends no
  claim, and then the release is sent. A model or embed call longer than the linger holds no
  slot. The claim is one statement, `FOR UPDATE SKIP LOCKED` on the org's lowest free row,
  else, once all the org's rows exist, the pool's, so no org within its own slots is refused
  because others hold the pool and the pool holds only orgs past their own. A claim that
  finds no row adds the org's rows and the pool's and claims again, also when a concurrent
  claim added them first, so a new org, a raised `LOOM_MEMORY_SEARCH_ORG_VECTOR_SLOTS` and a
  table a crash or failover emptied get the org's own rows before the pool. Where no row is
  free a request's first claim answers 429 `RATE_LIMITED`; a later claim, and any claim of a
  request admitted earlier (an assistant answer) or of a worker's search, waits behind one
  poller a process and org, 20 ms doubling to 500 ms, for up to a statement's bound, then
  answers 429. A poller stops once no statement of its request waits for it. A hold runs
  40 s from before the claim or renewal that confirmed it was sent, a statement that starts
  more than 10 s into it first renews it by token, and each statement's `max_execution_time`
  ends a second before the hold does, so no statement outlives its slot even when its
  process dies; a renewal that finds the row taken ends the hold, and a lost release frees
  the row when the hold runs out. Each counted statement is sent read-only, so ClickHouse
  stops one its search cuts (at a deadline, or when the client goes) rather than run it past
  the slot it gave back. Each statement first takes one of
  `LOOM_MEMORY_SEARCH_SLOT_STATEMENTS` permits of its request (0 = no limit), before its
  ClickHouse pool slot, and runs on at most `max_threads` =
  `LOOM_MEMORY_SEARCH_SCAN_MAX_THREADS` (0 = unpinned), so one org runs at most (own slots +
  pool) × permits × threads threads, whatever its namespaces' sizes. Each counted
  statement's `log_comment` ends with `scan_slot` (`scan_slots.MARK`), the whole comment
  under private work, so `system.query_log` and `system.processes` tell it from the
  request's other statements, and `scripts/gates/scan_slots_check.py` judges a cell
  [under load](../operations/cell-administration.md#check-a-cells-scan-slots-under-load)
  against the bound. A claim Postgres does not answer fails the request with 503
  `POSTGRES_UNAVAILABLE`. A process exports the pool rows it holds
  (`loom.search.pool_slots_held`), and
  [`LoomSearchScanPoolHeld`](../operations/alerts.md#loomsearchscanpoolheld) fires while 80%
  of the pool stays held; the cell's figures are in [cell
  administration](../operations/cell-administration.md#size-a-cells-search-scan-slots).
- **Scope-size flag.** Past `LOOM_NAMESPACE_SCAN_CEILING_ROWS` vector rows in one namespace
  (default 1,000,000, the first ceiling the [scale
  measurements](../benchmarks/results.md#memory-at-scale) extrapolate for one read scope,
  where a search and every write's conflict check read about 0.6 GB), a `memory.set` or
  `memory.bulk_set` that stores a row in it, or an op that writes through them, carries
  `memory.search: namespace_over_scan_ceiling` on `degraded`, and `namespace.audit` reports
  the finding `namespace_over_scan_ceiling` with the rows past the ceiling (at 0 the audit
  neither runs the check nor lists it as skipped). The measurements count memories; the flag
  counts the most the fact leg's scan of the namespace reads: every row of
  `memory_embeddings`, both scopes, tombstones, unmerged versions and another model's rows
  included. Chunk vectors, which the chunk leg scans beside it, are not counted. A delete
  keeps its tombstone row, so it does not shrink the count; an `erasure.request` of the
  namespace removes every row of it, for one being retired. It is a flag, not a
  bound: the write is stored, and one that stores nothing (a merge) is not flagged. The
  write never waits for the count: each process counts in the background and judges a write
  by its last count, so a write before the namespace's first count in the process, or after
  a failed count, carries no flag. The count's lifetime and bounds are the
  `LOOM_NAMESPACE_SCAN_SIZE_*` settings in the [configuration
  reference](../reference/configuration.md).
- **Scope ceiling.** Past `LOOM_SEARCH_SCOPE_CEILING_ROWS` vector rows (default 1,000,000;
  0 = off), a `memory.search` or `memory.search_trace` that reads the whole namespace
  answers 422 `SCOPE_TOO_LARGE` with `field: read_scope`, before its slot or any model
  call. A search reads the whole namespace when it has scope `private`, no agent (or `*`,
  `-`), and no `user_id`, `session_id` or `session_ids`; a read scope narrower than the
  namespace sets them. The bound judges the request's shape, not the rows it reads: a
  narrowed search serves whatever it matches, so naming an agent that is the namespace's
  only writer, or `session_ids: ["-"]` over rows written with no session, scans as much as
  the refused search. It is judged on the flag's count, so a process's first such search,
  or one after a failed count, serves. Deletes keep tombstone rows and do not bring a
  namespace back under the line; an erasure of the namespace does, and a narrowed read
  serves either way. A search with
  `namespace_scope: taken_up` that reads its namespaces whole does not read a taken-up
  namespace past the ceiling, on the same count, and names it in `namespaces_skipped`. Ops that search inside,
  such as `memory.ask` and `context.pack`, are not refused. The dashboard's header search
  and a Memories search with no agent filter read the whole namespace, so past the line
  the header search says to filter the Memories list by agent and the Memories list shows
  the refusal's message; an agent filter on the Memories list narrows its search.

### Measuring

This page states no latency or throughput numbers; they depend on the ClickHouse
deployment, network distance and namespace size. Measure your own, against an isolated
server:

| Command                                                     | Measures                                                                                               | Output              |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ | ------------------- |
| `make bench OP=memory.set C=10 D=30`                        | p50 / p95 / p99 and RPS of one op at concurrency C for D seconds (`scripts/ops/benchmark.py`)          | stdout, or `--json` |
| `python bench/search_latency.py --namespaces … --queries …` | `memory.search` p50 / p95 per namespace size band, with per-stage times from `retrieval_work.stage_ms` | `--out` CSV         |
| `make bench-quick`                                          | Retrieval quality on a 30-question sample (needs real providers)                                       | CSV under `/tmp`    |

`scripts/ops/benchmark.py` writes into a fresh `bench-…` namespace, so it runs in the
`bench` class; a `memory.search` run needs a namespace a `memory.set` run filled. See
[running benchmarks](../benchmarks/running.md).

### What to scale

| Signal                                                                                      | Scale                                                                                                                               |
| ------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| Web CPU high, request p99 rising, ClickHouse answering fast                                 | Web replicas or `LOOM_WEB_WORKERS`                                                                                                  |
| `loom.ch.pool.waiters` and `OVERLOADED` rising, ClickHouse fast                             | `LOOM_CH_POOL_MAXSIZE`, or more replicas                                                                                            |
| `BACKEND_TIMEOUT` and slow `system.query_log` entries                                       | ClickHouse compute, or smaller namespaces per read                                                                                  |
| `loom.embed.pending` rising                                                                 | Embedder throughput (provider quota)                                                                                                |
| `loom.worker.consecutive_failures` or pass durations growing                                | The workers container's CPU and memory                                                                                              |
| Merge pressure, memory errors under ingest                                                  | ClickHouse compute and memory, or lower write concurrency                                                                           |
| A cell's Postgres connections or storage near its budget (Postgres authority with a router) | Limit or close the cell as [the connection budget](../operations/postgres.md#when-a-cell-nears-its-budget) says, then attach a cell |

The metrics are described in [monitoring](../operations/monitoring.md).

### Known limits

- **One worker leader per deployment.** Worker passes are not spread across hosts.
- **Per-replica rate limits** are approximate: bucket fill is per host. The sign-in and
  sign-up attempt limits are counted across every process in `loom.auth_attempts`.
- **Check-then-insert across replicas** (a sign-up's name and email, a personal
  namespace, an OAuth code or refresh token, an idempotency key in flight) runs under a
  deployment-wide claim, a strict KeeperMap key in `loom._migration_lock` (a
  `loom.leases` row under the Postgres authority), with the check read sequentially. A
  second contender gets a 409; a claim store that cannot answer is a 503 (an idempotency
  key then runs as a plain miss).
- **Events-stream telemetry** (budget violations) is drained on `SIGTERM`; a `SIGKILL` or
  OOM loses at most one flush interval of it, never audit or memory rows.
- **Namespace size drives read latency**, because vector reads scan the namespace's rows
  with no vector index.
- **Single-node ClickHouse OSS** has no replication and no failover.
- **A ClickHouse-only deployment** has one ClickHouse service and no cells; the move to the
  Postgres authority, after which cells apply, needs `loom authority migrate --apply`,
  which this build does not have ([authority migration](authority-migration.md#status)).
- **Sign-in state in a ClickHouse-only deployment**, on a server or embedded, holds about
  2,000,000 sessions signed in, refreshed or ended within 30 days, in one KeeperMap. Past
  that, every request that needs a new key (a sign-in, a machine token request) answers 503
  until the sweep frees expired keys, while signed-in sessions keep refreshing ([sign-in
  state](../operations/sso.md#sign-in-state-in-clickhouse-keeper)).
- **The first cell takes every created org** (`org.create`, self-service sign-up) under the
  Postgres authority with a router when it signs in through an IdP, or every later cell
  does, so there it is limited with headroom, never closed. Otherwise created orgs go to
  the open password cells by room. No org moves between cells once placed
  ([connection budget](../operations/postgres.md#when-a-cell-nears-its-budget)).

## Knowledge restore

`knowledge.restore` ([restoring a deleted document](../features/knowledge.md#restoring-a-deleted-document))
must never bring back what an erasure reached. An erasure leaves its own marks: it stamps
every chunk of its scope, a deleted document's too, and supersedes a live row in place.
Restore also reads the erasure ledger for an erasure that may reach the document and had
not finished when the document was written: of its namespace, of a namespace list naming
it, or of the user who wrote the restored revision (of any user, for the live leftovers of
a cut-off restore, which no signature ties to a writer).

It reads the ledger before writing the row and again after: when the second read finds an
erasure, it takes back what it wrote, and it does the same when anything fails once it
starts writing. When an erasure may cover the document it deletes its own row, as the
erasure deletes every row it reaches, so no copy of the content is left. When a merge has
folded the delete's row into it, that leaves the source with no row: an erasure that
covers the document would leave none either, and one that only may cover it (an unreadable
list, or any user's erasure for a cut-off restore's leftovers) costs the document's
retired row, which is the fail-closed choice. Otherwise, and when the ledger cannot be
read, it writes the row back retired, keeping any mark an erasure put on it meanwhile:
deleting it could leave the source with no row, since a merge may fold the delete's row
into it at any moment. When no row of the source is left (an erasure took them all), it
writes nothing back.

Under the Postgres authority restore writes through the document heads ([storage
authority](storage-authority.md#knowledge-documents)). It refuses, retryably, while a
publication of the source may still land in ClickHouse (one owed, or one the delivery
worker took over and settled within the insert bound of its lease), since a delete's
retirement of the chunks could otherwise land after it brought them back. Its write-back
commits over the version it read, so a text write that took the source meanwhile refuses
it (409). One that commits and cannot publish is undone and answers 503. An undo that
deletes its row also takes back the restored head and its delivery, and waits out that
delivery's lease before it deletes the ClickHouse row.

Restore writes its own audit row, and waits for it, before its first write. The delete's
retirement rows are the only other record of when the document was deleted, and the
restore removes them, so the row holds that time and the version the restore writes: a
read at a record time between the two answers the document as deleted ([reading a
document at a past time](../features/knowledge.md#reading-a-document-at-a-past-time)).
A restore whose row cannot be written answers 503 and writes nothing. A process that
stops after the row and before the write leaves a row naming a version no document
carries: the document is still deleted and reads so at every time since its delete. A
restore that is taken back leaves its row too, and the interval it names is the one the
document was deleted for before the chunks came back.

A restore whose caller goes away (the client disconnects, the request is cancelled)
before it answers still runs to its end under the claim and takes itself back; its undo
finishes before the claim is given up.

What it cannot take back:

- A restore cut off before its undo leaves the chunks searchable under a retired row;
  calling it again finishes it. A delete that runs first retires those chunks stamped at
  the document's own delete, so a restore still finds them.
- An erasure that registers and completes between its two ledger reads, followed by a
  failure of the undo (or of the second read and the undo, or the process ending between
  them): the row stays live, and a later call answers `live`.
- An erasure the undo cannot read the ledger for leaves the row retired: the erasure's
  residue census, which counts every row, reports it only if it runs after the undo.
- The original sweep deletes an original no live row names once it is old enough, and
  checks only its age at the delete. A sweep pass that read the namespace while the
  document was deleted can delete the original after restore found it, so the restored
  row names an original that is gone (and answers `kept`); the download then fails. Any
  write that names an existing original again shares this window.

Concurrent writes: every write of a source holds its claim from its read of the source
to its last insert ([living documents](living-documents.md#concurrent-writes)), so none
lands during a restore or between a delete's read and its row. A text write of a build a
release behind takes no claim, during a rolling upgrade. Under the ClickHouse authority,
such a write that lands on
the same source during a restore can leave both versions' chunks searchable until the
next write of that source; one that started before the restore stores its row under a
lower version, so the restored row hides it: write it again. Under that authority a
delete's row hides a text write that started before the delete, and a write that finds
that newer row once its own row is in retires its own chunks: write it again. The delete
covers the other order: once its row is in, it reads the source's live chunks older than
its tombstone with sequential consistency, and retires any it finds as a delete of an
already deleted source does, under its claim and stamped at the delete. Those
are the chunks of a write that stored them after the delete's first retirement and read
the source before the delete's row. Chunks at the tombstone's own version stay: a write
that stamped the same version as the delete is not the delete's to retire, and its own
check leaves them too. When the delete's row is the one the source keeps, they are
searched until the source is deleted again. A write that stamped an older version and
whose chunks land after that second look reads
the source after the delete's row, so one of the two checks retires them. A restore of
the delete brings back the deleted revision's chunks and not that write's, which record
a later revision. A second look that fails (its read or the retirement) answers 503
with the delete's row in, and repeating the delete retires them. Under the
Postgres authority, whichever of the two commits second answers 409 and retires its own
chunks. When a restore takes itself back after a later write's row won, it leaves that
row as it is and retires only its own chunks. A delete of an already deleted source
retires its leftover chunks under the source's claim, reading the document again under
it with sequential consistency: one a write that takes no claim wrote again meanwhile is
live then and keeps its chunks. It retires and counts only the chunks up to the tombstone; a newer
write's chunks, still to commit, stay, and a delete that finds only those answers that
nothing was deleted.

## Knowledge move

`knowledge.move` ([moving documents](../features/knowledge.md#moving-documents)) writes each
document into the namespace it goes to, then deletes it where it was, so a cut-off move
leaves the document in both places and never in neither. Per document, it reads the place it
goes and answers `exists` for another live document there before it writes anything; under
the claims it reads both again. It then stores the original and the extraction artifact in
the new namespace, outside any claim (an original no row names yet is the sweep's, as any
upload whose row did not land). An original held as a ClickHouse row is copied inside
ClickHouse; one in the bucket, or one moved there meanwhile, is read and written again under
the new namespace's place there. An original an erasure took (`blob_erased_at` on the
document) is not copied, even when the bytes of its sha are still kept for another upload.

Then, under the source's claim in both namespaces, taken in sorted order and not waited for
(a held source answers `busy` at once), it refuses (`busy`) when either place changed since
it read them, when a publication of either place may still land, or while an ingest job of
either is open (its publish would write the document back where it was, or over the copy).
It copies the chunks of the document's revision, with their vectors, inside ClickHouse
(`INSERT … SELECT`, every version the row serves: a metadata edit leaves the chunks at their
own version), then the tables, then the row, and deletes the source over the version it
read. A copy left by an earlier move that stopped before its delete (the same text, title,
description, tags, metadata, author and ingest time where it goes) is not written again when
it serves as many live chunks as the source and the same tables: only the source is deleted.
One with fewer chunks, or with no tables where the source has some (a cancelled row insert
can land after its take-back, which leaves the row alone), is written over, as a deleted
document is, before the source is deleted. One with more is whole: a delete cut off between
retiring the source's chunks and writing its tombstone (it retires them first) leaves the
source row live with none, and only the delete is left; a copy is never written over one
that serves more chunks than the source: one that also lacks its tables answers `exists`.
Tables there that differ otherwise were changed on one side since (an approval, a
clarification), which cannot be told from a change on the other: that copy, like one whose
text or metadata was edited, is another document and answers `exists`.

A meeting's or chat's turn map ([discussion contract](discussion-contract.md)) is written
at the copy's own key after the copy's row, under both claims; a failure of that write
takes the copy back like any other part of it. An earlier move's whole copy left without
its map (the process stopped between the row and the map) gets the source revision's map
before the source's delete, read under sequential reads so a lagging replica cannot hide
a map already written; when that write fails the source stays live, and a retry writes
the map, then deletes the source. A take-back deletes the copy's map with its row.

Anything that does not land whole, or a write that took either place before the delete,
takes back what the move wrote where it goes, and that source answers `busy`. The take-back
runs to its end before the claims are given up, however often the request is cancelled
meanwhile (the cancel is raised once it is done). Its first statement retires the copy's
chunks under every embedding model at once; a take-back starts by its claims' cut-off, or
right after a delete begun before it that the Postgres authority refuses, whose commit
answers within `pg_commit_lock_timeout_ms` and `pg_statement_timeout_ms` (2 s and 5 s by
default). With the statement's own bound (15% of the TTL, 9 s), that retirement ends by
about 40 s, inside the claim's 60 s TTL. The rest can outlast it, but a later move that then
takes the claims reads the copy short: under the claims it checks again that an earlier
move's copy is whole, answers `busy` when it is not, and on a later call writes the copy
again; the other sources of the call still move. After the retirement the take-back drops
its commit (under the Postgres authority), deletes its row, then its chunks and its tables:
a take-back that stops partway leaves no chunk serving without a row, and a cancelled
`INSERT … SELECT` that lands after the chunks' delete is retired too. The work under the
claims is cut off at 40% of the claim's 60 s TTL (24 s); a document whose copy runs past
that is taken back and answers `busy`. The delete runs to its end however the request or the
claims end meanwhile, and the document is counted as moved the moment its tombstone is in,
so a cut-off or a cancel while the tombstone is in flight still answers moved and audits it,
and a tombstone the Postgres authority refuses then still takes the copy back. A failure of
the delete itself (a lost answer, which fails the call) may follow the tombstone, so the
copy stays: the document is in both places, or only where it goes, and a retry finds the
copy and only deletes the source, or answers `not_found`. Once the tombstone is in, the move
is made: the source's tables are deleted after the claims are given up, as a delete of a
live document takes none, so no cut-off reaches it; a failure there is logged, and a later
delete of the source settles them. A document counts as moved the moment its tombstone is
in, under the claims: its audit row and its table cleanup follow whatever ends the call
after that (a cancel as the claims are given up, or during the cleanup). A failure that is
not one source's (a store that does not answer) is raised once every source of the call has
answered, after the audit row of those that moved.

The erasure ledger is read for each document twice, as `knowledge.restore` reads it
(`unfinished_reaching` for the document's namespace and writer, filtered with `may_cover`):
before its original is stored, for an erasure that may reach it where it is (unfinished when
its text was written there: its first chunk's `created_at`, which a move stamps with when it
copied the chunks, while the row keeps its ingest time) or the place it goes (unfinished
when the move started), and again under the claims, just before its delete, for one
registered since: one may have passed the copy, this move's or an earlier move's. That one
takes back a copy this move wrote, leaves an earlier move's copy to the erasure, and answers
`erased` without deleting the source, so an `erased` document always stays where it was.
Under the Postgres authority a delete over a document an erasure removed meanwhile answers
`erased` too. The first read comes just before the original is stored in the new place, so
an erasure whose originals step could miss it must register in the moment between that read
and the store; the re-read before the delete then answers `erased`, and that original, named
by no row, is the sweep's after `document_blob_min_age_seconds`, as any original whose row
did not land. The move deletes no original itself: one is keyed by its bytes, and a
concurrent write of the same bytes whose row has not landed yet may need it.

Concurrent writes: a text write takes no claim. Under the Postgres authority the copy's row
and the delete each commit over the version read, so a write that took the source or the
place first refuses them (409), and the copy is taken back. Under the ClickHouse authority
the move reads the target's head under the claims before it copies and again after its row:
a write with a later version wins and the copy is taken back, while one that landed between
that first read and the row (the whole chunk and table copy), with an earlier version, is
replaced, as with two text writes of one source.

## Invariants

- A successful write has committed its primary rows; a failure of either fails the request.
- A retried INSERT carries its deduplication token, or is not retried.
- `OVERLOADED` and `AUTH_UNAVAILABLE` carry a retry hint; `SCHEMA_PENDING` waits on an
  operator.
- A worker pass is idempotent: running it twice converges.
- Access checks and erasure fail closed; availability controls and telemetry fail open,
  counted.
- No request waits unboundedly on the pool, a provider or a queue. Every statement waits at
  most `LOOM_CH_POOL_WAIT_MS` for a slot and runs at most its class deadline.
- A traffic class changes scheduling and buckets, never the rows returned.
- Every migration is additive, so the previous build runs against the current schema.

## Source entry points

| What                     | Where                                                                                                                                                                                                                                       |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Client retries and gates | `server/core/ch.py` (`_with_retry`, `_acquire_slot`, `_bounded`, `statement_timeout`), `server/core/ch_schema_guard.py`                                                                                                                     |
| Error codes              | `server/core/errors.py`                                                                                                                                                                                                                     |
| Idempotency              | `server/core/idempotency.py`                                                                                                                                                                                                                |
| Supervisor and lease     | `server/workers/supervisor.py`, `server/workers/leader.py`, `server/workers/registry.py` (`default_max_pass_seconds`)                                                                                                                       |
| Repair workers           | `server/memory/workers/projection_repair.py`, `orphan_vector_reconcile.py`, `embedding.py`, `entity_extractor.py`; `server/erasure/workers/recovery.py`; `server/tasks/workers/lease_sweep.py`; `server/insights/workers/audit_verifier.py` |
| Revocation snapshot      | `server/auth/revocation.py` (`load_at_boot`)                                                                                                                                                                                                |
| Query-embed bound        | `server/embedding/bound.py`                                                                                                                                                                                                                 |
| After-write projections  | `server/memory/app/after_write.py`, `server/memory/app/projection_failures.py`                                                                                                                                                              |
| Telemetry queues         | `server/observability/events.py`, `server/observability/events_stream.py`, `server/workers/status_store.py`                                                                                                                                 |
| Traffic classes          | `server/observability/traffic_class.py`, `server/identity/app/traffic_class_registry.py`                                                                                                                                                    |
| Rate limiter             | `server/core/ratelimit.py` (`DEFAULT_LIMITS`, `op_class_for`), `server/core/ratelimit_shared.py`, `server/auth/attempts.py`                                                                                                                 |
| Schema status            | `server/core/schema/status.py`                                                                                                                                                                                                              |
| Blue/green               | `redeploy.sh`, `dev/docker-compose.colour.yml`                                                                                                                                                                                              |
| Load bench               | `scripts/ops/benchmark.py`, `bench/search_latency.py`                                                                                                                                                                                       |

## Related

- [Troubleshooting](../operations/troubleshooting.md): symptom-first runbooks.
- [Monitoring](../operations/monitoring.md): the metrics named here.
- [Security](security.md): the fail-closed access checks.
- [ClickHouse](clickhouse.md): tables, vector columns, query attribution.
