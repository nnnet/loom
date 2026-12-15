# ClickHouse

Durable Loom state lives in ClickHouse, except document bytes in an optional
S3-compatible bucket and, under the Postgres memory authority, the Postgres tables: live
memory, knowledge state and the records beside them. The bucket is used with
`LOOM_DOCUMENT_OBJECT_STORE=s3`. ClickHouse holds projections of the live memory and
knowledge state Postgres holds; [storage authority](storage-authority.md#the-tables)
lists every Postgres table. Loom's ClickHouse databases are `loom` and `loom_telemetry`.
The canonical ClickHouse schema is [`schemas/schema.sql`](../../schemas/schema.sql),
dumped from a server with every migration applied; the Postgres schema is the journal in
`schemas/pg_migrations/`. The generated [schema reference](../reference/schema.md) lists
every ClickHouse table with its engine, keys, TTL and indexes. This page covers the
table families, how Loom uses engines, indexes and views, and how migrations run.

## Goals and non-goals

| Goals                                                                                     | Non-goals                                                                                   |
| ----------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| One engine for every plane (ClickHouse authority), so a read never joins across stores.   | Cross-table transactions. A primary row lands first; derived rows follow.                   |
| Every row names its tenant, writer (`actor`) and content (`content_sha256`).              | Transaction-time history on every table. The version mirror covers `loom.memory`.           |
| Mutable state as append-only versions: a write is an INSERT, a read is deterministic.     | In-place updates on the request path. Updates are new versions or batched background folds. |
| Nothing that holds memory content expires unless its writer or the operator asked for it. | Default retention on facts, documents, conversations or the graph.                          |
| Every table classified for erasure.                                                       | A compliance guarantee.                                                                     |

## Table families

"Written by" names the code or [worker](../reference/workers.md) that inserts rows.
Retention is in [Partitioning and TTL](#partitioning-and-ttl).

| Family                       | Main tables                                                                                                                                                                                                                                                                                                     | Written by                                                                                                                                     |
| ---------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| Memory facts                 | `memory`, `memory_versions`, `shared`, `shared_versions`, `working_memory`                                                                                                                                                                                                                                      | `memory.set`, `memory.bulk_set`, lifecycle ops, `working_memory.*`; `memory_versions_mv` fills the history                                     |
| Memory embeddings            | `memory_embeddings`, `memory_reinforcement`, `memory_term_freq`, `memory_doc_stats`, `memory_spelling_freq`                                                                                                                                                                                                     | The same write paths (`build_embedding_row`); `embedding_worker` fills stubs; `usage_fold`; refreshable views for BM25 and the spelling counts |
| Evidence and chunks          | `memory_evidence`, `memory_chunks`, `memory_chunk_sources`, `memory_belief_sources`, `session_summaries`, `derived_facts`                                                                                                                                                                                       | `set_from_messages` projections, consolidation                                                                                                 |
| Records and taxonomy         | `memory_records`, `memory_record_versions`, `memory_record_fields`, `memory_record_conflicts`, `memory_schemas`, `memory_schema_fields`, `categories`, `memory_categories`                                                                                                                                      | `memory.record.*`, `namespace.*`, category assignment                                                                                          |
| Write-path state             | `memory_extraction_queue`, `memory_projection_failures`, `memory_drops`, `blacklist`, `blacklist_version`, `conflict_allowlist`, `learnings_queue`, `consolidation_runs`, `memory_ask_precedents`                                                                                                               | Deferred extraction, fail-open projections, `blacklist.*`, `conflicts.resolve`, `memory.consolidate`, `memory.ask`                             |
| Knowledge                    | `documents`, `document_blobs` (uploaded originals), `chunks`, `chunk_supersessions`, `chunk_term_freq`, `chunk_terms` (the postings), `chunk_vectors` (the index table)                                                                                                                                         | `knowledge.add`; `chunk_term_freq_mv`, `chunk_context_term_freq_mv`, `chunk_terms_mv`                                                          |
| Conversations                | `conversations`, `conversation_threads`, `conversation_embeddings`                                                                                                                                                                                                                                              | `conversation.*`; `conversation_titler`                                                                                                        |
| Entity graph                 | `entity_edges`, `entity_degree`, `entity_triples`, `entity_edge_memories`, `entity_edge_rows`, `entity_triple_memories`, `entity_triple_rows`, `entity_type_rows`, `entity_vectors`, `entity_summaries`, `entity_canonical_map`, `entity_name_keys`, `entity_decisions`, `entity_communities`, `operator_edges` | The `memory.set` after-write projection, `entity_extractor`, `entity_communities`; `entity_degree_mv`                                          |
| Code index                   | `code_files`, `code_chunks`, `code_symbols`, `code_edges`, `code_pr_history` and the other `code_*` tables                                                                                                                                                                                                      | `code_ingest`, the `code_scip_*` workers, `code_pr_history`, `code_embed_recovery`, `code_summary`, `code_graph_stats`                         |
| Tracker                      | `qa_sources`, `qa_item_embeddings`, `qa_link_candidates`, `qa_test_daily`, `qa_rollup_days`, `qa_fail_hours`                                                                                                                                                                                                    | `tracker.source.add`, `tracker_embed`, `tracker_links`, `tracker_test_daily`                                                                   |
| Runs, tasks, briefs          | `agent_runs`, `run_state`, `agent_turn_usage`, `session_outcomes_by_user`, `procedure_runs`, `tasks`, `task_events`, `task_leases`, `agent_run_claims`, `task_inboxes`, `session_briefs`, `context_blobs` and neighbours                                                                                        | `run.*`, `task.*` / `inbox.*`, `session.brief_*`, `context.offload`, `reflection_distill`                                                      |
| Namespaces, auth, governance | `namespaces`, `namespace_grants`, `namespace_policies`, `namespace_types`, `namespace_snapshots`, `namespace_calibration_*`, `service_accounts`, `user_state`, `revoked_tokens`, `signing_keys`, `auth_attempts`, `runtime_overrides`, `oauth_state`, `idempotency`, `policy_decisions` and neighbours          | `namespace.*`, `grants.*`, sign-up and claim flows, `recalibration`, the idempotency cache                                                     |
| Telemetry, audit, cost       | `events`, `agent_events`, `agent_cost_rollup_daily`, `audit_log`, `audit_checkpoints`, `search_trace_log`, `memory_exposures`, `read_receipts`, `memory_usage_events`, `memory_usage_totals`, `memory_served_daily`, `code_search_trace`, `worker_status` and neighbours                                        | The events stream, the op ledger, `observability/audit.py`, `audit_verifier`, the supervisor                                                   |
| Service levels               | `loom_telemetry.sli_minute` (its own database: telemetry Loom derives from its tables lives outside `loom`)                                                                                                                                                                                                     | `sli_minute_refresh`, once a minute over the `agent_events` request rows with an SLO class                                                     |
| Erasure                      | `erasure_requests`, `erasure_reversals`                                                                                                                                                                                                                                                                         | `erasure.request`, `erasure_recovery`, `memory.restore`                                                                                        |
| Provider caches              | `embedding_cache`, `llm_response_cache`                                                                                                                                                                                                                                                                         | The embedder and LLM client wrappers                                                                                                           |

**Why the SLI rollup has its own database.** `loom` holds what Loom serves; derived
operational telemetry stays outside it, so a dashboard or alert user gets `SELECT ON
loom_telemetry.*` without any grant on the database that holds memory, and the rollup can
be paused (`SYSTEM STOP VIEW` / `SYSTEM START VIEW` on its refresh), truncated and
refolded, or given its own retention without touching `loom`. A refold is `SYSTEM STOP
VIEW loom_telemetry.sli_minute_refresh`, `TRUNCATE TABLE loom_telemetry.sli_minute` (its
sentinel goes with it), then `SYSTEM START VIEW`; stopping first matters, since a refresh
that commits after the truncate writes a new sentinel and the refold never starts. It
reads the last 31 days of the ledger only, an hour per refresh, so it takes about 12 hours
and `loom.sli.rollup_lag_s` shows how far it is; a deployment that wants the longer
history backs `loom_telemetry` up too. Do not drop the view: migration 045 is journaled as
applied, so nothing recreates it. The cost is one more database: the setup SQL grants the
migrating user `CURRENT GRANTS ON loom_telemetry.*`, and preflight names that grant when
it is missing.

**State outside ClickHouse.** Under the Postgres memory authority, Postgres holds the
tables [storage authority](storage-authority.md#the-tables) lists. Uploaded document
originals are rows of `document_blobs`, addressed per namespace by SHA-256
(`server/knowledge/store/blobs.py`); with `LOOM_DOCUMENT_OBJECT_STORE=s3` each row is
the catalog entry of an object in an S3-compatible bucket, which holds the bytes
([knowledge](../features/knowledge.md#where-originals-are-stored)). The token signing
keys (`signing_keys`), admin runtime overrides of rate limits, latency budgets and live
settings (`runtime_overrides`), sign-in attempt counts (`auth_attempts`), graph-walk
marks (`graph_projections`: the projections in flight and each namespace's last graph
write, kept in Postgres instead under the Postgres authority), the write keys
(`namespace_write_keys`: when a namespace's identity decisions last changed, and on
ClickHouse alone its last write) and the supervisor lease are in ClickHouse too, so a new
Loom pointed at this ClickHouse (and its Postgres, under the Postgres memory authority),
and the document bucket while rows name objects in it, gets every feature back. On the
filesystem: the code plane's git mirrors under `var/code_repos`, a cache of the remotes
ClickHouse records that a host without them re-clones. The root secret
`LOOM_JWT_SECRET`, which seals the signing keys and stored credentials, is in the env.
Process caches and file locks are listed in
[system overview](system-overview.md#deployment-topology).

## Conventions every table follows

- **Identity prefix.** Tenant rows lead the sort key with the identity tuple, and every
  read filters on it, so the primary index prunes other tenants' granules first. A
  per-namespace erasure, snapshot or retention override is one key range, not a scan.

  | Column       | Meaning                               | Default |
  | ------------ | ------------------------------------- | ------- |
  | `org`        | Tenant boundary; required             | —       |
  | `namespace`  | Unit of sharing and grants; required  | —       |
  | `agent`      | Writer agent; required on memory rows | —       |
  | `user_id`    | End user the row is about             | `'-'`   |
  | `session_id` | Session the row came from             | `'-'`   |

  `'-'` means "not applicable" and is stored; `'*'` is a read-time wildcard, never
  stored. Tables that are not per agent (code index, tasks, namespace config) key on
  `(org, namespace, …)` or `(org, inbox, …)`. Memory tables add `run_id`. The server
  stamps `actor` and `source_class` on memory writes
  ([system overview](system-overview.md#the-identity-tuple)).

- **`LowCardinality(String)`** for `org`, `namespace`, `agent`, model names, statuses and
  event kinds.
- **Append, then collapse.** Mutable state is a `ReplacingMergeTree`; writers insert a new
  row with a higher version and reads use `FINAL`. Mutations stay off the request path.
- **Waited inserts.** A write that a later read depends on is sent with
  `wait_for_async_insert = 1`, so it is written when the insert returns: committed
  (`async_insert = 0`, the client's session default) or batched
  ([batched inserts](#batched-inserts)). Fire-and-forget telemetry and an op's audit row are
  sent with `async_insert = 1, wait_for_async_insert = 0`.
- **Times are UTC.** `DateTime` columns carry no zone of their own, so the server
  client and the migration runner pin `session_timezone = 'UTC'` and bind aware params
  in UTC: a server whose `<timezone>` is something else reads and writes the same
  instants.
- **Retries never duplicate.** Every insert carries an `insert_deduplication_token` from
  the batch and a per-batch nonce (`insert_dedup_token`), so a retry after a dropped socket
  lands the batch once. An async insert is deduplicated by that token only, never by
  content, so two identical rows in one flush window both land. The token takes the
  deduplication switch of the mode its statement is sent in (`dedup_settings`): an insert
  given batched settings under a lease, or into a table whose writes carry unknown
  columns, is sent synchronously and deduplicated as a synchronous one. A caller that
  passes its own token names the row's identity instead, so two writers of one row land it
  once: `conversation.save_message` writes a new transcript row this way.

### Batched inserts

A committed insert makes one part, so a table written on every request makes parts at
the request rate, and merges fall behind ("too many parts"). The rows written on every
request or by every process on a short interval are batched inserts, sent with
`async_insert = 1, wait_for_async_insert = 1` (`server/core/ch_writes.py`). They fall in
two groups:

- **Switched by `ch_batched_inserts`** (`batched_insert_settings`): `audit_log` (but for an
  op's audit row, below), the `conversations` turns of `conversation.append` and
  `conversation.compact`'s summary turn, the turn `conversation.save_message` rewrites when
  deduplication dropped its first write, the `conversation_embeddings` rows
  (`conversation.append`, `conversation.save_message`, `conversation.compact`; under the
  width rule below), the `agent_events` flush, `memory_webhook_outbox`, `memory_evidence`,
  `memory_belief_sources`, `policy_decisions`, `operator_edges` and `session_briefs` (with
  the `session_brief_revisions` rows its view writes). `memory_webhook_attempts` stays
  committed: one worker writes it twice a pass, one insert after the other, so batching
  would save no parts.
- **Waited async inserts either way** (`async_insert_settings`): `auth_attempts`, the policy
  witness's `agent_events` and `memory_exposures` rows, `memory_projection_failures`, the
  graph Undo markers, the `namespace_write_marks` flush, the usage-event flush, the
  carry-acknowledgement publish and withdraw, every waited entity-graph insert
  (`memory.set`, `memory.bulk_set`; `graph_insert_settings` with `wait=True`) and the
  `entity_edge_rows` and `entity_triple_rows` row links those writes send before their edges
  and triples, `memory.bulk_set`'s `entity_type_rows`, a follow plan's successor inserts
  (`entity_triple_memories`, `entity_triple_rows`, `entity_triples`), the
  `memory_served_daily` rows of an agent read, and the read batch's sender, which sends the
  `read_receipts` and `memory_exposures` rows of each half second per process in one insert
  a table and so holds one connection whatever the read rate
  ([read receipts](read-receipts.md#cost)).

ClickHouse collects the concurrent inserts into one table in one part per partition and
answers each once those parts are written. On return the row is as durable and as visible as
a committed insert's, and a caller's next insert lands in a later part, so the order of one
caller's writes holds. The buffer is ClickHouse's, so a Loom process that stops loses
nothing it acknowledged. A flush that fails as a whole fails every insert waiting on it; a
retry of any of them lands once, under its own token. Each insert waits between
`ch_batched_insert_wait_min_ms` (writes are sparse) and `ch_batched_insert_wait_max_ms`
(under load) for others to join it, and holds its pooled connection for the wait. The insert
sends `async_insert_use_adaptive_busy_timeout = 1` so these bounds hold whatever the server
profile sets; with it off, every flush waits the full maximum. Under steady load a table
gets about 1000 / `ch_batched_insert_wait_max_ms` parts a second per ClickHouse node, insert
shape (ClickHouse keeps one buffer per column list and settings) and partition written: more
when a buffer fills before the wait ends, at most one per insert when writes are sparse:
inserts further apart than `ch_batched_insert_wait_min_ms` make one part each. The insert
also sends `async_insert_max_query_number = 10000`, so at high rates the window, not
ClickHouse's default of 450 statements, decides the flush.

Two windows: the usage-event flusher and shutdown drain, the write-mark flush, the
`memory_served_daily` rows and the read batch's sender wait up to
`ch_batched_insert_background_wait_max_ms` (200 ms, ClickHouse's own default), so they
collect more rows per part. Every other batched or waited async insert waits at most
`ch_batched_insert_wait_max_ms` (50 ms), the `agent_events` timer flush included
(`flush_now` waits for a flush in flight), and so does a usage-event flush a request makes
because the buffer is full. The two windows are two insert shapes, so they fill separate
buffers.

ClickHouse's own target is about one insert, one part, a second per table, with 1,000 rows
or more per insert. These windows stay well short of it; they cut the part rate from one per
insert to the rate above. Batching trades latency for parts: each waited insert adds up to
its window, and holds its pooled connection meanwhile. A sustained R_request request-path
and R_background background batched inserts a second therefore hold at least R_request ×
`ch_batched_insert_wait_max_ms` / 1000 + R_background ×
`ch_batched_insert_background_wait_max_ms` / 1000 connections: 100 `conversation.append` a
second, two batched inserts each, hold at least 100 × 2 × 50 / 1000 = 10. That is a lower
bound: a waiting insert holds its connection for the window and then the flush and part
write, which queue up and grow under load. A `memory.set` waits on its audit row, the outbox
row in a webhook namespace and `carry_acks` on a carried write. A revision that names two or
more entities also waits on its entity-graph projection, whose two legs run side by side:
the `entity_edge_rows` links when the write's result names its row, then the `entity_edges`
and `entity_edge_memories` inserts; and the `entity_triple_rows` links, then the
`entity_triples` and `entity_triple_memories` inserts. A first write projects after its
answer. `memory.set_from_messages` waits on about ten. The entity-graph inserts are waited
async inserts, so `ch_batched_inserts = false` leaves them holding connections: a process
taking mostly memory or bulk writes sizes its pool for them either way, or lowers
`ch_batched_insert_wait_max_ms`. One process taking 200 writes a second, two batched inserts
each (`bench/write_rate.py --target client`), refused 3,367 of 12,000 writes with 503
`OVERLOADED` at `ch_pool_maxsize = 20`, the formula's bound, and none at 40 or 64; that is
one run on one host, so read it as an order of magnitude. Size `ch_pool_maxsize` at three
times the bound or more, plus the process's other statements: the default 64 holds three
times the bound for about 300 request-path batched inserts a second, with about 20
connections left for other statements. A process above that rate either raises
`ch_pool_maxsize` or sets `ch_batched_inserts = false`; lowering
`ch_batched_insert_wait_max_ms` also frees connections
([troubleshooting](../operations/troubleshooting.md)).

`ch_batched_inserts` (live, on by default) switches batching off for the first group
above: off, those inserts are committed, one part each. The second group waits on the
same bounds either way, and fire-and-forget inserts are unchanged. Turn it off
(`LOOM_CH_BATCHED_INSERTS=false`) on a process whose write rate exhausts the pool as
above and whose pool cannot grow, or on a deployment with little traffic where latency
matters more than parts: with writes too sparse to share a part, each insert still waits
`ch_batched_insert_wait_min_ms`.

An op's audit row, which the transport writes after the handler (`audit.emit_unawaited`),
takes a waited insert's window but is sent with `wait_for_async_insert = 0`
(`unawaited_insert_settings`), whatever `ch_batched_inserts` says. ClickHouse answers once
the row is in its queue, so the call holds its connection for the send alone and does not
wait for the flush, and the row lands when a waited one would. A flush that fails loses the
row with no error to the call; ClickHouse records it in `system.asynchronous_insert_log`.
chDB has no queue, so Loom Lite writes the row in a task after the answer
([Loom Lite](loom-lite.md)).

The `memory_exposures` row a read writes after its answer joins the read batch
(`server/memory/app/read_batch.py`): the process's sender sends the rows of each half second
in one insert, so no read waits for its row or holds a connection for it. A row lands about
half a second after its answer, later when the process stalls or the store is slow, so
nothing orders it before an erasure the caller asks for next: a row that lands between the
erasure's delete and its residue census fails the erasure, which completes when run again,
and one that lands after the census stays until the next erasure of its scope or the table's
TTL. The hourly roll-up that `memory.exposure_summary` reads
(`memory_exposure_breadth_hourly_refresh`) takes only rows at least ten seconds old, so a
row that lands within ten seconds of its read reaches it. A read that a `breadth_within`
rule counts writes its row before its answer instead (the policy witness above).

ClickHouse keys the async buffer by table, statement shape, settings and user, so one
flush can hold rows from several orgs, and one row that fails (a vector of the wrong
width, code 190) fails the flush for every caller in it. An embedding row is batched only
when its coded width equals `embedding_dim`, and a `conversation_embeddings` row whose
shared flush failed with code 190 is sent again, committed; the other batched tables
carry no coded vector.

These tables stay committed:

- **Version rows** of `memory`, `memory_embeddings`, `shared`, `session_summaries` and
  `entity_summaries`: their fenced `INSERT … SELECT FROM input()` ([rolling
  upgrades](rolling-upgrades.md)) cannot be buffered. Under the Postgres authority the
  `memory` and `memory_embeddings` rows of committed writes are batched by Loom instead:
  each process sends every commit queued since its last flush in one committed insert per
  table, at most 1000 / `pg_publish_interval_ms` a second, a part for each partition its
  rows span ([publication](storage-authority.md#publication)).
- **`entity_canonical_map`, `user_state`, `namespace_visits`** (partitioned by `org`) and
  **`working_memory`** (by `org` and `namespace`): a shared flush still makes a part per
  partition, and one that spans more than `max_partitions_per_insert_block` partitions would
  fail every insert waiting on it.
- **`memory_ask_precedents`**: a precedent's answer quotes memory content, and it is written
  after the request returns, where no erasure waits for it. A batch wait would widen the
  window in which a precedent lands after an erasure removed its sources.
- **Rows with a `Quantized`-coded vector** (`entity_vectors`, `memory_chunks`): the codec
  refuses a vector of another width when the part is written (code 190), so one
  mis-sized row would fail every other insert in its flush.
- **A `conversation_embeddings` row that could be mis-sized**
  (`embedding_insert_settings`): the row is batched when the column is plain, or when it
  is coded at the served model's `embedding_dim` and the vector has that width (an empty
  vector is padded to it). Without a reading of the column, or while the width the
  column was coded at differs from `embedding_dim` (a model change before its rebuild,
  or a rebuild this process has not read yet), the row is committed. A batched row
  whose flush another process's stale-width row failed is sent again, committed.
- **A write whose token names the row's identity** (`conversation.save_message`): a
  replicated table keeps the tokens of committed and of buffered inserts apart, so every
  writer of one identity sends it the same way.

## Engines and why

| Engine                                             | Used for                                                                                                                                                                                                                                                                          | Why                                                                                   |
| -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| `ReplacingMergeTree(version)`                      | Mutable rows: `memory`, `memory_embeddings`, `shared`, `working_memory`, the `code_*` index, tasks, config                                                                                                                                                                        | An update is an INSERT of a whole row; `FINAL` keeps the newest per key. No locks.    |
| `ReplacingMergeTree(created_at)` or `(updated_at)` | Rows written once per key: `memory_evidence`, `memory_chunks`, caches, `idempotency`, `namespaces`                                                                                                                                                                                | The same collapse, versioned by the row's own timestamp.                              |
| `ReplacingMergeTree` with no version               | `memory_versions`, `code_symbol_ids`, `code_symbol_names`                                                                                                                                                                                                                         | `version` or the full identity is in the sort key, so only exact re-inserts collapse. |
| `MergeTree`                                        | Append-only logs: `events`, `agent_events`, `audit_log`, `conversations`, `task_events`, `entity_edges`, traces                                                                                                                                                                   | Rows are facts about a moment.                                                        |
| `SummingMergeTree`                                 | Counters: `entity_degree`, `memory_usage_totals`, `memory_served_daily`, `code_unit_signal`                                                                                                                                                                                       | A counter is an INSERT of a delta, never a read-modify-write.                         |
| `AggregatingMergeTree`                             | Non-additive rollups: `memory_term_freq`, `memory_spelling_freq`, `chunk_term_freq`, `code_term_freq`, `session_term_freq`, `agent_cost_rollup_daily`, `memory_exposure_breadth_hourly`, `query_nodes`, `namespace_write_marks`, `subject_last_seen`, `loom_telemetry.sli_minute` | Partial aggregate states (a distinct count cannot be summed), finished with `-Merge`. |
| `KeeperMap`                                        | `task_leases`, `agent_run_claims`, `oauth_signin_state` and the migration lock `loom._migration_lock` (also the `workers_supervisor` lease, and, outside the Postgres authority, the claims and the compiler-tier `scip_entry:*` keys)                                            | Linearizable compare-and-swap across processes.                                       |

**One `keeper_map_path_prefix` per deployment.** The KeeperMap paths are fixed in the
migrations (`/loom/migration_lock`, `/loom/instances`, `/loom/task_leases`,
`/loom/agent_run_claims`, `/loom/graph_projections`, `/loom/namespace_write_keys`), and
ClickHouse puts them under the server's `keeper_map_path_prefix`. Two deployments whose
ClickHouse servers share a Keeper and a prefix share these keys: one workers lease, one
migration lock and every claim between them. Give each deployment its own prefix.

**Why `ReplacingMergeTree` for mutable state.** `ALTER … UPDATE` rewrites whole parts
asynchronously with no read-your-write guarantee. Lightweight `UPDATE` writes patch parts
that every later read must apply, and switches off the quantized-codes read
([vector storage](#vector-storage)). A version row is one INSERT, visible to the next
`FINAL` read, with its history in the mirror. The price is the write rule below and the
`FINAL` cost, which the identity prefix keeps to one tenant's granules.

On the memory tables `version` is a wall-clock nanosecond stamp
(`server/memory/store/rows.py`, `next_version`), so two replicas' versions compare, at the cost
of bounded clock skew. Configuration tables version on `updated_at`, `created_at` or
`version`.

## The FINAL write rule

An update, tombstone, restore, touch, lock or promotion is an INSERT of a complete row
with a higher `version`. **A version row must carry every persisted column.** ClickHouse
fills an omitted column with its DDL default, and under `FINAL` that default replaces the
real value for every reader. Use the builders in `server/memory/store/rows.py`:

| Builder                                                 | Table                                   | Behaviour                                                                                                                          |
| ------------------------------------------------------- | --------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `build_memory_version_row(existing, **changes)`         | `memory`                                | Copies every column in `MEMORY_PERSISTED_COLS`, applies the changes, keeps the stored `value` bytes.                               |
| `build_revision_row(existing, new)`                     | `memory`                                | A new value over the live row: carries usage, lineage, identity, lock and expiry; resets `REVISION_RESETS`; keeps the attestation. |
| `build_first_version_row(new, now=…)`                   | `memory`                                | Completes a first write with the DDL defaults (`FIRST_VERSION_DEFAULTS`), so every first version passes the insert funnel's check. |
| `insert_memory_versions(rows)` (`inserts.py`)           | `memory`                                | The only `loom.memory` insert: refuses a row missing a persisted column or naming an unknown one, then inserts committed.          |
| `build_embedding_row(**columns)`                        | `memory_embeddings`                     | Full row from `EMBEDDING_PERSISTED_COLS` defaults; an unknown column raises; fills `content_excerpt_lemma` and a fresh `version`.  |
| `build_session_summary_row`, `build_entity_summary_row` | `session_summaries`, `entity_summaries` | The same pattern.                                                                                                                  |

A new column goes into the builder's column set and every projection that feeds it, in
the same change. `MATERIALIZED` columns (`content_excerpt_lc`, `content_excerpt_stem`,
`value_preview`, `value_len`) must not appear in an insert. Other versioned tables
(`namespaces`, `code_summaries`) read the full row before re-inserting it.

A document's source link and source date are stored once, in `metadata` on
`loom.documents` and `doc_metadata` on `loom.chunks`, and three `MATERIALIZED` columns
read them there:

| Column                       | Reads                                                                                                                          |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `loom.documents.source_link` | the `source_link` key of `metadata`; `''` for none                                                                             |
| `loom.documents.dated_at`    | the `source_modified_at` key of `metadata` as a UTC time from 1970-01-01 up to 2100-01-01; any other value reads `ingested_at` |
| `loom.chunks.dated_at`       | the same over `doc_metadata` and the chunk's `ingested_at`                                                                     |

`dated_at` holds a document's date: its source date when it has one, else its write
time. A value in the metadata that is no time, or one outside the range, never fails an
insert. No sort key, partition key, TTL or skip index names the columns. A part written
before the columns existed computes them on read until a merge writes them
([rolling upgrades](rolling-upgrades.md#the-rules), the rule on a document's source
link and source date).

Two query rules keep `FINAL` correct:

- Filter identity columns in `PREWHERE` or before `FINAL`; keep row-state predicates
  (`tombstoned_at`, `status`, expiry, validity) in `WHERE` after `FINAL`. A state
  predicate before the collapse drops the tombstone and brings back the version under it.
- Never alias an expression with the name of a column it filters on
  (`SELECT toString(memory_id) AS memory_id … WHERE memory_id IN …`). The `WHERE` resolves
  to the alias and silently matches nothing. `tests/unit/test_sql_alias_shadow.py` fails
  the build on this pattern.

A read of several memory keys (`memory.bulk_get` and every caller of
`get_many_by_keys`) locates the heads under `FINAL` and fetches them by
`(memory_id, version)` without it, which is two statements and not one snapshot. A key
rewritten while the read runs is returned at the version the read last located: a
located version the fetch does not return is located again, at most three times
(`server/memory/store/relocate.py`). With `LOOM_CH_READ_YOUR_WRITES` on (the default)
that locate reads with sequential consistency ([read-your-writes](#read-your-writes)),
so a replica that trails does not name an older head, or none, for a live key. A key
deleted meanwhile is left out, and a key rewritten before every fetch answers 503
`BACKEND_UNAVAILABLE`.

Four page reads locate and fetch the same way and do not locate again: `memory.list` by
recency, `conflicts.list`, `memory.related` and the newest rows of `memory.inspect`. The
fetch names the located version, so a key written again while the read runs is served at
the version the read located. A located version the fetch does not return is left out of
the answer: it was merged away under a newer version of its key, or erased, between the
two statements, or, for `conflicts.list` and `memory.related`, which do not read with
sequential consistency, and for `memory.inspect`, which does only when the Postgres
authority's barrier sends it to sequential reads (a delivery owed, a write within the
window, or a Postgres that does not answer; [storage authority](storage-authority.md)),
the fetch ran on a replica that does not hold it yet
([read-your-writes](#read-your-writes)). The next read lists a key that is still live
at its head. What a caller pages by comes from the located rows: `rows_read` and
`truncated` of `memory.list` and `next_before_version` of `conflicts.list` count a row
that was left out, so a page can hold fewer rows than its limit and the next page starts
where the located one ended. `conflicts.list` and `memory.inspect` do not fetch a high
row's value and list every high row they located; `memory.list` fetches a high row's
preview with the page's and leaves the row out like any other.

## Content hashes

`content_sha256` on `loom.memory` is the SHA-256 of the value's canonical JSON. It is used
for:

- **Optimistic concurrency.** `memory.set` and `memory.update_by_id` accept
  `if_match_sha256`; a mismatch answers 409 `PRECONDITION_FAILED`. The hash rides
  `memory.get`, `memory.get_by_id` and `memory.set` responses.
- **Attestation binding.** `verified_sha256` records the bytes someone attested. A
  revision keeps `verified_by` and `verified_at`, but the hashes no longer match, so
  readers derive "stale" from the pair.
- **Audit.** Every write that creates or changes memory leaves one hash-only
  `audit_log` row (key, id, hash, actor, source class, verdict; never the value).

A code chunk's id is a UUIDv5 over its path, scope and content hash, so an unchanged chunk
re-ingests to the same row.

## Sort keys

After the identity prefix, a sort key serves the table's dominant read:

| Table               | `ORDER BY`                                                                         | Read it serves                                                                                      |
| ------------------- | ---------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `memory`            | `(org, namespace, agent, user_id, session_id, memory_key)`                         | Point reads by key; the collapse unit is one key per identity.                                      |
| `memory_embeddings` | `(org, namespace, agent, user_id, session_id, scope, embedding_model, memory_key)` | Vector legs for one identity and one model; two models' vectors are separate rows.                  |
| `memory_versions`   | `(org, namespace, agent, user_id, session_id, memory_key, version)`                | History of one key; `version` in the key keeps every row.                                           |
| `code_chunks`       | `(org, namespace, embedding_model, path, chunk_id)`                                | All chunks of a path, for re-ingest diffs and file reads.                                           |
| `code_edges`        | `(org, namespace, tier, to_symbol_id, edge_kind, from_symbol_id, path, line)`      | "Who calls X" is a key range. Projections `by_from` and `by_path` serve callees and per-file reads. |
| `code_symbols`      | `(org, namespace, tier, qualified_name, symbol_id)`                                | Definition by qualified name; `code_symbol_names_mv` and `code_symbol_ids_mv` re-key it.            |
| `entity_edges`      | `(org, namespace, entity_a, entity_b)`                                             | Neighbours of an entity.                                                                            |
| `task_events`       | `(org, inbox, seq)`                                                                | An inbox's events in order.                                                                         |

A read of `memory` by a memory id or a key name alone narrows the sort key only to the
namespace, so `FINAL` merges every head of the namespace. The `graph_relink` worker reads
the heads of a page of rows in two steps (`heads_sql` in `server/memory/store/sql.py`), in
its own reads and in the write path's judgement it calls on a page with candidates: the sort
keys of the stored versions that match, without `FINAL`, then the heads of those keys under
`FINAL` with the keys in `PREWHERE`, so the merge covers only their granules. A key's head
can carry another id than an older version of that key, so a condition on ids is tested
again after `FINAL`. A write keeps one `FINAL` read (`final_sql`) for its own few rows: two
steps measured slower for them in a small namespace, the chain read included.

Sort and partition keys are `CREATE`-only. A migration that changes one declares
`-- loom: rebuild-if-empty <table>` above the full `CREATE TABLE`. The runner swaps an
empty table for its twin and refuses a table with rows, naming
`scripts/ops/table_rebuild.py` (twin, copy, `EXCHANGE TABLES`) (`server/core/schema/table_rebuild.py`).

### The live-chunk predicate

A chunk of `loom.chunks` is live when its `doc_superseded_at` is NULL and its ingestion
`(org, namespace, embedding_model, source_uri, doc_version)` has no row in
`loom.chunk_supersessions`, which holds one row per retired ingestion under that same
sort key. Every reader of `loom.chunks` takes the test from
`server/knowledge/domain/live_chunks.py`, in one of two forms:

- **Scoped**, `live_chunk_sql(...)`: the subquery over `loom.chunk_supersessions` names
  the org and the namespaces the statement reads, and the embedding model when the
  statement reads one model.

  ```sql
  doc_superseded_at IS NULL
  AND (namespace, source_uri, doc_version) NOT IN (
    SELECT namespace, source_uri, doc_version
    FROM loom.chunk_supersessions
    WHERE org = {org:String} AND namespace IN {nss:Array(String)}
      AND embedding_model = {model:String})
  ```

  Its `WHERE` is a prefix of the table's sort key, so the statement reads the retired
  ingestions of its own namespaces and no other tenant's. Every statement that reads the
  chunks of named namespaces uses this form: the search legs, `knowledge.list`,
  `knowledge.get`, `knowledge.inspect`, `knowledge.restore`, the lexical statistics, the
  source reads and the writes that retire an ingestion. The parameters are the ones the
  statement already binds for its own `org`, namespace and model terms. A statement that
  computes its namespaces names that set instead (`namespace_set`, a `WITH` name): the
  integrity census (`server/observability/integrity_census.py`, handed the builder by
  `server/wiring.py`) reads the chunks of the candidate namespaces of one slice of an
  org's memory keys a step.

  The tuple compares the columns of the ingestion key that the scope leaves free.
  ClickHouse hashes the tuple for every chunk the statement reads, and a column that
  the statement's own `WHERE` and the subquery's hold to the same bound value is equal
  on both sides, so it is left out:

  | Scope of the statement          | Tuple                                                   | Readers                                                                   |
  | ------------------------------- | ------------------------------------------------------- | ------------------------------------------------------------------------- |
  | One namespace, one model        | `(source_uri, doc_version)`                             | A search at a past time, the vector index build, a document's chunks      |
  | Several namespaces, one model   | `(namespace, source_uri, doc_version)`                  | The search legs, the lexical statistics, the postings report              |
  | One namespace, every model      | `(embedding_model, source_uri, doc_version)`            | `knowledge.inspect`, `knowledge.restore`, the counts, the retiring writes |
  | Several namespaces, every model | `(namespace, embedding_model, source_uri, doc_version)` | `knowledge.list`, the integrity census                                    |

  A statement names several namespaces when it binds them as a list or computes them,
  whatever the list holds. A read at a past time (`live_chunk_at_sql`) follows the same
  rule; one that names its documents narrows the subquery by address and still compares
  the address. `tests/unit/test_live_chunk_scope.py` examines the statements of the
  request paths it drives and those of the index build, the postings report and the
  integrity census, and fails when one of them leaves out a column that its chunk read
  and its subquery do not hold to one value. It examines no other statement: a new
  reader of live chunks is added to it.

- **Unscoped**, `LIVE_CHUNK_SQL_ALL`: the tuple is the whole key and the subquery reads
  every retired ingestion. One statement uses it, which reads every namespace at once:
  the orphan-graph statement of the erasure health check
  (`server/erasure/store/health.py`). `tests/unit/test_live_chunk_scope.py` fails when
  another module of the server uses it.

## Partitioning and TTL

Most time-series tables are `PARTITION BY toYYYYMM(<time column>)`. Tenant directory tables
(`namespaces`, `namespace_grants`, `service_accounts`, `user_state`, …) are partitioned by
`org`; `working_memory` and `shared` by `(org, namespace)`. Small tables read whole
(`code_pr_history`, `code_pr_reviews`) have no partition key.

`code_chunks` has no partition key. A partition per repository index would give every
namespace parts that never merge with another's: at thousands of indexed namespaces each
erasure mutation would walk thousands of parts, and an insert block could span at most
`max_partitions_per_insert_block` (100) namespaces. A read or a purge of one index selects
its rows by the sort key, which leads with `(org, namespace)`. The two text indexes keep one
index granule per part, so the posting lists of a merged part cover every namespace in it;
the lexical leg, the literal leg and `code.grep` read the granules the sort key selects for
the namespace, and with 2,400 namespaces in one part they read about the bytes they read
with 100.

`chunk_vectors` is partitioned by `(org, namespace, embedding_model)`, so a part holds one
namespace's vectors of one model, and an erasure removes a namespace by `DROP PARTITION`
([where there is a vector index](#where-there-is-a-vector-index-and-why-not-elsewhere)).

**Under the Postgres authority** the runner creates the three memory tables (`memory`,
`memory_versions`, `memory_embeddings`) and every tenant-partitioned table but the index
tables with no partition key: it drops the `PARTITION BY` line of their `CREATE TABLE`
(`server/core/schema/partition_layout.py`). Each process publishes its commits to the
memory tables in batched inserts ([publication](storage-authority.md#publication)), and an
update keeps its key's `created_at`, so a monthly table takes a part for every month a
batch touches. A partition per org or namespace holds parts no merge joins with another
tenant's, and an org's erasure mutation walks every partition. Reads select their rows by
the sort key, which leads with `(org, namespace)`, and `FINAL` merges a key's rows across
partitions either way. Each of these statements is `CREATE TABLE IF NOT EXISTS`, so only
a database that lacks the table runs it: a deployment that already has the tables keeps
their partitions, and no migration rebuilds them (`tests/unit/test_partition_layout.py`).
Under the ClickHouse authority, on a server or on chDB, the tables keep the partitions
`schemas/schema.sql` shows.

**No table deletes memory content by default.** Facts, embeddings, documents, chunks,
conversations and the graph have no TTL. They leave only by an explicit delete, a
writer-set expiry (`ttl_seconds`, applied by `memory_expiry_sweep` per the row's
`on_expire`) or erasure. Tables with a schema TTL hold telemetry, caches or runner state:

| Window     | Tables                                                                                                                                     |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| 60 minutes | `code_search_memo`                                                                                                                         |
| 3 days     | `memory_webhook_outbox`, `memory_webhook_attempts`                                                                                         |
| 7 days     | `llm_response_cache`, `code_scip_parts`                                                                                                    |
| 30 days    | `events`, `embedding_cache`, `memory_drops`, `memory_extraction_queue`, `memory_ask_precedents`, `worker_status`, `code_scip_batches`      |
| 90 days    | `erasure_requests`, `oauth_state`, `policy_decisions`                                                                                      |
| 180 days   | `search_trace_log`, `memory_exposures`, `memory_exposure_breadth_hourly`, `consolidation_runs`, `code_search_trace`, `code_search_outcome` |
| 190 days   | `read_receipts`                                                                                                                            |
| 400 days   | `loom_telemetry.sli_minute`                                                                                                                |
| 5 years    | `erasure_reversals`                                                                                                                        |
| other      | `idempotency` (at `expires_at`), `revoked_tokens` (10 days past token expiry), `context_blobs` (1 day past `expires_at`)                   |

Operators can add retention to `audit_log`, `agent_events`, `memory`, `memory_embeddings`,
`conversations`, `chunks` and `documents` with `LOOM_RETENTION_<TABLE>_DAYS`, and tiering
with `LOOM_TIERING_<TABLE>_WARM_DAYS` plus `LOOM_TIERING_WARM_VOLUME_NAME`. Per-namespace
`retention_days` or `warm_days` overrides become a `multiIf` in the same TTL expression
(`server/storage/retention_overrides.py`), and every row records its own
([retention stamps](#retention-stamps)). Audit deletion uses only its dedicated
`LOOM_RETENTION_AUDIT_LOG_DAYS`; namespace `warm_days` can still tier audit rows.
A warm tier moves a part once every row in it is past the window, so on the unpartitioned
memory tables of a Postgres-mode deployment, whose merged parts mix ages, it moves few.
The memory window reaches `memory_versions` too, as `created_at + N days` with no warm
tier, so a key's version history leaves with the key
([retention and erasure](../features/memory/retention-and-erasure.md#configured-retention)).
`LOOM_RETENTION_MEMORY_USAGE_EVENTS_DAYS` gives `memory_usage_events` one window for every
namespace, with no stamps and no warm tier, and its readers count credits by it
([the usage ledger](../features/memory/retention-and-erasure.md#the-usage-ledger)).
The worker leader applies them at boot and
`retention_reconcile` keeps them in step, skipping unchanged tables because each
`MODIFY TTL` is a mutation. When the last window on a table is cleared, the same pass
issues `ALTER TABLE … REMOVE TTL`; none of these tables has a schema TTL. Every window
defaults to 0 (off).

A TTL deletes in a merge that rewrites the parts holding expired rows, and a partition
takes one at most every `merge_with_ttl_timeout`. `agent_events`, `agent_events_private`
and `memory_usage_events` set it to a day (4 hours is the default): their monthly
partitions are the largest, and a month whose rows expire over 30 days takes about 30
rewrites rather than about 180. An expired row stays up to a day.

### Retention stamps

A `multiIf` with a branch per namespace grows with the namespaces that set a window, and
past about 2,600 of them the `MODIFY TTL` passes `max_query_size`. So every row of the
tables under namespace retention (all of them but `audit_log`) carries its retention as
columns: `retention_days` and `warm_days` from its namespace, `org_retention_days` from
its org's default in `loom.org_retention`. `ch.insert` stamps each batch through the seam
in `server/core/retention_stamps.py`, which `server/wiring.py` fills with
`server/identity/app/retention_stamp.py`: one keyed read of `loom.namespaces` and one of
`loom.org_retention` per batch on a miss, cached per process for
`namespace_retention_cache_ttl_s`, an entry aging from the start of its read. A read
that fails fails the insert: a row stamped 0 would follow the table default. An insert
outside `ch.insert` sets the stamps of its target or copies within one
`(org, namespace)`, and `tests/unit/test_retention_stamp_census.py` lists each one;
`memory_versions_mv` copies them from `memory`.

A ClickHouse-only deployment keeps the clauses that dispatch on `(org, namespace)`, so a
change reaches existing rows at the next pass. Under the Postgres memory authority
(`retention_state.stamped_clauses`), where a namespace's retention reaches only
`agent_events`, `agent_events_private` and `conversations`, a table's clause reads the
stamps once the `retention_backfill` worker has set every row's stamps from the
directory: per (table, stamp) it walks `loom.namespaces` and `loom.org_retention` in key
ranges, one `ALTER … UPDATE` per range that matches only rows whose stamp differs, and
records the range in flight and its progress in `loom.retention_backfills`. It starts
once no older build is live, and an older build that joins later sends every table back
to the clause that names each namespace and the walk back to its start: a walk counts
only if it started after that build's last heartbeat. Until the walk finishes again,
that clause names each org default after the namespaces, so the rows of an org's
namespaces keep the org's days. The clause that reads the stamps is then the same size
for any number of namespaces: the row's own days, else its org's, else the table's,
`greatest` with a hold list of `cityHash64` entries carrying a lengthened namespace's
or org's new days until its restamp (at most 2,000 of each, about 116 KB with the whole
statement). Admission answers 503 past them, checked and written under one
deployment-wide claim; a list that grew past them during the backfill keeps the table on
the clause that names each namespace until its restamps empty it.

The `retention_restamp` worker writes each change onto the rows written before it, from
the ledger in `loom.retention_restamps`: a namespace or org default is pending on a table
while its `retention_changed_at` is later than the change the table last restamped. A run
starts at most once per `retention_restamp_interval_s` per table (a hold run more often,
`retention_hold_restamp_interval_s`), waits out the cache cap plus one insert's deadline
after each change, and takes the orgs in turn. A restamp matches only rows whose stamp
differs from the new value. On a lightweight-update server it is an `UPDATE … SET` that
writes a patch part, under a guard of half the table's
`max_uncompressed_bytes_in_patches`, and a recalculation folds old patches; elsewhere,
on a table without the block-number columns a patch part names its rows by
([migrations](../development/migrations.md#runner-directives)), and on `memory_embeddings`
and `chunks` where a patch part turns off the codes-first vector read, it is a tagged
`ALTER … UPDATE` looked for at the next pass. `ch.insert`
refuses to start an attempt for a batch whose stamps were read longer ago than the
cache cap, so the delay covers every stamp of the old value. `loom.retention_tables`
holds each table's recorded default, run times and fold.

A metadata-only `MODIFY TTL` leaves each part's recorded expiry as it was, so a namespace
whose window was shortened keeps rows that automatic TTL merges do not pick.
`namespace.register` sets `retention_lowered_at` on such a change, and the
`retention_recalc` worker (`server/erasure/workers/retention_recalc.py`) follows it on each
table once the reconcile pass has put the lowering in the table's TTL. It records the start
of a round in `loom.retention_restamps`, submits `MATERIALIZE TTL IN PARTITION ID` for each
partition holding the namespaces' rows, and at later passes counts only a recalculation
created after that start, since the command text is the same on every run. When every
partition has one that finished, it records the lowerings as covered. No pass waits on a
mutation. A lowered table default (`LOOM_RETENTION_<TABLE>_DAYS`) starts the same over
every partition of the table, in either mode. On a table whose clause reads the stamps, a
lowering counts once its restamp is done. `materialize_ttl_recalculate_only = 1` on these
tables makes each recalculation a rewrite of each part's `ttl.txt`, with the rows left
to the next TTL merge.

### Merges and skip indexes

A part count that keeps rising almost always means merges are failing. A skip index a merge
cannot build fails every merge of that table until inserts get `TOO_MANY_PARTS`. Loom keeps
such indexes out of merges with `exclude_materialize_skip_indexes_on_merge` (the text
indexes `content_text` and `context_text` on `chunks`): inserted parts still build the
index, merged parts do without it. The `clickhouse_parts` check of `ops.health`
(`_clickhouse_parts_check`) reads `system.part_log` for failed `MergeParts` events in the
last quarter hour and reports the error code and this repair; the exception's text stays in
`system.part_log`. For the same reason memory-content tables carry no rows TTL. The runbook
is in [troubleshooting](../operations/troubleshooting.md).

`memory_embeddings` also names `embedding_hnsw_idx` in that setting, an index no migration
declares. The setting does nothing unless an operator adds a vector index of that name by
hand, and then keeps merges from rebuilding its graph, so no migration resets it.

## The write → derive loop

A write inserts its primary rows and returns. Everything else is derived afterwards, by one
of three mechanisms:

1. **Insert-time materialized views** run inside the source INSERT: `memory_versions_mv`
   copies every `memory` row into `memory_versions`, and `memory_usage_totals_mv` and
   `entity_degree_mv` fold their source rows into totals. `memory_served_daily` takes
   no view: an agent read inserts its counts there directly, apart from
   `memory_usage_events`, whose totals the usage fold turns into ranking, so a served read
   never moves the reinforcement signal.
2. **Refreshable materialized views** (`REFRESH EVERY 1 MINUTE APPEND`) append rows newer
   than their high-water mark: BM25 statistics, the daily cost rollup, hourly exposure
   breadth, last seen per subject, the request SLIs per minute. The marks of the SLI rollup
   and the cost rollup are `agent_events.ingested_at`, when ClickHouse took the row, so a
   delayed flush is not skipped. The cost rollup keeps one mark per month, in a row that
   sorts into that month's partition and commits with the rows it vouches for.
3. **Workers** poll for rows that need work and write new versions: stub embeddings
   (`embedding_worker`, `code_embed_recovery`), entities (`entity_extractor`), usage folds
   (`usage_fold`), deferred extraction (`extraction_queue`, `observe_extract`), failed
   projections (`projection_repair`), orphaned vectors (`orphan_vector_reconcile`), expiry
   (`memory_expiry_sweep`) and TTLs (`retention_reconcile`).

There is no queue service. A queue is a table whose rows carry their state:
`memory_extraction_queue` rows move `pending → running → done | failed` (or `held` until a
model-call hold ends) as versions; an embedding row with `embedding_dim = 0` is a stub
waiting for a vector; a `memory_projection_failures` row is a projection to replay. Read
paths filter unfinished rows out.

```mermaid
flowchart LR
  W["memory.set / bulk_set"] --> M[(memory)]
  W --> E[(memory_embeddings)]
  M -- "memory_versions_mv" --> MV[(memory_versions)]
  E -- "refresh 1 min" --> BM[(memory_term_freq<br/>memory_doc_stats<br/>memory_spelling_freq)]
  W --> AU[(audit_log)]
  E -. "stub dim=0" .-> EW[embedding_worker]
  EW --> E
  W -. "after-write task" .-> G[(entity_edges<br/>entity_triples)]
  G -- "entity_degree_mv" --> DEG[(entity_degree)]
  U[(memory_usage_events)] -- "memory_usage_totals_mv" --> UT[(memory_usage_totals)]
  UT --> UF[usage_fold]
  UF --> R[(memory_reinforcement)]
  UT -. "read with memory" .-> M
```

**Why derive.** A `memory.set` that awaited its graph projection, BM25 update and audit
fan-out would pay each round trip and fail when any failed. The response path keeps only
what the caller's next read needs: the `memory` row, its `memory_embeddings` row, the
same-key supersession and the audit receipt. Projections are fail-open
(`memory/app/after_write.py`), and a read of the same namespace in the same process waits
for the graph projection (`after_write.settle`). A derived table lags its source by
seconds; the BM25 legs merge that lag themselves.

An embedding row may land under the refresh watermark when its version is more than 5 s
old once it is in (half the views' 10 s lag). A long embed or judge, or slow inserts, do
that. Its own write folds such a row into the BM25 tables and the spelling counts after the
response (`after_write.index_late_rows`), so a slow write does not also wait on the fold's
inserts.

## The memory_versions mirror

Merges discard superseded `memory` rows, so the RMT table is not a history.
`memory_versions_mv` copies every inserted `memory` row into `memory_versions`, which keeps
each version. `memory.history`, `memory.redact`, `namespace.rollback` and the usage fold
read it; the erasure saga deletes from it. A new `memory` column goes into
`memory_versions` and the view's `SELECT` in the same migration;
`tests/unit/test_memory_versions_schema.py` compares the column lists.

The `memory` insert pins `deduplicate_blocks_in_dependent_materialized_views = 1`
(`mirrored_insert_settings`), so the server's profile and `compatibility` level do not
decide what a retry does. A retried insert carries the token of its first attempt: `memory`
drops the block as a duplicate and still passes it to its views, and each view's target,
`memory_versions` and `memory_code_link_queue`, deduplicates it within the
`non_replicated_deduplication_window` every table declares
(`tests/unit/test_table_settings.py`). A retry writes the history row an earlier attempt
failed to write and writes no row twice. At 0 the targets do not deduplicate the block, and
each retry adds a row to both (`tests/integration/test_mirror_retry.py`). A profile that
holds the setting read-only at 0 fails the insert, so memory writes fail until the
constraint is lifted; a profile that holds it read-only at 1 accepts the insert.

## The shared_versions mirror

`loom.shared` holds one current row a key, so a promote over a key and a demote replace
what the namespace shared before. `shared_versions_mv` copies every inserted `shared`
row into `shared_versions`, a `ReplacingMergeTree` sorted by
`(org, namespace, memory_key, version)`: one row a version, and an insert sent twice
leaves one. The `shared` insert pins `deduplicate_blocks_in_dependent_materialized_views
= 1`, as the `memory` insert does, so a retried promote writes the history row once. The
view copies a row whichever build inserted it; rows written before the table existed are
not copied, so the history of a namespace's shared copies starts at its first row there.

A search at a past record time reads it
([past-time reads](../features/memory/past-time-reads.md)): one aggregate statement
gives each key's row at the time asked and its newest row, a second the current row of
each key in `loom.shared`, and a third the text of the copies served. A copy is served
only when the current row of its key is the history's newest row, so a row an erasure
retired or deleted in place is served at no time. The table holds memory content: the
erasure step `shared_versions.delete` deletes its rows, `memory.redact` scrubs a
promoted version's copies in it, and the retirement of a copy whose source was erased
deletes the key's older rows from it. It has no TTL: a demote keeps the history of the
copy it retires. A new `shared` column goes into `shared_versions` and the view's
`SELECT` in the same migration; `tests/unit/test_shared_versions_schema.py` compares the
column lists.

## Materialized views

| View                                                                                                                                       | Kind                            | From → to                                             |
| ------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------- | ----------------------------------------------------- |
| `memory_versions_mv`                                                                                                                       | insert-time                     | `memory` → `memory_versions`                          |
| `shared_versions_mv`                                                                                                                       | insert-time                     | `shared` → `shared_versions`                          |
| `memory_record_versions_mv`                                                                                                                | insert-time                     | `memory_records` → `memory_record_versions`           |
| `memory_usage_totals_mv`                                                                                                                   | insert-time                     | `memory_usage_events` → `memory_usage_totals`         |
| `entity_degree_mv`                                                                                                                         | insert-time                     | `entity_edges` → `entity_degree`                      |
| `session_brief_revisions_mv`                                                                                                               | insert-time                     | `session_briefs` → `session_brief_revisions`          |
| `chunk_terms_mv`                                                                                                                           | insert-time                     | `chunks` → `chunk_terms` ([postings](#postings))      |
| `conversation_term_freq_mv`, `evidence_term_freq_mv`                                                                                       | insert-time                     | Session search statistics                             |
| `chunk_term_freq_mv`, `chunk_context_term_freq_mv`, `code_term_freq_mv`, `code_doc_stats_mv`, `code_symbol_ids_mv`, `code_symbol_names_mv` | insert-time                     | Chunk and code-index statistics and lookups           |
| `memory_term_freq_refresh`, `memory_doc_stats_refresh`                                                                                     | `REFRESH EVERY 1 MINUTE APPEND` | `memory_embeddings` → BM25 statistics                 |
| `memory_spelling_freq_refresh`                                                                                                             | `REFRESH EVERY 1 MINUTE APPEND` | `memory_embeddings` → `memory_spelling_freq`          |
| `agent_cost_rollup_refresh`                                                                                                                | `REFRESH EVERY 1 MINUTE APPEND` | `agent_events` → `agent_cost_rollup_daily`            |
| `memory_exposure_breadth_hourly_refresh`                                                                                                   | `REFRESH EVERY 1 MINUTE APPEND` | `memory_exposures` → `memory_exposure_breadth_hourly` |
| `subject_last_seen_refresh`                                                                                                                | `REFRESH EVERY 1 MINUTE APPEND` | `agent_events` → `subject_last_seen`                  |
| `loom_telemetry.sli_minute_refresh`                                                                                                        | `REFRESH EVERY 1 MINUTE APPEND` | `agent_events` → `loom_telemetry.sli_minute`          |
| `code_term_df_refresh`                                                                                                                     | `REFRESH AFTER 1 HOUR`          | `code_term_freq`, `code_doc_stats` → `code_term_df`   |

**Insert-time or refreshable.** An insert-time view writes one part per source insert. That
suits a low-rate source or a target read back in the same request (`memory_versions`). A
high-rate source uses a refreshable view that appends one part a minute. The BM25 rollups
keep their mark in a sentinel row (`org = ''`, `namespace = ''`, `term = ''`) carrying
`max(version)` and read only rows at least ten seconds old. They lag a write by about a
minute, and `memory.search` merges the newer source rows (`LOOM_MEMORY_SEARCH_BM25_LIVE_TAIL`,
on), so BM25 scores are exact.

**The code term snapshot.** `code_term_df_refresh` replaces `code_term_df` whole, so it is
the one refresh whose cost follows the size of the index, not the rows written since
the last pass. The snapshot holds one row with `org = ''` and `namespace = ''` whose `term`
is a hash of the active parts (name and row count) of `code_term_freq` and
`code_doc_stats` at the refresh that computed it, read from part metadata. Every insert,
merge, mutation and delete gives a part a name not used before, so a refresh that finds
the same hash writes the stored rows back and merges no `uniqExact` state; any other
refresh rebuilds the table. On an index of 620,000 chunks a rebuild reads 719 MiB of
states and the unchanged pass reads the snapshot's 62 MiB. The hour counts from the end
of a refresh: a document frequency is at most one hour and one refresh old, and a refresh
that outlasts the hour is followed by an hour without one.

**The events stream.** `loom.events` carries budget violations only:
`server/observability/events_stream.py` queues them and writes one committed insert per
flush. Every other telemetry writer (audit rows, exposures, search traces, query nodes,
code-search outcomes) inserts into its own table directly; no view fans `events` out. The
op ledger (`agent_events`) is queued the same way, and each flush is a batched insert
(`server/observability/events.py`), so the flushes of every process share parts. A failed
flush never fails a request; a crash loses the queue.

## Vector storage

- The vector columns of `CODED_TABLES` are `Array(BFloat16)`, coded with `Quantized` or
  plain depending on the install (the Quantized codes bullet below says which).
  Loom's migrations code no other vector column; a table named in `LOOM_CODE_VECTOR_TABLES`
  keeps the layout and width it was created with. `entity_vectors.entity_embedding` keeps
  `LZ4` because its vectors repeat. Coded, it keeps the `LZ4` after `Quantized` only where
  `allow_suspicious_codecs` can be on; where it is held at 0, as on a ClickHouse Cloud
  service by default, the column is stored without it. How to add the chain back is in
  [recommended settings](../operations/deployment.md#recommended-clickhouse-settings).
  Query vectors bind as `Array(Float32)`. A memory carries up to two vectors (value and
  key), so at 3072 dimensions up to 12 KiB of vectors. clickhouse-connect formats a bound
  list element by element in Python, 3.5 ms for 3,072 floats, on every statement that binds
  it. Each embed a `memory.search` makes is therefore a `QueryVector` (`server/core/ch.py`):
  the client builds its parameter text once, on the first statement that binds it, byte for
  byte what the driver would build, and sends that text with every statement.
- **One search reads a vector-similarity (HNSW) index.** Search is a `cosineDistance` scan
  over the rows the identity predicates leave: exact, or codes first and rescored where
  codes-first reads (below) apply. The bytes a read scans therefore grow with namespace
  size, not corpus size. One table, `chunk_vectors`, declares such an index; writes and
  the index build fill it for a namespace whose method is `hnsw`, and the vector leg of
  an unfiltered document search reads it once the build has verified it
  ([a search through the index](#a-search-through-the-index)). Every other search scans.
  [Where there is a vector index, and why not elsewhere](#where-there-is-a-vector-index-and-why-not-elsewhere)
  has its layout and the measurements.
- **Quantized codes.** On ClickHouse 26.8+, a fresh install creates the vector columns of
  `CODED_TABLES` (`server/core/schema/vector_codec_ddl.py`) with `CODEC(Quantized('rabitq', <dim>, 0))`
  where `enable_quantized_codec` is on, or Loom's ClickHouse user may turn it on. The runner
  rewrites the `CREATE` at apply time ([Gated ClickHouse settings](#gated-clickhouse-settings)).
  On a server that holds `enable_quantized_codec` at 0, a fresh install creates the plain
  layout, and `scripts/ops/vector_codec_rebuild.py` applies the codec once the setting is on.
  ClickHouse Cloud holds the setting read-only at its default 0 until the operator enables
  it for the service with a settings-profile override; it then reads 1, still read-only,
  and coded tables work. An existing table moves with the same tool. With
  `LOOM_VECTOR_CODEC_REQUIRED` on, a migration run refuses before any statement while new
  vector tables would be created plain.
- **Codes-first reads.** When a column is coded and its table has no patch parts, reads send
  `vector_search_use_quantized_codes = 1` (`LOOM_VECTOR_SEARCH_QUANTIZED_CODES`): a pass
  over the codes keeps `LIMIT × LOOM_VECTOR_SEARCH_QUANTIZED_FETCH_MULTIPLIER` candidates,
  at least `LOOM_VECTOR_SEARCH_QUANTIZED_MIN_SHORTLIST` (90), and rescores them at full
  precision: a read with a short `LIMIT` sends a larger multiplier, since a few rescored
  rows lose exact top hits. Coding and patch parts are re-probed every
  `LOOM_VECTOR_CODES_STATE_PROBE_SECONDS`; a failed probe reads as "not patch-free". A
  replica that rejects the setting has it dropped and the read retried. The memory fact leg
  has its own switch, `LOOM_MEMORY_SEARCH_FACT_CODES_FIRST`. Its `auto` follows its own
  patch-parts probe (every `LOOM_MEMORY_EMBEDDINGS_PATCH_PARTS_PROBE_SECONDS`). Both `on`
  and `auto` read as off while `LOOM_VECTOR_SEARCH_QUANTIZED_CODES` is false or the replica
  does not know the setting. Its over-fetch is
  `LOOM_MEMORY_SEARCH_FACT_CODES_FETCH_MULTIPLIER`. `scripts/ops/vector_codes_recall.py`
  measures each codes-first read on a live install: it reads the cell's largest namespaces
  exact and codes-first and passes a read when each of at least 20 probes keeps at least
  0.95 of the exact top hits and their mean is at least 0.99
  ([running it](../operations/deployment.md#measure-codes-first-recall)).
- **Fixed-length placeholders.** Rows awaiting an embedding store zero vectors with
  `embedding_dim = 0` (`server/core/vectors/placeholders.py`). Every vector leg filters
  `embedding_dim > 0`. A minmax index on `embedding_dim` lets the `embedding_worker`'s
  stub read skip every granule without a stub.
- **No in-place updates on vector tables.** Write, fold, reject and tombstone paths write
  new versions; reinforcement lives in `memory_reinforcement`. A lightweight `UPDATE` on
  `memory_embeddings` would leave a patch part, and the patch-parts probe keeps
  codes-first reads off for the whole table until it merges.
- **One model per row.** `embedding_model` is in the sort key, so a search compares only
  its own model's vectors. `loom reembed` regenerates vectors after a model change
  (`--in-database` uses `aiEmbed` on 26.7+).

**Query shape.** ClickHouse pushes a top-k into the codes-first scan only for the plan
`Limit → Sorting → Expression → [Filter] → ReadFromMergeTree` with one ascending sort key
that is a bare distance call. `ORDER BY 1 - cosineDistance(…) DESC`, a second sort key,
`LIMIT n BY`, a window function or a `JOIN` fall back to a full scan silently. Vector
queries order by a bare distance alias and compute similarity in Python. The chunk leg
reads candidates with no `FINAL` or `JOIN`, then looks them up by primary key under
`FINAL`. The entity and date anchor pool has two statements. Read exact, it is one
read whose sort is the distance and then the row order, with one LIMIT, so rows that hold
one value are taken in row order and the sort keeps no more rows than the pool has. A
second sort key is not a shape the codes serve, so codes first an inner read ranks by the
distance alone and the outer read puts the rows it took in row order where they tie. That
pool holds the rows the codes kept, as on every codes-first read: of rows that hold one
value any number can be missing, wherever they rank. A replica that rejects the codes
flag gets that statement again without it, and that read takes its tied rows in no row
order either.
`tests/unit/test_vector_search_query_shape.py` guards the shape. A
`knowledge.search` ordered by date (`order: "recent"`) therefore runs no vector leg: its
one statement sorts the lexical matches by `dated_at` with `LIMIT 1 BY` the document
version, over the two lower-case text columns, the chunk keys and `dated_at`. ClickHouse
copies the vector literal for every `{q:Array(Float32)}` placeholder, so the fact leg
binds it once, as `query_vector` in its `value_distance` column. `distance` and the key
distance read those aliases. On 21k rows of 3,072-dim vectors in one part, one
placeholder cost 44.9 ms of CPU and two cost 48.4 ms.
`test_the_fact_statement_names_the_query_vector_once` in
`tests/unit/test_memory_search_service.py` guards the one placeholder.

### Where there is a vector index, and why not elsewhere

Two tables declare a `vector_similarity` index: `chunk_vectors`, the index table for
document vectors, and `memory_vectors`, the one for memory search documents
([the memory vector index](#the-memory-vector-index)). This section describes
`chunk_vectors`; the memory index follows its layout. A row is a chunk's key, its
identity columns and a copy of its vector from `chunks`. A write inserts a chunk's row
there when the namespace's document vector search method is `hnsw`
([the index row is written first](#the-index-row-is-written-first)), and the index
build copies the chunks that were there before.
No namespace has that method unless a row of `chunk_vector_state` says so. A document
search reads the table only for the keys of its nearest chunks
([a search through the index](#a-search-through-the-index)): every row a search returns
is read from `chunks`. `memory_embeddings`, the code and the conversation tables have no
vector index, for the four measured reasons that follow the layout.

**A table of its own.** A part of `chunks` holds many namespaces, so a namespace read
there is a primary-key filter that removes rows of the part, and ClickHouse then scans
the ranges the filter keeps instead of searching the graph (the first reason below). An
index on `chunks` would also build a graph over every namespace's vectors.

**One partition per `(org, namespace, embedding_model)`.** ClickHouse's documentation
names three ways a filter beside a vector search is evaluated. A filter on a
partition-key column prunes partitions before the index is searched. A filter the
primary key evaluates, when it removes a row of a part, makes ClickHouse search the
surviving ranges exactly. Any other filter is applied to the rows the index returned,
which can leave fewer rows than the `LIMIT`. The tenant and the model are the filters
every vector read carries, so they are the partition key and a part's graph holds one
namespace's vectors of one model. A partition per namespace is a layout only a table
with few namespaces can hold (the second reason below), which is the other reason the
index is not on `chunks`.

ClickHouse's part limits bound the number of namespaces the table can hold. Each
`(org, namespace, embedding_model)` that holds a row is a partition with at least one
active part and one graph, merges never join parts of two partitions, and ClickHouse
refuses inserts into a table with more than `max_parts_in_total` active parts (100,000
by default). Ten thousand namespaces in the table are at least ten thousand parts and
leave each partition about ten parts between merges. An insert block that
spans more than `max_partitions_per_insert_block` partitions (100 by default) is
refused. A namespace erasure's read of `_partition_id` is pruned to the namespace's
partitions; a user erasure's read and its census count read `user_id` in every part the
org holds in the table.

**Plain `MergeTree`.** ClickHouse accepts a vector index on a `MergeTree` or
`ReplicatedMergeTree` table and refuses it on the other engines of the family unless a
table setting allows it. The sort key ends in `doc_version`, so each version of a chunk
is its own row and the table needs no `FINAL`, under which a graph returns superseded
versions (the third reason below).

**The index follows the width the deployment stores.** The migration file declares
`vector_similarity('hnsw', 'cosineDistance', 3072, 'b1', 32, 128)` with
`GRANULARITY 100000000`, ClickHouse's default, which is one graph per part. When the
runner applies the statement it replaces the dimension and the quantization
(`server/core/schema/vector_index_ddl.py`); the file stays byte-identical. The dimension
is the width the coded tables are created with, or `LOOM_EMBEDDING_DIM` on a plain
layout. A plain deployment whose model was chosen in the dashboard at another width gets
an index of the configured width; the publication of its next embedding rebuild declares
it for the active width. The quantization is `b1`, one bit per dimension, from 3,072 dimensions where the
width is a multiple of 8, which ClickHouse requires of `b1`, and `i8` for every other
width. ClickHouse refuses an insert that builds the graph and carries a vector of
another width, or an empty one, with code 117 and stores no row of it.
`scripts/ops/dump_schema.py` keeps the one declared index of each index table in
`schemas/schema.sql` and removes every other `vector_similarity` index from the dump,
so an index an operator added by hand never reaches the file.

**Uncompressed vectors in small granules.** The column is `Array(BFloat16) CODEC(NONE)`,
so a read decompresses nothing. `index_granularity` is 16 because ClickHouse schedules
the read of a candidate row by its granule: 8,192 rows of 3,072-wide vectors are about
50 MB, and 16 rows about 98 KB.

**Identity without provenance.** A row carries `org`, `namespace`, `agent`, `user_id` and
`session_id`, which is what erasure and tenant scoping filter on. It carries no `actor`
or `source_class`: the row is a copy of a `chunks` row's vector, and the `chunks` row
holds the provenance.

**Erasure drops partitions, and an embedding change empties the table.** A row delete
would leave parts with deleted rows, and ClickHouse does not use the vector index of
such a part until a merge or a mutation rewrites it. The `chunk_vectors.drop` step
therefore drops whole partitions ([Deletes and mutations](#deletes-and-mutations)). At
the publication of an embedding rebuild the table is truncated and its index is declared
for the active model's width
([provider reconfiguration](provider-reconfiguration.md#publication-primitives)).

### The index row is written first

An index is only as good as its completeness: a live chunk with no row in
`chunk_vectors` is a chunk no index search can find, and nothing in an answer would say
so. The rule is therefore on the write side. For a namespace whose method is `hnsw`,
every statement that makes a chunk live writes the chunk's index row before it
(`server/knowledge/app/chunk_writes.py`):

| What makes a chunk live                                             | Its index rows, written first                                                               |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| a batch insert (`knowledge.add`, `upsert`, `bulk_add`, an ingest)   | one insert of the batch's rows of the serving document model at the index's width           |
| a move's copy into the namespace                                    | one `INSERT INTO loom.chunk_vectors SELECT … FROM loom.chunks` over the rows the copy reads |
| a restore, which deletes the supersession rows of a retired version | one `INSERT … SELECT` of the version's rows the index lacks; run again, it inserts nothing  |

`tests/unit/test_chunk_insert_sites.py` lists every such statement under `server/` and
fails on one that is not reached through that module.

A move's copy gives every live ingestion of the document's revision one version. Two
writes of a source that raced leave two such ingestions until the overtaken one is
retired, so a chunk both hold is one key where the copy goes. The key's index row holds
the vector of the newer ingestion, the one that stays live where the chunks came from.

**A failed index insert fails the write**, before `chunks` holds anything, with a
retryable 503 (`BACKEND_UNAVAILABLE`): "The namespace's vector index could not be
written. Retry, or set the namespace's document vector search method to brute_force." A
write that went on without its index row would leave a live chunk out of the index. A
chunk statement that fails after its index insert leaves an index row with no live
chunk. Retiring and deleting chunks write nothing to the table, so it holds such rows
anyway, and a reader of the table checks each row against `chunks`.

**The insert builds no graph.** Every insert into the table carries
`materialize_skip_indexes_on_insert = 0`. ClickHouse then writes the part without its
skip indexes, builds them when a merge rewrites the part, and searches a part without a
graph exactly. On ClickHouse 26.4 and 26.11, 200 rows of 3,072-wide vectors inserted
with the setting made a part with 0 bytes of index, and the merge of two such parts
made one with a graph; the same insert without the setting made a part with its graph.
The index insert is thus the same kind of statement as the chunk insert beside it.

**An index row has the index's width.** Rows of another model, or of another width than
the index's, get no index row: a partition holds one model, and a part that holds a
vector of another width cannot be merged into a part with a graph. On 26.4 and 26.11 an
insert with the setting accepted 8-wide vectors under an index declared for 16, and
every merge of the parts it wrote failed with code 117. The width is therefore the one
the index is declared for, read from `system.data_skipping_indices` and kept with the
state, not the serving model's. On a plain deployment whose model was chosen at another
width than the configured one, a write takes no index row until an embedding rebuild
declares the index for the active width.

**The state table.** `chunk_vector_state` (`ReplacingMergeTree(written_at)`, sorted by
`(org, namespace, slot)`) holds at most seven rows per namespace, five for the vector
index and two for the [postings](#postings):

| Slot          | Says                                                                                                                                                                                                | Written by                                                                                               |
| ------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `method`      | `brute_force` or `hnsw`                                                                                                                                                                             | `knowledge.vector_search_set`                                                                            |
| `reset`       | the index must be built again from an empty partition, with the reason                                                                                                                              | the erasure step, a write, move or restore that an erasure overtook, the embedding rebuild's publication |
| `build`       | what the index build did, and when its last fill statement started                                                                                                                                  | the index build (`knowledge_vector_index`)                                                               |
| `purge`       | the index must be built again at its next audit: a writer deleted chunks whose vector copies it holds                                                                                               | the document purge, when its caller asks for the copies to go now                                        |
| `purge_due`   | the index must be built again at the first audit after the purge window's close, `due_at`                                                                                                           | the document purge, which joins the window                                                               |
| `terms`       | whether the namespace's postings are complete (`filling` or `complete`), with the reset it answered, the sweep's cursor, the start of its last fill statement, and its last check's time and counts | the postings fill (`knowledge_chunk_terms`)                                                              |
| `terms_reset` | the postings must be deleted and written again                                                                                                                                                      | `loom lexical-postings-reset`; the postings fill reads it                                                |

Each slot has one kind of writer, so no writer overwrites another's fact, and
`tests/unit/test_vector_index_state.py` holds the list of callers. `written_at` is the
row's version: the newest row of a slot wins. Every state row is written by an
`INSERT … SELECT` that names its version, the later of `now64(3)`, which is the clock
of the ClickHouse replica that runs the statement, and one millisecond after the slot's
newest row, which the statement reads with `select_sequential_consistency`. Where that
read sees every acknowledged insert ([read-your-writes](#read-your-writes): Cloud and a
single server), the resets of a namespace therefore order as they were written whatever
the replicas' clocks: an erasure's second `reset` replaces its first even when a replica
whose clock is behind runs it. Rows of two slots written on two replicas order by those
replicas' clocks. A row left to the column's default is dropped when the same fact is
written a second time: the table deduplicates identical inserted blocks, and on 26.4 and 26.11, of three
identical inserts that left `written_at` to its default one row landed, and of three
that selected `now64(3)` all three did. The method
is not a column of `namespaces`: many writers insert whole rows there, and a build one
release behind would write the column back to its default.

A process reads an org's state rows with one `FINAL` statement and keeps them 30 s
(`server/core/vectors/index/state.py`), with the set of namespaces whose method
is `hnsw` computed at that read, so a write to a namespace with no method costs a
dictionary lookup and the unchanged chunk insert. An org that has such a namespace also
reads the declared index's width then, and keeps it as long. The state is rows in
ClickHouse; a process that loses its cache reads them again. A state that cannot be
read means no index: the writer writes no index row. The process that took a
`knowledge.vector_search_set` drops its copy of the org's state, so its next write and
search read the rows. Two processes whose caches differ
in age disagree about a changed method for at most 30 s, and a write that started under
the older cache ends within the write time limit (`LOOM_CH_TIMEOUT_WRITE_S`, 60 s by
default). A chunk written in the 90 s after a method row changes can therefore lack its
index row under the defaults, and so can one written in the 90 s after an embedding
rebuild declares the index for another width. So can a chunk written while its process
could not read the state, and a chunk whose index row went in before a partition drop
and whose chunk row after it. An index is whole only once those chunks have been copied
into it.

Under the Postgres authority the state is a row of Postgres's `loom.chunk_vector_state`
instead, one row per slot updated in place (`server/core/vectors/index/pg_state.py`), and no
process reads or writes the ClickHouse table but the boot's copy of the rows a
ClickHouse-only deployment left and a namespace erasure's delete. A write is one
`INSERT … ON CONFLICT DO UPDATE`: Postgres locks the slot's row and decides the version, a
reset's condition, the times a build row keeps and a purge window's close on its latest
committed version, and a version is a whole millisecond of Postgres's clock, at least one
after the held row's. The read an org's writes and searches keep 30 s holds each row's
namespace, slot and value alone. A state Postgres cannot answer is a state that cannot be
read: no index, never a read of the ClickHouse table. The memory index's state,
`memory_vector_state`, stays in ClickHouse in both modes.

**Setting the method.** `knowledge.vector_search_set`
(`server/knowledge/app/vector_search_option.py`) writes the `method` row, for a
namespace admin. For `hnsw` it first checks that the deployment can serve the index and
refuses with one sentence, writing nothing, when it cannot: the option is turned off,
a process below the state table's migration is live, a ClickHouse replica runs a
release older than 26.4 or its release cannot be read, the namespace is an access
mirror or a code store, it holds fewer live chunks than `LOOM_KNOWLEDGE_VECTOR_INDEX_MIN_CHUNKS`
(200,000 by default), chunks expire by a deployment or a namespace retention, the org
already has `LOOM_KNOWLEDGE_VECTOR_INDEX_MAX_NAMESPACES_PER_ORG` (4 by default) indexed
namespaces, or the graphs of the deployment's ready indexes and the estimate for this
one pass 80% of `vector_similarity_index_cache_size`. A fact that cannot be read
refuses. It then writes a `reset` (reason `set`) and after it the `method` row, the
order the stamp relies on, and the index build begins on its next pass. `hnsw` on a
namespace whose build `failed` writes the reset alone, which starts the build again.
`brute_force` is never refused and writes the `method` row alone. Two sets that run at
once can each pass the org's cap; the build's own cache check still bounds what is
served. `knowledge.vector_search_status` reads the same facts and asks the search's
own plan whether a search that sets only its query reads the index now, for the rows
that search asks its vector leg for
([document vector search](../features/document-vector-search.md)).

**A reset, not a row delete, is how an erasure reaches the index.** The
`chunk_vectors.drop` step of a user erasure waits until no statement that copies chunks
into the index and may have read the user's chunks can still commit. Then, for each
namespace it drops, it writes a `reset`, drops the partitions and writes a second
`reset`. Such a fill statement is stopped
after 100 s, and a `build` row records when the last one started (`fill_started_at` in
its `detail`, stamped before the statement begins), so the wait is what is left of
120 s since then, computed by ClickHouse from
its own clock, and nothing when no `build` row holds a fill start of the last two
minutes. The step finds its namespaces by the user's rows in the
index, and a fill statement in flight may have read the user's chunks into a namespace
whose index holds none of them yet. So the wait is on the fill starts of every
namespace of the org, before that read: a statement that began before the
erasure reached `chunks` has then committed and its namespace is found, and one that
began later copies no chunk of the user. That is the step's one wait for a fill, 120 s
at most. Between the first `reset` and the drop the step waits 31 s more, the state
cache period and a candidate read's time limit: a search that read the state before
that `reset` may still read the index, and a dropped partition would answer it with
none of the other users' chunks. The user's own chunks are superseded by then, so no
search returns one in that time. A
fill statement that commits after the drop holds no vector of the user, and a build that
overlapped the drop names an older `reset` than the newest, so it starts again from an
empty partition. The first `reset` says the drop is to come and
the second that it is done: a saga that stopped between them finds the namespace by the
first when it resumes. No other request is written over a drop that is to come: the
statement leaves the namespace out, since the erasure's second `reset` is later than
any it would have written. A namespace erasure waits what is left of 120 s since the
last fill start of its own namespaces, drops their partitions and then
deletes the namespace's state rows. A write, a move or a restore that an erasure
overtook deletes or retires its chunks and then reads the state again, not from its
cache, because its index rows went in first. Where the namespace's method is `hnsw` it
writes a `reset`. Where the namespace has no index, because the erasure deleted its
state rows or its method was turned off and the build has written `off`, it drops the
namespace's partitions of `chunk_vectors`, which no search reads and no build would
empty. It then
reads the state once more and writes a `reset` when the method was turned on while the
drop ran, or when the state cannot be read: the drop removed rows of that index. Where
the method was turned off and the build has not written `off` yet, it drops nothing: a
search that read the method as `hnsw` may still read the index, and the build's pass
drops the partitions once none does. It writes a `reset` there, so an index whose
method is turned on again before that drop is built again from an empty partition. A
reset
removes nothing `chunks` does not still hold. The
publication of an embedding rebuild writes a `reset` for every namespace whose method is
`hnsw`, after it empties the table.

**The index build.** One worker, `knowledge_vector_index`, runs every 60 s
(`server/knowledge/app/vector_index_build.py`). It is the only writer of the `build`
slot and the only one that copies a namespace's live chunks into `chunk_vectors`; a move
and a restore copy the rows of the chunks they make live. On
that table it issues the fill's `INSERT` and the erasure step's `DROP PARTITION ID`, and
nothing else: no row delete, no mutation and no `OPTIMIZE`. ClickHouse's own merges
build the graphs. A pass reads the state table once, one row per
namespace with every age computed by ClickHouse from its own clock. With no namespace
whose method is `hnsw` that read is the whole pass, and once an hour a read of the
table's partition metadata.

The worker runs one index engine that any source table can use
(`server/core/vectors/index/`). The engine takes an `IndexSpec`: a plane's index and
state tables, the state table's migration, its worker and its cap setting, read at
call time (`knowledge_vector_index_max_namespaces_per_org` for documents). It renders
every state statement for the spec's state table. The build reaches the plane through
a `Plane`: the spec, an `IndexStore` with the statements on the source and index tables
(`server/knowledge/store/vector_index.py` for documents), `BuildHooks` with the
erasure steps, the embedder's model and the worker's pass context, and the plane's
own rules: the rows of a fill statement, the spare keys of a search, the key's parse
and the dead-row bound.

A `build` row says `building`, `ready`, `failed` or `off`, and its `detail` names the
`reset`, the model and the width it is of. A namespace whose method is `hnsw` is built
from an empty partition when it has no build, when its build names another reset than
the newest, another model than the serving one or another width than the declared
index's, when a process below the state table's migration beat since the build was last
vouched for, when a key is in the partition twice, and when dead rows pass their bound.
A reset whose drop is still to come belongs to an erasure: the build waits for the
erasure's second `reset`. The steps, each resumed from the `build` row by whichever
process runs the next pass:

1. Write `building`, and nothing more in that turn.
2. Once 31 s have passed since that write and 120 s since the last fill start the row
   holds, drop every partition of the namespace. The 31 s are the state cache period
   and a candidate read's time limit: a search that read the `ready` row the write
   replaced may read the index that long, and a partition dropped sooner would answer
   it empty or half filled.
3. Fill: copy the namespace's live chunks of the serving model at the index's width, in
   batches of about 40,000 chunk rows along `source_uri`, with one
   `INSERT INTO loom.chunk_vectors SELECT … FROM loom.chunks` each that skips the keys
   the index holds. No vector passes through the server and the part is written
   without its graph. A batch ends on an address, and the statement carries a row
   limit of one batch, so a document with more chunks than a batch is copied by
   several statements over the same range before the cursor moves. Before each
   statement the worker reads the state again, which ends the walk on a newer reset or
   a changed method, and writes the cursor and the fill start.
4. Catch up: once the state cache period and a write's time limit (90 s under the
   defaults) have passed since the later of the method row and the drop, walk the
   namespace again and copy what a write left out, until one walk copies nothing. The
   `build` row holds the copied count a walk began with, so whether a walk copied rows
   is read from the row: a walk that a pass's budget cut, or that a pass ended in the
   middle of, goes on from its cursor in the next pass, and one whose row counts a
   copied row is followed by another from the first address. A fill's rows are added
   to the row at its next write, so the rows of a fill whose pass ended before that
   write are not counted: a walk whose every fill ended so reads as one that copied
   nothing. The walk also counts the index: for each batch of addresses the rows, the
   distinct keys and the dead rows, and after the last address that holds a chunk
   every row that follows. No statement counts a whole partition.
5. Wait for ClickHouse's merges to build the graphs. Each pass reads the partition's
   active parts from `system.parts` and computes the rescoring estimate, the rows a
   candidate read fetches at full precision: at most 2,560 from a part that holds a
   graph (sixteen for each of 160 candidates) and every row of a part that holds none.
   The build goes on when the estimate is under 40,000 rows.
6. Check, then write `ready`. Every key is in the partition once (the walk's rows
   equal its distinct keys); otherwise the build starts again. The graphs of every
   ready namespace and this one fit 80% of ClickHouse's
   `vector_similarity_index_cache_size`; otherwise the build is `failed` with
   `cache_too_small` and both figures, because a graph larger than the cache is loaded
   again by every read. Recall holds: 30 stored vectors of the namespace are searched
   through the candidate statement and by the exact scan of `chunks` without codes, the
   vector's own chunk left out, and recall@10 reaches 0.97; otherwise the build is
   `failed` with `recall_check_failed` and the value. The check reads what a search
   reads: of each vector's 160 candidates it keeps the 20 nearest keys that are not
   retired. Chunks at one distance from the vector, as the copies of one text under
   many addresses are, order by key in the candidates and in the exact scan, so a tie
   is broken the same way in both. Of more such chunks than a read has candidates the
   graph returns some and the exact scan names others, so the check compares the
   distances as well: an exact neighbour nearer than the farthest of them is found by
   its key, and any other kept key that is no farther than the farthest counts for one
   of the neighbours at that distance. The exact scan names a key once, at its nearest
   row: `chunks` can hold a key in two live rows, and the index holds it once. A check
   scores one sample, drawn when it starts. A pass whose budget runs out between two
   sampled vectors writes the keys still to search and what the others found into the
   `build` row, and the next pass goes on with those keys while the index holds every
   one of them; otherwise the check starts again with a new sample. `ready` is written
   only once every key of one sample was searched.

A build that failed the recall check is left as it is until a newer `reset`: the index
itself fell short. A build that failed for the cache takes its checks again on every
pass that has budget left at its turn, because the room the other namespaces' graphs
take and the size of the cache change with no reset of this namespace. A pass whose
budget an earlier turn used leaves the row as it is. While the graphs do not fit, the
row says `failed` with the figures of the last check and no search reads the index;
once they fit, the build goes on to the recall check. The check counts every ready
index of a namespace whose method is `hnsw`, one whose turn comes later in the pass
among them, and every index that has been ready and is catching up from a stale stamp:
that one keeps its graph and says `ready` again without the check. So of two indexes
that fit only apart the first to reach its checks is `ready` and the other `failed`.

A namespace with no live chunk of the serving model builds an empty, `ready` index.

**The candidate statement** reads `chunk_vectors` under `org`, `namespace IN` and
`embedding_model`, ordered by `cosineDistance(embedding, …)`, with
`vector_search_with_rescoring = 1`. Its `WHERE` holds partition-key columns only, so
ClickHouse filters nothing after the graph and cannot return a short page for a reason
the caller cannot see. The distance is exact: the graph's candidates are rescored from
the table's own full-precision column. A version listed in `chunk_supersessions` is
flagged in the select list, not filtered. The settings travel beside the statement
text: ClickHouse 26.4 refuses a bound parameter in a `SETTINGS` clause. On 26.4 and
26.11, with 6,000 synthetic 3,072-wide vectors merged into one part, the plan read the
`embedding_hnsw` index with the flag in the select list, and the recall check through
the graph returned 1.0.

The recall check reads the candidate statement as a subquery and keeps, in the outer
query, the nearest keys that are not retired, each once, without the sampled vector's
own chunk. The filter runs on the rows the statement returned, after its `LIMIT`: on
both releases, over 6,400 such vectors in one part, the plan kept the inner `LIMIT` of
160 and read the same index, and the outer query returned the keys the flagged rows
give in the same order.

The build's own reads search for a vector the index stores. They name it by its key,
and the statement takes the vector as a scalar subquery of `chunk_vectors`, which
ClickHouse evaluates before it reads the graph, so no stored vector passes through the
server. On both releases, over 6,000 vectors in one part, the plan of the candidate
statement and of the recall check's statement with that reference read the
`embedding_hnsw` index (137 of 375 granules). The subquery is an aggregate, so on a
table that holds no row of the key it gives an empty vector and ClickHouse can analyze
the statement there. A key that left the index since it was sampled fails the
statement at the first row it compares, because a stored vector and an empty one differ
in size, and the namespace's turn with it. The next pass counts the keys the check kept
that the index holds, and draws a new sample when one is gone.

**The stamp.** A `ready` row is written again on every pass that verified the index,
and a row written in the last ten minutes is what says the index is whole. It says so
of the reset, the model and the width it names, for a namespace whose method is `hnsw`.
A reset takes a version above every row of its slot, so one written while a pass counts
or checks, before that pass's `ready` row or after it, is newer than the reset the row
names: the row then vouches for nothing, and the next pass builds from an empty
partition, or waits while the reset is an erasure's with its drop to come. A `ready`
row written after the method was turned off stands beside a method that is not `hnsw`
until the pass drops the partitions and writes `off`. A pass verifies a fresh `ready`
row without reading the age of the `method` row, so the build relies on one rule of the
method's writer, `knowledge.vector_search_set`: every `method` row that says `hnsw` is
written after a `reset` of the namespace, never before its reset and never without one. The reset is then newer than
the one any `ready` row names, and no pass between the two rows finds the method `hnsw`
beside a row it would stamp. The rule covers two cases. A method set to `hnsw` again
before the drop finds an index that lacks the chunks written while the method was off.
A namespace erasure that deletes the state rows while a pass is at its checks leaves
that pass's `ready` row behind until the hourly sweep deletes it. With no `reset` row
left the namespace's newest reset reads as none, which is what the row of a build begun
before any reset names, so a `method` row written alone inside the ten minutes would
stand beside a row that vouches for a dropped partition. A pass
verifies a ready index in this order. A process below the state table's migration
writes chunks with no index row and erases without the partition drop, so while one is
live (`loom.instances`, which keeps a stopped process for an hour) the pass writes no
stamp, and an index it beat after is built again once it is gone. A row older than ten
minutes goes back to the catch-up walk before it says `ready` again. The
pass then reads the parts and the rescoring estimate and runs one candidate read with a
stored vector under a 60 s limit, which keeps the graph loaded on the replica it
reaches, and writes the row. A pass that cannot read the fleet, the state or the parts
writes no stamp, and neither does one that was stopped or whose process no longer
holds a fresh worker lease: it writes no `build` row and drops no partition.

A ready index is stamped by one pass and read at the start of the next, so the pass
deadline (420 s) and the interval together are shorter than a stamp stays fresh, by the
longest statement a turn may start. The indexes whose stamp is fresh take their turn
first. The fill (100 s), a count (120 s) and a read of the graph (60 s) each run under
their own limit in ClickHouse and in the server, whose client otherwise drops a
statement at its class deadline.

**The audit.** Once an hour a ready index is compared with `chunks`. Live chunks with
no index row are copied at once and counted in the row's `detail` (`missing`): the
count should be zero, and the audit bounds any hole to an hour. The count is of every
row the `build` row counted since the audit before it (step 4), so it holds what the
catch-up of an index whose stamp went stale copied in the walks before the one that
found nothing. Dead rows, index rows
whose chunk is no longer live, are counted (`dead`); the index is built again when they
pass 20% of the partition, or when any exists and the build has been ready for seven
days. A vector of a ready index therefore leaves the table within seven days of its
chunk being retired or deleted, and at once after an erasure's reset; a `failed` build
keeps its rows until a newer `reset` or until the method is turned off. The audit
counts the index as the catch-up walk does, one batch of addresses at a time. An audit
that finds nothing missing issues no insert.

**Turning off, and partitions with no owner.** For a namespace whose method is
`brute_force`, once the method row is 90 s old and no fill statement can still commit,
the pass drops the namespace's partitions and writes `off`. The 90 s are the state
cache period and a write's time limit, and never less than the 31 s a search that read
the method as `hnsw` may still read the index. Once an hour it drops the
partitions of every namespace that holds index rows and no `method` row, and deletes a
`build` row that has no `method` row beside it: what a build left that wrote after an
erasure deleted the namespace's state.

**Turning the index off for the deployment.**
`LOOM_KNOWLEDGE_VECTOR_INDEX_MAX_NAMESPACES_PER_ORG=0` is the switch, a live setting.
A process that has read it writes no index row and reads no index, whatever a `method`
row says, and `hnsw` is refused. The index build then takes each namespace whose
method is `hnsw` in two turns. The first writes a `building` row, which vouches for
nothing, so a search in a process that has not read the setting yet stops reading the
index within its cache period. The second, once that row is 90 s old and no fill
statement can still commit, drops the namespace's partitions and writes `off`. The
`method` rows stay. A process that had not read the setting can write an index row
after the drop, so the hourly pass drops the partitions of these namespaces again
while the setting is 0. With the setting above 0 again the build finds `off` beside
`hnsw` and builds each index from an empty partition.

**Times.** Every time in a `build` row's `detail` (`started_at`, `dropped_at`,
`fill_started_at`, `ready_at`, `audited_at`) is written by ClickHouse from its own clock
in the statement that inserts the row, and that statement carries over the times of the
row it replaces, which it reads with sequential consistency. A fill start is therefore
the time of the replica that ran the insert, and no writer loses a fill start another
copy of the worker stamped. Two passes that overlap are harmless: the fill copies only
rows the index lacks, a drop of an empty partition does nothing, and a row two fills
both inserted fails the uniqueness check.

| Bound                                          | Value                    | Where                                  |
| ---------------------------------------------- | ------------------------ | -------------------------------------- |
| the wait from a fill start to a drop           | 120 s                    | `FILL_TIME_LIMIT_SECONDS`              |
| the wait from a build's begin to its drop      | 31 s                     | `SEARCH_HOLD_SECONDS`                  |
| a fill statement's own time limit              | 100 s                    | `FILL_COMMIT_MARGIN_SECONDS`           |
| rows one fill statement copies                 | at most 40,000           | `FILL_BATCH_ROWS`                      |
| rescoring estimate under which a build goes on | 40,000 rows              | `RESCORING_BOUND_ROWS`                 |
| recall@10 a build must reach                   | 0.97                     | `RECALL_FLOOR`                         |
| stamp freshness                                | 10 minutes               | `STAMP_FRESH_SECONDS`                  |
| audit                                          | hourly                   | `AUDIT_SECONDS`                        |
| dead rows that start a build                   | 20%, or any after 7 days | `DEAD_ROWS_SHARE`, `DEAD_ROWS_SECONDS` |
| share of the index cache the graphs may fill   | 80%                      | `INDEX_CACHE_SHARE`                    |
| work a pass starts                             | in its first 100 s       | `PASS_BUDGET_SECONDS`                  |
| pass deadline                                  | 420 s                    | `MAX_PASS_SECONDS`                     |

The constants are in `server/core/vectors/index/domain.py` and the build's module; the
batch size, the spare keys and the dead-row bound are the document index's, in
`server/knowledge/domain/vector_index.py`.
The batch size, the rescoring bound and the recall floor are provisional until they are
measured on a corpus of production size.

### A search through the index

The vector leg of a document search (`hybrid_search` in
`server/knowledge/app/search.py`) reads a namespace's index under rules that keep the
answer what the scan would give, or say that it is not. The index proposes keys with
exact distances, `chunks` decides what is returned, and a search the index cannot
answer in full is answered by the scan, with the reason in the answer. The lexical and
exact-key legs, the access-mirror passes and the Postgres authority's filter after the
statement read `chunks` and never the index.

**Which index is read.** The state a search decides on is the org's state rows, each
namespace's ages computed by ClickHouse's clock, and the age of the newest beat of a
process below the state table's migration. A process reads the beat once for every org
and each org's rows once beside it, and keeps them 30 s
(`state.verified_states`): the rows are dropped with the beat, so no
search decides on a state older than that. The rows are read with sequential
consistency, so a `building` row or a `reset` another replica took before the read is
in it, which is what the 31 s wait before a drop relies on. Under the Postgres authority
the rows and their ages are Postgres's, and a read sees every write committed before it.
The read is only for an org that has a namespace whose method is `hnsw`: any other
search costs the state read a write already shares. The rule is one function,
`IndexState.refusal` (`server/core/vectors/index/domain.py`): the method is `hnsw`; the
`build` row says `ready` and names the newest reset, the request's model and the query
vector's width, with no erasure's drop to come; and the row was written in the last ten
minutes and after that beat. The ages grow with the time since the read, so a stamp that
goes stale inside the cache period stops being trusted then. A state or a fleet that the
search cannot read is no index.

**Which request reads one.** A request with a filter does not: `tags`,
`since_seconds`, the document's date, `uri_prefix`, `session_ids`, `source_classes`,
`formats`, `block_types`, `match: "all"`, `contains` and the read of shared documents
only. ClickHouse applies such
a filter to the rows the graph returned, which gives a short page of the wrong rows,
and a source prefix is a sort-key range, for which it scans the surviving ranges and
does not open the graph. The set is closed by construction: a request is filtered when
`search._filters` returns any predicate, and the keyed read below applies the leg's
whole `WHERE`, so a filter added later is scanned until this read is taught it. The
copies of an assigned source that are withheld are left out by such a filter, so a
namespace that holds a withheld source is scanned while it does. A
request that sends `brute_force` scans. So does one whose candidate count,
`max(60, 8 × LIMIT)` for the vector statement's `LIMIT`, passes 1,000: above it
ClickHouse scans the partition and does not say so. And so does one whose indexes'
rescoring estimates reach the rescoring bound. The build records each estimate for a
read of 160 candidates, and ClickHouse rescores a granule for each candidate, so the
search multiplies the sum by its own candidate count over 160: 2.25 times at the
default hybrid leg of 360 candidates, 6.25 times at 1,000. The product is exact for a
part whose graph caps the count and high for a part with no graph, so it errs towards
the scan.

**The read** is two statements for the request's indexed namespaces, beside the scan
of its other namespaces:

1. The candidate statement, with `LIMIT` the candidate count,
   `hnsw_candidate_list_size_for_search = max(256, count)` and a one-second limit in
   ClickHouse and in the server.
2. In the server: the rows flagged retired and a key's second row are dropped, and the
   nearest `LIMIT + 10` keys are kept. ClickHouse returns the candidates nearest
   first, so this is one pass over at most 1,000 short rows. The statement cannot do
   it: the page's completeness below needs the count of rows the graph returned, and a
   filter or a `LIMIT BY` beside the graph read is the shape ClickHouse scans for.
3. The keyed read of `chunks` (`source_candidates.chunks_at`, 64 keys a statement):
   the hit columns under the leg's own scope, which is the org, these namespaces, the
   model, `embedding_dim > 0` and the live-chunk predicate, at exactly those keys.
4. Each row takes its distance from step 1; the rows are ordered by distance, then by
   key, and cut to `LIMIT`.

The page is whole when it holds `LIMIT` rows, or when the candidate statement returned
fewer rows than it was asked for and every unflagged key was read. When `LIMIT` live
rows are among the nearest candidates, every live chunk nearer than the last of them
is among those candidates too, so an index row whose chunk was retired or deleted
costs a spare key or a fallback and never a silent miss. A candidate statement that
returns fewer rows than it was asked for, and fewer than the builds counted when they
last vouched for the indexes (`rows` in each `build` row's `detail`), is no page:
`chunk_vectors` loses rows only by a partition drop, so such an index is empty or being
filled again. Otherwise, and when either
statement fails or passes its limit, the scan runs for those namespaces and the process
leaves their indexes alone for 30 s. The two lists merge by distance: both tables
store a chunk's vector as `Array(BFloat16)`, so both statements compute the same
cosine distance for a key.

Tenant isolation does not rest on the index. The candidate statement is scoped by the
token's org and the namespaces the gate admitted, both partition-key columns, and the
keyed read applies the leg's scope again on `chunks`: only its rows are returned. A
wrong or stale index row can cost recall or a fallback; it cannot add a row.

| The namespace's method is `hnsw` and                              | Ranked by   | `vector_index_skipped` | `degraded` |
| ----------------------------------------------------------------- | ----------- | ---------------------- | ---------- |
| the build is not `ready`, or is of another reset, model or width  | brute force | `building`             | no         |
| the indexes' rescoring estimates reach the bound                  | brute force | `merging`              | no         |
| the request is filtered, or a source of the namespace is withheld | brute force | `filtered`             | no         |
| the vector statement's `LIMIT` is over 125                        | brute force | `page_size`            | no         |
| the request sent `brute_force`                                    | brute force | `requested`            | no         |
| the stamp is stale or older than a beat below the migration       | brute force | `unverified`           | note       |
| the search's read of the state or of the fleet fails              | brute force | `unverified`           | note       |
| a statement failed or passed its limit, or the page is not whole  | brute force | `failed`               | note       |
| this process saw such a failure in the last 30 s                  | brute force | `failed`               | note       |
| both statements returned a whole page                             | the index   | none                   | no         |

When the state read a write shares (`state.indexed_namespaces`) fails, no
namespace is known to have an index: the search scans and names none in
`vector_index_skipped`.

`knowledge.search` answers `vector_methods` (`brute_force`, `hnsw` or both across a
request's namespaces) and `vector_index_skipped`, from a record the leg keeps for the
request (`vector_index_read.reporting`). The record is by namespace, and a later leg
over a namespace replaces the earlier one: a search that fetches a deeper page of the
same namespaces serves that page alone. The note is
`knowledge: vector_index_fallback (<reason>)`, recorded without counting against a
provider: one namespace's index does not mark the deployment. Another caller of the
leg gets the same read and keeps no record. A graph that is not loaded on the replica
a search reaches can pass the one-second limit once: the search is answered by the
scan, and the build's own read, under its 60 s limit, loads the graph. A process one
release behind scans every namespace and names `brute_force` in `ignored_args`.

| Bound                                  | Value          | Where                                   |
| -------------------------------------- | -------------- | --------------------------------------- |
| candidates for each row of the page    | 8, at least 60 | `CANDIDATES_PER_ROW`, `CANDIDATE_FLOOR` |
| candidates above which a request scans | 1,000          | `CANDIDATE_CEILING`                     |
| spare keys the keyed read takes        | 10             | `CANDIDATE_SPARE_KEYS`                  |
| the candidate statement's time limit   | 1 s            | `SEARCH_READ_SECONDS`                   |
| how long a failed index is left alone  | 30 s           | `INDEX_SKIP_SECONDS`                    |

The candidates for each row and the spare keys are provisional, as the rescoring bound
is.

A `vector_similarity` index is one HNSW graph per part. It does not fit the reads of the
memory, code and conversation tables, for four reasons. Unless a paragraph says otherwise, the figures come from ClickHouse 26.9
with 1M synthetic 1536-dimension vectors in tables shaped like `memory_embeddings` (its
sort key, `ReplacingMergeTree`, `index_granularity = 256`, one merged part per
partition), an index built as
`vector_similarity('hnsw', 'cosineDistance', 1536, 'bf16', 16, 128)`, and 30 queries per
filter; the command is in `bench/vector_index_vs_exact.py`.

**A tenant read never uses it.** ClickHouse searches the graph only when the primary-key
condition keeps every granule of the part. Every Loom vector read filters on
`(org, namespace)`, the prefix of every vector table's sort key. In every vector table
but `chunk_vectors` a part holds many tenants (`memory_embeddings` is
partitioned by month), so the read takes the tenant's granules and sorts them exactly: no index search
runs (`ProfileEvents['USearchSearchCount'] = 0`) and the read costs what the plain table
costs.
MiB read and p50 per query, every read under `FINAL`:

| Tenant share | Rows | Exact scan        | With the index    | Codes-first, LIMIT 60 |
| ------------ | ---- | ----------------- | ----------------- | --------------------- |
| 50%          | 500k | 1,478 MiB, 141 ms | 1,478 MiB, 140 ms | 134 MiB, 55 ms        |
| 10%          | 100k | 295 MiB, 491 ms   | 295 MiB, 476 ms   | 49 MiB, 44 ms         |
| 1%           | 10k  | 30 MiB, 57 ms     | 30 MiB, 55 ms     | 21 MiB, 18 ms         |
| 0.1%         | 1k   | 3.2 MiB, 12 ms    | 3.2 MiB, 13 ms    | 3.4 MiB, 9 ms         |

Compare the bytes: the 10% tenant's read was slower than the 50% tenant's in both runs,
so the milliseconds do not rank by size. The `vector_search_filter_strategy`,
`vector_search_index_fetch_multiplier` and `hnsw_candidate_list_size_for_search`
settings change nothing here: the index is never opened. The codes-first column reads
the fact leg's 60 rows at codes multiplier 1 (the leg's default is 3); recall@10 of those
60 rows against the exact top 10 was 0.95-1.00.

**Where it does run, a selective filter loses recall.** With a predicate outside the sort
key the graph runs first and the predicate drops its candidates afterwards. recall@10
against the exact answer, by `vector_search_index_fetch_multiplier`:

| Rows the filter admits | x1    | x10   | x100  |
| ---------------------- | ----- | ----- | ----- |
| all                    | 0.783 | 0.783 | 0.783 |
| 10%                    | 0.200 | 0.820 | 0.933 |
| 1%                     | 0.080 | 0.163 | 0.723 |

The unfiltered row is this graph's own recall on this data at
`hnsw_candidate_list_size_for_search = 256` (0.847 at 1024). A partition per tenant
makes the index run for tenant reads: the 50% tenant's read under `FINAL` then takes
76 ms instead of 141 ms, at recall@10 0.757, and the 10% and 1% tenants get 0.747 and
0.843. A partition per namespace is not a layout a table with thousands of namespaces can
hold, which rules it out for `memory_embeddings` and `code_chunks`.

**Under `FINAL` it serves superseded versions.** The graph returns rows of every version
before `FINAL` collapses them, so a key's newest version or tombstone loses to an older
row. `bench/ann_final_staleness.py` (30k keys, 3 versions each, 18 parts, 128
dimensions, 5 queries) on 26.9: recall@10 0.38 with 6.2 of 10 rows stale, against 1.00
and none for the `prefilter` arm, which leaves the index unused. Its `reread` arm, which
takes candidate keys from the graph and reads them again under `FINAL` with skip indexes
off, removes the stale rows (recall 0.90-0.98) and takes twice as long as `prefilter`
(37-39 ms against 20 ms), so the index then costs more than the scan it replaces.

**It doubles storage and slows writes.** The graph took 2.27 GiB beside 2.25 GiB of table
data. Copying the 1M rows into the indexed table took 135-166 s over two runs, against
17-51 s into a coded table without an index. With
`exclude_materialize_skip_indexes_on_merge` naming the index, a merged part carries no
graph at all; without it every merge rebuilds the graph. A graph also has to stay
in the vector similarity index cache, or a read loads it from disk. On this server
(`vector_similarity_index_cache_size` 5 GiB, `SLRU`), once the partitioned table's
graphs had been loaded, all 30 reads of the single-part graph missed the cache
(`VectorSimilarityIndexCacheMisses`), reloaded it and took 4.8 s instead of 9 ms.

The codes-first read is what cuts a large namespace's scan instead: at 100k rows and
more it reads 6-11x fewer bytes than the exact scan, inside the tenant's granules and
under `FINAL`. An index becomes worth revisiting when ClickHouse searches it within the
primary-key ranges a read selects and resolves versions under `FINAL`.

### The memory vector index

`memory_vectors` is the index table of `memory_embeddings`, with its state in
`memory_vector_state` (`server/memory/domain/vector_index.py`). It is built and verified,
and no search reads it yet. It shares the document index's build, its state slots and
its checks (`server/core/vectors/index/`); what differs is below.

**One partition per `(org, namespace, embedding_model, scope)`.** A search reads either a
namespace's private rows or its shared rows, so each scope has its own graph. A row is
the 6-tuple `(scope, agent, user_id, session_id, memory_key, version)`, its `created_at`
and a copy of its vector. Every version is its own row, so the table needs no `FINAL`.

**The row predicate.** A row goes in for a `memory_embeddings` version that has no
tombstone, a status an unfiltered search serves, a type it reads, and the model and the
width the namespace's `build` row names. A stub (no vector yet) gets none. The index
rows of a batch are inserted before the batch itself, in blocks of at most 100
partitions, at the three statements that insert search documents, from the state of
each org read before the write takes any lock
(`tests/unit/test_memory_vector_insert_sites.py`). A failed index insert fails the
write before any search document goes in.

**Dead rows and their bound.** An index row that is not the servable head of its key is
dead: a revised version, the version under a tombstone, a key the store no longer
holds. The audit counts them one batch of keys at a time. The index is built again from
an empty partition when it holds more dead rows than live ones, or a key twice. There
is no age bound: a dead row is the vector of a version `memory_embeddings` still holds,
so it holds nothing its source does not. A namespace rebuilds after about as many
indexed revisions as it holds heads.

**How content leaves.** A row leaves `memory_embeddings` in one of four ways, and its
copy follows each (`tests/unit/test_memory_vector_delete_sites.py`):

- The user and namespace erasure sagas drop the partitions in the step
  `memory_vectors.drop`, by the two-reset drop of `chunk_vectors.drop`. A user erasure
  drops every namespace that holds a row of the user in the index or in `memory`: a
  summary or a shared copy of the user's memories is a search document of another
  identity in those namespaces.
- A redaction and the refusal cleanup of an orphan vector delete rows and then write a
  `purge` row. The build's next audit builds the index again when a purge row is newer
  than the build's start, so a deleted version leaves the index within one audit
  period plus the rebuild, and requests that pile up before an audit cost one rebuild.
  A failed index, which is never audited, is built again for such a row once its build
  is an audit period old. A namespace with no `method` row in the writer's cached
  state takes no purge row: no writer copies a row into it.
  No search serves a deleted version meanwhile: a search takes its rows from
  `memory_embeddings`. The start, not the drop, is the line, because a write may copy a
  vector between the drop and the row that stamps it.
- The decision purge (`decision_purge.delete_embeddings`) deletes a purged decision's
  rows and then joins the namespace's purge window, or writes a `purge` row when its
  caller asks for the copies to go now. The first windowed request writes a `purge_due`
  row whose `due_at` is 12 hours later (`PURGE_WINDOW_SECONDS`), or the caller's
  `due_by` when that is sooner; a later request writes nothing while a window newer
  than the build's start closes in time, or a `purge` row is pending. A request that
  cannot read the state writes a `purge` row, so a window that closed unanswered is never
  moved later. The first audit after `due_at` builds the index again, once for every
  purge of the window, so a copy leaves at worst about 13.5 hours after its request: the
  window, an audit period and the rebuild. The document purge joins the window of
  `chunk_vector_state` the same way; under the Postgres authority its `purge` and
  `purge_due` rows are Postgres's, which the build's audit reads.
- The retention TTL of `memory_embeddings` has a twin on `memory_vectors`, with the same
  window, the same namespace overrides and no warm tier, so the graphs stay on the hot
  volume. An index row carries its source row's retention stamps. Under the Postgres
  authority neither table has a TTL.

A tombstone keeps the row's version and its vector in `memory_embeddings`, so it needs
no change in the index: the audit counts the copy dead.

**Which namespaces get an index.** The worker `memory_vector_index` counts every
namespace's `memory_embeddings` rows once an hour and gives the largest of each org by
rows with no tombstone, at or above `memory_vector_index_min_rows` of them, an index, up
to `memory_vector_index_max_namespaces_per_org` (0, the default, turns the index off and
drops every partition). A namespace keeps its index down to half the floor, so the
choice does not flap. An erasure deletes every row, so an erased namespace counts none.
The selection writes nothing while a process below the index's migration is live: such a
process writes search documents with no index row. A failed count is tried again an hour
later, and the build runs either way. The partitions are bounded by the cap times the
orgs times the two scopes, and the build's cache check sums the graphs of both index
tables, which share ClickHouse's index cache.

## Text indexes and lexical search

| Table             | Index                        | Indexed expression   | Tokenizer         |
| ----------------- | ---------------------------- | -------------------- | ----------------- |
| `chunks`          | `content_text`               | `content_lc`         | `splitByNonAlpha` |
| `chunks`          | `context_text`               | `context_lc`         | `splitByNonAlpha` |
| `code_chunks`     | `idx_code_chunks_content_ng` | `lower(content)`     | `ngrams(3)`       |
| `code_chunks`     | `idx_code_chunks_lexemes`    | `lexemes`            | `splitByNonAlpha` |
| `conversations`   | `content_text`               | `lowerUTF8(content)` | `splitByNonAlpha` |
| `memory_evidence` | `content_lc_text`            | `content_lc`         | `splitByNonAlpha` |

All six use `GRANULARITY 100000000`: one granule per part, a per-part posting list.

The `conversations` index serves `conversation.search`'s words ranking
(`server/knowledge/store/session_lexical.py`). It is on the expression `lowerUTF8(content)`,
so every predicate spells that expression: `hasAnyTokens(lowerUTF8(content), …)` keeps
the turns holding any of the query's rare words, `hasAllTokens` those holding all of its
words or a phrase's words, and `match(lowerUTF8(content), …)` then checks the phrase. The
ranking reads with `query_plan_direct_read_from_text_index = 0`, since it also reads the
text it scores; the per-partition count of the candidate cap reads with it on, from the
index alone. `memory_evidence.content_lc_text` indexes the kept evidence turns the same way.
Parts written before an index existed are read by scan until
`scripts/ops/materialize_partitions.py` builds it
([upgrades](../operations/upgrades.md#session-searchs-word-indexes-and-statistics)).

The words ranking scores with `loom.session_term_freq`, an `AggregatingMergeTree` keyed
`(org, namespace, corpus, term_hash, month)` that two views fill on insert: per namespace,
corpus (recorded conversations, kept evidence) and month, a `uniqCombined64(12)` state of
the distinct turns holding each term, and on term 0 the turn count and summed length. A
term is keyed by its `cityHash64`, so the table holds no words. `uniqCombined64(12)` is
exact while small and then a fixed 3 KiB sketch with about 1.6% relative error, which
moves an IDF by about 0.016; `uniqExact` would hold every turn key of a namespace of
billions of turns. A search sums only the months inside the namespace's retention window
and caches each answer for `LOOM_KNOWLEDGE_BM25_CORPUS_TTL_S` seconds, as the chunk
statistics below are.

`memory_embeddings` carries no text index: the lexical legs OR `content_excerpt_lc`,
`content_excerpt_stem` and `content_excerpt_lemma` together, with a `memory_key` or cosine
disjunct, so an index on one of them would keep every granule. `hasAnyTokens` and
`hasAllTokens` run on the lowercase columns after the key prefix narrows the read.
`memory_embeddings` also has `content_excerpt_stem` (`MATERIALIZED`, `stem(…, 'en')`) and
`content_excerpt_lemma`, filled by `build_embedding_row` with the query side's lemmatizer,
so no server-side dictionary is needed. The lexical legs match lowercase, stem and lemma
forms; `bm25_hybrid` computes Okapi BM25 in SQL from the statistics tables.

`memory.search`'s query spelling (`server/memory/store/query_spellings.py`) reads
`memory_spelling_freq`: per org, namespace, lowercase word and spelling, a
`uniqCombined(14)` state over the identities of the served rows whose excerpt writes that
spelling as a whole word of four or more letters. A whole-namespace lookup is one read by
the key prefix `(org, namespace, word)` that merges each spelling's states, so its cost
follows the spellings of the query's words and not the rows of the namespace. A state counts
a key once however often it is folded: every version of a key inserts its search row again,
and the late-row fold (`bm25_stats.index_late_rows`) can read a row the refresh already
folded. Like the BM25 statistics, the counts keep rows that left the read set until `loom
lexical-stats-rebuild` folds the namespace again, and a user erasure folds the user's
namespaces again. The roll-up has no user or session column, so a narrowed lookup counts the
caller's own rows of `memory_embeddings` instead.

`knowledge.search` ranks its lexical leg with three numbers for each namespace it reads:
the count of live chunks, their mean length, and each query term's document frequency.
The count and the mean are one aggregate over `loom.chunks.doc_len`, which reads no
text. `doc_len` is a `MATERIALIZED` column: the number of `splitByNonAlpha` runs of the
chunk's lower-cased context and text, the length the ranked statement scores with.
ClickHouse computes it on every insert, whichever build sent the row, and a copy made
with `SELECT *` (a moved document, a rebuilt vector column) computes it again. A part
written before the column existed computes it on read, from the two text columns, until
a merge writes it. The document frequencies are merged from the `chunk_term_freq`
states.

Each server process caches a namespace's count and mean length, and each term's
document frequency in a namespace, for `LOOM_KNOWLEDGE_BM25_CORPUS_TTL_S` seconds. The
count and the mean are read when the namespace is first searched and a frequency when
its term is first used, so on a corpus that is changing each number is at most one such
period old and their ages differ by up to it. A frequency above the count it is scored
against counts as the count, so a term's weight stays positive: it scores as a term found
in every chunk. The frequencies keep superseded chunks until `loom lexical-stats-rebuild`
runs, so after deletes a common term can hold that weight for longer than the period. A
namespace with no chunk is not cached: the search after its first upload reads it again.
The cache is bounded, the oldest entries leave first, and it holds nothing another replica
needs: a process that restarts reads the numbers again.

The frequency cache keeps 50,000 entries, one for each namespace and term. A search with
more pairs of namespace and term than that, such as six terms over 10,000 namespaces,
would push out its own entries, so it is not cached: its frequencies are summed in
ClickHouse on each search, in one statement that returns one row a term. A term longer
than 64 characters is not cached either and is read on each search.

The `code_chunks` 3-gram index answers substring grep: it narrows granules and the exact
`position()` or `match()` predicate decides. The query must carry a
`lower(content) LIKE '%…%'` guard; a literal under three characters cannot use it.

Skip indexes prune the rest: `bloom_filter` on `tags`, `entities`, `files`, `concepts`,
`memory_id`, `content_sha256`; `ngrambf_v1` on `memory_key` and code symbol names; `minmax`
on `valid_to`, `invalid_at`, `version`, `embedding_dim`; `set` on `status` and
`memory_type`.

### Rank, then read rows

The ranked lexical leg of `knowledge.search` sends a ranking statement and a row read,
and a third statement only when a tie group runs past the ranked rows. A namespace whose
[postings](#postings) are complete is ranked from them, and any other from the chunks'
text. Both rankings score with one BM25 expression, the same idfs and the same mean
length, so a chunk's score has the same bits under either.

**The text ranking** reads the two lower-case text columns, the key columns and the columns
the request filters on. It splits a chunk's context and text once into `words`, keeps
the chunks in which a query token has a positive count (`hasAny(words, tokens)`),
scores them with BM25 and returns the first `2 × top_k` keys by score, then key: the
key `(namespace, source_uri, chunk_idx, doc_version)`, the score and the score's 64
bits. `chunks` is a plain MergeTree, so one key can hold several rows: `LIMIT 1 BY` the
key, after the order, keeps the best-scored row of each, and a key takes one place.
With a `LIMIT BY` between the order and the limit ClickHouse sorts every candidate and
not the first `2 × top_k`, so the statement's memory grows with the candidates of the
query's words, by one key and one score for each.
It names no vector, no `content` and no text-index function. A candidate is
decided on the words the score counts, so no candidate scores 0: the text indexes'
tokenizer splits at `~` and at control bytes, where the `splitByNonAlpha` function the
score uses does not. The search ordered by date is the read of `chunks` that uses the
two text indexes.

**The row read** fetches the hit's columns and `cosineDistance(embedding, query)` at
exact keys, at most 64 a statement, under the same filters as the ranking. It returns
one row of each key (`LIMIT 1 BY` the key), so a key that holds several rows takes no
other key's place under the statement's limit. It decides
what is returned: a chunk retired between the two statements returns no row and is
dropped, and no other version stands in. Each key reads the granule that holds it, so
the vectors read are bounded by the page and not by the namespace.

**The page rule** says which keys are read. Two rows tie when their score bits are
equal, and ties are ordered by distance, which the ranking does not read. With `G` the
returned rows that share the score of the row at position `top_k`:

1. The row after position `top_k` has another score, or there is none: the page is the
   first `top_k` keys.
2. The cut splits `G`, and `G` ends inside the returned rows: the rows of `G` are read
   as well, and the nearest of them by `(distance, key)` fill its places.
3. `G` runs to the end of a full `2 × top_k` rows, so more of it may follow: one
   statement selects the candidates whose score has exactly those bits and orders them
   by the bare distance, with `LIMIT` the places `G` fills. That is the shape the
   codes-first scan serves ([query shape](#vector-storage)), so the order inside `G` is
   exact when `G` is no larger than that scan's short list and the short list's order
   otherwise; without the codes-first read the statement scans the group's full vectors
   and the order is exact. A `LIMIT 1 BY` between the order and the limit is not that
   shape, so this statement returns rows: a key that holds several rows among the
   nearest of `G` fills its places once, and the page is shorter by the repeats.

The hits return sorted by score descending, then distance, then key. Each ranked page
adds one to `loom.knowledge.lexical_tie_group` under `resolution`: `none` (case 1),
`rows` (case 2) or `shortlist` (case 3).

**The postings ranking** reads `chunk_terms` alone. It selects the rows of the query's
terms in the request's namespaces and groups them by `(version_id, chunk_idx)`:
`maxIf(term_count, term = …)` is each query term's count in the chunk, in the query's
order, `any(doc_len)` is the chunk's length, and the BM25 expression is the text
ranking's. It returns the first `2 × top_k` ids by score, then id, with the score and
its 64 bits. A term is one range of the primary key in each namespace, so the
statement reads about as many rows as the query's terms have postings, plus the
granules at the ends of each range in each part, and no column of `chunks`. A chunk has
a posting for a word exactly when the text ranking counts the word in it, so both
rankings hold the same candidates. A query token longer than 128 bytes has no posting,
and both rankings drop it. Retired versions are left out by
`version_id NOT IN (SELECT version_id FROM chunk_supersessions …)` over the namespaces'
retirements under the request's model, 8 bytes a retired version. `shared_only` is the
posting's `shared` flag, and a search without `include_hidden` reads only postings whose
`hidden` flag is 0, so a chunk whose text the original hid takes no place of the ranked
ids. Any other filter of the request (tags, a source prefix, dates,
a source whose copies are withheld) is a key set inside the statement:
`(version_id, chunk_idx) IN (SELECT sipHash64(namespace, source_uri, doc_version),
chunk_idx FROM chunks WHERE …)` under the request's whole scope, which reads the key
columns and the filter's columns of `chunks`: never its vectors, and its lower-case text
columns only for `match: "all"` and `contains`. A
source prefix narrows that key set to a key range of `chunks`; the postings read is
still the namespace's ranges of the query's terms.

**The key read** turns the ranked ids into keys: one statement reads the chunk rows
(`term = ''`) of those ids and returns `(namespace, source_uri, chunk_idx,
doc_version)` for each. The row read then runs at those keys under the request's scope,
as after the text ranking, and `chunks` decides what is returned: an id whose chunk is
stored under another model, was retired since the ranking, or is gone returns no row.
The tie group's statement (case 3) takes its candidates from the same aggregate with
`HAVING` the group's score bits, as an `IN` subquery on
`(sipHash64(namespace, source_uri, doc_version), chunk_idx)`.

**The windows.** The first window is `2 × top_k` ids. When every id the page needs has a
row, the page is decided from that window: one ranking, one key read and one row read.
Otherwise every id of the window is read and the ids without a row are skipped; while
the rows found do not decide a full page and the last window was full, the next window
is read after the last id of the one before, by keyset on
`(score bits, version_id, chunk_idx)`, twice as large each time. A search reads five
windows at most, `62 × top_k` ids. Past that the page is returned short,
`loom.knowledge.lexical_page_short` counts it and the answer lists
`knowledge: lexical_page_short` in `degraded`, outside provider health: it is a state of
the namespace's postings. The retired-version purge removes the postings of the versions
it deletes before their retirement rows ([deletes and mutations](#deletes-and-mutations)),
so a purged version is never ranked. A retention that drops chunks and a build that
predates the table leave postings: the ids of those versions are ranked and skipped
until the [postings fill](#postings) removes them, at most 500 versions of a namespace
every two minutes, and 1,000 a pass over the deployment. The text ranking is never sent
for a namespace ranked from postings.

**Which ranking.** A namespace is ranked from postings when its `terms` row says
`complete` ([state](#postings)), as the process's 30 s cache of the org's state holds
it, and it holds at least as many chunk rows of versions not retired as live chunks with
a vector. Both counts are read by the statement that reads the corpus statistics, once
per `LOOM_KNOWLEDGE_BM25_CORPUS_TTL_S`. The comparison is one-sided: chunk rows beyond
the chunks (a posting whose chunk is gone) rank ids the row read drops. A state that
cannot be read ranks from text. So does a search at a past time: the postings ranking
leaves out every version retired by now. A request over several namespaces ranks each
by its own ranking and merges the two pages by score, then distance, then key.
`loom.knowledge.lexical_rank` counts the namespaces ranked under `method`: `postings` or
`text`. The answer names the same methods in `lexical_methods`, and in
`tie_shortlisted_legs` the leg whose tie group at the page's cut was ordered through
the short list (case 3), when a chunk of that group is on the page served: of two
merged pages, the group of one can fall below the cut. The leg records its page for the
request, as the vector leg records its method.

**One version of an address.** A write stores a new version's chunks, and with them
their postings, before its document row and the retirement of the older version, so for
a moment both versions rank. Neither ranking decides which is served: the page passes
through the serving check ([knowledge search](storage-authority.md#knowledge-search)),
which keeps the head's version under the Postgres authority and, under the ClickHouse
authority, the passages of the highest `doc_version` of each `(namespace, source_uri)`
among the ranked hits. A newest-version term in the ranking and row-read statements is
not used: it costs every search, covers this leg alone, and returns no passage of an
address whose ranking ran before the new version's postings and whose row read ran after
them. The page is not built a second time when a row read comes back short either: that
adds statements and leaves the window open for a faster row read. A page whose ranking
ran before a replacement's postings and whose row read ran after the retirement holds no
passage of that document.

**A hybrid search reads rows after fusion.** In hybrid mode each leg returns
`max(3 × page, 20)` hits and fusion keeps a page of them, so the lexical leg of a hybrid
search (`rows_after_fusion` on the legs' query) sends no row read. Its hits are keys
and scores in the leg's order:

- A key whose score no other ranked key has is ordered by the score, and no column of
  it is read. Keys that share a score are ordered by distance: one read at their keys
  selects `cosineDistance(embedding, query)` and no text, for the groups inside the list
  and for a group the cut splits inside the ranked rows (case 2). A group ordered by its
  own statement (case 3) keeps the distances that statement returned.
- A namespace ranked from its postings still asks `chunks` which ranked keys the
  request's scope holds, by a read at the keys that selects no vector and no text.

Fusion scores by rank and orders by `(score DESC, distance, key)`
(`search.fuse_rrf`). A lexical hit that another leg returned takes that leg's row; one
no other leg returned stays without a row. When the page's cut falls inside a group of
equal fused scores, the distances its hits lack are read at their keys, alone. The
[serving check](storage-authority.md#knowledge-search) then judges the page, so a hit
it leaves out is never read. Last, the hit columns of the page's remaining lexical hits
are read at their keys, 64 a statement, under the request's whole scope and filters
(`LegPools.read` in `server/knowledge/app/search_legs.py`): the stored text is read
only for hits of the page, and a vector at most once a hit. The serving check judges
the page again once the rows hold their revisions. A hit whose row that read does not
return, or that the check then leaves out, gives its place to the next fused hit, which
the check judges before its row is read. The read runs three rounds at most, each one
read of rows and one judgement; a hit whose row is still unread after them leaves the
page, which is served short. A search of the lexical leg alone reads its
page's rows as described above. So does the lexical leg of a hybrid search over a
namespace with assigned sources: that search ranks its pools again beside the sources'
copies, by the distance of every pooled hit (`source_ranking.rank`).

**The exact-key leg** takes the same three steps over its own statements
(`lexical_leg.keys_page`). Its score is the number of the query's keys a chunk holds:

- The ranking keeps the chunks under the request's filters whose `keys` hold one of the
  query's (`hasAny`, which the `keys` bloom index prunes by granule) and returns the
  first `2 × top_k` keys by `length(arrayIntersect(keys, query keys))`, then key, one
  row a key. It reads `keys`, the key columns and the columns the request filters on:
  no vector and no text.
- The row read fetches the hit's columns, the exact distance and the keys matched at the
  page's keys, as above.
- The page rule is the one above, with that count in place of the score bits. In
  case 3 one statement keeps the chunks that hold exactly the group's count and orders
  them by the bare distance, with `LIMIT` the places the group fills. Its short list
  is 10 rows for each row of the leg's page, whatever part of the page the group
  fills, at least the codes-first read's own floor and at most 1,000 rows for each
  place the group fills, which is ClickHouse's largest multiplier: on 5,000 chunks of
  one key with vectors of 3,072 dimensions around five centres, the default
  multiplier of 3 kept 0.84 of the nearest 20, 6 kept 0.95 and 10 kept every one
  (`tests/integration/test_keys_leg_ch.py`).

A search sends one ranking and at most one group statement for the leg, whatever the
number of query keys. Each of its pages adds one to `loom.knowledge.keys_tie_group`
under the same `resolution`, and the answer names `keys` in `tie_shortlisted_legs` when
the leg's group was ordered through the short list. The leg's hits carry their rows in
a hybrid search too: most of its chunks tie on the count, and the distance that orders
them is read with the row.

**Two rankings.** The text ranking is the read of a namespace whose postings are not
complete: one that holds chunks stored before the table until the fill has written
their postings, and one that was reset. It can be removed once no namespace is searched
before it is `complete`.

### Postings

`chunk_terms` holds each chunk's term counts, one row a term, written by the
materialized view `chunk_terms_mv` inside the chunk's insert. The ranked lexical leg
ranks a namespace from it once the namespace's postings are complete
([above](#rank-then-read-rows)).

**The rows.** A chunk with text and a vector, in a namespace that is not an access
list's, writes one _term row_ for each distinct word of 3 to 128 bytes of its context
and text, split and lower-cased as the ranking splits them
(`splitByNonAlpha(lowerUTF8(…))`), and one _chunk row_ whose `term` is `''`. A term row
carries the word's count in the chunk (`term_count`), the chunk's length in words of
any length (`doc_len`), `shared`, 1 when the chunk's `user_id` is `-`, and the chunk's
`hidden` ([hidden text](living-documents.md#exclusion)). The chunk row
carries the chunk's `source_uri`, `doc_version` and `user_id`, which are empty on a
term row. It maps a posting's id back to the chunk's key, lets a user erasure find a
user's postings without `chunks`, and says that the chunk's postings exist. The columns
are not named `tf` and `dl`: the BM25 expression binds those names in its lambdas.

**The key** is `(org, namespace, term, version_id, chunk_idx)`: the rows of one term in
one namespace are one range, in the order of the chunks they belong to. `version_id` is
`sipHash64(namespace, source_uri, doc_version)`, 8 bytes in place of the address, and
`chunk_supersessions` materializes the same expression as `version_id`, so a retired
version is named by the id its postings carry. The expression is one SQL constant
(`server/knowledge/domain/chunk_terms.py`) beside the view's select, and
`tests/unit/test_chunk_terms_view.py` holds the migration to both. Two versions of one
namespace share an id with a probability of about `V² / 2⁶⁵` for `V` versions:
`3 × 10⁻⁸` at one million versions and `3 × 10⁻⁴` at one hundred million. Two versions
that share an id share their rows: for a chunk index both hold, the table keeps one
row a term and one chunk row. The key holds no embedding model: the table is a
`ReplacingMergeTree`, and a chunk written again under another model replaces its rows.
It has no TTL. A posting leaves when its chunk does.

**Partitions and granularity.** The table is partitioned by
`cityHash64(org, namespace) % 16`: sixteen partitions whatever the number of tenants, so
a mutation walks sixteen. A read that names `org` and `namespace IN (…)` is not pruned
by the hash (the partition condition of its plan is `true`); it skips the parts whose
minimum and maximum of `org` and `namespace` exclude it, and the primary key does the
rest. `index_granularity` is 1,024 and cannot be altered after the table is created. It
was chosen on 52.8 million posting rows of 300,000 synthetic chunks in one namespace,
with a BM25 aggregate over the rows of a six-word query's terms, grouped by
`(version_id, chunk_idx)`, for a query at the mean of the matched rows (600,815) and one
at the 95th percentile (1,123,272). CPU is the median of 15 interleaved runs, in
nanoseconds a matched row:

| `index_granularity` | One part, mean query | One part, p95 query | 47 parts, mean query | 47 parts, p95 query | Rows read by 1,000 keys of one term (one part, 47 parts) | Primary key and marks (one part) |
| ------------------- | -------------------- | ------------------- | -------------------- | ------------------- | -------------------------------------------------------- | -------------------------------- |
| 256                 | 608.9                | 352.3               | 910.7                | 584.9               | 176,128 and 187,904                                      | 2.2 MiB and 2.2 MiB              |
| 1,024               | 477.5                | 327.0               | 859.0                | 577.5               | 295,936 and 335,872                                      | 581 KiB and 580 KiB              |
| 8,192               | 429.2                | 315.3               | 858.0                | 537.4               | 303,104 and 770,048                                      | 74 KiB and 114 KiB               |

Averaged over the four cases, 8,192 is the cheapest, 1,024 costs 4.7% more and 256
costs 14.8% more; 1,024 is the smallest within a tenth of the cheapest. On one merged
part alone it costs 11.3% more than 8,192 for the mean query. On 47 unmerged parts,
8,192 reads 3,072,000 rows for the mean query's 600,815 matched rows, where 1,024 reads
883,712.

**The insert.** Both statements that insert into `chunks`, the typed insert and a
move's `INSERT … SELECT`, send `deduplicate_blocks_in_dependent_materialized_views = 1`
with their deduplication token (`mirrored_insert_settings`, `server/core/ch_writes.py`).
A retried block that `chunks` drops as a duplicate still reaches the view, and
`chunk_terms` deduplicates it within its own window: a retry completes a view write
that failed and stores no posting twice. A view write that ClickHouse refuses fails
the insert, after the chunk's part is committed, and the caller sees the error. The
view counts a word by its ordinal at its last occurrence, so every array it builds is
as long as the chunk's words. One insert of 20,000 synthetic chunks of about 175
terms each wrote 3.5 million posting rows; the view peaked at 611 MiB and added 10.5
CPU-seconds to the insert's 9.2. A chunk stored before the table existed has no
postings until the fill writes them. No statement updates the text of a stored chunk, so a posting never
describes a text its chunk no longer holds (`tests/unit/test_chunk_terms_writes.py`).

**Deletes** remove term rows first and chunk rows last, in two statements, and send the
second only once a count finds no term row left by the first, so a chunk row stays for
as long as a term row of its chunk is stored. The second names every row of the same
chunks, so it also removes the term rows of a chunk written after the count
([deletes and mutations](#deletes-and-mutations)).

**The fill.** The view writes the postings of a chunk inserted after it. One worker,
`knowledge_chunk_terms` (`server/knowledge/workers/chunk_terms.py`), writes the others,
says when a namespace's postings are complete, and removes the postings of chunks that
are gone. A pass starts 60 s after the last one ended, 10 s after one that stopped with
postings left to write (`LOOM_KNOWLEDGE_CHUNK_TERMS_BEHIND_INTERVAL_SECONDS`), and
starts no batch after its first 50 s. It keeps its state
in the `terms` row of the namespace ([the state table](#where-there-is-a-vector-index-and-why-not-elsewhere)): a namespace
with no row is not complete. A pass takes every namespace that holds a chunk of the
serving model the view would write, those with no row first, then those still filling,
then the complete ones, the largest first in each. With no such namespace, a pass is
one read. That read counts the chunks of every namespace, so it reads the columns the
view filters on of every chunk row of the deployment, once a pass, under the 120 s limit
of the sweep's reads; the pass deadline is 420 s, which covers that read, the 50 s, and
the count and the fill of the last batch at their limits.

A _sweep_ walks the namespace's chunks along `(source_uri, chunk_idx)`, 20,000 chunk
rows a batch. It counts the chunks of a batch the view would write, retired versions
included, that hold no chunk row. It compares them with the stored chunk rows of the
batch's versions alone, so the set a count builds does not grow with the namespace.
Only a batch that lacks some is filled, by one
`INSERT INTO loom.chunk_terms SELECT` of the view's own select over those chunks, under
`max_execution_time = 120`. No text passes through the process, and the statement sent
again writes nothing. Before each fill statement the worker writes the row with the
cursor and the fill's start, the clock of the replica that runs the insert. A sweep
that filled nothing is a clean check: the row says `complete`, no sooner than 120 s
after the last fill started, read from the row as it is then and not as the pass first
read it. A sweep that filled something leaves `filling`, and the next pass sweeps
again. A namespace written after the view is therefore complete after one sweep that
inserts nothing, and one written before it after two. A complete namespace is swept
again every hour, and at once when a process below the table's migration has sent a
heartbeat since its last check
([rolling upgrades](rolling-upgrades.md#the-rules)); what such a sweep fills
is counted as a hole. Two processes that sweep one namespace at once write the same
rows, which a merge makes one, and a stopped process resumes from the cursor. A pass
reads a namespace again before each `terms` row it writes, and writes none for a
namespace that holds no chunk and no row of either slot: a namespace erasure that ran
since the pass read its namespaces deleted them, and the row would stay after it.

At the end of a sweep the worker reads the version ids of the namespace's chunk rows
whose version holds no chunk the view would write, and keeps up to 500 in the row. It
deletes an id once a second read, at least 120 s later, still finds it: one statement
does not read `chunks` and `chunk_terms` at one instant, so a chunk written during a
read can show its postings and not its chunk. The deletes are those of
`delete_version_ids`, term rows first. A pass sends at most four of them, and none
while a mutation of the table is unfinished. This is how the postings leave of chunks
that a retention dropped or a build that deletes no posting removed.

A `terms_reset` row newer than the one the `terms` row names asks for the namespace's
postings again. `loom lexical-postings-reset --org <org> --namespace <ns>` writes that
row and deletes nothing; it refuses a namespace that holds no chunk and no postings,
whose row would stay after the namespace's erasure. The pass that reads it writes
`filling` and nothing else. A pass at
least 60 s later deletes the namespace's postings as a namespace erasure does and
sweeps from the start. A process stopped between the delete and the sweep finds the
same row and deletes again, and so does the pass after a delete that a chunk written
during it kept from removing every row.

**Reading the state.** One statement (`postings` in
`server/knowledge/store/chunk_terms.py`) answers, for a namespace or for every namespace
of an org, the `terms` row's state (`none` with no row), the time and the two counts of
its last check, the time of a reset the worker has not deleted for yet, and the two
counts a search compares ([which ranking](#rank-then-read-rows)): the namespace's chunk
rows of the versions not retired, and its rankable chunks, the live chunks with text
and a vector under the serving model. Both are built from the fragments the search's
corpus read is built from, so the two statements count alike; this one leaves out an
access list's namespace, which holds no postings and is never complete, and also
answers a namespace that holds no chunk. The check's time is answered only from a row
that holds the check's counts: the row of a sweep under way or of a reset keeps the
time and not the counts, and reads as no check. It reads the key columns of the chunk
rows and the filter columns of `chunks` with the length of each text, and no text.
`knowledge.inspect` returns it as `postings` and reports `lexical_ranks_from_text` for
a namespace of more than 100,000 rankable chunks that a search ranks from text: the
rule is one function (`text_ranking_reason` in
`server/knowledge/domain/chunk_terms.py`) that the search and the report both call, and
the finding says which of its two reasons holds. The report reads the state and the
counts at each call and the search keeps them, the state for 30 s and the counts for
the corpus statistics' time to live, so the search can follow the report by that long.
`loom lexical-postings-status --org <org>` prints a line a namespace, the largest
first, under the 120 s limit of the sweep's reads. The chunk rows are fewer than the
rankable chunks while a fill runs, and more by the postings of chunks search no longer
ranks: those of a chunk that is gone until the fill removes them, those of another
embedding model, those of a superseded version until it is retired, and a row a second
fill wrote until a merge.

A part of `chunks` written before `doc_len` computes the length at each read. When an
active part stores no `doc_len` and the table has no unfinished mutation, a pass sends
`ALTER TABLE loom.chunks MATERIALIZE COLUMN doc_len` once and does not wait for it.

**The fill and an erasure.** A fill statement that read a chunk before `chunks.supersede`
stamped or deleted it could write the chunk's postings after the erasure deleted them. The
`chunk_terms.erase` step therefore reads the newest fill start in the `terms` rows of its
scope, the named namespaces or every namespace of the org for a user, and waits what is left
of 130 s since then before it deletes: the statement's 120 s limit, 5 s between the row's
write and the statement's start, and 5 s for ClickHouse to stop the statement. The statement
holds itself to that start: it carries ClickHouse's clock as the worker read it before it
wrote the row, plus 5 s, and refuses to start later. One that would start later, sent again
after a network error or held behind other statements, writes nothing, and the next pass
fills the batch from the cursor. Under the Postgres authority the row's fill start is
Postgres's clock and the step reads its age by Postgres's clock, so each bound compares
times of one clock, and the row is written after the read that bounds the statement. A fill
statement that starts after `chunks.supersede` ended reads no erased chunk: its select skips
a stamped chunk as the view does. `tests/integration/test_chunk_terms_worker_ch.py` runs an
erasure against a fill whose rows land late.

Filling 300,000 chunks of one namespace, 439 MB of text, took 15 fill statements that
wrote 65.0 million rows in 149 s and 166 CPU-seconds, the longest 11 s, with a peak of
778 MiB. The check that follows, 15 counts over the columns the view filters on and the
namespace's chunk rows, 16 reads of a batch's end and one read of the orphans, took
1.0 s with a peak of 14 MiB. At that size the versions of a batch lie in every granule
of the namespace's chunk rows, so a count reads all of them; it reads fewer once they
fill more granules than a batch has versions. The read of every namespace took 41 ms
on that table: it read 300,000 rows and 5.4 MB, the filter's columns and the size of
each text, not the text.

## Deletes and mutations

Loom deletes memory by writing a tombstone version (`tombstoned_at` set, every other column
carried). It is visible to the next `FINAL` read, keeps prior versions in `memory_versions`.
Only automatic retirement without permanent refusal has a restore window. Physical removal
is for erasure, documents removed for privacy and the decisions mined from them, stale
vector caches, runner state, the supersession rows `knowledge.restore` removes, the retired
chunk versions of imported documents, and an instance transfer's stored bundle and older
versions.

- **`knowledge.restore`** runs a lightweight `DELETE FROM loom.chunk_supersessions` for the
  rows one delete wrote: the document's `source_uri`, the ingestions of its revision and
  the `superseded_at` the delete stamped on its row (`server/knowledge/store/restore.py`).
  The chunks then read as live through
  [the live-chunk predicate](#the-live-chunk-predicate), on builds N-1 and N alike. No
  materialized view writes the table, and a row another retirement wrote stays. When it
  takes itself back under an erasure that may cover the document, it also deletes the one
  `loom.documents` row it wrote (by its `version`), so the erasure leaves no copy of the
  content.

- **The retired-version purge** (`knowledge_retired_purge`,
  `server/knowledge/workers/retired_purge.py`) deletes the chunk rows of the replaced
  versions of documents of class `imported`, and the turn maps of the revisions those
  documents no longer serve. Hourly, it walks
  `loom.chunk_supersessions FINAL` by its sort key from the pass cursor, 5,000 rows a
  read, for the versions retired longer ago than
  `knowledge_retired_version_purge_seconds`. For each `(org, namespace)` of a batch it
  reads `loom.documents FINAL` at the batch's addresses and keeps the versions of every
  document that has no row, has a `source_class` other than `imported`, was deleted
  less than 90 days ago (the time `knowledge.restore` reaches plus a day), or was
  written in the ten minutes before the pass began. The last rule covers a
  `knowledge.restore` that lands between the two reads: it stamps the document's row
  with its clock, removes the supersession rows of the delete it undoes and then
  writes the row, so the version the walk read as retired is live under a row stamped
  inside that time. For each of the other documents the same read answers its revision
  and whether its row is a delete. Before any chunk of the namespace's batch, the pass
  reads the revisions `loom.discussion_turns` holds at those addresses
  (`SELECT DISTINCT source_uri, revision`, no `FINAL`) and deletes the maps of every
  revision below the document's, and of the document's own revision when its row is a
  delete past the restore window, waiting for every replica:

  ```sql
  DELETE FROM loom.discussion_turns
  WHERE org = {org:String} AND namespace = {namespace:String}
    AND (source_uri, revision) IN {pairs:Array(Tuple(String, UInt64))}
  ```

  The maps are judged on that one read: a revision above it was written since and
  stays, and a document deleted after it, which `knowledge.restore` can still bring
  back, keeps the map of its last revision. They go before the chunks because the walk
  reads an address again only while retired chunks are left there. For the retired
  versions of those documents it then runs a lightweight delete of their chunks, waiting
  for every replica (`lightweight_deletes_sync = 2`):

  ```sql
  DELETE FROM loom.chunks
  WHERE org = {org:String} AND namespace = {namespace:String}
    AND (embedding_model, source_uri, doc_version) IN {rows:Array(Tuple(String, String, UInt64))}
  ```

  then deletes the postings of the same versions (Postings, below), then runs the same
  delete on `loom.chunk_supersessions`. Chunks go first: a supersession row removed
  while its chunks are readable would make them live through
  [the live-chunk predicate](#the-live-chunk-predicate). The supersession rows go last:
  the [postings ranking](#rank-then-read-rows) leaves out the versions the table lists,
  so a version whose postings are stored is not ranked while its row is. A pass that
  stops between two of the statements leaves the supersession rows, and a later pass
  reads them and sends the three deletes again. When term rows of one statement's
  versions are stored after their delete, the supersession rows of those versions stay
  as well and the pass record counts them under `postings_kept`. A namespace that holds
  no posting, which the pass reads once a batch, is sent no delete of postings: each is
  a mutation that visits every part of `chunk_terms`. The predicate names the
  embedding model, so a version stored under another model at the same address stays;
  a posting names no model, so the postings of such a version go with the first
  model's rows, and the [postings fill](#postings) writes those of a chunk the serving
  model still holds again at its next check. A list of addresses or versions is cut to
  64 KiB a statement.

  A pass is bounded three ways. After it reads a batch and before it deletes any of it,
  it reads `system.mutations` and ends while a mutation of `chunks`,
  `chunk_supersessions` or `discussion_turns` is unfinished, and, until it has sent a
  delete of postings that is not waited for, while one of `chunk_terms` is. After that
  delete the postings are left out of the read: its mutation would end the pass that
  sent it. It sends at most 16 lists across every namespace: each delete of turn maps
  is one, and so is each list of versions, which sends one delete to `chunks` and one
  to `chunk_supersessions`, and up to two to `chunk_terms`. A pass whose lists run out
  among a batch's turn maps keeps its cursor before the batch, and the next pass deletes
  the rest of the maps and then the chunks. It
  starts no batch past 80% of its deadline. The cursor is the last key whose deletes
  were sent, kept on the pass's `worker_status` row, and the start of the table once the
  walk is done. After a pass that stopped at its delete statements or its deadline, the
  next one starts `knowledge_retired_purge_behind_interval_seconds` (300) later instead
  of an hour later; a pass that an unfinished mutation ended waits the hour. With the
  setting at 0 the pass sends no statement. The pass record counts the maps it deleted
  under `turn_maps_purged`.

  The deletes mask rows: every read stops returning them at once, and their bytes leave
  when a merge rewrites the part or when `erasure_reclaim` applies the deleted mask of
  `loom.chunks`, which it does once the table's masked rows pass
  `LOOM_ERASURE_RECLAIM_MIN_DEAD_FRACTION` (0.3) and
  `LOOM_ERASURE_RECLAIM_MIN_DEAD_BYTES` (1 GiB). A build that does not run the worker
  reads the tables as the worker left them. In a namespace whose vector search method is
  `hnsw`, the `chunk_vectors` rows of a purged version stay: the candidate statement no
  longer flags them retired, the keyed read of `chunks` finds no row for them, and each
  costs a spare key or a fallback to the scan until the index's audit, which counts
  them as dead rows, builds the index again
  ([a search through the index](#a-search-through-the-index)).

- **Postings** (`chunk_terms`) are removed by lightweight deletes, term rows before
  chunk rows. A term row carries no writer, so the chunk row is what a user erasure and
  its census find a chunk's words by. Every delete therefore reads its term rows back:
  after the delete of term rows it counts the term rows of the same predicate, and it
  deletes the chunk rows only when the count is zero. The count reads the namespace's
  term ranges once, as the delete does, so it runs under the delete's deadline,
  `LOOM_CH_TIMEOUT_DDL_S`, and under the read deadline when that is 0. The second
  delete names every row of the predicate, not the chunk rows alone. A mutation
  reaches the parts stored when it is
  created, so a chunk written after the first delete has its term rows in a part that
  delete never reaches: written before the count, the count finds them and the chunk
  rows stay; written after it, the second delete removes them with their chunk row;
  written after the second delete, both kinds stay and the census counts the chunk row.
  One case leaves term rows with no chunk row: a second delete removed after it reached
  the part that holds the chunk row of a chunk written after the count, and before a
  part that holds term rows of that chunk. An erasure of their namespace deletes those
  term rows, and an erasure of their writer does not find them.
  The second delete reads the namespace's term ranges as the first does. A delete of
  term rows that did not apply leaves
  the chunk rows in place: the wait on `system.mutations` returns for a mutation that
  was removed before it ran as it does for one that finished, and the count tells the
  two apart. `chunks.delete_versions`, which removes a write's own chunks when an
  erasure removed their document meanwhile, and a move's copy that did not land, deletes
  the versions' postings after their chunks, by `(org, namespace, version_id)`
  (`server/knowledge/store/chunk_terms.py`). It waits for the delete of term rows on
  every replica (`lightweight_deletes_sync = 2`), counts, and sends the second delete
  with `lightweight_deletes_sync = 0`, which no caller reads back. A read that
  names no table computes the versions' ids, and the statements bind them as a literal
  set: the oldest release Loom runs on takes no array computed inside a delete as the
  set of an `IN`. The `chunk_terms.erase` step of an erasure follows `chunks.supersede`
  (`server/erasure/store/steps_memory.py`). For a namespace it deletes by
  `(org, namespace)`. For a user it reads the user's chunk rows, a page of at most
  10,000 at a time, and deletes each namespace's postings by literal sets of
  `(version_id, chunk_idx)`, as many as one bound parameter carries: a mutation on a
  replicated table takes no subquery. It reads no row of `chunks`, whose rows the step
  before has deleted. The residue census counts every row of a namespace, and for a
  user the chunk rows that carry their `user_id`, as term rows carry none. A row the
  step kept, or a run that stopped between the two deletes, fails the saga with the
  table in its residue and runs the step again, and the table is in
  `LIGHTWEIGHT_PURGE_TABLES`, so `erasure_reclaim` applies its deleted mask.
  `knowledge.delete` retires a version without removing its chunk rows, and the
  version's postings stay with them. The retired-version purge deletes the postings of
  its versions by the same statements, after their chunks and before their supersession
  rows. A retention that drops chunks deletes no posting: the [postings fill](#postings)
  removes the postings of such a chunk at its next check, once two reads 120 s apart
  find the version without a chunk. The `chunk_terms.erase` step waits out a fill
  statement that started less than 130 s before it.

- **Erasure of `chunk_vectors`** drops partitions and deletes no row one by one. The
  `chunk_vectors.drop` step reads the `_partition_id` of the rows in scope and issues one
  `ALTER TABLE loom.chunk_vectors DROP PARTITION ID` for each
  (`server/erasure/store/steps_index_vectors.py`). A partition holds one
  `(org, namespace, embedding_model)`, so a namespace erasure removes the namespace's rows
  and no other. A user erasure drops the partitions of every namespace that holds a row
  of the user. The other rows of those partitions are copies of `chunks` vectors that the
  erasure leaves in `chunks`, so nothing is lost that was not asked to be erased. The id
  is a hash of the partition's values; the step checks that every id it read is
  hexadecimal before it drops any, and binds each as a parameter. Each statement carries
  `max_partition_size_to_drop = 0`, so a partition above the server's size limit
  (50 GB by default) is dropped all the same. A namespace erasure then removes the
  namespace's rows of `chunk_vector_state` with a lightweight `DELETE FROM` under
  `(org, namespace)`, tagged and waited on as the saga's other deletes are
  (`delete_index_state_by_namespace`), once a count finds any: the rows leave every read
  at once, and a method row written for the namespace afterwards is read
  ([the index row is written first](#the-index-row-is-written-first)). Under the Postgres
  authority the next step, `pg_vector_state.delete`, deletes the namespace's rows of
  Postgres's table in one transaction with the step's mark. The index build drops
  partitions with the same statement, and deletes a `build` row that has no `method` row
  beside it, with a lightweight `DELETE FROM` whose predicate names the slot or, under
  the Postgres authority, a delete of the row (`delete_chunk_vector_build_row`).

- **`skill.delete`** removes the text an administrator asked to remove with one
  `ALTER TABLE loom.skills DELETE`, scoped to one org, namespace and name, for the rows
  below the `delete` row it wrote first (`server/identity/store/skills.py`). The statement
  runs with `mutations_sync = 0` and is not waited on: reads stop answering the text at
  the `delete` row, not at the mutation. A repeat of the call issues it again only when
  rows are left and `system.mutations` holds no unfinished mutation of the same command.
  The mutation rewrites each part that holds a removed row, so its cost follows the
  table's size, and the op's rate class bounds how many a namespace queues
  ([what a delete costs](skills.md#a-delete)).

- **A drop of a row's pair links** deletes from `loom.entity_edge_rows` with
  `ALTER TABLE loom.entity_edge_rows DELETE`, by link or by the values of its rows with
  the entities each keeps (`server/memory/store/edge_row_links.py`). It runs after the
  write's response, in `loom sensitivity-sweep` and in the replay of an owed drop (the
  `projection_repair` worker and `ops.projection_failures.retry`, whose request waits
  for it), and it waits for every replica (`mutations_sync = 2`): the drop reads and
  writes links next. The table carries the `by_fact` projection, so the delete is a
  mutation and not a lightweight `DELETE FROM`: it writes each part that holds a
  matching link again, with its projection, without the link
  ([rows that hold facts](memory-architecture.md#rows-that-hold-facts)). No statement
  sends a lightweight delete to a table that carries a projection, and
  `LIGHTWEIGHT_PURGE_TABLES` names none: a lightweight delete keeps a row in its part
  behind a mask, and ClickHouse 26.4 builds the projection of a masked part with the
  masked rows in it. `tests/unit/test_clickhouse_mutation_inventory.py` fails on a
  `DELETE FROM` that names such a table, in the statement or through a constant of its
  module; it does not see a table that a caller passes in or another module names.

- **The one-time identity pass** (`entity_redecide`) deletes the link rows of
  `loom.entity_edge_rows` and `loom.entity_triple_rows` that hold an endpoint it
  re-derived under another name, after it inserted the re-derived links of that value
  (`server/memory/store/entity_repair.py`). The same full mutation as a pair-link drop,
  for the same projection, waited for on every replica: the pass saves its cursor only
  once every statement returns. Each names its rows by `cityHash64` of (org, namespace,
  memory id, content hash, endpoint), batched across namespaces up to one bound
  parameter, at most one batch per table per pass, each statement bounded by the
  smaller of `LOOM_CH_TIMEOUT_DDL_S` and half the pass. A pass that finds an unfinished
  mutation on either table waits and names a failing one's reason in its outcome; it
  never kills one.

- **The `entity_communities` pass** removes a namespace's rows of
  `loom.entity_communities` with a lightweight `DELETE FROM` when its tested read finds
  no pair a live row names (`server/memory/app/entity_communities.py`): a pass with no
  row cannot replace the one before it. It reads first whether the namespace holds a
  row, so a namespace with none sends no delete, and it waits for the delete inside the
  worker's pass, where no request waits.

- **Instance transfers** remove a transfer's stored bundle with a lightweight
  `DELETE FROM loom.instance_transfer_parts` by transfer id, and under ClickHouse-only its
  row's older versions with one on `loom.instance_transfers` below a version
  (`server/identity/store/instance_transfers.py`). `instance.transfer.delete` issues both,
  and so does the erasure step `instance_transfers.drop` for every transfer that names
  the org, at any scope; under the Postgres authority, where a transfer is a job, they
  issue the parts' delete alone. A boot under the Postgres authority removes every version
  of each transfer it carried into a job with one lightweight
  `DELETE FROM loom.instance_transfers` by transfer id
  (`server/identity/app/transfers_boot.py`). Otherwise whatever ends a transfer, or finds
  it ended, drops what the transfer no longer keeps: a run, a part request, a read of a
  stored bundle an erasure reached, and the worker's pass over what a run cut off left. A
  part is up to 4 MiB, so the bundle is never rewritten in place.

- **The privacy purges** delete every version and copy of a document removed for privacy
  (`knowledge_document_purge`, `server/knowledge/store/document_purge.py`) and of the
  decisions mined from it (`server/memory/store/decision_purge.py`)
  ([decision lineage](decision-lineage.md#purge)). Every delete is a lightweight
  `DELETE FROM` waited for on every replica (`lightweight_deletes_sync = 2`), except three
  mutations: `memory_versions`, `entity_edge_rows` and `entity_triple_rows` carry
  projections, so the decision purge removes their rows with `ALTER TABLE ... DELETE`,
  listed in `tests/unit/test_clickhouse_mutation_inventory.py`, and never waits for them.
  It sends a table's mutation only while none of that table runs, and
  `decision_purge.mutations_behind` tells its caller to defer while a table holds
  `MUTATIONS_AHEAD_PER_TABLE` (2) unfinished mutations, any writer's. The history's
  mutation is sent only once no entity table holds a row of the key's ids: until it
  finishes, the history is what names every id the key held. The decision purge runs its
  deletes inside the rule-256 fence a forget takes (the namespace's gate and every
  stripe). Under the ClickHouse authority no write of the extractor's namespace lands
  between them. Under Postgres a delivery's send holds no stripe: the purge waits out the
  leases of the deliveries it removes, but one it did not remove, of a key committed again
  or an id its first read missed, can land between the deletes, so the purge's residue check
  also counts the keys' Postgres heads. The document purge stops each pass while a table it
  purges has an unfinished mutation. Both read the residue after their deletes, and only a
  clean residue marks a record `purged` or an edge `deleted`. `loom.document_removals` has
  no TTL: its finished records are deleted by key, every version changed before the
  selection's cut, so a TTL merge never leaves an older version of a key the `FINAL` winner.

- **Usage counters** never mutate `loom.memory`. A reader takes the greater of the row's
  counters and its `memory_usage_totals` sums (`server/core/usage_counters.py`), and the
  usage fold only inserts `memory_reinforcement` rows
  (`server/memory/workers/usage_fold.py`). The totals' `bumped_at` is the time an event
  reached ClickHouse, so an event that lands late is still folded on the next pass.

  A batch reads about its own memories, not the table. Its cut statement finds the
  `bumped_at` of the `memory_usage_fold_max_memories_per_pass`-th totals row past the
  watermark in the `by_bumped` projection (migration 184), which holds each part's identity
  and stamp sorted by the stamp. The batch picks the memories with a row stamped before the
  second after that row's from the projection, and sums all of their part rows through the
  table's key, so the totals stay absolute: a filter on the rows themselves would drop a
  memory's older unmerged part rows. A memory bumped again past the cut waits for the batch
  its newest row picks it in. A memory a retraction nets to zero keeps its merged row, since
  `bumped_at` and `last_recalled_at` are `SimpleAggregateFunction(max)` columns, so the fold
  still finds it. A batch reads about a granule per part per memory it picks, and the
  projection costs a second copy of four of the table's nine columns, rebuilt by every merge
  (`deduplicate_merge_projection_mode = 'rebuild'`). The remaining factor is the table's
  8,192-row granule, which only a rebuild of the table changes.

  A totals row reaches the fold's read some time after its `bumped_at` was stamped:
  another replica learns of a part only after its commit, a long insert stamps before it
  commits, and replica clocks differ. The watermark trails the earliest read of the pass
  (`now()` in each batch's cut statement, an empty batch's too) by
  `usage_fold_visibility_lag_seconds`, 120 by default. A row a batch did not see was not
  visible when it read, so with visibility inside the lag it was stamped after that
  bound, and the next pass reads it. A lag of 1 keeps only the boundary second
  (`bumped_at` has second resolution). The window costs a re-read only while the fold is
  less than the lag behind its reads: a fold further behind keeps its cursor's second.

  A cursor ordered by `bumped_at`, SHA-256 digests of `org` and `namespace`, and
  `memory_id` pages through ties. Fixed-width digests fit supported identity sizes within
  the cursor limit. Every cursor a pass saves keeps the window: the cursor itself while
  the watermark is its boundary second, `(watermark + 1 s, "", "", "")` otherwise, which a
  complete pass always saves. The supervisor writes it to `worker_status` whether the pass
  ends, raises, is stopped or is cut at its deadline, and a cold start resumes from it. A
  pass that stops at its time budget with rows left runs again after
  `usage_fold_behind_interval_seconds` (10), not the full interval.

  The totals are keyed by `memory_id`, so one writer's memories spread over every granule of
  the namespace's totals. A statement that orders or filters one writer's rows by the
  counters (`memory.list` by score, the stack's recent section) joins the totals the fold
  last copied into the writer's `memory_reinforcement` rows instead, a read of that writer's
  prefix of the table's key. Its order follows the fold, and it raises only the rows it
  serves to the totals by id. That table holds one row per `(agent, user_id, memory_key)`:
  of a key one writer holds in two sessions, only the memory the fold wrote last takes the
  folded totals. The other keeps its own row's counters, its write's values, so the stack's
  recent section leaves it out and the score list ranks it at its write's counts. Under the
  Postgres authority the score list serves its heads' counter rows, which the same fold
  writes by memory, and orders its page by them.

  A row's counters are those of its last write, so a full-version insert cannot undo a
  fold, and there is nothing to repair. The usage events remain authoritative; the
  totals are their sum.

- **Erasure deletes** remove rows. On `erasure/store/mutations.py::LIGHTWEIGHT_PURGE_TABLES`
  an erasure uses lightweight `DELETE FROM`, which writes only the row mask: rows vanish
  from every read at once, and their bytes stay in the part until a merge rewrites it or
  `erasure_reclaim` applies the mask, past `LOOM_ERASURE_RECLAIM_MIN_DEAD_FRACTION` and
  `LOOM_ERASURE_RECLAIM_MIN_DEAD_BYTES`. Those tables are wide, hold large rows (a vector, a
  document, a message, an offloaded blob), are narrow but large (`loom.read_receipts`), or
  hold one user's rows in every monthly part (`loom.code_hook_events`), so an
  `ALTER TABLE … DELETE`, which rewrites every column of each part it touches, would
  rewrite much of the table for one erasure. The other tables are narrow and keep
  `ALTER TABLE … DELETE`: its rewrite is cheap, and the bytes leave when it finishes. The
  saga polls each mutation by an embedded tag, and a residue census checks the result.
- **A refused knowledge write's own chunks**: under the Postgres authority, a write
  refused because an erasure removed the document it was built from deletes the chunk
  rows it inserted (lightweight `DELETE FROM loom.chunks` by source and version,
  `chunks.delete_versions`), so its text and author do not outlive the erasure.
- **Code links of a deleted memory or a raw tool observation** are tombstoned by the link
  worker, in the insert that carries the pass's other links, so the pass issues no `DELETE`
  of its own. The code-links sweep deletes them a page of the table at a time: the links of
  a memory that is unlinkable (gone, deleted or an observation), and each tombstone older
  than seven days with the versions under it (`server/memory/store/code_links.py`). Only in
  an org with a recent erasure does a link insert delete at once the links it wrote for
  unlinkable memories.
- **Crawl approval resealing** conditionally updates only the matching old
  `approval_enc` for an exact org, namespace and source id, under the source lease. It
  rewrites raw versions and checks for old-ciphertext residue before the previous root
  is retired.
- **Crawl restore invalidation** clears `active`, `approval_enc` and `crawl_generation`
  on every raw crawl version of an org after an offline restore, then checks for
  residue, so no restored version reactivates delegated source authority.
- **Source registry publishers** bound every INSERT under the source lease by its
  claim's receiver deadline. An unanswered send retains its Keeper key until expiry; the
  receiver's latest possible completion precedes that expiry. Nested claims retain the
  earliest deadline and every unanswered send, so a later holder cannot rewrite raw
  history while an older send may still append to it. An insufficient claim window
  refuses before publishing.
- **An import's undo** (`conversation.undo_import`,
  `server/knowledge/store/conversation_batches.py`) tombstones one page of an import
  batch per call with one `ALTER TABLE loom.conversations UPDATE tombstoned_at` and waits
  for it on every replica (`mutations_sync = 2`). A page is at most 10 threads and the turn
  keys one 64 KiB bound parameter carries (about 700), sent as one
  `Array(Tuple(String, String, String))` parameter. `thread_id IN` the page's threads lets
  the primary key `(org, namespace, thread_id)` make each part's check cheap, and a part
  with no matching row is not rewritten. The predicate repeats the read's writer, batch,
  live and unsaved conditions, so a turn saved or tombstoned since the read stays as it
  is. The call waits because the next call reads the next page: an unwaited mutation
  would hand the same page back and its turns would be counted twice. A batch takes
  max(⌈turns/700⌉, ⌈threads/10⌉) calls, one mutation each, sent one after another by
  `loom ingest-transcript --undo`, so at most one of a batch's mutations is unfinished at
  a time.
- **Remaining `ALTER … UPDATE/DELETE` call sites** are listed in
  `tests/unit/test_clickhouse_mutation_inventory.py`, which fails on a new one until it is
  classified there.
- **Private definition redaction** scrubs all versions of a matching learnings candidate
  in place, including status copies. A replacement version would leave the redacted text
  stored in older versions. This runs with the source's historical redaction, under the
  candidate review lease. An invalidated model attempt instead removes only its own
  candidate versions through a lightweight `DELETE FROM`, bounded by the claim version,
  so it cannot remove a later review decision.
- **Orphaned vector retirement** deletes cache versions below the caller's cutoff by
  the complete vector sort key, across all creation partitions. A missing authoritative
  source or matching erasure policy cannot be represented by a newly inserted marker:
  even an empty marker would recreate residue after an erasure. Admission fences stay
  held until the synchronous lightweight delete is acknowledged; equal and newer
  versions stay.
- **Shared canonical retirement** uses the same bounded lightweight deletion when its
  shared head is absent, source identities are unproven or erasure policy matches. The
  cutoff preserves a later promotion and avoids writing a tombstone after an erasure.
- **Refused extraction jobs** end through a control-only `ALTER TABLE … UPDATE` on the
  exact identity, queue id, source version and payload hash. It writes a fixed reason and
  terminal status without copying transcript bytes or creating a row. Unrelated jobs in
  the same claim batch can still run.
- **Extraction retries** (`memory.extraction_retry_mine`) update failed queue rows in
  place, asynchronously. The update targets the exact identity and version observed, with
  the caller's namespace, principal and read scope. Copying the transcript into a new
  version could restore it after a concurrent erasure; this mutation changes no payload or
  version and cannot create a row. The request returns when the mutation is accepted, and
  a retry asked again while its mutation is unfinished in `system.mutations` submits none.
- **Provider lock recovery** takes over one `loom._migration_lock` Keeper key with a
  conditional `UPDATE` under strict mode, once the key expired and the previous
  owner's participant counts as stopped (retired, or no heartbeat for its
  `stale_after_s` and no query tagged with its id in `system.processes`).
  `loom provider-lock clear` deletes the key the same way. Both are Keeper
  operations, not MergeTree content mutations; an elapsed TTL alone never permits
  provider-lock takeover. Under the Postgres authority the lock is a `loom.leases` row,
  taken over and deleted under the same conditions.
- **Run id claims** (`loom.agent_run_claims`, KeeperMap) live only inside one
  `run.begin`: claim, read the run row, write it, drop the claim. A later begin that
  takes the free claim reads the row and goes to a fresh id. `run.complete` and the
  erasure saga's `agent_runs.delete` step also drop claims, for a key a process that
  died mid-begin left behind. All are Keeper key drops, not MergeTree mutations.
- **Sign-in state** (`loom.oauth_signin_state`, KeeperMap) holds each code, device
  grant, finished IdP round trip and session's current refresh token. A value changes
  only by a strict-mode compare-and-set: an `INSERT` for a new key, otherwise an
  `ALTER … UPDATE` conditioned on the value the writer read. Keys carry their
  credential's expiry, and a sweep every five minutes deletes the expired ones 500 keys
  to a strict `ALTER … DELETE`, so a key changed meanwhile delays only its own batch; all
  are Keeper key operations, not MergeTree mutations.
- **Grant change and account claims** are leases (`server.core.leases`): keys of
  `loom._migration_lock`, or `loom.leases` rows under the Postgres authority. A grant
  change holds the grant's claim from its read to its write, so a concurrent change of
  the same grant waits for it. Its reads are sequentially consistent, and it is cut off
  after 20 s (each statement after 10 s), well before its 60 s claim may be taken over.
  A repository maintainer's change across branches (a revoke's fan-out, a sync's
  mirrors) first holds one claim per (repository, subject), `repo:<owner/name>`, then
  its branches' claims in namespace order, and writes the branches in one insert inside
  that bound. A change that may remove an admin first holds the namespace's admins claim
  (the key with no subject) and counts the admins under it. A change that rewrites an
  account's directory row (`loom.namespaces`), from any plane, holds that account's
  claim the same way, before any admins claim.
- **Graph projections and graph writes** (`loom.graph_projections`, KeeperMap where the
  server has a Keeper): a projection holds one of 32 slot keys of its namespace and its
  end drops it (a begin whose insert failed uncertainly leaves its slot to go stale); a
  begin that finds a slot older than 15 s (its process died) drops that one first; a
  graph write raises the namespace's write key with a version-checked UPDATE, one in
  flight per namespace per process. All are Keeper key operations. On a server without a
  Keeper the table is a MergeTree and every begin, end and write is a row under a 1-day
  TTL. Under the Postgres authority each begin, end and write goes to Postgres
  (`loom.graph_inflight`, `loom.graph_writes`) instead, and a walk reads Postgres alone
  ([rolling upgrades](rolling-upgrades.md), rule 246).
- **Dead lease and slot keys.** The leader's hourly `keeper_sweep` worker deletes the
  `loom._migration_lock` keys (leases and claims) an hour past their expiry and the
  `loom.graph_projections` slot keys a day old: keys whose holder died before its own
  delete. One strict-mode Keeper delete per table; a key written meanwhile fails it and the
  next sweep retries. In Postgres mode the same pass deletes the `loom.leases` rows an hour
  past their expiry ([leases](storage-layout.md#leases)).
- **Cell probe nonce.** `loom cell prepare` writes a nonce under the `cell-probe` key
  of `loom._migration_lock` for the router to read back through the cell's probe
  listener, then drops that key while it still holds that nonce, as a lease is released:
  one strict-mode Keeper delete.
- **Namespace write keys** (`loom.namespace_write_keys`, KeeperMap, only where the server
  has a Keeper): on ClickHouse alone a write to a memory plane overwrites its namespace's
  key in the request tail. One Keeper write, no part, no mutation. Under the Postgres
  authority no write sets one.

**Classification for erasure.** `server/erasure/store/census.py` puts every table in
`schemas/schema.sql` in the lists below, and `tests/unit/test_every_table_is_classified.py`
fails on a table in none:

| List                     | Holds                                                                                                      |
| ------------------------ | ---------------------------------------------------------------------------------------------------------- |
| `_CENSUS`                | One `Substrate(...)` per table that can hold content in scope: live predicate, user predicate, owner step. |
| `STEP_ONLY_TABLES`       | Tables a saga step clears but the census does not count, with the reason.                                  |
| `CANONICAL_OWNER_TABLES` | Authentication registries with an explicit canonical sign-in owner erasure lifecycle.                      |
| `NO_MEMORY_CONTENT`      | Tables with no memory content, each with its documented reason.                                            |

The owner lifecycle for `loom.connected_accounts` physically erases provider identity
and credential history, including sealed personal data. Its canonical sign-in subject
is independent of namespace and memory `user_id` erasure scopes.

The saga is described in [memory architecture](memory-architecture.md#erasure-saga).

## Query attribution

Every statement carries a `log_comment` setting naming its origin, so `system.query_log`
groups by operation and joins Loom's ledger. It is a setting, not query text, so plans and
query hashes are unaffected.

| Origin              | `log_comment`                                         |
| ------------------- | ----------------------------------------------------- |
| HTTP or MCP request | `<op> <request_id>` (for example `memory.search 5f…`) |
| Worker pass         | `worker.<name>`                                       |
| `loom` command      | `cli.<command>[.<subcommand>]` (not `loom serve`)     |
| Anything else       | `untagged:<module>.<function>` of the caller          |

Request statements also send
`query_id = "<request_id>:<n>:<nonce>"`. `n` counts the request's statements and the
nonce is drawn once per request, so two requests that carry the same caller id never
send the same `query_id`. A carried insert prefixes it with `loom-carry/<process>/`.
`LOOM_CH_LOG_COMMENT_STATEMENT_DIGEST=true` appends a
statement-shape hash and the first 200 characters; a statement that carries a secret, or
one run as the analyst, gets the hash alone. A new background loop calls
`server.core.ch.set_query_tag(...)`; work scheduled from a request keeps the request's tag.

```sql
-- ClickHouse work per operation over the last hour
SELECT splitByChar(' ', log_comment)[1] AS op,
       count() AS queries,
       sum(read_bytes) AS read_bytes,
       sum(query_duration_ms) AS ms
FROM system.query_log
WHERE event_time > now() - INTERVAL 1 HOUR
  AND type = 'QueryFinish'
  AND current_database = 'loom'
GROUP BY op
ORDER BY read_bytes DESC;
```

On ClickHouse Cloud, use `clusterAllReplicas('default', system.query_log)`.

## Statement classes, deadlines and traffic classes

Each statement's class comes from its leading keyword (`server/core/ch.py`, `statement_class`):

| Class   | Statements                                                                    | Deadline setting          | Default |
| ------- | ----------------------------------------------------------------------------- | ------------------------- | ------- |
| `read`  | `SELECT`, `WITH` and anything not listed below                                | `LOOM_CH_TIMEOUT_READ_S`  | 30 s    |
| `write` | `INSERT`, lightweight `UPDATE`                                                | `LOOM_CH_TIMEOUT_WRITE_S` | 60 s    |
| `ddl`   | `ALTER`, `CREATE`, `DROP`, `OPTIMIZE`, `SYSTEM`, `EXCHANGE`, `DELETE FROM`, … | `LOOM_CH_TIMEOUT_DDL_S`   | 300 s   |

The deadline is applied as `max_execution_time` and as a client-side timeout, so the pool
slot is released even when the server never answers. `statement_timeout(seconds)` raises
it for one block. A statement that hit its deadline is not re-run; only transient network
errors get the one reconnect-retry. A statement that gets no pool slot within
`LOOM_CH_POOL_WAIT_MS` fails with 503 `OVERLOADED` (`LOOM_CH_POOL_MAXSIZE` slots per
process).

The request pool is one of five gates in the client. The pool's share stands in front of it
for work that fans out wider than the pool. Each of the other three keeps one kind of work
from waiting behind requests, and requests from waiting behind it:

| Gate         | Slots per process                                                 | What waits on it                                                                           | When it is full                                                   |
| ------------ | ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------ | ----------------------------------------------------------------- |
| Request pool | `LOOM_CH_POOL_MAXSIZE`                                            | every statement not named below, for as long as it runs                                    | 503 `OVERLOADED` after `LOOM_CH_POOL_WAIT_MS`                     |
| Pool share   | half of `LOOM_CH_POOL_MAXSIZE`, at least one; none when unbounded | a statement of the review brief's stored sections (`bulk_share()`), before its pool slot   | waits up to its class deadline (0: no ceiling), then the same 503 |
| Streams      | 4 (`STREAM_SLOTS`)                                                | a read whose body the client pulls at its own pace (`raw_stream`), until the stream closes | the same 503                                                      |
| Heartbeats   | 1 (`HEARTBEAT_SLOTS`)                                             | the instance heartbeat's statements (`heartbeat_slot()`)                                   | the same 503                                                      |
| Proofs       | 4 (`PROOF_SLOTS`)                                                 | a coordination session (`coordination_session`), from its entry to its exit                | the session waits, inside its caller's deadline                   |

The pool, the streams and the heartbeat share one connector with room for the three. A
coordination session, in which a
[session-protection proof](document-sources.md#the-session-rule) runs, sends on a
connection of its own, and a connection a session returns is kept for the next one, up
to four. Its statements take no request-pool slot, so a proof finishes while the pool is
full of slow reads, and a slow download holds no slot a proof needs. Requests that wait
for a proof share one, so four is the most proofs a process runs at any request rate; a
proof waits for its slot inside the deadlines of the requests that wait for it.

Best-effort work a request adds beside its own reads, such as the code ops' `lead` block,
runs in a lane of its own (`best_effort()`). Its statements hold at most their kind's pool
slots and never wait for a pool slot: a statement past them, or one that finds no slot free
at once, raises `BusyError` before it is sent and the work reads as not done. Every claim
caps the slots its caller's statements hold at once (`width`). For the `lead` block the
kind's slots are an eighth of `LOOM_CH_POOL_MAXSIZE`, at least one slot, or 8 when the pool
is unbounded (`LOOM_CH_POOL_MAXSIZE=0`), and one call's width half of it, at least one: at
the default pool size (64) 8 slots and 4, so two calls fit; below 16 slots one call takes
them all. A statement past its caller's width waits for one of that caller's slots. What is
left of the lane's deadline caps each statement's bound (the class default or a
`statement_timeout()`; an unbounded class gets what is left), on the server and in the
client. A task that outlives the block, such as a load other requests join or a deferred
write, runs outside the lane and its deadline (`shared_context()`). So do the fills awaited
inline of three caches that would keep a refused read as every request's answer: the schema
guard's ledger read and the code index's override-edge and constructor-edge probes
(`shared_work()`). A reconnect's vector probe runs outside the lane as well, since the
statements waiting on that reconnect may hold every width slot of their caller. The
tracker-link snapshot and the tracker source registry refresh outside the lane too: a
refused refresh keeps nothing, but it would log a warning each time and leave its call on
the previous snapshot. A cache that keeps only reads that answered, such as the code index's
coverage positive control, fills inside the lane. The history policy gate a `lead` leg
passes runs before the leg enters the lane, and the tracker binding gate its history leg's
op runs reads outside it (`shared_work()`), so their statements hold ordinary pool slots and
are never refused as best-effort work.

`stops_when_cut()` is the block for a scan its caller cuts at a deadline of its own. A
cancelled task closes its statement's connection, and ClickHouse stops a statement whose
client is gone only when the statement is read-only: the driver sets
`cancel_http_readonly_queries_on_client_close`, which applies at `readonly` 1 or 2. A read
sent without `readonly` runs on to its class deadline after its slot was released. A read of
the block is sent with `readonly = 2`, the level at which a statement still carries its own
settings, and is gone from `system.processes` within a second of the cut, logged with code 394. Shared work started in the block (`shared_work()`, `shared_context()`) is sent as any read: a cache fill, and the fact leg's patch-part probe, whose reading every search uses. The key-axis probe runs as a task of its own with an empty context, so no block reaches it. Optional work that takes ordinary pool slots asks `pool_has_room(n)` before it starts:
whether `n` slots are free and no statement waits for one. The reads of a search's taken-up
namespaces use both ([`namespace_scope: taken_up`](../features/memory/search-and-ask.md#filters-and-scope)):
they start only with room, and the dense read of each namespace stops when it is cut.

The review brief's stored sections wait where `lead` is refused: their reads are the brief's
answer, while `lead`'s are extras. They start more statements at once than a process's pool
holds, so they run in the pool's share (`bulk_share()`): half the pool per process, at least
one slot, and none while the pool gate is off or on a record database's client. A statement
past the share waits for one of its slots up to its class deadline (`LOOM_CH_TIMEOUT_READ_S`
for a read; 0 is no ceiling), and is then refused with 503 `OVERLOADED` as any refusal: each
holder is bounded by its own deadlines, but the queue in front of a waiter grows with the
briefs in flight on the process. With a share slot, a statement waits for its pool slot as
any statement, and once more after 1 s when that wait runs out. Best-effort,
coordination-session, heartbeat and shared-work statements take no share slot. The rest of
the pool stays free for the process's other requests, less the brief's statements outside
`build_brief`, which take ordinary pool slots, and the process-wide fills it awaits as
shared work (`shared_work()`, `shared_context()`). A reconnect's vector probe runs as shared
work too, since it can run inside a statement that holds a share slot. A statement of the
stored sections can still be refused, degrading its section, when other work on the process
holds more than half of the pool. The gauges `loom.ch.pool.share_in_use` and `share_waiters`
count the share per process, and a request's ledger row carries `out_ch_share_wait_ms`, its
longest wait for a share slot, `out_ch_share_peak`, the most share slots it held at once,
and `out_ch_refused`, its statements refused with `OVERLOADED`, best-effort ones included (a
lower bound: the stream and heartbeat gates are not counted).

Reads also carry per-traffic-class settings from `LOOM_CH_SETTINGS_BY_TRAFFIC_CLASS`
(`production`, `interactive`, `bench`, `background`): `priority`, `max_threads`, and for
background work a filesystem-cache bypass. They apply only to `SELECT`/`WITH` and never
change the rows returned. A statement of a coordination session carries none of them: a
proof a `bench` or `background` caller starts is not queued behind production reads.

**Schema guard.** A server built from a branch can be migrations ahead of the database.
A statement naming a table a pending migration would
create is refused in the client with `SchemaPendingError`; the ledger row says which table
the request went without. The pending set is re-read at most once a minute. That read is
the service's own, whatever the statement that needed it: it goes out outside a caller's
coordination session and outside the analyst login an `insights.query` statement carries,
whose grants stop at the memory plane and would refuse `loom._migrations`. It carries
`log_comment = 'ch.schema_guard'` and no request `query_id`, so `system.query_log` lists it
under no operation, worker or command.

## Read-your-writes

On a single self-hosted server a committed or batched insert is visible to the next read. On
ClickHouse Cloud replicas may lag and the HTTP pool spreads requests over replicas, so Loom
adds `select_sequential_consistency = 1` where it matters:

- **Point reads after the caller's own write** (working memory, a document, a memory by
  key, a profile section) run inside `own_write_reads()`. A document read that takes
  `own_write` (`knowledge.citations.check`) does so only under the ClickHouse authority:
  under the Postgres authority the head answers for the write
  ([storage authority](storage-authority.md#knowledge-documents)).
- **Searches of a namespace written recently** (within `LOOM_CH_READ_YOUR_WRITES_WINDOW_S`,
  20 s) run under `sequential_reads()` on ClickHouse alone. A write is known through
  `loom.namespace_write_keys`, one Keeper key per namespace that a write sets, stamped by
  the server's clock, before it answers. An empty pool, or a hit ingested within the window,
  re-runs the search that way while the wall budget has time left
  (`LOOM_CH_READ_YOUR_WRITES`); a re-run the budget skips names
  `memory.search: read_your_writes_unchecked` in `degraded`, as a failed one does. Under the
  Postgres authority the search barrier's statement decides instead: the search reads
  sequentially when a delivery of a namespace it reads is owed or an unconfirmed marker of
  one stands ([storage authority](storage-authority.md#search)), and only an empty pool
  re-runs it that way.
- **A `facts.traverse` of a namespace whose graph was written** within the same window
  walks under `sequential_reads()` and is not kept in the walk memo.

The scope is a context variable, so spawned tasks inherit it.

**What sequential consistency covers.** On SharedMergeTree (ClickHouse Cloud) a
sequentially consistent read sees every insert acknowledged before it began. On a
self-hosted ReplicatedMergeTree it waits only for inserts written with `insert_quorum`
and `insert_quorum_parallel = 0`, which ClickHouse refuses for async inserts (and which
serializes every insert into a table), so a read on one replica can still miss a row
another replica acknowledged a moment ago. Guarantees built on it include the sign-in
attempt recounts, the single signing-key retire, `task.create`'s idempotency key (a
retry finds the task the first call stored), the single `code.coverage.ready` event, the
document bucket's walk and user erasure, a skill save's compare-and-set and
per-namespace bounds ([skill packages](skills.md#a-save)), the archive gate of a skill
fetch (an archive or a newer publish another replica acknowledged decides what
`skill.get` serves; [skill packages](skills.md#reading-team-skills)), the order of a
namespace's vector index resets and the state read of a write an erasure overtook
([the state table](#the-index-row-is-written-first); under the Postgres authority that
state is Postgres's, and the boot's copy is the one sequential read of the ClickHouse
table left), the audit verifier's walk (a window it closes holds every row Postgres
published before the pass;
[audit](../features/observability/audit.md#the-verifier-worker)), a knowledge delete's
read after a restore and, under the Postgres authority, three more: the read that drops
a knowledge head ClickHouse no longer holds, the erasure's read of the document ids it
refuses afterwards ([storage authority](storage-authority.md#knowledge-documents)) and
the originals sweep's ClickHouse read after its read of the unpublished commits
([knowledge](../features/knowledge.md#replacing-editing-and-deleting)). They hold
exactly on Cloud and a single server. A self-hosted replicated cluster must send every
Loom process to one replica; `loom doctor`'s `replica_consistency` line warns while
`loom.auth_attempts`, `loom.signing_keys`, `loom.tasks`, `loom.task_events`,
`loom.document_blobs`, `loom.blob_uploads`, `loom.documents`, `loom.skills`,
`loom.chunk_vector_state` (under the ClickHouse authority) or `loom.audit_log` has more
than one.

**Keeper reads.** The Keeper keys that carry state between replicas (the namespace write
keys, graph projections and writes, claims and leases) are read through each replica's own
Keeper session. A Keeper node answers reads from its local state, which can trail the
leader for a moment, so a key one replica just wrote can be missing from another's read.
Writes, and the version checks of compare-and-swap, always go through the leader. For
read-after-write across replicas on a self-hosted Keeper ensemble, set
`<coordination_settings><quorum_reads>true</quorum_reads></coordination_settings>` in
`keeper_server`: every read then goes through the leader too, at a round trip each. A
single Keeper node, as in `deploy/clickhouse-config/keeper.xml`, needs nothing.

## Migrations

- Files are `schemas/migrations/NNN_<name>.sql`, applied in numeric order by
  `server/core/schema/migrate.py`. **A merged migration is never edited or deleted**: the ledger
  checksums every file.
- The ledger is `loom._migrations` (`filename`, SHA-256 `checksum`, `applied_at`,
  `applied_by`). A recorded file is skipped; a changed hash is reported as drift, and
  `--strict` makes drift or a ledger row with no file exit 1.
- A file headed `-- loom: baseline covers N` replaces every migration numbered N or lower
  that the repository no longer carries. A fresh database applies it; a database that
  already holds a superseded file records it without running.
- The server applies pending migrations at boot (`LOOM_BOOT_MIGRATE`). Set it to `false`
  for a branch server against a shared database. Every process serialises on the KeeperMap
  lock `loom._migration_lock`; a server without a Keeper is refused.
- Every `ALTER` is sent with `alter_sync` where the user may change it. A statement that
  mutates a loom table goes out with `mutations_sync = 0` (a `DELETE FROM` with
  `lightweight_deletes_sync = 0`); the runner finds its mutation in `system.mutations` by
  its command and polls it on every replica until it is done, before the next statement.
  A failed mutation, or one still running after `LOOM_MIGRATE_MUTATION_WAIT_S`, fails the
  file. The next run waits on a running one instead of issuing the statement again; a
  failed one stops every run until it is removed with `KILL MUTATION`.
- `-- loom: tolerate-error <code>` lets a statement that only some servers accept fail with
  that code (for example `MODIFY SETTING index_granularity` on OSS `ReplacingMergeTree`,
  code 472).
- Fresh-install rewrites (vector codec, the rebuild of an empty declared table) and the
  rendering of the vector index's dimension and quantization happen in the runner, so the
  files stay byte-identical.
- `schemas/schema.sql` is regenerated by `scripts/ops/dump_schema.py`; CI checks it.

```bash
loom migrate                    # apply pending migrations (also: make migrate)
loom migrate --status           # applied and pending, no changes
loom migrate --dry-run          # what would apply, with hashes and drift
loom migrate --dry-run --strict # exit 1 on drift or ledger-only rows
loom migrate --target 008       # apply through one migration only
make schema-dump                # regenerate schemas/schema.sql after a migration change
make schema-check               # verify schema.sql matches the migrations
```

Writing a migration is covered in [migrations](../development/migrations.md) and
[adding a table](../development/adding-a-table.md).

## Gated ClickHouse settings

Some DDL needs a session setting that ClickHouse gates. The runner sends each flag only with
the statements that need it, because some servers reject an unrelated statement that
carries it (`server/core/schema/migrate.py`, `_stmt_experimental_settings`):

| Setting                                             | Sent with                                                                                                                                                            |
| --------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `allow_experimental_nlp_functions`                  | Statements calling `stem(` or `lemmatize(`, and any `ALTER` on `memory_embeddings`. Dropped where read-only, as on ClickHouse Cloud, which runs `stem()` without it. |
| `allow_experimental_statistics`                     | Statements with `STATISTICS`.                                                                                                                                        |
| `enable_quantized_codec`, `allow_suspicious_codecs` | A coded `CREATE` on 26.8+, where the user may set it to 1 (below); `allow_suspicious_codecs` only when a codec is chained after `Quantized`.                         |

A `vector_similarity` index is declared with no setting:
`allow_experimental_vector_similarity_index` is obsolete and does nothing on ClickHouse
26.4, the oldest release Loom runs on, and on the release `latest` names. CI runs the
integration cases marked `oldest_clickhouse` on both
([the oldest release](../development/testing.md#integration-tests)).

The two codec settings decide the vector layout, so the runner reads their `value`,
`readonly`, `min`, `max` and `disallowed_values` from `system.settings` before it sends
either (`CodecSettings` in `server/core/schema/vector_codec_ddl.py`). A setting is held
when this user may not set it to 1: `readonly = 1` (a `<readonly/>` constraint), or a
`<max>0</max>` or `<disallowed>1</disallowed>` constraint, which `system.settings` shows
with `readonly = 0`. A held setting is never sent: at 1 it needs no change, and at 0 the
server refuses it (code 452).

| State in `system.settings` | `enable_quantized_codec`                           | `allow_suspicious_codecs`                                                                              |
| -------------------------- | -------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| settable                   | vector tables coded; sent with each coded `CREATE` | `entity_vectors` keeps its `LZ4` chain; sent with that `CREATE`                                        |
| held at 1                  | vector tables coded; not sent                      | `entity_vectors` keeps its `LZ4` chain; not sent                                                       |
| held at 0, or absent       | vector tables plain                                | `entity_vectors` coded with `Quantized` alone, since the server refuses the chain without it (code 36) |

The provider rebuild's candidate table and `dev/restore_loom.py` follow the same table,
but refuse a coded table where the codec cannot be on instead of creating it plain: the
restore before it writes anything, the provider rebuild before the candidate's `CREATE`
(an owned stale candidate is dropped first). On 26.7 the provider rebuild takes
`allow_experimental_codecs` in place of `enable_quantized_codec`.
`scripts/ops/vector_codec_rebuild.py` refuses to run where the codec cannot be on, and
refuses `--chain` where `allow_suspicious_codecs` cannot be; run with `--chain LZ4` once it
can, it adds the chain back.

`schemas/schema.sql` is a reference dump, not an install path (its header says to install
with `loom migrate`): applied by hand with `clickhouse-client --multiquery`, it needs these
flags set in the session first.

## Cloud and self-hosted differences

Supported server versions are in
[ClickHouse requirements](../operations/deployment.md#clickhouse-requirements).

| Area                               | Self-hosted (single node)                                                                 | ClickHouse Cloud                                                                                                                                                                                                                       |
| ---------------------------------- | ----------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Connection                         | HTTP on 8123                                                                              | TLS on 8443 (`LOOM_CH_PORT=8443` or `LOOM_CH_SECURE=true`). Keep `LOOM_CH_KEEPALIVE_TIMEOUT` below the load balancer's idle cutoff.                                                                                                    |
| Read-your-writes                   | A waited insert is visible to the next read.                                              | Replicas may lag; see [Read-your-writes](#read-your-writes).                                                                                                                                                                           |
| Rolling upgrades                   | One version.                                                                              | Replicas can differ for a while; setting support is probed per replica, and a rejected setting is dropped and the read retried.                                                                                                        |
| NLP functions                      | `stem()` available.                                                                       | `allow_experimental_nlp_functions` is read-only; migrations run without it. The lemma column is filled by the application on both.                                                                                                     |
| Codecs                             | `Quantized` needs 26.8+; both codec settings are writable.                                | Read-only: `enable_quantized_codec` at its default 0 until the operator enables it (plain install), then 1 (coded); `allow_suspicious_codecs` at 0 until enabled for Loom's user (then the LZ4 chain on a fresh install or a rebuild). |
| `MODIFY SETTING index_granularity` | Rejected by OSS `ReplacingMergeTree` (code 472); tolerated.                               | Accepted.                                                                                                                                                                                                                              |
| Lightweight updates                | Supported on recent versions; `ALTER UPDATE` fallback otherwise.                          | Each `UPDATE` is a patch part plus a Keeper entry; statements are batched and back off while mutations are pending.                                                                                                                    |
| `OPTIMIZE … FINAL`                 | Returns after the merge.                                                                  | Returns before the merge completes; code compaction polls `system.merges` on every replica.                                                                                                                                            |
| Filesystem cache                   | No effect on a local disk.                                                                | The client sends `enable_filesystem_cache = 1` on every session.                                                                                                                                                                       |
| Keeper                             | Required: the bundled stack runs an embedded one (`deploy/clickhouse-config/keeper.xml`). | Keeper is available.                                                                                                                                                                                                                   |
| Durability                         | A single node has no replication or backups unless you add them.                          | Replication and backups are managed by the service.                                                                                                                                                                                    |

Before 26.8, a vector-search read with a `WHERE` clause can record wrong entries in the
query condition cache, and a later plain `SELECT` with the same condition can return fewer
rows. When any replica is older, every Loom session turns the cache off when it connects
(`server/core/ch.py`, `condition_cache_unsafe`).

## Invariants

- Every tenant read filters on the identity prefix of the sort key; the exceptions are
  rows addressed by a global id (`erasure_requests`, `oauth_state`) and tables with no
  tenant columns (caches, `idempotency`, `revoked_tokens`, `worker_status`).
- A `ReplacingMergeTree` version row carries every persisted column; row-state predicates
  run after `FINAL`.
- No expression is aliased with the name of a column its `WHERE` filters on.
- Vector statements order by a bare ascending distance with one sort key and no `JOIN`,
  window or `LIMIT BY`; every vector leg filters `embedding_dim > 0`.
- Vector tables are written as new versions.
- Every statement carries a `log_comment` and a class deadline, and runs under a slot of the
  request pool, the streams, the heartbeat or the proof gate.
- `memory_versions` receives every `memory` row, and the column lists match.
- No table that holds memory content has a schema TTL.
- Every `loom.*` table is in `_CENSUS`, `STEP_ONLY_TABLES`, `CANONICAL_OWNER_TABLES` or
  `NO_MEMORY_CONTENT`.
- A derived row is never the only copy of a write: the source row lands first and the
  derivation can be replayed.
- A merged migration file is never edited.

## Source entry points

- `server/core/ch.py`: `set_query_tag`, `statement_class`, `statement_settings`,
  `sequential_reads`, `own_write_reads`; `server/core/ch_writes.py`: `batched_insert_settings`,
  `async_insert_settings`, `unawaited_insert_settings`, `committed_insert_settings`,
  `mirrored_insert_settings`, `dedup_settings`, `insert_dedup_token`;
  `server/core/ch_schema_guard.py`: `pending_tables`.
- `server/core/schema/journal.py`: the journal as data (file order, baselines, statements, the
  objects each file creates or drops).
- `server/core/schema/migrate.py`, `server/core/schema/migrate_lease.py`: the runner, ledger, locks and gated
  settings.
- `server/core/schema/vector_codec_ddl.py`, `server/core/schema/vector_index_ddl.py`,
  `server/core/schema/table_rebuild.py`: apply-time rewrites and rebuilds.
- `server/core/vectors/codes_state.py`, `patch_parts.py`:
  vector read policy.
- `server/core/vectors/index/`: the vector index engine (`IndexSpec`, the state
  statements, the build).
- `server/memory/store/rows.py`, `inserts.py`: the version-row builders.
- `server/knowledge/domain/live_chunks.py`: `live_chunk_sql`, `LIVE_CHUNK_SQL_ALL`.
- `server/erasure/store/census.py`: `_CENSUS`, `STEP_ONLY_TABLES`, `CANONICAL_OWNER_TABLES`,
  `NO_MEMORY_CONTENT`;
  `server/erasure/store/mutations.py`: `LIGHTWEIGHT_PURGE_TABLES`.
- `server/memory/app/after_write.py`: fail-open projections.
- `server/observability/events_stream.py`, `server/observability/audit.py`: telemetry and
  audit rows.
- `server/storage/retention_overrides.py`: TTL composition;
  `server/knowledge/store/blobs.py`: document originals.
- `server/insights/app/ops.py` (`_clickhouse_parts_check`): the parts and merges check.
- `scripts/ops/dump_schema.py`, `table_rebuild.py`, `vector_codec_rebuild.py`: operator
  tools.

## Related

- [Schema reference](../reference/schema.md): every table, generated.
- [Memory architecture](memory-architecture.md): the memory plane's write and read paths.
- [Code index architecture](code-index-architecture.md): the `code_*` tables.
- [Migrations](../development/migrations.md): writing and testing a migration.
- [Troubleshooting](../operations/troubleshooting.md): too many parts, slow inserts.
- [Performance tuning](../guides/performance-tuning.md): traffic classes, vector knobs.
