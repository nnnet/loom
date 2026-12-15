# Schema reference

Loom keeps its ClickHouse state in the `loom` and `loom_telemetry` databases. Under the
Postgres memory authority, Postgres holds live memory, knowledge state and the records
beside them, in the tables
[storage authority](../architecture/storage-authority.md#the-tables) lists. The Postgres
schema is defined by `schemas/pg_migrations/`, and the shape of the ClickHouse databases
by the numbered migrations in `schemas/migrations/`; `schemas/schema.sql` is the result
of applying every ClickHouse migration, dumped from a live server. The table at the end
of this page is generated from `schema.sql`.

## Where the schema comes from

| File                           | What it is                                                                                                                                                                                               |
| ------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `schemas/migrations/NNN_*.sql` | The journal. Applied in numeric order by `loom migrate` (and at boot with `LOOM_BOOT_MIGRATE=true`), each recorded with its SHA-256 in the `loom._migrations` ledger.                                    |
| `schemas/schema.sql`           | The canonical current state: every `loom.*` and `loom_telemetry.*` table, view and materialized view as ClickHouse prints it after a full replay. Read this to understand the shape; never hand-edit it. |
| `scripts/ops/dump_schema.py`   | Writes `schema.sql` (`make schema-dump`) and compares it with a live server (`make schema-check`, run in CI after a replay).                                                                             |

A migration change regenerates the dump in the same pull request:

```bash
docker exec loom-server loom migrate          # or: make migrate
make schema-dump                              # rewrite schemas/schema.sql
python scripts/codegen/docs_reference.py      # regenerate this page's table
```

The dump is taken against a fresh ClickHouse of the version CI pins
(`dev/ci_start_clickhouse.sh`); another server version can print the same
schema differently. Internal tables (`_migrations`, the migration lock and
lease, names starting with `_` or `.`) are left out of the dump, and so of this
page. How to write a migration (additive only, never edit a merged file) is in
[Migrations](../development/migrations.md).

## Reading schema.sql

Each object is one `CREATE … IF NOT EXISTS <database>.<name>` statement, the database
being `loom` or `loom_telemetry`, under a `-- <database>.<name>` comment, tables first,
then views, then materialized views, each group sorted by database (`loom` first), then
by name. A table statement lists its columns, then its skip indexes (`INDEX … TYPE …`)
and projections, then the clauses the table below extracts:

- **`ENGINE`** decides what a read sees. `MergeTree` tables are append-only
  logs. `ReplacingMergeTree(version)` tables keep the latest row per sort key
  and must be read with `FINAL` (or an equivalent `argMax`) to see one row per
  key before merges run. `AggregatingMergeTree` and `SummingMergeTree` hold
  roll-ups that materialized views feed. One `KeeperMap` table (`task_leases`)
  holds task-inbox leases, so a claim is one Keeper write rather than a
  MergeTree part.
- **`ORDER BY`** is the sort and primary key. For tenant data it starts with
  `(org, namespace, …)`, so every tenant-scoped read prunes to one namespace's
  granules first; the key that follows is the row's identity within the
  namespace (`memory_key`, `run_id`, `path`, `pr_number`).
- **`PARTITION BY`** is most often a month of a timestamp (`toYYYYMM(ts)`,
  `toYYYYMM(created_at)`), which bounds merges and lets TTL drop whole parts;
  some registry-style tables partition by `org` or `(org, namespace)`, and many
  small tables are not partitioned. Under the Postgres memory authority the
  memory tables and the tenant-partitioned tables without a vector index are
  created with no partition key
  ([partitioning](../architecture/clickhouse.md#partitioning-and-ttl));
  `schema.sql` shows the ClickHouse authority's layout.
- **`TTL`** is the schema-declared expiry. Most tables declare none: Loom keeps
  memory, knowledge and every other agent-written row until its writer deletes
  it. The TTLs the schema does declare sit on caches, traces, queues and
  operational logs (`embedding_cache`, `code_search_trace`, `events`,
  `idempotency`, …). Operators can add retention and
  tiering for the managed tables (`LOOM_RETENTION_<TABLE>_DAYS`,
  `LOOM_TIERING_<TABLE>_WARM_DAYS` for `audit_log`, `agent_events`, `memory`,
  `memory_embeddings`, `conversations`, `chunks`, `documents`; the memory window also
  expires `memory_versions`) and per namespace (`retention_days`,
  `warm_days` on the namespace row); the leader applies those at boot as one
  `ALTER TABLE … MODIFY TTL` per managed table (`server/storage/retention_overrides.py`),
  and the `retention_reconcile` worker re-applies them on a timer, so a
  deployment's live TTL can differ from this column. See
  [Retention and erasure](../features/memory/retention-and-erasure.md).
- **Indexes** counts the skip indexes by type: `bloom_filter` and `set` for
  equality filters on ids, tags and statuses, `minmax` for time ranges,
  `ngrambf_v1` for substring search on keys, `text` for full-text search.
  Vector search indexes added by hand are not part of the dump.

A materialized view either writes to a target table on every insert into its
source (`TO loom.<target>`, "on insert" below), or is refreshable and recomputes
on a schedule (`REFRESH EVERY …`).

## Column conventions

These hold across the schema; a new table follows them.

- **The identity tuple.** Tenant rows carry `org`, `namespace` and `agent`
  (`LowCardinality(String)`), then `user_id` and `session_id`, plain `String`
  columns that hold the sentinel `'-'` when unset rather than `NULL`, so they
  can sit in a sort key. The
  transport fills them from the request; the first three are required. See
  [Identities and namespaces](../concepts/identities-and-namespaces.md).
- **Server-stamped provenance.** On the tables that carry them, `actor`
  (`human:<subject>` or `process:<subject>`, from the token) and
  `source_class` (`asserted`, `extracted`, `observed`, `derived`, `imported`,
  `external`) are set by the server on every write
  (`server/memory/app/provenance.py`, `server/memory/domain/provenance.py`). A caller cannot name its actor; it may
  only downgrade `source_class` to `external`, `imported` or `derived`.
- **Version columns.** A `ReplacingMergeTree(version)` table's `version` is a
  `UInt64` the writer increases on each new row for a key; other replacing
  tables version by a timestamp (`created_at`, `updated_at`, `seen_at`, …) or
  keep the last inserted row. A new version row
  replaces the whole row under `FINAL`, so every write path carries every
  persisted column forward; for `loom.memory` and `loom.shared` that is the
  row builders in `server/memory/store/rows.py`. A column a writer
  omits reads as its default for every reader.
- **Soft deletion.** Rows are tombstoned, not removed: `tombstoned_at` and a
  `status` enum (`active`, `conflicted`, `tombstoned`, `duplicate`,
  `superseded`, `rejected`, `proposed` on `loom.memory`) say whether a row is
  live. Readers filter on status; apart from an operator-set TTL, rows are
  physically removed only through erasure.
- **Content hashes.** `content_sha256` (`FixedString(64)`) is the hash of a
  row's content. It backs the `if_match_sha256` precondition on writes, the
  attestation columns (`verified_by`, `verified_at`, `verified_sha256`: a
  verification holds only while the hash it was made on still matches), and
  deduplication. The audit log stores hashes, not content.
- **History is a mirror, not the replacing table.** Merges drop superseded
  versions from a `ReplacingMergeTree`, so history lives in an append-only
  mirror: `loom.memory_versions`, filled by `memory_versions_mv` on every insert
  into `loom.memory`. A column added to `loom.memory` is added to the mirror and
  the view in the same migration.
- **Time.** `created_at` and `updated_at` are server time; `valid_at`,
  `valid_to` and `invalid_at` are the fact's own validity (valid time, not
  transaction time).
- **Derived columns** are `MATERIALIZED` (`value_preview`, `value_len` on
  `loom.memory`), computed at insert and never written by the application.

## Which table holds what

[ClickHouse](../architecture/clickhouse.md) covers which plane writes and reads each table
family, why the tables are shaped as they are, and how Loom uses ClickHouse (FINAL, skip
indexes, vector indexes, merges and the settings it depends on).

## How the table is generated

`scripts/codegen/docs_reference.py` (`render_schema`) parses each `CREATE`
statement in `schemas/schema.sql`: the `ENGINE`, `ORDER BY`, `PARTITION BY` and
`TTL` clauses, the types of the skip indexes and the number of projections,
the `loom` tables each view reads, and, for each materialized view, its target, the
`loom` tables it reads and whether it is refreshable. `make lint` fails when the page is stale.

## Tables and views

<!-- BEGIN GENERATED: schema -->
<!-- Generated by `python scripts/codegen/docs_reference.py`; edit the source, not this region. -->
<!-- prettier-ignore-start -->

258 tables, 6 views and 26 materialized views in the `loom` and `loom_telemetry` databases; a `loom_telemetry` object keeps its database prefix.

#### Tables

| Table | Engine | ORDER BY | PARTITION BY | TTL | Indexes |
| --- | --- | --- | --- | --- | --- |
| `acl_versions` | `SummingMergeTree(changes)` | `(org, kind)` |  |  |  |
| `agent_cost_rollup_daily` | `AggregatingMergeTree` | `(org, namespace, agent, day, operation)` | `toYYYYMM(day)` |  |  |
| `agent_events` | `MergeTree` | `(org, namespace, agent, ts)` | `toYYYYMM(ts)` |  | 2 skip index (bloom_filter, minmax) |
| `agent_events_private` | `MergeTree` | `(org, namespace, agent, ts)` | `toYYYYMM(ts)` |  | 2 skip index (bloom_filter, minmax) |
| `agent_run_claims` | `KeeperMap('/loom/agent_run_claims')` |  |  |  |  |
| `agent_runs` | `ReplacingMergeTree(version)` | `(org, namespace, run_id)` |  |  | 2 skip index (bloom_filter) |
| `agent_spend_hourly` | `AggregatingMergeTree` | `(org, namespace, scope, user_id, operation, hour)` | `toYYYYMMDD(ingested_hwm)` | `toDateTime(ingested_hwm) + toIntervalDay(2)` |  |
| `agent_turn_usage` | `ReplacingMergeTree(version)` | `(org, namespace, session_id, message_id)` | `toYYYYMM(turn_at)` |  |  |
| `analysis_canary` | `ReplacingMergeTree` | `id` |  |  |  |
| `analysis_secrets` | `ReplacingMergeTree(version)` | `id` |  |  |  |
| `assistant_service` | `ReplacingMergeTree(version)` | `id` |  |  |  |
| `audit_checkpoints` | `MergeTree` | `window_start` |  |  |  |
| `audit_log` | `MergeTree` | `(org, namespace, event_type, ts)` | `toYYYYMM(ts)` |  | 1 skip index (bloom_filter) |
| `auth_attempts` | `MergeTree` | `(kind, key_sha256, at)` |  | `toDateTime(at) + toIntervalDay(1)` |  |
| `authority_copy` | `MergeTree` | `tuple()` |  |  |  |
| `blacklist` | `ReplacingMergeTree(created_at)` | `(org, namespace, pattern_id)` |  |  |  |
| `blacklist_version` | `ReplacingMergeTree(updated_at)` | `singleton` |  |  |  |
| `blob_uploads` | `MergeTree` | `(org, user_id, namespace, sha256)` |  |  |  |
| `carry_acks` | `ReplacingMergeTree(at)` | `process` |  | `toDateTime(at) + toIntervalDay(1)` |  |
| `categories` | `ReplacingMergeTree(version)` | `(org, namespace, name)` |  |  |  |
| `cell_heartbeats` | `KeeperMap('/loom/cell_heartbeats')` |  |  |  |  |
| `chunk_supersessions` | `ReplacingMergeTree(created_at)` | `(org, namespace, embedding_model, source_uri, doc_version)` |  |  |  |
| `chunk_term_freq` | `AggregatingMergeTree` | `(org, namespace, term)` | `toYYYYMM(df_added_at)` |  |  |
| `chunk_terms` | `ReplacingMergeTree` | `(org, namespace, term, version_id, chunk_idx)` | `cityHash64(org, namespace) % 16` |  |  |
| `chunk_vector_state` | `ReplacingMergeTree(written_at)` | `(org, namespace, slot)` |  |  |  |
| `chunk_vectors` | `MergeTree` | `(org, namespace, embedding_model, source_uri, chunk_idx, doc_version)` | `(org, namespace, embedding_model)` |  | 1 skip index (vector_similarity) |
| `chunks` | `MergeTree` | `(org, namespace, embedding_model, source_uri, chunk_idx)` | `toYYYYMM(created_at)` |  | 5 skip index (bloom_filter, text) |
| `code_answers` | `ReplacingMergeTree(version)` | `(org, namespace, embedding_model, question_id)` |  |  |  |
| `code_backport_gaps` | `ReplacingMergeTree(version)` | `(org, code_namespace, branch_namespace, pr_number)` |  |  |  |
| `code_call_sites_unresolved` | `ReplacingMergeTree(version)` | `(org, namespace, callee_name, path, line, from_symbol_id)` |  |  | 1 skip index (bloom_filter); 1 projection |
| `code_caller_guards` | `ReplacingMergeTree(version)` | `(org, namespace, from_symbol_id, path)` |  |  | 1 skip index (bloom_filter) |
| `code_chunks` | `ReplacingMergeTree(version)` | `(org, namespace, embedding_model, path, chunk_id)` |  |  | 4 skip index (bloom_filter, text) |
| `code_chunks_prefix` | `ReplacingMergeTree(version)` | `(org, namespace, embedding_model, path, chunk_id)` |  |  |  |
| `code_commit_cache` | `ReplacingMergeTree(created_at)` | `(org, namespace, key)` | `toYYYYMMDD(created_at)` | `created_at + toIntervalDay(7)` |  |
| `code_context_packs` | `ReplacingMergeTree(version)` | `(org, namespace, pr_number)` |  |  |  |
| `code_contract_facets` | `ReplacingMergeTree(version)` | `(org, namespace, facet_kind, name, path, ordinal)` |  |  | 1 skip index (bloom_filter) |
| `code_coverage_files` | `ReplacingMergeTree(version)` | `(org, namespace, path)` |  |  |  |
| `code_coverage_watches` | `ReplacingMergeTree(version)` | `(org, namespace, commit_sha, inbox)` |  |  |  |
| `code_doc_stats` | `ReplacingMergeTree(version)` | `(org, namespace, chunk_id)` |  |  |  |
| `code_edges` | `ReplacingMergeTree(version)` | `(org, namespace, tier, to_symbol_id, edge_kind, from_symbol_id, path, line)` |  |  | 2 skip index (bloom_filter); 2 projection |
| `code_files` | `ReplacingMergeTree(version)` | `(org, namespace, path)` |  |  |  |
| `code_gh_items` | `ReplacingMergeTree(version)` | `(org, namespace, number)` |  |  |  |
| `code_hook_events` | `ReplacingMergeTree` | `(org, namespace, ts, session_id, event_id)` | `toYYYYMM(ts)` | `toDateTime(ts) + toIntervalDay(180)` | 2 skip index (bloom_filter) |
| `code_index_state` | `ReplacingMergeTree(version)` | `(org, namespace, state_key)` |  |  |  |
| `code_pr_history` | `ReplacingMergeTree(version)` | `(org, namespace, pr_number)` |  |  | 3 skip index (bloom_filter, minmax) |
| `code_pr_reviews` | `ReplacingMergeTree(version)` | `(org, namespace, path, pr_number, comment_id)` |  |  |  |
| `code_repair_done` | `ReplacingMergeTree` | `(org, namespace, head, path, source, model, qualified_name, row_id, version)` |  |  |  |
| `code_repo_groups` | `ReplacingMergeTree(version)` | `(org, repo_group)` |  |  |  |
| `code_repos` | `ReplacingMergeTree(version)` | `(org, namespace)` |  |  |  |
| `code_review_briefs` | `ReplacingMergeTree(version)` | `(org, namespace, pr_number, merge_sha)` |  |  |  |
| `code_run_links` | `ReplacingMergeTree(version)` | `(org, repo_id, pr_number, namespace, run_id, sha)` | `toYYYYMM(recorded_at)` |  | 2 skip index (bloom_filter) |
| `code_scip_batches` | `ReplacingMergeTree(version)` | `(org, namespace, batch_id)` | `toYYYYMM(created_at)` | `created_at + toIntervalDay(30)` |  |
| `code_scip_parts` | `MergeTree` | `(org, namespace, batch_id, seq)` | `toYYYYMM(created_at)` | `created_at + toIntervalDay(7)` |  |
| `code_search_memo` | `ReplacingMergeTree(created_at)` | `(org, namespace, key)` |  | `created_at + toIntervalMinute(60)` |  |
| `code_search_outcome` | `MergeTree` | `(org, namespace, trace_run_id, ts)` | `toYYYYMM(ts)` | `ts + toIntervalDay(180)` |  |
| `code_search_trace` | `MergeTree` | `(org, namespace, ts)` | `toYYYYMM(ts)` | `ts + toIntervalDay(180)` | 2 skip index (bloom_filter) |
| `code_summaries` | `ReplacingMergeTree(version)` | `(org, namespace, embedding_model, scope_type, scope_path)` |  |  |  |
| `code_symbol_ids` | `ReplacingMergeTree` | `(org, namespace, symbol_id, tier, qualified_name)` |  |  |  |
| `code_symbol_names` | `ReplacingMergeTree` | `(org, namespace, name, tier, qualified_name, symbol_id)` |  |  |  |
| `code_symbol_stats` | `ReplacingMergeTree(version)` | `(org, namespace, symbol_id)` |  |  |  |
| `code_symbols` | `ReplacingMergeTree(version)` | `(org, namespace, tier, qualified_name, symbol_id)` |  |  | 4 skip index (bloom_filter, ngrambf_v1) |
| `code_term_df` | `MergeTree` | `(org, namespace, term)` |  |  |  |
| `code_term_freq` | `AggregatingMergeTree` | `(org, namespace, term)` |  |  |  |
| `code_test_facets` | `ReplacingMergeTree(version)` | `(org, namespace, path, facet_kind, name, ordinal)` |  |  | 2 skip index (bloom_filter, set) |
| `code_test_map` | `ReplacingMergeTree(version)` | `(org, namespace, src_path, method, test_path)` |  |  | 1 skip index (bloom_filter) |
| `code_unit_risk` | `ReplacingMergeTree(version)` | `(org, namespace, unit_id)` |  |  |  |
| `code_unit_signal` | `SummingMergeTree((positive, negative))` | `(org, namespace, unit_id)` |  |  |  |
| `collections` | `ReplacingMergeTree(version)` | `(org, namespace)` |  |  |  |
| `conflict_allowlist` | `ReplacingMergeTree(allowed_at)` | `(org, namespace, memory_key_a, memory_key_b)` |  |  |  |
| `connected_accounts` | `ReplacingMergeTree(version)` | `(org, subject, kind)` |  |  |  |
| `consolidation_runs` | `MergeTree` | `(org, namespace, ran_at, run_id)` | `toYYYYMM(ran_at)` | `ran_at + toIntervalDay(180)` |  |
| `context_blobs` | `ReplacingMergeTree(version)` | `(org, namespace, blob_key)` | `toYYYYMM(expires_at)` | `expires_at + toIntervalDay(1)` |  |
| `conversation_embeddings` | `ReplacingMergeTree(ts)` | `(org, namespace, embedding_model, thread_id, msg_id)` | `toYYYYMM(ts)` |  |  |
| `conversation_threads` | `ReplacingMergeTree(updated_at)` | `(org, namespace, thread_id)` | `toYYYYMM(created_at)` |  |  |
| `conversations` | `MergeTree` | `(org, namespace, thread_id, ts, msg_id)` | `toYYYYMM(ts)` |  | 1 skip index (text) |
| `corrections` | `ReplacingMergeTree(version)` | `(org, namespace, correction_id)` |  |  |  |
| `dataset_rows` | `MergeTree` | `(org, namespace, dataset_id, snapshot_id, row_id)` |  |  |  |
| `datasets` | `ReplacingMergeTree(version)` | `(org, namespace, source_uri, dataset_id, doc_version)` |  |  |  |
| `decision_reviews` | `MergeTree` | `(org, namespace, memory_id, at)` |  |  | 1 skip index (minmax) |
| `decision_sources` | `ReplacingMergeTree(version)` | `(org, namespace, agent, user_id, session_id, memory_key, doc_namespace, source_uri)` |  |  | 2 skip index (bloom_filter) |
| `delete_version_checks` | `ReplacingMergeTree(updated_at)` | `(org, namespace, agent, user_id, session_id, memory_key, tombstone)` |  | `created_at + toIntervalDay(30)` |  |
| `deployment_config` | `ReplacingMergeTree(version)` | `name` |  |  |  |
| `derived_facts` | `MergeTree` | `(org, namespace, subject, predicate, category)` | `toYYYYMM(created_at)` |  |  |
| `discussion_turns` | `ReplacingMergeTree(version)` | `(org, namespace, source_uri, revision)` |  |  | 1 skip index (bloom_filter) |
| `document_anchors` | `ReplacingMergeTree(version)` | `(org, code_namespace, path, qualified_name, namespace, source_uri, anchor_key)` |  |  | 3 skip index (bloom_filter) |
| `document_blobs` | `ReplacingMergeTree(created_at)` | `(org, namespace, sha256)` |  |  |  |
| `document_drafts` | `ReplacingMergeTree(version)` | `(org, namespace, source_uri, draft_id)` |  |  | 1 skip index (bloom_filter) |
| `document_link_targets` | `ReplacingMergeTree(version)` | `(org, target_namespace, target_key, kind, namespace, source_uri, edge_id)` |  |  |  |
| `document_links` | `ReplacingMergeTree(version)` | `(org, namespace, source_uri, kind, edge_id)` |  |  |  |
| `document_mark_events` | `MergeTree` | `(org, repo_id, day, namespace, source_uri, mark_id)` | `toYYYYMM(day)` | `day + toIntervalDay(400)` |  |
| `document_marks` | `ReplacingMergeTree(version)` | `(org, namespace, source_uri, cause, mark_id)` |  |  |  |
| `document_open_marks` | `ReplacingMergeTree(version)` | `(org, namespace, source_uri, section_key, cause)` |  |  |  |
| `document_parses` | `ReplacingMergeTree(version)` | `(org, namespace, source_uri)` |  |  |  |
| `document_removals` | `ReplacingMergeTree(version)` | `(org, namespace, address_sha256, removal_id)` |  |  | 2 skip index (minmax, set) |
| `document_rules` | `ReplacingMergeTree(version)` | `(org, namespace)` |  |  |  |
| `documents` | `ReplacingMergeTree(version)` | `(org, namespace, source_uri)` | `toYYYYMM(ingested_at)` |  | 2 skip index (bloom_filter) |
| `embedder_calibration` | `ReplacingMergeTree(version)` | `embedder_model` |  |  |  |
| `embedding_cache` | `ReplacingMergeTree(created_at)` | `(model, key)` |  | `created_at + toIntervalDay(30)` |  |
| `entity_canonical_map` | `ReplacingMergeTree(version)` | `(org, namespace, mention_text)` | `org` |  | 1 skip index (bloom_filter); 1 projection |
| `entity_communities` | `ReplacingMergeTree(version)` | `(org, namespace, level, entity)` |  |  |  |
| `entity_decisions` | `ReplacingMergeTree(version)` | `(org, namespace, name, decision_id)` |  |  |  |
| `entity_degree` | `SummingMergeTree` | `(org, namespace, entity)` |  |  |  |
| `entity_edge_memories` | `ReplacingMergeTree(seen_at)` | `(org, namespace, entity_a, entity_b, memory_key)` | `toYYYYMM(seen_at)` |  |  |
| `entity_edge_rows` | `ReplacingMergeTree` | `(org, namespace, memory_id, user_id, content_sha256, entity_a, entity_b)` |  |  | 1 skip index (bloom_filter); 1 projection |
| `entity_edges` | `MergeTree` | `(org, namespace, entity_a, entity_b)` | `toYYYYMM(last_seen)` |  | 3 skip index (minmax) |
| `entity_name_keys` | `ReplacingMergeTree` | `(org, namespace, kind, key, clen, name)` |  |  |  |
| `entity_summaries` | `ReplacingMergeTree(version)` | `(org, namespace, agent, user_id, entity, embedding_model)` | `toYYYYMM(created_at)` |  |  |
| `entity_triple_memories` | `ReplacingMergeTree(seen_at)` | `(org, namespace, subject, relation, object, memory_key)` | `toYYYYMM(seen_at)` |  |  |
| `entity_triple_rows` | `ReplacingMergeTree` | `(org, namespace, memory_id, user_id, content_sha256, subject, relation, object, inferred)` |  |  | 1 skip index (bloom_filter); 1 projection |
| `entity_triples` | `MergeTree` | `(org, namespace, subject, relation, object)` | `toYYYYMM(last_seen)` |  | 3 skip index (minmax) |
| `entity_type_rows` | `ReplacingMergeTree` | `(org, namespace, entity, entity_type, memory_id, user_id, content_sha256, agent, session_id, memory_key)` |  |  | 1 skip index (bloom_filter) |
| `entity_vectors` | `ReplacingMergeTree(created_at)` | `(org, namespace, agent, user_id, entity_text, memory_key)` | `toYYYYMM(created_at)` |  |  |
| `erasure_hold_waits` | `ReplacingMergeTree(version)` | `(org, namespace, erasure_id, source_uri)` |  |  |  |
| `erasure_requests` | `ReplacingMergeTree(version)` | `id` |  | `requested_at + toIntervalDay(90), requested_at + toIntervalDay(7) WHERE scope_type = 'session'` | 1 projection |
| `erasure_reversals` | `ReplacingMergeTree(version)` | `(org, erasure_id, memory_id)` |  | `restored_at + toIntervalYear(5)` |  |
| `events` | `MergeTree` | `(org, namespace, kind, ts)` | `toYYYYMM(ts)` | `toDateTime(ts) + toIntervalDay(30)` |  |
| `extraction_policies` | `ReplacingMergeTree(version)` | `(org, namespace)` |  |  |  |
| `frontend_assets` | `ReplacingMergeTree(published_at)` | `path` |  | `published_at + toIntervalDay(30)` |  |
| `graph_projections` | `KeeperMap('/loom/graph_projections')` |  |  |  |  |
| `idempotency` | `ReplacingMergeTree(created_at)` | `idempotency_key` |  | `expires_at` |  |
| `instance_transfer_orgs` | `ReplacingMergeTree` | `(org, transfer_id)` |  | `toDateTime(expires_at) + toIntervalDay(31)` |  |
| `instance_transfer_parts` | `ReplacingMergeTree` | `(transfer_id, seq)` |  | `toDateTime(expires_at)` |  |
| `instance_transfers` | `ReplacingMergeTree(version)` | `id` |  | `toDateTime(expires_at) + toIntervalDay(30)` |  |
| `instances` | `KeeperMap('/loom/instances')` |  |  |  |  |
| `keyring_readers` | `MergeTree` | `(seen_at, process)` |  | `toDateTime(seen_at) + toIntervalDay(1)` |  |
| `knowledge_gaps` | `MergeTree` | `(org, namespace, build, gap_id)` |  | `built_at + toIntervalDay(7)` |  |
| `knowledge_group_members` | `ReplacingMergeTree(version)` | `(org, namespace, source_id, group)` |  |  |  |
| `knowledge_ingest_cancels` | `MergeTree` | `(org, namespace, ingestion_id)` |  | `toDateTime(requested_at) + toIntervalDay(30)` |  |
| `knowledge_ingestions` | `ReplacingMergeTree(version)` | `(org, namespace, ingestion_id)` |  | `toDateTime(updated_at) + toIntervalDay(30)` |  |
| `knowledge_mirror_latch` | `KeeperMap('/loom/knowledge_mirror_latch')` |  |  |  |  |
| `knowledge_mirrors` | `ReplacingMergeTree(version)` | `(org, namespace, mirror)` |  |  |  |
| `knowledge_reports` | `ReplacingMergeTree(version)` | `(org, namespace, report_id)` |  |  |  |
| `knowledge_schema_checks` | `MergeTree` | `(org, namespace, target_kind, target_key, agent, at)` |  |  |  |
| `knowledge_source_listings` | `ReplacingMergeTree(version)` | `(org, namespace, source_id)` |  |  |  |
| `knowledge_source_push` | `ReplacingMergeTree(version)` | `(org, namespace, source_id)` |  |  |  |
| `knowledge_sources` | `ReplacingMergeTree(version)` | `(org, namespace, name)` |  |  |  |
| `knowledge_suite_drafts` | `MergeTree` | `(org, namespace, suite, case_id, drafted_at)` |  |  |  |
| `knowledge_suite_results` | `MergeTree` | `(org, namespace, memory_key, suite, recorded_at)` |  |  |  |
| `knowledge_suites` | `MergeTree` | `(org, namespace, suite, revision)` |  |  |  |
| `knowledge_uploads` | `MergeTree` | `(org, namespace, upload_id)` |  | `toDateTime(expires_at) + toIntervalDay(7)` |  |
| `learnings_queue` | `ReplacingMergeTree(version)` | `(org, namespace, candidate_id)` | `toYYYYMM(proposed_at)` |  |  |
| `learnings_supporters` | `MergeTree` | `(org, namespace, candidate_id, user_id, session_id)` |  |  |  |
| `legal_holds` | `ReplacingMergeTree(version)` | `(org, namespace, hold_no)` |  |  |  |
| `llm_response_cache` | `ReplacingMergeTree(created_at)` | `(model, key)` |  | `created_at + toIntervalDay(7)` |  |
| `machine_identities` | `ReplacingMergeTree(version)` | `name` |  |  |  |
| `memory` | `ReplacingMergeTree(version)` | `(org, namespace, agent, user_id, session_id, memory_key)` | `toYYYYMM(created_at)` |  | 11 skip index (bloom_filter, minmax, ngrambf_v1, set) |
| `memory_ask_precedents` | `ReplacingMergeTree(version)` | `(org, namespace, precedent_key)` |  | `created_at + toIntervalDay(30)` |  |
| `memory_belief_sources` | `ReplacingMergeTree(created_at)` | `(org, namespace, memory_key, evidence_id)` |  |  |  |
| `memory_categories` | `ReplacingMergeTree(created_at)` | `(org, namespace, memory_key, category_id)` |  |  |  |
| `memory_chunk_sources` | `ReplacingMergeTree(created_at)` | `(org, namespace, session_id, chunk_index, memory_key, evidence_id)` | `toYYYYMM(created_at)` |  |  |
| `memory_chunks` | `ReplacingMergeTree(created_at)` | `(org, namespace, session_id, chunk_index, content_sha256)` | `toYYYYMM(created_at)` |  |  |
| `memory_code_link_queue` | `MergeTree` | `queued_at` | `toDate(queued_at)` | `toDateTime(queued_at) + toIntervalDay(7)` |  |
| `memory_code_links` | `ReplacingMergeTree(version)` | `(org, code_namespace, path, qualified_name, namespace, memory_id)` |  |  | 4 skip index (bloom_filter) |
| `memory_copy_rule_runs` | `ReplacingMergeTree(version)` | `(org, namespace, rule_id)` |  |  |  |
| `memory_copy_rules` | `ReplacingMergeTree(version)` | `(org, namespace, rule_id)` |  |  |  |
| `memory_doc_stats` | `ReplacingMergeTree(version)` | `(org, namespace, agent, user_id, session_id, scope, embedding_model, memory_key)` |  |  |  |
| `memory_drops` | `MergeTree` | `(org, namespace, stage, reason, ts)` |  | `ts + toIntervalDay(30)` |  |
| `memory_embeddings` | `ReplacingMergeTree(version)` | `(org, namespace, agent, user_id, session_id, scope, embedding_model, memory_key)` | `toYYYYMM(created_at)` |  | 12 skip index (bloom_filter, minmax, ngrambf_v1, set) |
| `memory_event_refs` | `ReplacingMergeTree(version)` | `(org, namespace, memory_id, code_namespace, ref)` |  |  |  |
| `memory_evidence` | `ReplacingMergeTree(created_at)` | `(org, namespace, agent, user_id, session_id, observed_at, evidence_id)` | `toYYYYMM(created_at)` |  | 2 skip index (bloom_filter, text) |
| `memory_exposure_breadth_hourly` | `AggregatingMergeTree` | `(org, namespace, actor, agent, hour)` | `toYYYYMM(hour)` | `hour + toIntervalDay(180)` |  |
| `memory_exposures` | `MergeTree` | `(org, namespace, actor, ts)` | `toYYYYMM(ts)` | `ts + toIntervalDay(180)` |  |
| `memory_extraction_queue` | `ReplacingMergeTree(version)` | `(org, namespace, agent, user_id, session_id, queue_id)` | `toYYYYMM(enqueued_at)` | `enqueued_at + toIntervalDay(30)` |  |
| `memory_instruction_refs` | `ReplacingMergeTree(version)` | `(org, repo_id, namespace, memory_id)` |  |  | 1 skip index (bloom_filter) |
| `memory_projection_failures` | `MergeTree` | `(org, namespace, projection, created_at, failure_id)` |  | `coalesce(resolved_at, created_at) + toIntervalDay(30) WHERE status = 'resolved'` |  |
| `memory_record_conflicts` | `ReplacingMergeTree(version)` | `(org, namespace, schema_name, memory_key, field_name, incoming_record_id)` |  |  |  |
| `memory_record_fields` | `ReplacingMergeTree(version)` | `(org, namespace, schema_name, field_name, record_id)` |  |  | 1 skip index (bloom_filter) |
| `memory_record_versions` | `ReplacingMergeTree` | `(org, namespace, schema_name, memory_key, record_id, version)` | `toYYYYMM(created_at)` |  | 1 skip index (bloom_filter) |
| `memory_records` | `ReplacingMergeTree(version)` | `(org, namespace, schema_name, memory_key, record_id)` |  |  | 1 skip index (bloom_filter) |
| `memory_refusals` | `MergeTree` | `(org, scope_kind, scope_value, user_id, kind, units, digest)` |  |  |  |
| `memory_reinforcement` | `ReplacingMergeTree(version)` | `(org, namespace, agent, user_id, memory_key)` |  |  |  |
| `memory_schema_fields` | `ReplacingMergeTree(version)` | `(org, namespace, schema_id, field_name)` |  |  |  |
| `memory_schemas` | `ReplacingMergeTree(version)` | `(org, namespace, name)` |  |  |  |
| `memory_served_daily` | `SummingMergeTree` | `(org, namespace, memory_id, agent, day)` | `toYYYYMM(day)` |  |  |
| `memory_spelling_freq` | `AggregatingMergeTree` | `(org, namespace, word, spelling)` |  |  |  |
| `memory_term_freq` | `AggregatingMergeTree` | `(org, namespace, term)` | `toYYYYMM(df_added_at)` |  |  |
| `memory_usage_events` | `MergeTree` | `(org, namespace, memory_id, ts)` | `toYYYYMM(ts)` |  | 3 skip index (bloom_filter, minmax) |
| `memory_usage_totals` | `SummingMergeTree` | `(org, namespace, memory_id)` |  |  | 1 projection |
| `memory_user_corrections` | `ReplacingMergeTree(version)` | `(org, namespace, kind, author, event_id)` | `toYYYYMM(observed_at)` |  | 2 skip index (bloom_filter) |
| `memory_vector_state` | `ReplacingMergeTree(written_at)` | `(org, namespace, slot)` |  |  |  |
| `memory_vectors` | `MergeTree` | `(org, namespace, embedding_model, scope, agent, user_id, session_id, memory_key, version)` | `(org, namespace, embedding_model, scope)` |  | 1 skip index (vector_similarity) |
| `memory_versions` | `ReplacingMergeTree` | `(org, namespace, agent, user_id, session_id, memory_key, version)` | `toYYYYMM(created_at)` |  | 2 skip index (bloom_filter); 1 projection |
| `memory_webhook_attempts` | `MergeTree` | `(event_id, version)` | `toDate(recorded_at)` | `toDateTime(recorded_at) + toIntervalDay(3)` |  |
| `memory_webhook_outbox` | `MergeTree` | `(org, namespace, webhook_id, occurred_at, event_id)` | `toDate(occurred_at)` | `toDateTime(occurred_at) + toIntervalDay(3)` |  |
| `memory_webhooks` | `ReplacingMergeTree(version)` | `(org, namespace, webhook_id)` |  |  |  |
| `namespace_calibration_result` | `ReplacingMergeTree(version)` | `(org, namespace)` |  |  |  |
| `namespace_finding_counts` | `ReplacingMergeTree(version)` | `(org, namespace, day)` | `toYYYYMM(day)` | `day + toIntervalDay(400)` |  |
| `namespace_grants` | `ReplacingMergeTree(version)` | `(org, namespace, subject)` | `org` |  |  |
| `namespace_guides` | `MergeTree` | `(org, namespace, revision)` |  |  |  |
| `namespace_invites` | `ReplacingMergeTree(version)` | `(org, namespace, invite_id)` |  | `toDateTime(expires_at) + toIntervalDay(7)` |  |
| `namespace_ontology` | `ReplacingMergeTree(version)` | `(org, namespace, kind, name)` | `org` |  |  |
| `namespace_policies` | `ReplacingMergeTree(version)` | `(org, namespace, policy_id)` |  |  |  |
| `namespace_snapshots` | `MergeTree` | `(org, source_namespace, created_at)` | `org` |  |  |
| `namespace_types` | `ReplacingMergeTree(updated_at)` | `(org, namespace, memory_type)` | `org` |  |  |
| `namespace_visits` | `ReplacingMergeTree(version)` | `(org, subject, namespace)` | `org` |  |  |
| `namespace_write_keys` | `KeeperMap('/loom/namespace_write_keys')` |  |  |  |  |
| `namespace_write_marks` | `AggregatingMergeTree` | `(org, namespace, plane)` |  |  |  |
| `namespaces` | `ReplacingMergeTree(updated_at)` | `(org, namespace)` | `org` |  |  |
| `oauth_signin_state` | `KeeperMap('/loom/oauth_signin_state', 2000000)` |  |  |  |  |
| `oauth_state` | `ReplacingMergeTree(version)` | `(record_type, id)` | `record_type` | `created_at + toIntervalDay(90)` |  |
| `operator_edges` | `ReplacingMergeTree(created_at)` | `(org, namespace, from_key, to_key, relation)` | `toYYYYMM(created_at)` |  | 1 skip index (bloom_filter) |
| `org_admins` | `ReplacingMergeTree(version)` | `(org, subject)` |  |  |  |
| `org_deletions` | `ReplacingMergeTree(version)` | `org` |  |  |  |
| `org_directory` | `ReplacingMergeTree(version)` | `org` |  |  |  |
| `org_model_calls` | `ReplacingMergeTree(version)` | `org` |  |  |  |
| `org_retention` | `ReplacingMergeTree(version)` | `org` |  |  |  |
| `policy_decisions` | `MergeTree` | `(org, namespace, ts)` | `toYYYYMM(ts)` | `toDateTime(ts) + toIntervalDay(90)` |  |
| `principal_groups` | `ReplacingMergeTree(version)` | `(org, group_id)` |  |  |  |
| `procedure_runs` | `MergeTree` | `(org, namespace, memory_key, ts)` | `toYYYYMM(ts)` |  |  |
| `profile_schemas` | `ReplacingMergeTree(version)` | `(org, namespace)` |  |  |  |
| `provider_configuration` | `ReplacingMergeTree(version)` | `config_id` |  |  |  |
| `qa_fail_hours` | `ReplacingMergeTree(version)` | `(org, qa_namespace, hour)` |  |  |  |
| `qa_item_embeddings` | `ReplacingMergeTree(version)` | `(org, namespace, kind, number)` |  |  |  |
| `qa_link_candidates` | `ReplacingMergeTree(version)` | `(org, qa_namespace, issue_number, pr_number)` |  |  |  |
| `qa_rollup_days` | `ReplacingMergeTree(version)` | `(org, qa_namespace, day)` |  |  |  |
| `qa_sources` | `ReplacingMergeTree(version)` | `(org, name)` |  |  |  |
| `qa_test_daily` | `ReplacingMergeTree(version)` | `(org, qa_namespace, test_name, day)` |  |  |  |
| `query_history_sources` | `ReplacingMergeTree(version)` | `(org, namespace, name)` |  |  |  |
| `query_nodes` | `AggregatingMergeTree` | `(org, namespace, query_hash)` |  |  |  |
| `read_receipts` | `MergeTree` | `(org, namespace, kind, item_key, ts)` | `toYYYYMM(ts)` | `ts + toIntervalDay(190)` | 3 skip index (bloom_filter, minmax) |
| `retention_backfills` | `ReplacingMergeTree(updated_at)` | `(table_name, stamp)` |  |  |  |
| `retention_restamps` | `ReplacingMergeTree(updated_at)` | `(org, namespace, table_name)` |  |  |  |
| `retention_tables` | `ReplacingMergeTree(updated_at)` | `table_name` |  |  |  |
| `revoked_tokens` | `ReplacingMergeTree(version)` | `jti` |  | `toDateTime(expires_at) + toIntervalDay(10)` |  |
| `run_checks` | `ReplacingMergeTree(version)` | `(org, namespace, run_id, check_id)` | `toYYYYMM(ran_at)` |  |  |
| `run_intents` | `AggregatingMergeTree` | `(org, repo_id, path, symbol, namespace, run_id, source, kind, actor)` | `toYYYYMMDD(last_seen)` | `toDateTime(last_seen) + toIntervalDay(30)` | 1 skip index (bloom_filter) |
| `run_state` | `ReplacingMergeTree(version)` | `(org, namespace, run_id)` |  | `toDateTime(updated_at) + toIntervalDay(30)` | 1 skip index (bloom_filter) |
| `runtime_overrides` | `ReplacingMergeTree(version)` | `(kind, key)` |  |  |  |
| `scim_users` | `ReplacingMergeTree(version)` | `id` |  |  |  |
| `search_misses` | `MergeTree` | `(org, namespace, ts)` | `toYYYYMM(ts)` | `ts + toIntervalDay(16)` |  |
| `search_trace_log` | `MergeTree` | `(org, namespace, ts)` | `toYYYYMM(ts)` | `ts + toIntervalDay(180)` |  |
| `service_accounts` | `ReplacingMergeTree(version)` | `(org, name)` | `org` |  |  |
| `session_brief_revisions` | `MergeTree` | `(org, namespace, brief_key, revision, version)` |  |  |  |
| `session_briefs` | `ReplacingMergeTree(version)` | `(org, namespace, brief_key)` |  |  |  |
| `session_outcomes_by_user` | `ReplacingMergeTree(version)` | `(org, namespace, agent, user_id, session_id)` |  |  |  |
| `session_summaries` | `ReplacingMergeTree(version)` | `(org, namespace, agent, user_id, session_id, embedding_model)` | `toYYYYMM(created_at)` |  |  |
| `session_term_freq` | `AggregatingMergeTree` | `(org, namespace, corpus, term_hash, month)` |  |  |  |
| `shared` | `ReplacingMergeTree(version)` | `(org, namespace, memory_key)` | `(org, namespace)` |  |  |
| `shared_versions` | `ReplacingMergeTree` | `(org, namespace, memory_key, version)` | `toYYYYMM(promoted_at)` |  |  |
| `signing_keys` | `ReplacingMergeTree(version)` | `kid` |  |  |  |
| `skills` | `MergeTree` | `(org, namespace, name, seq)` |  |  |  |
| `sql_access` | `ReplacingMergeTree(updated_at)` | `(user_name, org, namespace)` |  |  | 1 projection |
| `sso_links` | `ReplacingMergeTree(version)` | `(email, org, namespace)` |  |  | 1 projection |
| `stewardship_events` | `MergeTree` | `(org, namespace, target_kind, target_key, agent, at)` |  |  |  |
| `storage_authority` | `ReplacingMergeTree(epoch)` | `tuple()` |  |  |  |
| `subject_last_seen` | `AggregatingMergeTree` | `(org, subject)` |  |  |  |
| `task_events` | `MergeTree` | `(org, inbox, seq)` | `toYYYYMM(ts)` |  | 1 skip index (bloom_filter) |
| `task_inboxes` | `ReplacingMergeTree(version)` | `(org, inbox)` |  |  |  |
| `task_leases` | `KeeperMap('/loom/task_leases')` |  |  |  |  |
| `task_poster_policies` | `ReplacingMergeTree(version)` | `(org, inbox, poster, kind)` |  |  |  |
| `task_webhook_cursor` | `ReplacingMergeTree(version)` | `(org, inbox)` |  |  |  |
| `tasks` | `ReplacingMergeTree(version)` | `(org, inbox, task_id)` |  |  | 1 skip index (bloom_filter) |
| `usage_acted_credits` | `ReplacingMergeTree(credited_at)` | `pair_sha256` |  | `first_write + toIntervalDay(3)` |  |
| `usage_meter` | `ReplacingMergeTree(version)` | `(org, day, meter, process)` | `toYYYYMM(day)` | `day + toIntervalDay(400)` |  |
| `user_state` | `ReplacingMergeTree(version)` | `(org, subject)` | `org` |  |  |
| `worker_status` | `ReplacingMergeTree(version)` | `(worker, instance_label, pass_started)` |  | `toDateTime(pass_started) + toIntervalDay(30)` |  |
| `working_memory` | `ReplacingMergeTree(version)` | `(org, namespace, agent, user_id, session_id, run_id, block_key)` | `(org, namespace)` |  |  |
| `loom_telemetry.sli_minute` | `AggregatingMergeTree` | `(slo_class, minute, operation, transport, traffic_class, org)` | `toYYYYMM(ingested_hwm)` | `minute + toIntervalDay(400)` |  |

#### Views

| View | Reads from |
| --- | --- |
| `sql_v1_agent_events` | `agent_events`, `agent_events_private`, `code_repos`, `namespaces`, `sql_access` |
| `sql_v1_conversations` | `code_repos`, `conversations`, `namespaces`, `sql_access` |
| `sql_v1_memories` | `code_repos`, `memory`, `namespaces`, `sql_access` |
| `sql_v1_memory_history` | `code_repos`, `memory_versions`, `namespaces`, `sql_access` |
| `sql_v1_runs` | `agent_runs`, `code_repos`, `namespaces`, `sql_access` |
| `sql_v1_usage_daily` | `agent_events`, `agent_events_private`, `code_repos`, `namespaces`, `sql_access` |

#### Materialized views

| View | Writes to | Reads from | Runs |
| --- | --- | --- | --- |
| `agent_cost_rollup_refresh` | `agent_cost_rollup_daily` | `agent_events`, `agent_events_private` | refreshable, every 1 minute |
| `agent_spend_hourly_refresh` | `agent_spend_hourly` | `agent_events`, `agent_events_private` | refreshable, every 1 minute |
| `chunk_context_term_freq_mv` | `chunk_term_freq` | `chunks` | on insert |
| `chunk_term_freq_mv` | `chunk_term_freq` | `chunks` | on insert |
| `chunk_terms_mv` | `chunk_terms` | `chunks` | on insert |
| `code_doc_stats_mv` | `code_doc_stats` | `code_chunks` | on insert |
| `code_symbol_ids_mv` | `code_symbol_ids` | `code_symbols` | on insert |
| `code_symbol_names_mv` | `code_symbol_names` | `code_symbols` | on insert |
| `code_term_df_refresh` | `code_term_df` | `code_doc_stats`, `code_term_freq` | refreshable, after 1 hour |
| `code_term_freq_mv` | `code_term_freq` | `code_chunks` | on insert |
| `conversation_term_freq_mv` | `session_term_freq` | `conversations` | on insert |
| `document_link_targets_mv` | `document_link_targets` | `document_links` | on insert |
| `entity_degree_mv` | `entity_degree` | `entity_edges` | on insert |
| `evidence_term_freq_mv` | `session_term_freq` | `memory_evidence` | on insert |
| `memory_code_link_queue_mv` | `memory_code_link_queue` | `memory` | on insert |
| `memory_doc_stats_refresh` | `memory_doc_stats` | `memory_embeddings` | refreshable, every 1 minute |
| `memory_exposure_breadth_hourly_refresh` | `memory_exposure_breadth_hourly` | `memory_exposures` | refreshable, every 1 minute |
| `memory_record_versions_mv` | `memory_record_versions` | `memory_records` | on insert |
| `memory_spelling_freq_refresh` | `memory_spelling_freq` | `memory_embeddings` | refreshable, every 1 minute |
| `memory_term_freq_refresh` | `memory_term_freq` | `memory_embeddings` | refreshable, every 1 minute |
| `memory_usage_totals_mv` | `memory_usage_totals` | `memory_usage_events` | on insert |
| `memory_versions_mv` | `memory_versions` | `memory` | on insert |
| `session_brief_revisions_mv` | `session_brief_revisions` | `session_briefs` | on insert |
| `shared_versions_mv` | `shared_versions` | `shared` | on insert |
| `subject_last_seen_refresh` | `subject_last_seen` | `agent_events`, `agent_events_private` | refreshable, every 1 minute |
| `loom_telemetry.sli_minute_refresh` | `loom_telemetry.sli_minute` | `agent_events` | refreshable, every 1 minute |

<!-- prettier-ignore-end -->
<!-- END GENERATED: schema -->

## Related

- [ClickHouse](../architecture/clickhouse.md): table families and their owners, engines,
  indexes and query patterns.
- [Migrations](../development/migrations.md): writing a migration.
- [Adding a table](../development/adding-a-table.md).
- [Upgrades](../operations/upgrades.md): how migrations run on a deployment.
