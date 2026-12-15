"""The migration journal and the schema it produces.

CH-free: these parse the migration files and the canonical dump. `make
schema-check` pins the dump byte for byte against a replay; these pin the
storage contracts a later edit must not break.
"""

from __future__ import annotations

import re
from pathlib import Path

from server.core.schema.partition_layout import TENANT_PARTITIONED
from tests.unit.schema_ddl import ddl, objects, schema_text, tables, ttl, views

MIGRATIONS = Path(__file__).resolve().parents[2] / "schemas" / "migrations"
BASELINE = MIGRATIONS / "016_baseline.sql"

# Census tables (they hold memory content in an erasure scope) that expire by
# TTL, each with why expiry is not deleting what a writer asked to keep. Every
# other census table carries no TTL: Loom deletes memory only when its writer
# asks.
TRANSIENT_TABLES = {
    "instance_transfer_orgs": "the orgs a transfer names, kept a day past its ledger row",
    "events": "the raw event stream; the per-event views copy what is kept",
    "search_trace_log": "a per-search trace for tuning, not a record anyone wrote",
    "search_misses": "the searches that found nothing, kept to group into knowledge gaps",
    "knowledge_gaps": "the gaps grouped from the misses, rebuilt daily",
    "memory_exposures": "an access log of which rows a read served",
    "read_receipts": "which revision of an item a read served: identifiers and a hash",
    "code_search_trace": "a per-search trace of code search",
    "code_search_outcome": "the outcome of each traced code search",
    "code_hook_events": "a code hook's record of the local reads and searches it checked",
    "code_scip_batches": "the ledger of compiler-tier index uploads, applied into the index tables",
    "code_scip_parts": "the staged parts of an upload, applied into the index tables",
    "code_search_memo": "memoised search results, recomputed on a miss",
    "code_commit_cache": "per-commit results kept for reuse, recomputed on a miss",
    "context_blobs": "offloaded context whose writer sets expires_at",
    "idempotency": "replay records of idempotency keys, gone at expires_at",
    "llm_response_cache": "a cache of model responses, refilled on a miss",
    "memory_ask_precedents": "cached answers reused as precedents, recomputed on a miss",
    "memory_drops": "a review log of writes that were dropped",
    "memory_extraction_queue": "a work queue; the facts it yields live in loom.memory",
    "memory_code_link_queue": "the code link worker's queue of memory writes (keys only)",
    "consolidation_runs": "the consolidation worker's run ledger",
    "delete_version_checks": "memory.delete_version's owed checks (identity and key only)",
    "memory_webhook_outbox": "memory webhook events to send (identity, key and id only)",
    "memory_projection_failures": "the repair queue; a resolved entry is done",
    "knowledge_uploads": "a verified upload waiting for its ingestion; the document keeps the file",
    "knowledge_ingestions": "the ingestion job queue and its status; the document holds the result",
    "knowledge_ingest_cancels": "a cancel of an ingestion job, a row of its own beside the job",
    "document_mark_events": "the opens and closes of section marks that precision counts over",
    "run_state": "a run's live state, rewritten on every report; the run row keeps its record",
    "run_intents": "advisory intents of active runs, expire 30 days after last seen",
}

# Objects that are gone and must not come back.
REMOVED_OBJECTS = (
    "handoffs",
    "handoff_transitions",
    "vector_indexes_applied",
    "qa_items",
    "qa_edges",
    "qa_component_risk",
    "qa_release",
    "code_call_guards",
    "memory_chunk_links",
    "memory_simhash_directory",
    "citation_feedback_rollup",
    "entity_nodes",
    "agent_cost_rollup",
    "memory_term_freq_mv",
    "memory_doc_stats_mv",
    "events_audit_log_mv",
    "events_code_search_outcome_mv",
    "events_memory_exposures_mv",
    "events_query_nodes_mv",
    "events_search_trace_log_mv",
    "memory_exposure_breadth_hourly_mv",
    "subject_last_seen_mv",
    "memory_code_anchors",
    "schema_proposals",
    "chunk_entities",
    "entity_edge_chunks",
    "entity_triple_embeddings",
    "session_outcomes",
    "namespace_calibration_corpus",
)


def test_the_journal_files() -> None:
    assert sorted(p.name for p in MIGRATIONS.glob("*.sql")) == [
        "000_migrations.sql",
        "002_task_leases.sql",
        "016_baseline.sql",
        "017_code_term_df.sql",
        "018_drop_events_fanout_views.sql",
        "019_drop_unread_tables.sql",
        "020_ns_versions_drop_calibration_corpus.sql",
        "021_code_test_map_coverage.sql",
        "022_provider_configuration.sql",
        "023_provider_participants.sql",
        "024_deployment_config.sql",
        "025_agent_run_claims.sql",
        "026_memory_code_links.sql",
        "027_run_id_indexes.sql",
        "028_oauth_claims.sql",
        "029_grant_claims.sql",
        "030_namespace_released_aliases.sql",
        "031_agent_run_budgets.sql",
        "032_table_settings.sql",
        "033_clickhouse_only_state.sql",
        "034_graph_projections.sql",
        "035_instances.sql",
        "036_shared_replica_state.sql",
        "037_carry_acks.sql",
        "038_embedding_write_sha.sql",
        "039_oauth_sessions.sql",
        "040_oauth_signin_state.sql",
        "041_sso_links.sql",
        "042_machine_identities.sql",
        "043_scim_users.sql",
        "044_service_account_lineage.sql",
        "045_request_sli.sql",
        "054_embedding_cache_org.sql",
        "055_delete_version_checks.sql",
        "056_org_model_calls.sql",
        "057_acl_versions.sql",
        "058_collections_and_groups.sql",
        "059_conversation_saved_messages.sql",
        "060_conversation_saved_at.sql",
        "061_profile_schemas.sql",
        "062_extraction_policies.sql",
        "063_memory_webhooks.sql",
        "064_learnings_agent_and_supporters.sql",
        "065_entity_triple_rows.sql",
        "066_projection_failure_abandoned.sql",
        "067_entity_triple_seen_at.sql",
        "068_graph_restore_id.sql",
        "069_entity_edge_rows.sql",
        "070_entity_edge_close_id.sql",
        "071_projection_failure_ttl.sql",
        "072_namespace_guides.sql",
        "073_extraction_queue_enqueued_by.sql",
        "076_machine_platform_admin.sql",
        "077_machine_access_token_ttl.sql",
        "078_document_blob_location.sql",
        "079_chunk_context.sql",
        "080_knowledge_sources.sql",
        "081_erasure_request_actor.sql",
        "082_knowledge_ingestion.sql",
        "083_knowledge_datasets.sql",
        "084_memory_served_daily.sql",
        "085_storage_authority.sql",
        "086_code_answer_memory_scope.sql",
        "087_analysis_secrets.sql",
        "088_assistant_service.sql",
        "089_code_repo_row_kind.sql",
        "090_sql_surface.sql",
        "091_erasure_census.sql",
        "092_collection_titles.sql",
        "093_service_account_saves_to.sql",
        "094_cell_heartbeats.sql",
        "095_knowledge_gaps.sql",
        "096_knowledge_source_items.sql",
        "097_mirror_names_reserved.sql",
        "098_knowledge_mirrors.sql",
        "099_document_access_lists.sql",
        "100_knowledge_source_listings.sql",
        "101_erasure_mirror_mark.sql",
        "102_query_history_sources.sql",
        "103_sso_domain_evidence.sql",
        "104_knowledge_group_members.sql",
        "105_mirror_access_candidates.sql",
        "106_marked_request_measures.sql",
        "107_user_cost_budgets.sql",
        "108_knowledge_mirror_latch.sql",
        "109_knowledge_source_push.sql",
        "110_private_event_storage.sql",
        "111_connected_accounts.sql",
        "112_code_repo_git_proxy_identity.sql",
        "113_oauth_verified_email.sql",
        "114_memory_proposal_review.sql",
        "115_memory_refusals.sql",
        "117_code_term_df_unchanged_refresh.sql",
        "118_store_names_reserved.sql",
        "119_workspace_crawl.sql",
        "120_usage_label_provenance.sql",
        "121_code_repo_base_namespace.sql",
        "122_read_receipts.sql",
        "123_namespace_curator_mode.sql",
        "124_knowledge_source_worker_subject.sql",
        "128_skills.sql",
        "130_knowledge_suites.sql",
        "132_stewardship_events.sql",
        "133_knowledge_suite_results.sql",
        "134_memory_copy_rules.sql",
        "135_knowledge_suite_drafts.sql",
        "137_knowledge_reports.sql",
        "138_knowledge_suite_required.sql",
        "139_curator_draft_evidence.sql",
        "140_conflict_allowlist_hashes.sql",
        "141_namespace_invites.sql",
        "142_document_source_columns.sql",
        "144_memory_code_link_covered.sql",
        "148_read_receipts_consumer.sql",
        "149_knowledge_report_resolution.sql",
        "150_corrections.sql",
        "151_graph_links_by_fact.sql",
        "152_chunk_doc_len.sql",
        "153_namespace_reminder_inbox.sql",
        "154_chunk_vectors.sql",
        "155_chunk_vector_state.sql",
        "156_instance_transfers.sql",
        "157_knowledge_schema_checks.sql",
        "158_query_history_sources_query_log.sql",
        "159_namespace_finding_counts.sql",
        "160_copy_rule_schedule.sql",
        "161_memory_copy_rule_runs.sql",
        "162_authority_copy.sql",
        "163_conflict_allowlist_confirmed.sql",
        "164_reinforcement_usage_counters.sql",
        "165_code_chunks_unpartitioned.sql",
        "166_org_registry_gate.sql",
        "167_shared_versions.sql",
        "168_cost_rollup_ingested_at.sql",
        "169_blob_upload_location.sql",
        "170_agent_spend_hourly.sql",
        "171_retention_stamps.sql",
        "172_usage_meter.sql",
        "173_memory_embeddings_dim_index.sql",
        "174_memory_vectors.sql",
        "175_local_org_directory.sql",
        "176_retention_restamp.sql",
        "177_org_usage.sql",
        "178_ttl_merge_interval.sql",
        "179_read_receipts_as_of.sql",
        "180_memory_versions_by_key.sql",
        "181_oauth_signin_state_key_limit.sql",
        "182_org_usage_counts_gate.sql",
        "183_sql_runs_view.sql",
        "184_usage_totals_by_bumped.sql",
        "185_memory_spelling_word_indexes.sql",
        "186_captured_conflict_provenance.sql",
        "187_name_lookup_projections.sql",
        "188_namespace_review_policy.sql",
        "189_knowledge_suite_documents.sql",
        "190_stewardship_target_revision.sql",
        "191_graph_link_row_key.sql",
        "192_knowledge_report_search.sql",
        "193_memory_instruction_refs.sql",
        "194_session_writers.sql",
        "195_entity_type_rows.sql",
        "196_memory_event_refs.sql",
        "197_org_directory_state.sql",
        "198_search_miss_rule.sql",
        "199_session_lexical.sql",
        "200_session_term_backfill.sql",
        "201_drop_dead_claim_tables.sql",
        "202_code_contract_facets.sql",
        "203_run_used_versions.sql",
        "204_chunk_terms.sql",
        "205_session_erasure.sql",
        "206_code_pr_history_head_ref.sql",
        "207_code_commit_cache.sql",
        "208_code_repo_groups.sql",
        "209_code_trace_identity.sql",
        "210_usage_events_retention.sql",
        "211_scope_ending.sql",
        "212_code_hook_events.sql",
        "213_drop_org_usage.sql",
        "214_instruction_close_cut.sql",
        "215_org_deletion.sql",
        "216_memory_user_corrections.sql",
        "217_memory_spelling_freq.sql",
        "218_provider_participant_exit_evidence.sql",
        "219_document_parses.sql",
        "220_document_anchors.sql",
        "221_knowledge_suite_ids.sql",
        "222_document_marks.sql",
        "223_oauth_state_connection.sql",
        "224_document_rules.sql",
        "225_documents_auto_anchors_off.sql",
        "226_agent_runs_summary.sql",
        "227_hidden_text_marks.sql",
        "228_entity_decisions.sql",
        "229_document_links.sql",
        "230_document_parses_links.sql",
        "231_hidden_text_review.sql",
        "232_document_check_columns.sql",
        "233_run_state.sql",
        "234_code_chunk_doc_lines.sql",
        "235_code_repo_embed_exclude.sql",
        "236_code_repo_indexing_fields.sql",
        "237_slack_source_gate.sql",
        "238_document_protection.sql",
        "239_run_checks.sql",
        "240_entity_name_keys.sql",
        "241_document_review_policy.sql",
        "242_document_drafts.sql",
        "243_run_intents.sql",
        "244_legal_holds.sql",
        "245_decision_sources.sql",
        "246_code_run_links.sql",
        "247_discussion_turns.sql",
        "248_tasks_question_columns.sql",
        "249_code_repair_done.sql",
        "250_document_removals.sql",
        "251_decision_reviews.sql",
        "252_erasure_storage_clear_at.sql",
    ]


def test_the_baseline_covers_every_file_before_it() -> None:
    from server.core.schema.journal import baseline_covers, migration_number

    # Numbered after the newest file it replaces: the migrator records it for a
    # ledger that holds that file and refuses a ledger holding only older ones.
    assert baseline_covers(BASELINE) == migration_number(BASELINE.name) == 16


def test_the_baseline_only_creates_and_every_create_is_idempotent() -> None:
    body = "\n".join(
        line for line in BASELINE.read_text().splitlines() if not line.startswith("--")
    )
    heads = re.findall(r"^(CREATE|ALTER|DROP|INSERT|OPTIMIZE)\b.*$", body, re.M)
    assert heads and set(heads) == {"CREATE"}
    assert body.count("CREATE ") == body.count("CREATE TABLE IF NOT EXISTS") + body.count(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS"
    )


def test_the_dump_declares_exactly_what_the_journal_leaves() -> None:
    """A replay applies each file's creates and drops in order; the dump is
    what remains."""
    from server.core.schema.journal import live_objects

    live = live_objects(MIGRATIONS.glob("*.sql"))
    dumped = objects()
    # The loom_telemetry objects are dumped and counted beside loom's.
    telemetry = re.findall(
        r"^CREATE (TABLE|MATERIALIZED VIEW) IF NOT EXISTS (loom_telemetry\.\w+)",
        schema_text(),
        re.M,
    )
    assert dumped | {name for _, name in telemetry} == {n for n in live if not n.startswith("_")}
    kinds = [kind for kind, _ in telemetry]
    n_tables = len(tables()) + kinds.count("TABLE")
    n_views = len(views()) + kinds.count("MATERIALIZED VIEW")
    n_plain = len(dumped) - len(tables()) - len(views())
    counts = f"-- Counts: {n_tables} tables + {n_plain} views + {n_views} materialized views."
    assert counts in schema_text()


def test_removed_objects_stay_removed() -> None:
    """Gone from the dump and from what a replay leaves; a table a later
    file drops may still appear in the baseline that first created it."""
    from server.core.schema.journal import live_objects

    live = live_objects(MIGRATIONS.glob("*.sql"))
    for name in REMOVED_OBJECTS:
        assert f"loom.{name}\n" not in schema_text(), name
        assert name not in live, name


def test_memory_content_tables_carry_no_ttl_unless_transient() -> None:
    from server.erasure.store.census import _CENSUS

    census = {sub.table.removeprefix("loom.") for sub in _CENSUS}
    expiring = {name for name in census if ttl(name) is not None}
    assert expiring == set(TRANSIENT_TABLES), (
        f"census tables with a TTL not declared transient: {sorted(expiring - set(TRANSIENT_TABLES))}; "
        f"declared transient without a TTL: {sorted(set(TRANSIENT_TABLES) - expiring)}"
    )


# Tables partitioned by a hash of the tenant modulo a constant: that many partitions
# whatever the number of tenants, so a namespace's rows share parts with other tenants'
# and a mutation walks a fixed number of partitions.
TENANT_BUCKETED = {"chunk_terms": "cityHash64(org, namespace) % 16"}


def test_no_table_gains_a_partition_per_tenant() -> None:
    partitioned = {}
    for name in tables():
        m = re.search(r"^PARTITION BY (.+)$", ddl(name), re.M)
        if m and re.search(r"\b(org|namespace)\b", m.group(1)):
            partitioned[name] = m.group(1)
    assert partitioned == TENANT_PARTITIONED | TENANT_BUCKETED
    for name, by in TENANT_BUCKETED.items():
        buckets = re.fullmatch(r"cityHash64\([\w, ]+\) % (\d+)", by)
        assert buckets and int(buckets.group(1)) <= 100, (name, by)


def test_vector_indexes_are_declared_only_on_index_tables() -> None:
    """Exactly two migration statements declare an HNSW index, the CREATEs of
    loom.chunk_vectors and loom.memory_vectors, one index each, and the schema holds those
    two alone: every other vector search is an exact cosineDistance scan."""
    from server.core.schema.journal import sorted_migrations, split_statements
    from server.core.schema.vector_index_ddl import INDEX_TABLES, declares_index

    declaring = [
        stmt
        for path in sorted_migrations(MIGRATIONS.glob("*.sql"))
        for stmt in split_statements(path.read_text())
        if "vector_similarity" in stmt.lower()
    ]
    assert [stmt.split("\n", 1)[0] for stmt in declaring] == [
        f"CREATE TABLE IF NOT EXISTS loom.{table}" for table in INDEX_TABLES
    ]
    assert all(declares_index(stmt) and stmt.count("vector_similarity(") == 1 for stmt in declaring)
    assert schema_text().count("vector_similarity(") == len(INDEX_TABLES) == 2
    assert all("vector_similarity(" in ddl(table) for table in INDEX_TABLES)
    assert "vector_similarity(" not in BASELINE.read_text()


def test_vector_columns_leave_the_codec_to_the_migrator() -> None:
    """The migrator creates vector columns coded where the server has the
    Quantized codec; the baseline itself stays portable."""
    from server.core.schema.vector_codec_ddl import CODED_TABLES

    assert "Quantized(" not in BASELINE.read_text()
    for table, (cols, _chain) in CODED_TABLES.items():
        for col in cols:
            assert re.search(rf"`{col}` Array\((BFloat16|Float32)\)", ddl(table)), (table, col)


def test_bm25_stats_count_distinct_documents_from_embedded_rows_only() -> None:
    """df is uniqExact over documents, not a per-insert sum a re-embed would
    inflate, and the stat views skip dim=0 stub rows."""
    assert "AggregateFunction(uniqExact" in ddl("memory_term_freq")
    assert "SummingMergeTree" not in ddl("memory_term_freq")
    assert "excerpt_length" in ddl("memory_doc_stats")
    for view in ("memory_term_freq_refresh", "memory_doc_stats_refresh"):
        assert "embedding_dim > 0" in ddl(view), view
