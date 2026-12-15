"""The erasure sagas' step order and what each step issues, pinned.

Each saga runs end to end against a recording ClickHouse stub that reports
one live row for every count, so every step reaches its mutation. The trace
is the ordered step names with the statements each one submitted, reduced to
(kind, table): `UPDATE` / `DELETE` / `DROP PARTITION` for an `ALTER TABLE`,
`LIGHTWEIGHT` for a `DELETE FROM`. A refactor of how the steps are declared or submitted must
leave the trace unchanged; a change to the trace is a change to what erasure
does. Step names are stored in the ledger's `steps_completed`, so a rename is
a resume break too. CH-free.
"""

from __future__ import annotations

from typing import Any

import pytest

from server.erasure.store import census as erasure_census
from tests.unit.erasure_saga_stub import ns_list as _ns_list
from tests.unit.erasure_saga_stub import saga_runner


@pytest.fixture
def run(monkeypatch: pytest.MonkeyPatch) -> Any:
    return saga_runner(monkeypatch)


U, D, L = "UPDATE", "DELETE", "LIGHTWEIGHT"
# the index table's partitions: a drop in every mode, never a row delete. A user
# erasure writes a reset request before the drop and after it; a namespace erasure
# deletes the namespace's index state after the drop, lightweight.
_DROP = ("DROP PARTITION", "loom.chunk_vectors")
_CHUNK_VECTORS_USER = ("chunk_vectors.drop", (("OTHER", "INSERT"), _DROP, ("OTHER", "INSERT")))
_CHUNK_VECTORS_NS = ("chunk_vectors.drop", (_DROP, (L, "loom.chunk_vector_state")))
# The same for the memory index table and its state.
_MEMORY_DROP = ("DROP PARTITION", "loom.memory_vectors")
_MEMORY_VECTORS_USER = (
    "memory_vectors.drop",
    (("OTHER", "INSERT"), _MEMORY_DROP, ("OTHER", "INSERT")),
)
_MEMORY_VECTORS_NS = ("memory_vectors.drop", (_MEMORY_DROP, (L, "loom.memory_vector_state")))
# The spelling counts: once a refresh pass that may have read the erased rows has ended,
# deleted with the other aggregates in a namespace erasure, rebuilt from the live rows of
# the user's namespaces in a user erasure's `memory.retire`.
_REFRESH_WAIT = ("OTHER", "SYSTEM")
_TERM_AGGREGATES = (
    "term_aggregates.delete",
    (
        _REFRESH_WAIT,
        (D, "loom.memory_term_freq"),
        (D, "loom.memory_doc_stats"),
        (D, "loom.chunk_term_freq"),
        (D, "loom.session_term_freq"),
        (D, "loom.memory_spelling_freq"),
    ),
)
# each namespace's delete and fold under its rebuild claim: taken first, released last
_SPELLINGS_REBUILD = (
    _REFRESH_WAIT,
    ("OTHER", "INSERT"),
    (D, "loom.memory_spelling_freq"),
    ("OTHER", "INSERT"),
    (D, "loom._migration_lock"),
)
# The postings of the chunks: term rows, then chunk rows, lightweight.
_CHUNK_TERMS = ("chunk_terms.erase", ((L, "loom.chunk_terms"), (L, "loom.chunk_terms")))
USER_BACKENDS = ["langfuse.delete_user", "clickstack.delete_user"]
NS_BACKENDS = [
    "langfuse.delete_namespace",
    "clickstack.delete_namespace",
]
# The stub backends (nothing configured under the unit defaults) and the
# census (patched clean) issue no statements.
_SILENT: tuple[tuple[str, str], ...] = ()

# under the link worker's queue lease: taken first, released last
_CODE_LINKS = (
    ("OTHER", "INSERT"),
    (D, "loom.memory_code_links"),
    (D, "loom.memory_event_refs"),
    (D, "loom.memory_code_link_queue"),
    (D, "loom.memory_instruction_refs"),
    (D, "loom._migration_lock"),
)

# The parse records, anchors and marks, lightweight deletes: a user's by whole key.
# A namespace's anchor rules go with it; a user erasure rewrites the rules rows, then
# the repository documents options, that name the user. The edges naming an erased
# document are scrubbed first (a rewrite), so the stub counts no edge left in scope and
# only the reverse rows are deleted: a user's by key and by owner, a namespace's by its
# documents and its targets.
_LIVING_TABLES = (
    (L, "loom.document_parses"),
    (L, "loom.document_anchors"),
    (L, "loom.document_open_marks"),
    (L, "loom.document_marks"),
    (L, "loom.document_mark_events"),
)
_LINKS_SCRUB = ("OTHER", "INSERT")
_LINK_TARGETS = (L, "loom.document_link_targets")
_LIVING_DOCUMENTS_USER = (
    "living_documents.delete",
    (
        *_LIVING_TABLES,
        _LINKS_SCRUB,
        _LINK_TARGETS,
        _LINK_TARGETS,
        ("OTHER", "INSERT"),
        ("OTHER", "INSERT"),
    ),
)
_LIVING_DOCUMENTS_NS = (
    "living_documents.delete",
    (_LINKS_SCRUB, *_LIVING_TABLES, _LINK_TARGETS, (L, "loom.document_rules")),
)
# Agents' held edits, lightweight in every mode: a user's drafts whole, every version.
_DOCUMENT_DRAFTS = ("document_drafts.delete", ((L, "loom.document_drafts"),))
# The turn maps, lightweight deletes: a user's by whole key.
_DISCUSSION_TURNS_USER = ("discussion_turns.delete_by_user", ((L, "loom.discussion_turns"),))
_DISCUSSION_TURNS_NS = ("discussion_turns.delete", ((L, "loom.discussion_turns"),))

# The stub answers one namespace that holds sources: its lease taken and released (every
# erased namespace's lease and the turn lease are only read, which writes nothing).
_SOURCES_RETIRE = ("knowledge_sources.retire", (("OTHER", "INSERT"), (D, "loom._migration_lock")))


def _usage_events(
    step: str, write: tuple[str, str], namespaces: int = 1
) -> tuple[str, tuple[tuple[str, str], ...]]:
    """Under each namespace's credit-retraction claim, every one taken first and released
    last; a user step's namespaces are the stub's one row."""
    takes = (("OTHER", "INSERT"),) * namespaces
    return (step, (*takes, write, *((D, "loom._migration_lock"),) * namespaces))


def _release_erased(namespaces: int) -> tuple[str, tuple[tuple[str, str], ...]]:
    """Each namespace's holds lease taken and released while its active holds are marked
    (the stub answers none), then the released holds' older versions deleted."""
    lease = (("OTHER", "INSERT"), (D, "loom._migration_lock"))
    return ("legal_holds.release_erased", (*lease * namespaces, (D, "loom.legal_holds")))


def _push_delete(namespaces: int) -> tuple[str, tuple[tuple[str, str], ...]]:
    return (
        "knowledge_source_push.delete",
        (("OTHER", "INSERT"), (D, "loom.knowledge_source_push"), (D, "loom._migration_lock"))
        * namespaces,
    )


NS_TRACE: list[tuple[str, tuple[tuple[str, str], ...]]] = [
    ("memory.tombstone", ((L, "loom.memory"),)),
    ("memory_embeddings.tombstone", ((L, "loom.memory_embeddings"),)),
    ("shared.tombstone", ((D, "loom.shared"),)),
    ("shared_versions.delete", ((D, "loom.shared_versions"),)),
    ("memory_versions.delete", ((D, "loom.memory_versions"),)),
    ("code_links.delete", _CODE_LINKS),
    ("working_memory.tombstone", ((D, "loom.working_memory"),)),
    ("entity_canonical_map.tombstone", ((D, "loom.entity_canonical_map"),)),
    ("entity_name_keys.delete", ((D, "loom.entity_name_keys"),)),
    ("entity_decisions.delete", ((D, "loom.entity_decisions"),)),
    ("derived_facts.delete", ((D, "loom.derived_facts"),)),
    ("memory_reinforcement.delete", ((D, "loom.memory_reinforcement"),)),
    (
        "raw_evidence.delete",
        (
            (L, "loom.memory_evidence"),
            (D, "loom.memory_extraction_queue"),
            (D, "loom.memory_user_corrections"),
        ),
    ),
    ("memory_chunks.tombstone", ((L, "loom.memory_chunks"),)),
    (
        "source_links.tombstone",
        ((D, "loom.memory_belief_sources"), (D, "loom.memory_chunk_sources")),
    ),
    (
        "graph_links.delete",
        (
            (D, "loom.entity_triple_memories"),
            (D, "loom.entity_edge_memories"),
            (D, "loom.entity_triple_rows"),
            (D, "loom.entity_edge_rows"),
            (D, "loom.entity_type_rows"),
        ),
    ),
    (
        "entity_graph.delete",
        (
            (D, "loom.entity_edges"),
            (D, "loom.entity_triples"),
            (D, "loom.entity_degree"),
        ),
    ),
    ("entity_vectors.delete", ((L, "loom.entity_vectors"),)),
    ("summaries.tombstone", ((L, "loom.session_summaries"), (L, "loom.entity_summaries"))),
    (
        "records.tombstone",
        (
            (D, "loom.memory_records"),
            (D, "loom.memory_record_fields"),
            (D, "loom.memory_record_conflicts"),
            (D, "loom.memory_record_versions"),
        ),
    ),
    # the namespace's edges deleted, then the other namespaces' edges quoting its
    # documents stamped and their older versions deleted
    (
        "decision_sources.delete",
        ((L, "loom.decision_sources"), ("OTHER", "INSERT"), (L, "loom.decision_sources")),
    ),
    ("entity_communities.delete", ((D, "loom.entity_communities"),)),
    ("ask_precedents.delete", ((D, "loom.memory_ask_precedents"),)),
    ("llm_response_cache.delete", ((D, "loom.llm_response_cache"),)),
    ("code_answers.delete", ((L, "loom.code_answers"),)),
    ("procedure_runs.delete", ((D, "loom.procedure_runs"),)),
    ("query_nodes.delete", ((D, "loom.query_nodes"),)),
    (
        "session_outcomes.delete",
        ((D, "loom.session_outcomes_by_user"),),
    ),
    _TERM_AGGREGATES,
    ("chunks.supersede", ((L, "loom.chunks"),)),
    _CHUNK_TERMS,
    _CHUNK_VECTORS_NS,
    _MEMORY_VECTORS_NS,
    (
        "documents.tombstone",
        (
            (D, "loom.document_blobs"),
            (U, "loom.documents"),
            (D, "loom.blob_uploads"),
            (D, "loom.knowledge_uploads"),
            (D, "loom.knowledge_ingestions"),
            (D, "loom.knowledge_ingest_cancels"),
            (D, "loom.datasets"),
            (D, "loom.dataset_rows"),
            (L, "loom.documents"),
        ),
    ),
    _DOCUMENT_DRAFTS,
    _LIVING_DOCUMENTS_NS,
    _release_erased(1),
    _DISCUSSION_TURNS_NS,
    (
        "conversations.tombstone",
        (
            (L, "loom.conversations"),
            (D, "loom.conversation_threads"),
            (L, "loom.conversation_embeddings"),
        ),
    ),
    ("context_blobs.tombstone", ((L, "loom.context_blobs"),)),
    ("session_briefs.delete", ((D, "loom.session_briefs"), (D, "loom.session_brief_revisions"))),
    ("memory_exposures.delete", ((D, "loom.memory_exposures"),)),
    ("read_receipts.delete", ((L, "loom.read_receipts"),)),
    _usage_events("memory_usage_events.delete", (D, "loom.memory_usage_events")),
    ("search_trace_log.delete", ((D, "loom.search_trace_log"),)),
    (
        "code_search_trace.delete",
        (
            (D, "loom.code_search_trace"),
            (D, "loom.code_search_outcome"),
            (L, "loom.code_hook_events"),
        ),
    ),
    ("search_misses.delete", ((D, "loom.search_misses"),)),
    ("knowledge_gaps.delete", ((D, "loom.knowledge_gaps"),)),
    (
        "knowledge_reports.delete",
        (("OTHER", "INSERT"), (D, "loom.knowledge_reports"), (D, "loom._migration_lock")),
    ),
    (
        "corrections.delete",
        (("OTHER", "INSERT"), (D, "loom.corrections"), (D, "loom._migration_lock")),
    ),
    ("events.delete", ((D, "loom.events"),)),
    ("memory_drops.delete", ((D, "loom.memory_drops"),)),
    ("delete_version_checks.delete", ((D, "loom.delete_version_checks"),)),
    ("memory_webhook_outbox.delete", ((D, "loom.memory_webhook_outbox"),)),
    (
        "learnings_queue.delete",
        (
            ("OTHER", "INSERT"),
            (D, "loom.learnings_supporters"),
            (D, "loom.learnings_queue"),
            (D, "loom._migration_lock"),
        ),
    ),
    ("namespace_guides.delete", ((D, "loom.namespace_guides"),)),
    ("stewardship.delete", ((D, "loom.stewardship_events"),)),
    (
        "schema_checks.delete",
        (
            ("OTHER", "INSERT"),  # the schema checks' write fence
            (D, "loom.knowledge_schema_checks"),
            (D, "loom._migration_lock"),
        ),
    ),
    ("skills.delete", ((D, "loom.skills"),)),
    (
        "knowledge_suites.delete",
        (
            (D, "loom.knowledge_suites"),
            (D, "loom.knowledge_suite_results"),
            (D, "loom.knowledge_suite_drafts"),
        ),
    ),
    (
        "tasks.delete",
        (
            ("OTHER", "INSERT"),
            (D, "loom.tasks"),
            (D, "loom.task_events"),
            (D, "loom._migration_lock"),
        ),
    ),
    ("agent_runs.delete", ((D, "loom.agent_run_claims"), (D, "loom.agent_runs"))),
    (
        "run_ledger.delete",
        (
            (L, "loom.run_state"),
            (L, "loom.run_checks"),
            (L, "loom.run_intents"),
            (L, "loom.code_run_links"),
        ),
    ),
    (
        "curation.tombstone",
        ((D, "loom.operator_edges"), (D, "loom.conflict_allowlist"), (D, "loom.memory_categories")),
    ),
    ("consolidation_runs.delete", ((D, "loom.consolidation_runs"),)),
    ("projection_failures.delete", ((D, "loom.memory_projection_failures"),)),
    ("idempotency.delete", ((D, "loom.idempotency"), (L, "loom.embedding_cache"))),
    (
        "instance_transfers.drop",
        (
            (L, "loom.instance_transfer_parts"),
            ("OTHER", "INSERT"),  # each transfer's deleted version
            (L, "loom.instance_transfers"),  # its older versions
            (D, "loom.instance_transfer_orgs"),
        ),
    ),
    ("code_index.purge", ()),
    ("authority_copy.forget", ()),
    ("knowledge_source_listings.delete", ((D, "loom.knowledge_source_listings"),)),
    ("knowledge_group_members.delete", ((D, "loom.knowledge_group_members"),)),
    ("knowledge_mirrors.forget", ()),
    (
        "copy_rules.delete",
        ((D, "loom.memory_copy_rule_runs"), (D, "loom.memory_copy_rules")),
    ),
]


# The memory rows the later steps read the user's keys from are stamped first and
# deleted, with the summaries built from them, in `memory.retire`.
USER_TRACE: list[tuple[str, tuple[tuple[str, str], ...]]] = [
    ("memory.refusals", _SILENT),
    ("memory.tombstone", ((U, "loom.memory"),)),
    (
        "consolidated.tombstone",
        (
            (L, "loom.memory_embeddings"),
            (U, "loom.memory"),
            (D, "loom.memory_code_links"),
            (D, "loom.memory_event_refs"),
        ),
    ),
    # the user's search rows, the summaries' and the shared copies'
    ("memory_embeddings.tombstone", ((L, "loom.memory_embeddings"),) * 3),
    ("code_links.delete", _CODE_LINKS),
    ("working_memory.tombstone", ((D, "loom.working_memory"),)),
    # the copies' search rows again, then the copies
    ("shared.tombstone", ((L, "loom.memory_embeddings"), (D, "loom.shared"))),
    ("shared_versions.delete", ((D, "loom.shared_versions"),)),
    _MEMORY_VECTORS_USER,
    (
        "agent_events.scrub",
        (
            (U, "loom.agent_events"),
            (U, "loom.agent_events_private"),
            ("OTHER", "SYSTEM"),  # wait for the spend rollup's running refresh
            (D, "loom.agent_spend_hourly"),
        ),
    ),
    _usage_events("memory_usage_events.scrub", (U, "loom.memory_usage_events")),
    ("derived_facts.delete", ((D, "loom.derived_facts"),)),
    ("memory_reinforcement.delete", ((D, "loom.memory_reinforcement"),)),
    (
        "raw_evidence.delete",
        (
            (L, "loom.memory_evidence"),
            (D, "loom.memory_extraction_queue"),
            (D, "loom.memory_user_corrections"),
        ),
    ),
    ("memory_chunks.tombstone", ((L, "loom.memory_chunks"), (L, "loom.memory_chunks"))),
    (
        "source_links.tombstone",
        (
            (D, "loom.memory_belief_sources"),
            (D, "loom.memory_chunk_sources"),
        ),
    ),
    ("entity_vectors.delete", ((L, "loom.entity_vectors"), (L, "loom.entity_vectors"))),
    ("entity_names.prune", ()),  # the stub's link tables hold no names
    (
        "graph_links.delete",
        (
            # first the graph rows and communities its links alone hold
            (D, "loom.entity_triples"),
            (D, "loom.entity_edges"),
            (D, "loom.entity_communities"),
            # the user's row links, then the summaries'
            (D, "loom.entity_triple_rows"),
            (D, "loom.entity_triple_rows"),
            (D, "loom.entity_edge_rows"),
            (D, "loom.entity_edge_rows"),
            (D, "loom.entity_type_rows"),
            (D, "loom.entity_type_rows"),
            (D, "loom.entity_triple_memories"),
            (D, "loom.entity_edge_memories"),
        ),
    ),
    ("llm_response_cache.delete", ((D, "loom.llm_response_cache"),)),
    ("ask_precedents.delete", ((D, "loom.memory_ask_precedents"),)),
    ("code_answers.delete", ((L, "loom.code_answers"),)),
    ("memory_versions.delete", ((D, "loom.memory_versions"), (D, "loom.memory_versions"))),
    (
        "summaries.tombstone",
        (
            (L, "loom.session_summaries"),
            (L, "loom.entity_summaries"),
        ),
    ),
    (
        "records.tombstone",
        (
            (D, "loom.memory_record_fields"),
            (D, "loom.memory_record_conflicts"),
            (D, "loom.memory_records"),
            (D, "loom.memory_record_versions"),
        ),
    ),
    ("session_outcomes.delete", ((D, "loom.session_outcomes_by_user"),)),
    (
        "memory.retire",
        (
            # the user's late rows stamped, the summaries' and the user's search rows
            # deleted, the answers that quoted either, the shared copies with their search
            # rows and what a summary written since fed, the spelling counts rebuilt after
            # the last search row's delete, then the rows
            (U, "loom.memory"),
            (L, "loom.memory_embeddings"),
            (U, "loom.memory"),
            (D, "loom.memory_code_links"),
            (D, "loom.memory_event_refs"),
            (L, "loom.memory_embeddings"),
            (D, "loom.llm_response_cache"),
            (D, "loom.memory_ask_precedents"),
            (L, "loom.code_answers"),
            (L, "loom.memory_embeddings"),
            (D, "loom.shared"),
            (D, "loom.shared_versions"),
            (L, "loom.memory_chunks"),
            (L, "loom.memory_chunks"),
            (L, "loom.entity_vectors"),
            (L, "loom.entity_vectors"),
            (D, "loom.entity_triples"),
            (D, "loom.entity_edges"),
            (D, "loom.entity_communities"),
            (D, "loom.entity_triple_rows"),
            (D, "loom.entity_triple_rows"),
            (D, "loom.entity_edge_rows"),
            (D, "loom.entity_edge_rows"),
            (D, "loom.entity_type_rows"),
            (D, "loom.entity_type_rows"),
            (D, "loom.entity_triple_memories"),
            (D, "loom.entity_edge_memories"),
            (D, "loom.memory_versions"),
            (D, "loom.memory_versions"),
            *_SPELLINGS_REBUILD,
            (L, "loom.memory"),
            (L, "loom.memory"),
        ),
    ),
    ("chunks.supersede", ((L, "loom.chunks"),)),
    _CHUNK_TERMS,
    _CHUNK_VECTORS_USER,
    # the edges quoting the user's documents stamped, their older versions deleted
    ("decision_sources.scrub", (("OTHER", "INSERT"), (L, "loom.decision_sources"))),
    (
        "documents.tombstone",
        (
            (D, "loom.document_blobs"),
            (U, "loom.documents"),
            (D, "loom.blob_uploads"),
            ("OTHER", "INSERT"),
            (D, "loom.knowledge_uploads"),
            (D, "loom.knowledge_ingestions"),
            (D, "loom.knowledge_ingest_cancels"),
            (D, "loom.datasets"),
            (D, "loom.dataset_rows"),
            (U, "loom.documents"),
            (L, "loom.documents"),
            (U, "loom.documents"),  # the user's name on others' documents, as `<erased>`
        ),
    ),
    _DOCUMENT_DRAFTS,
    _LIVING_DOCUMENTS_USER,
    _DISCUSSION_TURNS_USER,
    ("grants.revoke", ((D, "loom.namespace_grants"),)),
    ("stewardship.scrub", ((U, "loom.stewardship_events"),)),
    (
        "schema_checks.scrub",
        (
            ("OTHER", "INSERT"),  # the schema checks' write fence
            (U, "loom.knowledge_schema_checks"),
            (D, "loom._migration_lock"),
        ),
    ),
    ("entity_decisions.scrub", ((U, "loom.entity_decisions"),)),
    (
        "tasks.reminder_delete",
        (("OTHER", "INSERT"), (D, "loom.tasks"), (D, "loom._migration_lock")),
    ),
    ("groups.remove_member", (("OTHER", "INSERT"),)),
    ("personal.retire", (("OTHER", "INSERT"),)),
    (
        "collections.forget_owner",
        (
            ("OTHER", "INSERT"),
            ("OTHER", "INSERT"),
        ),
    ),
    ("subject_last_seen.delete", ((D, "loom.subject_last_seen"),)),
    ("tasks.delete", (("OTHER", "INSERT"), (D, "loom.task_events"), (D, "loom._migration_lock"))),
    (
        "conversations.tombstone",
        (
            (L, "loom.conversations"),
            (D, "loom.conversation_threads"),
            (L, "loom.conversation_embeddings"),
        ),
    ),
    ("context_blobs.tombstone", ((L, "loom.context_blobs"),)),
    (
        "session_briefs.delete",
        (
            (D, "loom.session_briefs"),
            (D, "loom.session_brief_revisions"),
        ),
    ),
    ("memory_exposures.delete", ((D, "loom.memory_exposures"),)),
    ("read_receipts.delete", ((L, "loom.read_receipts"),)),
    (
        "code_search_trace.delete",
        (
            (D, "loom.code_search_trace"),
            (D, "loom.code_search_outcome"),
            (L, "loom.code_hook_events"),
        ),
    ),
    ("search_misses.delete", ((D, "loom.knowledge_gaps"), (D, "loom.search_misses"))),
    (
        "knowledge_reports.delete",
        (
            ("OTHER", "INSERT"),  # the reports' write fence
            (D, "loom.knowledge_reports"),
            (U, "loom.knowledge_reports"),
            (D, "loom._migration_lock"),
        ),
    ),
    (
        "corrections.delete",
        (
            ("OTHER", "INSERT"),  # the corrections' write fence
            (D, "loom.corrections"),
            (U, "loom.corrections"),
            (D, "loom._migration_lock"),
        ),
    ),
    ("events.delete", ((D, "loom.events"),)),
    ("delete_version_checks.delete", ((D, "loom.delete_version_checks"),)),
    ("memory_webhook_outbox.delete", ((D, "loom.memory_webhook_outbox"),)),
    (
        "agent_runs.delete",
        (
            (D, "loom.agent_run_claims"),
            (D, "loom.agent_runs"),
        ),
    ),
    (
        "run_ledger.delete",
        (
            (L, "loom.run_state"),
            (L, "loom.run_checks"),
            (L, "loom.run_intents"),
            (L, "loom.code_run_links"),
        ),
    ),
    ("learnings_queue.delete", ((D, "loom.learnings_supporters"),)),
    ("consolidation_runs.delete", ((D, "loom.consolidation_runs"),)),
    ("projection_failures.delete", ((D, "loom.memory_projection_failures"),)),
    (
        "idempotency.delete",
        (
            (D, "loom.idempotency"),
            (L, "loom.embedding_cache"),
        ),
    ),
    (
        "instance_transfers.drop",
        (
            (L, "loom.instance_transfer_parts"),
            ("OTHER", "INSERT"),  # each transfer's deleted version
            (L, "loom.instance_transfers"),  # its older versions
            (D, "loom.instance_transfer_orgs"),
        ),
    ),
    ("authority_copy.forget", ()),
]


def _with_tail(
    trace: list[tuple[str, tuple[tuple[str, str], ...]]], backends: list[str]
) -> list[tuple[str, tuple[tuple[str, str], ...]]]:
    return trace + [(b, _SILENT) for b in backends] + [("verify.residue", _SILENT)]


def _claims(
    trace: list[tuple[str, tuple[tuple[str, str], ...]]], namespaces: int
) -> list[tuple[str, tuple[tuple[str, str], ...]]]:
    """`trace` with the usage events' delete under one claim per erased namespace, and the
    legal holds' marks under one lease per erased namespace."""
    step = "memory_usage_events.delete"
    usage = _usage_events(step, (D, "loom.memory_usage_events"), namespaces)
    holds = _release_erased(namespaces)
    return [
        usage if name == step else holds if name == holds[0] else (name, w) for name, w in trace
    ]


async def test_user_saga_trace(run: Any) -> None:
    assert await run("user_id", "alice") == _with_tail(USER_TRACE, USER_BACKENDS)


@pytest.mark.parametrize(
    ("scope_type", "scope_value", "backends"),
    [
        ("namespace", "a", NS_BACKENDS),
        ("namespace_list", _ns_list(external=True), NS_BACKENDS),
        ("namespace_list", _ns_list(external=False), []),
    ],
)
async def test_namespace_saga_trace(
    run: Any, scope_type: str, scope_value: str, backends: list[str]
) -> None:
    """Every row is deleted, none tombstoned: the wide tables by a lightweight DELETE,
    the narrow ones by an ALTER DELETE."""
    want = [
        ("memory.refusals", _SILENT),
        _SOURCES_RETIRE,
        _push_delete(1 if scope_type == "namespace" else 2),
        (
            "query_history_sources.delete",
            (
                ("OTHER", "INSERT"),
                (D, "loom.query_history_sources"),
                (D, "loom._migration_lock"),
            ),
        ),
        *_with_tail(_claims(NS_TRACE, 1 if scope_type == "namespace" else 2), backends),
    ]
    assert await run(scope_type, scope_value) == want


@pytest.mark.parametrize(("scope_type", "scope_value"), [("user_id", "alice"), ("namespace", "a")])
async def test_every_census_owner_step_runs(run: Any, scope_type: str, scope_value: str) -> None:
    """A table the census counts is erased by a step the saga actually runs."""
    names = {name for name, _ in await run(scope_type, scope_value)}
    owners = set(erasure_census.step_owners(scope_type))
    assert owners <= names, sorted(owners - names)


async def test_unconfigured_backends_are_noted_as_stubs(run: Any) -> None:
    await run("namespace", "a")
    notes = {s.step: s.notes for s in run.last["out"].steps}
    assert {b: notes[b] for b in NS_BACKENDS} == dict.fromkeys(NS_BACKENDS, "stub: not configured")
    assert notes["memory.tombstone"] == ""


def test_a_code_link_erasure_waits_longer_than_a_linking_pass_runs() -> None:
    from server.erasure.app import saga_steps
    from server.workers.registry import _WORKERS, _spec_for

    (row,) = [w for w in _WORKERS if w.name == "memory_code_links"]
    assert _spec_for(row).deadline_seconds() < saga_steps._LINK_PASS_WAIT_S


@pytest.mark.parametrize("scope", ["user_id", "namespace"])
def test_under_postgres_the_run_claims_step_runs_right_after_the_runs_step(
    scope: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under Postgres the claims are deleted right after `agent_runs.delete`, where a
    ClickHouse-only saga drops the KeeperMap's: in either mode, only a begin that claims
    after that point and dies before its release leaves a claim behind.
    `agent_runs.delete` sends Keeper no delete under Postgres (`test_erasure_late_steps.py`)."""
    from server.core import pg
    from server.erasure.app import saga_steps

    steps = saga_steps.USER_STEPS if scope == "user_id" else saga_steps.NAMESPACE_STEPS
    monkeypatch.setattr(pg, "enabled", lambda: True)
    names = [name for name, _ in saga_steps.authority_steps(steps)]
    assert names.index("pg_run_claims.delete") == names.index("agent_runs.delete") + 1
    assert "pg_run_claims.delete" in saga_steps.PG_ONLY_STEPS
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert "pg_run_claims.delete" not in [n for n, _ in saga_steps.authority_steps(steps)]


@pytest.mark.parametrize("scope", ["user_id", "namespace"])
def test_under_postgres_the_tasks_step_runs_beside_the_jobs_step(
    scope: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`pg_tasks.delete` runs right after `pg_cell_jobs.delete`, before every ClickHouse
    step: a user's reminder tasks before `tasks.reminder_delete`, a namespace's tasks
    before `tasks.delete`. A ClickHouse-only saga runs neither the step nor a statement
    of it."""
    from server.core import pg
    from server.erasure.app import saga_steps

    steps = saga_steps.USER_STEPS if scope == "user_id" else saga_steps.NAMESPACE_STEPS
    monkeypatch.setattr(pg, "enabled", lambda: True)
    names = [name for name, _ in saga_steps.authority_steps(steps)]
    tasks = names.index("pg_tasks.delete")
    assert names[tasks - 1] == "pg_cell_jobs.delete"
    assert tasks < names.index("memory.tombstone")
    assert "pg_tasks.delete" in saga_steps.PG_ONLY_STEPS
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert "pg_tasks.delete" not in [n for n, _ in saga_steps.authority_steps(steps)]


def test_under_postgres_the_task_outbox_step_runs_after_the_tasks_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A namespace's `pg_task_outbox.delete` runs right after `pg_tasks.delete`, so no
    transition of its tasks commits another event, and before `tasks.delete` deletes the
    events that landed. A user scope has none: a task event names user '-'. A
    ClickHouse-only saga runs no such step."""
    from server.core import pg
    from server.erasure.app import saga_steps

    monkeypatch.setattr(pg, "enabled", lambda: True)
    names = [name for name, _ in saga_steps.authority_steps(saga_steps.NAMESPACE_STEPS)]
    outbox = names.index("pg_task_outbox.delete")
    assert names[outbox - 1] == "pg_tasks.delete"
    assert outbox < names.index("tasks.delete")
    assert "pg_task_outbox.delete" in saga_steps.PG_ONLY_STEPS
    user = [name for name, _ in saga_steps.authority_steps(saga_steps.USER_STEPS)]
    assert "pg_task_outbox.delete" not in user
    monkeypatch.setattr(pg, "enabled", lambda: False)
    names = [name for name, _ in saga_steps.authority_steps(saga_steps.NAMESPACE_STEPS)]
    assert "pg_task_outbox.delete" not in names
