"""The residue census: every substrate the read paths touch, the saga step
that owns it in each scope, and the count that proves a saga left nothing.

`_CENSUS` is the one registry the census, the sagas' step lists and a
resumed saga's re-opened steps all read; `STEP_ONLY_TABLES` and
`NO_MEMORY_CONTENT` classify the rest of the schema. `CANONICAL_OWNER_TABLES`
classifies auth-owner registries erased by their private lifecycle. One count is not a
table's: `OBJECT_RESIDUE`, the scope's objects in the document bucket, which
re-opens `documents.tombstone`.
"""

from __future__ import annotations

import contextlib
import json
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from server.core import authority_copy, ch_params, object_store, pg
from server.core.ch import class_timeout_s, sequential_reads, statement_timeout
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.erasure.domain.scopes import SESSION_TABLES, parse_session_scope
from server.erasure.store import steps_held
from server.erasure.store.mutations import (
    DOC_FILTER_KINDS,
    doc_filter_scope,
    doc_filter_sql,
    namespaces_of,
    ns_list_predicate,
    recorded_at,
)
from server.erasure.store.predicates import (
    ANSWER_NS_EQ,
    CODE_CALLER_UP_TO,
    CORRECTION_PERSON,
    DECISION_PERSON,
    DOCUMENT_PERSON,
    DRAFT_PERSON,
    EDGE_NS_EQ,
    HOOK_CALLER_UP_TO,
    LABEL_ACTOR,
    MISS_ASKER,
    NS_EQ,
    ORPHAN_LEARNINGS,
    PAYLOAD_UID,
    PERSON_TASKS,
    RECEIPT_READER_UP_TO,
    REPORT_PERSON,
    RUN_INTENT_CALLER_UP_TO,
    RUN_ROW_CALLER_UP_TO,
    RUN_STATE_CALLER_UP_TO,
    STEWARD_OR_ACTOR,
    UID,
    USER_CHUNKS,
    USER_COMMUNITY_ROWS,
    USER_CONFLICT_RECORD_IDS,
    USER_DOC_EDGES,
    USER_GRAPH_KEYS,
    USER_LIVE_SEARCH_NAMESPACES,
    USER_MEMORY_KEYS,
    USER_PARENT_KEYS,
    USER_PRECEDENT_KEYS,
    USER_PROMOTED,
    USER_RECORD_IDS,
    USER_SHARED_COPY_ROWS,
    USER_SUMMARIES,
    USER_SUMMARY_CHUNKS,
    USER_SUMMARY_IDS,
    USER_SUMMARY_VECTORS,
    USER_WINDOW_KEYS,
    label_actors,
    session_pred,
)
from server.erasure.store.provider_copies import copy_residue
from server.erasure.store.steps_memory import SESSION_OUTCOME_TABLES, TERM_AGGREGATE_TABLES
from server.erasure.store.steps_pg import pg_census, pg_residue
from server.knowledge.domain.source_bindings import (
    NATIVE_ACCOUNT_BINDING,
    WORKER_ACCOUNT_ROWS,
    WORKER_HISTORY,
    worker_owner_rows,
)
from server.memory.domain.spelling_rollup_sql import TABLE as SPELLING_TABLE
from server.settings import settings

log = logging.getLogger(__name__)

# The census key of the scope's objects in the document bucket, and the step that owns them.
OBJECT_RESIDUE = "objects.document_originals"
_OBJECT_OWNER = "documents.tombstone"

# Canonical sign-in owners are independent of namespace and end-user scopes.
# Their private lifecycle physically erases provider identity and credential history;
# sealed PII is counted here rather than exempted as non-memory configuration.
CANONICAL_OWNER_TABLES: dict[str, str] = {
    "loom.connected_accounts": "connected_accounts.erase",
}


# One census row per substrate: the user-scope predicate (None → namespace-only), and the
# saga step that owns it in each scope. The census counts every row in scope, a tombstoned
# one too, and zero is the only pass. The session scope counts only the rows with a
# `session_step`.
@dataclass(frozen=True)
class Substrate:
    table: str
    user_pred: str | None
    ns_step: str
    user_step: str | None
    # The namespace-scope predicate for a table the plain `namespace` column does not
    # scope alone: "1" counts org-wide (no namespace column), ANSWER_NS_EQ a code answer
    # asked in the namespace or quoting its memory; None → the namespace predicate.
    ns_pred: str | None = None
    # Counted with sequential consistency: a replica behind an acknowledged write would
    # count zero and pass the census with the row live.
    sequential: bool = False
    # The step that owns the table in the session scope; "" → not counted there. The
    # session's rows are found by `scopes.SESSION_TABLES`, or org-wide when `ns_pred` is
    # "1".
    session_step: str = ""
    # The rows of the scope no count takes as residue (None: every row is).
    not_residue: str | None = None

    def counted_in(self, scope_type: str) -> bool:
        if scope_type == "session":
            return bool(self.session_step)
        return scope_type == "namespace" or self.user_pred is not None

    def owner(self, scope_type: str) -> str | None:
        if scope_type == "session":
            return self.session_step or None
        return self.ns_step if scope_type == "namespace" else self.user_step

    def predicate(self, scope_type: str) -> str | None:
        """The rows of a scope (namespace|user_id|session), one namespace's by
        `{ns:String}`; None when the scope does not count the table. A session's rows are
        found by the column `SESSION_TABLES` names, or org-wide for a substrate whose
        `ns_pred` is "1" (the transfer orgs)."""
        if scope_type == "session":
            if not self.session_step:
                return None
            return "1" if self.ns_pred == "1" else session_pred(SESSION_TABLES[self.table])
        return (self.ns_pred or NS_EQ) if scope_type == "namespace" else self.user_pred


_HOLDS_TEXT = "(answer != '' OR citations != '')"
# A negative entry holds only the question it was asked.
_HOLDS_QUESTION = "(answer != '' OR citations != '' OR question != '')"

# Every `loom.code_*` table keyed by (org, namespace) that `code_index.purge` deletes from:
# symbols, edges, files, forge mirrors, watermarks, caches. The step reads the set from
# `system.columns` at run time; this tuple is the static twin the registry classifies, and a
# unit test holds the two to the schema so a new code table is classified the day it lands.
# All of them are counted: the step closes when ClickHouse reports its mutation done, and a
# part restored from a backup can report done without deleting its rows, so the census is
# the only check that the rows are gone.
CODE_INDEX_TABLES: tuple[str, ...] = (
    "loom.code_call_sites_unresolved",
    "loom.code_caller_guards",
    "loom.code_chunks",
    "loom.code_chunks_prefix",
    "loom.code_commit_cache",
    "loom.code_context_packs",
    "loom.code_contract_facets",
    "loom.code_coverage_files",
    "loom.code_coverage_watches",
    "loom.code_doc_stats",
    "loom.code_edges",
    "loom.code_files",
    "loom.code_gh_items",
    "loom.code_index_state",
    "loom.code_pr_history",
    "loom.code_pr_reviews",
    "loom.code_repair_done",
    "loom.code_review_briefs",
    "loom.code_scip_batches",
    "loom.code_scip_parts",
    "loom.code_search_memo",
    "loom.code_summaries",
    "loom.code_symbol_ids",
    "loom.code_symbol_names",
    "loom.code_symbol_stats",
    "loom.code_symbols",
    "loom.code_term_freq",
    "loom.code_test_facets",
    "loom.code_test_map",
    "loom.code_unit_risk",
    "loom.code_unit_signal",
)

_CENSUS: tuple[Substrate, ...] = (
    # Sealed provider setup is namespace configuration; retirement fences writers
    # before the settled deletion, including historical credential versions.
    Substrate("loom.knowledge_source_push", None, "knowledge_source_push.delete", None),
    # In the user scope `memory.tombstone` only stamps these rows, which the later steps
    # read the user's keys from; `memory.retire` owns them and deletes them.
    # A live summary built from the user's memories counts too: `memory.retire` retires
    # one written since `consolidated.tombstone`.
    Substrate("loom.memory", f"({UID} OR {USER_SUMMARIES})", "memory.tombstone", "memory.retire"),
    # In the user scope, the shared copies promoted from the user's memories or from a
    # summary of them, which hold the full value. `memory.retire` owns them there, with
    # their history and search rows: on a rerun for a copy promoted since, it reads the
    # copy's namespace before deleting it, then rebuilds that namespace's spelling counts.
    Substrate("loom.shared", USER_PROMOTED, "shared.tombstone", "memory.retire"),
    # Every version of a shared copy, which a read at a past record time serves from. In
    # the user scope the count is of the rows the step deletes: the copies promoted from
    # the user's own memories and those promoted from a summary of them. The summaries
    # are read at census time from loom.memory's tombstoned rows, their history deleted:
    # a summary rebuilt without the user, which only the deleted history named, is not
    # counted, and once `memory.retire` has deleted them that half reads 0, as
    # `USER_CHUNKS` does. `shared_versions.delete` deletes them early; `memory.retire` owns
    # them in the user scope, with the copies.
    Substrate(
        "loom.shared_versions",
        USER_PROMOTED,
        "shared_versions.delete",
        "memory.retire",
    ),
    # In the user scope, the user's search rows, those of the summaries built from the
    # user's memories and those of the shared copies. `memory_embeddings.tombstone` deletes
    # them early; `memory.retire` owns them: on a rerun for a row written since, it reads
    # that row's namespace before deleting it, then rebuilds the namespace's spelling
    # counts.
    Substrate(
        "loom.memory_embeddings",
        f"({UID} OR {USER_SUMMARIES} OR {USER_SHARED_COPY_ROWS})",
        "memory_embeddings.tombstone",
        "memory.retire",
    ),
    # The user's history and that of the summaries built from the user's memories.
    Substrate(
        "loom.memory_versions",
        f"({UID} OR {USER_SUMMARIES})",
        "memory_versions.delete",
        "memory_versions.delete",
    ),
    Substrate(
        "loom.memory_code_links",
        UID,
        "code_links.delete",
        "code_links.delete",
    ),
    Substrate("loom.memory_code_link_queue", UID, "code_links.delete", "code_links.delete"),
    # The PRs and issues a memory's text names: its identity and key, no text.
    Substrate("loom.memory_event_refs", UID, "code_links.delete", "code_links.delete"),
    Substrate("loom.memory_instruction_refs", UID, "code_links.delete", "code_links.delete"),
    Substrate(
        "loom.working_memory",
        UID,
        "working_memory.tombstone",
        "working_memory.tombstone",
    ),
    Substrate(
        "loom.memory_evidence",
        UID,
        "raw_evidence.delete",
        "raw_evidence.delete",
        session_step="raw_evidence.delete",
    ),
    Substrate(
        "loom.memory_extraction_queue",
        UID,
        "raw_evidence.delete",
        "raw_evidence.delete",
        session_step="raw_evidence.delete",
    ),
    # User corrections hold a turn's excerpt and model text read from it.
    Substrate(
        "loom.memory_user_corrections",
        UID,
        "raw_evidence.delete",
        "raw_evidence.delete",
        session_step="raw_evidence.delete",
    ),
    Substrate(
        "loom.memory_chunks",
        f"({USER_CHUNKS} OR {USER_SUMMARY_CHUNKS})",
        "memory_chunks.tombstone",
        "memory_chunks.tombstone",
    ),
    Substrate(
        "loom.memory_belief_sources",
        USER_PARENT_KEYS,
        "source_links.tombstone",
        "source_links.tombstone",
    ),
    Substrate(
        "loom.memory_chunk_sources",
        USER_PARENT_KEYS,
        "source_links.tombstone",
        "source_links.tombstone",
    ),
    Substrate(
        "loom.entity_triple_memories",
        USER_GRAPH_KEYS,
        "graph_links.delete",
        "graph_links.delete",
    ),
    Substrate(
        "loom.entity_triple_rows",
        f"({UID} OR {USER_SUMMARY_IDS})",
        "graph_links.delete",
        "graph_links.delete",
    ),
    Substrate(
        "loom.entity_edge_memories",
        USER_GRAPH_KEYS,
        "graph_links.delete",
        "graph_links.delete",
    ),
    Substrate(
        "loom.entity_edge_rows",
        f"({UID} OR {USER_SUMMARY_IDS})",
        "graph_links.delete",
        "graph_links.delete",
    ),
    Substrate(
        "loom.entity_type_rows",
        f"({UID} OR {USER_SUMMARY_IDS})",
        "graph_links.delete",
        "graph_links.delete",
    ),
    Substrate("loom.session_summaries", UID, "summaries.tombstone", "summaries.tombstone"),
    Substrate("loom.entity_summaries", UID, "summaries.tombstone", "summaries.tombstone"),
    Substrate("loom.memory_records", UID, "records.tombstone", "records.tombstone"),
    Substrate("loom.memory_record_versions", UID, "records.tombstone", "records.tombstone"),
    Substrate(
        "loom.memory_record_fields",
        USER_RECORD_IDS,
        "records.tombstone",
        "records.tombstone",
    ),
    Substrate(
        "loom.memory_record_conflicts",
        USER_CONFLICT_RECORD_IDS,
        "records.tombstone",
        "records.tombstone",
    ),
    Substrate("loom.derived_facts", UID, "derived_facts.delete", "derived_facts.delete"),
    # The usage fold's side table (keyed by identity + memory_key).
    Substrate(
        "loom.memory_reinforcement",
        UID,
        "memory_reinforcement.delete",
        "memory_reinforcement.delete",
    ),
    # The three derived tables reach the user scope through the keys of the window they
    # quote (cache, precedents) or the entities only the user's memories or summaries of
    # them linked (communities) — parent-key predicates, as for the graph links. Read at
    # census time from loom.memory's tombstoned rows and the edge links; once
    # `memory.retire` has deleted the memory rows the predicates read 0, as
    # `USER_CHUNKS` does.
    Substrate(
        "loom.entity_communities",
        USER_COMMUNITY_ROWS,
        "entity_communities.delete",
        "graph_links.delete",
    ),
    Substrate(
        "loom.memory_ask_precedents",
        USER_PRECEDENT_KEYS,
        "ask_precedents.delete",
        "ask_precedents.delete",
    ),
    Substrate(
        "loom.llm_response_cache",
        USER_WINDOW_KEYS,
        "llm_response_cache.delete",
        "llm_response_cache.delete",
    ),
    # code.ask's answer cache: an answer asked in the namespace quotes its code, and one
    # that quoted memory excerpts names their namespace and keys. Every version holding
    # text counts in the namespace scope, its question included: a negative entry holds
    # no more, and a tombstone keeps the question.
    Substrate(
        "loom.code_answers",
        f"{USER_MEMORY_KEYS} AND {_HOLDS_TEXT}",
        "code_answers.delete",
        "code_answers.delete",
        ns_pred=f"{ANSWER_NS_EQ} AND {_HOLDS_QUESTION}",
    ),
    # User scope deletes the triples/edges only the user's memories (or summaries of
    # them) carried, through the link tables — but the census cannot count
    # them by user (no user axis), so they are namespace-only rows here.
    Substrate("loom.entity_edges", None, "entity_graph.delete", None),
    Substrate("loom.entity_triples", None, "entity_graph.delete", None),
    # The alias map holds names taken from memory text. Namespace axis only, as the edges:
    # a user erasure's `entity_names.prune` removes the names only the user's rows held,
    # judged while those rows exist, and counts what it deleted again itself, since a
    # census after the saga could no longer tell the user's names from anyone's.
    Substrate("loom.entity_canonical_map", None, "entity_canonical_map.tombstone", None),
    # The map's blocking keys hold the names it maps and parts of them. Namespace axis only,
    # as the map: `entity_names.prune` deletes a gone name's keys with its map rows.
    Substrate("loom.entity_name_keys", None, "entity_name_keys.delete", None),
    # Identity decisions: names, reasons and the principals that made and revoked them.
    # A namespace erasure deletes them; a user's replaces the user as either principal,
    # empties their words, and the decision stays as it is in force. The one-time pass's
    # entries the user's names alone gave are `entity_names.prune`'s, checked by it. A
    # decision made after the scrub is counted on any replica.
    Substrate(
        "loom.entity_decisions",
        DECISION_PERSON,
        "entity_decisions.delete",
        "entity_decisions.scrub",
        sequential=True,
    ),
    # The entity boost's table, deleted by `entity_vectors.delete`.
    Substrate(
        "loom.entity_vectors",
        f"(user_id = {{uid:String}} OR {USER_PARENT_KEYS} OR {USER_SUMMARY_VECTORS})",
        "entity_vectors.delete",
        "entity_vectors.delete",
    ),
    # The readable tables the review found outside the census.
    Substrate(
        "loom.conversations",
        UID,
        "conversations.tombstone",
        "conversations.tombstone",
        session_step="conversations.tombstone",
    ),
    Substrate(
        "loom.conversation_threads",
        UID,
        "conversations.tombstone",
        "conversations.tombstone",
        session_step="conversations.tombstone",
    ),
    Substrate(
        "loom.conversation_embeddings",
        UID,
        "conversations.tombstone",
        "conversations.tombstone",
        session_step="conversations.tombstone",
    ),
    Substrate(
        "loom.context_blobs",
        UID,
        "context_blobs.tombstone",
        "context_blobs.tombstone",
    ),
    Substrate(
        "loom.session_briefs",
        UID,
        "session_briefs.delete",
        "session_briefs.delete",
    ),
    Substrate(
        "loom.session_brief_revisions",
        UID,
        "session_briefs.delete",
        "session_briefs.delete",
    ),
    Substrate(
        "loom.memory_exposures",
        UID,
        "memory_exposures.delete",
        "memory_exposures.delete",
    ),
    # Which revision of an item a read's answer carried: the namespace's items, and in
    # the user scope the reads the user made (as the end user or the token's subject)
    # up to the second the erasure was recorded in. The user's later calls keep adding rows.
    Substrate(
        "loom.read_receipts",
        RECEIPT_READER_UP_TO,
        "read_receipts.delete",
        "read_receipts.delete",
    ),
    # The usage ledger names, on an agent's label, the run and the principal that posted
    # it: a namespace erasure deletes the namespace's events, a user's scrubs the labels
    # the user posted (the counts stay, as the totals summed them).
    Substrate(
        "loom.memory_usage_events",
        LABEL_ACTOR,
        "memory_usage_events.delete",
        "memory_usage_events.scrub",
    ),
    Substrate("loom.search_trace_log", None, "search_trace_log.delete", None),
    Substrate("loom.search_misses", MISS_ASKER, "search_misses.delete", "search_misses.delete"),
    # A gap names no user, so the census counts it in the namespace scope only; the
    # user's search_misses.delete step also deletes the builds of the user's namespaces.
    Substrate("loom.knowledge_gaps", None, "knowledge_gaps.delete", None),
    # A report holds its reporter's words; the user scope also counts the reports the user
    # took, until the step clears their name from them.
    Substrate(
        "loom.knowledge_reports",
        REPORT_PERSON,
        "knowledge_reports.delete",
        "knowledge_reports.delete",
        sequential=True,
    ),
    # A correction holds references with revisions and hashes and the values its change
    # plan proposes, and names the people it rests on; the user scope also counts the
    # corrections the user decided, until the step clears their name from them.
    Substrate(
        "loom.corrections",
        CORRECTION_PERSON,
        "corrections.delete",
        "corrections.delete",
        sequential=True,
    ),
    # When each mirrored source last listed, under its mirror's name: names and times.
    Substrate("loom.knowledge_source_listings", None, "knowledge_source_listings.delete", None),
    # Source-scoped ACL evidence, under the mirror: retain none after its erasure.
    Substrate("loom.knowledge_group_members", None, "knowledge_group_members.delete", None),
    # A replayed response body quotes whatever the op returned. The rows name
    # the caller's org and subject but no namespace and no end user, so both
    # scopes clear and count the org's rows (a cache — the cost is one miss
    # per retried key); see delete_idempotency_by_user.
    Substrate(
        "loom.idempotency",
        "1",
        "idempotency.delete",
        "idempotency.delete",
        ns_pred="1",
    ),
    # A stored bundle of an instance transfer holds the org's rows of every scope, and an
    # import's map and plan name its subjects, so every scope counts the rows naming the
    # org's transfers, org-wide, and the step drops each such transfer whole.
    Substrate(
        "loom.instance_transfer_orgs",
        "1",
        "instance_transfers.drop",
        "instance_transfers.drop",
        ns_pred="1",
        sequential=True,  # a transfer indexed after the step's read must fail the census
        session_step="instance_transfers.drop",
    ),
    # A code call's trace and outcome rows, and a code hook's event rows: in the user scope
    # those filed under the user id or made with the user's token, up to the second the
    # erasure was recorded in (a call's `ts`, an event's `ingested_at`). The user's later
    # calls keep adding rows.
    Substrate(
        "loom.code_search_trace",
        CODE_CALLER_UP_TO,
        "code_search_trace.delete",
        "code_search_trace.delete",
    ),
    Substrate(
        "loom.code_search_outcome",
        CODE_CALLER_UP_TO,
        "code_search_trace.delete",
        "code_search_trace.delete",
    ),
    Substrate(
        "loom.code_hook_events",
        HOOK_CALLER_UP_TO,
        "code_search_trace.delete",
        "code_search_trace.delete",
    ),
    Substrate("loom.events", UID, "events.delete", "events.delete"),
    Substrate("loom.memory_drops", None, "memory_drops.delete", None),
    # memory.delete_version's owed checks: a row's identity and key, 30-day TTL.
    Substrate(
        "loom.delete_version_checks",
        UID,
        "delete_version_checks.delete",
        "delete_version_checks.delete",
    ),
    # Memory webhook events: a row's identity, key and id, never its text; read for 3
    # days, a day's part dropped within about 4 (the TTL drops whole parts). An
    # erasure's own memory.erased announcements (no key, user '-') are not residue.
    Substrate(
        "loom.memory_webhook_outbox",
        UID,
        "memory_webhook_outbox.delete",
        "memory_webhook_outbox.delete",
        not_residue="event_type = 'memory.erased'",
    ),
    Substrate("loom.entity_degree", None, "entity_graph.delete", None),
    # In the user scope: a bot rule left with no supporter, and a curator's draft whose
    # missing-knowledge report is gone, each while it still holds its text.
    Substrate(
        "loom.learnings_queue",
        ORPHAN_LEARNINGS,
        "learnings_queue.delete",
        "learnings_queue.delete",
        # The predicate reads the reports: a replica behind an acknowledged one would
        # count the draft that answers it as residue.
        sequential=True,
    ),
    Substrate(
        "loom.learnings_supporters",
        UID,
        "learnings_queue.delete",
        "learnings_queue.delete",
    ),
    # A namespace's guide: free text its writers wrote about the namespace.
    Substrate("loom.namespace_guides", None, "namespace_guides.delete", None),
    # Who answers for a shared memory and each review of it: keys, principals and
    # content hashes. A namespace erasure deletes the namespace's rows; a user's blanks
    # the user as steward and as the principal that assigned or reviewed, and the item
    # stays, unassigned.
    Substrate(
        "loom.stewardship_events",
        STEWARD_OR_ACTOR,
        "stewardship.delete",
        "stewardship.scrub",
    ),
    # A decision's review records: who confirmed, corrected or marked it wrong, with their
    # reason and note, no decision text. A namespace erasure deletes the namespace's rows;
    # a user's replaces the user as the reviewer and clears their reason and note, and the
    # row stays.
    Substrate(
        "loom.decision_reviews",
        user_pred=LABEL_ACTOR,
        ns_step="decision_reviews.delete",
        user_step="decision_reviews.scrub",
    ),
    # A namespace's schema checks: the tables and columns its maintainers declared,
    # content hashes and principals, no memory or document text. A namespace erasure
    # deletes the namespace's rows; a user's replaces the user as the principal that
    # wrote a row, and the row stays.
    Substrate(
        "loom.knowledge_schema_checks",
        LABEL_ACTOR,
        "schema_checks.delete",
        "schema_checks.scrub",
        sequential=True,
    ),
    # A namespace's skills: the text of every revision its writers saved. No user
    # axis: `user_id` is '-' on every row.
    Substrate("loom.skills", None, "skills.delete", None),
    # A namespace's regression suites: cases its administrators wrote, which quote the
    # expected answers. No user axis: a user's erasure does not reach a case.
    Substrate("loom.knowledge_suites", None, "knowledge_suites.delete", None),
    # The results a runner recorded for a suite's cases: no case text, but `config`
    # values are free text the runner wrote. No user axis.
    Substrate("loom.knowledge_suite_results", None, "knowledge_suites.delete", None),
    # The draft cases writers filed for a suite: each holds a prompt and an expected
    # answer, and a dismissed draft's text stays until this step. No user axis: a
    # user's erasure does not reach a draft.
    Substrate("loom.knowledge_suite_drafts", None, "knowledge_suites.delete", None),
    # Task inbox plane: the brief and the notes quote source
    # and issue text; keyed on the inbox's owner namespace. Its user axis is the
    # reminder task, whose brief names the accounts that should act, and the question,
    # addressed to a person or posted by their token.
    Substrate("loom.tasks", PERSON_TASKS, "tasks.delete", "tasks.person_delete"),
    Substrate("loom.task_events", UID, "tasks.delete", "tasks.delete"),
    Substrate("loom.agent_runs", UID, "agent_runs.delete", "agent_runs.delete"),
    # A run's live state: in the user scope the rows of the user's runs, by user id or by
    # the run's person, up to the second the erasure was recorded in.
    Substrate(
        "loom.run_state",
        RUN_STATE_CALLER_UP_TO,
        "run_ledger.delete",
        "run_ledger.delete",
        session_step="run_ledger.delete",
    ),
    # The checks a run reported: in the user scope those of the runs filed under the user
    # id and those the user reported, up to the second the erasure was recorded in.
    Substrate(
        "loom.run_checks",
        RUN_ROW_CALLER_UP_TO,
        "run_ledger.delete",
        "run_ledger.delete",
        session_step="run_ledger.delete",
    ),
    # What a run is changing, the same way, by when each key was first reported.
    Substrate(
        "loom.run_intents",
        RUN_INTENT_CALLER_UP_TO,
        "run_ledger.delete",
        "run_ledger.delete",
        session_step="run_ledger.delete",
    ),
    # The commits and pull requests a run produced: in the user scope those of the runs
    # filed under the user id or whose person the user is, recorded up to the second the
    # erasure was recorded in.
    Substrate(
        "loom.code_run_links",
        RUN_ROW_CALLER_UP_TO,
        "run_ledger.delete",
        "run_ledger.delete",
        session_step="run_ledger.delete",
    ),
    Substrate("loom.operator_edges", None, "curation.tombstone", None),
    Substrate("loom.conflict_allowlist", None, "curation.tombstone", None),
    Substrate("loom.memory_categories", None, "curation.tombstone", None),
    Substrate(
        "loom.consolidation_runs",
        UID,
        "consolidation_runs.delete",
        "consolidation_runs.delete",
    ),
    # A failure's payload names its writer (a bulk write's identity).
    Substrate(
        "loom.memory_projection_failures",
        PAYLOAD_UID,
        "projection_failures.delete",
        "projection_failures.delete",
    ),
    # The repository index, counted for a namespace scope and owned by `code_index.purge`; no
    # user axis (the rows are the repository's, not a subject's).
    *(Substrate(table, None, "code_index.purge", None) for table in CODE_INDEX_TABLES),
    # The knowledge plane: chunk text, and the whole documents with their uploaded
    # originals, every version. A user's are the ones they wrote (`user_id`), and the
    # documents that name them as the person who published a revision from a draft,
    # protected it or showed its hidden passages (`PERSON_COLUMNS`), whose names the step
    # blanks; an original shared with another writer's document stays, so originals are
    # counted by namespace only.
    Substrate("loom.chunks", UID, "chunks.supersede", "chunks.supersede"),
    # The postings of loom.chunks: the words of each chunk's text and, on its chunk row,
    # its address and writer. A namespace counts every row; a user the chunk rows that
    # carry their `user_id`, as term rows carry none. A delete removes a chunk's term rows
    # first and its chunk row last, so a user's chunk row left reopens the step.
    Substrate("loom.chunk_terms", UID, "chunk_terms.erase", "chunk_terms.erase"),
    Substrate(
        "loom.documents",
        f"({UID} OR {DOCUMENT_PERSON})",
        "documents.tombstone",
        "documents.tombstone",
    ),
    Substrate("loom.document_blobs", None, "documents.tombstone", None),
    # Lineage edges of mined decisions: quotes are document text. Every row of the scope
    # counts. In the user scope the edges holding text of the user's documents count:
    # every edge is the extractor's (`user_id` '-'), so the user is found by
    # `doc_user_id` or through the documents; the scrub step stamps them
    # `cause = 'erasure'` with no text, and leaves the decision rows as they are.
    Substrate(
        "loom.decision_sources",
        user_pred=USER_DOC_EDGES,
        ns_step="decision_sources.delete",
        user_step="decision_sources.scrub",
        ns_pred=EDGE_NS_EQ,
    ),
    # What Loom derives from a document's text: its sections, frontmatter properties and
    # anchor warnings, and one row per anchor with the declaration as written. A user's
    # keys go whole, so every version counts.
    Substrate("loom.document_parses", UID, "living_documents.delete", "living_documents.delete"),
    Substrate("loom.document_anchors", UID, "living_documents.delete", "living_documents.delete"),
    # Turn maps: speaker labels, participants and their emails per document revision; a
    # user's keys go whole, so every version counts.
    Substrate(
        "loom.discussion_turns",
        user_pred=UID,
        ns_step="discussion_turns.delete",
        user_step="discussion_turns.delete_by_user",
    ),
    # The marks of sections that may be stale: their parts hold declarations (document
    # text) and commit authors. A user's open keys and episodes go whole; the events hold
    # no text and go by the user's rows.
    *(
        Substrate(table, UID, "living_documents.delete", "living_documents.delete")
        for table in (
            "loom.document_open_marks",
            "loom.document_marks",
            "loom.document_mark_events",
        )
    ),
    # The documents a page was built from: the page's edges, each naming its source's
    # address and owner. Erasing a source scrubs it from other namespaces' edges, so a
    # row in scope is one declared in it or one still naming a document in it.
    *(
        Substrate(
            table,
            "(user_id = {uid:String} OR target_user_id = {uid:String})",
            "living_documents.delete",
            "living_documents.delete",
            ns_pred="(namespace = {ns:String} OR target_namespace = {ns:String})",
        )
        for table in ("loom.document_links", "loom.document_link_targets")
    ),
    # Agents' held edits of documents: the text, the change note and the author, decider
    # and token creator. A user's drafts go whole, every version at once. Counted with
    # sequential consistency.
    Substrate(
        "loom.document_drafts",
        DRAFT_PERSON,
        "document_drafts.delete",
        "document_drafts.delete",
        sequential=True,
    ),
    # Who uploaded each original: a user's rows go with their originals.
    Substrate("loom.blob_uploads", UID, "documents.tombstone", "documents.tombstone"),
    # Server-side ingestion: an upload names its file and its uploader; a job holds
    # the document's title, description, metadata and file name. Both go with the
    # documents.
    Substrate(
        "loom.knowledge_uploads",
        UID,
        "documents.tombstone",
        "documents.tombstone",
    ),
    Substrate("loom.knowledge_ingestions", UID, "documents.tombstone", "documents.tombstone"),
    # A cancel names its job and who asked for it.
    Substrate(
        "loom.knowledge_ingest_cancels",
        UID,
        "documents.tombstone",
        "documents.tombstone",
    ),
    # The datasets typed from an ingested file's tables: their catalog (sheet and
    # column names) and their rows (the cell values) go with the documents.
    Substrate("loom.datasets", UID, "documents.tombstone", "documents.tombstone"),
    Substrate("loom.dataset_rows", UID, "documents.tombstone", "documents.tombstone"),
    # The index table for document vectors: a copy of each indexed chunk's vector under
    # the chunk's identity. Its step drops whole partitions, so every row of a namespace
    # in scope leaves, and any row counts.
    Substrate("loom.chunk_vectors", UID, "chunk_vectors.drop", "chunk_vectors.drop"),
    # The index table for memory search vectors: a copy of each indexed search
    # document's vector under its identity, scope, key and version. Its step drops whole
    # partitions, so every row of a namespace in scope leaves, and any row counts.
    Substrate("loom.memory_vectors", UID, "memory_vectors.drop", "memory_vectors.drop"),
    # The spelling counts a whole-namespace search reads and its trace shows. No user
    # axis: the user scope counts the namespaces where a search row of the user is still
    # live, whose counts may still hold it, and `memory.retire` rebuilds them.
    Substrate(
        SPELLING_TABLE, USER_LIVE_SEARCH_NAMESPACES, "term_aggregates.delete", "memory.retire"
    ),
)

# Steps that mutate a table the census does not count, with the reason. The
# registry test holds each saga's step list to `_CENSUS` owners ∪ these, so a
# step cannot appear without saying whether the census sees its table.
#   entity_names.prune               — the alias map rows, their blocking keys and
#                                       the one-time pass's entries of the names only
#                                       the user's rows held: namespace-axis census
#                                       tables, whose user rows the step counts again
#                                       itself
#                                       before the user's rows go.
#   agent_events.scrub               — identity scrubbed, rows kept for cost;
#                                       the user's rows of the hourly spend
#                                       rollup deleted and counted by the step
#                                       itself. Not counted here: a namespace
#                                       erasure keeps the rollup's namespace
#                                       rows, as it keeps the events.
#   subject_last_seen.delete         — an end user's newest-call row: an
#                                       identifier, no memory content.
#   consolidated.tombstone           — loom.memory rows under another identity,
#                                       their search rows, code links and event
#                                       refs. The memory and search rows count
#                                       the summaries in both scopes; their
#                                       loom.memory_code_links and
#                                       loom.memory_event_refs rows only in the
#                                       namespace scope. `memory.retire` (the
#                                       user-scope owner of loom.memory) runs the
#                                       same pass again.
#   procedure_runs / query_nodes / session_outcomes / term_aggregates .delete
#                                    — derived ledgers without a read path
#                                       into memory content; not censused.
#                                       The spelling counts that
#                                       term_aggregates.delete also deletes
#                                       are read by a search: a census row.
#   code_index.purge                 — loom.code_term_df, which a refreshable view
#                                       replaces whole from the tables the step
#                                       purges; `refresh_code_views` rebuilds it,
#                                       and a count before the rebuild finishes
#                                       would fail an erasure that is done. Every
#                                       other code table is a census row.
STEP_ONLY_TABLES: dict[str, tuple[str, ...]] = {
    # A `loom authority migrate` pre-copy's Postgres rows: counted, while the copy
    # exists, by `authority_copy.residue` with the Postgres substrates, not by this
    # registry of ClickHouse tables.
    "authority_copy.forget": (),
    # Captures retained hash-only consent policy; this auxiliary step erases no table.
    "memory.refusals": (),
    # Captures again what the removed deliveries landed; erases no table.
    "memory.refusals.delivered": (),
    # Has each worker delete the token an account row names, then deletes the confirmed
    # rows of `loom.mcp_worker_accounts`, which `pg_knowledge.delete` owns in the census.
    "worker_credentials.revoke": (),
    # Deletes rows of three census tables of the namespace axis (the alias map, its
    # blocking keys and the identity decisions) and fails while any of the rows it deleted
    # is still stored.
    "entity_names.prune": (),
    "agent_events.scrub": (
        "loom.agent_events",
        "loom.agent_events_private",
        "loom.agent_spend_hourly",
    ),
    "subject_last_seen.delete": ("loom.subject_last_seen",),
    "consolidated.tombstone": (
        "loom.memory",
        "loom.memory_embeddings",
        "loom.memory_code_links",
        "loom.memory_event_refs",
    ),
    "procedure_runs.delete": ("loom.procedure_runs",),
    "query_nodes.delete": ("loom.query_nodes",),
    "session_outcomes.delete": SESSION_OUTCOME_TABLES,
    # The spelling counts are a census row; the other aggregates are not.
    "term_aggregates.delete": tuple(t for t in TERM_AGGREGATE_TABLES if t != SPELLING_TABLE),
    "code_index.purge": ("loom.code_term_df",),
    # Who began each still-open run (KeeperMap: ids and user ids, no run text);
    # dropped beside the runs, not counted.
    "agent_runs.delete": ("loom.agent_run_claims",),
    # What a grant, an invitation, a group and the collection tree say about a user
    # as a principal: identifiers, no memory content; rewritten, not counted.
    "grants.revoke": ("loom.namespace_grants", "loom.namespace_invites"),
    "groups.remove_member": ("loom.principal_groups",),
    "personal.retire": ("loom.namespaces",),
    # Deactivates the namespace's sources and clears their credentials, and a crawl's
    # selected addresses, approval and registrant: configuration an admin wrote (ids,
    # names, a filter's name fragment), no memory or document content.
    "knowledge_sources.retire": ("loom.knowledge_sources",),
    # Connection metadata and sealed credentials, no query text; removed so the source
    # cannot draft again into the erased namespace.
    "query_history_sources.delete": ("loom.query_history_sources",),
    # A namespace's copy rules: namespace names, typed predicates and the owner's
    # subject; and each rule's last unattended run: times, counts and codes. No memory
    # value in either; deleted for the destination and for the source alike, not counted.
    "copy_rules.delete": ("loom.memory_copy_rules", "loom.memory_copy_rule_runs"),
    # Which `acl-` namespaces hold a namespace's mirrored documents: names only, no
    # content. Every step also purges the mirrors; this one writes them `deleted`.
    "knowledge_mirrors.forget": ("loom.knowledge_mirrors",),
    "collections.forget_owner": ("loom.collections", "loom.namespaces"),
    # A namespace's document rules: a repository id, switches and the setters' names; no
    # document text. Deleted with the namespace; a user erasure blanks the user's names.
    "living_documents.delete": ("loom.document_rules",),
    # A matter name and admin subjects; a hold released before its namespace's erasure is
    # scrubbed to its number and its older versions deleted; an active hold outlives the
    # erasure by design, is marked erased_at and is written scrubbed when it is released.
    "legal_holds.release_erased": ("loom.legal_holds",),
    # Addresses of held documents an erasure skipped, with the ledger's own scope values:
    # written by this step, kept while a hold keeps the documents (counting them would
    # fail the census of every erasure a hold outlives), finished by the release leg's
    # run_released and deleted with every version by hold_waits.delete_done 90 days after
    # they finished, once the ledger row they extend has expired; the audit row
    # erasure.hold_wait.finished (an address hash, no user id) is the lasting record.
    "erasure_hold_waits.record": ("loom.erasure_hold_waits",),
    # The org's other cache: its cached query vectors (never their text), deleted
    # org-wide beside the replay bodies at both scopes but not counted, since any
    # search in the org refills them between the step and the census.
    "idempotency.delete": ("loom.embedding_cache",),
    # A stored bundle's bytes, deleted, and the ledger rows of the transfers naming the
    # org, left `deleted` with no map, plan or result: found through the counted rows that
    # name its orgs, before those are deleted. Under the Postgres authority, where every
    # transfer is a job, the step deletes the jobs (`pg:loom.jobs`, kind
    # `instance_transfer`) in place of ledger rows, and refuses while the ledger holds one
    # of the transfers, which no boot has carried into a job yet.
    "instance_transfers.drop": ("loom.instance_transfer_parts", "loom.instance_transfers"),
    # The state of a namespace's document vector index and of its postings: names, a
    # method or state word, counters, version ids and a cursor that is a copy of a
    # `loom.chunks` key; no chunk text and no vector.
    # A namespace erasure deletes its rows after the drop, a user erasure writes its
    # reset requests there; not counted. The step's census row is `loom.chunk_vectors`.
    "chunk_vectors.drop": ("loom.chunk_vector_state",),
    # The same for the memory index (and its purge and size rows: requests and counts);
    # its census row is `loom.memory_vectors`.
    "memory_vectors.drop": ("loom.memory_vector_state",),
}

# Every other `loom.*` table in schemas/schema.sql, with the reason it holds
# no memory content in scope (or cannot be scoped). The registry test fails on
# a CREATE TABLE that is in none of the three lists, so a new table is
# classified the day it lands.
NO_MEMORY_CONTENT: dict[str, str] = {
    "loom.knowledge_mirror_latch": (
        "One deployment-wide enablement timestamp; no identity or content. Tenant erasure "
        "cannot lift protection; only the deployment mirror eraser clears this row last."
    ),
    "loom.analysis_canary": (
        "One constant row in a reserved scope (org '', namespace '') that insights.query's "
        "probe reads; no content."
    ),
    "loom.analysis_secrets": (
        "One row: insights.query's sealed scope key and analyst password; no org, "
        "namespace or content."
    ),
    "loom.sql_access": (
        "Which (org, namespace) each SQL user of the SQL surface reads: ClickHouse user "
        "names and scopes, no content."
    ),
    "loom.assistant_service": (
        "Retained assistant provisioning metadata (email and agent id) and its "
        "sealed password and API key; no org, namespace or content."
    ),
    "loom.chunk_supersessions": (
        "One row per retired knowledge ingestion — (org, namespace, "
        "embedding_model, source_uri, doc_version, superseded_at), each a copy of a "
        "loom.chunks key; no chunk text. It narrows what loom.chunks serves and goes where "
        "that table's purge goes: a purge deletes the chunks it names, and a row left "
        "behind names no chunk."
    ),
    "loom.document_removals": (
        "Addresses, address hashes, causes, item times and hold numbers of removed "
        "documents; no title or text. The record a privacy removal leaves so the purge and "
        "knowledge.restore know why the document went."
    ),
    # -- telemetry derived from the ledger -----------------------------------
    "loom_telemetry.sli_minute": (
        "Request counts and latency quantiles per minute, operation and org, rolled up "
        "from loom.agent_events by a materialized view — counters keyed by operation and "
        "org name, no memory, conversation, document or code content; expires after 400 days."
    ),
    # -- configuration, not content ------------------------------------------
    "loom.deployment_config": (
        "The deployment's published settings every replica checks itself against (one "
        "JSON row, no secrets) — configuration, keyed by name, holding no memory, "
        "conversation, document or code content."
    ),
    "loom.provider_configuration": (
        "Deployment-wide model settings and encrypted API credentials with rebuild "
        "checkpoints; no memory, conversation, document or code content. "
        "Operator configuration is not owned by a data-plane principal."
    ),
    "loom.qa_sources": (
        "A tracker source a person registered (host, database, read-only user, "
        "an encrypted password, the tracker namespaces reading it) — deployment configuration "
        "keyed by (org, name), holding no memory or record content; retired by active=false."
    ),
    "loom.task_inboxes": (
        "An inbox a namespace admin registered (owner agent, posters, "
        "accepted disclosure, lease defaults) — configuration keyed by (org, inbox), "
        "holding no task text."
    ),
    "loom.task_poster_policies": (
        "Trust per poster and kind (deny/review/auto, caps, evidence "
        "field names, streak) — policy keyed by (org, inbox, poster, kind), no task text."
    ),
    "loom.task_leases": (
        "The live lease per task in ClickHouse Keeper (task id, owner "
        "label, fence, lease_until) — identifiers only, deleted on the terminal transition "
        "and by the lease sweep's reconcile for a task that is gone or ended."
    ),
    "loom.memory_webhook_attempts": (
        "The webhook worker's record per event (event id, status, attempt count, next "
        "attempt, last HTTP status and error): it holds no key or identity, so an event's "
        "erasure leaves nothing here to send or to read back; read for 3 days, a day's part "
        "is dropped within about 4."
    ),
    "loom.memory_webhooks": (
        "A webhook a namespace admin registered (URL, the name of the environment "
        "variable holding its signing secret, event types) — configuration keyed by "
        "(org, namespace, webhook_id), holding no memory content and no principal id: "
        "who registered it is in the audited webhook.register row."
    ),
    "loom.task_webhook_cursor": (
        "The signed-webhook delivery cursor per inbox (last acknowledged "
        "event seq, attempts, next try, last HTTP status) — identifiers only, no task text."
    ),
    "loom.code_repos": (
        "A repository entry a person added (GitHub owner/name, branch, "
        "join rule, an encrypted fetch token) — deployment configuration keyed by "
        "(org, namespace), holding no memory or source content; retired by active=false. "
        "An operator entry's retirement is a removed page row naming the repository and "
        "the admin who retired it."
    ),
    "loom.code_repo_groups": "group names and member namespaces; changes are in the audit log",
    # -- no tenant axis: cannot be scoped by namespace or user -----------------
    "loom.audit_checkpoints": "hash-chain checkpoints over the audit log; digests only.",
    "loom.blacklist_version": "singleton version counter for the blacklist cache.",
    "loom.acl_versions": (
        "change counts per org and kind for the grant cache; an org name, a kind and a number."
    ),
    "loom.worker_status": (
        "worker health per pass: worker name, launcher label, status, "
        "counters, a bounded error text and a resume cursor; `namespace` is the label of "
        "the namespace a pass reached, not a tenant axis over memory rows; the sensitivity "
        "sweep's cursor names an org, a namespace and an agent, never a user or a memory "
        "key, and so do the repair walk cursors of embedding_worker and entity_extractor, "
        "beside the walk's start time and a count of the agent's keys passed; the "
        "document_blob_gc cursor is a bucket key: an "
        "org, a namespace and an original's sha256, no bytes; the knowledge_source_requests "
        "cursor names an org, a namespace and a document source, no document; the "
        "knowledge_source_retire cursor "
        "names a queued source's id and its org's hash, and for the copy age scan an org's "
        "hash, a namespace and an assigned document source, no document; the "
        "knowledge_retired_purge cursor is a loom.chunk_supersessions key: an org, a "
        "namespace, an embedding model, a document's address and an ingestion stamp, no "
        "text; no user axis, no memory row; 30-day TTL."
    ),
    "loom.qa_link_candidates": (
        "issue and PR numbers of the public tracker record with scores and titles, keyed by "
        "org + tracker namespace; no memory row, no user axis."
    ),
    "loom.qa_item_embeddings": (
        "QA reference data, no memory content, namespace-scoped: the "
        "public tracker record's issue and PR numbers, titles and the vectors loom's tracker_embed "
        "pass computed over them, keyed by org + tracker namespace; no memory row, no user axis."
    ),
    "loom.code_backport_gaps": (
        "PR numbers, titles and backport verdicts of the public code record per release "
        "branch, keyed by org + code namespace; no memory row, no user axis."
    ),
    "loom.revoked_tokens": "auth plane: revoked JWT ids.",
    "loom.machine_identities": "auth plane: registered bots and their public keys; no memory.",
    "loom.org_model_calls": "whether an org's data may go to a model, and who said so; no memory.",
    "loom.org_retention": "an org's default retention in days, and who set it; no memory.",
    "loom.org_directory": (
        "with no router, each org's row: display name, origin, version, state, when it was "
        "suspended, moved to deleting and deleted, and its owner claim's hash and times; no "
        "memory, no subject or email. A deleted org's row is kept, so its name stays retired."
    ),
    "loom.org_deletions": (
        "with no router, the org_delete job's record of each org it erases: its step, its "
        "place in each step, the time its stop wait started and the org's final usage sums; "
        "no memory content, kept after the org is deleted."
    ),
    "loom.org_admins": (
        "auth plane, with no router: the account subjects a redeemed owner claim made org "
        "admins of an org, and when each was granted or revoked; no memory content. A revoked "
        "row is kept, as a revoked grant is, and no erasure deletes a row: org.update "
        "remove_org_admin revokes one."
    ),
    "loom.retention_restamps": (
        "the retention ledger: org, namespace and table names with the times of the "
        "changes each table's restamp and the lowerings its TTL recalculation covered; "
        "no memory."
    ),
    "loom.retention_backfills": (
        "per table and stamp, how far the retention backfill got: an org and namespace "
        "name as its resume point and times; no memory."
    ),
    "loom.retention_tables": (
        "per managed table, its default retention and when its restamp runs and TTL "
        "recalculations started; no tenant, no memory."
    ),
    "loom.extraction_policies": "the operator's rules for what extraction stores; no memory.",
    "loom.sso_links": (
        "auth plane: verified account links and signed issuer/domain evidence; no memory content."
    ),
    "loom.scim_users": (
        "auth plane: the people the identity provider provisions (email, the emails "
        "list it sent, userName, active) and the subjects a deactivation revoked; no memory."
    ),
    "loom.oauth_signin_state": (
        "auth plane: Keeper sign-in state (codes, devices, sessions), including optional "
        "verified sign-in email metadata; no memory content."
    ),
    "loom.oauth_state": (
        "auth plane: OAuth client registrations, refresh grants with optional verified "
        "sign-in email metadata, and owed revocations; no memory content."
    ),
    "loom.service_accounts": "auth plane: service-account definitions.",
    "loom.user_state": "per-subject UI state (default namespace).",
    # -- ledgers of the erasure itself, kept by design ----------
    "loom.erasure_requests": "the erasure ledger; scope_value names the scope, 90-day TTL.",
    "loom.erasure_reversals": "reversal ledger: memory ids/keys restored after an erasure.",
    "loom.audit_log": (
        "the audit trail, including of the deletion itself; `subject` names keys, ids, "
        "principals and vocabulary values, and holds other text only as a SHA-256 and "
        "length (`audit.input_subject`)."
    ),
    # -- counters and aggregates: ids or counts, no text -----------------------
    "loom.memory_usage_totals": "SummingMergeTree of the usage ledger; counts by memory_id.",
    "loom.memory_served_daily": "agent reads that returned a memory, per day; counts by memory_id.",
    "loom.memory_exposure_breadth_hourly": "hourly exposure breadth per actor/agent; no keys.",
    "loom.agent_cost_rollup_daily": "cost aggregates per (org, namespace, agent, day, operation).",
    "loom.usage_meter": (
        "the billing record: each process's running request counts, model spend and "
        "published revisions per (org, day, meter), and under the Postgres authority the "
        "cost rollup's ClickHouse work and bytes held per org, with '-' for work of no "
        "org; numbers keyed by org name, no namespace, user or content; expires after "
        "400 days."
    ),
    "loom.namespace_finding_counts": (
        "counts of findings per (org, namespace, day): rule codes and kind names the "
        "server defines, counts, severities and rule versions; no key, value, user, "
        "agent or sample."
    ),
    "loom.agent_turn_usage": "token counts and cost per turn; no text.",
    "loom.namespace_write_marks": "last-write marks per plane (AggregatingMergeTree).",
    "loom.namespace_write_keys": "each namespace's last-write time as a Keeper key.",
    "loom.graph_projections": (
        "ids and start times of graph projections in flight and each namespace's last "
        "graph-write time, as Keeper keys."
    ),
    "loom.auth_attempts": "keyed hashes of sign-in identifiers and client addresses; 1-day TTL.",
    "loom.keyring_readers": "each process's host, pid and keyring refresh interval; 1-day TTL.",
    "loom.carry_acks": "each process's host, pid and column-list fingerprints; 1-day TTL.",
    "loom.storage_authority": "the deployment's memory authority, epoch and id; no tenant data.",
    "loom.authority_copy": (
        "whether a `loom authority migrate` pre-copy exists, its deployment id and copy id; "
        "no tenant data."
    ),
    "loom.instances": "one heartbeat row per Loom process: build, fingerprints, host; no content.",
    "loom.cell_heartbeats": (
        "per Loom process, its LOOM_CELL, tenancy mode and configuration fingerprint; no content."
    ),
    "loom.frontend_assets": "the dashboard's built JS, CSS and fonts; no tenant data; 30-day TTL.",
    "loom.embedder_calibration": "similarity thresholds per embedder model; no content.",
    "loom.usage_acted_credits": "hashes of credited write/read pairs; no text; 3-day TTL.",
    "loom.policy_decisions": (
        "request-level policy verdicts: rule ids, error codes, latency; no memory text; "
        "90-day TTL ages the identity columns out."
    ),
    # -- namespace registry and configuration ---------------------------------
    "loom.signing_keys": "token signing keys, sealed with the root secret; no subject data.",
    "loom.runtime_overrides": (
        "operator rate-limit, latency-budget and setting overrides: numbers and "
        "operator-written names and patterns (namespaces, orgs, agents, tool globs), "
        "no memory content."
    ),
    "loom.namespace_types": "per-type retention/dedup configuration.",
    "loom.namespace_visits": (
        "last-seen per (subject, namespace): the picker's new flag and the take-up a visit records."
    ),
    "loom.namespace_policies": "admin-authored access policies (effect, actions, condition).",
    "loom.namespace_ontology": "admin-registered kinds/names for the ontology.",
    "loom.namespace_snapshots": (
        "counts and the source namespace of each snapshot; the payload is returned "
        "to the caller and never stored."
    ),
    "loom.namespace_calibration_result": "calibrated thresholds per namespace; numbers only.",
    "loom.categories": "namespace taxonomy (name, description, summary) authored by the operator",
    "loom.memory_schemas": "admin-authored record schemas.",
    "loom.memory_schema_fields": "fields of the admin-authored record schemas.",
    "loom.profile_schemas": (
        "admin-authored profile schemas: property names and descriptions; each user's "
        "profile built from one is a loom.memory row."
    ),
    "loom.blacklist": "consent patterns authored by admins; policy, not subject data.",
    "loom.memory_refusals": (
        "durable deletion consent fingerprints; no removed plaintext or TTL. "
        "Retained so erasure cannot permit the same value to be learned again."
    ),
    # -- tracker plane: org-shared reference data mirrored from CI, not anyone's
    # memory; rebuilt from the source, never read into a memory answer.
    "loom.qa_test_daily": (
        "tracker plane: per-test daily roll-up of the public CI history (counts, hours, "
        "PR numbers); re-rolled from the source by the tracker_test_daily worker, "
        "no memory content."
    ),
    "loom.qa_fail_hours": ("tracker plane: failing tests and PR heads per CI hour; counts only."),
    "loom.qa_rollup_days": ("tracker plane: the roll-up worker's ledger per day; counts only."),
}


def classified_tables() -> dict[str, str]:
    """Every table the registry knows → which list holds it
    (`census` | `step_only` | `no_memory_content` | `canonical_owner`)."""
    out: dict[str, str] = {}
    for sub in _CENSUS:
        out[sub.table] = "census"
    for tables in STEP_ONLY_TABLES.values():
        for t in tables:
            out.setdefault(t, "step_only")
    for t in NO_MEMORY_CONTENT:
        out.setdefault(t, "no_memory_content")
    for t in CANONICAL_OWNER_TABLES:
        out.setdefault(t, "canonical_owner")
    return out


async def connected_account_residue(
    org: str,
    subject: str,
    kind: str,
    *,
    keep_connection: str | None = None,
    ch: _CHClient | None = None,
) -> int:
    """Count every historical row for one canonical owner, never a namespace/user id.

    Disconnect may retain exactly its empty inactive marker. A canonical-person
    deletion passes no marker and counts every row, including that identity key.
    """
    predicate = "org = {org:String} AND subject = {subject:String} AND kind = {kind:String}"
    params = {"org": org, "subject": subject, "kind": kind}
    if keep_connection is not None:
        predicate += (
            " AND NOT (connection_id = {keep:String} AND NOT active "
            "AND account_id = '' AND workspace_id = '' AND account_email_enc = '' "
            "AND credential_enc = '' AND empty(scopes) AND refresh_id = '' "
            "AND connected_at IS NULL)"
        )
        params["keep"] = keep_connection
    row = await (ch or _default_client()).query_one(
        "SELECT count() AS n FROM loom.connected_accounts WHERE " + predicate,
        params=params,
    )
    if row is None or "n" not in row:
        raise RuntimeError("connected_account_census_unavailable")
    return int(row["n"])


async def connected_source_residue(
    org: str,
    namespace: str,
    subject: str,
    kind: str,
    *,
    ch: _CHClient | None = None,
) -> int:
    """Canonical-owner deletion includes historical bindings, without matching user_id."""
    row = await (ch or _default_client()).query_one(
        "SELECT count() AS n FROM loom.knowledge_sources "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        f"AND owner_subject = {{owner:String}} AND {NATIVE_ACCOUNT_BINDING}",
        params={"org": org, "ns": namespace, "owner": subject, "kind": kind},
    )
    if row is None or "n" not in row:
        raise RuntimeError("connected_source_census_unavailable")
    return int(row["n"])


async def worker_source_residue(
    org: str, subject: str, *, before: int | None, ch: _CHClient | None = None
) -> int:
    """An owner's worker rows in every namespace, counted raw with sequential
    consistency, so a namespace the erasure's listing missed still counts."""
    with sequential_reads():
        row = await (ch or _default_client()).query_one(
            f"SELECT count() AS n FROM loom.knowledge_sources WHERE {worker_owner_rows(before)}",
            params={"org": org, "owner": subject, "before": before},
        )
    if row is None or "n" not in row:
        raise RuntimeError("worker_source_census_unavailable")
    return int(row["n"])


async def worker_account_residue(
    org: str, connections: Sequence[str], *, ch: _CHClient | None = None
) -> int:
    """The org's raw worker rows bound to `connections` in every namespace
    (`WORKER_ACCOUNT_ROWS`), counted with sequential consistency, so a row another
    replica wrote still counts."""
    total = 0
    with sequential_reads():
        for part in ch_params.chunks(list(connections)):
            row = await (ch or _default_client()).query_one(
                f"SELECT count() AS n FROM loom.knowledge_sources WHERE {WORKER_ACCOUNT_ROWS}",
                params={"org": org, "connections": part},
            )
            if row is None or "n" not in row:
                raise RuntimeError("worker_source_census_unavailable")
            total += int(row["n"])
    return total


def _pg_census(scope_type: str) -> dict[str, str]:
    """The Postgres authority's substrates a scope counts, only under that authority; none
    for a session, whose raw turns Postgres never holds."""
    return pg_census(scope_type) if pg.enabled() and scope_type != "session" else {}


def scope_predicate(table: str, scope_type: str) -> str | None:
    """The census predicate of `table`'s rows in a scope (`Substrate.predicate`); None
    for a table the census leaves out."""
    return next((s.predicate(scope_type) for s in _CENSUS if s.table == table), None)


def census_tables(scope_type: str) -> list[str]:
    """The substrates the census covers for a scope (exposed for tests/docs): the
    ClickHouse tables, then the Postgres authority's (`pg:`)."""
    return [*(s.table for s in _CENSUS if s.counted_in(scope_type)), *_pg_census(scope_type)]


# Census tables a namespace lookup leaves out: each row sits beside rows the lookup reads
# already. The link queue and the LLM cache are a week-long queue and cache, not ordered
# by org; a code link goes with its loom.memory row, and so does an event ref; an upload
# records who uploaded which original, and a usage event a request's use of a memory,
# with no content; a document's anchors go with its loom.documents row (and are ordered
# by code namespace), and so do its mark events (ordered by repository).
_BESIDE_OTHER_ROWS = frozenset(
    {
        "loom.memory_code_link_queue",
        "loom.llm_response_cache",
        "loom.memory_code_links",
        "loom.memory_event_refs",
        "loom.blob_uploads",
        "loom.memory_usage_events",
        "loom.document_anchors",
        "loom.document_mark_events",
    }
)


def namespace_tables() -> list[str]:
    """The census tables that hold a namespace's rows under its `namespace` column:
    the namespace scope's substrates less those with a predicate of their own (counted
    org-wide, or by the namespace asked in and the memory namespace quoted) and those
    whose rows sit beside rows of the others (`_BESIDE_OTHER_ROWS`)."""
    return [s.table for s in _CENSUS if s.ns_pred is None and s.table not in _BESIDE_OTHER_ROWS]


def step_owners(scope_type: str) -> dict[str, tuple[str, ...]]:
    """Saga step → the census tables it owns in `scope_type` (namespace|user_id|session)."""
    out: dict[str, list[str]] = {}
    for s in _CENSUS:
        if not s.counted_in(scope_type):
            continue
        step = s.owner(scope_type)
        if step is not None:
            out.setdefault(step, []).append(s.table)
    for table, step in _pg_census(scope_type).items():
        out.setdefault(step, []).append(table)
    return {k: tuple(v) for k, v in out.items()}


def parse_residue(residue: Mapping[str, Any] | str | None) -> dict[str, int]:
    """The ledger's per-table residue (JSON or dict) as counts; {} when unreadable."""
    if not residue:
        return {}
    if isinstance(residue, str):
        raw = residue
        try:
            residue = json.loads(raw) if raw.strip() else {}
        except ValueError:
            log.warning("erasure: unreadable residue %r; nothing re-opened", raw[:120])
            return {}
    if not isinstance(residue, Mapping):
        return {}
    return {str(t): int(n or 0) for t, n in residue.items()}


def steps_to_reopen(residue: Mapping[str, Any] | str | None, scope_type: str) -> set[str]:
    """The steps a resumed saga must run again: the owners of every table the
    last census found rows in. A checkpoint says a step ran;
    the census says what it left. When they disagree the census wins — the
    steps are count-first and idempotent, so re-running one over a clean
    table costs a single count(). `residue` is the ledger's per-table map
    (`parse_residue`); `OBJECT_RESIDUE` re-opens `documents.tombstone`, and other
    keys the registry does not know are ignored."""
    hot = {t for t, n in parse_residue(residue).items() if n > 0}
    if not hot:
        return set()
    reopen = {_OBJECT_OWNER} if OBJECT_RESIDUE in hot else set()
    # A pre-copy's rows, counted only while it exists (`authority_copy.residue`).
    if hot & set(authority_copy.residue_tables()):
        reopen.add("authority_copy.forget")
    hot |= {"loom." + t for t in hot if not t.startswith(("loom.", "pg:", "copy:"))}
    return reopen | {
        step for step, tables in step_owners(scope_type).items() if any(t in hot for t in tables)
    }


async def residue_census(
    org: str,
    scope_type: str,
    scope_value: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
    spellings: Sequence[str] | None = None,
) -> dict[str, int]:
    """Rows still in scope, per substrate: ClickHouse's tables (`table_residue`),
    the Postgres authority's and, while a `loom authority migrate` pre-copy exists, its
    rows (`authority_copy.residue`). A user scope's `spellings` are the user's spellings,
    the user id among them, lower-cased: what a step keyed by spelling deletes under.
    Bucket objects are not counted here: see `object_residue`, which a namespace scope's
    verify and `evidence_census` add. A session's raw turns are only in ClickHouse."""
    out = await table_residue(org, scope_type, scope_value, ch=ch, spellings=spellings)
    if scope_type != "session":
        held = await _pg_held(org, scope_type, scope_value, spellings or (), ch=ch)
        out.update(
            await pg_residue(
                org, scope_type, scope_value, spellings=spellings or (), held_documents=held
            )
        )
        out.update(await authority_copy.residue(org, scope_type, scope_value, ch=ch))
    return out


async def _pg_held(
    org: str,
    scope_type: str,
    scope_value: str | Sequence[str],
    spellings: Sequence[str],
    *,
    ch: _CHClient | None,
) -> list[tuple[str, str]]:
    """The documents a legal hold keeps whose Postgres rows are not residue."""
    if not pg.enabled() or scope_type == "session":
        return []
    _, pairs = await steps_held.held_addresses(
        org, scope_type, scope_value, spellings=spellings, ch=ch
    )
    return pairs


async def table_residue(
    org: str,
    scope_type: str,
    scope_value: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
    spellings: Sequence[str] | None = None,
) -> dict[str, int]:
    """Rows still in scope per ClickHouse table, one count() per table: every row, a
    tombstoned one too, since an erasure deletes them all."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org}
    ns_list = isinstance(scope_value, (list, tuple))
    if scope_type == "namespace":
        params["ns"] = [str(x) for x in scope_value] if ns_list else scope_value
    elif scope_type == "session":
        session = parse_session_scope(str(scope_value))
        params["ns"], params["sid"] = session.namespace, session.session_id
    else:
        if spellings is None:
            # A census without them would count misses under the subject's own spelling
            # only, and pass while those filed under another remain.
            raise TypeError("a user-scope census needs the user's spellings (census_spellings)")
        params["uid"] = scope_value
        # The spellings a step keyed by spelling deletes under (`search_misses`), lower-cased,
        # and the principals the user's usage labels carry (`LABEL_ACTOR`).
        params["spellings"] = list(spellings)
        params["label_actors"] = label_actors(spellings)
        # Where the count of the user's read receipts and code calls stops
        # (`RECEIPT_READER_UP_TO`, `CODE_CALLER_UP_TO`, `HOOK_CALLER_UP_TO`).
        params["recorded_at"] = recorded_at()
    # The rows a legal hold keeps are not residue: the document steps skipped them.
    await steps_held.bind_held(params, org, scope_type, scope_value, ch=ch)
    out: dict[str, int] = {}
    for sub in _CENSUS:
        pred = sub.predicate(scope_type)
        if pred is None:
            continue
        if ns_list:  # the rewrite the steps' count_then_mutate applies
            pred = ns_list_predicate(pred)
        with (
            _count_deadline(scope_type),
            sequential_reads() if sub.sequential else contextlib.nullcontext(),
        ):
            row = await ch.query_one(
                f"SELECT count() AS n FROM {sub.table} WHERE org = {{org:String}} AND {pred}"
                + (f" AND NOT ({sub.not_residue})" if sub.not_residue else "")
                + steps_held.held_exclusion(sub.table, scope_type, params.get("held_ns")),
                params=params,
            )
        out[sub.table] = int((row or {}).get("n") or 0)
    out.update(await copy_residue(org, scope_type, scope_value, ch=ch))
    return out


async def document_residue(
    org: str,
    scope_type: str,
    scope: str | Sequence[str],
    keys: steps_held.ReleaseKeys,
    *,
    skip: Sequence[str] = (),
    spellings: Sequence[str] = (),
    ch: _CHClient | None = None,
) -> dict[str, int]:
    """Rows of a release runner's documents still stored, per address, under its include
    filter and the scope's census predicate: one grouped count per document table but
    `skip`. A chunk-term row counts against the document its version belongs to (a
    posting row stores no address), a catalog or upload row of an original against every
    document `keys.originals` maps it to."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org}
    if scope_type == "namespace":
        params["ns"] = scope if isinstance(scope, str) else list(scope)
    else:
        params["uid"] = scope
        params["spellings"] = list(spellings)
        params["label_actors"] = label_actors(spellings)
        params["recorded_at"] = recorded_at()
    out: dict[str, int] = dict.fromkeys((uri for _, uri in keys.filter.docs), 0)
    seen: set[str] = set()
    with doc_filter_scope(keys.filter), sequential_reads():
        for sub in _CENSUS:
            kind = DOC_FILTER_KINDS.get(sub.table)
            pred = sub.predicate(scope_type)
            if kind is None or pred is None or sub.table in skip or sub.table in seen:
                continue
            seen.add(sub.table)
            if not isinstance(params.get("ns", ""), str):
                pred = ns_list_predicate(pred)
            if kind == "version":
                rows = await _versions_left(org, keys, ch=ch)
                for version_id, n in rows.items():
                    uri = keys.versions.get(version_id)
                    if uri is not None:
                        out[uri] = out.get(uri, 0) + n
                continue
            if kind == "pending":
                continue
            held, held_params = doc_filter_sql(sub.table)
            group = "source_uri" if kind == "doc" else "namespace, toString(sha256) AS sha"
            rows_ = await ch.query_all(
                f"SELECT {group}, count() AS n FROM {sub.table} "
                f"WHERE org = {{org:String}} AND {pred}{held} "
                f"GROUP BY {'source_uri' if kind == 'doc' else 'namespace, sha'}",
                params={**params, **held_params},
            )
            for r in rows_:
                n = int(r["n"])
                if kind == "doc":
                    uri = str(r["source_uri"])
                    if uri in out:
                        out[uri] += n
                    continue
                for uri in keys.originals.get((str(r["namespace"]), str(r["sha"])), ()):
                    out[uri] = out.get(uri, 0) + n
    return out


async def _versions_left(
    org: str, keys: steps_held.ReleaseKeys, *, ch: _CHClient
) -> dict[int, int]:
    """Rows of loom.chunk_terms per version of `keys.versions`, chunk and posting rows
    alike: the chunk-term step deletes both by version id."""
    if not keys.versions:
        return {}
    namespaces = sorted({ns for ns, _ in keys.filter.docs})
    rows = await query_all_sliced(
        ch,
        "SELECT version_id, count() AS n FROM loom.chunk_terms WHERE org = {org:String} "
        "AND namespace IN {nss:Array(String)} AND version_id IN {v:Array(UInt64)} "
        "GROUP BY version_id",
        {"org": org, "nss": namespaces, "v": sorted(keys.versions)},
        "v",
    )
    return {int(r["version_id"]): int(r["n"]) for r in rows}


def _count_deadline(scope_type: str) -> contextlib.AbstractContextManager[None]:
    """The deadline one table's count runs under. Few sort keys order a user's rows, so a
    user-scope count can read every row the org has in a table, and `loom.read_receipts`
    has one for each item a read served: it takes the DDL class's deadline, as a step's
    delete does, where the read deadline would fail the census of a large org. With
    `ch_timeout_ddl_s` 0 the scope sets nothing and the read deadline stands. A
    namespace's or a session's count keeps the read deadline: it reads the granules of
    its key range."""
    if scope_type in ("namespace", "session"):
        return contextlib.nullcontext()
    return statement_timeout(class_timeout_s("ddl"))


async def evidence_census(
    org: str,
    scope_type: str,
    scope_value: str | Sequence[str],
    *,
    ch: _CHClient | None = None,
    spellings: Sequence[str] | None = None,
) -> tuple[dict[str, int], dict[str, Exception]]:
    """`residue_census` for evidence, not a verdict: ClickHouse's tables, then Postgres
    and the bucket each on its own, so a store that cannot be read (often why a step
    failed) costs only its own counts. Returns the counts and each such store's error."""
    out = await table_residue(org, scope_type, scope_value, ch=ch, spellings=spellings)
    errors: dict[str, Exception] = {}
    if scope_type == "session":  # a session's raw turns are only in ClickHouse
        return out, errors
    try:
        held = await _pg_held(org, scope_type, scope_value, spellings or (), ch=ch)
        out.update(
            await pg_residue(
                org, scope_type, scope_value, spellings=spellings or (), held_documents=held
            )
        )
        out.update(await authority_copy.residue(org, scope_type, scope_value, ch=ch))
    except pg.AuthorityMismatch:
        raise  # another deployment's database: a refusal, not a store that failed
    except Exception as e:  # noqa: BLE001 — the counts above stand; the caller reports the error
        errors["postgres"] = e
    if scope_type == "namespace":
        try:
            out[OBJECT_RESIDUE] = await object_residue(org, scope_value)
        except Exception as e:  # noqa: BLE001 — as above
            errors["bucket"] = e
    return out, errors


async def object_residue(org: str, scope_value: str | Sequence[str]) -> int:
    """Objects left under the erased namespaces' prefixes: after the step, any
    is residue. Each prefix counts up to one listing page of the scope's own keys
    (`_owned_on_first_page`), so a census that runs before the step reports "at
    least" that many rather than listing the whole namespace. With no bucket
    configured there are none to count (a row naming one fails the step itself)."""
    bucket = settings.document_s3_bucket
    if not bucket:
        return 0
    held = await steps_held.held_scope(org, "namespace", scope_value)
    left = 0
    for n in namespaces_of(scope_value):
        left += await _owned_on_first_page(bucket, org, n, kept=held.keeps_object)
    return left


async def _owned_on_first_page(
    bucket: str, org: str, namespace: str, *, kept: Callable[[str, str], bool] | None = None
) -> int:
    """The scope's own keys on the first listing page under its prefix that holds
    any: after a prefix change another scope's keys can fill the pages before them. An
    original a legal hold keeps (`kept(namespace, sha)`) is not counted."""
    after = ""
    while True:
        page = await object_store.list_page(
            bucket, object_store.namespace_prefix(org, namespace), start_after=after
        )
        owned = sum(
            1
            for o in page.objects
            if object_store.in_namespaces(o.key, org, {namespace})
            and not (kept is not None and _kept_key(o.key, kept))
        )
        if owned or not page.more or not page.objects:
            return owned
        after = page.objects[-1].key


def _kept_key(key: str, kept: Callable[[str, str], bool]) -> bool:
    scope = object_store.scope_of(key)
    return scope is not None and kept(scope[1], scope[2])


async def connected_restore_residue(*, ch: _CHClient | None = None) -> int:
    """Offline restore purges all account and native connected-source history in this
    deployment."""
    from server.core.ch import set_query_tag

    set_query_tag("erasure.connected_accounts.restore")
    client = ch or _default_client()
    total = 0
    with sequential_reads():
        for table, predicate in (
            ("loom.connected_accounts", "1"),
            ("loom.knowledge_sources", f"credential_mode = 'connected' AND NOT {WORKER_HISTORY}"),
        ):
            row = await client.query_one(f"SELECT count() AS n FROM {table} WHERE {predicate}")
            if row is None or "n" not in row:
                raise RuntimeError("connected_restore_census_unavailable")
            total += int(row["n"])
    return total
