"""Every reader of the document store applies the withhold bound or is exempt for a
stated reason.

The copies of an assigned source whose connection nobody verified within the bound are
served by no read (`server.knowledge.app.copy_freshness`). This file reads syntax trees,
with no import of a handler, and fails when a function under `server/` reads documents
or chunks through a store module without the bound and without a reason here, and when
a module names one of the two tables in a statement of its own without being listed.

Four tables:

- `READS` and `NOT_READS` classify every public function of the store modules in
  `STORES`.
- `APPLIES` names the functions that read and apply the bound: each calls
  `copy_freshness.hidden`, `copy_freshness.served`, `copy_freshness.withheld` or
  another function listed there.
- `EXEMPT` names the functions that read without the bound, each with one reason of
  `REASONS`.
- `TABLE_MODULES` names every module whose text names `loom.documents` or
  `loom.chunks`.

Names are dotted paths under `server/`: `knowledge.app.query._live_versions`,
`knowledge.app.inspect._Inspect.listed`. A function nested in another counts as the
outer one, and code outside every function as its module.
"""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SERVER = ROOT / "server"

# The store modules whose callers are walked.
STORES = (
    "server/knowledge/store/documents.py",
    "server/knowledge/store/pg_documents.py",
    "server/knowledge/store/chunks.py",
    "server/knowledge/store/inspect.py",
    "server/knowledge/store/tune.py",
)

# The only reasons a read may see a withheld copy.
REASONS = {
    "worker": "the worker subject's own page of stored copies and its turn: a worker that "
    "verifies again must find its copies, or it would upload and embed them again",
    "erasure": "erasure removes a withheld copy as any other",
    "retirement and sync": "a pass that retires, mirrors or syncs copies",
    "writer": "a write reads the stored head to keep storage consistent",
    "offline": "an operator's command with no caller",
    "count": "it answers a number or a flag over stored rows and names no document",
    "mirror": "it reads a mirror namespace, which holds no assigned source",
    "inner": "it is reached only through listed functions that applied the bound",
    "hold": "a legal hold's coverage, its refusals and its admin's list of what it "
    "preserves: a hold preserves a withheld copy as any other",
}

# The functions of a store module that return documents, chunks, their addresses,
# their heads or a figure over them.
READS: dict[str, frozenset[str]] = {
    "knowledge.store.documents": frozenset(
        {
            "committed_lists",
            "copies_owed",
            "copies_owed_at",
            "copies_under",
            "current_document_counts",
            "current_document_tally",
            "directory_entries",
            "document_heads",
            "get_many_by_uris",
            "get_one",
            "head_facts",
            "holds_protected",
            "known_uris",
            "list_deleted",
            "list_rows_at",
            "list_with_chunk_counts",
            "live_versions",
            "ordinary_live_source_uris",
            "owner_rows_at",
            "page_documents",
            "protected_in",
            "protections",
            "publication_may_land",
            "publications_owed",
            "reconcile_page",
            "reconcile_rows",
            "retag_candidates",
            "revision_by_ingestion",
            "revision_heads",
            "section_slice",
            "shared_document_exists",
            "written_since",
        }
    ),
    "knowledge.store.pg_documents": frozenset(
        {
            "backlog",
            "committed_revision",
            "erasure_evidence_age",
            "head_hashes",
            "head_lists",
            "head_page",
            "head_revisions",
            "heads",
            "held_sources",
            "owed_ending",
            "owed_heads",
            "owed_heads_at",
            "owed_originals",
            "parked_count",
            "publication_may_land",
            "serving",
            "settled_age",
            "unpublished",
        }
    ),
    "knowledge.store.chunks": frozenset(
        {
            "count_active_by_uri",
            "count_active_for_doc",
            "count_matching_chunk_hashes",
            "count_revision",
            "count_version",
            "embedding_models",
            "find_chunk_duplicate_clusters",
            "find_doc_by_content_sha256",
            "find_doc_duplicate_clusters",
            "first_written_s",
            "list_for_doc",
            "live_versions_by_uri",
            "revision_chunks",
            "vectors_by_input",
        }
    ),
    "knowledge.store.inspect": frozenset(
        {
            "chunk_health",
            "chunk_models",
            "document_chunks",
            "document_groups",
            "document_retired_versions",
            "extraction_by_format",
            "extraction_health",
            "format_unavailable_sources",
            "head_notes",
            "hidden_text_by_reason",
            "hidden_text_health",
            "ingestion_health",
            "longer_document_uris",
            "newest_documents",
            "one_document",
            "retired_versions",
            "source_jobs",
            "sources_without_document",
        }
    ),
    "knowledge.store.tune": frozenset(
        {
            "document_writers",
            "sample_documents",
        }
    ),
}

# The rest: a write, a claim, a row builder, a pure helper, a read of no document row.
NOT_READS: dict[str, frozenset[str]] = {
    "knowledge.store.documents": frozenset(
        {
            "addresses_term",  # a term over the key columns, no statement
            "agent_opens",  # the `knowledge.get` calls of the event log, at any address
            "document_orgs",  # the orgs that hold a document row, no address
            "build_document_row",
            "carry_sticky",
            "check_storable",
            "documents_term",  # a term over the key columns, no statement
            "drop_committed",
            "excluded_sql",
            "hidden_sql",  # a term over the hidden-text columns, no statement
            "insert_many",
            "insert_one",
            "list_filters_sql",
            "new_source",
            "not_replaced_sql",
            "path_after_sql",
            "prefixes_sql",
            "property_equals_sql",
            "protected_term",  # a term over the protection columns, no statement
            "publish",
            "row_of",
            "serves_original",
            "version_of",
            "version_past",
        }
    ),
    "knowledge.store.pg_documents": frozenset(
        {
            "claim_due",
            "commit",
            "complete",
            "complete_own",
            "decode_row",
            "drop_unbacked",
            "drop_version",
            "encode_row",
            "failed",
            "hold_for_republish",
            "hold_heads",
            "refuse_unstorable_keys",
            "release",
            "release_held",
            "sweep_erasure_evidence",
            "sweep_settled",
        }
    ),
    "knowledge.store.chunks": frozenset(
        {
            "build_chunk_rows",
            "copy_revision",
            "delete_versions",
            "insert_chunks",
            "mark_doc_superseded",
            "mark_docs_superseded",
            "retire_versions",
        }
    ),
    "knowledge.store.inspect": frozenset(
        {
            "format_sql",
        }
    ),
    "knowledge.store.tune": frozenset({}),
}

# Readers that apply the bound, and the helpers they apply it through.
APPLIES = frozenset(
    {
        "knowledge.app.citations._compared",
        "knowledge.app.citations._identified",
        "knowledge.app.covering._read_page",
        "knowledge.app.covering._rows",
        "knowledge.app.covering.covering_rows",
        "knowledge.app.covering.hook_documents",
        "knowledge.app.datasets.handle_knowledge_dataset_approve",
        "knowledge.app.datasets.handle_knowledge_dataset_get",
        "knowledge.app.dedup.handle_knowledge_dedup_list",
        "knowledge.app.deleted_documents.list_deleted",
        "knowledge.app.document_reads._ordinary_get_row",
        "knowledge.app.document_reads.document_heads",
        "knowledge.app.document_reads.handle_knowledge_outline",
        "knowledge.app.document_reads.known_documents",
        "knowledge.app.document_reads.ordinary_source_uris",
        "knowledge.app.document_reads.run_checked_list",
        "knowledge.app.document_reads.served_chunks",
        "knowledge.app.document_state.head_states",
        "knowledge.app.download_routes._download",
        "knowledge.app.drafts._replaced",
        "knowledge.app.grep.run_grep",
        "knowledge.app.hit_documents._withheld",
        "knowledge.app.hit_documents.fill",
        "knowledge.app.hit_documents.page_rows",
        "knowledge.app.hit_documents.source_states",
        "knowledge.app.inspect._Inspect.document_living",
        "knowledge.app.inspect._Inspect.extraction",
        "knowledge.app.inspect._Inspect.findings",
        "knowledge.app.inspect._Inspect.hides",
        "knowledge.app.inspect._Inspect.ingestions",
        "knowledge.app.inspect._Inspect.listed",
        "knowledge.app.inspect._Inspect.named",
        "knowledge.app.inspect._Inspect.one",
        "knowledge.app.inspect._Inspect.withheld",
        "knowledge.app.link_targets._not_withheld",
        "knowledge.app.link_targets._usable_targets",
        "knowledge.app.link_targets.newly_replaced",
        "knowledge.app.link_targets.readable",
        "knowledge.app.links_read._dependants",
        "knowledge.app.links_read.named_sources",
        "knowledge.app.links_read.serve",
        "knowledge.app.list_directory.list_directory",
        "knowledge.app.past_time._get_at",
        "knowledge.app.past_time._get_revision",
        "knowledge.app.past_time._kept",
        "knowledge.app.past_time.passages_as_served",
        "knowledge.app.query._live_versions",
        "knowledge.app.report_counts._held",
        "knowledge.app.report_refs.revisions_now",
        "knowledge.app.search._where",
        "knowledge.app.source_corpus.load",
        "knowledge.app.tune._chunking",
        "knowledge.app.tune._routes",
        "knowledge.app.vector_index_read.plan",
        "knowledge.app.worklist.open_reports",
    }
)

# Readers that do not: name -> reason, and for `inner` the listed functions every chain
# of calls that reaches it ends at (`chain_ends`).
EXEMPT: dict[str, str | tuple[str, ...]] = {
    # the revisions of documents `listed` and `one` served, which applied the bound
    "knowledge.app.inspect._Inspect.revisions": (
        "inner",
        "knowledge.app.inspect._Inspect.listed",
        "knowledge.app.inspect._Inspect.one",
    ),
    "cli.instance_export.refuse_unpublished_documents": "offline",
    "cli.instance_import._held_uri": "offline",
    "cli.ops.rechunk_namespace": "offline",
    "health._backlog": "count",
    "health._postgres_block": "count",
    "knowledge.app.address_copies.held": "retirement and sync",
    "knowledge.app.address_copies.owed": "retirement and sync",
    "knowledge.app.address_copies.page": "retirement and sync",
    # the pending sweep reads a stored document's text for the names a section cites
    "knowledge.app.anchor_pass._cited_names": "writer",
    # the anchor reconcile re-parses stored documents to keep their derived rows current
    "knowledge.app.anchor_reconcile._focused": "writer",
    "knowledge.app.anchor_reconcile._org": "writer",
    "knowledge.app.anchor_reconcile._probe_if_due": "writer",
    "knowledge.app.anchor_reconcile._scope_page": "writer",
    "knowledge.app.anchor_reconcile._wave": "writer",
    # the heads of a covering page only drop the rows `page_rows` read
    "knowledge.app.covering._deleted_at_head": ("inner", "knowledge.app.covering._read_page"),
    # the hook slices one section of a row its `covering_rows` built from a page `page_rows` read
    "knowledge.app.covering._section_text": ("inner", "knowledge.app.covering.hook_documents"),
    "knowledge.app.datasets._switch": "writer",
    # a docs check plans a mirror's writes over the heads they would replace, in the
    # repository's code namespace, and answers only the texts sent
    "knowledge.app.document_checks._parsed": "mirror",
    "knowledge.app.document_rules.judge_scope_change": "writer",
    # a write's review of the documents its `replaces` names, which `link_targets` served
    "knowledge.app.document_rules._protections": "writer",
    # a draft's decision reads its own document's head under the document's claim, and
    # the drafts listed read the revision of each one's document
    "knowledge.app.drafts._claimed_reads": "writer",
    "knowledge.app.drafts._lives": "count",
    "knowledge.app.drafts._publish": "writer",
    "knowledge.app.document_rules.rules_note": "count",
    "knowledge.app.document_gate.admit": "writer",
    "knowledge.app.document_reads._ordinary_rows": (
        "inner",
        "knowledge.app.document_reads.run_checked_list",
    ),
    "knowledge.app.document_reads.document_counts": "count",
    "knowledge.app.document_reads.document_tally": "count",
    "knowledge.app.document_reads.has_shared_document": "count",
    # the lineage of a mined decision records its document's head as stored
    "knowledge.app.document_state.head_facts": "writer",
    "knowledge.app.grep.served": ("inner", "knowledge.app.grep.run_grep"),
    "knowledge.app.hold_release._retire": "retirement and sync",
    "knowledge.app.ingest._recheck": "writer",
    "knowledge.app.ingest.handle_knowledge_ingest": "writer",
    "knowledge.app.ingest_run._finish_published": "writer",
    # the head a published transcript's turn map is written at, its own revision
    "knowledge.app.ingest_run._map_published": "writer",
    "knowledge.app.ingest_run._overtaken": "writer",
    "knowledge.app.ingest_run._own_publish": "writer",
    "knowledge.app.ingest_run._publish": "writer",
    "knowledge.app.ingest_run._rechecked": "writer",
    "knowledge.app.ingest_run._rechunk_or_reflag": "writer",
    "knowledge.app.ingest_run._refuse_early": "writer",
    "knowledge.app.ingest_run._vectors": "writer",
    "knowledge.app.inspect._Inspect.chunks": "count",
    "knowledge.app.inspect._Inspect.decisions": "count",
    "knowledge.app.inspect._Inspect.documents": "count",
    "knowledge.app.inspect._Inspect.history": ("inner", "knowledge.app.inspect._Inspect.one"),
    "knowledge.app.inspect._Inspect.hidden_text": "count",
    "knowledge.app.inspect._Inspect.served": ("inner", "knowledge.app.inspect._Inspect.listed"),
    "knowledge.app.inspect._Inspect.unpublished": "count",
    "knowledge.app.inspect_living.document_living": (
        "inner",
        "knowledge.app.inspect._Inspect.document_living",
    ),
    # the heads a write or the links leg observes a page's sources against, and the live
    # documents an erasure's focus names
    "knowledge.app.link_targets.document_heads": "writer",
    "knowledge.app.links_read.titles": (
        "inner",
        "knowledge.app.drafts._replaced",
        "knowledge.app.links_read._dependants",
        "knowledge.app.links_read.named_sources",
        "knowledge.app.links_read.serve",
    ),
    "knowledge.app.move._arrived_s": "writer",
    "knowledge.app.move._claimed": "writer",
    "knowledge.app.move._copy": "writer",
    "knowledge.app.move._head_is": "writer",
    "knowledge.app.move._move": "writer",
    "knowledge.app.move._rows_there": "writer",
    "knowledge.app.move._serves": "writer",
    "knowledge.app.move.handle_knowledge_move": "writer",
    "knowledge.app.pg_serving.stale": "retirement and sync",
    "knowledge.app.restore._claimed": "writer",
    "knowledge.app.restore._restore": "writer",
    "knowledge.app.restore._undo": "writer",
    "knowledge.app.restore._write_back": "writer",
    "knowledge.app.restore_reconcile.held_sources": "offline",
    "knowledge.app.restore_reconcile.hold_documents_behind": "offline",
    "knowledge.app.source_claims.heads_under_claim": "writer",
    "knowledge.app.source_retag._retag_one": "retirement and sync",
    "knowledge.app.source_retag.retag_repository": "retirement and sync",
    "knowledge.app.source_retirements._owed": "retirement and sync",
    "knowledge.app.source_retirements.copies_at": "retirement and sync",
    "knowledge.app.source_retirements._settled": "retirement and sync",
    "knowledge.app.source_sync._free": "retirement and sync",
    "knowledge.app.source_sync_connected.turn": "retirement and sync",
    "knowledge.app.source_sync_crawl._publish": "retirement and sync",
    "knowledge.app.source_sync_linear._refresh_permissions": "retirement and sync",
    "knowledge.app.source_sync_mirror._in_mirror": "retirement and sync",
    "knowledge.app.source_sync_mirror._refresh_lists": "retirement and sync",
    "knowledge.app.source_sync_mirror._write_lists": "retirement and sync",
    "knowledge.app.source_sync_worker._vouch": "retirement and sync",
    "knowledge.app.source_worker_turns._keeps_chunks": "worker",
    "knowledge.app.tune.document_drafts": "count",
    "knowledge.app.writes._bulk_delete": "writer",
    "knowledge.app.writes._delete": "writer",
    "knowledge.app.writes._duplicate_of": "writer",
    "knowledge.app.writes._rebuild": "writer",
    "knowledge.app.writes._retire_late_chunks": "writer",
    "knowledge.app.writes._retire_leftovers": "writer",
    "knowledge.app.writes._retire_orphans": "writer",
    "knowledge.app.writes._retire_overtaken": "writer",
    "knowledge.app.writes._settled_after_head_moved": "writer",
    "knowledge.app.writes._shown_plan": "writer",
    "knowledge.app.writes._unchanged": "writer",
    "knowledge.app.writes.handle_knowledge_bulk_add": "writer",
    "knowledge.app.writes.handle_knowledge_update_metadata": "writer",
    "knowledge.app.writes.handle_knowledge_upsert": "writer",
    "knowledge.app.writes.prepare_text": "writer",
    "knowledge.workers.pg_delivery._read_backlog": "count",
    "knowledge.workers.pg_retention_sweep.sweeps": "count",
}

# Modules that name `loom.documents` or `loom.chunks`: `store` (walked above),
# `listed` (functions of it are in APPLIES or EXEMPT), `text` (it names the table in
# prose, a setting or DDL and holds no statement that reads its rows), or, separated
# by commas, one part for each kind of statement it holds: `through: <function>` (the
# statements take their WHERE from that APPLIES function, or their keys from a
# statement that did) and reasons of REASONS.
TABLE_MODULES: dict[str, str] = {
    "server/cli/instance_export.py": "offline",
    "server/cli/instance_import.py": "offline",
    "server/core/hashing.py": "text",
    "server/core/retention_stamps.py": "text",
    "server/core/vectors/codes_state.py": "text",
    "server/core/vectors/placeholders.py": "text",
    "server/erasure/app/saga_steps.py": "erasure",
    # A table TTL is refused while a hold is active where the namespace's retention
    # reaches the document tables; the text names them for that check.
    "server/identity/app/namespace.py": "text",
    "server/erasure/store/census.py": "erasure",
    "server/erasure/store/exports.py": "erasure",
    "server/erasure/store/health.py": "erasure",
    "server/erasure/store/mutations.py": "erasure",
    "server/erasure/store/predicates.py": "erasure",
    "server/erasure/store/org_deletions.py": "erasure",
    "server/erasure/store/stamped.py": "erasure",
    "server/erasure/store/steps_index_vectors.py": "erasure",
    "server/erasure/store/steps_living_documents.py": "erasure",
    "server/erasure/store/steps_memory.py": "erasure",
    "server/erasure/store/steps_pg.py": "erasure",
    "server/insights/store/mentor.py": "count",
    "server/insights/store/provider_index.py": "text",
    "server/knowledge/api/models_knowledge.py": "text",
    "server/knowledge/api/models_sources.py": "text",
    "server/knowledge/app/bm25.py": "count",
    "server/knowledge/app/chunk_writes.py": "writer",
    "server/knowledge/app/download_routes.py": "listed",
    "server/knowledge/app/drafts.py": "listed",
    "server/knowledge/app/hit_documents.py": "listed",
    "server/knowledge/app/ingest_run.py": "listed",
    "server/knowledge/app/legal_holds.py": "text",
    "server/knowledge/app/lexical_leg.py": "text",
    "server/knowledge/app/past_time.py": "listed",
    "server/knowledge/app/pg_delivery.py": "writer",
    "server/knowledge/app/restore_reconcile.py": "listed",
    "server/knowledge/app/source_claims.py": "listed",
    "server/knowledge/app/search.py": "listed",
    "server/knowledge/app/vector_index_read.py": "listed",
    "server/knowledge/app/writes.py": "listed",
    "server/knowledge/domain/access_list.py": "text",
    "server/knowledge/domain/assigned_source.py": "text",
    "server/knowledge/domain/chunk_metadata.py": "text",
    "server/knowledge/domain/chunk_terms.py": "text",
    "server/knowledge/domain/legal_holds.py": "hold",
    "server/knowledge/domain/list_order.py": "text",
    "server/knowledge/domain/live_chunks.py": "text",
    # Pure: `serves_document` says whether a head serves a `loom.documents` row of a
    # given revision, and its text names the table for that row.
    "server/knowledge/domain/serving.py": "text",
    "server/knowledge/domain/vector_index.py": "text",
    "server/knowledge/store/blobs.py": "writer",
    # The lexical leg's key set and its tie group are read under a search's scope.
    "server/knowledge/store/chunk_terms.py": "retirement and sync, count, "
    "through: knowledge.app.search._where",
    "server/knowledge/store/chunks.py": "store",
    # A page's keys and sizes are read under its withhold term, and its text for the
    # keys the sizes' statement returned.
    "server/knowledge/store/document_grep.py": "through: knowledge.app.grep.run_grep",
    # A draft's state reads the live revision of the draft's own document.
    "server/knowledge/store/document_drafts.py": "writer",
    # The document check's statements, the near-duplicate rule's too: a report names no
    # address the inspection hides, and its counts count every live document.
    "server/knowledge/store/document_links.py": "through: knowledge.app.inspect._Inspect.hides",
    "server/knowledge/store/document_parses.py": "count, "
    "through: knowledge.app.inspect._Inspect.hides",
    "server/knowledge/store/documents.py": "store",
    "server/knowledge/store/inspect.py": "store",
    "server/knowledge/store/near_duplicates.py": "count, "
    "through: knowledge.app.inspect._Inspect.hides",
    "server/knowledge/store/legal_holds.py": "hold",
    "server/knowledge/store/lexical.py": "through: knowledge.app.search._where",
    # A document's passages and its ingestions are read for the addresses these gave,
    # and the ingestions under another embedding model under a search's scope;
    # `retained_from` is a figure over the namespace and `holds_imported` a flag over it.
    "server/knowledge/store/past_time.py": "through: knowledge.app.past_time._get_at, "
    "through: knowledge.app.past_time._get_revision, through: knowledge.app.past_time._kept, "
    "through: knowledge.app.past_time.passages_as_served, "
    "through: knowledge.app.search._where, "
    "through: knowledge.app.inspect._Inspect.listed, through: knowledge.app.inspect._Inspect.one, "
    "count",
    "server/knowledge/store/pg_documents.py": "store",
    "server/knowledge/store/restore.py": "writer",
    "server/knowledge/store/retired_purge.py": "retirement and sync",
    "server/knowledge/store/source_access.py": "mirror",
    "server/knowledge/store/source_candidates.py": "through: knowledge.app.search._where, mirror",
    "server/knowledge/store/source_documents.py": "mirror",
    "server/knowledge/store/sources.py": "worker, retirement and sync, count",
    "server/knowledge/store/tune.py": "store",
    "server/knowledge/store/vector_index.py": "writer",
    "server/knowledge/workers/blob_gc.py": "text",
    "server/knowledge/workers/chunk_terms.py": "text",
    "server/knowledge/workers/retired_purge.py": "text",
    "server/memory/store/curator.py": "count",
    # The decision cascade reads whether each edge's document is stored live, a withheld
    # copy included: a copy withheld is not removed, so the decisions mined from it stay.
    # The fingerprints and the orphan check are figures over the namespace.
    "server/memory/store/decision_sources.py": "retirement and sync, count",
    "server/memory/store/learnings.py": "count",
    "server/memory/store/term_freq.py": "count",
    "server/observability/integrity_census.py": "count",
    "server/observability/state_inputs.py": "text",
    "server/settings/catalog.py": "text",
    "server/storage/retention_overrides.py": "text",
    "server/storage/retention_state.py": "text",
}

_TABLE = re.compile(r"\bloom\.(documents|chunks)\b")
_BOUND = frozenset(
    {
        "server.knowledge.app.copy_freshness.hidden",
        "server.knowledge.app.copy_freshness.served",
        "server.knowledge.app.copy_freshness.withheld",
    }
)
_DEFS = (ast.FunctionDef, ast.AsyncFunctionDef)


def _store_name(path: str) -> str:
    return path.removeprefix("server/").removesuffix(".py").replace("/", ".")


def _dotted(path: Path) -> str:
    """`server/knowledge/app/query.py` as `server.knowledge.app.query`."""
    parts = path.relative_to(ROOT).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


@cache
def public_functions() -> dict[str, frozenset[str]]:
    """The public functions each store module defines at its top level."""
    out = {}
    for path in STORES:
        tree = ast.parse((ROOT / path).read_text())
        out[_store_name(path)] = frozenset(
            node.name
            for node in tree.body
            if isinstance(node, _DEFS) and not node.name.startswith("_")
        )
    return out


@dataclass
class Found:
    """What one function references: reads of the store, the bound, and other functions;
    and the module it is in, as a dotted name under `server`."""

    reads: set[str] = field(default_factory=set)
    bound: bool = False
    calls: set[str] = field(default_factory=set)
    module: str = ""


def walk_module(module: str, source: str, reads: dict[str, frozenset[str]]) -> dict[str, Found]:
    """Each function of `module` (a dotted name under `server`) with what it references.
    `reads` maps a store module's name under `server` to its reading functions. A
    reference counts whether it is called or passed on, through a module alias, a name
    imported from the module or the dotted module itself, in the function or in one
    nested in it."""
    tree = ast.parse(source)
    package = module.rsplit(".", 1)[0]
    targets: dict[str, str] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.asname:
                    targets[alias.asname] = alias.name
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                up = package.split(".")
                up = up[: len(up) - (node.level - 1)]
                base = ".".join([*up, base] if base else up)
            for alias in node.names:
                targets[alias.asname or alias.name] = f"{base}.{alias.name}"
    top = {node.name for node in tree.body if isinstance(node, (*_DEFS, ast.ClassDef))}

    def resolved(node: ast.AST, cls: str) -> str:
        """The dotted name an expression refers to, or ''."""
        chain: list[str] = []
        while isinstance(node, ast.Attribute):
            chain.append(node.attr)
            node = node.value
        if not isinstance(node, ast.Name):
            return ""
        chain.reverse()
        if node.id in ("self", "cls") and cls:
            return ".".join([module, cls, *chain])
        if node.id in targets:
            return ".".join([targets[node.id], *chain])
        if node.id in top:
            return ".".join([module, node.id, *chain])
        return ".".join([node.id, *chain])

    out: dict[str, Found] = {}

    def visit(owner: str, body: list[ast.AST], cls: str) -> None:
        found = out.setdefault(owner, Found(module=module.removeprefix("server.")))
        for stmt in body:
            for node in ast.walk(stmt):
                if not isinstance(node, (ast.Attribute, ast.Name)):
                    continue
                name = resolved(node, cls)
                if not name.startswith("server."):
                    continue
                if name in _BOUND:
                    found.bound = True
                store, _, function = name.removeprefix("server.").rpartition(".")
                if function in reads.get(store, ()):
                    found.reads.add(f"{store}.{function}")
                else:
                    found.calls.add(name.removeprefix("server."))

    name = module.removeprefix("server.")
    rest: list[ast.AST] = []
    for node in tree.body:
        if isinstance(node, _DEFS):
            visit(f"{name}.{node.name}", [node], "")
        elif isinstance(node, ast.ClassDef):
            inner: list[ast.AST] = []
            for member in node.body:
                if isinstance(member, _DEFS):
                    visit(f"{name}.{node.name}.{member.name}", [member], node.name)
                else:
                    inner.append(member)
            visit(f"{name}.{node.name}", inner, node.name)
        else:
            rest.append(node)
    visit(name, rest, "")
    return out


@cache
def walked() -> dict[str, Found]:
    """Every function under `server/` outside the store packages: the app, worker,
    transport and command-line modules of every plane, and the modules beside them. A
    store module's own statements are pinned by `TABLE_MODULES`."""
    out: dict[str, Found] = {}
    for path in sorted(SERVER.rglob("*.py")):
        if "store" in path.relative_to(SERVER).parts[:-1]:
            continue
        out.update(walk_module(_dotted(path), path.read_text(), READS))
    return out


def readers() -> dict[str, set[str]]:
    """The functions that reference a reading function of a store, with what they read."""
    return {name: found.reads for name, found in walked().items() if found.reads}


def applies_bound(found: Found) -> bool:
    """Whether the function references the bound or a function listed in APPLIES."""
    return found.bound or bool(found.calls & APPLIES)


def chain_ends(name: str, found: dict[str, Found], applies: frozenset[str] = APPLIES) -> set[str]:
    """Where the chains of calls that reach `name` end. A caller in `applies` ends its
    chain. A caller in the module of `name` that is not in `applies` is followed to its
    own callers. Any other function ends its chain unlisted: one of another module, or
    one that nothing calls."""
    ends: set[str] = set()
    seen, todo = {name}, [name]
    while todo:
        callee = todo.pop()
        callers = {caller for caller, refs in found.items() if callee in refs.calls}
        if not callers and callee != name:
            ends.add(callee)
        for caller in callers - seen:
            if caller in applies or found[caller].module != found[name].module:
                ends.add(caller)
            else:
                seen.add(caller)
                todo.append(caller)
    return ends


def table_modules() -> set[str]:
    """The modules under `server/` whose text names one of the two tables."""
    return {
        path.relative_to(ROOT).as_posix()
        for path in sorted(SERVER.rglob("*.py"))
        if _TABLE.search(path.read_text())
    }


_HOW = (
    "Apply the bound before the store is asked (`copy_freshness.hidden` for one "
    "address, `copy_freshness.served` for a list of them, `copy_freshness.withheld` for "
    "a statement over many) and add the function "
    "to APPLIES, or add it to EXEMPT with one of REASONS."
)


def test_every_public_function_of_the_document_stores_is_classified() -> None:
    for store, public in public_functions().items():
        reads, others = READS.get(store, frozenset()), NOT_READS.get(store, frozenset())
        assert not reads & others, f"{store}: in READS and in NOT_READS: {sorted(reads & others)}"
        assert sorted(public - reads - others) == [], (
            f"{store}: add each new function to READS when it returns documents, chunks, "
            "their addresses, their heads or a figure over them, else to NOT_READS"
        )
        assert sorted((reads | others) - public) == [], f"{store}: no longer defined"
    assert set(READS) == set(NOT_READS) == set(public_functions())


def test_every_reader_of_the_document_store_applies_the_bound_or_is_exempt() -> None:
    found = walked()
    assert sorted(APPLIES & set(EXEMPT)) == [], "listed as applying the bound and as exempt"
    unlisted = {
        name: sorted(reads)
        for name, reads in readers().items()
        if name not in APPLIES and name not in EXEMPT
    }
    assert unlisted == {}, f"these read the document store and are on neither list. {_HOW}"
    assert sorted(APPLIES - set(found)) == [], "listed in APPLIES and no longer defined"
    unbound = sorted(name for name in APPLIES if not applies_bound(found[name]))
    assert unbound == [], (
        "listed in APPLIES, yet none of these calls copy_freshness.hidden, "
        f"copy_freshness.served, copy_freshness.withheld or a function of APPLIES. {_HOW}"
    )
    stale = sorted(name for name in EXEMPT if name not in readers())
    assert stale == [], "listed in EXEMPT and no longer a reader of the document store"


def test_every_exemption_has_a_reason() -> None:
    found = walked()
    for name, entry in EXEMPT.items():
        reason, callers = (entry, ()) if isinstance(entry, str) else (entry[0], entry[1:])
        assert reason in REASONS, f"{name}: {reason!r} is not one of REASONS"
        if reason != "inner":
            assert callers == (), f"{name}: only an `inner` entry names callers"
            continue
        assert callers, f"{name}: an `inner` entry names the listed functions that reach it"
        ends = chain_ends(name, found)
        assert ends == set(callers), (
            f"{name}: `inner` holds only while every chain of calls that reaches it ends "
            f"at a function named in the entry; the chains end at {sorted(ends)}"
        )
        for caller in callers:
            assert caller in APPLIES, f"{name}: {caller}, which reaches it, must be in APPLIES"


def test_every_module_that_names_the_document_tables_is_known() -> None:
    named = table_modules()
    assert sorted(named - set(TABLE_MODULES)) == [], (
        "these modules name loom.documents or loom.chunks and are not in TABLE_MODULES: a "
        "statement that reads documents or chunks goes through a walked store, or its "
        f"module is listed with why it may see a withheld copy. {_HOW}"
    )
    assert sorted(set(TABLE_MODULES) - named) == [], "listed and names neither table now"
    listed = APPLIES | set(EXEMPT)
    for module, why in TABLE_MODULES.items():
        dotted = module.removeprefix("server/").removesuffix(".py").replace("/", ".")
        if why == "store":
            assert module in STORES, f"{module}: `store` is for the modules of STORES"
        elif why == "listed":
            assert any(name.startswith(f"{dotted}.") for name in listed), (
                f"{module}: `listed` needs a function of it in APPLIES or EXEMPT"
            )
        elif why != "text":
            for part in why.split(", "):
                if part.startswith("through: "):
                    through = part.removeprefix("through: ")
                    assert through in APPLIES, f"{module}: {through!r} is not in APPLIES"
                    continue
                assert part in REASONS and part != "inner", (
                    f"{module}: {part!r} is not a reason a module may give"
                )
    assert sorted(set(STORES) - set(TABLE_MODULES)) == []


_FIXTURE = """
from server.knowledge.app import copy_freshness
from server.knowledge.store import documents as documents_repo
from server.knowledge.store.chunks import list_for_doc as chunks_of


async def direct(org, namespace, uri):
    from server.knowledge.store import documents

    return await documents.get_one(org, namespace, uri)


async def through_an_alias(org, namespace, uris):
    return await documents_repo.get_many_by_uris(org, namespace, uris)


async def by_an_imported_name(org, namespace, uri):
    return await chunks_of(org, namespace, uri)


class Reader:
    async def method(self, org, namespace, uri):
        if await self.checked(org, namespace, uri):
            return None
        return await documents_repo.get_one(org, namespace, uri)

    async def checked(self, org, namespace, uri):
        return await copy_freshness.hidden(org, namespace, uri)


async def nested(org, namespace, uris):
    async def one(uri):
        return await documents_repo.document_heads(org, namespace, [uri])

    return [await one(uri) for uri in uris]


async def passed_on(run):
    return await run(documents_repo.live_versions)


async def a_write(row):
    await documents_repo.insert_one(row)
"""


def test_the_walk_sees_each_kind_of_call() -> None:
    """A direct call, a call through an imported alias, a method of a class, a call
    inside a nested function and a function passed on are each found, and a write is
    not: a change to the walk cannot make it blind."""
    found = walk_module("server.fixture.app.sample", _FIXTURE, READS)
    documents = "knowledge.store.documents"
    reads = {name.removeprefix("fixture.app.sample."): f.reads for name, f in found.items()}
    assert reads == {
        "fixture.app.sample": set(),  # the code outside every function
        "direct": {f"{documents}.get_one"},
        "through_an_alias": {f"{documents}.get_many_by_uris"},
        "by_an_imported_name": {"knowledge.store.chunks.list_for_doc"},
        "Reader": set(),
        "Reader.method": {f"{documents}.get_one"},
        "Reader.checked": set(),
        "nested": {f"{documents}.document_heads"},
        "passed_on": {f"{documents}.live_versions"},
        "a_write": set(),
    }
    assert found["fixture.app.sample.Reader.checked"].bound
    assert not found["fixture.app.sample.Reader.method"].bound
    assert "fixture.app.sample.Reader.checked" in found["fixture.app.sample.Reader.method"].calls
    assert not found["fixture.app.sample.direct"].bound


_CHAIN = """
from server.knowledge.app import copy_freshness
from server.knowledge.store import pg_documents


async def page(org, namespaces, keys):
    held = await copy_freshness.withheld(org, namespaces)
    return await _batch(org, [key for key in keys if not held.hides(*key)])


async def _batch(org, keys):
    return await _heads(org, keys)


async def _heads(org, keys):
    return await pg_documents.serving(org, keys)
"""

_UNBOUND = """

async def unbound(org, keys):
    return await _batch(org, keys)
"""

_ELSEWHERE = """
from server.fixture.app import sample
from server.knowledge.app import copy_freshness


async def bound(org, namespaces, keys):
    await copy_freshness.withheld(org, namespaces)
    return await relay(org, keys)


async def relay(org, keys):
    return await sample._batch(org, keys)
"""


def test_an_inner_chain_ends_at_a_listed_function_or_names_what_breaks_it() -> None:
    """A reader two calls below the function that applied the bound is reached through
    that function alone. A function of its module that reaches it without the bound ends
    a chain unlisted, and so does a caller in another module, whose own callers are not
    followed: an `inner` entry that names only listed functions then fails."""
    heads, page = "fixture.app.sample._heads", "fixture.app.sample.page"
    listed = frozenset({page, "fixture.app.other.bound"})
    found = walk_module("server.fixture.app.sample", _CHAIN, READS)
    assert chain_ends(heads, found, listed) == {page}
    found = walk_module("server.fixture.app.sample", _CHAIN + _UNBOUND, READS)
    assert chain_ends(heads, found, listed) == {page, "fixture.app.sample.unbound"}
    found = walk_module("server.fixture.app.sample", _CHAIN, READS)
    found |= walk_module("server.fixture.app.other", _ELSEWHERE, READS)
    assert chain_ends(heads, found, listed) == {page, "fixture.app.other.relay"}
