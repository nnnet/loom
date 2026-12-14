"""What a Postgres-mode request may send to ClickHouse, as data the statement-shape test
checks (`tests/integration/test_write_statement_shapes.py`).

A Postgres-mode request path sends no KeeperMap statement, no FINAL point read and no
ClickHouse-only step (docs/architecture/storage-authority.md, "No impact between
modes"). Each statement of a request that could be one is *flagged* with a target:

- `keeper:<table>`: a statement on a KeeperMap table; one on the lease table is
  `keeper:<prefix>` by the names its `name` predicate or wave insert holds, cut after
  their first `/` or `:` (`flagged` says how an insert that sends its names as data is
  flagged);
- `final:<table>`: a SELECT that reads the table with FINAL;
- `seq:<table>@<site>`: each table a sequentially consistent read reads, with the code
  that asked for the read (the server's `LOOM_CH_LOG_COMMENT_SEQ_SITE` writes it into
  `log_comment`). A sequential FINAL read is flagged this way alone.

A scan a process caches whose tables other statements of a request path also read is
named by its statement in `CACHED_SCANS` and not flagged.

Every flagged target of an op must match an entry for that op: `P_ALLOWED` names the
change that takes the statement off the path and the release it lands in, `P_KEPT` a
statement the property keeps for good, and why. Over every request the test sent for an
op (`problems`):

- *unlisted*: a target no entry of the op names fails;
- *stale*: an entry whose target the op sent in no request fails, so the change that takes a
  statement off the path deletes its entry; an entry with `sent_by="some_request"` or
  `sent_by="raced"` is never stale: a read a process caches, sent only by the request that
  finds the cache cold, or a step only some requests reach;
- *expired*: a `P_ALLOWED` entry whose release the build has reached fails;
- *unmatched*: once every case has run, an entry with `sent_by="some_request"` that no
  request of any case matched fails (`unmatched`); one with `sent_by="raced"`, a step a race
  between two requests decides, never does.

Releases are offsets from release N, the first after v1.4.2.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from server.core.ch_statement_text import statement_shape
from server.core.leases import LOCK_TABLE

# The releases cut since the last one before N, oldest first: append each release's
# version once it is cut. A build above k + 1 of them is at N+k.
CUT: tuple[tuple[int, int, int], ...] = ((1, 4, 2),)


# Which requests send an entry's target: every request of its ops, at least one request
# of the run, or whichever a race between two requests decides.
SentBy = Literal["every_request", "some_request", "raced"]


@dataclass(frozen=True)
class Allowed:
    """A flagged target the ops may send until `release`, when `item` has removed it."""

    ops: tuple[str, ...]
    target: str
    item: str
    release: str
    sent_by: SentBy = "every_request"


@dataclass(frozen=True)
class Kept:
    """A flagged target the property keeps on the ops' path, for `reason`."""

    ops: tuple[str, ...]
    target: str
    reason: str
    sent_by: SentBy = "every_request"


def _seq(site: str, *tables: str) -> list[str]:
    return [f"seq:{t}@{site}" for t in tables]


def _allowed(
    ops: tuple[str, ...],
    targets: list[str],
    item: tuple[str, str],
    *,
    sent_by: SentBy = "every_request",
) -> list[Allowed]:
    return [Allowed(ops, t, *item, sent_by=sent_by) for t in targets]


def _kept(
    ops: tuple[str, ...], targets: list[str], reason: str, *, sent_by: SentBy = "every_request"
) -> list[Kept]:
    return [Kept(ops, t, reason, sent_by=sent_by) for t in targets]


# The ops of an entry for a read a process caches for an org, a namespace or an agent:
# whichever request first finds the cache cold sends it, whatever its op.
ANY = ("*",)


def _for(entry: Allowed | Kept, op: str) -> bool:
    return op in entry.ops or entry.ops == ANY


def _entries(allowed: Sequence[Allowed], kept: Sequence[Kept]) -> list[Allowed | Kept]:
    return [*allowed, *kept]


_SET = ("memory.set", "memory.set.if_match", "memory.pin")
# A proposal skips the review policy and the suite holds, and checks its citations.
_PROPOSED = "memory.set.proposed"
_UPDATE = ("memory.update", "memory.update_by_id")
# A delete_version of the head runs its check: it retires what the removed version derived.
_DELETE = ("memory.delete", "memory.apply.delete", "memory.delete_version.head")
_REDACT = ("memory.redact", "memory.redact.promoted")
_DOCUMENT_READERS = (
    "knowledge.add",
    "knowledge.search",
    "knowledge.get",
    "knowledge.delete",
    "knowledge.restore",
)
_USER_ERASURE = "erasure.request.user_id"

# The changes that take statements off the path, with the release each lands in.
_SETTINGS = ("namespace settings and identity rows read from Postgres", "N+1")
_GRANTS = ("grants read from Postgres", "N+1")
_HEADS = ("document, shared-row and conflict-allowlist heads in Postgres", "N+2")

# Why the property keeps a statement.
_SCAN = "a scan of a projection or of rows only ClickHouse holds"
_VECTORS = "a nearest-vector read: Postgres stores no vector"
_REWRITE = "a rewrite read: ClickHouse rows the write then tombstones or redacts"
_CH_ROWS = "a sequential read of rows ClickHouse holds in both modes"
_CH_FINAL = "a FINAL read of rows ClickHouse holds in both modes"
_BARRIER = "the barrier's read: rows Postgres committed, on every replica"
_ERASE = "an erasure's ClickHouse steps: the user's rows ClickHouse holds in both modes"
_IDENTITY = "the alias map's resolver: identity is graph state ClickHouse holds in both modes"

P_ALLOWED: tuple[Allowed, ...] = (
    *_allowed(
        (*_SET, _PROPOSED, *_UPDATE, "memory.promote", "memory.search"),
        ["final:namespaces"],
        _SETTINGS,
    ),
    *_allowed((*_SET, _PROPOSED, *_UPDATE, "memory.promote"), ["final:namespace_types"], _SETTINGS),
    # The review policy's read, by its caller, and bulk_set's settings reads.
    *_allowed(_SET, _seq("memory.app.write._review_outcome", "namespaces"), _SETTINGS),
    *_allowed(_UPDATE, _seq("memory.app.update._commit_revision", "namespaces"), _SETTINGS),
    *_allowed(
        ("memory.amend",), _seq("memory.app.amend.handle_memory_amend", "namespaces"), _SETTINGS
    ),
    *_allowed(
        ("memory.bulk_set",),
        [
            *_seq("memory.app.bulk_set._bulk_review", "namespaces"),
            *_seq("memory.app.bulk_set._bulk_namespace_row", "namespaces"),
            *_seq("memory.app.bulk_set._bulk_phases", "namespace_types"),
        ],
        _SETTINGS,
    ),
    *_allowed(
        ("memory.promote",),
        _seq("memory.app.review_routes.refuse_non_person", "namespaces"),
        _SETTINGS,
    ),
    *_allowed((*_SET, _PROPOSED, *_UPDATE), ["final:conflict_allowlist"], _HEADS),
    # The document reads of a search, a get, the writers and the heads a proposal cites:
    # read without sequential consistency, since the heads answer for an own write.
    *_allowed((*_DOCUMENT_READERS, _PROPOSED), ["final:documents"], _HEADS),
    *_allowed(
        ("memory.demote",), ["final:shared", *_seq("memory.app.promote._demote", "shared")], _HEADS
    ),
    *_allowed(("knowledge.search",), ["final:namespace_grants"], _GRANTS),
    # What a user erasure reads of the user's grants, identity and documents.
    *_allowed(
        (_USER_ERASURE,),
        [
            *_seq("erasure.store.steps_principals.rewrite_live_rows", "collections", "namespaces"),
            *_seq("identity.store.grants.live_rows_of", "namespace_grants"),
            *_seq("identity.store.grants.rows_granted_by", "namespace_grants"),
        ],
        _GRANTS,
    ),
    *_allowed(
        (_USER_ERASURE,),
        [
            "final:collections",
            "final:principal_groups",
            *_seq("auth.aliases.spellings", "namespaces"),
            *_seq("identity.store.invites.made_by", "namespace_invites"),
        ],
        _SETTINGS,
    ),
    *_allowed(
        (_USER_ERASURE,),
        [
            "final:documents",
            "final:shared",
            *_seq("erasure.store.steps_memory.erase_blobs_by_user", "documents"),
            *_seq("erasure.store.steps_pg.documents_in_clickhouse", "documents"),
        ],
        _HEADS,
    ),
    # Reads a process caches: namespace kinds, retention stamps, capture consent and a
    # caller's aliases.
    *_allowed(
        ANY,
        [
            *_seq("identity.app.namespace_kinds._read", "namespaces"),
            *_seq("identity.app.retention_stamp._read", "namespaces", "org_retention"),
            "final:namespaces",
            "final:sso_links",
        ],
        _SETTINGS,
        sent_by="some_request",
    ),
)

P_KEPT: tuple[Kept, ...] = (
    # The map rows and decisions of the names a write stores and of a new name's
    # candidates, and the namespace's identity key, which says whether to read the
    # candidates' decisions sequentially.
    *_kept(
        (*_SET, _PROPOSED, *_UPDATE),
        ["final:entity_canonical_map", "final:entity_decisions", "keeper:namespace_write_keys"],
        _IDENTITY,
    ),
    # The nearest vectors of a write's peer candidates, and of a promotion's shared rows.
    *_kept(
        ("memory.set.if_match", "memory.pin", *_UPDATE, "memory.promote"),
        ["final:memory_embeddings"],
        _VECTORS,
    ),
    # A set of a stored key reads its peer candidates as an update does: the setups of
    # other cases send it, the new keys of `memory.set`'s own never.
    *_kept(("memory.set",), ["final:memory_embeddings"], _VECTORS, sent_by="some_request"),
    *_kept(("memory.promote",), ["final:shared"], _SCAN),
    *_kept((*_DELETE, "memory.demote", *_REDACT), ["final:memory_embeddings"], _REWRITE),
    *_kept(_REDACT, ["final:memory", "final:memory_chunks"], _REWRITE),
    *_kept(_DELETE, _seq("memory.app.set_chunks._key_chunks", "memory_chunks"), _REWRITE),
    # A delete_version's check reads the key's history above the version it removed.
    *_kept(
        ("memory.delete_version.head",),
        _seq("memory.app.handlers._after_checked", "memory_versions"),
        _CH_ROWS,
    ),
    *_kept(
        _REDACT,
        [
            *_seq("memory.app.curation._kept_set_chunks", "memory_chunks"),
            *_seq("memory.app.curation._scrub_shared_copies", "shared", "shared_versions"),
            *_seq("memory.store.redaction.delete_code_answers_by_key", "code_answers"),
        ],
        _REWRITE,
    ),
    *_kept(
        ("memory.redact.promoted",),
        _seq(
            "memory.store.redaction.scrub_shared_copies",
            "memory_embeddings",
            "shared",
            "shared_versions",
        ),
        _REWRITE,
    ),
    # The verdict's peers, the triples a revision links, a batch's keepers, and the
    # chunks, datasets and supersessions of a document.
    *_kept(
        (*_SET, _PROPOSED),
        _seq("memory.app.set_commit._pg_peer_rows", "memory_embeddings"),
        _VECTORS,
    ),
    *_kept(
        ("memory.set.if_match", "memory.pin", *_UPDATE),
        _seq(
            "memory.app.triple_projections.linked_triples", "entity_triple_rows", "entity_triples"
        ),
        _CH_ROWS,
    ),
    # A set of a stored key: the setups of other cases send it, the new keys of
    # `memory.set`'s own never.
    *_kept(
        ("memory.set",),
        _seq(
            "memory.app.triple_projections.linked_triples", "entity_triple_rows", "entity_triples"
        ),
        _CH_ROWS,
        sent_by="some_request",
    ),
    # The pinned peers outside the rows of a set that names its user, ranked by their
    # vectors: a user erasure's setups send it. The peers in its scope are read from
    # their heads.
    *_kept(
        ("memory.set",),
        _seq("memory.app.set_commit._pg_peer_rows", "memory"),
        "the pinned rows ranked by their vectors: memory_embeddings has no pinned column",
        sent_by="some_request",
    ),
    # A set whose edges land after a later write of its key moved the key on.
    *_kept(
        ("memory.set",),
        [
            *_seq(
                "memory.app.projections._end_edges_slice",
                "_migrations",
                "entity_edge_memories",
                "entity_edge_rows",
                "entity_edges",
                "memory",
                "memory_versions",
            ),
            # The pairs it ended that a row names again, once it found pairs to end.
            *_seq(
                "memory.app.projections.reopen_held_edges",
                "_migrations",
                "entity_edge_memories",
                "entity_edge_rows",
                "memory",
                "memory_versions",
            ),
            *_seq("memory.app.edge_repair.value_ended_at", "memory_versions"),
            *_seq("memory.app.edge_repair._end_edges_of", "entity_edge_rows"),
        ],
        _CH_ROWS,
        sent_by="raced",
    ),
    *_kept(
        ("memory.bulk_set",),
        [
            *_seq("memory.app.bulk_set._bulk_identity_dupes", "memory"),
            *_seq("memory.app.bulk_set._bulk_phases", "memory_embeddings"),
        ],
        _CH_ROWS,
    ),
    *_kept(
        ("knowledge.delete",),
        _seq(
            "knowledge.app.writes.handle_knowledge_delete",
            "chunks",
            "datasets",
            "chunk_supersessions",
        ),
        _CH_ROWS,
    ),
    *_kept(
        ("knowledge.restore",),
        _seq("knowledge.app.restore._restore", "chunks", "chunk_supersessions"),
        _CH_ROWS,
    ),
    # The namespace's active legal holds, which ClickHouse holds in both modes: a delete's
    # check and its funnel's backstop, and an admin's read of a document's hold fields.
    *_kept(
        ("knowledge.delete",),
        _seq("knowledge.app.legal_holds._active_holds", "legal_holds"),
        _CH_ROWS,
    ),
    *_kept(
        ("knowledge.delete",),
        _seq("knowledge.store.documents._refuse_held_in", "legal_holds"),
        _CH_ROWS,
    ),
    *_kept(
        ("knowledge.get",),
        _seq("knowledge.app.legal_holds.admin_held_sets", "legal_holds"),
        _CH_ROWS,
    ),
    # A document's parse record and open marks, read under its source's claim.
    *_kept(
        ("knowledge.add", "knowledge.delete", "knowledge.restore"),
        _seq("knowledge.app.anchoring.read", "document_parses", "document_open_marks"),
        _CH_ROWS,
    ),
    # The edges naming a deleted or restored document: the pages built from it.
    *_kept(
        ("knowledge.delete",),
        _seq(
            "knowledge.app.writes.handle_knowledge_delete",
            "document_link_targets",
            "document_links",
        ),
        _CH_ROWS,
    ),
    *_kept(
        ("knowledge.restore",),
        _seq("knowledge.app.restore._restore", "document_link_targets", "document_links"),
        _CH_ROWS,
    ),
    # A deleted or restored document's own edges: a delete ends its replaces edges.
    *_kept(
        ("knowledge.delete", "knowledge.restore"),
        _seq("knowledge.app.link_effects.plan_links", "document_links"),
        _CH_ROWS,
    ),
    # A restored page's parse record, and the episodes its delete closed.
    *_kept(
        ("knowledge.restore",),
        [
            *_seq("knowledge.app.anchoring._held_record", "document_parses"),
            *_seq("knowledge.app.anchoring.revive", "document_marks"),
        ],
        _CH_ROWS,
    ),
    # The namespace's anchor rules, read by a parse, and the review rules a read words
    # protection from: a reader's read of the rules is not sequential.
    *_kept(("knowledge.add", "knowledge.get"), ["final:document_rules"], _CH_FINAL),
    # The open marks, parse records and edges of the documents a read serves.
    *_kept(
        ("knowledge.search", "knowledge.get"),
        ["final:document_open_marks", "final:document_parses", "final:document_links"],
        _CH_FINAL,
    ),
    # The operator edges of the rows a read serves, read for their upstream notes.
    *_kept(("memory.get", "memory.search"), ["final:operator_edges"], _CH_FINAL),
    # A search's nearest memory and session-summary vectors, the code links of its hits, and
    # the shared definitions, entity names and queued extractions it scans.
    *_kept(("memory.search",), ["final:memory_embeddings", "final:session_summaries"], _VECTORS),
    *_kept(("memory.search",), ["final:memory_code_links"], _CH_FINAL),
    *_kept(
        ("memory.search",),
        ["final:shared", "final:entity_summaries", "final:memory_extraction_queue"],
        _SCAN,
    ),
    # The memories a user's correction contradicts, an events table of ClickHouse; a process
    # caches the read for a namespace, so the search that finds it cold sends it.
    *_kept(
        ("memory.search",), ["final:memory_user_corrections"], _CH_FINAL, sent_by="some_request"
    ),
    *_kept(
        ("knowledge.restore",), _seq("knowledge.app.restore._restore", "document_rules"), _CH_ROWS
    ),
    # Document drafts, which ClickHouse holds in both modes: a write stores `outdated` the
    # drafts its new head overtook, and a get serves the drafts of the document.
    *_kept(
        ("knowledge.add", "knowledge.delete", "knowledge.restore"),
        ["final:document_drafts"],
        _SCAN,
    ),
    *_kept(("knowledge.get",), _seq("knowledge.app.drafts.get_reads", "document_drafts"), _CH_ROWS),
    *_kept(
        ("memory.get",),
        _seq("memory.app.handlers.handle_memory_get", "memory_instruction_refs"),
        _CH_ROWS,
    ),
    *_kept(
        ("memory.list",),
        _seq("memory.app.query.handle_memory_list", "memory_instruction_refs"),
        _CH_ROWS,
    ),
    *_kept(
        ("memory.list",),
        _seq("memory.app.query.handle_memory_list", "memory", "memory_usage_totals"),
        _BARRIER,
    ),
    # A search whose barrier finds a write of its namespaces still owed, or an unconfirmed
    # marker, reads the rest of the pass sequentially. The shape test waits until nothing is
    # owed, and one server leaves no marker, so only a search that races a write's
    # publication sends these.
    *_kept(
        ("memory.search",),
        _seq(
            "memory.app.search.handler._admit",
            "entity_summaries",
            "memory_belief_sources",
            "memory_chunks",
            "memory_code_links",
            "memory_embeddings",
            "memory_extraction_queue",
            "memory_reinforcement",
            "memory_user_corrections",
            "session_summaries",
            "shared",
        ),
        _BARRIER,
        sent_by="raced",
    ),
    # The census, the refusal capture and the steps of a user erasure, the user's run
    # claims, a KeeperMap table, among the rows it deletes.
    *_kept(
        (_USER_ERASURE,),
        [
            *[
                f"final:{t}"
                for t in (
                    "code_index_state",
                    "entity_edge_memories",
                    "entity_triple_memories",
                    "memory",
                    "memory_embeddings",
                    "memory_evidence",
                    "memory_extraction_queue",
                    "memory_user_corrections",
                )
            ],
            "keeper:agent_run_claims",
            *_seq(
                "core.vectors.index.state.fill_wait_seconds",
                "chunk_vector_state",
                "memory_vector_state",
            ),
            *_seq(
                "core.vectors.index.state.pending_drops",
                "chunk_vector_state",
                "memory_vector_state",
            ),
            *_seq("erasure.store.steps_memory.chunk_terms_fill_wait_seconds", "chunk_vector_state"),
            *_seq(
                "erasure.store.census.table_residue",
                "corrections",
                "document_drafts",
                "entity_decisions",
                "instance_transfer_orgs",
                "knowledge_reports",
                "knowledge_schema_checks",
                "learnings_queue",
                "learnings_supporters",
            ),
            *_seq("erasure.store.ledger.open_user_erasures", "erasure_requests"),
            *_seq(
                "erasure.store.refusals._record_sources",
                "entity_summaries",
                "memory",
                "memory_chunks",
                "memory_embeddings",
                "memory_evidence",
                "memory_extraction_queue",
                "memory_versions",
                "session_summaries",
            ),
            *_seq(
                "erasure.store.refusals._capture_native_dependents",
                "memory_chunks",
                "memory_embeddings",
            ),
            *_seq(
                "erasure.store.steps_graph.delete_code_answers_by_user",
                "code_answers",
                "memory",
                "memory_versions",
            ),
            *_seq("erasure.store.steps_ledgers.delete_corrections_by_user", "corrections"),
            *_seq("erasure.store.steps_living_documents.delete_drafts_by_user", "document_drafts"),
            *_seq(
                "erasure.store.steps_ledgers.delete_knowledge_reports_by_user", "knowledge_reports"
            ),
            *_seq(
                "erasure.store.steps_ledgers.delete_learnings_queue_by_user",
                "knowledge_reports",
                "learnings_queue",
                "learnings_supporters",
            ),
            *_seq("erasure.store.steps_ledgers.drop_instance_transfers", "instance_transfer_orgs"),
            *_seq(
                "erasure.store.steps_ledgers.scrub_schema_checks_by_user", "knowledge_schema_checks"
            ),
            *_seq("erasure.store.steps_ledgers.usage_label_namespaces", "memory_usage_events"),
            *_seq(
                "erasure.store.steps_principals.rewrite_live_rows",
                "code_index_state",
                "document_rules",
            ),
            *_seq("erasure.store.steps_lineage._scrub", "decision_sources", "documents"),
            *_seq("erasure.store.steps_discussion_turns._user_keys", "discussion_turns"),
            *_seq(
                "erasure.store.steps_living_documents._user_keys",
                "document_anchors",
                "document_links",
                "document_marks",
                "document_open_marks",
                "document_parses",
            ),
            *_seq(
                "erasure.store.steps_living_documents.scrub_link_targets",
                "document_link_targets",
                "document_links",
            ),
            *_seq(
                "erasure.store.steps_living_documents._delete_user_links", "document_link_targets"
            ),
            *_seq("erasure.store.steps_memory._delete_user_spend", "agent_spend_hourly"),
            *_seq(
                "erasure.store.steps_memory.user_namespaces",
                "memory",
                "memory_embeddings",
                "shared",
            ),
            *_seq(
                "erasure.store.steps_memory.erase_blobs_by_user",
                "blob_uploads",
                "knowledge_ingestions",
                "knowledge_uploads",
            ),
        ],
        _ERASE,
    ),
)

# A search's read of how the rows spell its words, one UNION ALL branch a word, as the
# shape test's search filters them: that search has four words.
_SPELLING_WORD = (
    "SELECT 0 AS tok, e.agent AS agent, e.user_id AS user_id, e.session_id AS session_id,"
    " e.scope AS scope, e.embedding_model AS embedding_model, e.memory_key AS memory_key,"
    " e.version AS version, arrayDistinct(arrayFilter(w -> ((lower(w) = 'w')"
    " AND (substring(w, 2) != lower(substring(w, 2)))),"
    " extractAll(e.content_excerpt, '[A-Za-z0-9_]+'))) AS spellings"
    " FROM loom.memory_embeddings AS e FINAL"
    " PREWHERE multiSearchAnyCaseInsensitive(e.content_excerpt, ['w'])"
    " WHERE (e.org = 'o') AND (e.namespace = 'n') AND (e.scope = 'private')"
    " AND (e.embedding_model = 'm') AND (e.embedding_dim > 0) AND (e.tombstoned_at IS NULL)"
    " AND ((e.expires_at IS NULL) OR (e.expires_at > now()))"
    " AND ((e.valid_to IS NULL) OR (e.valid_to > now()))"
    " AND (e.status IN ('active', 'conflicted')) AND (e.agent = 'a')"
    " AND (e.memory_type NOT IN _CAST(['episodic', 'profile', 'reflection'], 'Array(String)'))"
    " AND hasAnyTokens(e.content_excerpt_cased, ['w']) AND notEmpty(spellings) LIMIT 64"
)
_SPELLING_SETTINGS = (
    " SETTINGS use_skip_indexes_if_final = 1, use_skip_indexes_if_final_exact_mode = 0,"
    " query_plan_direct_read_from_text_index = 0, max_threads = 2, max_block_size = 256,"
    " max_execution_time = 0.15, timeout_overflow_mode = 'break'"
)

# Scans a process caches, named by statement: whichever request first finds the cache
# cold sends them, whatever its op, and another FINAL read of their tables is flagged.
# They read ClickHouse's own rows, or the copy of the memory rows that search and advice
# read in both modes: an agent's mentor profile, a namespace's search calibration, an
# org's chunk vector state, and the spellings of a search's words (for a minute).
CACHED_SCANS: frozenset[str] = frozenset(
    statement_shape(f"{sql} FORMAT Native")
    for sql in (
        "WITH credited AS (SELECT arrayJoin(memories_used) AS k FROM loom.agent_runs FINAL"
        " WHERE (org = 'o') AND (namespace = 'n') AND (agent = 'a')"
        " AND (started_at >= (now() - toIntervalSecond(_CAST(1, 'UInt32')))))"
        " SELECT count() AS credited_keys,"
        " countIf(startsWith(k, 'chunk:')) AS credited_chunk_keys,"
        " countIf((NOT startsWith(k, 'chunk:')) AND (k NOT IN (SELECT memory_key"
        " FROM loom.memory FINAL WHERE (org = 'o') AND (namespace = 'n')"
        " AND (tombstoned_at IS NULL)))) AS credited_unresolvable FROM credited",
        "SELECT count() AS live_rows, countIf((length(entities) > 0) AND (NOT"
        " (startsWith(source_trace, 'observe.record')"
        " OR startsWith(source_trace, 'observe.extract:event') OR has(tags, 'observation')"
        " OR (has(tags, 'event') AND has(tags, 'from_observation'))))) AS entity_rows,"
        " countIf(status = 'conflicted') AS conflicted_rows,"
        " countIf(hasAny(splitByChar('/', lower(memory_key)),"
        " _CAST(['lease', 'lock', 'freeze', 'claim'], 'Array(String)'))"
        " OR hasAny(splitByChar(':', lower(memory_key)),"
        " _CAST(['lease', 'lock', 'freeze', 'claim'], 'Array(String)'))) AS coord_keys"
        " FROM loom.memory FINAL WHERE (org = 'o') AND (namespace = 'n')"
        " AND (tombstoned_at IS NULL)",
        "SELECT countIf((memory_type NOT IN _CAST(['episodic', 'profile'], 'Array(String)'))"
        " AND (memory_type NOT IN _CAST(['procedural'], 'Array(String)'))"
        " AND (length(value) > _CAST(1, 'UInt32'))) AS oversized,"
        " countIf((memory_type NOT IN _CAST(['episodic', 'profile'], 'Array(String)'))"
        " AND (memory_type NOT IN _CAST(['procedural'], 'Array(String)'))"
        " AND (length(value) > _CAST(1, 'UInt32')) AND ((JSONType(value) IN ('Object', 'Array'))"
        " OR ((JSONType(value) = 'String')"
        " AND (JSONType(JSONExtractString(value)) IN ('Object', 'Array'))))) AS json_prefix,"
        " countIf((memory_type = 'episodic') AND (length(value) > _CAST(1, 'UInt32')))"
        " AS episodic_blobs FROM loom.memory FINAL WHERE (org = 'o') AND (namespace = 'n')"
        " AND (agent = 'a') AND (tombstoned_at IS NULL)",
        "SELECT embedder_model, similar_p10, similar_p25, similar_p50, similar_p75,"
        " distractor_p50, distractor_p90, noise_floor, rerank_skip_above,"
        " hyde_fallback_threshold, query_rewrite_threshold, abstain_threshold,"
        " conflict_threshold, duplicate_threshold, similar_pairs_n, distractor_pairs_n,"
        " rule_paraphrase_p10, rule_distractor_p90, instruction_close_threshold"
        " FROM loom.namespace_calibration_result FINAL"
        " WHERE (org = 'o') AND (namespace = 'n') LIMIT 1",
        "SELECT namespace, slot, value, detail, written_at FROM loom.chunk_vector_state FINAL"
        " WHERE org = 'o'",
        f"SELECT * FROM ({' UNION ALL '.join([_SPELLING_WORD] * 4)}){_SPELLING_SETTINGS}",
    )
)

_FINAL = re.compile(r"\bloom\.(\w+)(?:\s+AS\s+\w+)?\s+FINAL\b", re.IGNORECASE)
# The lease names a statement on the lease table addresses: its `name = '...'` or
# `name IN [...]` predicate, or the array a wave insert takes its names from.
_LEASE_NAMES = re.compile(
    r"\bname\s*=\s*'([^']*)'|(?:\bname\s+IN\s+|\barrayJoin\()(?:_CAST\()?\[([^\]]*)\]",
    re.IGNORECASE,
)
_QUOTED = re.compile(r"'([^']*)'")
_SITE = re.compile(r"\bseq@(\S+)")


def release_offset(release: str) -> int:
    """`N` -> 0, `N+2` -> 2: a release as an offset from N."""
    base, _, plus = release.partition("+")
    if base != "N":
        raise ValueError(f"a release is N or N+<k>, not {release!r}")
    return int(plus or 0)


def build_offset(version: str) -> int:
    """The build's release as an offset from N: -1 before N."""
    numbers = tuple(int(n) for n in re.findall(r"\d+", version)[:3])
    return sum(1 for cut in CUT if cut < numbers) - 1


def _lease_prefixes(query: str) -> set[str]:
    """The prefixes of the lease names in `query`, each cut after its first `/` or `:`."""
    names: list[str] = []
    for found in _LEASE_NAMES.finditer(query):
        names += [found[1]] if found[1] is not None else _QUOTED.findall(found[2])
    return {re.split(r"(?<=[/:])", name, maxsplit=1)[0] for name in names}


def flagged(
    statements: Iterable[Mapping[str, Any]], keepermap: set[str], unflagged: frozenset[str]
) -> set[str]:
    """The targets of a request's statements: rows of `system.query_log` with
    `query_kind`, `tables`, `settings`, `log_comment` and `query`. `keepermap` holds
    the KeeperMap tables as `loom.<name>`; a statement whose shape is in `unflagged`, a
    registry's refresh read or a scan a process caches, is not flagged.

    A lease insert that sends its names as data names none: it is flagged
    `keeper:_migration_lock` unless the request's other lease statements name exactly
    one prefix, which is then its own."""
    out: set[str] = set()
    prefixes: set[str] = set()
    unnamed = False
    for s in statements:
        query = str(s["query"])
        if statement_shape(query) in unflagged:
            continue
        for table in sorted(set(s["tables"]) & keepermap):
            if table != LOCK_TABLE:
                out.add(f"keeper:{table.removeprefix('loom.')}")
            elif named := _lease_prefixes(query):
                prefixes |= named
            else:
                unnamed = True
        if s["query_kind"] != "Select":
            continue
        if str(dict(s["settings"]).get("select_sequential_consistency", "0")) == "1":
            found = _SITE.search(str(s["log_comment"]))
            site = found.group(1) if found else "?"
            out.update(
                f"seq:{t.removeprefix('loom.')}@{site}"
                for t in s["tables"]
                if t.startswith("loom.") and t not in keepermap
            )
        else:
            out.update(f"final:{t}" for t in _FINAL.findall(query))
    out.update(f"keeper:{p}" for p in prefixes)
    if unnamed and len(prefixes) != 1:
        out.add(f"keeper:{LOCK_TABLE.removeprefix('loom.')}")
    return out


def unlisted(
    op: str,
    sent: set[str],
    allowed: Sequence[Allowed] = P_ALLOWED,
    kept: Sequence[Kept] = P_KEPT,
) -> list[str]:
    """The targets of `op` in `sent` no entry for `op` names."""
    named = {e.target for e in _entries(allowed, kept) if _for(e, op)}
    return [f"unlisted: {op} sends {t}" for t in sorted(sent - named)]


def problems(
    op: str,
    sent: set[str],
    build: int,
    allowed: Sequence[Allowed] = P_ALLOWED,
    kept: Sequence[Kept] = P_KEPT,
) -> list[str]:
    """Why `op`'s targets `sent`, over every request the test sent for it, break the
    rules for a build at offset `build` from N; none when they keep them."""
    out = unlisted(op, sent, allowed, kept)
    out += [
        f"stale: {op} sent {e.target} in no request; delete its entry"
        for e in _entries(allowed, kept)
        if _for(e, op) and e.sent_by == "every_request" and e.target not in sent
    ]
    out += [
        f"expired: the entry for {op} and {e.target} was due off the path in {e.release} "
        f"({e.item}); take the statement off the path and delete the entry"
        for e in allowed
        if _for(e, op) and release_offset(e.release) <= build
    ]
    if any(t.endswith("@?") for t in sent):
        out.append(
            "a sequential read names no site: the server runs without "
            "LOOM_CH_LOG_COMMENT_SEQ_SITE=true, or the read set the setting without "
            "statement_settings"
        )
    return out


def unmatched(
    sent: Mapping[str, set[str]],
    allowed: Sequence[Allowed] = P_ALLOWED,
    kept: Sequence[Kept] = P_KEPT,
) -> list[str]:
    """The entries with `sent_by="some_request"` that no op they name sent in a whole run;
    `sent` maps each op to the targets it sent over the run. Such an entry is never stale,
    so this fails one whose statement has left every path."""
    return [
        f"unmatched: no request sent {e.target} as "
        f"{'any op' if e.ops == ANY else ' or '.join(e.ops)}; delete its entry"
        for e in _entries(allowed, kept)
        if e.sent_by == "some_request"
        and not any(e.target in targets for op, targets in sent.items() if _for(e, op))
    ]
