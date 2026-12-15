"""knowledge.inspect — what a namespace's documents are, which of their versions
ClickHouse reads as live (what search serves under the ClickHouse authority; the Postgres
authority serves the current one alone, a document written before heads excepted,
`pg_serving`), and what was extracted from them, read-only.

Every number comes from what is stored: the document rows (one per document, its
current version, with the coverage its extraction reported), the live chunks and the
retired ingestions, the postings' chunk rows and the state rows the postings worker and
a reset write, the knowledge.ingest job rows, the decision rows whose citation names a
document section, namespace.audit's findings on memory rows shaped like documents,
called in process and cited by code and count, the anchors and open marks of living
documents (`inspect_living`), and the document check's findings on anchors, links,
built-from sources, near-duplicate sections and size budgets, each naming its documents
and sections (`document_checks`; `finding` pages one of them). Nothing parses a stored
document (`check_texts` parses the texts it is sent and answers nothing else), nothing
calls an extractor, and nothing is written but what `knowledge.get`'s read repairs under
the Postgres authority (below).

Documents are the namespace's under any read scope, as every `knowledge.*` read serves
them, and so are the job rows, which knowledge.ingest_status serves to any of the
namespace's viewers by id; the decision rows are memory rows and are read inside the
request's scope, and the audit, which reads every user's rows, is not run under a scope
narrowed to one user or session. A section that cannot be read is named in `skipped`
and its fields stay null or empty; a store that is down fails the call, as any read does,
but a Postgres authority that does not answer is named in `skipped` and not asked again
in the call (when that is before or at the job comparison, the comparison names it under
its own section too).

Under the Postgres authority the document rows ClickHouse holds can trail the heads
Postgres commits: `skipped` counts the namespace's commits ClickHouse does not have yet
(owed and parked), and a listed document is kept only while `knowledge.get` serves it at
the version read (that read drops a head an older build purged, as `knowledge.get`
does). Either makes `listed_complete` false. The job rows can trail Postgres's jobs too:
`skipped` counts the compared jobs ClickHouse holds older or not at all
(`ingestions.projection`).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Collection, Mapping
from contextlib import nullcontext
from datetime import date, datetime
from typing import Any, cast

from server.core import pg
from server.core.datetimes import as_aware_utc, naive_utc_now, to_naive_utc_second
from server.core.diagnostics import private_work
from server.core.errors import BACKEND_NOT_NOW, ValidationError
from server.core.past_time import bound_time
from server.embedding import get_embedder
from server.identity.api.models_namespace_catalog import NamespaceAuditInput
from server.identity.app.namespace_audit import handle_namespace_audit
from server.identity.app.report_rules import RuleContract, RuleLog
from server.identity.app.request_scope import request_scope
from server.knowledge.api.models_anchors import DerivedFromOut
from server.knowledge.api.models_inspect import (
    AnchorTotals,
    ChunkModelCount,
    ChunkTotals,
    DecisionStage,
    DecisionTotals,
    DocumentChunks,
    DocumentCount,
    DocumentDecisions,
    DocumentFinding,
    DocumentRevision,
    DocumentTotals,
    ExtractionCoverage,
    ExtractionTotals,
    FailureClass,
    HiddenReasonCount,
    HiddenTextTotals,
    IngestFinding,
    IngestionTotals,
    IngestJob,
    InspectDocument,
    KnowledgeInspectInput,
    KnowledgeInspectOutput,
    MemoryFindingRef,
    PostingsState,
    RepoAnchorTotals,
    RepoPrecision,
    SourceJobs,
)
from server.knowledge.app import (
    copy_freshness,
    document_checks,
    document_rules,
    extractors,
    ingest_jobs,
    inspect_living,
    links_read,
    marks_read,
    source_access,
    source_publication,
    source_titles,
)
from server.knowledge.app.document_rules import ReaderDoc, text_owner_of
from server.knowledge.app.ingest_run import JOB_LEASE_S
from server.knowledge.domain import check_rules, hidden_text, mark_notes
from server.knowledge.domain import chunk_terms as terms
from server.knowledge.domain.check_rules import Key
from server.knowledge.domain.document_review import NO_RULES, ReviewRules
from server.knowledge.domain.ingest_states import OPEN_STATES
from server.knowledge.domain.mark_notes import ReaderVerdict
from server.knowledge.store import chunk_terms as chunk_terms_store
from server.knowledge.store import document_drafts, document_parses, pg_documents, pg_jobs
from server.knowledge.store import documents as documents_repo
from server.knowledge.store import inspect as store
from server.knowledge.store import past_time as past_store
from server.memory.app.query import document_decision_tally
from server.memory.app.search import pg_validation
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)

# `skipped` names the dashboard keys on (DocumentInspection.tsx `documentsMayBeShort`,
# `jobsMayBeOlder`): what a section read under the Postgres authority may miss.
DOCUMENTS_PROJECTION = "documents.projection"
LISTED_HEADS = "listed.heads"
INGESTIONS_PROJECTION = "ingestions.projection"
# The one `ingestions.projection` line the dashboard does not note: the comparison's bound.
JOBS_BOUNDED = f"{INGESTIONS_PROJECTION}: at most "
# Under Postgres, the open jobs with a cancel the job sections bind at most, and the
# `skipped` line that says when more carry one (`_Inspect.unprojected_jobs`).
CANCELS_PAGE = 1_000  # not a setting: a report's bound, said when reached
CANCELS_SECTION = "ingestions.cancels"

# The Postgres errors a report reads past, and what it says of each: a full pool of this
# process says no more about the namespace than an outage does.
_PG_NOT_NOW = (pg.PostgresUnavailableError, pg.PgPoolBusyError)
_NOT_ANSWERED = {
    pg.PostgresUnavailableError.code: "the Postgres authority did not answer",
    pg.PgPoolBusyError.code: "every Postgres connection of this process stayed in use",
}

SOURCE_OP = "knowledge.inspect"
# namespace.audit's checks on memory rows that may belong in documents.
MEMORY_FINDING_CODES = ("oversized_values", "episodic_blobs")

DECISIONS_DEFINITION = (
    "Live decisions in this namespace that cite a section of one of its documents, as "
    "decision extraction and decision recording write them, within what your token reads, "
    "by stage: decided, or proposed. Decisions written into another namespace (a "
    "repository's) are not counted."
)
# The exact names DECISIONS_DEFINITION says in words, for `refs`.
_DECISIONS_REFS = [
    "source_resource_id",
    "knowledge:<namespace>/<source_uri>#<section>",
    "loom decisions extract",
    "decision.record",
    "decision:proposed",
]

_RECENT = (
    "A document written in the last few seconds may not have every chunk yet; "
    "re-run before acting on a count of one."
)
# A document ingested from a file was cut from its extracted artifact: a text write
# (knowledge.upsert, loom rechunk) re-cuts its rendered text and clears its format,
# parser, coverage and ingestion, as knowledge.update_metadata refuses to.
_INGESTED = (
    " For a document ingested from a file, download its original, upload it again and "
    "ingest it: writing its text would turn it into a text document."
)
_INGESTED_REFS = [
    "ingested",
    "GET /v1/knowledge.download",
    "POST /v1/knowledge.upload",
    "knowledge.ingest",
]
_RECHUNK = "loom rechunk --org <org> --namespace <namespace> --source-uri <uri> --apply"
# The re-index is the reader's step and the rechunk command the operator's, and the remedy says so.
_REINDEX = (
    "For a text document, a metadata update with the re-index flag set, which needs no "
    "other change, cuts and embeds its stored text again under the server's model; the "
    "call takes the writer role. The rechunk command does the same and runs on the "
    "server host: ask the deployment's operator for it when the documents are too many "
    "to update one at a time."
)
_REINDEX_REFS = ["knowledge.update_metadata", "reindex", _RECHUNK]


# code: (contract, health column, detail, remedy, refs); a hit is a warning, a clean check
# info. `refs` are the exact ops, settings, commands, fields and error codes the text names
# in words.
_CHECKS: dict[str, tuple[RuleContract, str, str, str, list[str]]] = {
    "documents_without_chunks": (
        RuleContract("system_state", 1, uncertainty=_RECENT),
        "without_chunks",
        "Live documents with no live chunk: search cannot return them. A write that stored "
        "the document and not its chunks leaves one.",
        _REINDEX + _INGESTED,
        ["knowledge.search", *_REINDEX_REFS, *_INGESTED_REFS],
    ),
    "unembedded_chunks": (
        # No wire op writes a chunk without its vector, so a hit is never a write in flight.
        RuleContract("system_state", 1),
        "unembedded",
        "Live documents with a live chunk that has no vector: search does not return that chunk.",
        _REINDEX + _INGESTED,
        ["knowledge.search", *_REINDEX_REFS, *_INGESTED_REFS],
    ),
    "chunks_under_other_model": (
        RuleContract(
            "system_state",
            1,
            exceptions="A document with no live chunk at all is counted under Documents with no "
            "chunk.",
            uncertainty="A rolling change of the embedding model passes through this state.",
        ),
        "other_model",
        "Live documents whose live chunks were all embedded by a model other than this "
        "server's: search reads only the server's model, so it does not return them.",
        _REINDEX + _INGESTED,
        ["knowledge.search", "documents_without_chunks", *_REINDEX_REFS, *_INGESTED_REFS],
    ),
    "mixed_live_versions": (
        RuleContract(
            "usage_heuristic",
            1,
            uncertainty="A write passes through this state: it inserts the new version's "
            "chunks before it writes the document and retires the old ones. Under the "
            "ClickHouse authority a build one release behind keeps the earlier version when "
            "a document is added again at its source. Under the Postgres authority an older "
            "version whose retirement is still owed passes through it. An ingestion passes "
            "through this state when it publishes, and an insert whose outcome it could not "
            "confirm leaves both live until the job's next run.",
        ),
        "mixed_versions",
        "Live documents with live chunks of more than one version under the server's "
        "model. Search serves one of them: the newest version among the passages it ranked "
        "under the ClickHouse authority, the current one under the Postgres authority (a "
        "document written before heads excepted). Every write that stores a new version "
        "at a source retires the earlier one, so two live versions mean a write in flight, "
        "a write of an older build, or an insert whose outcome was not confirmed.",
        "Write a text document again at that source, by adding or replacing it: the write "
        "retires the older version (under the Postgres authority the delivery worker "
        "retires one still owed). For "
        "an ingested one, an ingestion of the source still at its publish stage settles "
        "this state on its next run (its status, by the id the ingestion returned, shows "
        "the stage); only when no ingestion of the source is open, upload its original "
        "again and ingest it.",
        [
            "knowledge.search",
            "knowledge.add",
            "source_uri",
            "knowledge.upsert",
            "knowledge.ingest",
            "knowledge.ingest_status",
            "ingested",
            "POST /v1/knowledge.upload",
        ],
    ),
}

# The finding on a namespace a search ranks from its chunks' text and not from its
# postings (`terms.text_ranking_reason`, the rule the search applies), and the rankable
# chunks above which it is reported: below it, a ranking from chunk text reads under
# 200 MB a search.
TEXT_RANKING = "lexical_ranks_from_text"
# not a setting: the rule's built-in threshold, which `rule_version` versions.
TEXT_RANKING_CHUNKS = 100_000
_TEXT_RANKING_CONTRACT = RuleContract(
    "system_state",
    1,
    exceptions="A namespace of 100,000 rankable chunks or fewer is not reported.",
    uncertainty="A namespace whose documents were written in the last minutes waits for "
    "the worker's next check. A search keeps the state for 30 s and the two counts for "
    "the time its corpus statistics are kept, so it can follow this report by that long.",
)
# What the finding says, by the reason a search ranks the namespace from text. The
# second names the block's two counts.
_TEXT_RANKING_COST = (
    "The scores are the same either way and the cost is not: each search of this "
    "namespace reads the text of every rankable chunk."
)
_TEXT_RANKING_DETAIL = {
    terms.TEXT_NOT_COMPLETE: "The postings of this namespace, the stored term counts of "
    "each chunk, are not complete, and it holds more than 100,000 rankable chunks. "
    "Lexical search ranks a namespace from its postings once they are complete and from "
    "chunk text until then. " + _TEXT_RANKING_COST,
    terms.TEXT_CHUNK_ROWS_SHORT: "The postings of this namespace, the stored term counts "
    "of each chunk, are complete, and it holds {chunk_rows:,} chunk rows for "
    "{rankable_chunks:,} rankable chunks. Lexical search ranks a complete namespace from "
    "its postings only while it holds a chunk row for each rankable chunk, and from "
    "chunk text otherwise. " + _TEXT_RANKING_COST,
}
_TEXT_RANKING_REMEDY = (
    "Wait for the worker that fills the postings: it writes the ones that are missing and "
    "checks the namespace, and this report's postings section says how far it is. If "
    "the namespace's postings stay incomplete or short of its chunks across checks, ask "
    "the deployment's operator for a postings reset. The reset is the operator's step "
    "and no operation requests one: the status command and the reset command run on the "
    "server host. A reset has the worker delete the namespace's postings and write them "
    "again; it touches no chunk, and searches of the namespace rank from chunk text "
    "until the worker has refilled it."
)
# The two commands are the operator's, and the remedy says so.
_TEXT_RANKING_REFS = [
    "knowledge.search",
    "postings.state",
    "postings.chunk_rows",
    "postings.rankable_chunks",
    "knowledge_chunk_terms",
    "loom lexical-postings-status --org <org>",
    "loom lexical-postings-reset --org <org> --namespace <namespace>",
]


# Where the remedies below send a caller for one job, and how a failed source is ingested
# again.
_STATUS = (
    " A job's status, read by its id (listed with this finding, and under a listed "
    "document's jobs), shows its stage and error code."
)
_STATUS_REFS = ["knowledge.ingest_status", "ingestion_ids", "jobs", "error_code"]
_REINGEST = (
    "upload the original again (an upload expires) and ingest it: a failed job does not run again"
)
_REINGEST_REFS = ["POST /v1/knowledge.upload", "knowledge.ingest"]

# code: (contract, detail, remedy, refs); a hit is a warning, a clean check info. The
# predicates are store.INGEST_CHECKS; extraction_incomplete reads the document rows'
# coverage.
_INGEST_CHECKS: dict[str, tuple[RuleContract, str, str, list[str]]] = {
    "ingest_backlog": (
        RuleContract(
            "system_state",
            1,
            exceptions="An open job whose last attempt failed for the extractor or for "
            "access is that finding's, not this one's.",
            uncertainty="A job queued seconds ago waits for the worker's next pass (longer "
            "when the worker was idle), and the worker runs one job at a time, one source's "
            "jobs in order: a young backlog is the queue working.",
        ),
        "Sources with an ingestion job waiting or running: queued, running within its "
        "lease, stalled past it (the worker stopped; a later pass runs it again from its "
        "first stage), put back to retry after a store or embedder outage (reported as "
        "retrying), or running again after any outage (it keeps the last attempt's error "
        "code until the run ends). A waiting job with a cancel requested is cancelled, not "
        "counted. Search serves the source's earlier revision, or nothing for a first "
        "ingestion, until it publishes.",
        "Wait for the worker: it runs while document ingestion is turned on (this report "
        "says whether it is on the server that answered), and it retries a store or "
        "embedder outage up to the attempt limit." + _STATUS + " Cancel a job that is not wanted.",
        [
            "knowledge.search",
            "knowledge.ingest",
            "LOOM_KNOWLEDGE_INGEST_ENABLED",
            "LOOM_KNOWLEDGE_INGEST_INTERVAL_SECONDS",
            "LOOM_KNOWLEDGE_INGEST_IDLE_INTERVAL_SECONDS",
            "LOOM_KNOWLEDGE_INGEST_MAX_ATTEMPTS",
            "pending",
            "processing",
            "ingestions.worker_enabled",
            "ingestions.stalled",
            "failure_class",
            "retrying",
            *_STATUS_REFS,
            "knowledge.ingest_cancel",
            "extractor_unavailable",
            "ingest_missing_access",
        ],
    ),
    "extractor_unavailable": (
        RuleContract(
            "system_state",
            1,
            uncertainty="An extractor that was down when the job ran may be up now; a job "
            "waiting to retry runs again by itself.",
        ),
        "Sources whose job failed, or waits to retry, because no extractor could take its "
        "format: none is configured or routed for it, or the one routed to it does not take "
        "the format, is unreachable, is slower than the server's extractor timeout, is "
        "failing, or answered with an artifact the extractor contract does not allow.",
        "Configure an extractor for the format (a default extractor for every format without "
        "a route of its own or for its media type, or a route for this one; this report says "
        "whether the server that answered has any extractor configured) and make sure it "
        "answers within the server's extractor timeout with an artifact the extractor "
        "contract allows; then, for a failed job, " + _REINGEST + "." + _STATUS,
        [
            "LOOM_DOCUMENT_EXTRACTOR_URL",
            "LOOM_DOCUMENT_EXTRACTORS_JSON",
            "LOOM_DOCUMENT_EXTRACTOR_TIMEOUT_S",
            "ingestions.extractor_configured",
            "pending",
            "format_unavailable",
            "invalid_artifact",
            *_REINGEST_REFS,
            *_STATUS_REFS,
        ],
    ),
    "ingest_missing_access": (
        RuleContract("system_state", 1),
        "Sources whose job failed, or waits to retry, on access: the stored original could "
        "not be read, or the extractor refused the server's credential (it answered 401, "
        "403 or 407).",
        "For a refused credential, set the token the extractor expects (one token for every "
        "extractor, or one per extractor URL); for an original that could not be read, "
        + _REINGEST
        + "."
        + _STATUS,
        [
            "LOOM_DOCUMENT_EXTRACTOR_TOKEN",
            "LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON",
            "original_gone",
            *_REINGEST_REFS,
            *_STATUS_REFS,
        ],
    ),
    "ingest_content_rejected": (
        RuleContract(
            "contract_violation",
            1,
            exceptions="A job that published an incomplete extraction, as allowed, is counted "
            "under Extraction incomplete.",
        ),
        "Sources whose job failed on the file itself: the extractor refused it (a format "
        "that does not match, a bad encoding, a corrupt, unsupported or too large file, "
        "...), or the server refused what it made of it (an incomplete extraction not "
        "allowed to publish, no text, or more chunks than the server's limit, which is "
        "reported as too large as well). When a resource limit stopped it, the extractor "
        "passed its own memory or output limit, or its artifact was over the server's size "
        "cap. Search serves the source's earlier "
        "revision, if it has one.",
        "Read the job's error code in its status; fix the file or its options (format, "
        "encoding, SQL dialect), allow an incomplete extraction to publish, "
        "or raise the limit it passed: the extractor's own memory or output limit (set on "
        "the extractor service), the server's artifact size cap, or the server's chunk "
        "limit; then " + _REINGEST + ".",
        [
            "knowledge.search",
            "knowledge.ingest_status",
            "error_code",
            "format",
            "format_mismatch",
            "encoding",
            "corrupt",
            "unsupported_format",
            "too_large",
            "incomplete_extraction",
            "no_text",
            "resource_limit",
            "sql_dialect",
            "allow_partial",
            "extraction_incomplete",
            "LOOM_EXTRACTOR_MEMORY_MB",
            "LOOM_EXTRACTOR_MAX_ARTIFACT_BYTES",
            "LOOM_DOCUMENT_EXTRACTOR_MAX_ARTIFACT_BYTES",
            "settings.set knowledge_ingest_max_chunks",
            *_REINGEST_REFS,
        ],
    ),
    "ingest_failed_on_server": (
        RuleContract(
            "system_state",
            1,
            exceptions="An outage of the extractor, or a credential it refused, is that finding's.",
        ),
        "Sources whose job failed on the server's side: a store or embedder outage that used "
        "up the attempt limit, or runs cut off before they finished (a pass past its time "
        "limit, a process that stopped), both reported as retries exhausted; or a server "
        "defect, reported as internal. Neither the file nor the extractor is known to be at "
        "fault.",
        "Once the store and embedder answer (or, for runs cut off, with the pass time limit "
        "above the server's extractor timeout plus the source's embedding), " + _REINGEST + ". For "
        "a server defect, the server log names the job's id with its traceback." + _STATUS,
        [
            "LOOM_KNOWLEDGE_INGEST_MAX_ATTEMPTS",
            "LOOM_KNOWLEDGE_INGEST_MAX_PASS_SECONDS",
            "LOOM_DOCUMENT_EXTRACTOR_TIMEOUT_S",
            "retries_exhausted",
            "internal",
            *_REINGEST_REFS,
            *_STATUS_REFS,
            "extractor_unavailable",
            "ingest_missing_access",
        ],
    ),
    "extraction_incomplete": (
        RuleContract(
            "usage_heuristic",
            1,
            uncertainty="An extractor that does not handle a construct loses it as a file "
            "that breaks its format does; another extractor may keep it.",
        ),
        "Live documents ingested without all of their source: a unit not extracted or "
        "failed, or a capability lost (SQL structure, exact keys, section paths, ...). "
        "Search serves what was extracted.",
        "Read a listed document's extraction (what it lost and how many units it did not "
        "extract); fix the source, or route its format to an extractor that keeps it, "
        "and " + _REINGEST + ".",
        [
            "knowledge.search",
            "extraction",
            "extraction.lost",
            "sql_structure",
            "exact_keys",
            "section_path",
            "LOOM_DOCUMENT_EXTRACTORS_JSON",
            *_REINGEST_REFS,
        ],
    ),
}


def _job(row: dict[str, Any], prefix: str) -> IngestJob:
    """The job whose fields carry `prefix` (`latest_` or `open_`)."""
    f = {k[len(prefix) :]: v for k, v in row.items() if k.startswith(prefix)}
    state = str(f["state"])
    ended = state not in OPEN_STATES
    return IngestJob(
        ingestion_id=str(f["ingestion_id"]),
        state=state,
        stage=str(f["stage"]),
        attempts=int(f["attempts"]),
        error_code=str(f["error_code"]),
        failure_class=cast("FailureClass", str(f["failure_class"])),
        queued_at=f["queued_at"],
        updated_at=f["updated_at"],
        ended_at=f["updated_at"] if ended else None,
        next_attempt_at=f["next_attempt_at"] if state == "pending" else None,
        stalled=bool(int(f["stalled"])),
    )


def _source_jobs(row: dict[str, Any]) -> SourceJobs:
    latest = _job(row, "latest_")
    open_jobs = int(row["open_jobs"])
    current = _job(row, "open_") if open_jobs else latest
    return SourceJobs(
        source_uri=str(row["source_uri"]),
        jobs=int(row["jobs"]),
        open_jobs=open_jobs,
        open_ingestion_id=current.ingestion_id if open_jobs else "",
        latest=latest,
        current=current,
        replaced=bool(int(row["replaced"])),
    )


def _extraction(row: dict[str, Any]) -> ExtractionCoverage | None:
    if not int(row["has_coverage"]):
        return None
    total, extracted, failed = (
        int(row["cov_total"]),
        int(row["cov_extracted"]),
        int(row["cov_failed"]),
    )
    lost = [str(c) for c in row["cov_lost"]]
    return ExtractionCoverage(
        unit=str(row["cov_unit"]),
        total=total,
        extracted=extracted,
        failed=failed,
        lost=lost,
        complete=extracted >= total and not failed and not lost,
    )


def _counts(groups: list[dict[str, Any]], key: str) -> list[DocumentCount]:
    totals: dict[str, list[int]] = {}
    for g in groups:
        t = totals.setdefault(str(g[key]), [0, 0])
        t[0] += int(g["live"])
        t[1] += int(g["deleted"])
    return [
        DocumentCount(name=name, live=live, deleted=deleted)
        for name, (live, deleted) in sorted(
            totals.items(), key=lambda kv: (-kv[1][0], -kv[1][1], kv[0])
        )
    ]


_STAGE_COUNTS = ("total", "confirmed", "source_changed", "outcome_known")


def _stage(rows: list[dict[str, Any]]) -> DecisionStage:
    total, confirmed, changed, known = (sum(int(r[k]) for r in rows) for k in _STAGE_COUNTS)
    return DecisionStage(
        total=total,
        confirmed=confirmed,
        unconfirmed=total - confirmed,
        source_changed=changed,
        outcome_known=known,
    )


def _decisions(rows: list[dict[str, Any]]) -> DocumentDecisions:
    """The rows (one per stage, or none) folded into decided and proposed counts."""
    return DocumentDecisions(
        decided=_stage([r for r in rows if not int(r["proposed"])]),
        proposed=_stage([r for r in rows if int(r["proposed"])]),
    )


class _Inspect:
    def __init__(self, inp: KnowledgeInspectInput) -> None:
        self.inp = inp
        self.skipped: list[str] = []
        self.rules = RuleLog()
        # Under Postgres, False once the document sections or the listing may miss what the
        # authority committed: unpublished commits, an outage, a dropped listed row or a
        # listing that could not be checked.
        self.documents_whole = True
        self.pg_not_answered = ""
        # The open jobs with a cancel the job sections bind, read from Postgres with the job
        # comparison (none when it failed); None under ClickHouse, whose sections read
        # loom.knowledge_ingest_cancels.
        self.cancels: list[str] | None = [] if pg.enabled() else None
        self._withheld: copy_freshness.Withheld | None = None
        # repository id -> its flag precision, once the document check judged it
        self.precision: dict[str, RepoPrecision] = {}
        # the namespaces holding or seeing marks of each repository: the flag precision
        # and the repository totals both read them
        self.mark_namespaces = marks_read.MarkNamespaces(inp.org, op=SOURCE_OP)
        self._review_rules: asyncio.Task[Mapping[str, ReviewRules]] | None = None

    async def withheld(self) -> copy_freshness.Withheld:
        """The namespace's sources past the withhold bound, read once for the inspection."""
        if self._withheld is None:
            self._withheld = await copy_freshness.withheld(self.inp.org, [self.inp.namespace])
        return self._withheld

    def review_rules(self) -> asyncio.Task[Mapping[str, ReviewRules]]:
        """The namespace's review rules for the caller (`inspect_living.agent_rules`): one
        read for the inspection, started by the first section that asks and shared by the
        others."""
        if self._review_rules is None:
            i = self.inp
            self._review_rules = asyncio.create_task(inspect_living.agent_rules(i.org, i.namespace))
        return self._review_rules

    def close(self) -> None:
        """End the report's shared reads: a section that failed may have left the rules
        read unawaited, and no read outlives the report."""
        if self._review_rules is not None:
            self._review_rules.cancel()  # a no-op once read

    async def hides(self, source_uri: str) -> bool:
        """Whether the inspection names no document at the address: a copy of an
        assigned source nobody verified within the bound. Its totals count what is
        stored, so they count such a copy."""
        return (await self.withheld()).hides(self.inp.namespace, source_uri)

    async def named(self, uris: list[str]) -> list[str]:
        """`uris` in order, without the addresses `hides` leaves out."""
        return [uri for uri in uris if not await self.hides(uri)]

    async def guarded[T](self, section: str, read: Callable[[], Awaitable[T]], default: T) -> T:
        """One section's read; a failure lands in `skipped` and the default stands. A
        store that is down or overloaded fails the call; a Postgres authority that cannot
        answer (`_PG_NOT_NOW`) is a section's failure."""
        try:
            return await read()
        except Exception as exc:  # a read-only report; one section must not sink the rest
            if isinstance(exc, BACKEND_NOT_NOW) and not isinstance(exc, _PG_NOT_NOW):
                raise
            degradations.partial(
                "knowledge", "inspect_section_skipped", f"{section}: {type(exc).__name__}"
            )
            log.warning("knowledge.inspect %s skipped: %s", section, exc)
            self.skipped.append(f"{section}: {type(exc).__name__}")
            return default

    async def unpublished(self) -> None:
        """Under Postgres, the namespace's document commits ClickHouse does not have yet:
        the document sections read ClickHouse, so they may miss them, and `skipped` says
        how many. A Postgres that cannot answer is said the same way."""
        if not pg.enabled():
            return
        i = self.inp
        try:
            owed, parked = await pg_documents.unpublished(i.org, i.namespace)
        except _PG_NOT_NOW as e:
            self.down(e.code)
            return
        if owed or parked:
            self.documents_whole = False
            self.skipped.append(
                f"{DOCUMENTS_PROJECTION}: {owed + parked} document commit(s) whose "
                f"publication to ClickHouse has not finished, {parked} of them parked after "
                "LOOM_PG_DELIVERY_MAX_ATTEMPTS refusals; the document sections may miss "
                "them or still count older versions"
            )

    async def unprojected_jobs(self) -> None:
        """Under Postgres, the namespace's jobs whose latest version ClickHouse does not
        hold: the ingestion sections and the listed jobs read ClickHouse, so they may show
        an older state, and `skipped` says how many, or that nothing was compared. Read with
        them, the open jobs with a cancel (at most `CANCELS_PAGE`) that those sections bind
        where the ClickHouse authority reads its cancels table."""
        if not pg.enabled():
            return
        if self.pg_not_answered:
            self.jobs_not_compared(self.pg_not_answered)
            return
        i = self.inp
        # Not `guarded`: an outage is `down()`, said once and not asked again.
        try:
            behind, more = await ingest_jobs.unprojected(i.org, i.namespace)
            cancels, more_cancels = await pg_jobs.cancelled_open(i.org, i.namespace, CANCELS_PAGE)
        except _PG_NOT_NOW as e:
            self.down(e.code)
            self.jobs_not_compared(e.code)
            return
        except BACKEND_NOT_NOW:
            raise
        except Exception as exc:  # noqa: BLE001 — a read-only report; the job sections stand as read
            degradations.partial("knowledge", "ingestion_jobs_uncompared", exc)
            log.warning("knowledge.inspect %s skipped: %s", INGESTIONS_PROJECTION, exc)
            self.jobs_not_compared(type(exc).__name__)
            return
        self.cancels = cancels
        if behind:
            self.skipped.append(
                f"{INGESTIONS_PROJECTION}: {behind} ingestion job(s) whose latest state "
                "ClickHouse does not hold (an ended one's until it expires); the ingestion "
                "sections and the listed jobs may miss them or show an older state"
            )
        if more:
            self.skipped.append(
                f"{JOBS_BOUNDED}{ingest_jobs.UNPROJECTED_PAGE} open jobs and at most "
                f"{ingest_jobs.UNPROJECTED_PAGE} of the most recently saved non-pending ones "
                "were compared with ClickHouse"
            )
        if more_cancels:
            self.skipped.append(
                f"{CANCELS_SECTION}: more than {CANCELS_PAGE} open jobs carry a cancel; the "
                "ingestion sections and the listed jobs show the other cancelled jobs as pending"
            )

    def jobs_not_compared(self, reason: str) -> None:
        self.skipped.append(
            f"{INGESTIONS_PROJECTION}: {reason}: the jobs were not compared with ClickHouse's "
            "copy; the ingestion sections and the listed jobs may miss jobs or show an older "
            "state"
        )

    def down(self, code: str) -> None:
        """The Postgres authority could not answer (`code`): said, and not asked again in
        this call (every later Postgres read of the report reads `pg_not_answered`)."""
        self.documents_whole = False
        self.pg_not_answered = code
        self.skipped.append(
            f"{DOCUMENTS_PROJECTION}: {code}: {_NOT_ANSWERED[code]}; the document sections "
            "and the memory sections read what ClickHouse holds, which may miss committed "
            "writes"
        )

    async def documents(self) -> DocumentTotals:
        i = self.inp
        out = DocumentTotals()
        groups = await self.guarded(
            "documents", lambda: store.document_groups(i.org, i.namespace), None
        )
        if groups is not None:
            if len(groups) > store.MAX_GROUPS:
                groups = groups[: store.MAX_GROUPS]
                self.skipped.append(
                    f"documents: more than {store.MAX_GROUPS} format and scheme pairs; "
                    "the counts cover the first"
                )
            else:
                out.live = sum(int(g["live"]) for g in groups)
                out.deleted = sum(int(g["deleted"]) for g in groups)
                out.earlier_revisions = sum(int(g["earlier_revisions"]) for g in groups)
                out.unnumbered = sum(int(g["unnumbered"]) for g in groups)
            out.by_format = _counts(groups, "doc_format")
            out.by_source_scheme = _counts(groups, "source_scheme")
            newest = [g["newest"] for g in groups if int(g["live"]) > 0]
            out.newest_ingested_at = max(newest) if newest else None
        out.retired_versions = await self.guarded(
            "documents.retired_versions",
            lambda: store.retired_versions(i.org, i.namespace),
            None,
        )
        return out

    async def chunks(self, model: str) -> ChunkTotals:
        i = self.inp
        out = ChunkTotals(embedder_model=model)
        rows = await self.guarded("chunks", lambda: store.chunk_models(i.org, i.namespace), None)
        if rows is not None:
            out.by_model = [
                ChunkModelCount(
                    model=str(r["model"]), live=int(r["live"]), embedded=int(r["embedded"])
                )
                for r in rows
            ]
            out.live = sum(m.live for m in out.by_model)
            out.unembedded = sum(m.live - m.embedded for m in out.by_model)
            out.searchable = sum(m.embedded for m in out.by_model if m.model == model)
        return out

    async def postings(self, model: str) -> tuple[PostingsState | None, DocumentFinding | None]:
        """The state of the namespace's postings with its counts, and the finding on a
        namespace above `TEXT_RANKING_CHUNKS` rankable chunks that a search ranks from
        its text: one whose postings are not complete, or are complete with fewer chunk
        rows than rankable chunks. The rule is the search's own
        (`terms.text_ranking_reason`) over the state and the counts read now, where a
        search keeps both for a while. A namespace that holds neither a chunk nor a
        state row reads `none` with zero counts."""
        i = self.inp
        rows = await self.guarded(
            "postings",
            lambda: chunk_terms_store.postings(i.org, i.namespace, model=model),
            None,
        )
        if rows is None:
            self.rules.skip(TEXT_RANKING, "the postings read failed")
            return None, None
        self.rules.ran(TEXT_RANKING)
        if not rows:
            return PostingsState(), None
        row = rows[0]
        checked, reset = row["checked_at"], row["reset_requested_at"]
        out = PostingsState(
            state=row["state"],
            chunk_rows=int(row["chunk_rows"]),
            rankable_chunks=int(row["rankable_chunks"]),
            checked_at=as_aware_utc(checked) if checked else None,
            filled_by_last_check=int(row["filled_by_last_check"]),
            orphans_found_by_last_check=int(row["orphans_found_by_last_check"]),
            reset_requested_at=as_aware_utc(reset) if reset else None,
        )
        reason = terms.text_ranking_reason(
            out.state, rankable=out.rankable_chunks, chunk_rows=out.chunk_rows
        )
        if reason is None or out.rankable_chunks <= TEXT_RANKING_CHUNKS:
            return out, None
        contract = _TEXT_RANKING_CONTRACT
        return out, DocumentFinding(
            code=TEXT_RANKING,
            kind=contract.kind,
            rule_version=contract.version,
            source_op=SOURCE_OP,
            severity="info",
            count=out.rankable_chunks,
            population=out.rankable_chunks,
            share=1.0,
            sample_limit=i.sample_limit,
            # It names no document: the count is of chunks.
            samples_complete=False,
            detail=_TEXT_RANKING_DETAIL[reason].format(
                chunk_rows=out.chunk_rows, rankable_chunks=out.rankable_chunks
            ),
            remedy=_TEXT_RANKING_REMEDY,
            refs=_TEXT_RANKING_REFS,
            exceptions=contract.exceptions,
            uncertainty=contract.uncertainty,
        )

    async def findings(self, model: str) -> list[DocumentFinding]:
        i = self.inp
        health = await self.guarded(
            "findings", lambda: store.chunk_health(i.org, i.namespace, model), None
        )
        if health is None:
            for code in _CHECKS:
                self.rules.skip(code, "the chunk read failed")
            return []
        population = int(health["live_docs"])
        out: list[DocumentFinding] = []
        for code, (contract, column, detail, remedy, refs) in _CHECKS.items():
            count = int(health[column])
            samples = (await self.named([str(u) for u in health[f"{column}_uris"]]))[
                : i.sample_limit
            ]
            ingested = int(health[f"{column}_ingested"])
            ingested_uris = await self.named([str(u) for u in health[f"{column}_ingested_uris"]])
            out.append(
                DocumentFinding(
                    code=code,
                    kind=contract.kind,
                    rule_version=contract.version,
                    source_op=SOURCE_OP,
                    severity="warning" if count else "info",
                    count=count,
                    population=population,
                    share=count / population if population else 0.0,
                    sample_limit=i.sample_limit,
                    samples=samples,
                    samples_complete=len(samples) >= count,
                    ingested=ingested,
                    ingested_samples=ingested_uris[: i.sample_limit],
                    detail=detail,
                    remedy=remedy,
                    refs=refs,
                    exceptions=contract.exceptions,
                    uncertainty=contract.uncertainty,
                )
            )
            self.rules.ran(code)
        return out

    def _finding(
        self,
        code: str,
        count: int,
        population: int,
        samples: list[tuple[str, str]],
        without_document: int = 0,
    ) -> IngestFinding:
        contract, detail, remedy, refs = _INGEST_CHECKS[code]
        cut = samples[: self.inp.sample_limit]
        self.rules.ran(code)
        return IngestFinding(
            code=code,
            kind=contract.kind,
            rule_version=contract.version,
            source_op=SOURCE_OP,
            severity="warning" if count else "info",
            count=count,
            population=population,
            share=min(count / population, 1.0) if population else 0.0,
            sample_limit=self.inp.sample_limit,
            samples=[uri for uri, _ in cut],
            ingestion_ids=[job for _, job in cut if job],
            samples_complete=len(cut) >= count,
            without_document=without_document,
            detail=detail,
            remedy=remedy,
            refs=refs,
            exceptions=contract.exceptions,
            uncertainty=contract.uncertainty,
        )

    async def document_checks(
        self,
        *,
        codes: Collection[str] = check_rules.CODES,
        after: Key | None = None,
        full: bool = False,
    ) -> list[DocumentFinding]:
        """The document check's findings on `codes`, over the namespace or the one document
        `source_uri` names, the places of a single code resumed after `after`; `full` (the
        report of one finding) widens the near-duplicate rule's bound. A failed read skips
        every code."""
        i = self.inp
        result = await self.guarded(
            "document_checks",
            lambda: document_checks.run_checks(
                i.org,
                i.namespace,
                codes=codes,
                sample_limit=i.sample_limit,
                hides=self.hides,
                mark_namespaces=self.mark_namespaces,
                source_uri=i.source_uri,
                after=after,
                budgets=check_rules.Budgets(i.document_budget_bytes, i.section_budget_bytes),
                full=full,
            ),
            None,
        )
        if result is None:
            for code in codes:
                self.rules.skip(code, "the document check read failed")
            return []
        for code in result.rules_run:
            self.rules.ran(code)
        for code, reason in result.rules_skipped.items():
            self.rules.skip(code, reason)
        for code, reason in result.inapplicable.items():
            self.rules.not_applicable(code, reason)
        self.skipped.extend(result.skipped)
        self.precision = result.precision
        return result.findings

    def copies(self, codes: Collection[str]) -> list[DocumentFinding]:
        """Skip the document check of a namespace whose documents are copies served per
        reader: its stored rows say nothing a reader may be told."""
        for code in codes:
            self.rules.skip(code, _COPIES)
        self.skipped.append(f"document_checks: {_COPIES}")
        return []

    async def ingestions(self) -> tuple[IngestionTotals, list[IngestFinding]]:
        i = self.inp
        out = IngestionTotals(
            worker_enabled=settings.knowledge_ingest_enabled,
            extractor_configured=await self.guarded(
                "ingestions.extractor_configured", _extractor_configured, None
            ),
        )
        health = await self.guarded(
            "ingestions",
            lambda: store.ingestion_health(
                i.org, i.namespace, lease_s=JOB_LEASE_S, cancels=self.cancels
            ),
            None,
        )
        findings: list[IngestFinding] = []
        if health is None:
            for code in store.INGEST_CHECKS:
                self.rules.skip(code, "the job read failed")
        else:
            out.sources = int(health["sources"])
            out.without_document = int(health["without_document"])
            out.replaced = int(health["replaced"])
            out.pending, out.processing, out.stalled = (
                int(health[k]) for k in ("pending", "processing", "stalled")
            )
            out.ready, out.partial, out.failed, out.cancelled = (
                int(health[k]) for k in ("ready", "partial", "failed", "cancelled")
            )
            if int(health["open_jobs"]):
                out.oldest_open_queued_at = health["oldest_open_queued_at"]
            for code in store.INGEST_CHECKS:
                findings.append(
                    self._finding(
                        code,
                        int(health[code]),
                        out.sources,
                        [
                            (str(u), str(j))
                            for u, j in health[f"{code}_samples"]
                            if not await self.hides(str(u))
                        ],
                        int(health[f"{code}_without_document"]),
                    )
                )
        if i.sample_limit and out.without_document:
            rows = await self.guarded(
                "ingestions.without_document",
                lambda: store.sources_without_document(
                    i.org,
                    i.namespace,
                    limit=i.sample_limit,
                    lease_s=JOB_LEASE_S,
                    cancels=self.cancels,
                ),
                None,
            )
            out.without_document_listed = [
                _source_jobs(r) for r in rows or [] if not await self.hides(str(r["source_uri"]))
            ]
        return out, findings

    async def extraction(self) -> tuple[ExtractionTotals, IngestFinding | None]:
        i = self.inp
        out = ExtractionTotals()
        code = "extraction_incomplete"
        health = await self.guarded(
            "extraction", lambda: store.extraction_health(i.org, i.namespace), None
        )
        if health is None:
            self.rules.skip(code, "the coverage read failed")
            return out, None
        out.documents, out.incomplete = int(health["documents"]), int(health["incomplete"])
        names, counts = list(health["lost_names"]), list(health["lost_counts"])
        if len(names) > store.MAX_GROUPS:
            names, counts = names[: store.MAX_GROUPS], counts[: store.MAX_GROUPS]
            self.skipped.append(
                f"extraction: more than {store.MAX_GROUPS} lost capabilities; the counts "
                "cover the first"
            )
        out.lost = [
            DocumentCount(name=str(n), live=int(c), deleted=0)
            for n, c in zip(names, counts, strict=True)
        ]
        uris = [(u, "") for u in await self.named([str(u) for u in health["incomplete_uris"]])]
        return out, self._finding(code, out.incomplete, out.documents, uris)

    async def hidden_text(self) -> HiddenTextTotals:
        """The namespace's hidden-text totals: a failed read leaves its counts null and
        names it in `skipped`; samples name only the documents the reader may see."""
        i = self.inp
        out = HiddenTextTotals(extractors_without=list(extractors.hidden_text_missing() or ()))
        health = await self.guarded(
            "hidden_text", lambda: store.hidden_text_health(i.org, i.namespace), None
        )
        if health is not None:
            out.checkable, out.holding = int(health["checkable"]), int(health["holding"])
            out.not_checked = int(health["not_checked"])
            out.not_checked_no_original = int(health["not_checked_no_original"])
            out.new_since_review = int(health["new_since_review"])
            n = i.sample_limit
            out.not_checked_listed = (await self.named(list(health["not_checked_uris"])))[:n]
            out.no_original_listed = (await self.named(list(health["no_original_uris"])))[:n]
        none: list[dict[str, Any]] = []
        reasons = await self.guarded(
            "hidden_text.by_reason", lambda: store.hidden_text_by_reason(i.org, i.namespace), none
        )
        out.by_reason = [
            HiddenReasonCount(
                reason=str(r["reason"]),
                label=hidden_text.label(str(r["reason"])),
                excluded=str(r["reason"]) not in hidden_text.LABELLED_ONLY,
                documents=int(r["documents"]),
                samples=(await self.named([str(u) for u in r["samples"]]))[: i.sample_limit],
            )
            for r in reasons
        ]
        return out

    async def listed(self, model: str) -> list[InspectDocument]:
        i = self.inp
        if not i.sample_limit:
            return []
        # The statement leaves the withheld copies out, so they take no place of the page.
        held = await self.withheld()
        rows = await self.guarded(
            "listed",
            lambda: store.newest_documents(
                i.org, i.namespace, limit=i.sample_limit, exclude=held.sql
            ),
            None,
        )
        if not rows:
            return []
        rows = await self.served(rows)
        if not rows:
            return []
        uris = [str(r["source_uri"]) for r in rows]
        # Without the server's model, nothing says which chunks search reads.
        chunks = (
            await self.guarded(
                "listed.chunks",
                lambda: store.document_chunks(i.org, i.namespace, uris, model),
                None,
            )
            if model
            else None
        )
        by_uri = {str(c["source_uri"]): c for c in chunks or []}
        retired = await self.guarded(
            "listed.retired_versions",
            lambda: store.document_retired_versions(i.org, i.namespace, uris),
            None,
        )
        jobs = await self.guarded(
            "listed.jobs",
            lambda: store.source_jobs(
                i.org, i.namespace, uris, lease_s=JOB_LEASE_S, cancels=self.cancels
            ),
            None,
        )
        jobs_by_uri = {str(j["source_uri"]): _source_jobs(j) for j in jobs or []}
        out = []
        for r in rows:
            uri = str(r["source_uri"])
            c = by_uri.get(uri)
            doc = InspectDocument(
                source_uri=uri,
                title=str(r["title"]),
                format=str(r["doc_format"]),
                source_scheme=str(r["source_scheme"]),
                version=int(r["version"]),
                revision=int(r["revision"]),
                ingestion_id=str(r["ingestion_id"]),
                ingested_at=r["ingested_at"],
                retired_versions=None if retired is None else retired.get(uri, 0),
                extraction=_extraction(r),
                jobs=jobs_by_uri.get(uri),
            )
            if chunks is not None:
                doc.chunks = _document_chunks(c)
            out.append(doc)
        await asyncio.gather(self.revisions(out), self.links(out))
        return out

    async def living(
        self, listed: list[InspectDocument], today: date
    ) -> tuple[AnchorTotals, list[RepoAnchorTotals]]:
        """The namespace's anchors and open marks, the repositories its documents describe
        that the caller reads, and the listed documents' anchors and marks, read
        concurrently. The repositories the namespace's records are scoped to are read once
        for the first two, so a failed read lands in each one's `skipped`."""
        i = self.inp
        scope = asyncio.create_task(document_parses.repos_of_namespaces(i.org, [i.namespace]))

        async def anchors() -> AnchorTotals:
            return await inspect_living.anchor_totals(i.org, i.namespace, await scope)

        async def repositories() -> list[RepoAnchorTotals]:
            return await inspect_living.repositories(
                i.org, await scope, today, self.mark_namespaces
            )

        try:
            totals, repos, _ = await asyncio.gather(
                self.guarded("anchors", anchors, AnchorTotals()),
                self.guarded("repositories", repositories, list[RepoAnchorTotals]()),
                self.document_living(listed),
            )
        finally:
            scope.cancel()  # a no-op once read; else no read outlives the report
        return totals, repos

    async def document_living(self, listed: list[InspectDocument]) -> None:
        """Set the listed documents' anchors and marks; a failed read leaves them null.
        Filters `listed` through the cached withhold bound before the read, as every
        reader of the document store does (`one` and `listed` already left those copies
        out)."""
        i = self.inp
        shown = set(await self.named([d.source_uri for d in listed]))
        docs = [d for d in listed if d.source_uri in shown]
        await self.guarded(
            "listed.anchors_and_marks",
            lambda: inspect_living.document_living(i.org, i.namespace, docs, self.review_rules),
            None,
        )

    async def revisions(self, listed: list[InspectDocument]) -> None:
        """Set each listed document's `revisions`: its ingestions, newest first, at most
        `REVISIONS_LISTED`, each with when it was retired. A failed read leaves them
        null, and a document that has more is counted in `skipped`."""
        i = self.inp
        uris = [d.source_uri for d in listed]

        async def read() -> tuple[
            list[dict[str, Any]], dict[tuple[str, int], Any], dict[tuple[str, int], tuple[str, str]]
        ]:
            rows = await past_store.document_ingestions(i.org, i.namespace, uris)
            retired = await past_store.retirements(i.org, i.namespace, uris)
            # The live revision's note from its row; earlier ones from the drafts kept.
            published, head = await asyncio.gather(
                document_drafts.published_notes(i.org, i.namespace, uris),
                store.head_notes(i.org, i.namespace, uris),
            )
            return rows, retired, published | head

        found = await self.guarded("revisions", read, None)
        if found is None:
            return
        rows, retired, notes = found
        cut = 0
        for doc in listed:
            own = [r for r in rows if str(r["source_uri"]) == doc.source_uri]
            cut += len(own) > past_store.REVISIONS_LISTED
            doc.revisions = [
                DocumentRevision(
                    doc_version=int(r["doc_version"]),
                    revision=int(r["revision"]),
                    recorded_at=bound_time(int(r["doc_version"])),
                    retired_at=(
                        None
                        if (at := retired.get((doc.source_uri, int(r["doc_version"])))) is None
                        else as_aware_utc(at)
                    ),
                    passages=int(r["passages"]),
                    **_revision_note(notes, doc.source_uri, int(r["revision"])),
                )
                for r in own[: past_store.REVISIONS_LISTED]
            ]
        if cut:
            self.skipped.append(
                f"revisions: cut at {past_store.REVISIONS_LISTED} for {cut} documents"
            )

    async def links(self, listed: list[InspectDocument]) -> None:
        """Set each listed document's `derived_from`, as `knowledge.get` serves it, and
        `derived_into`; a failed read leaves them null."""
        i = self.inp
        keys = [(i.namespace, d.source_uri) for d in listed]

        async def read() -> tuple[
            dict[links_read.Key, list[DerivedFromOut]], dict[links_read.Key, links_read.Into]
        ]:
            return await asyncio.gather(
                links_read.derived_from(i.org, keys), links_read.derived_into(i.org, keys)
            )

        found = await self.guarded("links", read, None)
        if found is None:
            return
        sources, into = found
        for doc, key in zip(listed, keys, strict=True):
            doc.derived_from = sources[key]
            doc.derived_into, doc.derived_into_more = into[key]

    async def one(self) -> list[InspectDocument]:
        """The one document the request names, live or deleted, with its revisions, its
        mark history and its anchors and marks; none for a withheld copy, which is not
        read."""
        i = self.inp
        if await self.hides(i.source_uri):
            return []
        rows = await self.guarded(
            "listed", lambda: store.one_document(i.org, i.namespace, i.source_uri), None
        )
        if not rows:
            return []
        r = rows[0]
        doc = InspectDocument(
            source_uri=str(r["source_uri"]),
            title=str(r["title"]),
            format=str(r["doc_format"]),
            source_scheme=str(r["source_scheme"]),
            version=int(r["version"]),
            revision=int(r["revision"]),
            ingestion_id=str(r["ingestion_id"]),
            ingested_at=r["ingested_at"],
            extraction=_extraction(r),
            deleted_at=None if r["superseded_at"] is None else as_aware_utc(r["superseded_at"]),
        )
        await asyncio.gather(
            self.revisions([doc]),
            self.guarded("stale_history", lambda: self.history(doc), None),
            self.document_living([doc]),
            self.links([doc]),
        )
        return [doc]

    async def history(self, doc: InspectDocument) -> None:
        """Set `doc`'s `stale_history`: every episode of its marks, open and closed, newest
        first, at most `HISTORY_MAX`, as the caller may read them."""
        # not served: the row's owner alone
        i = self.inp
        key = (i.namespace, i.source_uri)
        page = await marks_read.marks_for(
            i.org, [key], tracking=False, history=True, replaced_by=True
        )
        served = marks_read.served(page)[key]
        row = None
        if any(m.closed is None for m in served.marks):
            # only an open episode's note names where its text is fixed and who may fix it
            row = await documents_repo.get_one(
                i.org, i.namespace, i.source_uri, include_superseded=True
            )
        owner = text_owner_of(row, uri=i.source_uri)
        verdict: ReaderVerdict = "publish"
        if row is not None:
            rules = await self.review_rules()
            verdict = document_rules.reader_verdict(
                ReaderDoc(*key, owner.kind, row.protected_by),
                rules.get(i.namespace, NO_RULES),
                actor=document_rules.review_actor(),
            )
        mode = mark_notes.write_mode(owner, verdict)
        outs = marks_read.mark_outs(served, owner=owner, mode=mode)
        outs.sort(key=lambda m: (m.since, m.mark_id), reverse=True)
        doc.stale_history = outs[: marks_read.HISTORY_MAX]
        doc.stale_history_more = len(outs) > marks_read.HISTORY_MAX

    async def served(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Under Postgres, the listed ClickHouse rows `knowledge.get` still serves at the
        version read, live: a document rewritten or deleted since in the authority is not
        listed, and `skipped` counts it. A failed read lists ClickHouse's rows as read."""
        # not served: which listed rows their heads serve; the listing shows no text
        if not pg.enabled() or self.pg_not_answered:
            # Down already: said once, not asked again.
            return rows
        i = self.inp
        uris = [str(r["source_uri"]) for r in rows]
        # knowledge.get's own read, whole documents included (at most `sample_limit`): its
        # newer-of rule, with the head an older build purged, is what a reader is served,
        # and a version-only copy of that rule could drift from it.
        try:
            got = await documents_repo.get_many_by_uris(i.org, i.namespace, uris)
        except _PG_NOT_NOW as e:
            self.down(e.code)
            return rows
        except BACKEND_NOT_NOW:
            raise
        except Exception as exc:  # noqa: BLE001 — a read-only report; the listing stands as read
            degradations.partial("knowledge", "listed_heads_unchecked", exc)
            log.warning("knowledge.inspect listed.heads skipped: %s", exc)
            self.skipped.append(f"{LISTED_HEADS}: {type(exc).__name__}")
            self.documents_whole = False
            return rows
        heads = {d.source_uri: d for d in got}
        kept = [
            r
            for r in rows
            if (d := heads.get(str(r["source_uri"]))) is not None and d.version == int(r["version"])
        ]
        if len(kept) < len(rows):
            self.documents_whole = False
            self.skipped.append(
                f"{LISTED_HEADS}: {len(rows) - len(kept)} document(s) rewritten or deleted in "
                "the Postgres authority since ClickHouse's copy; not listed"
            )
        return kept

    async def decisions(self, listed: list[InspectDocument]) -> DecisionTotals:
        i = self.inp
        out = DecisionTotals(definition=DECISIONS_DEFINITION, refs=_DECISIONS_REFS)
        listed_uris = [d.source_uri for d in listed]
        # A citation of `doc#v2#Intro` is `doc#v2`'s, listed or not: the longer documents
        # are passed too, so their rows are not counted under `doc`.
        longer = await self.guarded(
            "decisions.longer_documents",
            lambda: store.longer_document_uris(i.org, i.namespace, listed_uris),
            None,
        )
        if longer is None:
            return out
        if len(longer) > store.MAX_LONGER:
            longer = longer[: store.MAX_LONGER]
            self.skipped.append(
                f"decisions: more than {store.MAX_LONGER} documents extend the listed ones "
                "with '#'; a listed document may count some of their decisions"
            )
        uris = listed_uris + [u for u in longer if u not in listed_uris]
        rows = await self.guarded(
            "decisions", lambda: document_decision_tally(i.org, i.namespace, uris), None
        )
        if rows is None:
            return out
        out.all_documents = _decisions(rows)
        for d in listed:
            d.decisions = _decisions([r for r in rows if str(r["source_uri"]) == d.source_uri])
        return out

    async def memory_findings(self) -> list[MemoryFindingRef]:
        i = self.inp
        if request_scope().narrowed:
            self.skipped.append(
                "memory_findings: the namespace audit reads every user's memories, so it does "
                "not run for a token limited to one user or session"
            )
            return []
        audit = await self.guarded(
            "memory_findings",
            lambda: handle_namespace_audit(
                NamespaceAuditInput(org=i.org, namespace=i.namespace, sample_limit=0)
            ),
            None,
        )
        if audit is None:
            return []
        # The audit's own "name: reason" lines, by name.
        skipped = dict(s.split(": ", 1) for s in audit.skipped if ": " in s)
        out = []
        for code in MEMORY_FINDING_CODES:
            f = next((f for f in audit.findings if f.code == code), None)
            if f is None or code in audit.coverage.rules_skipped:
                reason = skipped.get(code, "not reported by the namespace audit")
                self.skipped.append(f"memory_findings.{code}: {reason}")
                continue
            out.append(
                MemoryFindingRef(
                    code=f.code,
                    kind=f.kind,
                    severity=f.severity,
                    rule_version=f.rule_version,
                    source_op=f.source_op,
                    count=f.count,
                    share=f.share,
                    detail=f.detail,
                    remedy=f.remedy,
                )
            )
        return out


def _document_chunks(c: dict[str, Any] | None) -> DocumentChunks:
    if c is None:
        return DocumentChunks(
            live=0,
            searchable=0,
            unembedded=0,
            other_model=0,
            versions=0,
            min_chars=0,
            median_chars=0,
            max_chars=0,
        )
    return DocumentChunks(
        live=int(c["live"]),
        searchable=int(c["searchable"]),
        unembedded=int(c["unembedded"]),
        other_model=int(c["other_model"]),
        versions=int(c["versions"]),
        min_chars=int(c["min_chars"]),
        median_chars=int(c["median_chars"]),
        max_chars=int(c["max_chars"]),
        models=[str(m) for m in c["models"]],
    )


# The sections a report of one document leaves unread.
_NAMESPACE_SECTIONS = (
    "documents",
    "chunks",
    "postings",
    "decisions",
    "findings",
    "ingestions",
    "extraction",
    "hidden_text",
    "ingest_findings",
    "memory_findings",
    "anchors",
    "repositories",
)


_COPIES = "the namespace's documents are copies served per reader"


async def _document_inspect(input: KnowledgeInspectInput) -> KnowledgeInspectOutput:
    """The report of the one document `source_uri` names: `listed` holds it alone, with
    its revisions, `findings` the document check's over it, and every other section is
    left unread and named in `skipped` (`findings` for the chunk checks). A mirrored copy
    is not read."""
    run = _Inspect(input)
    try:
        computed_at = naive_utc_now()
        await run.unpublished()
        listed = await run.one()
        findings = await run.document_checks()
        for name in _NAMESPACE_SECTIONS:
            run.skipped.append(f"{name}: not read for one document")
        return _unread_report(run, computed_at, listed=listed, findings=findings)
    finally:
        run.close()


async def _finding_inspect(
    input: KnowledgeInspectInput, after: Key | None
) -> KnowledgeInspectOutput:
    """The report of the one document-check code `finding` names, over the namespace or
    the one document `source_uri` names, its places resumed after `after`; every other
    section is left unread and named in `skipped`. A namespace of copies served per reader
    is not checked, as in its full report."""
    run = _Inspect(input)
    computed_at = naive_utc_now()
    await run.unpublished()
    plan = None if input.source_uri else await source_access.prepare(input.org, [input.namespace])
    if plan is not None and plan.marked:
        findings = run.copies([input.finding])
    else:
        findings = await run.document_checks(codes=[input.finding], after=after, full=True)
    for name in ("listed", *_NAMESPACE_SECTIONS):
        if name != "findings":  # it holds the one finding
            run.skipped.append(f"{name}: not read for one finding")
    return _unread_report(run, computed_at, listed=[], findings=findings)


async def _check_texts_inspect(input: KnowledgeInspectInput) -> KnowledgeInspectOutput:
    """The checks of the Markdown texts `check_texts` sends, alone: every section of the
    namespace is left unread and named in `skipped`."""
    run = _Inspect(input)
    computed_at = naive_utc_now()
    checked = await document_checks.check_texts(input.org, input.check_texts)
    run.skipped += checked.skipped
    for name in ("listed", *_NAMESPACE_SECTIONS):
        run.skipped.append(f"{name}: not read with check_texts")
    report = _unread_report(run, computed_at, listed=[], findings=[])
    return report.model_copy(update={"check_results": checked.results})


def _unread_report(
    run: _Inspect,
    computed_at: datetime,
    *,
    listed: list[InspectDocument],
    findings: list[DocumentFinding],
) -> KnowledgeInspectOutput:
    """A report that reads none of the namespace's sections."""
    i = run.inp
    return KnowledgeInspectOutput(
        org=i.org,
        namespace=i.namespace,
        computed_at=computed_at,
        documents=DocumentTotals(),
        chunks=ChunkTotals(),
        decisions=DecisionTotals(definition=DECISIONS_DEFINITION, refs=_DECISIONS_REFS),
        listed=listed,
        findings=findings,
        ingestions=IngestionTotals(worker_enabled=settings.knowledge_ingest_enabled),
        extraction=ExtractionTotals(),
        coverage=run.rules.coverage,
        skipped=run.skipped,
    )


def _check_texts_valid(input: KnowledgeInspectInput) -> None:
    """A 422 for `check_texts` sent with another mode's field, holding more than
    CHECK_TEXTS_BYTES_MAX bytes of text, or naming a path that is not a repository's."""
    sent = {
        "source_uri": bool(input.source_uri),
        "finding": bool(input.finding),
        "sample_cursor": input.sample_cursor is not None,
    }
    if any(sent.values()):
        raise ValidationError(
            "check_texts is answered alone: send it without source_uri, finding and sample_cursor",
            reason="field_combination",
            fields=["check_texts", *(name for name, on in sent.items() if on)],
        )
    total = sum(check_rules.utf8_bytes(t.content) for t in input.check_texts)
    if total > check_rules.CHECK_TEXTS_BYTES_MAX:
        raise ValidationError(
            f"check_texts hold {total} bytes of text; one call takes at most "
            f"{check_rules.CHECK_TEXTS_BYTES_MAX}: send them in batches",
            reason="check_texts_too_large",
            limit_bytes=check_rules.CHECK_TEXTS_BYTES_MAX,
            total_bytes=total,
        )
    for index, entry in enumerate(input.check_texts):
        if problem := check_rules.repo_path_problem(entry.repo_path):
            raise ValidationError(
                f"check_texts[{index}]: {problem}", reason="bad_repo_path", index=index
            )


def _check_combination(input: KnowledgeInspectInput) -> Key | None:
    """The key `sample_cursor` resumes `finding`'s places after; a 422 for a `finding` or
    `sample_cursor` the document check cannot answer, or for `check_texts` it cannot."""
    if input.check_texts:
        _check_texts_valid(input)
        return None
    if input.sample_cursor is not None and not input.finding:
        raise ValidationError(
            "sample_cursor pages one finding: name it in finding",
            reason="field_combination",
            fields=["sample_cursor", "finding"],
        )
    if input.finding and input.finding not in check_rules.CODES:
        raise ValidationError(
            f"finding pages one document-check code: one of {', '.join(check_rules.CODES)}",
            reason="unknown_finding",
            codes=list(check_rules.CODES),
        )
    if input.sample_cursor is None:
        return None
    try:
        return document_checks.after_key(input.finding, input.sample_cursor)
    except check_rules.CursorError:
        raise ValidationError(
            "sample_cursor is not one this finding answered; start again without it",
            reason="bad_cursor",
        ) from None


async def handle_knowledge_inspect(input: KnowledgeInspectInput) -> KnowledgeInspectOutput:
    after = _check_combination(input)
    if input.check_texts:
        return await _check_texts_inspect(input)
    if input.finding:
        return await _finding_inspect(input, after)
    if input.source_uri:
        return await _document_inspect(input)
    plan = await source_access.prepare(input.org, [input.namespace])
    with private_work() if plan.marked else nullcontext():
        output = await _ordinary_inspect(input, checks=not plan.marked)
        if not plan.marked:
            return output
        titles = (
            await source_titles.collect(plan, input.namespace, limit=input.sample_limit)
            if input.sample_limit
            else []
        )
        private = [
            (
                InspectDocument(
                    source_uri=title.source_uri,
                    title=title.title,
                    format=title.format,
                    source_scheme=title.source_scheme,
                    version=title.version,
                    revision=title.revision,
                    ingested_at=title.ingested_at,
                ),
                title.proof,
            )
            for title in titles
        ]
        output.listed = sorted(
            [
                *output.listed,
                *(doc for doc, _proof in private),
            ],
            key=lambda doc: (to_naive_utc_second(doc.ingested_at), doc.source_uri),
            reverse=True,
        )[: input.sample_limit]
        selected = {id(doc) for doc in output.listed}
        for doc, proof in private:
            if id(doc) in selected:
                source_publication.retain(proof)
        output.listed_complete = False
        return output


async def _ordinary_inspect(
    input: KnowledgeInspectInput, *, checks: bool
) -> KnowledgeInspectOutput:
    run = _Inspect(input)
    try:
        computed_at = naive_utc_now()
        model = await run.guarded("embedder", _embedder_model, "")
        await run.unpublished()
        documents = await run.documents()
        postings: PostingsState | None = None
        if model:
            chunks = await run.chunks(model)
            findings = await run.findings(model)
            postings, text_ranking = await run.postings(model)
            if text_ranking is not None:
                findings.append(text_ranking)
        else:
            # Without the server's model, nothing says which chunks search reads.
            chunks, findings = ChunkTotals(), []
            for code in (*_CHECKS, TEXT_RANKING):
                run.rules.skip(code, "the embedder could not be built")
            run.skipped.append("postings: not read without the server's embedding model")
        findings += await run.document_checks() if checks else run.copies(check_rules.CODES)
        await run.unprojected_jobs()
        ingestions, ingest_findings = await run.ingestions()
        extraction, incomplete = await run.extraction()
        if incomplete is not None:
            ingest_findings.append(incomplete)
        hidden = await run.hidden_text()
        listed = await run.listed(model)
        # The decision rows and the audit's findings are memory rows: under Postgres they are
        # read once ClickHouse holds what the namespace committed, in one wait the audit
        # does not repeat, and none at all once Postgres was found down (already said).
        published = pg_validation.published_reads(
            input.org,
            [input.namespace],
            lambda reason: run.skipped.append(f"{pg_validation.PROJECTION}: {reason}"),
            down=bool(run.pg_not_answered),
        )
        async with published:
            decisions = await run.decisions(listed)
            memory_findings = await run.memory_findings()
        anchors, repositories = await run.living(listed, computed_at.date())
        for t in repositories:
            t.precision = run.precision.get(t.repo)
        return KnowledgeInspectOutput(
            org=input.org,
            namespace=input.namespace,
            computed_at=computed_at,
            documents=documents,
            chunks=chunks,
            postings=postings,
            decisions=decisions,
            listed=listed,
            listed_complete=run.documents_whole
            and documents.live is not None
            and len(listed) >= documents.live,
            findings=findings,
            ingestions=ingestions,
            extraction=extraction,
            ingest_findings=ingest_findings,
            hidden_text=hidden,
            coverage=run.rules.coverage,
            memory_findings=memory_findings,
            anchors=anchors,
            repositories=repositories,
            skipped=run.skipped,
        )
    finally:
        run.close()


async def _extractor_configured() -> bool:
    """An extractor URL is set: the default one, or a route. The routes are parsed from
    LOOM_DOCUMENT_EXTRACTORS_JSON, which raises on a value that is not a JSON object of
    strings."""
    return bool(settings.document_extractor_url or settings.document_extractor_routes())


async def _embedder_model() -> str:
    return str(get_embedder().model_name)


def _revision_note(
    notes: dict[tuple[str, int], tuple[str, str]], source_uri: str, revision: int
) -> dict[str, str]:
    note, by = notes.get((source_uri, revision), ("", ""))
    return {"change_note": note, "published_by": by}
