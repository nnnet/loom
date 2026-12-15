"""One ingestion job: the original's bytes to a published document revision.

Stages, each recorded on the job row so `knowledge.ingest_status` shows where
it is:

1. **parse**: read the original and send its bytes to the extractor service its
   format is routed to (`server/knowledge/app/extractors.py`), which returns the
   artifact the server checks as untrusted input; store the artifact JSON as an
   original of its own (content-addressed, like the upload). The server parses no
   format itself but a transcript upload (`.vtt`, `.transcript.json`), which it
   converts as it converts a Zoom recording's (`transcript_upload`) and publishes with
   its turn map;
2. **embed**: cut structural chunks, reuse the stored vector of every chunk
   whose embedding input this namespace already embedded under the same model,
   embed the rest in one batch;
3. **publish**: decide the revision (and check the expected one), record the
   new chunk version (`doc_version`) on the job and insert its chunks, each
   naming that revision; then, under the source's claim (which every write of the
   source takes, `source_claims`), check a cancel and refuse the
   publish when the source changed since the revision was decided, write the
   document row (the switch: revision, format, artifact, parser, coverage) and
   retire the chunks and the dataset snapshots of earlier versions. A table of
   the artifact becomes a typed dataset (`server/knowledge/app/datasets.py`),
   its rows and catalog row written with the chunks, before the claim. The
   claim covers those few statements only, however many chunks and rows the
   source has.

Every slow step runs before anything is published, so a job that fails leaves the
earlier revision serving. Chunks a publish inserted for a document row it never
wrote (an error, a cancel, a cancelled pass, a crash) are retired by the job's
retry, its failure or its next run; the document row names the job that wrote it
(`ingestion_id`), which is how a run tells its own publish, and a job put back to
write a transcript's turn map holds the revision it published on its own row. A job
is taken under a lease, so two workers never run it at once (under the Postgres
authority its row's own, `pg_jobs.JobLease`; otherwise a deployment-wide lease on
its id), and re-read under it, so a cancel (recorded apart from the job's versions,
`ingest_jobs.request_cancel`) or a finished run is seen. One case is the exception:
once an erasure deletes a running job's Postgres row, nothing holds the job until
its run's next renewal or save finds the row gone and stops it, and meanwhile a
worker may run the copy ClickHouse still holds, under a lease row on its id. A
transient failure (an extractor, store or provider outage) puts the job back with a
growing delay until `knowledge_ingest_max_attempts`; anything else, a source the
extractor refuses included, fails the job with a typed code.
"""

from __future__ import annotations

import asyncio
import contextvars
import hashlib
import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from server.core import leases, org_quota, pg
from server.core.ch import sequential_reads
from server.core.document_formats import SERVER_FORMATS, format_of
from server.core.error_summary import error_summary
from server.core.errors import (
    BACKEND_NOT_NOW,
    AuthInsufficientError,
    BackendUnavailableError,
    ChecksRequiredError,
    DocumentLockedError,
    EmbedTimeoutError,
    HoldsUnreadableError,
    LegalHoldError,
    ProviderUnavailableError,
    QuotaExceededError,
    ValidationError,
    caller_text,
)
from server.core.hashing import sha256_document_text
from server.core.leases import LeaseLost
from server.core.pg import PostgresUnavailableError
from server.core.pg_lease import PublicationPending
from server.knowledge.app import (
    chunk_writes,
    datasets,
    discussion_writes,
    document_effects,
    document_gate,
    document_rules,
    hidden_reads,
    ingest_jobs,
    legal_holds,
    source_claims,
)
from server.knowledge.app.document_effects import WriteContext
from server.knowledge.app.extractors import (
    ExtractionFailed,
    ExtractorUnavailable,
    FormatUnavailable,
    extract,
)
from server.knowledge.domain import hidden_text, source_fields, transcript_upload
from server.knowledge.domain.chunking import Chunk, chunk_context, chunk_document, embedding_text
from server.knowledge.domain.discussion import TurnMap, section_map
from server.knowledge.domain.document_gate import DocumentAdmission
from server.knowledge.domain.document_review import RECHECK_HIDDEN_ACTOR
from server.knowledge.domain.extract.artifact import Artifact
from server.knowledge.domain.extract.structural import StructuralChunk, chunk_artifact
from server.knowledge.domain.ingest_states import (
    OPEN_STATES,
    TURN_MAP_RETRYING,
    published_waiting,
)
from server.knowledge.domain.sources import json_object
from server.knowledge.store import datasets as datasets_repo
from server.knowledge.store import discussion_turns, ingestions, pg_datasets, pg_jobs
from server.knowledge.store import documents as documents_repo
from server.knowledge.store.documents import DocumentInsertRow, DocumentRow, OlderNotRetired
from server.knowledge.store.pg_documents import HeadMoved
from server.observability import metrics
from server.settings import settings

if TYPE_CHECKING:
    from server.knowledge.store.chunks import ChunkInsertRow

log = logging.getLogger(__name__)

# Under the Postgres authority, the token this task's run took its job with
# (`pg_jobs.take`); every save carries it.
_RUN_TOKEN: contextvars.ContextVar[int | None] = contextvars.ContextVar(
    "knowledge_ingest_token", default=None
)

# The lease a job runs under, and the claim a publish of one source runs under.
# A run that gives up on a document insert whose outcome is unknown leaves the job's lease to expire
# instead of releasing it (`Lease.let_expire`), so no worker takes the job before the insert has
# landed or stopped. The run's last `lease.held` check is inside the claimed block, and the lease
# was renewed within JOB_LEASE_S / 2 before it; the send comes within the block's bound of that
# check, so the lease expires at least JOB_LEASE_S / 2 minus the block's bound after the send,
# judged on the lease store's clock. That is past the insert's own bound: its send may start on the
# server up to `rmt_carry._TRANSIT_S` later, run for a claimed statement's server-side limit, and
# commit within `rmt_carry._RELEASE_MARGIN_S`. The rerun reads its outcome from the stored rows.
JOB_LEASE_S = 120.0  # not a setting: renewed while the job runs; it bounds a dead holder
# The first retry waits this long, doubling per attempt.
_RETRY_BASE_S = 5  # not a setting: knowledge_ingest_max_attempts bounds the retries
# The longest wait between attempts, far inside the job row's 30-day TTL.
_RETRY_MAX_S = 3600  # not a setting: a longer outage is the attempts' to ride out

# A store that cannot answer now (down, past its deadline, out of slots), an
# embedder past its deadline or down after its client's retries, an extractor that
# cannot take the source now.
# A Postgres error at the document's commit that may have committed it
# (`outcome_unknown`) stops the run as an uncertain insert does, and the next one
# settles it; one that committed nothing (a lock timeout under an erasure) retries.
_TRANSIENT = (
    *BACKEND_NOT_NOW,
    EmbedTimeoutError,
    ProviderUnavailableError,
    ExtractorUnavailable,
    PostgresUnavailableError,
    HoldsUnreadableError,
)


class JobFailed(Exception):
    """The job cannot succeed as asked: `code` says why, for the status op."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class _InsertUncertain(Exception):
    """The document row's insert failed transiently (a client-side timeout
    among them, or the source claim's deadline cutting it off): the row may
    still land. The run leaves the job's lease to expire and stops as a crash
    would, writing nothing more, so the job stays `processing` at its publish
    stage; once the lease has expired its next run settles it as it settles
    any publish that stopped midway. `cause` is the transient error."""

    def __init__(self, cause: Exception) -> None:
        super().__init__(str(cause))
        self.cause = cause


class _AfterRow(Exception):
    """This run's document row was written and a later step failed, for any
    reason (the retire of the earlier version's chunks, the claim's release):
    the publish stands, so the job ends published. `cause` is the error."""

    def __init__(self, revision: int, cause: Exception) -> None:
        super().__init__(str(cause))
        self.revision = revision
        self.cause = cause


class JobGone(Exception):
    """The job's row is gone: its namespace or user was erased while it ran.
    Nothing more is written for it, not even its own row."""


@dataclass(frozen=True)
class Parsed:
    artifact: Artifact
    # The document text and the spans of the passages the original hid (`render_text`).
    rendered: hidden_text.Rendered
    # An extraction's structural chunks; a converted transcript's text chunks, which record
    # where they start in its text.
    chunks: Sequence[Chunk | StructuralChunk]
    original_size: int  # the stored original's bytes, for the document row
    # What the required regression suites said of the extracted text (`_admitted`).
    admission: DocumentAdmission
    # The document's title and metadata (JSON): the job's; for a converted transcript the
    # file's own title, else its name, when the ingest named none, with `ingested_format`
    # and the meeting's start as the source date the caller gave none.
    title: str
    metadata: str
    # A converted transcript's turn map, written beside its document row; None otherwise.
    turn_map: TurnMap | None = None
    # The stored artifact's hash, set once it is stored (`_with_artifact`).
    artifact_sha256: str = ""


def _author(job: dict[str, Any]) -> dict[str, str]:
    return {c: str(job[c]) for c in datasets_repo.AUTHOR}


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


async def _current(job: dict[str, Any]) -> dict[str, Any]:
    """The job's row as it is now; JobGone once an erasure has deleted it. A job
    Postgres holds is read under the run's token: LeaseLost once another run took it,
    so a run that lost the job acts on nothing of the run that has it."""
    key = (job["org"], job["namespace"], job["ingestion_id"])
    token = _RUN_TOKEN.get()
    if token is None:
        current = await ingestions.get_ingestion(*key)
        if current is None:
            raise JobGone(job["ingestion_id"])
        return current
    read = await pg_jobs.read(*key, token)
    if read == "gone":
        raise JobGone(job["ingestion_id"])
    if read == "taken":
        raise LeaseLost(f"knowledge-ingest:{job['ingestion_id']}")
    return read


async def _save(job: dict[str, Any], **fields: Any) -> dict[str, Any]:
    """A new version of the job row; only the worker that holds the job's lease
    writes them. The chunk version a publish recorded is kept: a caller's copy
    of the row may predate it. A job an erasure deleted is not written again
    (JobGone). A job Postgres holds is saved under the run's token, and one another
    run took since is not written (LeaseLost)."""
    current = await _current(job)
    fields.setdefault("doc_version", current["doc_version"])
    row = ingestions.ingestion_row(job, **fields)
    token = _RUN_TOKEN.get()
    if token is None:
        await ingestions.insert_ingestion(row)
        return row
    outcome = await pg_jobs.save(row, token)
    if outcome == "gone":
        raise JobGone(job["ingestion_id"])
    if outcome == "taken":
        raise LeaseLost(f"knowledge-ingest:{job['ingestion_id']}")
    return row


async def _cancelled(job: dict[str, Any]) -> bool:
    return await ingest_jobs.cancel_requested(job["org"], job["namespace"], job["ingestion_id"])


async def _own_publish(job: dict[str, Any]) -> int | None:
    """The revision this job published (an earlier run that stopped after its
    document row), whatever has been written to the source since; None when it
    published nothing. A job waiting to write its turn map saved it on its row with that
    state (`_map_later`), the row `take_and_run` read under the lease; any other job's
    is read from a document row that names it."""
    if published_waiting(job):
        return int(job["revision"])  # a merge may fold its document row into a later write's
    return await documents_repo.revision_by_ingestion(
        job["org"], job["namespace"], job["source_uri"], job["ingestion_id"]
    )


async def _retire_unpublished(job: dict[str, Any]) -> None:
    """Retire the chunk version the job last recorded, for a document row it
    never wrote: search must not serve a revision that was not published. Its
    callers know the row was not written: a run that failed before its own
    insert returned, or one `take_and_run` found unsettled. Only this job's own
    chunk version is touched, under its lease; retiring it again is a no-op."""
    from server.knowledge.store import chunks as chunks_repo

    version = int((await _current(job))["doc_version"])
    if not version:
        return
    await chunks_repo.mark_doc_superseded(
        job["org"], job["namespace"], job["source_uri"], only_version=version
    )
    await datasets_repo.forget(job["org"], job["namespace"], [job["source_uri"]], only=version)


async def _end(job: dict[str, Any], state: str, code: str, message: str) -> str:
    """End a job that publishes nothing: failed or cancelled."""
    await _retire_unpublished(job)
    await _save(job, state=state, error_code=code, error_message=message[:2000])
    return state


async def _overtaken(job: dict[str, Any]) -> bool:
    """A run of this job stopped mid-publish (a cancelled pass, a crash: the job
    is still `processing` at the publish stage, which is saved with its chunk
    version, the version its document row takes), and a later write of the
    source has landed since (a text write, a metadata edit or a delete).
    Whether the job's row landed before that write cannot be told once a merge
    has folded the row away, so a rerun cannot publish without perhaps putting
    this job's older file over the later write. A pending job is not judged: one a
    failure put back never published, and one waiting to write its turn map has its
    revision on its row (`_own_publish`). Nor is one stopped before it published."""
    # not served: a write's prior row; the write serves no text
    version = int(job["doc_version"])
    if job["state"] != "processing" or job["stage"] != ingestions.PUBLISH or not version:
        return False
    doc = await documents_repo.get_one(
        job["org"], job["namespace"], job["source_uri"], include_superseded=True
    )
    return doc is not None and doc.version > version


async def _finish_published(job: dict[str, Any], revision: int, *, counted: bool) -> str:
    """End a job whose document row landed but whose run did not finish (it
    stopped before its last save, or failed after the row): write a converted
    transcript's turn map when its revision has none (`_map_published`, which may put
    the job back to wait for it), retire the earlier versions' chunks it may not have
    reached, and record the revision. Nothing is published again. `counted`: this run
    already spent its attempt (`run` saves the attempt before any work; a run that only
    finishes an earlier one's publish saves none)."""
    from server.knowledge.store import chunks as chunks_repo

    if _transcript_job(job) and (waiting := await _map_published(job, revision, counted=counted)):
        return waiting
    org, ns, uri = job["org"], job["namespace"], job["source_uri"]
    if int(job["doc_version"]):
        await chunks_repo.mark_doc_superseded(org, ns, uri, before_version=int(job["doc_version"]))
        await datasets_repo.forget(org, ns, [uri], before=int(job["doc_version"]))
    complete = json.loads(job["coverage"] or "{}").get("complete", True)
    state = "ready" if complete else "partial"
    await _save(
        job,
        state=state,
        stage="",
        revision=revision,
        chunks=await chunks_repo.count_version(org, ns, uri, int(job["doc_version"])),
        error_code="",
        error_message="",
    )
    return state


def _transcript_job(job: dict[str, Any]) -> bool:
    """Whether the job converted a transcript: its row's `format`, which the run saves at
    its embed stage before any document row, as the conversion found it (by the request's
    format, else the file's name or media type; an older build's job names none)."""
    return str(job.get("format") or "") == transcript_upload.FORMAT


def _spent(job: dict[str, Any], counted: bool) -> int:
    """The attempts the job has spent with this run's."""
    return int(job["attempts"]) + (0 if counted else 1)


async def _map_published(job: dict[str, Any], revision: int, *, counted: bool) -> str | None:
    """Write the turn map of a published transcript revision that has none: converted
    again from the original at the threshold set now, over the stored text when the
    conversion reproduces it, else at `section` precision. None once the map is in, the
    head has moved on (a later write owns the source), or the map is given up (logged; the
    revision reads `section`); `pending` while a transient failure leaves attempts
    (`_map_later`). Raises nothing but JobGone, LeaseLost and what is no Exception."""
    org, ns, uri = job["org"], job["namespace"], job["source_uri"]
    try:
        # One block: a lagging replica that answered no map would have it written again at
        # its key, at a later version.
        with sequential_reads():
            if await discussion_turns.has_turn_map(org, ns, uri, revision):
                return None
            # not served: the published row the map is written against, its text compared
            head = await documents_repo.get_one(org, ns, uri)
        if head is None or head.revision != revision:
            return None
        c, _ = await _convert_original(job)
        turn_map = c.turn_map
        if c.text != head.content:  # never ranges that miss the stored text
            turn_map = section_map(
                kind="meeting", item_type="meeting_transcript", item_time=turn_map.item_time
            )
        await discussion_writes.record_turn_map(head, turn_map, strict=True)
        return None
    except (JobGone, LeaseLost):
        raise
    except _TRANSIENT as e:
        if _spent(job, counted) < settings.knowledge_ingest_max_attempts:
            return await _map_later(job, revision, e, counted=counted)
        code = "turn_map_retries_exhausted"
    except Exception as e:  # noqa: BLE001 — a published document's job must end; only its map is lost
        code = f"turn_map_failed: {type(e).__name__}"
    log.warning(
        "knowledge_ingest: job %s published without its turn map: %s", job["ingestion_id"], code
    )
    return None


async def _map_later(job: dict[str, Any], revision: int, e: Exception, *, counted: bool) -> str:
    """Put a published transcript's job back to wait for its map's next attempt, after the
    delay `_retry_or_fail` takes, this attempt counted. The revision stays published and
    served (no chunk is retired) and a cancel cannot take it back; the next run reaches
    `_finish_published` with the revision saved here (`_own_publish`), which no merge of
    a later write's document row hides."""
    spent = _spent(job, counted)
    await _save(
        job,
        state="pending",
        revision=revision,
        attempts=spent,
        error_code=TURN_MAP_RETRYING,
        error_message=caller_text(e),  # a store error's own text can name a statement
        next_attempt_at=_due_after(spent),
    )
    return "pending"


def render_text(artifact: Artifact) -> hidden_text.Rendered:
    """The document text `knowledge.get` serves for a parsed source: its blocks
    in order, a heading as Markdown so the text keeps its structure; with the spans
    of the blocks the original hid (`hidden_text.join_parts`)."""
    parts = []
    for b in artifact.blocks:
        text = f"{'#' * max(1, min(b.depth, 6))} {b.text}" if b.type == "heading" else b.text
        mark = hidden_text.block_mark(artifact.format, b.attrs, b.locator)
        parts.append(hidden_text.Part(text, *(mark or ("", "")), key=b.id))
    return hidden_text.join_parts(parts)


async def _original(job: dict[str, Any]) -> bytes:
    """The job's uploaded original; JobFailed `original_gone` once it is no longer stored."""
    from server.knowledge.store import blobs

    org, ns, sha = job["org"], job["namespace"], job["sha256"]
    # The upload's replica wrote the original's row, and a worker on any replica may take
    # the job as soon as it is queued.
    with sequential_reads():
        stored = await blobs.locate(org, ns, sha)
        data = await blobs.read(org, ns, sha, stored=stored) if stored is not None else None
    if data is None:
        raise JobFailed("original_gone", "the uploaded original is no longer stored")
    return data


async def _extract(job: dict[str, Any]) -> tuple[Artifact, int]:
    """The job's original sent to the extractor service its format is routed to: the
    artifact it returned, checked, and the original's size in bytes."""
    data = await _original(job)
    opts = json.loads(job["options"] or "{}")
    # Options go to the extractor only when set: one that does not take an
    # option refuses it, even an empty one.
    passed = {k: str(opts[k]) for k in ("encoding", "sql_dialect") if opts.get(k)}
    try:
        artifact = await extract(
            data,
            name=job["filename"],
            media_type=job["content_type"],
            declared_format=str(opts.get("format") or ""),
            options=passed,
        )
    except ExtractionFailed as e:  # the source, not the service: retrying cannot help
        raise JobFailed(e.code, str(e)) from e
    except FormatUnavailable as e:  # the deployment's extractors, which retries do not change
        raise JobFailed("format_unavailable", str(e)) from e
    return artifact, len(data)


def _server_converts(job: dict[str, Any]) -> bool:
    """Whether the server converts the job's file itself (`SERVER_FORMATS`): by its
    declared format, else its name, else its media type, so a job an older build queued
    with no format converts by its name."""
    declared = str(json.loads(job["options"] or "{}").get("format") or "")
    try:
        return format_of(job["filename"], job["content_type"], declared) in SERVER_FORMATS
    except ValueError:  # refused by name where an extractor is asked (`unsupported_format`)
        return False


def _converted(job: dict[str, Any], data: bytes) -> tuple[transcript_upload.Converted, str]:
    """The job's transcript converted at the threshold set now, and the document's title:
    the job's, or when the ingest named none (`handle_knowledge_ingest` leaves it empty)
    the file's own, else its name. JobFailed `transcript_invalid` names what breaks the
    format."""
    try:
        c, own = transcript_upload.convert(
            data,
            name=job["filename"],
            media_type=job["content_type"],
            threshold=settings.knowledge_transcript_low_confidence,
        )
    except transcript_upload.TranscriptInvalid as e:
        raise JobFailed("transcript_invalid", str(e)) from e
    return c, job["title"] or own or job["filename"]


async def _convert_original(job: dict[str, Any]) -> tuple[transcript_upload.Converted, str]:
    """`_converted` of the job's original, off the event loop: a file of 50,000 turns is
    seconds of work."""
    data = await _original(job)
    return await asyncio.to_thread(_converted, job, data)


def _transcript_metadata(job: dict[str, Any], turn_map: TurnMap) -> str:
    """The job's metadata (JSON) with what makes its document a meeting transcript
    (`ingested_format`), and the meeting's start as its source date when the caller gave
    none. Uploads belong to no source, so no source retention reads that date."""
    metadata = json_object(job["metadata"])
    metadata["ingested_format"] = transcript_upload.FORMAT
    if turn_map.item_time is not None and not metadata.get(source_fields.DATE_KEY):
        metadata[source_fields.DATE_KEY] = turn_map.item_time.isoformat()
    return json.dumps(metadata, sort_keys=True)


async def _parse_transcript(job: dict[str, Any]) -> Parsed:
    """A transcript upload converted by the server, never sent to an extractor: its text
    laid out as a Zoom recording's, chunked as one (`chunk_document`, whose chunks record
    where they start in the text), with its turn map."""
    data = await _original(job)
    c, title = await asyncio.to_thread(_converted, job, data)
    if not c.text:
        raise JobFailed("no_text", "the transcript holds no turn with text")
    artifact = transcript_upload.artifact(c)
    rendered = render_text(artifact)
    assert rendered.content == c.text, "a converted transcript's artifact renders its text"
    admission = await _admitted({**job, "title": title}, c.text)
    size = settings.knowledge_chunk_size
    chunks = chunk_document(c.text, size=size, stride=min(settings.knowledge_chunk_stride, size))
    parsed = Parsed(
        artifact=artifact,
        rendered=rendered,
        chunks=chunks,
        original_size=len(data),
        admission=admission,
        title=title,
        metadata=_transcript_metadata(job, c.turn_map),
        turn_map=c.turn_map,
    )
    return await _with_artifact(job, parsed)


async def _with_artifact(job: dict[str, Any], parsed: Parsed) -> Parsed:
    """`parsed` with its artifact stored as an original of its own (content-addressed,
    like the upload), once its chunks are known to fit: JobFailed `no_text` or
    `too_large` otherwise."""
    from server.knowledge.store import blobs

    if not parsed.chunks:
        raise JobFailed("no_text", "the file holds no text to index")
    if len(parsed.chunks) > settings.knowledge_ingest_max_chunks:
        raise JobFailed(
            "too_large",
            f"{len(parsed.chunks)} chunks; this deployment publishes at most "
            f"{settings.knowledge_ingest_max_chunks} per source",
        )
    await _current(job)  # an erased job stores no extracted text
    sha = await blobs.put(
        job["org"], job["namespace"], parsed.artifact.to_json(), uploader=str(job["user_id"])
    )
    return replace(parsed, artifact_sha256=sha)


async def _parse(job: dict[str, Any]) -> Parsed:
    """The job's file as the document it publishes: converted by the server when it is
    a transcript (`_server_converts`), else extracted by the service its format is
    routed to."""
    if _server_converts(job):
        return await _parse_transcript(job)
    artifact, size_bytes = await _extract(job)
    if not artifact.coverage.complete and not job["allow_partial"]:
        raise JobFailed(
            "incomplete_extraction",
            f"{artifact.coverage.extracted} of {artifact.coverage.total} {artifact.coverage.unit}"
            " extracted; ingest with allow_partial to publish it anyway",
        )
    rendered = render_text(artifact)
    admission = await _admitted(job, rendered.content)
    size = settings.knowledge_chunk_size
    chunks = chunk_artifact(artifact, size=size, stride=min(settings.knowledge_chunk_stride, size))
    parsed = Parsed(
        artifact=artifact,
        rendered=rendered,
        chunks=chunks,
        original_size=size_bytes,
        admission=admission,
        title=job["title"],
        metadata=job["metadata"],
    )
    return await _with_artifact(job, parsed)


async def _admitted(job: dict[str, Any], content: str) -> DocumentAdmission:
    """The admission of the text the job would publish, read once the text exists and
    before it is chunked, its artifact stored or anything embedded.
    JobFailed("checks_required"), with the refusal's sentence, when a required
    regression suite holds it: the op answered its job before the text existed, so the
    job's status carries the refusal. The sentence stored is the narrowed one, with no
    state of the suite: the status op serves it to every reader of the job."""
    digest = sha256_document_text(f"{job['title']}\n{content}")
    try:
        return await document_gate.require(job["org"], job["namespace"], job["source_uri"], digest)
    except ChecksRequiredError as e:
        raise JobFailed(
            "checks_required", ChecksRequiredError(e.held, narrowed=True).message
        ) from e


async def _vectors(job: dict[str, Any], inputs: list[str]) -> tuple[list[list[float]], int]:
    """A vector per embedding input, and how many were reused: an input this
    namespace already embedded under the live model keeps its stored vector."""
    from server.core.vectors import codes_state
    from server.embedding import get_embedder
    from server.knowledge.store import chunks as chunks_repo

    embedder = get_embedder()
    await codes_state.refuse_width("chunks", embedder.dim)
    shas = [hashlib.sha256(i.encode()).hexdigest() for i in inputs]
    stored = await chunks_repo.vectors_by_input(
        job["org"], job["namespace"], embedder.model_name, embedder.dim, sorted(set(shas))
    )
    missing = sorted({i for i, sha in zip(inputs, shas, strict=True) if sha not in stored})
    fresh = dict(zip(missing, await embedder.embed_many(missing), strict=True)) if missing else {}
    out = [stored[sha] if sha in stored else fresh[i] for i, sha in zip(inputs, shas, strict=True)]
    return out, len(inputs) - sum(1 for sha in shas if sha not in stored)


def _context(job: dict[str, Any], chunk: Chunk | StructuralChunk) -> str:
    """A chunk's context, as `knowledge.add` gives its chunks: the document's
    title and description and the chunk's section breadcrumb, which both search
    legs read."""
    return chunk_context(job["title"], job["description"], chunk.breadcrumb)


def _revision_for(job: dict[str, Any], prior: DocumentRow | None) -> int:
    """The revision this publish takes over the source's latest row `prior`, or
    JobFailed("revision_conflict") when the job may not publish over it."""
    from server.knowledge.app.writes import next_revision

    current = prior if prior is not None and prior.superseded_at is None else None
    expected = int(job["expected_revision"])
    at = current.revision if current is not None else 0
    # 0 expects no live document; a live one written before revisions were
    # numbered (or by an older build) also reads revision 0.
    if expected >= 0 and (at != expected or (expected == 0 and current is not None)):
        now_at = f"revision {at}" if current is not None else "no live document"
        raise JobFailed("revision_conflict", f"the source has {now_at}, not {expected}")
    return next_revision(prior)


async def _still_to_publish(
    job: dict[str, Any], prior: DocumentRow | None, datasets_read: datasets.Published, lease: Any
) -> None:
    """What a publish checks again under the source's claim: the job is not cancelled,
    the source is as it was read (`_check_under_claim`) and this run still holds the job."""
    if await _cancelled(job):
        raise JobFailed("cancelled", "cancelled before it was published")
    await _check_under_claim(job, prior, datasets_read)
    if not lease.held:
        raise LeaseLost(f"knowledge-ingest:{job['ingestion_id']}")


async def _judge(job: dict[str, Any], prior: DocumentRow | None) -> None:
    """JobFailed with the refusal's reason and sentence when the review refuses this
    publish over the source's newest row `prior` (`document_rules.judge`: the source is a
    repository's document, whose text is edited in its file, the job's agent publishes
    over a protected document or under a protected prefix, or over a published document
    under Agent drafts, which holds text edits only); JobFailed `legal_hold` when the
    publish drops a `source:*` tag of a held document, worded for any reader of the job's
    status, who may not read the holds."""
    org, ns, uri, tags = job["org"], job["namespace"], job["source_uri"], list(job["tags"])
    try:
        await document_rules.judge(
            "knowledge.ingest",
            org=org,
            namespace=ns,
            uri=uri,
            actor=str(job["actor"]),
            prior=prior,
            write_tags=tags,
        )
        await legal_holds.assert_tags_kept(org, ns, {uri: (prior, tags)}, caller_is_admin=False)
    except (DocumentLockedError, AuthInsufficientError, LegalHoldError) as refused:
        # Loom's own refusal: its reason code and sentence, never an outside error's text
        code = "legal_hold" if isinstance(refused, LegalHoldError) else refused.extra["reason"]
        raise JobFailed(code, refused.message) from refused


async def _check_under_claim(
    job: dict[str, Any], prior: DocumentRow | None, datasets_read: datasets.Published
) -> None:
    """Under the source's claim: JobFailed("revision_conflict") when the source is no
    longer as it was when this publish decided its revision; the review's refusal over
    that unchanged head (`_judge`, the verdict that decides); a retry when one of its
    datasets was approved since the publish read them (`datasets.check_unchanged`)."""
    uri = job["source_uri"]
    # Read with sequential consistency: a write that released the claim just before this
    # publish took it may have landed on another replica.
    heads = await source_claims.heads_under_claim(job["org"], job["namespace"], {uri: prior})
    # Any row written since the revision was decided (any write that took the claim
    # first, or one of an older build, which takes none) changes the latest version, so
    # this publish's revision, which its chunks record, is stale. Its version
    # is past the one it read (`_publish`): with the source unchanged its row outranks
    # every earlier one in FINAL.
    if uri in heads.moved:
        raise JobFailed("revision_conflict", "the source changed while it was published")
    await _judge(job, prior)
    await datasets.check_unchanged(job, datasets_read)


async def _publish_datasets(
    job: dict[str, Any],
    parsed: Parsed,
    version: int,
    revision: int,
    prior: DocumentRow | None,
    lease: Any,
) -> datasets.Published:
    """The artifact's tables as datasets of the job's document version; an
    approved dataset of the live `prior` row carries its types."""
    live = prior if prior is not None and prior.superseded_at is None else None
    key = (job["org"], job["namespace"], job["ingestion_id"])
    try:
        return await datasets.publish(
            job,
            parsed.artifact,
            doc_version=version,
            revision=revision,
            artifact_sha256=parsed.artifact_sha256,
            prior_version=live.version if live else 0,
            lease=lease,
            alive=lambda: _current(job),  # an erased job writes no more of its rows
            held_job=key if _RUN_TOKEN.get() is not None else None,
        )
    except pg_datasets.JobErased as e:
        raise JobGone(job["ingestion_id"]) from e


def _refuse_unstorable_keys(job: dict[str, Any]) -> None:
    """JobFailed("unstorable_text") when the document row could not be committed: its
    source URI or its writer's id holds a NUL character or a lone surrogate, which a
    Postgres key column cannot store (`documents.check_storable`). `knowledge.ingest`
    refuses such a job (422); this catches one an older build queued."""
    try:
        documents_repo.check_storable([{**job, **_author(job)}])
    except ValidationError as e:
        raise JobFailed(
            "unstorable_text",
            "the source URI or the writer's id holds a NUL character or a lone surrogate",
        ) from e


def _chunk_rows(
    job: dict[str, Any],
    parsed: Parsed,
    vectors: list[list[float]],
    *,
    version: int,
    revision: int,
    now: datetime,
    visible: Sequence[str],
) -> list[Any]:
    """The new version's chunk rows, embedded with the configured model; a chunk of a
    passage a person shows to agents (`visible`, which the row keeps) is not hidden."""
    from server.embedding import get_embedder
    from server.knowledge.store import chunks as chunks_repo

    embedder = get_embedder()
    marks = parsed.rendered.marks
    return chunks_repo.build_chunk_rows(
        org=job["org"],
        namespace=job["namespace"],
        source_uri=job["source_uri"],
        title=job["title"],
        chunks=parsed.chunks,
        hidden=[
            hidden_text.mark_for(*marks.get(c.block_ids[0], ("", "")), visible)
            if isinstance(c, StructuralChunk)
            else hidden_text.VISIBLE  # a converted transcript hides nothing
            for c in parsed.chunks
        ],
        contexts=[_context(job, c) for c in parsed.chunks],
        embeddings=vectors,
        tags=list(job["tags"]),
        metadata=job["metadata"],
        doc_version=version,
        revision=revision,
        doc_format=parsed.artifact.format,
        embedding_model=embedder.model_name,
        embedding_dim=embedder.dim,
        now=now,
        author=_author(job),
    )


async def _publish(
    job: dict[str, Any], parsed: Parsed, vectors: list[list[float]], lease: Any
) -> tuple[dict[str, Any], int]:
    """Insert the new version and switch the document to it; returns the job
    row as saved and the revision."""
    # not served: a write's prior row; the write serves no text

    org, ns, uri = job["org"], job["namespace"], job["source_uri"]
    if await _cancelled(job):
        raise JobFailed("cancelled", "cancelled before it was published")
    await _retire_unpublished(job)  # an earlier run's half-done publish
    # The revision is decided before the chunks are written, since each chunk records
    # it; the claimed block refuses the publish if the source has changed since.
    prior = await documents_repo.get_one(org, ns, uri, include_superseded=True)
    revision = _revision_for(job, prior)
    now = datetime.now(UTC).replace(tzinfo=None)
    version = documents_repo.version_past(documents_repo.version_of(prior))
    _refuse_unstorable_keys(job)  # refused before any chunk is written
    visible = prior.hidden_visible if prior is not None else []
    rows = _chunk_rows(
        job, parsed, vectors, version=version, revision=revision, now=now, visible=visible
    )
    if not lease.held:  # another worker may have taken the job: it publishes, not this run
        raise LeaseLost(f"knowledge-ingest:{job['ingestion_id']}")
    # Recorded before the insert, so a run that stops after it is retired; the
    # stage goes with it, so the publish stage always names this version.
    job = await _save(job, stage=ingestions.PUBLISH, doc_version=version)
    await chunk_writes.insert_chunks(rows)
    datasets_read = await _publish_datasets(job, parsed, version, revision, prior, lease)
    # Set while the document row's insert has been sent and has not returned:
    # a transient failure then (the statement's own timeout, or the claim's
    # deadline cutting it off) may leave the row to land later.
    in_flight = published = False
    try:
        async with source_claims.claim_source(org, ns, uri) as held:
            if not held:
                raise BackendUnavailableError(
                    "another write of this source holds it", operation="knowledge.ingest"
                )
            await _still_to_publish(job, prior, datasets_read, lease)
            row = _document_row(
                job, parsed, prior=prior, version=version, revision=revision, now=now
            )
            effects = WriteContext.stored(
                row, route="knowledge.ingest", actor=row["actor"], prior=prior
            )
            await _current(job)  # an erased job writes no document row
            in_flight = True
            try:
                landed = await _insert_document(row, prior, parsed.admission)
            except OlderNotRetired:  # the row is in: the publish stands, and its effects
                in_flight, published = False, True
                await discussion_writes.record_turn_map(row, parsed.turn_map)  # never raises
                await document_effects.after_publish(effects)
                raise  # `_AfterRow`: `_finish_published` writes a map that did not land
            in_flight, published = False, True
            await _row_effects(row, parsed, effects, landed=landed, visible=visible)
    except asyncio.CancelledError:
        if in_flight:  # stopped (a pass deadline, a shutdown) with the insert in flight
            lease.let_expire()
        raise
    except Exception as e:
        if in_flight and isinstance(e, _TRANSIENT) and _may_have_landed(e):
            lease.let_expire()
            raise _InsertUncertain(e) from e
        if published:  # whatever failed after the row, the publish stands
            raise _AfterRow(revision, OlderNotRetired.unwrap(e)) from e
        raise
    return job, revision


async def _row_effects(
    row: DocumentInsertRow,
    parsed: Parsed,
    effects: WriteContext,
    *,
    landed: bool,
    visible: Sequence[str],
) -> None:
    """What follows a published row (landed, or committed and owed to ClickHouse): its
    turn map first, then the counts, the earlier versions' datasets and, once the row is
    in ClickHouse (`landed`), its effects. A map that fails never skips them:
    TurnMapDeferred after them sends the job to `_AfterRow`, whose `_finish_published`
    writes it."""
    org, ns, uri = row["org"], row["namespace"], row["source_uri"]
    mapped = await discussion_writes.record_turn_map(row, parsed.turn_map)
    hidden_reads.count_marked(parsed.rendered.spans, visible)
    await datasets_repo.forget(org, ns, [uri], before=row["version"])
    if landed:
        await document_effects.after_publish(effects)
    if parsed.turn_map is not None and not mapped:
        raise discussion_writes.TurnMapDeferred(uri)


def _document_row(
    job: dict[str, Any],
    parsed: Parsed,
    *,
    prior: DocumentRow | None,
    version: int,
    revision: int,
    now: datetime,
) -> DocumentInsertRow:
    """The loom.documents row the job publishes over `prior`: its extracted text and the
    spans of the passages the original hid, original and artifact, at `version` and
    `revision`."""
    checked = parsed.artifact.attrs.get("hidden_checked") is True
    return documents_repo.build_document_row(
        **_author(job),
        prior=prior,
        org=job["org"],
        namespace=job["namespace"],
        source_uri=job["source_uri"],
        title=job["title"],
        description=job["description"],
        content=parsed.rendered.content,
        hidden_checked=int(checked),
        hidden_json=hidden_text.spans_json(parsed.rendered.spans, checked=checked),
        tags=list(job["tags"]),
        metadata=job["metadata"],
        version=version,
        ingested_at=now,
        blob_path=job["sha256"],
        blob_size=parsed.original_size,
        blob_content_type=job["content_type"],
        original_filename=job["filename"],
        revision=revision,
        format=parsed.artifact.format,
        artifact_sha256=parsed.artifact_sha256,
        parser=f"{parsed.artifact.parser}/{parsed.artifact.parser_version}",
        coverage=json.dumps(parsed.artifact.coverage.to_dict(), sort_keys=True),
        ingestion_id=job["ingestion_id"],
    )


def _may_have_landed(e: Exception) -> bool:
    """Whether a transient failure of the document's insert may still have written it:
    a ClickHouse insert that failed may land later; a Postgres commit only when its
    answer was lost."""
    if isinstance(e, PostgresUnavailableError):
        return pg.may_have_committed(e)
    return True


async def _insert_document(
    row: DocumentInsertRow,
    prior: DocumentRow | None,
    admission: DocumentAdmission,
    *,
    rechunked: bool = True,
) -> bool:
    """The document row, then, when the run wrote chunks at its version (`rechunked`),
    the older versions' chunks retired (`retire_older`); False when the row is committed
    and still owed to ClickHouse (Postgres authority). OlderNotRetired when only the
    retirement failed, the row in; JobFailed when a write of the source committed since
    `prior` was read, or the source is new and its org at its documents limit."""
    try:
        await documents_repo.insert_one(
            row,
            admission=admission,
            over=documents_repo.version_of(prior),
            retire_older=rechunked,
            chunked=rechunked,
        )
    except HeadMoved as e:
        raise JobFailed("revision_conflict", "another write of the source committed first") from e
    except QuotaExceededError as e:  # not transient: no retry embeds it again
        raise JobFailed("quota_exceeded", e.message) from e
    except PublicationPending:  # committed: the delivery worker publishes it and the retirement
        return False
    return True


async def _refuse_early(job: dict[str, Any]) -> None:
    """End the job before anything is extracted or embedded when the review refuses it
    over the source's newest row (advisory: the publish judges again under the claim),
    or when it is a new source of an org at its documents limit."""
    # not served: a write's prior row; the write serves no text
    org, ns, uri = job["org"], job["namespace"], job["source_uri"]
    prior = await documents_repo.get_one(org, ns, uri, include_superseded=True)
    await _judge(job, prior)
    room = await org_quota.room(org, org_quota.DOCUMENTS)
    if room is None or room > 0:
        return
    try:
        org_quota.refuse_past_room(org, org_quota.DOCUMENTS, documents_repo.new_source(prior), room)
    except QuotaExceededError as e:
        raise JobFailed("quota_exceeded", e.message) from e


def _due_after(attempts: int) -> datetime:
    """When a job that spent `attempts` is due again: `_RETRY_BASE_S` after the first,
    the wait doubling per attempt up to `_RETRY_MAX_S`."""
    return _now() + timedelta(seconds=min(_RETRY_BASE_S * 2 ** (attempts - 1), _RETRY_MAX_S))


async def _retry_or_fail(job: dict[str, Any], e: Exception) -> str:
    """After a transient failure: back to pending with a doubling delay, or
    failed once the attempts are spent."""
    attempts = int(job["attempts"])
    if attempts >= settings.knowledge_ingest_max_attempts:
        return await _end(job, "failed", "retries_exhausted", str(e))
    # Retired before it waits, so search does not serve them meanwhile.
    await _retire_unpublished(job)
    await _save(
        job,
        state="pending",
        error_code="retrying",
        error_message=str(e)[:2000],
        next_attempt_at=_due_after(attempts),
    )
    return "pending"


async def _run_again(job: dict[str, Any]) -> str:
    """Back to pending at once, the attempt not counted: the run stopped for
    another write (an approval), not for a failure."""
    await _retire_unpublished(job)
    await _save(
        job,
        state="pending",
        attempts=int(job["attempts"]) - 1,
        next_attempt_at=datetime.now(UTC).replace(tzinfo=None),
    )
    return "pending"


async def _after_failure(job: dict[str, Any], e: Exception) -> str:
    """The state a run that raised `e` leaves its job in; JobGone and LeaseLost propagate
    (`take_and_run`: nothing more is written for the run). Called while `e` is handled."""
    if isinstance(e, JobFailed):
        return await _end(job, "cancelled" if e.code == "cancelled" else "failed", e.code, str(e))
    if isinstance(e, _AfterRow):  # the row was written: the retire of older chunks runs again
        log.warning(
            "knowledge_ingest: job %s published; a step after its row failed: %s",
            job["ingestion_id"],
            error_summary(e.cause),
            exc_info=e.cause,  # its own cause chain, as the funnel raised it
        )
        return await _finish_published(await _current(job), e.revision, counted=True)
    if isinstance(e, _InsertUncertain):
        log.warning(
            "knowledge_ingest: job %s: the document insert failed (%s) and may yet land;"
            " its next run settles it",
            job["ingestion_id"],
            type(e.cause).__name__,
        )
        return "processing"
    if isinstance(e, datasets.ApprovalLanded):
        return await _run_again(job)
    if isinstance(e, _TRANSIENT):
        return await _retry_or_fail(job, e)
    if isinstance(e, JobGone | LeaseLost):
        raise e
    # one defective job must not stall the queue (logged with its traceback)
    log.exception("knowledge_ingest: job %s failed", job["ingestion_id"])
    return await _end(job, "failed", "internal", type(e).__name__)


async def run(job: dict[str, Any], lease: Any) -> str:
    """Run one open job to its next state; returns that state. The caller
    holds the job's `lease`, renewed; the publish refuses once it is lost.
    A job whose attempts are spent fails before any work: a run that never
    finished (a pass cancelled at its deadline, a process that died) did not
    count its failure."""
    if int(job["attempts"]) >= settings.knowledge_ingest_max_attempts:
        return await _end(
            job, "failed", "retries_exhausted", "earlier runs stopped before they finished"
        )
    job = await _save(
        job, state="processing", stage=ingestions.PARSE, attempts=int(job["attempts"]) + 1
    )
    if _is_recheck(job):
        return await _run_recheck(job, lease)
    try:
        await _refuse_early(job)
        parsed = await _parse(job)
        job = await _save(
            job,
            stage=ingestions.EMBED,
            format=parsed.artifact.format,
            title=parsed.title,
            metadata=parsed.metadata,
            artifact_sha256=parsed.artifact_sha256,
            coverage=json.dumps(parsed.artifact.coverage.to_dict(), sort_keys=True),
            warnings=list(parsed.artifact.warnings),
        )
        inputs = [embedding_text(_context(job, c), c.text) for c in parsed.chunks]
        vectors, reused = await _vectors(job, inputs)
        job, revision = await _publish(job, parsed, vectors, lease)
    except Exception as e:  # noqa: BLE001 — every failure ends in a job state (`_after_failure`)
        return await _after_failure(job, e)
    state = "ready" if parsed.artifact.coverage.complete else "partial"

    await _save(
        job,
        state=state,
        stage="",
        revision=revision,
        chunks=len(parsed.chunks),
        error_code="",
        error_message="",
    )
    log.info(
        "knowledge_ingest: %s/%s %s published revision %d (%d chunks, %d vectors reused)",
        job["org"],
        job["namespace"],
        job["source_uri"],
        revision,
        len(parsed.chunks),
        reused,
    )
    return state


# ---- Hidden-text recheck (`knowledge.ingest recheck_hidden`) ----

# What a recheck run that raised counts as in `loom.knowledge.hidden_recheck`: a changed
# text or revision by its code, else the state `_after_failure` left the job in. A job back
# to pending, or whose insert may yet land, runs again (`retried`); one whose row landed is
# `published`; a failed or cancelled one counts as itself.
_RECHECK_FAILED = {"text_changed": "text_changed", "revision_conflict": "conflict"}
_RECHECK_SETTLED = {
    "pending": "retried",
    "processing": "retried",
    "ready": "published",
    "partial": "published",
}


def _raised_outcome(e: Exception, state: str) -> str:
    if isinstance(e, JobFailed) and e.code in _RECHECK_FAILED:
        return _RECHECK_FAILED[e.code]
    return _RECHECK_SETTLED.get(state, state)


def _is_recheck(job: dict[str, Any]) -> bool:
    return json.loads(job["options"] or "{}").get("recheck_hidden") is True


@dataclass(frozen=True)
class _Recheck:
    """What a recheck read and extracted, for its publish."""

    live: DocumentRow  # the live row whose text the extraction matched
    rendered: hidden_text.Rendered
    checked: bool  # whether the extraction checked for hidden text
    artifact: Artifact
    artifact_sha256: str  # '' for a synced document, whose artifact is not stored


async def _rechecked(job: dict[str, Any]) -> _Recheck:
    """The live document's original extracted again and rendered as its text was;
    JobFailed `revision_conflict` when the revision is no longer the one asked for, and
    `text_changed` when the text differs from it (nothing is published either way)."""
    from server.knowledge.domain import convert
    from server.knowledge.store import blobs

    artifact, _ = await _extract(job)
    blocks = json.loads(job["options"])["rendering"] == "blocks"
    rendered = render_text(artifact) if blocks else convert.artifact_markdown(artifact)
    # not served: the live row a recheck compares its extraction with
    live = await documents_repo.get_one(job["org"], job["namespace"], job["source_uri"])
    if live is None or live.revision != int(job["expected_revision"]):
        raise JobFailed("revision_conflict", "the document changed before it was re-checked")
    # Exactly, not by `content_sha256`, which folds whitespace and NFKC forms: the spans are
    # offsets into this text, and on a text that differs they would mark the wrong words.
    if rendered.content != live.content:
        raise JobFailed(
            "text_changed",
            f"the extracted text differs from revision {live.revision}; nothing was published",
        )
    sha = ""
    if blocks:  # an ingested document serves its artifact
        await _current(job)  # an erased job stores no extracted text
        sha = await blobs.put(
            job["org"], job["namespace"], artifact.to_json(), uploader=str(job["user_id"])
        )
    return _Recheck(live, rendered, artifact.attrs.get("hidden_checked") is True, artifact, sha)


async def _run_recheck(job: dict[str, Any], lease: Any) -> str:
    """A hidden-text recheck: the live revision published again, its text unchanged, with
    the passages its original hid marked (`_publish_recheck`)."""
    try:
        r = await _rechecked(job)
        job = await _save(
            job,
            format=r.artifact.format,
            artifact_sha256=r.artifact_sha256,
            coverage=json.dumps(r.artifact.coverage.to_dict(), sort_keys=True),
            warnings=list(r.artifact.warnings),
        )
        chunks, rechunked = await _publish_recheck(job, r, lease)
    except Exception as e:  # noqa: BLE001 — every failure ends in a job state (`_after_failure`)
        # JobGone and LeaseLost propagate uncounted: the job was erased or is another run's.
        state = await _after_failure(job, e)
        metrics.record_hidden_recheck(outcome=_raised_outcome(e, state))
        return state
    metrics.record_hidden_recheck(outcome="reflagged" if rechunked else "checked")
    await _save(
        job,
        state="ready",
        stage="",
        revision=r.live.revision,
        chunks=chunks,
        error_code="",
        error_message="",
    )
    log.info(
        "knowledge_ingest: %s/%s %s rechecked for hidden text at revision %d (%d passages)",
        job["org"],
        job["namespace"],
        job["source_uri"],
        r.live.revision,
        len(r.rendered.spans),
    )
    return "ready"


async def _recut_rows(job: dict[str, Any], r: _Recheck, *, version: int) -> list[ChunkInsertRow]:
    """A synced document's chunks cut again with its new hidden passages apart, so no
    context or section path names a heading the original hid: each one's stored vector
    reused when its embedding input is unchanged, the rest embedded."""
    from server.embedding import get_embedder
    from server.knowledge.app.writes import chunk_contexts, chunk_text, embedding_texts
    from server.knowledge.store import chunks as chunks_repo

    live = r.live
    chunks = chunk_text(
        live.content,
        what="the document",
        marks=hidden_text.HiddenMarks(r.rendered.spans, r.checked),
    )
    contexts = chunk_contexts(chunks, live.title, live.description)
    vectors, _ = await _vectors(job, embedding_texts(chunks, contexts))
    ranges = [(c.char_start, c.char_start + len(c.text)) for c in chunks]
    embedder = get_embedder()
    return chunks_repo.build_chunk_rows(
        org=live.org,
        namespace=live.namespace,
        source_uri=live.source_uri,
        title=live.title,
        chunks=chunks,
        hidden=hidden_text.chunk_marks(ranges, r.rendered.spans, live.hidden_visible),
        contexts=contexts,
        embeddings=vectors,
        tags=list(live.tags),
        metadata=live.metadata,
        doc_version=version,
        revision=live.revision,
        doc_format=live.format,
        embedding_model=embedder.model_name,
        embedding_dim=embedder.dim,
        now=datetime.now(UTC).replace(tzinfo=None),
        author={c: str(getattr(live, c)) for c in datasets_repo.AUTHOR},
    )


async def _rechunk_or_reflag(job: dict[str, Any], r: _Recheck, version: int) -> tuple[int, bool]:
    """The revision's chunks for the recheck's row at `version`: cut again when the new
    passages change the section split of a synced document's text (`shape_changed`), else
    copied with their hidden flags set from the new passages when any changes. The chunk
    count, and whether chunks were written at `version`."""
    from server.knowledge.store import chunks as chunks_repo

    # not served: the chunks' text is only located in the extracted text
    live = r.live
    org, ns, uri = live.org, live.namespace, live.source_uri
    new_ranges = [(sp.start, sp.end) for sp in r.rendered.spans]
    # An ingested document's chunks follow its blocks, which a hidden passage never opens.
    if not live.format and hidden_text.shape_changed(
        live.content, hidden_text.row_ranges(live), new_ranges
    ):
        rows = await _recut_rows(job, r, version=version)
        # Recorded before the insert, so a run that stops after it is retired.
        await _save(job, stage=ingestions.PUBLISH, doc_version=version)
        await chunk_writes.insert_chunks(rows)
        return len(rows), True
    stored = await chunks_repo.revision_chunks(
        org, ns, uri, revision=live.revision, upto_version=live.version, content=True
    )
    marks = hidden_text.chunk_marks(
        hidden_text.locate(r.rendered.content, [c.content for c in stored]),
        r.rendered.spans,
        live.hidden_visible,
    )
    if all(
        (m.reason, m.passage, m.hidden) == (c.reason, c.passage, c.hidden)
        for m, c in zip(marks, stored, strict=True)
    ):
        return len(stored), False
    flags = chunks_repo.ChunkFlags(
        idx=tuple(c.chunk_idx for c in stored),
        reason=tuple(m.reason for m in marks),
        passage=tuple(m.passage for m in marks),
        hidden=tuple(m.hidden for m in marks),
    )
    await _save(job, stage=ingestions.PUBLISH, doc_version=version)
    if not await chunk_writes.copy_revision(
        org,
        ns,
        uri,
        revision=live.revision,
        upto_version=live.version,
        to_namespace=ns,
        to_version=version,
        to_revision=live.revision,
        flags=flags,
    ):
        raise BackendUnavailableError(
            "the re-marked chunks did not all land", operation="knowledge.ingest"
        )
    return len(stored), True


def _recheck_row(
    job: dict[str, Any], r: _Recheck, head: DocumentRow, version: int
) -> DocumentInsertRow:
    """The recheck's row over `head`: its text, revision and writer kept, the passages the
    original hid marked, and for an ingested document the new artifact."""
    artifact = r.artifact
    extracted: dict[str, Any] = (
        {
            "artifact_sha256": r.artifact_sha256,
            "parser": f"{artifact.parser}/{artifact.parser_version}",
            "coverage": json.dumps(artifact.coverage.to_dict(), sort_keys=True),
        }
        if r.artifact_sha256
        else {}
    )
    return documents_repo.build_document_row(
        head,
        version=version,
        ingestion_id=job["ingestion_id"],
        hidden_checked=int(r.checked),
        hidden_json=hidden_text.spans_json(r.rendered.spans, checked=r.checked),
        **extracted,
    )


async def _head_to_recheck(live: DocumentRow) -> DocumentRow:
    """The source's head, read under its claim and judged for the recheck's route;
    JobFailed `revision_conflict` when it moved since `live` was read."""
    org, ns, uri = live.org, live.namespace, live.source_uri
    heads = await source_claims.heads_under_claim(org, ns, {uri: live})
    head = heads.rows[uri]
    if uri in heads.moved or head is None or head.superseded_at is not None:
        raise JobFailed("revision_conflict", "the document changed while it was re-checked")
    await document_rules.judge(
        "internal:recheck-hidden",
        org=org,
        namespace=ns,
        uri=uri,
        actor=RECHECK_HIDDEN_ACTOR,
        prior=head,
    )
    return head


async def _publish_recheck(job: dict[str, Any], r: _Recheck, lease: Any) -> tuple[int, bool]:
    """The recheck's row over the live head, under the source's claim, after its chunks
    (`_rechunk_or_reflag`); JobFailed `revision_conflict` when the head moved since it was
    read. Returns the chunk count and whether chunks were written. Failures are settled
    as `_publish`'s are."""
    org, ns, uri = job["org"], job["namespace"], job["source_uri"]
    if await _cancelled(job):
        raise JobFailed("cancelled", "cancelled before it was published")
    await _retire_unpublished(job)  # an earlier run's half-done publish
    live = r.live
    version = documents_repo.version_past(live.version)
    chunks, rechunked = await _rechunk_or_reflag(job, r, version)
    if not lease.held:  # another worker may have taken the job: it publishes, not this run
        raise LeaseLost(f"knowledge-ingest:{job['ingestion_id']}")
    in_flight = published = carried = False
    try:
        async with source_claims.holding_source(org, ns, uri):
            if await _cancelled(job):
                raise JobFailed("cancelled", "cancelled before it was published")
            head = await _head_to_recheck(live)
            row = _recheck_row(job, r, head, version)
            # The row keeps the head's text, and so its hash: the suites' read admits it.
            admission = await document_gate.admit(org, ns, [(uri, row["content_sha256"])])
            if head.format:  # an ingested document's tables keep serving
                await datasets.carry(org, ns, uri, head.version, version)
                carried = True
            effects = WriteContext.stored(
                row, route="knowledge.ingest", actor=RECHECK_HIDDEN_ACTOR, prior=head
            )
            await _current(job)  # an erased job writes no document row
            in_flight = True
            try:
                landed = await _insert_document(row, head, admission, rechunked=rechunked)
            except OlderNotRetired:  # the row is in: the publish stands, and its effects
                in_flight, published = False, True
                await document_effects.after_publish(effects)
                raise
            in_flight, published = False, True
            if landed:
                await document_effects.after_publish(effects)
    except asyncio.CancelledError:
        if in_flight:
            lease.let_expire()
        raise
    except Exception as e:
        if in_flight and isinstance(e, _TRANSIENT) and _may_have_landed(e):
            lease.let_expire()
            raise _InsertUncertain(e) from e
        if published:
            raise _AfterRow(live.revision, OlderNotRetired.unwrap(e)) from e
        if carried:  # shielded: a cancelled run's cleanup still runs
            await asyncio.shield(datasets_repo.forget(org, ns, [uri], only=version))
        raise
    return chunks, rechunked


async def take_and_run(job: dict[str, Any]) -> str | None:
    """Run `job` under its lease, renewed, after reading it again under the
    lease: None when another worker holds it, it is no longer open, it waits behind
    an earlier open job of its source (`_take`), an erasure deleted it while it ran,
    or the lease was lost (the job is another worker's then, and this run writes
    nothing more)."""
    taken = await _take(job)
    if taken is None:
        return None
    lease, row = taken
    reset = _RUN_TOKEN.set(None if row is None else lease.token)
    try:
        async with lease.renewed():
            current = row if row is not None else await _read(job)
            if current is None or current["state"] not in OPEN_STATES:
                return None
            # A due row read from a lagging replica can name a job that has since been put
            # back to wait out a retry delay: it is not due yet. Only a due time moved past
            # the row's counts, so a fresh job whose writer's clock runs ahead of this one
            # is not held back.
            now = datetime.now(UTC).replace(tzinfo=None)
            if current["state"] == "pending" and current["next_attempt_at"] > max(
                now, job["next_attempt_at"]
            ):
                return None
            # Its own publish first: a published revision stays published, even
            # if a cancel came after it.
            if (revision := await _own_publish(current)) is not None:
                return await _finish_published(current, revision, counted=False)
            if await _overtaken(current):
                return await _end(
                    current,
                    "failed",
                    "revision_conflict",
                    "a later write of this source landed after this job began to publish",
                )
            if await _cancelled(current):
                return await _end(
                    current, "cancelled", "cancelled", "cancelled before it was published"
                )
            return await run(current, lease)
    except JobGone:
        log.info("knowledge_ingest: job %s was erased while it ran", job["ingestion_id"])
        return None
    except LeaseLost:
        log.warning("knowledge_ingest: lost the lease of job %s", job["ingestion_id"])
        return None
    finally:
        _RUN_TOKEN.reset(reset)


async def _take(job: dict[str, Any]) -> tuple[leases.Lease, dict[str, Any] | None] | None:
    """The lease a run of `job` holds it under, and the job as the take read it when
    Postgres holds it (None: the run reads it under the lease, `_read`); None when another
    run holds it, or it is gone, expired, ended or waits behind an earlier open job of its
    source.

    Under ClickHouse alone the lease is the deployment-wide one on the job's id. Under the
    Postgres authority a job Postgres holds is taken there (`pg_jobs.take`: its row's token
    and `lease_until`, no Keeper statement), ClickHouse's version first adopted when an
    older build wrote a newer one, and its saves carry the take's token; one only
    ClickHouse holds (an older build queued it, or an erasure or the expiry deleted it from
    Postgres) runs in ClickHouse alone, as under the ClickHouse authority (rolling upgrades,
    rule 40), under a lease row on its id (`leases.RowLease`). A held job whose projection
    did not land (an ended one has no next save to repair it) is projected again here, each
    time the queue offers it."""
    name = f"knowledge-ingest:{job['ingestion_id']}"
    if not pg.enabled():
        lease = await leases.take(name, ttl_s=JOB_LEASE_S)
        return None if lease is None else (lease, None)
    key = (job["org"], job["namespace"], job["ingestion_id"])
    held, projected = await ingest_jobs.both(*key)
    if (
        held is not None
        and held["updated_at"] < datetime.now(UTC).replace(tzinfo=None) - pg_jobs.TTL
    ):
        return None  # expired: `pg_jobs.expire` deletes it, and ClickHouse's queue skips it
    if held is None:
        if projected is None:
            return None
        lease = await leases.take(name, ttl_s=JOB_LEASE_S)
        return None if lease is None else (lease, None)
    if projected is not None and int(projected["version"]) > int(held["version"]):
        await pg_jobs.adopt(projected)
        held = projected
    elif projected is None or int(projected["version"]) < int(held["version"]):
        # Read again durably: a version only the primary holds (a save whose commit wait
        # was cut off) projected to ClickHouse would come back through `adopt` after a
        # failover lost it.
        durable = await pg_jobs.get(*key, durable=True)
        if durable is not None and int(durable["version"]) == int(held["version"]):
            await pg_jobs.project(durable)
    if held["state"] not in OPEN_STATES:
        return None
    if await ingest_jobs.earlier_open(held):
        return None
    taken = await pg_jobs.take(*key, ttl_s=JOB_LEASE_S)
    return None if taken is None else (taken, taken.row)


async def _read(job: dict[str, Any]) -> dict[str, Any] | None:
    """The job ClickHouse holds, read again under the lease on its id; None when it is
    gone, or under the Postgres authority while an earlier job of its source Postgres holds
    is open, whose projection may not have landed."""
    # Sequentially consistent: the run that held the lease before may have just ended
    # the job on another replica, and the worker takes the next job at once.
    with sequential_reads():
        current = await ingestions.get_ingestion(job["org"], job["namespace"], job["ingestion_id"])
    if pg.enabled() and current is not None and await pg_jobs.earlier_open(current):
        return None
    return current
