"""knowledge.ingest / ingest_status / ingest_cancel: a job that has the extractor
service extract an upload, or the server convert a transcript upload, and publishes it
as a document revision (`ingest_run`); knowledge.formats: the formats those services
read, and the ones the server converts.

An ingest names an upload of the same namespace that the caller made and that
has not expired; the job carries the caller's authorship, so the worker writes
the document as theirs. A status read is the namespace's viewers'; a cancel
the namespace's writers'.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Any

from server.core import org_quota, pg
from server.core.document_formats import (
    DEFAULT_FORMAT,
    KNOWN_FORMATS,
    SERVER_FORMATS,
    format_of,
    legacy_extensions,
    names_of,
)
from server.core.errors import NotFoundError, PreconditionFailedError, ValidationError
from server.knowledge.api.models_knowledge import (
    KnowledgeFormat,
    KnowledgeFormatsInput,
    KnowledgeFormatsOutput,
    KnowledgeIngestCancelInput,
    KnowledgeIngestCancelOutput,
    KnowledgeIngestInput,
    KnowledgeIngestOutput,
    KnowledgeIngestStatusInput,
    KnowledgeIngestStatusOutput,
)
from server.knowledge.app import document_rules, hidden_visible, ingest_jobs, legal_holds
from server.knowledge.app.extractors import format_availability
from server.knowledge.domain import hidden_text, mark_notes
from server.knowledge.domain.ingest_states import OPEN_STATES, published_waiting
from server.knowledge.domain.sources import json_object
from server.knowledge.store import ingestions, pg_uploads
from server.settings import settings


def _uuid(value: str) -> str | None:
    try:
        return str(uuid.UUID(value))
    except ValueError:
        return None


# What a recheck takes: the document's address and the caller's identity. The other fields
# describe an upload, and a recheck keeps the live document's (`upload_id` is refused apart).
_RECHECK_FIELDS = frozenset(
    {"org", "namespace", "source_uri", "recheck_hidden", "upload_id", "agent", "session_id"}
)


def _queued(row: dict[str, Any]) -> KnowledgeIngestOutput:
    return KnowledgeIngestOutput(
        ingestion_id=row["ingestion_id"],
        state="pending",
        source_uri=row["source_uri"],
        namespace=row["namespace"],
    )


async def _recheck(input: KnowledgeIngestInput) -> KnowledgeIngestOutput:
    """A job that re-extracts the live document from its stored original to check it for
    hidden text (`ingest_run._run_recheck`). It carries the document's identity tuple and
    actor, not the caller's: it writes no text of the caller's, and a synced document
    stays its sync's. A field that describes an upload is refused (422 `recheck_fields`)."""
    # not served: a write's prior row; the write serves no text
    from server.knowledge.store import documents as documents_repo

    if sent := sorted(input.model_fields_set - _RECHECK_FIELDS):
        raise ValidationError(
            mark_notes.refusal_text("recheck_fields", fields=", ".join(sent)),
            reason="recheck_fields",
            fields=sent,
        )
    await hidden_visible.require_fleet()  # an older worker would publish a new revision
    live = await documents_repo.get_one(
        input.org, input.namespace, input.source_uri, own_write=True
    )
    if live is None:
        raise NotFoundError("no live document at this source_uri")
    metadata = json_object(live.metadata)
    rendering = hidden_text.rendering_of(live.format, metadata)
    if rendering is None:
        raise ValidationError(mark_notes.refusal_text("not_extracted"), reason="not_extracted")
    if not documents_repo.serves_original(live):
        raise PreconditionFailedError(mark_notes.refusal_text("no_original"), reason="no_original")
    fmt = live.format or str(metadata["ingested_format"])
    row = ingestions.ingestion_row(
        org=input.org,
        namespace=input.namespace,
        ingestion_id=str(uuid.uuid4()),
        source_uri=input.source_uri,
        upload_id="",
        sha256=live.blob_path,
        filename=live.original_filename,
        content_type=live.blob_content_type,
        title=live.title,
        description=live.description,
        tags=list(live.tags),
        metadata=live.metadata,
        options=json.dumps({"format": fmt, "recheck_hidden": True, "rendering": rendering}),
        expected_revision=live.revision,
        allow_partial=True,
        state="pending",
        agent=live.agent,
        user_id=live.user_id,
        session_id=live.session_id,
        actor=live.actor,
        source_class=live.source_class,
    )
    await ingest_jobs.submit(row)
    return _queued(row)


def _server_format(input: KnowledgeIngestInput, upload: dict[str, Any]) -> str:
    """The format of an upload the server converts (`SERVER_FORMATS`), as the request
    names it or else as the file's name or media type does; '' for one an extractor
    reads."""
    try:
        fmt = format_of(upload["filename"], upload["content_type"], input.options.format)
    except ValueError:  # refused by name when the job runs (`unsupported_format`)
        return ""
    return fmt if fmt in SERVER_FORMATS else ""


async def handle_knowledge_ingest(input: KnowledgeIngestInput) -> KnowledgeIngestOutput:
    # not served: a write's prior row; the write serves no text
    from server.core.ch import own_write_reads
    from server.knowledge.app.writes import authorship, folded_metadata
    from server.knowledge.store import documents as documents_repo

    if bool(input.upload_id) == input.recheck_hidden:
        raise ValidationError(
            mark_notes.refusal_text("upload_or_recheck"), reason="upload_or_recheck"
        )
    if input.recheck_hidden:
        return await _recheck(input)

    # A link or a date the document cannot store is refused here, before the job is queued.
    input = input.model_copy(update={"metadata": folded_metadata(input)})
    author = authorship(input)
    # Under the Postgres authority a key a commit cannot store is refused here (422),
    # before the job spends an extraction and an embedding to fail at its publish.
    documents_repo.check_storable(
        [{"org": input.org, "namespace": input.namespace, "source_uri": input.source_uri, **author}]
    )
    prior = await documents_repo.get_one(
        input.org, input.namespace, input.source_uri, include_superseded=True
    )
    # New text on a repository's document, and an agent's on a protected one, is refused
    # before the job is queued (423), as is an agent's over a published document under
    # Agent drafts (403 review_required: a draft holds text, not an original); the
    # publish judges again under the source's claim.
    await document_rules.judge(
        "knowledge.ingest",
        org=input.org,
        namespace=input.namespace,
        uri=input.source_uri,
        actor=author["actor"],
        prior=prior,
        write_tags=input.tags,
    )
    # So is one dropping a held document's source:* tag (423), checked again at the publish.
    await legal_holds.assert_tags_kept(
        input.org, input.namespace, {input.source_uri: (prior, input.tags)}
    )
    room = await org_quota.room(input.org, org_quota.DOCUMENTS)
    if room is not None and room <= 0:
        # A new source of an org at its documents limit is refused before the job is
        # queued; a new version of a live one is not.
        new = documents_repo.new_source(prior)
        org_quota.refuse_past_room(input.org, org_quota.DOCUMENTS, new, room)
    upload_id = _uuid(input.upload_id)
    upload = None
    if upload_id and pg.enabled():
        upload = await pg_uploads.get(input.org, input.namespace, upload_id)
    elif upload_id:
        # The upload's replica wrote the row; this call may land on another one.
        with own_write_reads():
            upload = await ingestions.get_upload(input.org, input.namespace, upload_id)
    # Another writer's upload is not found either: an upload is its uploader's to ingest.
    if upload is None or upload["actor"] != author["actor"]:
        raise NotFoundError("no upload of this id in the namespace")
    if upload["expires_at"] <= datetime.now(UTC).replace(tzinfo=None):
        raise PreconditionFailedError("the upload expired; upload the file again")
    # A file the server converts has its format named in the job's options, so an older
    # worker, which converts none, fails the job `unsupported_format` instead of storing
    # its bytes as text. Its title stays empty when the ingest names none: the conversion
    # takes the file's own title, else its name (`ingest_run._converted`).
    converted = _server_format(input, upload)
    options = input.options.model_copy(update={"format": converted}) if converted else input.options
    row = ingestions.ingestion_row(
        **author,
        org=input.org,
        namespace=input.namespace,
        ingestion_id=str(uuid.uuid4()),
        source_uri=input.source_uri,
        upload_id=upload["upload_id"],
        sha256=upload["sha256"],
        filename=upload["filename"],
        content_type=upload["content_type"],
        title=input.title or ("" if converted else upload["filename"]),
        description=input.description,
        tags=input.tags,
        metadata=json.dumps(input.metadata, sort_keys=True),
        options=options.model_dump_json(),
        expected_revision=-1 if input.expected_revision is None else input.expected_revision,
        allow_partial=input.allow_partial,
        state="pending",
    )
    await ingest_jobs.submit(row)
    return _queued(row)


def _retrieval(state: str) -> str:
    return {"ready": "ready", "partial": "ready", "failed": "failed", "cancelled": "cancelled"}.get(
        state, "pending"
    )


def _status(job: dict[str, Any], cancelled: bool) -> KnowledgeIngestStatusOutput:
    """The job as the status op answers it. A pending job with a cancel is
    `cancelled` already: no worker will run it (`take_and_run` ends it), unless it
    published and waits only to write its turn map, which a cancel does not undo."""
    waiting = published_waiting(job)
    if cancelled and job["state"] == "pending" and not waiting:
        job = {**job, "state": "cancelled", "error_code": "cancelled"}
        job["error_message"] = "cancelled before it ran"
    expected = int(job["expected_revision"])
    return KnowledgeIngestStatusOutput(
        found=True,
        ingestion_id=job["ingestion_id"],
        source_uri=job["source_uri"],
        state=job["state"],
        stage=job["stage"],
        attempts=int(job["attempts"]),
        error_code=job["error_code"],
        error_message=job["error_message"],
        format=job["format"],
        coverage=json.loads(job["coverage"]) if job["coverage"] else None,
        warnings=list(job["warnings"]),
        chunks=int(job["chunks"]),
        revision=int(job["revision"]),
        expected_revision=None if expected < 0 else expected,
        filename=job["filename"],
        retrieval="ready" if waiting else _retrieval(job["state"]),
        cancel_requested=cancelled,
        created_at=job["created_at"],
        updated_at=job["updated_at"],
    )


async def handle_knowledge_ingest_status(
    input: KnowledgeIngestStatusInput,
) -> KnowledgeIngestStatusOutput:
    from server.core.ch import own_write_reads

    job_id = _uuid(input.ingestion_id)
    with own_write_reads():
        job = await ingest_jobs.get(input.org, input.namespace, job_id) if job_id else None
        if job is None:
            return KnowledgeIngestStatusOutput(found=False, ingestion_id=input.ingestion_id)
        cancelled = await ingest_jobs.cancel_requested(
            input.org, input.namespace, job["ingestion_id"]
        )
    return _status(job, cancelled)


async def handle_knowledge_ingest_cancel(
    input: KnowledgeIngestCancelInput,
) -> KnowledgeIngestCancelOutput:
    """A pending job is cancelled at once; a running one stops before it
    publishes; a finished one, or one that published and waits only to write its turn
    map, stays as it is. The cancel is recorded apart from the job's versions
    (`ingest_jobs.request_cancel`), and the job is read again after it is written:
    still pending then and not published, no worker has started it, and the one that
    takes it reads the cancel first."""
    from server.core.ch import own_write_reads
    from server.knowledge.app.writes import authorship_of

    job_id = _uuid(input.ingestion_id)
    with own_write_reads():
        job = await ingest_jobs.get(input.org, input.namespace, job_id) if job_id else None
        if job is None:
            return KnowledgeIngestCancelOutput(found=False)
        # A published job waiting to write its turn map has nothing left to cancel.
        if job["state"] not in OPEN_STATES or published_waiting(job):
            return KnowledgeIngestCancelOutput(found=True, state=job["state"], cancelled=False)
        job_id = job["ingestion_id"]
        author = authorship_of(
            agent="", session_id="", source_class=None, actor=document_rules.review_actor()
        )
        await ingest_jobs.request_cancel(input.org, input.namespace, job_id, author)
        job = await ingest_jobs.get(input.org, input.namespace, job_id)
    if job is None:  # erased meanwhile
        return KnowledgeIngestCancelOutput(found=False)
    if published_waiting(job):  # it published between the two reads
        return KnowledgeIngestCancelOutput(found=True, state=job["state"], cancelled=False)
    if job["state"] == "pending":
        return KnowledgeIngestCancelOutput(found=True, state="cancelled", cancelled=True)
    if job["state"] == "processing":
        return KnowledgeIngestCancelOutput(found=True, state="processing", cancelled=True)
    # It ended between the two reads: a published revision stays published.
    return KnowledgeIngestCancelOutput(
        found=True, state=job["state"], cancelled=job["state"] == "cancelled"
    )


async def handle_knowledge_formats(input: KnowledgeFormatsInput) -> KnowledgeFormatsOutput:
    """Each known format with the names that select it and whether a configured
    extractor declares it: unknown (None) while the service it goes to cannot be read.
    A format the server converts itself is always available."""
    served = await format_availability()
    formats = []
    for fmt in sorted(KNOWN_FORMATS + SERVER_FORMATS):
        exts, media = names_of(fmt)
        url = "server" if fmt in SERVER_FORMATS else served[fmt]
        formats.append(
            KnowledgeFormat(
                format=fmt,
                extensions=exts,
                media_types=media,
                available=None if url is None else bool(url),
            )
        )
    return KnowledgeFormatsOutput(
        formats=formats,
        max_upload_bytes=settings.knowledge_upload_max_bytes,
        refused_extensions=legacy_extensions(),
        default_format=DEFAULT_FORMAT,
    )
