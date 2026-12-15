"""The privacy removal and purge of documents on the real schema, under either storage
authority (CI runs the file in the ClickHouse parts and in `integration-postgres`): a
removed document leaves every read at once, a purge batch deletes every version and copy
of it in every table that holds one, its original and, at the purge window's rebuild,
its vector copies, `knowledge.restore` answers `purged`, and the audit trail names the
document by its address hash alone.

A defect these fail on: a table of `PURGED_TABLES` a statement does not reach or refuses,
a read that still serves a removed document, an original or a vector copy left, a
document written again at the address losing its live version (before the purge or while
it runs), a re-upload queued since the removal losing its job, a live head still carrying
the removed `doc_id` read as written again, a record marked `purged` while a row is left,
and an audit row that carries the title or the address.

Each case runs the worker's batch on its own records, not a pass, so another test's
records are left alone. Skips without LOOM_CH_HOST.
"""

from __future__ import annotations

import base64
import hashlib
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import pg
from server.knowledge.api.models_knowledge import (
    KnowledgeGetInput,
    KnowledgeRestoreInput,
    KnowledgeSearchInput,
    KnowledgeUpsertInput,
)
from server.knowledge.app import document_removals, ingest_jobs, writes
from server.knowledge.app.removal_audit import address_sha256
from server.knowledge.app.restore import handle_knowledge_restore
from server.knowledge.domain.document_links import target_key
from server.knowledge.domain.removals import NoHolds, Removal
from server.knowledge.store import (
    blobs,
    document_links,
    document_purge,
    documents,
    ingestions,
    pg_jobs,
)
from server.knowledge.store import document_removals as removals_store
from server.knowledge.workers import document_purge as worker
from tests.integration._eventually import wait_until
from tests.integration._in_process import run
from tests.integration._resources import unique_org

ACTOR = "worker:knowledge-retention"
TITLE = "Quarterly roadmap secrets"


async def _add(org: str, ns: str, uri: str, content: str, *, original: bytes = b"") -> Any:
    out = await writes.handle_knowledge_upsert(
        KnowledgeUpsertInput(
            org=org,
            namespace=ns,
            source_uri=uri,
            content=content,
            title=TITLE,
            original_bytes_b64=base64.b64encode(original).decode() if original else None,
        )
    )
    assert out.written, out
    return out


async def _remove(org: str, ns: str, uri: str) -> document_removals.RemoveResult:
    return await document_removals.privacy_remove(
        org, ns, [uri], cause="retention", source=None, pass_id="p_t1", actor=ACTOR, held=NoHolds()
    )


async def _records(org: str, ns: str, state: str) -> list[Removal]:
    return await document_removals.removals_where(org, ns, state=state, limit=100)


async def _purge(org: str, ns: str) -> tuple[int, int, int]:
    """The worker's batch over the namespace's removed records: (purged, left, deferred)."""
    return await worker._purge_batch(org, ns, await _records(org, ns, "removed"), "p_t2")


def _left(ch_client: Any, org: str, ns: str, uri: str) -> dict[str, int]:
    """Rows of the address in each ClickHouse table of `PURGED_TABLES` that has a
    `source_uri` column, every version, no FINAL."""
    tables = [
        t.removeprefix("loom.") for t in document_purge.PURGED_TABLES if t.startswith("loom.")
    ]
    with_uri = {
        str(r[0])
        for r in ch_client.query(
            "SELECT table FROM system.columns WHERE database = 'loom' AND name = 'source_uri'"
            " AND table IN {t:Array(String)}",
            parameters={"t": tables},
        ).result_rows
    }
    out = {}
    for table in sorted(with_uri):
        n = ch_client.query(
            f"SELECT count() FROM loom.{table} WHERE org = {{o:String}}"
            " AND namespace = {n:String} AND source_uri = {u:String}",
            parameters={"o": org, "n": ns, "u": uri},
        ).result_rows[0][0]
        if n:
            out[table] = int(n)
    return out


def _gone(ch_client: Any, org: str, ns: str, uri: str) -> None:
    """No row of the address in any table. The postings' last delete is not waited for
    (`chunk_terms.delete_versions`), so its rows may stay a moment."""
    wait_until(lambda: _left(ch_client, org, ns, uri) == {}, description=f"no row of {uri}")


def _audit(ch_client: Any, org: str, ns: str) -> list[tuple[str, str]]:
    return [
        (str(e), str(s))
        for e, s in ch_client.query(
            "SELECT event_type, subject FROM loom.audit_log WHERE org = {o:String}"
            " AND namespace = {n:String} AND startsWith(event_type, 'knowledge.document.')"
            " ORDER BY ts",
            parameters={"o": org, "n": ns},
        ).result_rows
    ]


def _restore(org: str, ns: str, uri: str) -> Any:
    return run(
        lambda: handle_knowledge_restore(
            KnowledgeRestoreInput(org=org, namespace=ns, source_uri=uri)
        )
    )


# One row of each mark table for the address, as a living document's code marks leave
# them: no op writes a mark on a document without a repo.
_MARKS = (
    "INSERT INTO loom.document_open_marks (org, namespace, source_uri, section_key, cause,"
    " mark_id, worst_state, opened_at, changed_at, version) SELECT {o:String}, {n:String},"
    " {u:String}, 's1', 'code', generateUUIDv4(), 'changed', now64(3), now64(3), 1",
    "INSERT INTO loom.document_marks (org, namespace, source_uri, section_key, cause, mark_id,"
    " open, worst_state, opened_at, changed_at, version) SELECT {o:String}, {n:String},"
    " {u:String}, 's1', 'code', generateUUIDv4(), 1, 'changed', now64(3), now64(3), 1",
    "INSERT INTO loom.document_mark_events (org, day, namespace, source_uri, mark_id, at,"
    " cause, event, opened_at) SELECT {o:String}, today(), {n:String}, {u:String},"
    " generateUUIDv4(), now64(3), 'code', 'opened', now64(3)",
)


def test_a_removed_document_leaves_every_table(ch_client: Any) -> None:
    org, ns, uri = unique_org("dpurge"), f"dp-{uuid.uuid4().hex[:6]}", "notes/roadmap.md"
    original = f"%PDF roadmap original {uuid.uuid4().hex}".encode()

    async def write_and_remove() -> tuple[document_removals.RemoveResult, Any]:
        await _add(org, ns, uri, "First draft of the roadmap.\n\nIt names the launch.")
        await _add(
            org, ns, uri, "Second draft of the roadmap.\n\nIt names the price.", original=original
        )
        return await _remove(org, ns, uri), await documents.get_one(org, ns, uri)

    for insert in _MARKS:
        ch_client.command(insert, parameters={"o": org, "n": ns, "u": uri})
    removed, live = run(write_and_remove)
    assert removed.removed == [uri] and live is None
    before = _restore(org, ns, uri)
    assert (before.restored, before.reason, before.purge_cause) == (False, "purged", "retention")
    held = _left(ch_client, org, ns, uri)
    assert {"documents", "chunks", "chunk_supersessions", "document_parses"} <= set(held)
    assert {"document_open_marks", "document_marks", "document_mark_events"} <= set(held)
    sha = hashlib.sha256(original).hexdigest()
    assert run(lambda: blobs.locate(org, ns, sha)) is not None

    assert run(lambda: _purge(org, ns)) == (1, 0, 0)
    _gone(ch_client, org, ns, uri)
    assert run(lambda: blobs.locate(org, ns, sha)) is None
    (record,) = run(lambda: _records(org, ns, "purged"))
    assert record.source_uri == uri and record.pass_id == "p_t2"
    after = _restore(org, ns, uri)
    assert (after.reason, after.purge_cause, after.doc_id) == ("purged", "retention", record.doc_id)

    events = wait_until(
        lambda: (rows := _audit(ch_client, org, ns)) and len(rows) == 2 and rows,
        description="the removed and purged audit rows",
    )
    assert [e for e, _ in events] == ["knowledge.document.removed", "knowledge.document.purged"]
    for _, subject in events:
        assert address_sha256(uri) in subject
        assert uri not in subject and TITLE not in subject


# A decision mark's rows and a rests_on edge of the address, as the build that links
# decisions leaves them: an open mark, a closed episode and a part's close.
_DECISION_MARKS = (
    "INSERT INTO loom.document_open_marks (org, namespace, source_uri, section_key, cause,"
    " mark_id, worst_state, opened_at, changed_at, version) SELECT {o:String}, {n:String},"
    " {u:String}, '', 'decision', generateUUIDv4(), 'revised', now64(3), now64(3), 1",
    "INSERT INTO loom.document_marks (org, namespace, source_uri, section_key, cause, mark_id,"
    " open, worst_state, opened_at, changed_at, version) SELECT {o:String}, {n:String},"
    " {u:String}, '', 'decision', generateUUIDv4(), 0, 'revised', now64(3), now64(3), 1",
    "INSERT INTO loom.document_mark_events (org, day, namespace, source_uri, mark_id, at,"
    " cause, event, how, opened_at) SELECT {o:String}, today(), {n:String}, {u:String},"
    " generateUUIDv4(), now64(3), 'decision', 'part_closed', 'confirmed', now64(3)",
)


def test_a_removed_document_takes_its_rests_on_edges_and_decision_marks(ch_client: Any) -> None:
    org, ns, uri = unique_org("dpurge"), f"dp-{uuid.uuid4().hex[:6]}", "notes/retries.md"
    key = "decision:" + "c" * 16
    edge = document_links.link_row(
        org=org,
        namespace=ns,
        source_uri=uri,
        kind="rests_on",
        edge_id=str(uuid.uuid4()),
        declared_by="frontmatter",
        target_namespace="team",
        target_uri=key,
        target_key=target_key(org, "team", key),
        target_revision=1,
        target_revision_now=1,
    )

    async def write_link_remove() -> None:
        await _add(org, ns, uri, "Retries rest on a decision.")
        await document_links.insert([edge])
        await _remove(org, ns, uri)

    for insert in _DECISION_MARKS:
        ch_client.command(insert, parameters={"o": org, "n": ns, "u": uri})
    run(write_link_remove)
    marked = {"document_open_marks", "document_marks", "document_mark_events"}
    assert {*marked, "document_links", "document_link_targets"} <= set(
        _left(ch_client, org, ns, uri)
    )
    assert run(lambda: _purge(org, ns)) == (1, 0, 0)
    _gone(ch_client, org, ns, uri)


def test_a_document_written_again_keeps_its_new_version(ch_client: Any) -> None:
    org, ns, uri = unique_org("dpurge"), f"dp-{uuid.uuid4().hex[:6]}", "notes/plan.md"

    async def write_remove_write() -> int:
        await _add(org, ns, uri, "The old plan names a customer.")
        await _remove(org, ns, uri)
        return int((await _add(org, ns, uri, "The new plan names nobody.")).revision)

    revision = run(write_remove_write)
    assert run(lambda: _purge(org, ns)) == (1, 0, 0)
    doc = run(lambda: documents.get_one(org, ns, uri))
    assert doc is not None and doc.content == "The new plan names nobody."
    assert doc.revision == revision
    old = ch_client.query(
        "SELECT count() FROM loom.documents WHERE org = {o:String} AND namespace = {n:String}"
        " AND source_uri = {u:String} AND revision < {r:UInt64}",
        parameters={"o": org, "n": ns, "u": uri, "r": revision},
    ).result_rows[0][0]
    assert old == 0


def test_a_live_head_with_the_removed_id_is_tombstoned_again(ch_client: Any) -> None:
    """A removal that recorded but stopped before its tombstone, as a restore racing it
    leaves the document: the batch tombstones it again, purges it whole and only then
    marks the record purged."""
    org, ns, uri = unique_org("dpurge"), f"dp-{uuid.uuid4().hex[:6]}", "notes/race.md"

    async def write_and_record() -> None:
        await _add(org, ns, uri, "A document a restore brought back.")

        async def no_tombstone(*_: Any) -> None:
            return None

        kept = document_removals._tombstone
        document_removals._tombstone = no_tombstone  # type: ignore[assignment]
        try:
            await _remove(org, ns, uri)
        finally:
            document_removals._tombstone = kept  # type: ignore[assignment]
        assert await documents.get_one(org, ns, uri) is not None

    run(write_and_record)
    assert run(lambda: _purge(org, ns)) == (1, 0, 0)
    assert run(lambda: documents.get_one(org, ns, uri)) is None
    _gone(ch_client, org, ns, uri)
    events = wait_until(
        lambda: (rows := _audit(ch_client, org, ns)) and len(rows) == 3 and rows,
        description="the removed, removed again and purged audit rows",
    )
    assert [e for e, _ in events].count("knowledge.document.removed") == 2


def test_a_transcripts_turn_map_is_purged(ch_client: Any) -> None:
    from tests.integration.test_discussion_turns import _listed, _write_recording

    org, ns = unique_org("dpurge"), f"dp-{uuid.uuid4().hex[:6]}"
    f = _listed(uuid.uuid4().hex[:10])

    async def write_and_remove() -> None:
        await _write_recording(org, ns, f)
        await _remove(org, ns, f["uri"])

    run(write_and_remove)

    def turns() -> int:
        return int(
            ch_client.query(
                "SELECT count() FROM loom.discussion_turns WHERE org = {o:String}"
                " AND namespace = {n:String}",
                parameters={"o": org, "n": ns},
            ).result_rows[0][0]
        )

    assert turns() == 1
    assert run(lambda: _purge(org, ns)) == (1, 0, 0)
    assert turns() == 0
    _gone(ch_client, org, ns, f["uri"])


@pytest.mark.parametrize("cause", ["source_retired", "deleted"])
def test_a_removal_takes_only_a_privacy_cause(cause: str) -> None:
    with pytest.raises(ValueError):
        run(
            lambda: document_removals.privacy_remove(
                "o", "n", ["u"], cause=cause, source=None, pass_id="p", actor=ACTOR, held=NoHolds()
            )
        )


def test_the_record_keeps_the_removal_time(ch_client: Any) -> None:
    org, ns, uri = unique_org("dpurge"), f"dp-{uuid.uuid4().hex[:6]}", "notes/time.md"
    start = datetime.now(UTC)

    async def write_and_remove() -> Removal | None:
        await _add(org, ns, uri, "Text.")
        await _remove(org, ns, uri)
        return await document_removals.removal_of(org, ns, uri)

    record = run(write_and_remove)
    assert record is not None and record.state == "removed" and record.changed_at is not None
    assert record.changed_at.replace(tzinfo=None) >= start.replace(tzinfo=None, microsecond=0)


def test_a_removed_document_leaves_every_read_at_once() -> None:
    """The removal's tombstone takes the document out of `knowledge.get`, search,
    `knowledge.grep`, `context.pack` and `knowledge.citations.check` before any purge."""
    from server.core import background, request_work
    from server.knowledge.api.models_citations import KnowledgeCitationsCheckInput
    from server.knowledge.api.models_grep import KnowledgeGrepInput
    from server.knowledge.app.citations import handle_knowledge_citations_check
    from server.knowledge.app.document_reads import handle_knowledge_get
    from server.knowledge.app.grep import handle_knowledge_grep
    from server.knowledge.app.knowledge_search import handle_knowledge_search
    from server.memory.api.models_context import ContextPackInput
    from server.memory.app.context_pack import handle_context_pack

    org, ns, uri = unique_org("dpurge"), f"dp-{uuid.uuid4().hex[:6]}", "notes/vault.md"
    word = f"vault{uuid.uuid4().hex[:10]}"
    quote = f"the {word} ledger lists the north keys"
    at = {"org": org, "namespace": ns}

    async def reads(revision: int) -> dict[str, bool]:
        with request_work.bind(request_work.RequestWork()):
            got = await handle_knowledge_get(KnowledgeGetInput(**at, source_uri=uri))
            hits = await handle_knowledge_search(
                KnowledgeSearchInput(
                    **at, query=word, namespace_scope="this", search_mode="lexical"
                )
            )
            grep = await handle_knowledge_grep(KnowledgeGrepInput(**at, pattern=word))
            pack = await handle_context_pack(
                ContextPackInput(**at, agent="a", query=word, include_knowledge=True)
            )
            cited = await handle_knowledge_citations_check(
                KnowledgeCitationsCheckInput(
                    **at, citations=[{"ref": {"key": uri, "version": revision}, "quote": quote}]
                )
            )
        return {
            "get": got.found,
            "search": any(h.source_uri == uri for h in hits.results),
            "grep": any(line.source_uri == uri for line in grep.lines),
            "context.pack": word in pack.rendered,
            "citations.check": cited.citations[0].verdict == "found",
        }

    async def write_read_remove_read() -> tuple[dict[str, bool], dict[str, bool]]:
        out = await _add(org, ns, uri, f"Vault notes.\n\nIn short, {quote}.")
        before = await reads(int(out.revision))
        await _remove(org, ns, uri)
        after = await reads(int(out.revision))
        # Under the Postgres authority a read's scan slot is released by a task sent after
        # it answers: it lands before `run` closes the pool, or it opens one on a loop
        # that is about to close.
        assert await background.drain_task_sets(timeout_s=10)
        return before, after

    before, after = run(write_read_remove_read)
    assert all(before.values()), before
    assert not any(after.values()), after


def test_a_write_while_the_purge_runs_keeps_its_version(
    ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A write that lands after step 0 read the floors and before the deletes numbers a
    revision above every one step 0 read: no delete reaches it, in `loom.documents` or
    in the tables with no revision column (a mark of the new document stays)."""
    org, ns, uri = unique_org("dpurge"), f"dp-{uuid.uuid4().hex[:6]}", "notes/race-write.md"
    purge_slice = document_purge._purge_slice
    written: list[int] = []

    async def write_then_purge(*args: Any, **kw: Any) -> int:
        if not written:
            out = await _add(org, ns, uri, "Written while the purge ran.")
            written.append(int(out.revision))
            ch_client.command(_MARKS[1], parameters={"o": org, "n": ns, "u": uri})
        return await purge_slice(*args, **kw)

    async def write_and_remove() -> None:
        await _add(org, ns, uri, "The removed text names a customer.")
        await _remove(org, ns, uri)

    run(write_and_remove)
    monkeypatch.setattr(document_purge, "_purge_slice", write_then_purge)
    run(lambda: _purge(org, ns))
    doc = run(lambda: documents.get_one(org, ns, uri))
    assert doc is not None and doc.content == "Written while the purge ran."
    assert doc.revision == written[0]
    assert _left(ch_client, org, ns, uri)["document_marks"] == 1


async def _queue(org: str, ns: str, uri: str) -> str:
    """A pending ingestion job of the address, as `knowledge.ingest` queues one before
    any `loom.documents` row exists."""
    row = ingestions.ingestion_row(
        org=org,
        namespace=ns,
        ingestion_id=str(uuid.uuid4()),
        source_uri=uri,
        upload_id=str(uuid.uuid4()),
        sha256="0" * 64,
        state="pending",
    )
    await ingest_jobs.submit(row)
    return str(row["ingestion_id"])


async def _fail(org: str, ns: str, ingestion_id: str) -> None:
    """End the Postgres job as a run that failed it does."""
    lease = await pg_jobs.take(org, ns, ingestion_id, ttl_s=60)
    assert lease is not None
    saved = await pg_jobs.save(ingestions.ingestion_row(lease.row, state="failed"), lease.token)
    assert saved == "saved"


def _queue_around_the_removal(
    monkeypatch: pytest.MonkeyPatch, org: str, ns: str, uri: str
) -> tuple[tuple[int, int], list[str]]:
    """Queue a job of the address before its removal, one after it and one while the
    first batch runs. Answers that batch and the three job ids in that order."""
    purge_slice = document_purge._purge_slice
    queued: list[str] = []

    async def queue_then_purge(*args: Any, **kw: Any) -> int:
        queued.append(await _queue(org, ns, uri))
        return await purge_slice(*args, **kw)

    async def write_queue_remove_queue() -> None:
        await _add(org, ns, uri, "The removed text names a customer.")
        queued.append(await _queue(org, ns, uri))
        await _remove(org, ns, uri)
        queued.append(await _queue(org, ns, uri))

    run(write_queue_remove_queue)
    monkeypatch.setattr(document_purge, "_purge_slice", queue_then_purge)
    batch = run(lambda: _purge(org, ns))
    monkeypatch.setattr(document_purge, "_purge_slice", purge_slice)
    return batch, queued


def _only_the_removed_job_went(org: str, ns: str, uri: str, queued: list[str]) -> None:
    """The job queued before the removal is gone, the two queued since it stay, and the
    record reads `purged`."""
    before, after, during = queued
    jobs = {i: run(lambda i=i: ingest_jobs.get(org, ns, i)) for i in queued}
    assert jobs[before] is None
    assert jobs[after] is not None and jobs[during] is not None
    (record,) = run(lambda: _records(org, ns, "purged"))
    assert record.source_uri == uri


@pytest.mark.skipif(pg.enabled(), reason="the ClickHouse authority's ingestion jobs")
def test_a_job_queued_since_the_removal_stays(monkeypatch: pytest.MonkeyPatch) -> None:
    """The job queued before the removal goes with the document; a re-upload queued after
    the removal, before the pass or while the purge runs, has no `loom.documents` row yet
    and keeps its job. The record reads `purged`."""
    org, ns, uri = unique_org("dpurge"), f"dp-{uuid.uuid4().hex[:6]}", "notes/requeued.md"
    batch, queued = _queue_around_the_removal(monkeypatch, org, ns, uri)
    assert batch == (1, 0, 0)
    _only_the_removed_job_went(org, ns, uri, queued)


@pytest.mark.skipif(not pg.enabled(), reason="the Postgres authority's ingestion jobs")
def test_an_open_job_holds_the_record_until_it_ends(monkeypatch: pytest.MonkeyPatch) -> None:
    """Under the Postgres authority the job queued before the removal stays while it is
    open and holds the record `removed`. Once that job failed, the next batch takes it,
    and the jobs queued since the removal stay."""
    org, ns, uri = unique_org("dpurge"), f"dp-{uuid.uuid4().hex[:6]}", "notes/requeued.md"
    batch, queued = _queue_around_the_removal(monkeypatch, org, ns, uri)
    before = queued[0]
    assert batch == (0, 1, 0)
    assert run(lambda: ingest_jobs.get(org, ns, before)) is not None
    run(lambda: _fail(org, ns, before))
    assert run(lambda: _purge(org, ns)) == (1, 0, 0)
    _only_the_removed_job_went(org, ns, uri, queued)


def test_an_indexed_documents_vector_copies_leave_at_the_windows_rebuild(ch_client: Any) -> None:
    """In a namespace with a document vector index, the purge joins the purge window,
    closed by the removal's time plus `PURGE_DUE_BY` (the record's `changed_at` reads as
    naive UTC), and the audit after the window closed rebuilds the index without the
    purged document's copies; another document's copies stay."""
    from server.core.vectors.index import domain as vi
    from tests.integration import _vector_index

    org, ns = unique_org("dpurge"), f"dp-{uuid.uuid4().hex[:6]}"
    uri, kept = "notes/indexed.md", "notes/kept.md"

    def copies(address: str) -> int:
        return int(
            ch_client.query(
                "SELECT count() FROM loom.chunk_vectors WHERE org = {o:String}"
                " AND namespace = {n:String} AND source_uri = {u:String}",
                parameters={"o": org, "n": ns, "u": address},
            ).result_rows[0][0]
        )

    async def index_and_remove() -> str:
        await _vector_index.set_method(org, ns)
        out = await _add(org, ns, uri, "The indexed text names a customer.")
        await _add(org, ns, kept, "Another document of the namespace stays.")
        await _vector_index.build_until_ready(org, ns, model=out.embedding_model)
        await _remove(org, ns, uri)
        # the removal 23 hours old: its window closes at once
        (record,) = await _records(org, ns, "removed")
        (row,) = (
            await removals_store.stored(org, ns, [(record.address_sha256, record.removal_id)])
        ).values()
        old = datetime.now(UTC) - timedelta(hours=23)
        await removals_store.insert([{**row, "changed_at": old}])
        return str(out.embedding_model)

    model = run(index_and_remove)
    assert copies(uri) > 0 and copies(kept) > 0
    assert run(lambda: _purge(org, ns)) == (1, 0, 0)
    (due,) = ch_client.query(
        "SELECT JSONExtractString(detail, 'due_at') FROM loom.chunk_vector_state FINAL"
        " WHERE org = {o:String} AND namespace = {n:String} AND slot = 'purge_due'",
        parameters={"o": org, "n": ns},
    ).result_rows
    closes = datetime.fromisoformat(due[0]).replace(tzinfo=UTC)
    assert closes < datetime.now(UTC) - timedelta(minutes=50)

    async def audit() -> vi.IndexState:
        await _vector_index.audit_due(org, ns)
        return await _vector_index.build_until_ready(org, ns, model=model)

    rebuilt = run(audit)
    assert rebuilt.build == vi.READY
    assert copies(uri) == 0 and copies(kept) > 0
