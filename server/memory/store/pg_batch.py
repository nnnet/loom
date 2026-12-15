"""Publication of committed revisions in batches, under the Postgres authority.

A commit hands its rows, and the search documents its writer built, to this process's
batch (`submit`). One flush sends every commit queued since the last one: one insert into
loom.memory, one into loom.audit_log and one into loom.memory_embeddings, whatever their
namespaces and orgs, then clears every delivered target in one Postgres transaction. So
ClickHouse gets parts at the flush rate, not the write rate.

Flushes start at most 1000 / `pg_publish_interval_ms` a second on average, up to a
second's worth at once (`_wait_for_a_start`): a process writing now and then sends each
write at once, and a busy one sends at most that many inserts a second into each table.
Each commit is sent under its own lease (`Committed.deadline`, `COMMIT_TOKEN`), so the
fencing an erasure or a redaction relies on is the writer's, as when it published alone.
What ClickHouse refuses is sent again commit by commit; a flush it did not answer, and a
commit whose lease ran out in the queue, are left to the delivery worker, each logged with
the stage and the cause that left it (`_fail`). storage-authority.md, "Publication".
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import math
import time
import weakref
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from server.core import lease_writes, pg, pg_lease
from server.core.ch import set_query_tag
from server.core.ch_errors import is_connection_failure, is_passing_state
from server.core.ch_writes import partition_blocks
from server.core.error_summary import error_summary
from server.core.repo_base import _CHClient, _default_client
from server.memory.store import inserts, pg_memory, pg_publish, refusals
from server.memory.store.pg_memory import AUDIT_ROW, MEMORY_ROW, SEARCH_DOC, Committed
from server.memory.store.rows import (
    IdentityKey,
    created_month,
    identity_key,
    search_document_row,
)
from server.settings import settings

log = logging.getLogger(__name__)


@dataclass
class _Entry:
    committed: Committed
    # The search documents the writer built for these rows, at their versions.
    documents: list[dict[str, Any]]
    retried: bool
    ch: _CHClient
    # Resolved once the entry is published, or with why it is not.
    done: asyncio.Future[None]
    queued_at: float
    # What an earlier send of this entry already landed: a retry sends only the rest.
    rows_sent: bool = False
    documents_sent: bool = False
    # The deliveries of documents not sent because their key's head moved on.
    stale: list[tuple[str, str, int]] = field(default_factory=list)
    # Why the entry was left to the delivery worker; None: published.
    error: BaseException | None = None


@dataclass
class _Flush:
    """When a flush started, and its fence admissions so far (`counting_admission`)."""

    started: float
    admissions: list[tuple[float, str]]
    ended: float | None = None

    def took_s(self, now: float) -> float:
        return (now if self.ended is None else self.ended) - self.started

    def fence_wait_s(self) -> float:
        return sum(seconds for seconds, _ in self.admissions)

    def last_fence(self) -> str:
        return next((fence for _, fence in reversed(self.admissions) if fence), "")


@dataclass
class _Batch:
    queue: list[_Entry] = field(default_factory=list)
    # The entries of the flush in progress.
    sending: list[_Entry] = field(default_factory=list)
    task: asyncio.Task[None] | None = None
    # The flushes that may start at once, and when they were last counted
    # (`_wait_for_a_start`).
    tokens: float = math.inf  # full: capped at the bucket's size when first counted
    refilled: float = field(default_factory=time.monotonic)
    # The flush in progress and the one before it, for the hand-off line (`_fail`).
    flush: _Flush | None = None
    ahead: _Flush | None = None


# One batch per event loop: a flush's task and futures belong to the loop that made them.
_batches: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _Batch] = weakref.WeakKeyDictionary()


# The publication of the write this request answered at its commit, and its lease's end.
_own_write: contextvars.ContextVar[tuple[asyncio.Future[None], float] | None] = (
    contextvars.ContextVar("pg_batch_own_write", default=None)
)


def _batch() -> _Batch:
    loop = asyncio.get_running_loop()
    batch = _batches.get(loop)
    if batch is None:
        batch = _batches[loop] = _Batch()
    return batch


async def submit(
    committed: Committed,
    *,
    documents: Sequence[Mapping[str, Any]] = (),
    retried: bool = False,
    ch: _CHClient | None = None,
    wait: bool = True,
) -> None:
    """Queue a commit's publication. With `wait`, return once it is published, or raise
    PublicationPending when it is not by its lease's end. Without, return at once; the
    request's graph fences that read `loom.memory`, and its entity projection, wait for it
    (`own_write_published`)."""
    loop = asyncio.get_running_loop()
    entry = _Entry(
        committed,
        [dict(d) for d in documents],
        retried,
        ch or _default_client(),
        loop.create_future(),
        time.monotonic(),
    )
    batch = _batch()
    batch.queue.append(entry)
    if batch.task is None or batch.task.done():
        # A context of its own: no request's quota key, query tag or budget is charged
        # for the flushes of every org.
        batch.task = loop.create_task(_run(batch), context=contextvars.Context())
    if not wait:
        _own_write.set((entry.done, committed.deadline))
        return
    # A cancelled or timed-out caller leaves its entry queued: the commit stands, and the
    # flush sends it while its lease holds.
    left = committed.deadline - time.monotonic()
    try:
        await asyncio.wait_for(asyncio.shield(entry.done), max(left, 0.0))
    except TimeoutError:
        raise pg_lease.PublicationPending() from None


async def own_write_published() -> None:
    """Wait until the write this request answered at its commit is published, or its lease
    runs out: what a read of ClickHouse that must see that write (a graph fence), or an
    insert that must follow it (its edges), waits for. With none pending, returns at once;
    never raises."""
    own = _own_write.get()
    if own is None:
        return
    done, deadline = own
    if not done.done():
        await asyncio.wait([done], timeout=max(deadline - time.monotonic(), 0.0))


async def drain(timeout_s: float) -> None:
    """Wait, at most `timeout_s`, for this loop's queued commits to be sent: at shutdown.
    What is left is the delivery worker's once its lease runs out."""
    batch = _batches.get(asyncio.get_running_loop())
    if batch is None or batch.task is None or batch.task.done():
        return
    try:
        await asyncio.wait_for(asyncio.shield(batch.task), timeout_s)
    except TimeoutError:
        left = len(batch.queue) + len(batch.sending)
        log.warning("pg_batch: %d commits left to the delivery worker", left)
    except (Exception, asyncio.CancelledError) as e:
        if not batch.task.done():
            raise  # the drain itself was cancelled
        # The flush ended so: it failed its commits already (`_run`), and logged why.
        log.warning("pg_batch: drain ended with the flush: %s", error_summary(e))


def _wait_for_a_start(batch: _Batch) -> float:
    """Seconds before the next flush may start, by a token bucket: flushes start at most
    1000 / `pg_publish_interval_ms` a second on average, and up to a second's worth (at
    least one) at once, so a process that writes now and then sends each write at once."""
    interval_ms = settings.pg_publish_interval_ms
    if settings.pg_projection_wait_ms > 0:
        # A read right after a write waits at the barrier for its flush: the pace leaves
        # it at least half its wait (a live change is not checked against the other).
        interval_ms = min(interval_ms, settings.pg_projection_wait_ms // 2)
    if interval_ms <= 0:
        batch.tokens = math.inf  # no pace: a later one starts with a full bucket
        return 0.0
    rate = 1000 / interval_ms  # flushes a second
    now = time.monotonic()
    batch.tokens = min(max(rate, 1.0), batch.tokens + max(now - batch.refilled, 0.0) * rate)
    batch.refilled = now
    return 0.0 if batch.tokens >= 1 else (1 - batch.tokens) / rate


async def _run(batch: _Batch) -> None:
    """Flush until the queue is empty, one flush at a time, no more often than
    `_wait_for_a_start` allows."""
    set_query_tag("pg_batch.flush")
    try:
        while batch.queue:
            wait = _wait_for_a_start(batch)
            if wait > 0:
                await asyncio.sleep(wait)
            batch.sending, batch.queue = batch.queue, []
            batch.tokens -= 1
            with lease_writes.counting_admission() as admissions:
                flush = _Flush(time.monotonic(), admissions)
                batch.flush = flush
                await _flush(batch.sending)
            flush.ended = time.monotonic()
            batch.ahead, batch.flush = flush, None
            batch.sending = []
    except BaseException as e:
        # Cancelled (a shutdown), or a bug: nothing queued is left unanswered.
        if not isinstance(e, asyncio.CancelledError):
            log.exception("pg_batch: the flush failed; its commits go to the delivery worker")
        for entry in [*batch.sending, *batch.queue]:
            _fail(entry, e, "flush_failed")
        batch.sending, batch.queue = [], []
        raise


def _unanswered(error: BaseException) -> bool:
    """Nothing refused a row: ClickHouse did not answer (a state that clears on its own,
    a connection, a timeout), Postgres did not, or a lease ended. Sent alone, each commit
    would fail the same way, one deadline after another. An erasure's refusal lock or
    unfinished ledger row refused before any insert, and holds back only its own scope's
    commits."""
    if isinstance(error, (refusals.RefusalLocked, refusals.ErasureUnfinished)):
        return False
    return (
        is_passing_state(error)
        or is_connection_failure(error)
        or isinstance(error, TimeoutError | pg.PostgresUnavailableError)
        # A lease that ended before a send: whether one started is not known.
        or isinstance(error, pg_lease.PublicationPending)
    )


async def _flush(entries: list[_Entry]) -> None:
    """Send the entries whose lease has not run out, grouped by client, together; what
    ClickHouse refused is sent again entry by entry."""
    groups: dict[int, list[_Entry]] = {}
    for entry in _within_lease(entries, "queued"):
        groups.setdefault(id(entry.ch), []).append(entry)

    async def resend(entry: _Entry) -> None:
        entry.retried = True
        await _publish([entry])
        _answer([entry])

    for group in groups.values():
        try:
            await _publish(group)
            _answer(group)
        except Exception as e:  # noqa: BLE001 — what ClickHouse refused is tried alone
            await _each_alone(group, e, resend)
    _answer(entries)
    await _hand_over(entries)


def _within_lease(entries: list[_Entry], stage: str) -> list[_Entry]:
    """The entries whose lease has not run out; the others are failed, the delivery
    worker's to send."""
    for entry in entries:
        if time.monotonic() >= entry.committed.deadline:
            _fail(entry, TimeoutError("its lease ran out before the flush"), stage)
    return [entry for entry in entries if entry.error is None]


async def _each_alone(
    entries: list[_Entry],
    error: BaseException,
    send: Callable[[_Entry], Awaitable[None]],
    stage: str | None = None,
) -> None:
    """After ClickHouse, or an erasure's refusal, refused `entries` sent together:
    each one still live sent alone, so one bad row or erased scope holds back only its own
    commit. An error nobody answered fails them all instead, since each would wait out the
    same deadline one after another. `stage` names what failed in the log line; by
    default, the error says."""
    live = [entry for entry in entries if entry.error is None]
    if len(live) <= 1 or _unanswered(error):
        for entry in live:
            _fail(entry, error, stage or ("unanswered" if _unanswered(error) else "refused"))
        return
    log.warning(
        "pg_batch: a send of %d commits together was refused (%s); one at a time",
        len(live),
        lease_writes.cause_summary(error),
    )
    for i, entry in enumerate(live):
        try:
            await send(entry)
        except Exception as alone:  # noqa: BLE001 — the delivery worker takes it
            if not _unanswered(alone):
                _fail(entry, alone, stage or "refused")
                continue
            for rest in live[i:]:
                _fail(rest, alone, stage or "unanswered")
            return


def _answer(entries: list[_Entry]) -> None:
    """Tell each waiting writer whose entry landed, as soon as it has: a refused flush's
    resends do not hold back the ones already in."""
    for entry in entries:
        if entry.error is None and not entry.done.done():
            entry.done.set_result(None)


async def _hand_over(entries: list[_Entry]) -> None:
    """End the commit's lease on what this flush will not send, so the delivery worker,
    or a search waiting at its barrier, takes it at once rather than at the lease's end:
    a published entry's stale documents, and every delivery of an entry ClickHouse
    refused. Not an entry it did not answer: an insert of it may still be running."""
    seqs = [seq for e in entries for seq in _not_sent(e)]
    try:
        await pg_memory.hand_over(seqs)
    except Exception as e:  # noqa: BLE001 — the leases run out on their own
        log.warning("pg_batch: leases not handed over: %s", error_summary(e))


def _not_sent(entry: _Entry) -> list[tuple[str, str, int]]:
    """The deliveries of the entry this flush hands over."""
    if entry.error is None:
        return entry.stale  # published: only its documents whose head moved on
    if _unanswered(entry.error):
        return []  # an insert of it may still be running
    return list(entry.committed.seqs)  # refused


def _fail(entry: _Entry, error: BaseException, stage: str) -> None:
    """The entry is left to the delivery worker, which takes it once its lease runs out:
    logged, and its waiting writer told its publication is pending.

    The line names the stage that left it ('queued' or 'after_read': its lease ran out
    before its send; 'unanswered' or 'refused' by ClickHouse, a fence or the lease
    store; 'retirement'; 'flush_failed') and its cause, with the flush's timing. For
    'queued' that is the flush ahead's, which held the queue, or none when that flush
    ended before the entry was queued. `flush_size` counts the whole flush's commits."""
    batch = _batch()
    now = time.monotonic()
    flush = batch.flush
    started = flush.started if flush is not None else now
    ahead = ""
    if stage == "queued":
        flush = batch.ahead
        if flush is None or flush.ended is None or flush.ended <= entry.queued_at:
            flush = None  # no flush held this entry in the queue
        ahead = f" ahead_fence={flush.last_fence() if flush is not None else ''}"
    log.warning(
        "pg_batch: left to the delivery worker: stage=%s cause=%s flush_size=%d queued_s=%.2f"
        " lease_left_s=%.2f flush_s=%.2f fence_wait_s=%.2f%s",
        stage,
        lease_writes.cause_summary(error),
        len(batch.sending),
        now - entry.queued_at,
        entry.committed.deadline - started,
        flush.took_s(now) if flush is not None else 0.0,
        flush.fence_wait_s() if flush is not None else 0.0,
        ahead,
    )
    entry.error = error
    if not entry.done.done():
        entry.done.set_exception(pg_lease.PublicationPending())
        # Retrieved here too: a writer cancelled meanwhile leaves no one to read it.
        entry.done.exception()


def _doc_key(row: Mapping[str, Any]) -> tuple[Any, ...]:
    """The revision a search document was built from, as its row names it."""
    return (str(row["org"]), str(row["namespace"]), *pg_publish.document_id(row))


async def _served_documents(
    group: list[_Entry],
) -> dict[int, dict[tuple[Any, ...], dict[str, Any]]]:
    """By entry, the documents still to send, each by the revision it was built from:
    its own while that is the key's head, else rebuilt onto a newer copy of it (a pin, a
    touch, a conflict mark) that owes no document of its own, as `pg_delivery._still_heads`
    serves one, so the writer's vector is not embedded again: when the first read shows
    such a copy, the heads are read again durably and every document decided from that
    read, since the copy may be on the primary alone. One whose head was deleted,
    rewritten or redacted since is not sent: it would land live above that head's own
    retirement. Its delivery goes to the entry's `stale`, for the delivery worker to
    build from the head or settle (`_hand_over`)."""
    waiting = [e for e in group if not e.documents_sent]
    keys = [identity_key(d) for e in waiting for d in e.documents]
    heads = await pg_memory.heads_owing(keys) if keys else {}

    if any(_newer_copy(d, heads) is not None for e in waiting for d in e.documents):
        heads = await pg_memory.heads_owing(keys, durable=True)

    sent: dict[int, dict[tuple[Any, ...], dict[str, Any]]] = {}
    for e in waiting:
        sent[id(e)] = {
            _doc_key(d): out for d in e.documents if (out := _served(d, heads)) is not None
        }
        moved = {_doc_key(d) for d in e.documents} - sent[id(e)].keys()
        e.stale = [
            seq
            for seq, row in zip(e.committed.seqs, e.committed.rows, strict=True)
            if _doc_key(row) in moved
        ]
    return sent


_Heads = dict[IdentityKey, tuple[dict[str, Any], int]]


def _newer_copy(doc: Mapping[str, Any], heads: _Heads) -> dict[str, Any] | None:
    """The key's head when it is a newer copy of the document's row
    (`pg_memory.newer_copy`) that owes no document of its own, else None."""
    head, owed = heads.get(identity_key(doc), (None, 0))
    if head is None or owed & SEARCH_DOC or not pg_memory.newer_copy(head, doc):
        return None
    return head


def _served(doc: dict[str, Any], heads: _Heads) -> dict[str, Any] | None:
    """The document to send for `doc` (`_served_documents`), None for none."""
    head, _ = heads.get(identity_key(doc), (None, 0))
    if (
        head is not None
        and head.get("redacted_at") is None
        and int(head["version"]) == int(doc["version"])
    ):
        return doc
    copy = _newer_copy(doc, heads)
    return None if copy is None else _onto(doc, copy)


def _onto(doc: Mapping[str, Any], head: Mapping[str, Any]) -> dict[str, Any]:
    """The writer's document, with its vectors, carried onto a newer copy of its row."""
    return search_document_row(
        head,
        embedding_model=str(doc["embedding_model"]),
        embedding=list(doc["embedding"]),
        key_embedding=list(doc["memory_key_embedding"]),
        key_text=str(head["memory_key"]) if int(doc.get("memory_key_embedding_dim") or 0) else "",
        excerpt=str(doc["content_excerpt"]),
        conflict_checked_at=doc.get("conflict_checked_at"),
    )


async def _onto_moved_heads(
    group: list[_Entry],
    served: dict[int, dict[tuple[Any, ...], dict[str, Any]]],
    acknowledged: set[tuple[Any, ...]],
) -> list[dict[str, Any]]:
    """The documents to send once more: each one a send was refused (`acknowledged` lacks
    it) because its key's head moved after `_served_documents` read it, where one more
    durable read shows that head a newer copy that owes no document of its own
    (`_newer_copy`). Each is rebuilt onto its copy, in `served` too. A head deleted,
    rewritten or redacted, a copy the refused send already carried and a read that
    fails send nothing: their deliveries stay refused, for `_hand_over`. With none
    refused, no read."""
    refused = [
        (sent, key, doc)
        for e in group
        if (sent := served.get(id(e)))
        for doc in e.documents
        if (key := _doc_key(doc)) in sent and _doc_key(sent[key]) not in acknowledged
    ]
    if not refused:
        return []
    keys = [identity_key(doc) for _, _, doc in refused]
    try:
        heads = await pg_memory.heads_owing(keys, durable=True)
    except Exception as e:  # noqa: BLE001 — the documents that landed are still cleared
        log.warning("pg_batch: moved heads not read again: %s", error_summary(e))
        return []
    again: list[dict[str, Any]] = []
    for sent, key, doc in refused:
        copy = _newer_copy(doc, heads)
        if copy is not None and int(copy["version"]) > int(sent[key]["version"]):
            sent[key] = _onto(doc, copy)
            again.append(sent[key])
    return again


def _acknowledged_only(
    group: list[_Entry],
    served: dict[int, dict[tuple[Any, ...], dict[str, Any]]],
    acknowledged: set[tuple[Any, ...]],
    unsent: Mapping[tuple[Any, ...], BaseException],
) -> list[tuple[_Entry, BaseException]]:
    """Narrow `served` to the documents a send acknowledged; the deliveries of the others
    go to their entry's `stale`. Returns the entries with a document in `unsent`, the
    ones a second send that raised carried and did not land, each with what it raised."""
    held: list[tuple[_Entry, BaseException]] = []
    for e in group:
        attempted = served.get(id(e), {})
        served[id(e)] = {
            key: row for key, row in attempted.items() if _doc_key(row) in acknowledged
        }
        withheld = attempted.keys() - served[id(e)].keys()
        raised = [unsent[k] for key in withheld if (k := _doc_key(attempted[key])) in unsent]
        if raised:
            held.append((e, raised[0]))
        e.stale.extend(
            seq
            for seq, row in zip(e.committed.seqs, e.committed.rows, strict=True)
            if _doc_key(row) in withheld
        )
    return held


def _hold_back(held: list[tuple[_Entry, BaseException]], others: list[BaseException]) -> None:
    """Fail the entries a second send of documents that raised carried
    (`_acknowledged_only`), so `_not_sent` goes by the error and not by `stale`: with
    what nobody answered, of that send or of the flush's other sends (`others`), since an
    insert of it may still be running; else with what that send raised."""
    for e, error in held:
        cause = next((x for x in (*others, error) if _unanswered(x)), error)
        _fail(e, cause, "unanswered" if _unanswered(cause) else "refused")


def _landed(
    group: list[_Entry],
    served: Mapping[int, Mapping[tuple[Any, ...], dict[str, Any]]],
    *,
    rows_in: bool,
    audits_in: bool,
    documents_in: bool,
) -> list[pg_memory.Clear]:
    """Each delivery's targets that landed in this send: its memory and audit rows unless
    an earlier send landed them, and its search document where one was sent. No confirm
    saw them, so on a replicated ClickHouse each clear leaves its markers."""
    out: list[pg_memory.Clear] = []
    for e in group:
        sent = served.get(id(e), {})
        for seq, row in zip(e.committed.seqs, e.committed.rows, strict=True):
            done = 0
            if not e.rows_sent:
                done |= (MEMORY_ROW if rows_in else 0) | (AUDIT_ROW if audits_in else 0)
            model = ""
            if documents_in and _doc_key(row) in sent:
                done |= SEARCH_DOC
                model = str(sent[_doc_key(row)].get("embedding_model") or "")
            if done:
                out.append(pg_memory.Clear(seq, done, model=model))
    return out


async def _publish(group: list[_Entry]) -> None:
    """The group's memory rows, audit rows and search documents not yet sent, one insert
    per table (per block of partitions) under the earliest lease among them, and one more
    of the documents refused over a head that moved (`_onto_moved_heads`), then every
    delivered target cleared in one transaction, then the old vectors' retirements and
    deleted decisions' records the group owes. Raises what refused a memory row or a
    document, once what landed is cleared; what ClickHouse did not answer first. An error
    of the second send of documents is not raised: it fails the entries whose document
    that send carried, and no other."""
    ch = group[0].ch
    served = await _served_documents(group)
    # Leases checked again after that read: a commit whose lease ended during it is the
    # delivery worker's, not a reason to send the rest one by one.
    group = _within_lease(group, "after_read")
    if not group:
        return
    deadline = min(e.committed.deadline for e in group)
    rows = [r for e in group if not e.rows_sent for r in e.committed.rows]
    # The embedding worker fills a stub by the head ClickHouse holds, so an entry with one
    # sends its documents only once its rows have landed: else on a resend once they have,
    # or by the delivery worker.
    stubbed = {
        id(e)
        for e in group
        if any(d.get("embedding_dim") == 0 for d in served.get(id(e), {}).values())
    }
    acknowledged: set[tuple[Any, ...]] = set()
    # The documents of a second send that raised, each with what it raised.
    unsent: dict[tuple[Any, ...], BaseException] = {}
    rows_finished = asyncio.Event()
    rows_landed = False

    async def send_rows() -> None:
        nonlocal rows_landed
        try:
            for block in partition_blocks(rows, created_month):
                await inserts.insert_memory_versions(block, ch=ch, published=True)
            rows_landed = True
        finally:
            rows_finished.set()

    async def send(documents: list[dict[str, Any]]) -> None:
        for block in partition_blocks(documents, created_month):
            admitted = await inserts.insert_embedding_rows(block, ch=ch)
            acknowledged.update(_doc_key(row) for row in admitted)

    async def send_documents() -> None:
        # Both sends acquire the same consent fences; competing can split their claims.
        await rows_finished.wait()
        if not rows_landed:
            served.update((i, {}) for i in stubbed)
        await send([d for e in group for d in served.get(id(e), {}).values()])
        # Once more, never a loop, for the documents refused over a head that moved.
        again = await _onto_moved_heads(group, served, acknowledged)
        try:
            await send(again)
        except Exception as e:  # noqa: BLE001 — what the first send landed is still cleared
            unsent.update((_doc_key(d), e) for d in again)

    with pg_lease.leased(deadline):
        rows_error, audit_error, docs_error = await asyncio.gather(
            send_rows(),
            pg_publish.insert_audit_rows(
                [a for e in group if not e.rows_sent for a in e.committed.audits],
                ch=ch,
                retried=any(e.retried for e in group),
            ),
            send_documents(),
            return_exceptions=True,
        )
    if isinstance(audit_error, BaseException):
        log.warning(
            "audit rows not published yet; the delivery worker retries: %s",
            error_summary(audit_error),
        )
    rows_in = not isinstance(rows_error, BaseException)
    documents_in = not isinstance(docs_error, BaseException)
    held = _acknowledged_only(group, served, acknowledged, unsent) if documents_in else []
    await pg_memory.complete_each(
        _landed(
            group,
            served,
            rows_in=rows_in,
            audits_in=not isinstance(audit_error, BaseException),
            documents_in=documents_in,
        )
    )
    for e in group:
        e.rows_sent = e.rows_sent or rows_in
        e.documents_sent = e.documents_sent or (documents_in and (rows_in or id(e) not in stubbed))
    failed = [x for x in (rows_error, docs_error) if isinstance(x, BaseException)]
    _hold_back(held, failed)
    if failed:
        raise next((x for x in failed if _unanswered(x)), failed[0])
    await _publish_owed([e for e in group if e.error is None], ch=ch)


async def _publish_owed(group: list[_Entry], *, ch: _CHClient) -> None:
    """What published commits owe besides their rows, for all of them at once: the old
    vectors' retirement, then the deleted decisions' records (left owed when it fails,
    without a word). A retirement ClickHouse refused is tried again commit by commit, as a
    refused row is; an entry whose retirement fails is left to the delivery worker."""
    retiring = [e for e in group if any(t & pg_memory.OLD_VECTORS for t in e.committed.targets)]
    if retiring:
        try:
            await _retire(retiring, ch=ch)
        except Exception as e:  # noqa: BLE001 — the rows stand; the retirement stays owed
            await _each_alone(retiring, e, lambda entry: _retire([entry], ch=ch), "retirement")
    records = [
        (e.committed, pg_publish.OwedRecord(row, seq, pg_memory.COMMIT_TOKEN))
        for e in group
        for row, seq in zip(e.committed.rows, e.committed.seqs, strict=True)
        if pg_memory.deleted_decision(row)
    ]
    if records:
        await pg_publish.retire_decision_records(
            [r for _, r in records], deadline=min(c.deadline for c, _ in records), ch=ch
        )


async def _retire(group: list[_Entry], *, ch: _CHClient) -> None:
    """The old vectors these entries' rows owe (`OLD_VECTORS`), retired in one call."""
    owing = [
        (seq, row, e.committed.deadline)
        for e in group
        for seq, row, targets in zip(
            e.committed.seqs, e.committed.rows, e.committed.targets, strict=True
        )
        if targets & pg_memory.OLD_VECTORS
    ]
    await pg_publish.retire_old_vectors(
        [row for _, row, _ in owing],
        [seq for seq, _, _ in owing],
        tokens=pg_memory.COMMIT_TOKEN,
        deadline=min(deadline for _, _, deadline in owing),
        ch=ch,
    )
