"""Publication of committed revisions under the Postgres authority: by the publication
lanes (`server.memory.app.pg_lanes`, each pass `lane_pass`), the first and only sender of
a commit, by an admission waiting on them (`pg_admission.wait_searchable`) and by `loom
reconcile`.

A claim publishes from the committed revision: the memory row, its audit row and the search
document, with the vectors its writer staged. One its writer staged none for (or under
another model), and that ClickHouse lacks, is sent as a stub for the embedding worker,
once its commit is `pg_memory.STAGE_MISS_AFTER_S` old; nothing is embedded here. A pass
sends its claims of every namespace together, the suspects apart in two halves at once and
each isolated claim alone; a send ClickHouse refuses goes again in halves by namespace,
then one by one, so a revision that keeps failing holds back only itself. A send with no
outcome counts an attempt only by the evidence rule (`_release_unanswered`). The attempts,
stubs and parking rules are in docs/architecture/storage-authority.md, "Delivery".
"""

from __future__ import annotations

import asyncio
import logging
import math
import random
import time
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, NamedTuple

from server.core import ch_errors, org_registry, pg, pg_lease, unconfirmed, write_stamps
from server.core.ch_writes import Partition
from server.core.error_summary import error_summary
from server.memory.store import pg_memory, pg_publish, refusals, visibility
from server.memory.store.pg_memory import Claimed
from server.memory.store.rows import (
    IdentityKey,
    identity_key,
    parse_memory_value,
    search_document_row,
)
from server.observability import pg_pipeline, usage_meter
from server.settings import settings

log = logging.getLogger(__name__)


# The row's fields a writer's search document carries beyond `search_document_row`'s.
_CARRIED = ("concepts", "temporal_anchor", "temporal_confidence", "mentioned_at")


def _search_documents(claims: list[Claimed], *, stub: bool = False) -> list[dict[str, Any]]:
    """The search documents of these claims, built from their revisions with the vectors
    their writers staged; `stub`, or a claim with none staged under the embedder's model:
    with no vector (`embedding_dim = 0`), for the embedding worker to fill."""
    from server.embedding import get_embedder
    from server.memory.domain.embed_text import embedding_texts

    if not claims:
        return []
    model = get_embedder().model_name
    # A stub built here never had its writer's resolver mark: it owes the resolver a
    # judgement whenever it runs.
    owed_mark = None
    if settings.memory_conflict_resolver_enabled:
        from server.memory.store.conflict_resolver import OWED_MARK

        owed_mark = OWED_MARK
    docs = []
    for c in claims:
        raw = str(c.row.get("value") or "")
        excerpt, _, key = embedding_texts(
            c.row["memory_type"], parse_memory_value(raw), raw, c.row["memory_key"]
        )
        s = None if stub else _usable(c, model)
        embedding = s.embedding if s else []
        key_embedding = (s.key_embedding or [0.0] * len(embedding)) if s and key else []
        doc = search_document_row(
            c.row,
            conflict_checked_at=s.mark if s else owed_mark,
            embedding_model=model,
            embedding=embedding,
            key_embedding=key_embedding,
            key_text=key,
            excerpt=excerpt,
        )
        docs.append({**doc, **{f: c.row.get(f, doc[f]) for f in _CARRIED}})
    return docs


def _usable(c: Claimed, model: str) -> pg_memory.Staged | None:
    """The vectors `c`'s writer staged, when they are of `model`, the embedder's."""
    if c.staged is None or c.staged.embedding_model != model:
        return None
    return c.staged


def _stage_late(c: Claimed) -> bool:
    """Whether `c` has no vectors staged yet and its commit is too young for the stage to
    be lost (`pg_memory.STAGE_MISS_AFTER_S`): it is sent again shortly, not as a stub."""
    return c.staged is None and c.age_s < pg_memory.STAGE_MISS_AFTER_S


async def publish_audit_outbox(limit: int, *, org: str | None = None) -> int:
    """Up to `limit` audit rows of the outbox (rows an erasure moved there, or those a
    claim deferred because the holder it replaced may still insert them) into ClickHouse,
    a namespace's claim at a time (`pg_memory.claim_outbox`), skipping a row already
    there. A refused batch is tried row by row: a row ClickHouse keeps refusing is
    counted alone, and parked at the attempts limit. ClickHouse unavailable
    (`ch_errors.refused_nothing`) or a claim that ran out refused nothing: the pass stops and the
    rows wait for their claim to end. Returns how many were published. With `org`, only
    that org's rows, whatever its state (the org_delete job's)."""
    published = claimed = 0
    refused = [] if org else await org_registry.work_refused()
    if refused is None:
        return 0
    while claimed < limit:
        rows, parked, start_by = await pg_memory.claim_outbox(
            limit - claimed, refused=refused, org=org
        )
        if not rows and not parked:
            break
        claimed += len(rows) + parked
        if not rows:
            continue  # the claim only parked rows: others may be due
        # One namespace's rows: an org suspended since the claim waits for its due time.
        if not org and not org_registry.takes_work(str(rows[0]["org"]), refused):
            continue
        error = await _publish_audits(rows, start_by)
        if error is None:
            published += len(rows)
            continue
        if await _stops_pass(error):
            break
        if len(rows) == 1:
            await _refused(rows, error)
            continue
        for row in rows:
            error = await _publish_audits([row], start_by)
            if error is None:
                published += 1
            elif await _stops_pass(error):
                return published
            else:
                await _refused([row], error)
    return published


async def oldest_owed_audit_ts() -> datetime | None:
    """The oldest `ts` of an audit row Postgres owes ClickHouse and will publish (None:
    none): the audit verifier closes no window at or after it."""
    return await pg_memory.oldest_owed_audit_ts()


async def _stops_pass(error: Exception) -> bool:
    return isinstance(error, pg_publish.ClaimExpired) or await ch_errors.refused_nothing(
        error, probe=True
    )


async def _refused(rows: list[dict[str, Any]], error: Exception) -> None:
    log.warning("pg_delivery: audit outbox row refused: %s", error_summary(error))
    await pg_memory.fail_outbox(rows, error)


async def _publish_audits(rows: list[dict[str, Any]], start_by: float) -> Exception | None:
    """Insert these audit rows, skipping any already in ClickHouse, and drop them from
    the outbox; returns the error that refused them."""
    from server.core.ch import get_client

    try:
        await pg_publish.insert_audit_rows(rows, ch=get_client(), retried=True, start_by=start_by)
    except Exception as e:  # noqa: BLE001 — the caller counts the refusal on the rows
        return e
    await pg_memory.drop_outbox(rows)
    return None


async def _publish(claims: list[Claimed], *, stub: bool = False, confirm: bool = False) -> int:
    """Claims of any namespaces in one send: memory rows and audit rows
    (`pg_publish.publish_rows`), then the search documents still owed, the old vectors'
    retirements, then the deleted decisions' records. Each insert into a partitioned table
    goes in blocks of at most 100 partitions (`split_sends`).

    `confirm` (a lane's send) on a replicated ClickHouse: the memory rows and the search
    documents are cleared together once a confirm sees them on every replica, or with
    unconfirmed markers past LOOM_PG_PUBLISH_CONFIRM_BUDGET_MS (`_clear_published`)."""
    from server.core.ch import get_client
    from server.memory.app.embed_queue import queue_written

    ch = get_client()
    deadline = min(c.deadline for c in claims)
    # Read before anything is sent: a failure here leaves every target owed for a retry.
    to_queue = await _rows_to_queue(claims)
    # A holder replaced on a lease that ended within the insert bound may still land its
    # audit row, which a read now would miss: it goes through the outbox, due once it cannot.
    bound = pg.insert_bound_s()
    deferred = [
        c for c in claims if c.targets & pg_memory.AUDIT_ROW and c.replaced_lease_s > -bound
    ]
    if deferred:
        await pg_memory.defer_audits(deferred, bound)
    sent_later = {_key(c) for c in deferred}
    listing = await unconfirmed.listing() if confirm else None
    rows = [c for c in claims if c.targets & pg_memory.MEMORY_ROW]
    held_rows = rows if listing else []
    refused = await pg_publish.publish_rows(
        [c.row for c in rows],
        [c.audit for c in claims if c.targets & pg_memory.AUDIT_ROW and _key(c) not in sent_later],
        [(c.org, c.namespace, c.seq) for c in claims],
        tokens=[c.lease_token for c in claims],
        deadline=deadline,
        retried=True,
        ch=ch,
        partitions=_partitions,
        held=pg_memory.MEMORY_ROW if held_rows else 0,
    )
    try:
        # A restore's rows are committed with no search document owed, and a request
        # queues only a batch it published itself. Here, before anything below can fail:
        # a retry no longer owes the memory row. The queue never raises.
        await queue_written(to_queue, ch=ch)
        owed = [c for c in claims if c.targets & pg_memory.SEARCH_DOC]
        docs = await _send_documents(owed, deadline, stub=stub, ch=ch)
        waiting = docs.withheld | {_key(c) for c in docs.late}
        settled = [c for c in owed if _key(c) not in waiting]
        await _clear_published(held_rows, settled, docs, listing)
    except BaseException:
        # The memory rows are in, held back from `publish_rows`: cleared with markers
        # (a second clear of a target changes nothing).
        if held_rows:
            keys, tokens = [_key(c) for c in held_rows], [c.lease_token for c in held_rows]
            await asyncio.shield(pg_memory.complete(keys, pg_memory.MEMORY_ROW, tokens=tokens))
        raise
    old_vectors = await _retire_old_vectors(
        [c for c in claims if c.targets & pg_memory.OLD_VECTORS], deadline, ch=ch
    )
    unretired = await pg_publish.retire_decision_records(
        [
            pg_publish.OwedRecord(c.row, (c.org, c.namespace, c.seq), c.lease_token)
            for c in claims
            if c.targets & pg_memory.DECISION_RECORD
        ],
        deadline=deadline,
        ch=ch,
    )
    failed = refused or old_vectors or unretired
    if failed is not None:
        raise failed  # an attempt that failed, once the rest is in
    # Nothing of a withheld document was sent (its key's head moved between the reads, or
    # it serves no more): due again shortly, like a late one, not at its lease's end, since
    # its writer waits for it. The next claim builds it or settles it unsent.
    await pg_memory.hold_back([*docs.late, *(c for c in owed if _key(c) in docs.withheld)])
    return len(claims) - len(docs.withheld) - len(docs.late)


class _Documents(NamedTuple):
    """What `_send_documents` did, by claim: the search documents ClickHouse already held
    and those it admitted from this send, each with its embedding model; the documents it
    admitted; the claims whose built document it did not; and the claims whose staged
    vectors it waits for (`_stage_late`)."""

    held: dict[tuple[str, str, int], str]
    sent: dict[tuple[str, str, int], str]
    admitted: list[dict[str, Any]]
    withheld: set[tuple[str, str, int]]
    late: list[Claimed]


async def _send_documents(
    owed: list[Claimed], deadline: float, *, stub: bool, ch: Any
) -> _Documents:
    """The search documents these claims owe: those ClickHouse already holds at their
    version are left (`held_document_keys`); the rest are built from their staged vectors,
    but for a claim whose key's head moved on or whose vectors are late, and sent."""
    import server.memory.store as memory_repo
    from server.memory.app import after_write

    found = await pg_publish.held_document_keys(
        [pg_publish.document_key(c.row) for c in owed], ch=ch
    )
    held = {_key(c): found[doc] for c in owed if (doc := pg_publish.document_key(c.row)) in found}
    build = await _still_heads([c for c in owed if _key(c) not in held], deadline)
    late = [] if stub else [c for c in build if _stage_late(c)]
    if late:
        build = [c for c in build if not _stage_late(c)]
    docs = _search_documents(build, stub=stub)
    admitted: list[dict[str, Any]] = []
    if docs:
        with pg_lease.leased(deadline):
            for block in pg_publish.blocks(docs, _partitions.get("memory_embeddings")):
                admitted += await memory_repo.insert_embedding_rows(block, ch=ch, delivered=True)
        after_write.index_late_rows(admitted, ch=ch)
    received = {pg_publish.document_key(row) for row in admitted}
    sent: dict[tuple[str, str, int], str] = {}
    withheld: set[tuple[str, str, int]] = set()
    for c, row in zip(build, docs, strict=True):
        if pg_publish.document_key(row) in received:
            sent[_key(c)] = str(row.get("embedding_model") or "")
        else:
            withheld.add(_key(c))
    return _Documents(held, sent, admitted, withheld, late)


async def _clear_published(
    held_rows: list[Claimed],
    settled: list[Claimed],
    docs: _Documents,
    listing: unconfirmed.Listing | None,
) -> None:
    """Clear the memory rows `publish_rows` held back for a lane's confirm and the
    settled documents, one Clear a delivery. With `listing`, what was sent is confirmed
    first (`_confirmed`); on a replicated ClickHouse what no confirm saw leaves its
    markers. A document ClickHouse already held was read on one replica, so it is marked;
    one not built (its key's head moved on) sent nothing and leaves no marker."""
    confirmed = False
    if listing is not None and (held_rows or docs.admitted):
        sends = [("memory", [c.row for c in held_rows]), ("memory_embeddings", docs.admitted)]
        confirmed = await _confirmed(sends, listing)
    clears: dict[tuple[str, str, int], pg_memory.Clear] = {}
    for c in held_rows:
        row_confirmed = pg_memory.MEMORY_ROW if confirmed else 0
        clears[_key(c)] = pg_memory.Clear(
            _key(c), pg_memory.MEMORY_ROW, c.lease_token, row_confirmed
        )
    for c in settled:
        key = _key(c)
        unmarked = key not in docs.held and (confirmed or key not in docs.sent)
        clear = clears.get(key, pg_memory.Clear(key, 0, c.lease_token))
        clears[key] = clear._replace(
            done=clear.done | pg_memory.SEARCH_DOC,
            confirmed=clear.confirmed | (pg_memory.SEARCH_DOC if unmarked else 0),
            model=docs.held.get(key) or docs.sent.get(key, ""),
        )
    await pg_memory.complete_each(list(clears.values()))


# not a setting: how often a lane asks again whether every replica shows its send
_CONFIRM_POLL_S = 0.025


async def _confirmed(
    sends: list[tuple[str, list[dict[str, Any]]]], listing: unconfirmed.Listing
) -> bool:
    """Whether every replica shows these inserts (`visibility.confirm`), asked at once and
    then every 25 ms until LOOM_PG_PUBLISH_CONFIRM_BUDGET_MS has passed. A confirm that
    fails confirms nothing: the clears leave markers, which a sweep or a search's wait
    deletes."""
    started = time.monotonic()
    budget_s = settings.pg_publish_confirm_budget_ms / 1000
    confirmed = False
    if budget_s > 0:
        try:
            async with asyncio.timeout(budget_s):
                while not confirmed:
                    confirmed = await visibility.confirm(sends, listing)
                    if not confirmed:
                        await asyncio.sleep(_CONFIRM_POLL_S)
        except TimeoutError:
            pass
        except Exception as e:  # noqa: BLE001 — an unanswered confirm leaves markers, no error
            log.warning("pg_delivery: confirm failed (%s); marked", error_summary(e))
    pg_pipeline.record_confirm(
        "confirmed" if confirmed else "marked", (time.monotonic() - started) * 1000
    )
    return confirmed


async def _rows_to_queue(claims: list[Claimed]) -> list[dict[str, Any]]:
    """The memory rows of this publish to queue for the embedding worker
    (`_stored_without_vector`), less those of a key whose newest revision here gets its
    document from a claim of this publish (`_served`): a `memory.set` and a pin of it,
    or a restored row and a `memory.set` over it. Less, too, those of a key whose
    document an earlier delivery still owes (`pg_memory.keys_owed_document`), which
    another sender builds from this copy. The queue reads the key's head, so its stub
    would land at that document's version, beside the document."""
    rows = [c.row for c in claims if _stored_without_vector(c)]
    if not rows:
        return rows
    newest: dict[IdentityKey, dict[str, Any]] = {}
    for c in claims:
        key = identity_key(c.row)
        if key not in newest or int(c.row["version"]) > int(newest[key]["version"]):
            newest[key] = c.row
    documented = {
        identity_key(c.row)
        for c in claims
        if c.targets & pg_memory.SEARCH_DOC and _served(c, newest) is not None
    }
    rows = [row for row in rows if identity_key(row) not in documented]
    if not rows:
        return rows
    owed = await pg_memory.keys_owed_document([identity_key(row) for row in rows])
    return [row for row in rows if identity_key(row) not in owed]


def _stored_without_vector(c: Claimed) -> bool:
    """Whether this publish stores `c`'s memory row, live and embedded, with no search
    document owed of its own: a restored row, which has no vector, or a copy of a
    revision (a pin, a touch, a status), which that revision's document serves."""
    return (
        c.targets & pg_memory.SEARCHED == pg_memory.MEMORY_ROW
        and c.row.get("tombstoned_at") is None
        and pg_memory.embedded(c.row)
    )


async def _still_heads(claims: list[Claimed], deadline: float) -> list[Claimed]:
    """The claims whose document the key's head still serves, each with the row to build
    it from: its own revision while that is the head, else a newer copy of it (a pin, a
    touch, a status) that owes no document of its own, whose row the document carries.
    A redacted head serves none. A newer head that is deleted, not embedded or of other
    content has its own document, or its retirement of the vectors below it, which one
    built for the older revision now would land live above.

    Unless the read shows each claim's own revision as its key's head, what it shows (a
    copy, a delete, other content, a redaction, an erasure) is another commit than the
    claim's, perhaps one on the primary alone: the heads are read again durably
    (`pg_memory.heads_by_keys`) and every document is built, or settled unsent, from that
    read; a standby wait that ended the lease is an outage
    (`pg_lease.check_lease_after_durable_read`)."""
    if not claims:
        return claims
    keys = [identity_key(c.row) for c in claims]
    heads = await pg_memory.heads_by_keys(keys, include_tombstoned=True)
    if any(_served(c, heads) is not c.row for c in claims):
        pg_lease.check_lease(deadline)  # spent before the durable read: the send's attempt
        heads = await pg_memory.heads_by_keys(keys, include_tombstoned=True, durable=True)
        pg_lease.check_lease_after_durable_read(deadline)
    return [replace(c, row=row) for c in claims if (row := _served(c, heads)) is not None]


def _served(c: Claimed, heads: dict[IdentityKey, dict[str, Any]]) -> dict[str, Any] | None:
    """The row `c`'s document is built from (`_still_heads`), None for none."""
    head = heads.get(identity_key(c.row))
    if head is None or head.get("redacted_at") is not None:
        return None
    if int(head["version"]) <= int(c.row["version"]):
        return c.row
    return head if pg_memory.newer_copy(head, c.row) else None


async def _retire_old_vectors(
    claims: list[Claimed], deadline: float, *, ch: Any
) -> Exception | None:
    """Retire the vectors below each claim's revision, which is not embedded, and clear
    its OLD_VECTORS; the error, for the worker to count once the rest is in."""
    if not claims:
        return None
    try:
        await pg_publish.retire_old_vectors(
            [c.row for c in claims],
            [_key(c) for c in claims],
            tokens=[c.lease_token for c in claims],
            deadline=deadline,
            ch=ch,
        )
    except Exception as e:  # noqa: BLE001 — owed still; the rest of the claims go on
        log.warning("old vectors' retirement still owed: %s", error_summary(e))
        return e
    return None


class _Stopped(Exception):
    """The pass's time is up: what it has not started waits for the next one."""


def _key(c: Claimed) -> tuple[str, str, int]:
    return (c.org, c.namespace, c.seq)


def _by_namespace(claims: list[Claimed]) -> dict[tuple[str, str], list[Claimed]]:
    groups: dict[tuple[str, str], list[Claimed]] = {}
    for c in claims:
        groups.setdefault(_ns(c), []).append(c)
    return groups


# Each sent table's partition (`ch_writes.partition_of`), read once by the publication
# lanes at their start (`split_sends`); a table not here takes one insert a send.
_partitions: dict[str, Partition | None] = {}


def split_sends(partitions: dict[str, Partition | None]) -> None:
    """Send each partitioned table's rows in blocks of at most 100 partitions from now on."""
    _partitions.update(partitions)


class _Unanswered(NamedTuple):
    """A claim a send left with no outcome."""

    claim: Claimed
    may_count: bool  # sent alone (isolated, taken over, one by one or a stub)
    single: bool  # the send held this claim only
    started: float  # when the send started (monotonic)
    error: Exception


@dataclass
class _Pass:
    """One delivery pass. A lane's (`worker`), when it is cancelled, keeps the mark of
    the publish that was running (`running`, by delivery), so one that always outlasts the
    pass counts, and judges its sends with no outcome by the evidence rule
    (`_release_unanswered`). An admission or a reconcile helping does neither: what a lane
    would not count, it does not."""

    worker: bool
    refused: Sequence[str] = ()  # `org_registry.work_refused` at the claim
    # An admission's wait (monotonic): its sends are cut there and none starts after it.
    cut_at: float = math.inf
    running: set[tuple[str, str, int]] = field(default_factory=set)
    # Claims handed to sends beside the pass, which answer for them from then on.
    handed: set[tuple[str, str, int]] = field(default_factory=set)
    # Claims the pass renewed for a send: a pass that stops holds back the others unsent,
    # and these only while still held: refused, with no outcome recorded.
    sent: set[tuple[str, str, int]] = field(default_factory=set)
    landed: int = 0  # revisions published
    failed: int = 0  # failed attempts counted
    # Claims sends left with no outcome, until `_release_unanswered` hands them back.
    to_release: list[_Unanswered] = field(default_factory=list)
    unanswered: int = 0  # claims sends left with no outcome
    # The lane stops starting publishes a lease into its pass, well inside its claims'
    # deadline. What it did not start waits for the next pass, uncounted.
    stop_at: float = field(
        default_factory=lambda: time.monotonic() + settings.pg_publish_lease_seconds
    )

    def check_time(self) -> None:
        """Raise `_Stopped` once the lane's time for the pass, or an admission's wait, is up."""
        now = time.monotonic()
        if now > self.cut_at or (self.worker and now > self.stop_at):
            log.info("pg_delivery: the pass's time is up; the rest wait for the next one")
            raise _Stopped

    def time_left(self, claims: Sequence[Claimed]) -> float:
        """Seconds until a send of `claims` is cut: at their deadline, or an admission's wait."""
        return min(self.cut_at, *(c.deadline for c in claims)) - time.monotonic()

    async def renew(self, claims: list[Claimed]) -> list[Claimed]:
        """`pg_memory.renew`, just before a send: the claims count as `sent` from then on."""
        self.sent |= {_key(c) for c in claims}
        return await pg_memory.renew(claims)

    def serves(self, c: Claimed) -> bool:
        """Whether the pass may write to `c` now: not when its org is not active, checked
        at each step, so an org suspended mid-pass gets nothing more."""
        return org_registry.takes_work(c.org, self.refused)

    def takes(self, claims: list[Claimed]) -> list[Claimed]:
        """The claims the pass may write to now (`serves`)."""
        return [c for c in claims if self.serves(c)]

    def left(self, claims: list[Claimed]) -> list[Claimed]:
        """The claims the pass still answers for when it stops: those it may write to,
        less those handed to sends beside it."""
        return [c for c in self.takes(claims) if _key(c) not in self.handed]


@dataclass
class LanePass:
    """What one publication lane pass did (`lane_pass`)."""

    claimed: int = 0
    published: int = 0
    # Failed attempts counted on their deliveries.
    failed: int = 0
    # Claims its sends left with no outcome.
    unanswered: int = 0


async def lane_pass(*, outage: bool = False, lane: int = 0) -> LanePass:
    """One pass of publication lane `lane` (`server.memory.app.pg_lanes`): up to
    LOOM_PG_DELIVERY_BATCH_ROWS due deliveries, a tenth of that in outage mode, claimed and
    published (`_publish_pass`), then the sweep of its share of the unconfirmed markers
    (`_sweep`).
    Nothing is taken while the cell gate is shut, nor from an org that is not active, nor
    more claims to send alone than this process has room for beside its passes."""
    refused = await org_registry.work_refused()
    if refused is None:
        return LanePass()
    rows = settings.pg_delivery_batch_rows
    claims = await pg_memory.claim_due(
        max(1, rows // 10) if outage else rows,
        refused=refused,
        alone=max(0, _ALONE_IN_FLIGHT - len(_alone)),
    )
    done = LanePass()
    if claims:
        run = await _publish_pass(claims, refused=refused, worker=True, beside=True)
        done = LanePass(len(claims), run.landed, run.failed, run.unanswered)
    await _sweep(lane)
    return done


# The longest a lane's sweep waits on the replicas, so that one that hangs holds up the
# pass no longer.
# not a setting: a bound on one sweep; a marker left waits for the next pass
_SWEEP_S = 2.0


async def _sweep(lane: int) -> None:
    """On a replicated ClickHouse, delete the unconfirmed markers of this lane's share
    that need no more waiting (`visibility.sweep`). Never raises: a marker left waits for
    the next pass, or a search's wait."""
    try:
        listing = await unconfirmed.listing()
        if listing is not None:
            async with asyncio.timeout(_SWEEP_S):
                await visibility.sweep(listing, lane, settings.pg_publish_lanes)
    except Exception as e:  # noqa: BLE001 — a marker not swept waits for the next pass
        log.warning("pg_delivery: unconfirmed markers not swept: %s", error_summary(e))


async def publish_claims(
    claims: list[Claimed], *, refused: Sequence[str], worker: bool, cut_at: float = math.inf
) -> tuple[int, int]:
    """Publish claimed deliveries; how many landed, and how many failed attempts were
    counted (`_publish_pass`). `cut_at`: an admission's wait (monotonic)."""
    run = await _publish_pass(claims, refused=refused, worker=worker, cut_at=cut_at)
    return run.landed, run.failed


async def _publish_pass(
    claims: list[Claimed],
    *,
    refused: Sequence[str],
    worker: bool,
    beside: bool = False,
    cut_at: float = math.inf,
) -> _Pass:
    """Publish claimed deliveries of any namespaces: the fresh ones in one send, those sent
    with no outcome before or counted (`Claimed.suspect`) in two sends at once
    (`_send_suspects`), each claim taken over from a publish that stopped its process or
    isolated alone. A send that ClickHouse refuses is tried in halves by namespace
    (`_send`), then claim by claim, and a claim that fails on its last attempt, owing its
    search document and not its memory row, publishes a stub of it. `beside`: a lane's
    claims to send alone go in tasks beside the pass, at most four in flight a process,
    which answer for them from then on; the rest are held back to a later pass. `cut_at`:
    an admission's wait, where its sends are cut (`_Pass.time_left`) and the pass stops.

    A send with no outcome refuses nothing: its claims are handed back uncounted
    (`_release_unanswered`). So is a pass that ends without an outcome for a claim (a
    Postgres outage, a cancellation; a lane's cancelled pass keeps the mark of the
    publish that was running, `_Pass`), and a pass that stops holds back what it did not
    send. The claims of a namespace an erasure holds, by its refusal lock
    (`refusals.RefusalLocked`) or its unfinished ledger row (`refusals.ErasureUnfinished`),
    are released the same way; a session erasure's ledger row reaches only its own
    session's claims, each released alone. A claim of an org that is not active now
    (`org_registry.takes_work` against `refused`) gets nothing, not even a release: it
    waits for its lease to run out."""
    run = _Pass(worker=worker, refused=refused, cut_at=cut_at)
    limit = settings.pg_delivery_max_attempts
    try:
        # Past the limit only a stub is published, of a claim owing only its search document.
        held: set[tuple[str, str]] = set()  # namespaces an erasure holds
        for c in [c for c in claims if c.attempts >= limit]:
            run.check_time()
            if not run.serves(c):
                continue
            if _ns(c) in held:
                await pg_memory.release([c])
                continue
            try:
                await _last_attempt(c, None, run)
            except (refusals.RefusalLocked, refusals.ErasureUnfinished):
                await pg_memory.release([c])
                held.add(_ns(c))
        live = run.takes([c for c in claims if c.attempts < limit])
        if held:
            await pg_memory.release([c for c in live if _ns(c) in held])
            live = [c for c in live if _ns(c) not in held]
        alone = [c for c in live if c.taken_over or c.isolate]
        if beside:
            waiting = _send_beside(alone, refused)
            run.handed = {_key(c) for c in alone} - {_key(c) for c in waiting}
            await pg_memory.hold_back(waiting)
        together = [c for c in live if not (c.taken_over or c.isolate)]
        if fresh := [c for c in together if not c.suspect]:
            await _send(fresh, run)
        if suspects := [c for c in together if c.suspect]:
            await _send_suspects(suspects, run)
        if not beside:
            await _each_alone(alone, run)
        await _release_unanswered(run)
    except _Stopped:
        await _release_unanswered(run)
        # No send is out now: a claim sent and still held was refused and waits for its
        # split or its turn alone, and one not sent can't land either. Both are due again in
        # 0.2 s; a claim whose outcome was recorded keeps it.
        left = run.left(claims)
        await pg_memory.hold_back([c for c in left if _key(c) in run.sent], started=True)
        await pg_memory.hold_back([c for c in left if _key(c) not in run.sent])
    except asyncio.CancelledError:
        # The publish running when the pass was cut keeps its mark: one that always
        # outlasts the pass counts and parks like any other. Shielded, so the rest are
        # forgotten however the cancellation lands.
        rest = [c for c in run.left(claims) if _key(c) not in run.running]
        await asyncio.shield(pg_memory.release(rest))
        raise
    except BaseException:
        await asyncio.shield(pg_memory.release(run.left(claims)))
        raise
    return run


async def _send(group: list[Claimed], run: _Pass) -> None:
    """These claims in one publish, under a full lease again. Refused, a send of several
    namespaces goes again as two sends of half the namespaces each, and so on down to one
    namespace (`_refused_namespace`): one namespace refused among n costs about 2 log2 n
    sends, not n."""
    run.check_time()
    batch = await run.renew(run.takes(group))
    if not batch:
        return
    error = await _try(batch, run)
    if error is None:
        return
    parts = list(_by_namespace(batch).values())
    if len(parts) == 1:
        await _refused_namespace(batch, error, run)
        return
    log.warning(
        "pg_delivery: a send over %d namespaces failed (%s); in halves",
        len(parts),
        error_summary(error),
    )
    for side in _halves(parts):
        await _send(side, run)


def _halves(parts: list[list[Claimed]]) -> list[list[Claimed]]:
    """Two or more groups of claims in two halves by group, neither empty."""
    half = len(parts) // 2
    return [[c for part in side for c in part] for side in (parts[:half], parts[half:])]


# Draws the suspects' halves (`_send_suspects`).
_rng = random.Random()
# A suspect silent while other inserts land is isolated at this many such sends, even in
# sends of several: halves alone never part revisions that hang together.
# not a setting: how fast the split narrows, nothing a deployment tunes
_ISOLATE_AFTER = 3


async def _send_suspects(suspects: list[Claimed], run: _Pass) -> None:
    """The suspects in two sends at once, half the claims each, drawn at random each pass,
    so a revision that hangs holds back only its half. The half beside it lands, and what is
    left goes as suspects again next pass (`_release_unanswered`), which, while other
    inserts land, isolates a suspect silent alone in its send or in its `_ISOLATE_AFTER`th
    silent send, so revisions that hang together end up sent alone too. Both sends end,
    either way, before an error of either is raised."""
    drawn = list(suspects)
    _rng.shuffle(drawn)
    half = len(drawn) // 2
    ended = await asyncio.gather(
        *(_send(side, run) for side in (drawn[:half], drawn[half:]) if side),
        return_exceptions=True,
    )
    for outcome in ended:
        if isinstance(outcome, BaseException):
            raise outcome


def _holds_namespace(error: Exception) -> bool:
    """An erasure holds the whole namespace: its refusal lock, or a ledger row that may
    reach every row of it."""
    return isinstance(error, refusals.RefusalLocked) or (
        isinstance(error, refusals.ErasureUnfinished) and error.whole_namespace
    )


async def _refused_namespace(claims: list[Claimed], error: Exception, run: _Pass) -> None:
    """One namespace's claims, refused together by `error`: released when an erasure holds
    the namespace, else published one by one."""
    if _holds_namespace(error):
        log.info("pg_delivery: an erasure holds %s; its claims wait", _ns(claims[0]))
        await pg_memory.release(claims)
        return
    if isinstance(error, refusals.ErasureUnfinished):
        log.info("pg_delivery: an erasure holds part of %s; one at a time", _ns(claims[0]))
    else:
        why = error_summary(error)
        log.warning("pg_delivery: a batch of %s failed (%s); one at a time", _ns(claims[0]), why)
    await _each_alone(claims, run)


async def _each_alone(claims: list[Claimed], run: _Pass) -> None:
    """Each claim in a publish of its own, under a full lease again, until the pass's time
    is up; a namespace an erasure holds gets nothing more."""
    held: set[tuple[str, str]] = set()
    for c in claims:
        run.check_time()
        if not run.serves(c):
            continue
        if _ns(c) in held:
            await pg_memory.release([c])
            continue
        for renewed in await run.renew([c]):
            if not await _publish_alone(renewed, run):
                held.add(_ns(c))


async def _publish_alone(c: Claimed, run: _Pass) -> bool:
    """One claim published alone, its failure counted: a refused statement fails the same
    way on a retry, so it is the claim's attempt, counted and parked like a refusal by
    ClickHouse. A claim that a session erasure's ledger row refuses is released, not
    tried. False when an erasure holds the whole namespace: the claim is released."""
    error = await _try([c], run, may_count=True)
    if error is None:
        return True
    if isinstance(error, refusals.RefusalLocked | refusals.ErasureUnfinished):
        await pg_memory.release([c])  # not tried: no attempt counted
        return not _holds_namespace(error)
    if c.attempts + 1 < settings.pg_delivery_max_attempts:
        counted = await pg_memory.record_failure([c], error)
        run.failed += counted
        return True
    try:
        await _last_attempt(c, error, run)  # this one counts, and is the last
    except (refusals.RefusalLocked, refusals.ErasureUnfinished):
        await pg_memory.release([c])
        return False
    return True


async def _no_outcome(error: Exception) -> bool:
    """A send ended with no outcome: ClickHouse answered with a state that clears by
    itself or did not answer (`ch_errors.refused_nothing`, with no probe), or the send was
    cut at its deadline. Its rows may still land until its lease ends."""
    return isinstance(
        error, TimeoutError | pg_lease.PublicationPending
    ) or await ch_errors.refused_nothing(error, probe=False)


async def _try(batch: list[Claimed], run: _Pass, *, may_count: bool = False) -> Exception | None:
    """Publish `batch` together, counted on `run`; the error that refused it, if
    ClickHouse, a statement or an erasure did. A send with no outcome refuses nothing: its
    claims wait in `run` for `_release_unanswered`, which counts one `may_count` only on
    evidence. A Postgres outage ends the pass."""
    started = time.monotonic()
    try:
        landed = await _publish_marked(batch, run)
        # Read after the await: the suspects' two sends add to it at once.
        run.landed += landed
        return None
    except (refusals.RefusalLocked, refusals.ErasureUnfinished) as e:
        return e
    except pg.PostgresUnavailableError:
        raise
    except Exception as e:  # noqa: BLE001 — returned: the caller splits or counts the refusal
        if not await _no_outcome(e):
            return e
        log.warning(
            "pg_delivery: no outcome for %d claims (%s); they go again soon",
            len(batch),
            error_summary(e),
        )
        run.to_release += [
            _Unanswered(c, may_count=may_count, single=len(batch) == 1, started=started, error=e)
            for c in batch
        ]
        run.unanswered += len(batch)
        return None


async def _release_unanswered(run: _Pass) -> None:
    """Hand back the claims sends left with no outcome (`pg_memory.release_unanswered`),
    uncounted unless the evidence rule says otherwise. A lane's: a namespace's write stamp
    raised since the claim's send started (`write_stamps.newest_age`) shows that ClickHouse
    took rows from some process meanwhile. Then a claim sent alone counts an attempt: the
    claim after its last one parks it or sends its stub (`pg_memory.claim_due`), and a stub
    past the limit parks here. A suspect silent again adds one to its `silent_sends`, and is
    isolated from now on when its send held only it or at its `_ISOLATE_AFTER`th; until then
    it stays a suspect, split again next pass. Without that evidence (ClickHouse down or
    hung for every insert) none counts or is isolated. An admission's or a reconcile's never
    count nor isolate."""
    unanswered = [u for u in run.to_release if run.serves(u.claim)]
    run.to_release = []
    if not unanswered:
        return
    if not run.worker:
        none = [False] * len(unanswered)
        await pg_memory.release_unanswered(
            [u.claim for u in unanswered], isolate=none, silent=none, counted=none
        )
        return
    # Read only when it can count or isolate a claim; the clock read before it, so a stamp
    # newer than the send's start by Postgres's clock is newer by this one too.
    now, age = time.monotonic(), None
    if any(u.may_count or u.claim.suspect for u in unanswered):
        age = await write_stamps.newest_age()
    limit = settings.pg_delivery_max_attempts
    claims: list[Claimed] = []
    isolate: list[bool] = []
    silent: list[bool] = []
    counted: list[bool] = []
    for u in unanswered:
        seen = age is not None and age < now - u.started
        if u.may_count and seen and u.claim.attempts >= limit:
            await _park(u.claim, u.error, run)
            continue
        again = u.claim.suspect and seen
        claims.append(u.claim)
        isolate.append(again and (u.single or u.claim.silent_sends + 1 >= _ISOLATE_AFTER))
        silent.append(again)
        counted.append(u.may_count and seen)
    await pg_memory.release_unanswered(claims, isolate=isolate, silent=silent, counted=counted)
    run.failed += sum(counted)


# A lane's claims sent alone (isolated, or taken over), each in a task of its own beside
# the pass, so one that hangs holds up no pass.
# not a setting: what a process spends at most on sends alone that hang to their deadline
_ALONE_IN_FLIGHT = 4
_alone: set[asyncio.Task[None]] = set()


def _send_beside(claims: list[Claimed], refused: Sequence[str]) -> list[Claimed]:
    """Start a send for each claim while fewer than `_ALONE_IN_FLIGHT` are in flight in
    this process; returns the claims left for a later pass."""
    waiting = []
    for c in claims:
        if len(_alone) >= _ALONE_IN_FLIGHT:
            waiting.append(c)
            continue
        task = asyncio.get_running_loop().create_task(
            _beside(c, refused), name=f"pg_delivery {_key(c)}"
        )
        _alone.add(task)
        task.add_done_callback(_alone.discard)
    return waiting


async def _beside(c: Claimed, refused: Sequence[str]) -> None:
    try:
        await _publish_pass([c], refused=refused, worker=True)
    except Exception as e:  # noqa: BLE001 — nothing awaits this task; its claim was released
        log.warning("pg_delivery: %s seq %s not sent alone: %s", _ns(c), c.seq, error_summary(e))


async def drain_alone(timeout_s: float) -> None:
    """Wait, at most `timeout_s`, for this process's sends alone to end, then cancel the
    rest: at a lane's stop."""
    if not _alone:
        return
    _, pending = await asyncio.wait(set(_alone), timeout=timeout_s)
    for task in pending:
        task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)


async def _publish_marked(claims: list[Claimed], run: _Pass, *, stub: bool = False) -> int:
    """`_publish`, cut at the claims' deadline or an admission's wait (`TimeoutError`),
    with the claims marked as running while it does: a lane's pass cancelled in it keeps
    them held. A publish that ends, either way, or is cut, clears the mark."""
    keys = {_key(c) for c in claims} if run.worker else set()
    run.running |= keys
    try:
        async with asyncio.timeout(run.time_left(claims)):
            landed = await _publish(claims, stub=stub, confirm=run.worker)
    except asyncio.CancelledError:
        raise
    except BaseException:
        run.running -= keys
        raise
    run.running -= keys
    if run.worker and landed:
        # A lane's statements name no org: usage_cost_rollup splits their ClickHouse work
        # in an hour by each org's revisions published in it.
        for org, n in Counter(c.org for c in claims).items():
            usage_meter.count_published(org, n)
    return landed


async def _last_attempt(c: Claimed, error: Exception | None, run: _Pass) -> None:
    """A claim whose publish failed on its last attempt (`error`), or that comes back past
    the limit (None): a stub of its search document when that is all it owes, otherwise
    parked; counted on `run`. A stub an unfinished erasure refuses was not tried, and one
    with no outcome (cut at its deadline or an admission's wait) may still land: after a
    failed publish, that failure counts, unparked, so the next pass sends only the stub.
    Past the limit, the first is released and the second waits in `run`
    (`_release_unanswered`). A refusal of the whole namespace is raised, after that count,
    so its other claims are not tried."""
    started = time.monotonic()
    try:
        if await _publish_stub(c, run):
            run.landed += 1
            return
    except pg.PostgresUnavailableError:
        raise
    except refusals.ErasureUnfinished as e:
        if error is not None:
            counted = await pg_memory.record_failure([c], error)
            run.failed += counted
        if e.whole_namespace:
            raise  # the caller releases the namespace's claims
        if error is None:
            await pg_memory.release([c])
        return
    except Exception as e:  # noqa: BLE001 — the stub's refusal is the attempt's, counted below
        if await _no_outcome(e):
            if error is None:
                run.to_release.append(
                    _Unanswered(c, may_count=True, single=True, started=started, error=e)
                )
                run.unanswered += 1
            else:
                # The failed publish counts, unparked, and the next pass sends only the
                # stub; this one may still land within its lease, which the claim keeps.
                run.failed += await pg_memory.record_failure([c], error)
            return
        error = e
    if error is not None:
        await _park(c, error, run)


async def _park(c: Claimed, error: Exception, run: _Pass) -> None:
    """Count `error` as the claim's last attempt: no claim takes it again."""
    counted = await pg_memory.record_failure([c], error, park=True)
    run.failed += counted
    if counted:
        log.error("pg_delivery: %s seq %s parked: %s", _ns(c), c.seq, error_summary(error))


async def _publish_stub(c: Claimed, run: _Pass) -> bool:
    """A stub of the claim's search document, under a full lease again, when its memory
    row is in and its search document owed: it is findable until it is embedded. False
    when the claim is no longer held or owes its memory row; raises what refused the
    stub or the audit row it still owes."""
    renewed = await run.renew([c])
    if not renewed:
        return False
    held = renewed[0]
    if held.targets & pg_memory.SEARCHED != pg_memory.SEARCH_DOC:
        await pg_memory.release(renewed)
        return False
    return bool(await _publish_marked([held], run, stub=True))


def _ns(c: Claimed) -> tuple[str, str]:
    return (c.org, c.namespace)


async def deliver_namespace(
    org: str, namespace: str, seqs: Sequence[int] | None = None, *, deadline: float | None = None
) -> int:
    """Publish a few of the namespace's deliveries whose lease ran out (of `seqs` alone when
    given), now (LOOM_PG_ADMISSION_HELP_ROWS, oldest first): what an admission waiting on
    them does instead of waiting for the next pass. Its sends are cut at the admission's
    `deadline` (monotonic), which one may otherwise outlast up to its claim's: a send cut
    there is handed back as one with no outcome, and what was not sent is held back, both
    due again within seconds. Never raises: another writer's revision that fails is the
    delivery worker's to retry, and the admission keeps waiting."""
    cut_at = math.inf if deadline is None else deadline
    if time.monotonic() >= cut_at:
        return 0
    try:
        # The request gate admitted this org, so its own namespace leaves none out.
        # Deliveries sent alone are left to the lanes, which send them beside a pass.
        claims = await pg_memory.claim_due(
            settings.pg_admission_help_rows,
            refused=[],
            scope=(org, namespace),
            seqs=seqs,
            alone=0,
        )
        if not claims:
            return 0
        landed, _ = await publish_claims(claims, refused=[], worker=False, cut_at=cut_at)
        return landed
    except Exception as e:  # noqa: BLE001 — someone else's delivery must not fail this write
        log.warning("pg_delivery: help for %s/%s failed: %s", org, namespace, error_summary(e))
        return 0
