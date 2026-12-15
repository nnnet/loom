"""code.scip_ingest / code.scip_status / code.refresh handlers — the
surfaces CI pushes through: compiler-tier deltas (scip_ingest) and the
merge trigger (refresh) that tells loom "new code, index it now"."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import math
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

from server.code.api.models_ingest import (
    CodeRefreshInput,
    CodeRefreshOutput,
    CodeScipIngestInput,
    CodeScipIngestOutput,
    CodeScipStatusInput,
    CodeScipStatusOutput,
)
from server.code.app.common import invalidate_index_as_of, require_code_intel, resolve_code_identity
from server.code.app.index import erasing
from server.code.app.index.entry_lock import entry_lease_ttl_s
from server.code.app.spans import set_code_span_attributes
from server.code.domain.index.blame_range import sha_text
from server.code.store.index import CodeRepo, pg_scip_jobs
from server.core import errors, leases, pg, pg_lease, rmt_carry
from server.core.background import TaskSet
from server.core.datetimes import to_naive_utc
from server.core.errors import (
    LoomServerError,
    NotFoundError,
    OverloadedError,
    ValidationError,
    stored_caller_text,
)
from server.core.ttl_cache import TtlCache
from server.settings import settings

logger = logging.getLogger(__name__)


# (org, ns) -> the lock a refresh here holds. One dropped while held lets one more trigger
# past it to the lease.
_REFRESH_LOCKS: TtlCache[tuple[str, str], asyncio.Lock] = TtlCache(
    math.inf, name="code.refresh_locks", maxsize=10_000
)
_REFRESH_TASKS = TaskSet()


# A refresh holds the namespace's lease while it runs. ClickHouse-only, CI calls that land
# on different replicas then run one pass, not one each; in Postgres mode the leader's
# ingest pass holds it too, for each entry it runs, so that pass and a refresh never index
# one entry at once. A dead holder's lease expires after the entry lock's TTL
# (`entry_lease_ttl_s`).
def refresh_lease_name(org: str, ns: str) -> str:
    return f"code_refresh:{quote(org, safe='')}/{quote(ns, safe='')}"


async def _take_lease(org: str, ns: str) -> leases.Lease | None:
    """ClickHouse-only, the namespace's deployment-wide refresh lease, without waiting;
    None when the store cannot be asked (the process lock alone). LeaseBusy when another
    process holds it."""
    name = refresh_lease_name(org, ns)
    try:
        lease = await leases.take(name, ttl_s=entry_lease_ttl_s())
    except leases.LeaseUnavailable as e:
        logger.warning("code.refresh lease %s: %s", name, e.__cause__ or e)
        return None
    if lease is None:
        raise leases.LeaseBusy(name)
    return lease


def _renewed(lease: leases.Lease | None) -> contextlib.AbstractAsyncContextManager[object]:
    """`lease` renewed for the block and released after; nothing without one."""
    return lease.renewed() if lease is not None else contextlib.nullcontext()


@contextlib.asynccontextmanager
async def _held_taken(lock: asyncio.Lock, lease: leases.Lease | None) -> AsyncIterator[bool]:
    """ClickHouse-only, the lease taken before, renewed (and released) from before the
    lock wait, so a refresh cancelled while it waits gives it up too, then the lock."""
    async with _renewed(lease), lock:
        yield True


@contextlib.asynccontextmanager
async def _held_waited(org: str, ns: str, lock: asyncio.Lock, wait_s: float) -> AsyncIterator[bool]:
    """In Postgres mode, the lock, so a trigger here meanwhile answers `already_running`,
    then the refresh lease once its holder gives it up, within `wait_s`; False when it
    stayed held. LeaseUnavailable when the store did not answer: the refresh runs no pass
    then, as the leader's pass runs no entry whose lease it could not take."""
    async with lock:
        name = refresh_lease_name(org, ns)
        lease = await leases.take(name, ttl_s=entry_lease_ttl_s(), wait_s=wait_s)
        if lease is None:
            yield False
            return
        async with lease.renewed():
            yield True


async def _settle_links(org: str, ns: str, by: float) -> None:
    """Follow the namespace's memory links and document anchors to the head the pass
    indexed, together, until loop time `by`, so their state is current when the refresh
    answers, not a worker interval later. Never raises."""
    await asyncio.gather(_settle_memory(org, ns, by), _settle_documents(org, ns, by))


async def _settle_memory(org: str, ns: str, by: float) -> None:
    """The memory link recheck until `by`: links another pass is checking, a recheck that
    fails and one cut at `by` are left to the link worker's next pass."""
    from server.memory.app import code_link_recheck

    await _settled(
        "memory links", org, ns, by, lambda: code_link_recheck.recheck_repository(org, ns)
    )


async def _settle_documents(org: str, ns: str, by: float) -> None:
    """The document anchor follow until `by`, left to the anchor worker as the memory leg
    leaves its links."""
    from server.knowledge.app import anchor_pass

    await _settled("document anchors", org, ns, by, lambda: anchor_pass.follow_repository(org, ns))


async def _settled(
    what: str, org: str, ns: str, by: float, follow: Callable[[], Awaitable[Any]]
) -> None:
    from server.workers.status import log_pass_errors

    cut = asyncio.timeout_at(by)
    try:
        async with cut:
            result = await follow()
    except leases.LeaseBusy:
        logger.info("code.refresh(%s/%s): another pass is checking the %s", org, ns, what)
    except Exception:
        # the index is refreshed either way: the refresh answers for that alone
        if cut.expired():
            logger.warning("code.refresh(%s/%s): the %s check was cut short", org, ns, what)
        else:
            logger.exception("code.refresh(%s/%s): the %s check failed", org, ns, what)
    else:
        if result is not None:
            log_pass_errors(logger, f"code.refresh({org}/{ns}) {what}", result.errors)


async def _refresh_pass(org: str, ns: str) -> None:
    """The ingest pass of the namespace, as a refresh runs it."""
    from server.code.app.index.ingest_pass import run_pass

    result = await run_pass(org, ns)
    # The freshness envelope (as_of, 30 s cache) must not lag its own refresh.
    invalidate_index_as_of(org, ns)
    logger.info(
        "code.refresh(%s/%s): ingested %d commit(s), head %s",
        org,
        ns,
        result.commits,
        result.head[:12],
    )


async def _one_refresh(
    org: str, ns: str, held: contextlib.AbstractAsyncContextManager[bool]
) -> bool:
    """Whether a refresh's ingest pass ran to its end, under `held` (`_held_taken`,
    `_held_waited`). An error taking `held` goes up: no pass ran."""
    try:
        async with held as free:
            if not free:
                logger.info("code.refresh(%s/%s): the lease stayed held; no pass ran", org, ns)
                return False
            try:
                await _refresh_pass(org, ns)
            except Exception:
                logger.exception("code.refresh: ingest pass failed")
                return False
    except leases.LeaseLost:
        logger.warning("code.refresh(%s/%s): lease lost; the pass stopped", org, ns)
        return False
    return True


async def handle_code_refresh(input: CodeRefreshInput) -> CodeRefreshOutput:
    """CI push-trigger: 'new code just merged — index it NOW'.

    The per-merge poller (code_ingest worker) is the fallback cadence; this
    op is the fast path a merge-queue CI job calls right after pushing, so
    agents see the new code in seconds instead of waiting out the poll
    interval. Runs the SAME ingest pass the worker runs (same watermark,
    same idempotent upserts), scoped to the addressed namespace, under the
    namespace's lease across every replica. ClickHouse-only, concurrent triggers for
    one namespace coalesce wherever they land, and a trigger racing the poller runs
    beside it, harmlessly. In Postgres mode the poller's pass holds the lease of each
    entry it runs, and may have fetched before the push: a trigger waits for the lease,
    whoever holds it, then runs its own pass, so only triggers on one replica coalesce;
    with `wait`, a wait the lease store cannot answer fails the call (503).
    A mirror this host lacks is cloned in the background, not in the pass.
    A pass that ran to its end is followed by the recheck of the memories linked to the
    namespace's code (`_settle_links`), inside the wait when the caller waits.

    Only a CONFIGURED namespace can be refreshed: the addressed identity
    must match a repo entry (scalar config or LOOM_CODE_REPOS_JSON), else
    404. Branch choice lives in that config — CI can fire for any push,
    but only branches an operator configured ever get indexed. An entry another
    Loom instance indexes is refused (`INDEXED_ELSEWHERE`): this deployment runs
    no pass for it, and nothing is written.

    Works even when the poller worker is disabled, so a deployment can be
    trigger-only (LOOM_CODE_INGEST_ENABLED=false + CI calls after merge).
    """
    from server.code.domain.index.repos import (
        INDEXED_ELSEWHERE,
        externally_indexed,
        repo_for_namespace,
    )

    require_code_intel()
    org, ns = resolve_code_identity(input.org, input.namespace)
    cfg = repo_for_namespace(org, ns)
    if cfg is None:
        raise NotFoundError(f"namespace {org}/{ns} is not configured for code indexing")
    if externally_indexed(cfg):
        raise ValidationError(
            f"{org}/{ns} {INDEXED_ELSEWHERE}: this deployment runs no ingest pass for it",
            code="INDEXED_ELSEWHERE",
        )
    if await erasing.being_erased(org, ns):
        raise errors.ErasureRunningError(f"{org}/{ns} is being erased; refresh it after that")
    repo = CodeRepo()
    head_before = await repo.get_state(org, ns, "git_head")
    # Durable "CI reached us" breadcrumb. The poller keeps the index fresh
    # on its own, so a hook that never fires is invisible in the watermarks;
    # the dashboard's Health view reads this key to show "last CI refresh".
    await repo.set_state(
        org,
        ns,
        "last_refresh_at",
        datetime.now(UTC).isoformat(timespec="seconds"),
        detail=" ".join(
            f"{k}={v}"
            for k, v in (("agent", input.agent), ("expected_head", input.expected_head[:12]))
            if v
        ),
    )

    lock = _REFRESH_LOCKS.get((org, ns))
    if lock is None:
        lock = asyncio.Lock()
        _REFRESH_LOCKS.put((org, ns), lock)
    already_running = CodeRefreshOutput(
        triggered=False,
        already_running=True,
        head_before=head_before,
    )
    # A fast answer for a pass already running or waiting here, not exclusion: two
    # triggers can both get past it; the lease, or without one the lock, orders them.
    if lock.locked():
        return already_running
    lease: leases.Lease | None = None
    if not pg.enabled():
        try:
            lease = await _take_lease(org, ns)
        except leases.LeaseBusy:
            return already_running

    def held(wait_s: float) -> contextlib.AbstractAsyncContextManager[bool]:
        if pg.enabled():
            return _held_waited(org, ns, lock, wait_s)
        return _held_taken(lock, lease)

    loop = asyncio.get_running_loop()
    if input.wait:
        # the links are followed in what the pass leaves of the wait, and never fail it
        wait_ends = loop.time() + input.wait_timeout_seconds
        # the wait for a pass that holds the lease counts against the timeout too; a wait
        # the lease store does not answer fails the call (503), so CI sends it again
        one = _one_refresh(org, ns, held(math.inf))
        if await asyncio.wait_for(one, timeout=input.wait_timeout_seconds):
            await _settle_links(org, ns, wait_ends)
        head_after = await repo.get_state(org, ns, "git_head")
        return CodeRefreshOutput(
            triggered=True,
            already_running=False,
            head_before=head_before,
            head_after=head_after,
        )

    async def _in_background() -> None:
        from server.workers.registry import pass_deadline_seconds

        try:
            # as long as the poller's pass may hold the lease
            ran = await _one_refresh(org, ns, held(pass_deadline_seconds("code_ingest")))
        except leases.LeaseUnavailable as e:
            logger.warning(
                "code.refresh(%s/%s): the lease store did not answer; no pass ran: %s",
                org,
                ns,
                e.__cause__ or e,
            )
            return
        if ran:
            # for as long as a pass of the link worker may run
            await _settle_links(org, ns, loop.time() + settings.memory_code_links_max_pass_seconds)

    _REFRESH_TASKS.spawn(_in_background(), name="code-refresh")
    return CodeRefreshOutput(
        triggered=True,
        already_running=False,
        head_before=head_before,
    )


class EntryLeaseNotHeld(LoomServerError):
    """The pass that built this upload no longer holds its entry's lease:
    another pass may be indexing the entry, so its batch must not complete."""

    code = "ENTRY_LEASE_NOT_HELD"
    status_code = 409


async def _require_entry_lease(org: str, ns: str, holder: str) -> None:
    from server.code.app.index.entry_lock import entry_lease_name

    name = entry_lease_name(org, ns)
    if not await leases.held_by(name, holder):
        raise EntryLeaseNotHeld(f"{holder} no longer holds {name}; the upload is refused")


def _require_repo_entry(org: str, ns: str) -> None:
    """Where MCP serves the upload ops (`mcp_code_upload_tools`), every MCP caller that
    may write some namespace, a memory namespace of its own included, reaches
    `code.scip_ingest`. An upload is then accepted only for a namespace that has a
    repository entry, the operator's or a self-service one, so no other namespace
    stores upload batches. With the setting off the op takes any namespace its caller
    may write."""
    from server.code.domain.index.repos import repo_for_namespace

    if settings.mcp_code_upload_tools and repo_for_namespace(org, ns) is None:
        raise NotFoundError(
            f"{org}/{ns} is not a repository index: this deployment accepts a compiler-tier "
            "upload only for a repository it indexes (LOOM_MCP_CODE_UPLOAD_TOOLS); "
            "code.repos lists them"
        )


async def handle_code_scip_ingest(input: CodeScipIngestInput) -> CodeScipIngestOutput:
    """Accept one part of a SCIP index upload (compiler-tier symbols and references) for a batch."""
    require_code_intel()
    org, ns = resolve_code_identity(input.org, input.namespace)
    _require_repo_entry(org, ns)

    payload_bytes = len(input.payload.encode("utf-8"))
    if payload_bytes > settings.code_scip_max_part_bytes:
        raise ValidationError(
            f"payload part is {payload_bytes} bytes; max {settings.code_scip_max_part_bytes}"
        )
    if input.total_parts > settings.code_scip_max_parts:
        raise ValidationError(
            f"total_parts {input.total_parts} exceeds max {settings.code_scip_max_parts}"
        )
    if not (0 <= input.seq < input.total_parts):
        raise ValidationError(f"seq {input.seq} outside [0, {input.total_parts})")

    if input.entry_lease_holder:
        await _require_entry_lease(org, ns, input.entry_lease_holder)

    repo = CodeRepo()
    payload_hash = hashlib.sha256(input.payload.encode("utf-8")).hexdigest()
    if pg.enabled():
        return await _ingest_job(repo, org, ns, input, payload_hash, payload_bytes)
    await repo.insert_scip_part(org, ns, input.batch_id, input.seq, input.payload, payload_hash)
    # Upsert the batch bookkeeping row (idempotent re-uploads refresh it).
    existing = await repo.get_scip_batch(org, ns, input.batch_id)
    if existing is None or str(existing.get("status")) == "pending":
        await repo.upsert_scip_batch(
            org,
            ns,
            input.batch_id,
            commit_sha=input.commit_sha,
            base_sha=input.base_sha,
            total_parts=input.total_parts,
            status="pending",
            producer=input.producer,
            created_at=existing.get("created_at") if existing else None,
        )
    received = await repo.scip_parts_received(org, ns, input.batch_id)
    return CodeScipIngestOutput(
        batch_id=input.batch_id,
        parts_received=received,
        total_parts=input.total_parts,
        complete=received >= input.total_parts,
    )


def _batch_of(input: CodeScipIngestInput) -> pg_scip_jobs.Batch:
    return pg_scip_jobs.Batch(
        batch_id=input.batch_id,
        commit_sha=input.commit_sha,
        base_sha=input.base_sha,
        total_parts=input.total_parts,
        producer=input.producer,
    )


def _batch_gone(batch_id: str) -> NotFoundError:
    return NotFoundError(
        f"scip batch {batch_id} takes no parts: an erasure has cancelled it, or a job of "
        "another kind holds its id"
    )


async def _ingest_job(
    repo: CodeRepo, org: str, ns: str, input: CodeScipIngestInput, payload_hash: str, size: int
) -> CodeScipIngestOutput:
    """Under the Postgres authority the batch is a `code_scip` job (`pg_scip_jobs`): the job
    takes the part under an upload lease, the part is stored before that lease ends, and
    the job then records it. An erasure's fence reports the lease, so it waits for a part
    in flight before it purges; one recorded after the fence asked the ledger again
    under the lease, so no part of a namespace being erased lands after its purge. A
    refused upload leaves the job as it is: a concurrent upload's lease is on its row. The
    batch's bytes are checked against the cap when the part is recorded, under the row
    lock, where a smaller part count has dropped the parts past it."""
    batch = _batch_of(input)
    what = "the batch's parts"
    await erasing.refuse_erased(org, ns, what)
    cap = settings.code_scip_max_batch_bytes
    if size > cap:
        raise _over_cap(cap)  # before the job exists: no batch could take this part
    started = time.monotonic()
    if not await pg_scip_jobs.begin_part(org, ns, batch):
        raise _batch_gone(input.batch_id)
    ends_at = pg_lease.lease_deadline(pg_scip_jobs.UPLOAD_LEASE_S, started)
    with rmt_carry.under_lease(ends_at):
        await erasing.refuse_erased(org, ns, what)
        if time.monotonic() >= ends_at:
            raise OverloadedError(
                "the part's upload lease ended before it was stored; send it again",
                retry_after_s=1,
            )
        await repo.insert_scip_part(org, ns, input.batch_id, input.seq, input.payload, payload_hash)
    try:
        recorded = await pg_scip_jobs.record_part(
            org, ns, batch, input.seq, payload_hash, size, cap=cap
        )
    except pg_scip_jobs.OverCap:
        raise _over_cap(cap) from None
    if recorded is None:
        raise _batch_gone(input.batch_id)
    received, total = recorded
    return CodeScipIngestOutput(
        batch_id=input.batch_id,
        parts_received=received,
        total_parts=total,
        complete=received >= total,
    )


def _over_cap(cap: int) -> ValidationError:
    return ValidationError(
        f"the batch's parts would pass {cap} bytes (code_scip_max_batch_bytes); an operator "
        "can raise LOOM_CODE_SCIP_MAX_BATCH_BYTES, with about 20 times it in the apply "
        "worker's memory"
    )


async def handle_code_scip_status(input: CodeScipStatusInput) -> CodeScipStatusOutput:
    """Report the progress of a SCIP upload batch: parts received and apply status."""
    require_code_intel()
    _require_uuid(input.batch_id)
    org, ns = resolve_code_identity(input.org, input.namespace)
    if pg.enabled():
        return await _status_job(org, ns, input.batch_id)
    repo = CodeRepo()
    batch = await repo.get_scip_batch(org, ns, input.batch_id)
    if batch is None:
        raise NotFoundError(f"scip batch not found: {input.batch_id}")
    received = await repo.scip_parts_received(org, ns, input.batch_id)
    set_code_span_attributes(route=str(batch["status"]), results=received)
    return CodeScipStatusOutput(
        batch_id=input.batch_id,
        status=str(batch["status"]),
        parts_received=received,
        total_parts=int(batch["total_parts"]),
        # A stored error can carry the driver's text (a statement, an address): the kind.
        error=_shown_batch_error(str(batch.get("error") or "")),
        commit_sha=sha_text(batch.get("commit_sha")),
        applied_at=str(batch.get("applied_at") or ""),
    )


# A job's state as `code.scip_status` names a batch's.
_JOB_STATUS = {"ready": "pending", "running": "pending", "done": "applied", "failed": "failed"}


async def _status_job(org: str, ns: str, batch_id: str) -> CodeScipStatusOutput:
    found = await pg_scip_jobs.status(org, ns, batch_id)
    if found is None:
        raise NotFoundError(f"scip batch not found: {batch_id}")
    status = _JOB_STATUS[found.state]
    received = int(found.payload["received"])
    set_code_span_attributes(route=status, results=received)
    applied_at = ""
    if status == "applied" and found.finished_at is not None:
        applied_at = str(to_naive_utc(found.finished_at).replace(microsecond=0))
    return CodeScipStatusOutput(
        batch_id=batch_id,
        status=status,
        parts_received=received,
        total_parts=int(found.payload["total_parts"]),
        error=_shown_batch_error(found.error if status == "failed" else ""),
        commit_sha=sha_text(found.payload.get("commit_sha")),
        applied_at=applied_at,
    )


def _shown_batch_error(stored: str) -> str:
    """A failed batch's `error` as `code.scip_status` returns it: `caller_text`'s shape,
    or a fixed sentence for text in no such shape."""
    return stored_caller_text(stored) or (
        "the apply failed; the error is in the server log" if stored else ""
    )


def _require_uuid(batch_id: str) -> None:
    """Reject a batch_id that is not a UUID with a 422.

    loom.code_scip_batches keys on a UUID column, so an unparsable id would otherwise reach
    ClickHouse and fail there as a 500 (code 376, CANNOT_PARSE_UUID); it is the caller's error.
    """
    try:
        uuid.UUID(batch_id)
    except (ValueError, AttributeError, TypeError) as exc:
        raise ValidationError(f"batch_id is not a UUID: {batch_id!r}") from exc
