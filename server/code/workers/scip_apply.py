"""Apply staged SCIP deltas to the compiler-grade tier.

Batches arrive via code.scip_ingest as chunked JSON parts; this loop finds
pending batches whose every part is present, reassembles the delta, applies
it (upsert tier='scip' symbols/edges per touched file, tombstone what the
delta stopped emitting), and marks the batch applied. Re-apply after a
crash is idempotent — apply converges on the same live set.

Under the Postgres authority a batch is a `code_scip` job (`pg_scip_jobs`): a pass
claims the due jobs one at a time, one per namespace at a time (the job's serial key),
each under a lease it renews before every write phase, whose end bounds that phase's
inserts, so an erasure that fences the job waits for its last insert. A run that would
still be writing when the pass's deadline cancels it is handed back instead and taken
first by the next pass, which reads the org from the cursor this pass left. A run that
Postgres or ClickHouse did not answer keeps its job, and with it its namespace's turn,
until a longer lease passes; the last run the cap allows fails the batch with the store's
answer instead. A batch whose runs stopped `_ATTEMPTS` times before they ended is failed.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import time
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import pydantic

from server.code.domain.index.blame_range import sha_text
from server.code.domain.index.scip_jobs import KIND
from server.core import jobs, org_registry, pg, rmt_carry
from server.core.datetimes import naive_utc_now
from server.core.errors import BACKEND_NOT_NOW, ValidationError, caller_text
from server.core.pg import PostgresUnavailableError
from server.settings import settings
from server.workers import pass_context
from server.workers.status import record_pass

if TYPE_CHECKING:
    from server.code.app.index.scip_delta import ScipApplyStats, ScipDelta
    from server.code.store.index import CodeRepo, pg_scip_jobs
    from server.code.store.index.scip_staging import ScipPart

logger = logging.getLogger("loom.workers.code_scip_apply")

WORKER = "code_scip_apply"
_LEASE_S = 120.0  # not a setting: what an erasure waits for a run's last insert
# A batch whose runs stopped this often before they ended (a lost lease, a store that did
# not answer, a pass too short for it, a process that stopped) is failed; a run handed back
# mid-pass is not counted.
_ATTEMPTS = 3  # not a setting: a bound on the runs of one upload
# What a store answers when it is down, busy or past a statement's deadline: the batch is
# not at fault.
_PASSING = (*BACKEND_NOT_NOW, PostgresUnavailableError)
# A run hands its job back rather than start a write phase this close to the pass's
# deadline: longer than one phase of `APPLY_ROUND_FILES` files and the hand-back take.
_PASS_END_S = 30.0  # not a setting: a bound on one write phase
# The batches a pass applies at most, as the ClickHouse pick's 3 for each of 50 namespaces.
_PER_PASS = 150  # not a setting: a bound on one pass
_STOPPED = (
    f"the apply stopped {_ATTEMPTS} times before it ended (its lease lost, a store that "
    "did not answer, a whole pass too short for it or its process stopped)"
)
_HANDED_BACK = "handed back at the pass end"
_clock = time.monotonic  # a seam for the tests


class _PassEnds(BaseException):
    """The pass's deadline is too near for another write phase. A BaseException, as
    `PassStopped` is, so no `except Exception` in the apply carries on past it."""


@dataclass
class CodeScipApplyResult:
    batches_applied: int = 0
    batches_failed: int = 0
    files: int = 0
    symbols_new: int = 0
    edges_new: int = 0
    errors: list[str] = field(default_factory=list)


def watermark_key_for(producer: str) -> str:
    """scip_commit stays the C++ key (freshness gauge + delta worker read
    it); python producers advance their own — see the comment at the call
    site for why sharing one key regresses windows."""
    low = producer.lower()
    if "python" in low:
        return "scip_commit_py"
    if "typescript" in low:
        return "scip_commit_ts"
    if low in ("go", "scip-go") or low.startswith("scip-go"):
        return "scip_commit_go"
    return "scip_commit"


def tier_for(producer: str) -> str:
    """The compiler tier an upload's producer applies for: the one whose watermark it
    moves (`watermark_key_for`)."""
    from server.code.domain.index.compiler_tiers import TIERS

    key = watermark_key_for(producer)
    return next(t.producer for t in TIERS if t.watermark_key == key)


async def run_pass() -> CodeScipApplyResult:
    result = CodeScipApplyResult()
    with record_pass("code_scip_apply") as rec:
        await _run(result)
        rec.outcome = {
            "batches_applied": result.batches_applied,
            "batches_failed": result.batches_failed,
            "files": result.files,
            "symbols_new": result.symbols_new,
            "edges_new": result.edges_new,
        }
    return result


async def _run(result: CodeScipApplyResult) -> None:
    from server.code.app.index.scip_delta import apply_delta
    from server.code.store.index import CodeRepo

    repo = CodeRepo()
    refused = await org_registry.work_refused()
    if pg.enabled():
        if refused is not None:  # None: a shut cell gate, nothing may be claimed
            await _run_jobs(repo, result, refused)
        return
    # Every namespace with a complete pending batch, not only the registry's:
    # the upload was already gated by a writer token on that namespace, and a
    # namespace indexed by the CLI alone has no other way to receive its
    # compiler tier. One statement for all of them.
    batches = []
    if refused is not None:  # None: a shut cell gate, nothing may be taken
        batches = await repo.pending_scip_batches(per_namespace=3, refused=refused)
    for batch in batches:
        org, ns = str(batch["org"]), str(batch["namespace"])
        if not org_registry.takes_work(org, refused):
            continue  # its org is not active on this cell: the batch waits
        batch_id = str(batch["batch_id"])
        commit = sha_text(batch.get("commit_sha"))
        try:
            delta = _decode(await repo.scip_parts(org, ns, batch_id))
            stats = await apply_delta(
                repo, org, ns, delta, tier=tier_for(str(batch.get("producer") or ""))
            )
            await repo.upsert_scip_batch(
                org,
                ns,
                batch_id,
                commit_sha=commit,
                base_sha=sha_text(batch.get("base_sha")),
                total_parts=int(batch.get("total_parts") or 0),
                status="applied",
                producer=str(batch.get("producer") or ""),
                applied_at=naive_utc_now(),
                created_at=batch.get("created_at"),
            )
            # Producer-scoped watermark: the python tier (scip-python) and
            # the C++ tier (scip-clang) run on different toolchains and
            # cadences — a shared key would let a python backfill at an
            # older commit REGRESS the C++ watermark and re-widen its next
            # delta window. "scip_commit" stays the C++ key (the freshness
            # gauge and delta worker read it); python batches advance
            # "scip_commit_py".
            producer = str(batch.get("producer") or "")
            await repo.set_state(org, ns, watermark_key_for(producer), commit, detail=batch_id)
            result.batches_applied += 1
            result.files += stats.files
            result.symbols_new += stats.symbols_new
            result.edges_new += stats.edges_new
        except Exception as e:
            logger.exception("code_scip_apply: batch %s failed", batch_id)
            result.batches_failed += 1
            result.errors.append(f"{batch_id}: {type(e).__name__}: {e}")
            pass_context.note_failure(e, ns)
            try:
                await repo.upsert_scip_batch(
                    org,
                    ns,
                    batch_id,
                    commit_sha=commit,
                    base_sha=sha_text(batch.get("base_sha")),
                    total_parts=int(batch.get("total_parts") or 0),
                    status="failed",
                    # `code.scip_status` returns it: the kind, or Loom's words about the
                    # uploader's batch (`VALIDATION_FAILED: ...`); the text is logged above.
                    error=caller_text(e)[:500],
                    producer=str(batch.get("producer") or ""),
                    created_at=batch.get("created_at"),
                )
            except Exception as mark_err:  # noqa: BLE001 — the batch stays pending; the rest apply
                logger.warning("code_scip_apply: marking %s failed: %s", batch_id, mark_err)


def _decode(parts: Sequence[ScipPart]) -> ScipDelta:
    """The batch's delta from its parts, in seq order, each checked against its hash."""
    from server.code.app.index.scip_delta import DELTA_VERSIONS, ScipDelta

    payload = "".join(str(p["payload"]) for p in parts)
    for p in parts:
        got = hashlib.sha256(str(p["payload"]).encode()).hexdigest()
        want = sha_text(p.get("payload_hash"))
        if want and got != want:
            raise ValidationError(f"part {p['seq']} hash mismatch")
    try:
        delta = ScipDelta.model_validate_json(payload)
    except pydantic.ValidationError as e:
        # The uploader reads `code.scip_status`: the first bad field, not its value.
        where = ".".join(str(x) for x in e.errors()[0]["loc"]) or "the top"
        raise ValidationError(f"the batch is not a SCIP delta (at {where})") from e
    if delta.delta_version not in DELTA_VERSIONS:
        raise ValidationError(f"unsupported delta_version {delta.delta_version}")
    return delta


async def _run_jobs(repo: CodeRepo, result: CodeScipApplyResult, refused: list[str]) -> None:
    """Claim and apply due jobs, one at a time, until none is due, `_PER_PASS` have been
    taken, or half the pass's deadline has gone: a run that starts then has at least the
    other half. A pass that stops with work left says so (`mark_behind`)."""
    from server.workers.registry import pass_deadline_seconds

    deadline = pass_deadline_seconds(WORKER)
    started = _clock()
    pass_ends = started + deadline
    after, resume = _cursor_left()
    for taken in range(_PER_PASS):
        if _clock() >= started + deadline / 2:
            break
        pass_context.check_stop()
        after, job = await _claim(refused, after, resume)
        resume = False
        if job is None:
            return
        pass_context.set_cursor(json.dumps([after, False]))
        if not await _apply_job(repo, job, result, first=taken == 0, pass_ends=pass_ends):
            pass_context.set_cursor(json.dumps([job.org, True]))  # the next pass starts here
            break
    pass_context.mark_behind()


def _cursor_left() -> tuple[str | None, bool]:
    """The org the last pass served last, and whether it handed a run back there, from
    the cursor it left, `[org, handed_back]`; no org for none or one of another shape."""
    try:
        left = json.loads(pass_context.resume_cursor() or "[]")
    except ValueError:
        left = []
    if not (isinstance(left, list) and len(left) == 2 and isinstance(left[0], str)):
        return None, False
    return left[0], left[1] is True


async def _claim(
    refused: list[str], after: str | None, resume: bool
) -> tuple[str | None, jobs.Job | None]:
    """A due job: in the org `after` names when a run was handed back there, else in the
    first org past it holding one. Returns the org served, the next claim's `after`."""
    if resume:
        _, taken = await jobs.claim(
            KIND, limit=1, lease_s=_LEASE_S, refused=refused, org_only=after
        )
        if taken:
            return after, taken[0]
    org, taken = await jobs.claim(KIND, limit=1, lease_s=_LEASE_S, after=after, refused=refused)
    return org or after, (taken[0] if taken else None)


async def _apply_job(
    repo: CodeRepo, job: jobs.Job, result: CodeScipApplyResult, *, first: bool, pass_ends: float
) -> bool:
    """Apply a claimed job's batch and end the job under its token: done, or failed for
    good; False when the run was handed back at the pass's end. A run that loses the job
    (an erasure fenced it, its renewals failed), or that a store did not answer before its
    last allowed run, leaves it to its lease."""
    from server.code.store.index import pg_scip_jobs

    batch_id = str(job.payload["batch_id"])
    try:
        if _runs(job) > _ATTEMPTS:
            stopped = ValidationError(_STOPPED)
            await jobs.fail(job, caller_text(stopped))
            result.batches_failed += 1
            result.errors.append(f"{batch_id}: {_STOPPED}")
            pass_context.note_failure(stopped, job.namespace)
            return True
        async with jobs.renewed(job, _LEASE_S) as held:
            try:
                stats = await _apply_held(repo, held, pass_ends)
            except _PassEnds:
                held.stop()
                # The pass's first claim had the whole pass: its run is counted.
                await pg_scip_jobs.hand_back(held.job, _HANDED_BACK, spared=not first)
                return False
            except jobs.JobLost:
                raise
            except Exception as e:
                held.stop()
                text = caller_text(e)
                result.errors.append(f"{batch_id}: {text}")
                pass_context.note_failure(e, job.namespace)
                if isinstance(e, _PASSING) and _runs(held.job) < _ATTEMPTS:
                    logger.warning("code_scip_apply: batch %s runs again later: %s", batch_id, text)
                    await _back_off(held.job)
                    return True
                logger.exception("code_scip_apply: batch %s failed", batch_id)
                result.batches_failed += 1
                await jobs.fail(held.job, text[:500])
                return True
            held.stop()
            await jobs.complete(held.job)
    except jobs.JobLost:
        logger.info("code_scip_apply: batch %s lost its claim (fenced, or not renewed)", batch_id)
        return True
    result.batches_applied += 1
    result.files += stats.files
    result.symbols_new += stats.symbols_new
    result.edges_new += stats.edges_new
    return True


def _runs(job: jobs.Job) -> int:
    """The job's runs the cap counts: its claims less those handed back mid-pass."""
    return job.attempts - int(job.payload.get("handed_back") or 0)


async def _back_off(job: jobs.Job) -> None:
    """Keep the job running, its namespace's later batches behind it, under a lease of
    `_LEASE_S` times its runs; when Postgres does not answer, the lease it has stands."""
    with contextlib.suppress(*_PASSING):
        await jobs.renew(job, _LEASE_S * _runs(job))


async def _apply_held(repo: CodeRepo, held: jobs.Held, pass_ends: float) -> ScipApplyStats:
    """Read the parts the job recorded, decode them off the event loop and apply the
    delta, each write phase under a renewed lease (`leased`)."""
    from server.code.app.index.scip_delta import apply_delta
    from server.code.store.index import pg_scip_jobs

    job = held.job
    org, ns, batch = job.org, job.namespace, job.payload
    batch_id, producer = str(batch["batch_id"]), str(batch.get("producer") or "")
    recorded = await pg_scip_jobs.recorded_parts(job)
    await _require_under_cap(repo, job, recorded)
    hashes = {seq: part.payload_hash for seq, part in recorded.items()}
    stored = await repo.scip_parts_named(org, ns, batch_id, list(hashes.values()))
    named = {
        int(p["seq"]): p
        for p in stored
        if hashes.get(int(p["seq"])) == sha_text(p.get("payload_hash"))
    }
    parts = []
    for seq in range(int(batch["total_parts"])):
        if seq not in named:
            raise ValidationError(
                f"part {seq} of the batch is no longer stored (parts are kept 7 days); "
                "upload the batch again"
            )
        parts.append(named[seq])
    delta = await asyncio.to_thread(_decode, parts)
    del parts, stored, named

    @contextlib.asynccontextmanager
    async def leased() -> AsyncIterator[None]:
        # A run that would still write when the pass's deadline cancels it stops here;
        # each phase's inserts start by the end of the lease renewed for it.
        if _clock() >= pass_ends - _PASS_END_S:
            raise _PassEnds
        held.job = await jobs.renew(held.job, _LEASE_S)
        with rmt_carry.under_lease(held.job.deadline):
            yield

    stats = await apply_delta(repo, org, ns, delta, tier=tier_for(producer), leased=leased)
    async with leased():
        commit = str(batch.get("commit_sha") or "")
        await repo.set_state(org, ns, watermark_key_for(producer), commit, detail=batch_id)
    return stats


async def _require_under_cap(
    repo: CodeRepo, job: jobs.Job, recorded: dict[int, pg_scip_jobs.Recorded]
) -> None:
    """A part the boot carried from a ClickHouse-only build is recorded with no size. The
    bytes of such parts are summed in ClickHouse before any payload is read, so a batch
    past `code_scip_max_batch_bytes` fails naming it rather than taking the worker's
    memory."""
    unsized = {seq: part.payload_hash for seq, part in recorded.items() if part.bytes is None}
    if not unsized:
        return
    batch_id = str(job.payload["batch_id"])
    size = sum(part.bytes or 0 for part in recorded.values())
    size += await repo.scip_parts_bytes(job.org, job.namespace, batch_id, unsized)
    cap = settings.code_scip_max_batch_bytes
    if size > cap:
        raise ValidationError(
            f"the batch's parts are {size} bytes, past {cap} (code_scip_max_batch_bytes); an "
            "operator can raise LOOM_CODE_SCIP_MAX_BATCH_BYTES, with about 20 times it in the "
            "apply worker's memory, then run `loom code scip-retry` on the batch"
        )
