"""`loom code scip-*`, `entries`, `entry-lock` and `forget-tier`: the compiler-tier
full and delta passes run by hand, failed-batch retry, and dropping the failing records
of a tier nothing runs any more."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import math
import signal
import sys
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from server.cli._ch import connect_code_plane, connect_declared, writes
from server.cli.code_backfill import _record_manual_pass
from server.cli.code_run import _identity, _local_entry, _note, _repo_cfg

if TYPE_CHECKING:
    from server.code.app.index.delta_file import DeltaFile


async def _scip_apply_only(
    args: argparse.Namespace,
    repo: Any,
    org: str,
    ns: str,
    git_head: str,
    delta: DeltaFile,
) -> int:
    """`scip-full --apply-delta`: apply a delta the harness already produced
    (`--keep-delta`). The apply is idempotent — a re-run key-diffs against
    the live rows and writes only what is missing — so an interrupted first
    apply resumes here without paying the index step again."""
    from server.code.app.index.entry_lock import check_held
    from server.code.app.index.scip_delta import apply_delta
    from server.code.workers.scip_apply import watermark_key_for

    if delta.commit != git_head:
        print(
            f"note: delta is at {delta.commit[:12]}, git_head is {git_head[:12]} — "
            "applying the delta's commit",
            file=sys.stderr,
        )
    print(f"applying {args.apply_delta} ({len(delta.paths)} files)…")
    stats = await apply_delta(repo, org, ns, delta, tier="clang")
    # scip-full runs scip-clang only, so its delta moves the C++ watermark, also
    # where clang is an extra tier beside the entry's own.
    key = watermark_key_for("clang")
    check_held()
    from server.code.app.index.scip_full import mark_done

    await mark_done(repo, org, ns, delta.commit)
    print(f"applied: {stats.model_dump()}")
    print(f"{key} -> {delta.commit[:12]}")
    _note(head=delta.commit[:12], harness_exit=0, **stats.model_dump())
    return 0


async def _scip_full(args: argparse.Namespace) -> int:
    from server.code.app.index.entry_lock import (
        EntryLockHeld,
        EntryLockLost,
        EntryLockUnavailable,
        entry_lock,
    )
    from server.core.ch import get_client

    # Before declaring the org: an unconfigured entry records nothing.
    cfg = _local_entry(_repo_cfg(args))
    await connect_code_plane(get_client(), args)
    org, ns = _identity(args)
    # scip-full runs scip-clang; an entry another compiler tier owns (Go,
    # Python, TypeScript) is that worker's to re-index, and its checkout is
    # the worker's to fetch. Same ownership test the delta pass applies.
    from server.code.app.index.producer_inference import worker_owns
    from server.code.store.index import CodeRepo

    if not await worker_owns(CodeRepo(), cfg, "clang"):
        producer = cfg.scip_producer or "inferred"
        print(f"skip {ns}: its compiler tier is {producer}, not clang; that tier's worker owns it")
        _note(skipped="not_clang", producer=producer)
        return 0
    # The whole entry runs under its lock, so a delta skips this entry while
    # the checkout moves and the watermark is written; other entries' deltas
    # run on. A delta already on the entry finishes first.
    try:
        async with entry_lock(org, ns, wait=False):
            return await _scip_full_locked(args, org, ns, cfg)
    except EntryLockHeld as held:
        print(f"entry lock held by a delta ({held.path}) — waiting…")
    except (EntryLockUnavailable, EntryLockLost) as e:
        print(f"entry lock: {e}", file=sys.stderr)
        return 1
    try:
        async with entry_lock(org, ns, wait=True):
            return await _scip_full_locked(args, org, ns, cfg)
    except (EntryLockHeld, EntryLockUnavailable, EntryLockLost) as e:  # waited the 4 h out
        print(f"entry lock: {e}", file=sys.stderr)
        return 1


def _write_tail(out: str) -> None:
    """The last MiB of the harness output, ending its last line."""
    tail = out[-1024 * 1024 :]
    sys.stdout.write(tail if not tail or tail.endswith("\n") else tail + "\n")


async def _scip_apply_recorded(
    args: argparse.Namespace, repo: Any, org: str, ns: str, git_head: str
) -> int:
    """`--apply-delta`, recording the apply's outcome as the full run's tier."""
    from server.code.app.index import tier_health
    from server.code.app.index.delta_file import open_delta
    from server.code.app.index.entry_lock import EntryLockLost

    # The kept delta, read as a worker reads one, under the same caps. A missing, refused
    # or unreadable file is the caller's input, not a failure of the tier: it is read
    # before anything is recorded.
    delta = await asyncio.to_thread(open_delta, Path(args.apply_delta))
    try:
        rc = await _scip_apply_only(args, repo, org, ns, git_head, delta)
    except EntryLockLost:
        raise  # the entry is another host's now: no further write
    except Exception as e:
        await tier_health.record(repo, org, ns, "clang_full", e)
        raise
    await tier_health.record(repo, org, ns, "clang_full")  # the full run's index applied
    return rc


def _scip_full_paths(args: argparse.Namespace, cfg: Any) -> tuple[Path, Path, Path, list[str]]:
    """The checkout, bare repository and scip-clang binary, and what is missing.

    Absolute, as every path the sandbox mounts must be: bwrap runs the job in
    another directory. Without --checkout the tier's own tree, made if missing."""
    from server.code.app.index import scip_full
    from server.code.app.index.compiler_tier import resolve_binary, resolve_checkout
    from server.settings import settings

    bare, missing = Path(cfg.git_dir), []
    if args.checkout:
        checkout = Path(args.checkout)
        missing = [str(p) for p in (checkout, bare) if not p.exists()]
    else:
        checkout, bare, why = resolve_checkout(cfg, scip_full.PRODUCER)
        missing = [why] if why else []
    scip_clang = resolve_binary(settings.code_scip_clang_path)
    if not scip_clang.exists():
        missing.append(str(scip_clang))
    return checkout.resolve(), bare.resolve(), scip_clang.resolve(), missing


async def _scip_full_locked(args: argparse.Namespace, org: str, ns: str, cfg: Any) -> int:
    """One entry's full compiler-tier run; the caller holds the entry lock."""
    from server.code.app.index import disk_reserve, scip_full, tier_health
    from server.code.app.index.compiler_tier import SANDBOX_REQUIRED_SKIP, unsandboxed_skip
    from server.code.app.index.entry_lock import EntryLockLost
    from server.code.store.index import CodeRepo
    from server.settings import settings

    repo = CodeRepo()
    git_head = await repo.get_state(org, ns, "git_head")
    if not git_head:
        print("git_head watermark not seeded — run backfill first", file=sys.stderr)
        return 2

    if getattr(args, "apply_delta", ""):
        return await _scip_apply_recorded(args, repo, org, ns, git_head)

    checkout, bare, scip_clang, missing = await asyncio.to_thread(_scip_full_paths, args, cfg)
    if missing:
        print(f"missing: {', '.join(missing)}", file=sys.stderr)
        return 2
    # The harness runs the repository's CMake: a repository job, under the
    # same sandbox and gate as the delta worker's.
    if skip := unsandboxed_skip(cfg, "scip-full", runs_repo_code=True):
        print(f"skip {ns}: {skip}", file=sys.stderr)
        _note(skipped="unsandboxed", reason=skip)
        return 1 if skip == SANDBOX_REQUIRED_SKIP else 0

    print(f"scip-clang full index at {git_head[:12]} (about an hour on a large tree)…")
    try:
        stats, out = await scip_full.full_index(
            repo,
            cfg,
            checkout,
            bare,
            scip_clang,
            git_head,
            timeout_s=settings.code_scip_full_timeout_seconds,
            jobs=args.jobs or settings.code_scip_clang_jobs,
            keep_delta=getattr(args, "keep_delta", ""),
        )
    except scip_full.FullIndexFailed as e:
        await tier_health.record(repo, org, ns, "clang_full", e)
        _write_tail(e.tail)
        print(f"harness failed (exit {e.returncode})", file=sys.stderr)
        _note(head=git_head[:12], harness_exit=e.returncode)
        return 1
    except disk_reserve.DiskReserveReached as e:
        await tier_health.record(repo, org, ns, "clang_full", e)
        print(f"stopped: {e}", file=sys.stderr)
        _note(head=git_head[:12], stopped=e.kind)
        return 1
    except EntryLockLost:
        raise  # the entry is another host's now: no further write
    except Exception as e:
        await tier_health.record(repo, org, ns, "clang_full", e)
        raise
    await tier_health.record(repo, org, ns, "clang_full")
    _write_tail(out)
    if getattr(args, "keep_delta", ""):
        print(f"delta kept at {args.keep_delta}")
    print(f"applied: {stats.model_dump()}")
    print(f"{scip_full.WATERMARK} -> {git_head[:12]}")
    _note(head=git_head[:12], harness_exit=0, **stats.model_dump())
    return 0


# `entry-lock` exits with this when another pass holds the entry (EX_TEMPFAIL).
ENTRY_HELD_EXIT = 75
# How long the command gets to exit after SIGTERM before SIGKILL.
_ENTRY_STOP_GRACE_S = 30.0


async def _entry_locked(args: argparse.Namespace) -> int:
    """`loom code entry-lock`: run the command under the entry's lock (this
    host's file and the deployment's lease), non-blocking. ENTRY_HELD_EXIT when
    another pass holds the entry, 3 when the lease is lost mid-run (the command's
    process group is killed then)."""
    from server.code.app.index.entry_lock import (
        HOLDER_ENV,
        EntryLockHeld,
        EntryLockLost,
        current_holder,
        entry_lock,
    )
    from server.core.ch import get_client

    command = args.command[1:] if args.command[:1] == ["--"] else list(args.command)
    if not command:
        print("entry-lock: no command after --", file=sys.stderr)
        return 2
    # The lease and a recorded tier are rows of the entry's org.
    await connect_code_plane(get_client(), args)
    org, ns = _identity(args)
    tier = args.tier
    tail = bytearray() if tier else None
    stopped = asyncio.Event()  # set by a SIGTERM to this process: the caller's time limit
    try:
        async with entry_lock(org, ns, wait=False):
            # Its uploads name the holder, so the server refuses them once the lease moved.
            rc = await _run_while_held(
                command, env={HOLDER_ENV: current_holder()}, tail=tail, stopped=stopped
            )
            if tail is not None:  # kept when a tier is recorded
                await _record_tier(org, ns, tier, rc, bytes(tail), stopped=stopped.is_set())
            return rc
    except EntryLockHeld:
        print(f"entry-lock {org}/{ns}: held by another pass")
        return ENTRY_HELD_EXIT
    except EntryLockLost:
        print(f"entry-lock {org}/{ns}: lease lost; the command was killed", file=sys.stderr)
        return 3
    except Exception as e:  # noqa: BLE001 — a lock that could not be asked is a failed step, not a skip
        print(f"entry-lock {org}/{ns}: {type(e).__name__}: {e}", file=sys.stderr)
        return 1


# How much of a command's output `entry-lock --tier` keeps for its health record.
_TAIL_BYTES = 4096


async def _record_tier(
    org: str, ns: str, tier: str, rc: int, tail: bytes, *, stopped: bool = False
) -> None:
    """`entry-lock --tier`: the command's exit as the tier's health record, its error
    the end of the command's output. The Go harness exits 0 when a module would not
    build: the module lines in the kept tail fail the record as the worker's do, and
    those whose dependency cannot be fetched from here are noted, as the worker notes
    them. A clean exit with neither clears the record, as a run that builds does."""
    from server.code.app.index import tier_health
    from server.code.app.index.compiler_tier import BASE_UNKNOWN_EXIT
    from server.code.domain.index.tier_health import (
        module_failures,
        split_module_failures,
        without_module_failures,
    )
    from server.code.store.index import CodeRepo

    if rc == BASE_UNKNOWN_EXIT:
        return  # the window's base is gone: the next run indexes in full, as in run_tier
    error = None
    if stopped and rc != 0:  # the caller's time limit (`timeout`) stopped it
        error = f"harness exit {rc}: stopped by signal (the caller's time limit)"
    else:
        text = tail.decode("utf-8", "replace").strip()
        if rc != 0:
            text = without_module_failures(text)
            error = f"harness exit {rc}: {text}" if text else f"harness exit {rc}"
        else:
            broken, unreachable = split_module_failures(module_failures(text))
            if broken:
                error = "; ".join(unreachable + broken)
            elif unreachable:
                await tier_health.note_unavailable(
                    CodeRepo(), org, ns, tier, "; ".join(unreachable)
                )
                return
    await tier_health.record(CodeRepo(), org, ns, tier, error)


def _write_out(chunk: bytes) -> None:
    sys.stdout.buffer.write(chunk)
    sys.stdout.buffer.flush()


async def _relay(proc: asyncio.subprocess.Process, tail: bytearray) -> int:
    """Copy the command's output to this process's stdout, keeping its end in `tail`,
    until the output closes and the command exits (a descendant that keeps the output
    open keeps this waiting, as `communicate` does); any other exit (a cancellation)
    kills its process group."""
    from server.code.app.index.gitrepo import kill_and_reap

    try:
        assert proc.stdout is not None
        while chunk := await proc.stdout.read(65536):
            # off the loop: a stalled reader must not stop the lease renewal beside it
            await asyncio.to_thread(_write_out, chunk)
            tail.extend(chunk)
            del tail[:-_TAIL_BYTES]
        return await proc.wait()
    except BaseException:
        await kill_and_reap(proc, group=True)
        raise


async def _run_while_held(
    command: list[str],
    *,
    env: dict[str, str] | None = None,
    tail: bytearray | None = None,
    stopped: asyncio.Event | None = None,
) -> int:
    """Run `command` in its own process group to its end. A cancellation (the lease
    was lost) kills the whole group at once; SIGTERM to this process (a caller's
    timeout) sets `stopped` and sends the group SIGTERM, then SIGKILL after
    _ENTRY_STOP_GRACE_S. With `tail` its output (stdout and stderr) is relayed and its
    end kept there."""
    import os

    from server.code.app.index.gitrepo import communicate_or_kill

    pipes: dict[str, Any] = (
        {"stdout": asyncio.subprocess.PIPE, "stderr": asyncio.subprocess.STDOUT}
        if tail is not None
        else {}
    )
    proc = await asyncio.create_subprocess_exec(
        *command, start_new_session=True, env={**os.environ, **(env or {})}, **pipes
    )
    run = asyncio.ensure_future(
        _relay(proc, tail)
        if tail is not None
        else communicate_or_kill(proc, timeout_s=math.inf, group=True)
    )
    term = stopped or asyncio.Event()
    with contextlib.suppress(NotImplementedError):
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, term.set)
    stopping = asyncio.ensure_future(term.wait())
    try:
        await asyncio.wait({run, stopping}, return_when=asyncio.FIRST_COMPLETED)
        if not run.done():
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(proc.pid, signal.SIGTERM)
            await asyncio.wait({run}, timeout=_ENTRY_STOP_GRACE_S)
    finally:
        stopping.cancel()
        run.cancel()  # still running: cancelling it SIGKILLs the group
        await asyncio.gather(run, return_exceptions=True)
    return int(proc.returncode or 0)


async def _entries(args: argparse.Namespace) -> int:
    from server.code.app.index.entry_lock import entry_lock_path
    from server.code.domain.index.repos import configured_repos

    for c in configured_repos():
        lock = entry_lock_path(c.org, c.namespace).resolve()
        print(c.org, c.namespace, c.scip_checkout_dir, lock)
    return 0


# `forget-tier` exits with this while the tier's worker may still run: rerun it later.
FORGET_TIER_WORKER_RUNS_EXIT = 4


async def _worker_still_runs(tier: str) -> str:
    """Why the worker that records `tier` may still run, '' when it is known not to.
    Under chDB the server is stopped while this runs, so only the configuration counts.
    On a server, a supervisor pass of that worker on any instance within two of its
    intervals plus deadlines refuses; a manual pass (backfill, scip-delta) is no sign of
    the worker and is not read."""
    from server.code.app.index.tier_health import RECORDED_BY
    from server.core.datetimes import utc_now
    from server.workers import registry, status_store

    worker = RECORDED_BY[tier]
    if registry.runs_nowhere_else():
        if worker in registry.enabled_worker_names():
            return f"{worker} is enabled, so the server's next start records {tier} again"
        return ""
    for row in await status_store.supervisor_passes(worker):
        finished = datetime.fromisoformat(row["finished"])
        window = 2 * (float(row["interval_s"] or 0) + float(row["deadline_s"] or 0))
        if utc_now() < finished + timedelta(seconds=window):
            rerun = (finished + timedelta(seconds=window)).isoformat(timespec="seconds")
            return (
                f"{worker} passed at {finished.isoformat(timespec='seconds')} on "
                f"{row['instance_label']}; rerun after {rerun}, once no instance runs {tier}"
            )
    return ""


async def _forget_tier(args: argparse.Namespace) -> int:
    """`loom code forget-tier`: drop the failing records of a tier nothing runs any more,
    each under its entry's lock, skipping what a pass would skip. 0 when every one was
    dropped, 1 when one was skipped or failed, 2 when --org or --namespace names no
    configured entry, FORGET_TIER_WORKER_RUNS_EXIT while the tier's worker may still run."""
    from server.code.domain.index.repos import configured_repos
    from server.code.domain.index.tier_health import STATE_PREFIX
    from server.code.store.index import CodeRepo
    from server.core import org_registry
    from server.core.ch import get_client

    tier = args.tier
    configured = {
        (c.org, c.namespace)
        for c in configured_repos()
        if args.org in (None, c.org) and args.namespace in (None, c.namespace)
    }
    # Before declaring the org: a mistyped --org is no entry, and a `recording` cell
    # records nothing for it.
    if not configured and (args.org or args.namespace):
        print("forget-tier: no configured entry matches --org and --namespace", file=sys.stderr)
        return 2
    if args.org:
        await connect_declared(get_client(), orgs=(args.org,))
    else:
        await connect_declared(get_client(), org_free=writes("the cell's configured repositories"))
    try:
        why = await _worker_still_runs(tier)
    except Exception as e:  # noqa: BLE001 — an unread worker state refuses the drop
        print(f"forget-tier: worker state not read ({type(e).__name__}: {e})", file=sys.stderr)
        return 1
    if why:
        print(f"forget-tier: {why}", file=sys.stderr)
        return FORGET_TIER_WORKER_RUNS_EXIT
    repo = CodeRepo()
    entries = sorted(
        (str(r["org"]), str(r["namespace"]))
        for r in await repo.tier_records(STATE_PREFIX)
        if r["tier"] == tier
        and r["failing"]  # an ok record is no problem, and a disabled tier's is not counted
        and (r["org"], r["namespace"]) in configured
    )
    # Every org is asked before any write, so an unread registry writes nothing.
    refused = {
        org for org in {o for o, _ in entries} if not (await org_registry.lookup(org)).admits
    }
    counts = {"dropped": 0, "failed": 0, "skipped": 0}
    for org, ns in entries:
        if org in refused:
            outcome, reason = "skipped", "org not taking work"
        else:
            outcome, reason = await _forget_entry(repo, org, ns, tier)
        counts[outcome] += 1
        if outcome == "dropped":
            print(org, ns)
        else:
            print(f"{org} {ns}: {outcome}: {reason}", file=sys.stderr)
    print(
        f"forget-tier {tier}: {counts['dropped']} dropped, {counts['failed']} failed, "
        f"{counts['skipped']} skipped"
    )
    return 1 if counts["failed"] or counts["skipped"] else 0


async def _forget_entry(
    repo: Any, org: str, ns: str, tier: str
) -> tuple[Literal["dropped", "skipped", "failed"], str]:
    """Drop the entry's `tier` record under its lock, so an erasure recorded meanwhile
    waits for the write and a compiler-tier run on the entry is not overlapped. Returns
    the outcome and, for a skip or a failure, why."""
    from server.code.app.index import erasing, tier_health
    from server.code.app.index.entry_lock import EntryLockHeld, entry_lock

    try:
        async with entry_lock(org, ns, wait=False):
            if await erasing.being_erased(org, ns):
                return "skipped", "being erased"
            if await tier_health.forget(repo, org, ns, (tier,)):
                return "failed", "the record was not dropped (logged above)"
    except EntryLockHeld:
        return "skipped", "entry lock held"
    except Exception as e:  # noqa: BLE001 — one entry's lock must not end the run
        return "failed", f"{type(e).__name__}: {e}"
    return "dropped", ""


async def _scip_delta(args: argparse.Namespace) -> int:
    """One code_scip_delta pass as a subcommand, with the CLI's logging, root
    span and `record_pass` telemetry; prints `RESULT: <result>`."""
    from server.code.workers.scip_delta import run_pass
    from server.core.ch import get_client
    from server.workers import pass_context

    await connect_declared(get_client(), org_free=writes("the cell's configured repositories"))
    started = time.monotonic()
    # Bound so the pass's set_namespace() lands on the row.
    ctx = pass_context.begin("code_scip_delta")
    try:
        result = await run_pass()
        await _record_manual_pass(
            "code_scip_delta",
            "",
            ctx.namespace,
            started=started,
            done=result.deltas_applied,
            rows_written=0,
            errors=len(result.errors),
            counters={
                "repos_checked": result.repos_checked,
                "deltas_applied": result.deltas_applied,
                "skipped": len(result.skipped),
                "errors": len(result.errors),
            },
        )
    finally:
        pass_context.clear()
    print(f"RESULT: {result}")
    _note(
        repos_checked=result.repos_checked,
        deltas_applied=result.deltas_applied,
        skipped=len(result.skipped),
        errors=len(result.errors),
    )
    for err in result.errors:
        print(f"  ! {err}", file=sys.stderr)
    return 1 if result.errors else 0


async def _scip_retry(args: argparse.Namespace) -> int:
    from server.code.store.index import CodeRepo, pg_scip_jobs
    from server.core import pg
    from server.core.ch import get_client

    org, ns = _identity(args)
    # The batch is read before the org is declared (on the client `code_run` connected):
    # a mistyped --org has none, and a `recording` cell records nothing for it.
    if pg.enabled():
        # The batch is the namespace's `code_scip` job: one statement makes it due again.
        if not _is_uuid(args.batch_id) or not await pg_scip_jobs.status(org, ns, args.batch_id):
            print(f"batch not found: {args.batch_id}", file=sys.stderr)
            return 2
        await connect_code_plane(get_client(), args)  # declares the org it now writes
        if not await pg_scip_jobs.retry(org, ns, args.batch_id):
            print(f"batch not found: {args.batch_id}", file=sys.stderr)
            return 2
        print(f"batch {args.batch_id} reset to pending")
        return 0
    repo = CodeRepo()
    batch = await repo.get_scip_batch(org, ns, args.batch_id)
    if batch is None:
        print(f"batch not found: {args.batch_id}", file=sys.stderr)
        return 2
    await connect_code_plane(get_client(), args)  # declares the org it now writes
    await repo.upsert_scip_batch(
        org,
        ns,
        args.batch_id,
        commit_sha=str(batch.get("commit_sha") or ""),
        base_sha=str(batch.get("base_sha") or ""),
        total_parts=int(batch.get("total_parts") or 0),
        status="pending",
        producer=str(batch.get("producer") or ""),
        created_at=batch.get("created_at"),
    )
    print(f"batch {args.batch_id} reset to pending")
    return 0


def _is_uuid(text: str) -> bool:
    try:
        uuid.UUID(text)
    except ValueError:
        return False
    return True
