"""The pass every compiler tier runs, and the plumbing the tiers share.

A compiler-tier worker (`server/code/workers/scip_{delta,ts_delta,py_delta,go_delta}.py`)
owns only its producer's `_run_repo`: which harness it runs, with what environment,
and the outcome counters it adds. The loop over configured entries, the ownership
test, failure isolation, the watermark reset after a vanished base commit, the
checkout / bare-clone resolution and the git and harness helpers live here.

House rule: the server never parses protobuf. Every indexer and the protobuf → JSON
conversion run in subprocesses; the tiers consume the JSON delta.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import subprocess
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol, TypedDict, Unpack

from server.code.app.index import erasing, shards, tier_health
from server.code.app.index.entry_lock import (
    EntryLockHeld,
    EntryLockLost,
    check_held,
    entry_lock,
    pass_lease,
)
from server.code.app.index.git_proxy import GitProxyRefused, NetworkGit
from server.code.app.index.gitrepo import is_local_remote, upload_pack_args
from server.code.app.index.output_mask import Unmasked
from server.code.app.index.pass_budget import cut_key, rotate_to
from server.code.app.index.producer_inference import worker_owns
from server.code.app.index.repo_modes import PRIVATE_DIR_MODE, set_repo_dir_mode
from server.code.app.index.sandbox import JobOptions, run_job, sandbox_available
from server.code.app.index.scip_delta import DELTA_VERSIONS
from server.code.app.index.untrusted_files import FileRefused
from server.code.domain.index import tier_health as tier_health_rules
from server.code.domain.index.repos import checkout_for, externally_indexed
from server.code.domain.index.tier_health import REFUSAL_HELD
from server.core import org_registry, pg
from server.core.errors import caller_text
from server.core.ttl_cache import TtlCache
from server.observability import metrics_gauges
from server.settings import settings
from server.workers import pass_context
from server.workers.status import log_pass_errors, record_pass

if TYPE_CHECKING:
    from server.code.app.index.delta_file import DeltaCaps, DeltaFile
    from server.code.domain.index.repos import RepoConfig
    from server.code.store.index import CodeRepo

logger = logging.getLogger("loom.code_index.compiler_tier")

# The line the converter (scripts/scip_harness/scip_to_delta.py) writes for each
# document it skipped; a harness run logs the first few of them and the count.
SKIPPED_WARNING = "scip_to_delta: warning: skipped document"
_SKIPPED_LOGGED = 5

# The exit code every tier harness gives when the window's base commit is
# not in the checkout (history rewritten, a squashed or force-pushed branch):
# the window cannot be diffed, and only a full index can bring the tier back.
BASE_UNKNOWN_EXIT = 3


# Each entry's last run per tier, kept in process: (tier, org, namespace) -> (seconds it
# took, when it ended). After a restart an entry's run is unknown, so it runs.
_last_runs: dict[tuple[str, str, str], tuple[float, float]] = {}
# loom.code.tier_sweep_seconds' active scope: the entries that ran in the last 7 days.
_ACTIVE_S = 7 * 86400.0  # not a setting: the gauge's documented meaning


class BaseUnknown(RuntimeError):
    """The window's base commit is gone: the next run must index in full."""


class TierDegraded(tier_health.ToolOutputError):
    """The entry's run finished and moved its watermark, but part of it failed (a Go
    module that would not build): the tier's record says failing, the pass is no error.
    Raised with the record's kind (`module`, or `file_refused` for a run a refusal holds)."""


class TierResult(Protocol):
    """What every tier's pass result carries (its own dataclass adds counters)."""

    repos_checked: int
    deltas_applied: int
    skipped: list[str]
    errors: list[str]


async def run_tier[R: TierResult](
    worker: str,
    producer: str,
    watermark: str,
    result: R,
    run_repo: Callable[[CodeRepo, RepoConfig, R], Awaitable[bool | None]],
    *,
    entry_locked: bool = False,
    runs_repo_code: bool = False,
    gc_checkout: bool = False,
    extras: Callable[[R], dict[str, Any]] | None = None,
    health_tier: str = "",
) -> R:
    """One pass of a compiler tier over every configured entry it owns, of those this
    process runs: on a workers pod in Postgres mode, its shard's (`shards.owned`).

    The pass starts at the entry the last one left as its cursor, and ends, marked behind,
    before an entry whose last run would not fit the time it has left, the cursor on that
    entry; a full sweep keeps the cursor where it began. So no entry waits more than one
    sweep of the others, however long they run. An entry that applied a delta or failed
    records how long it ran (`_note_run`).

    `run_repo(repo, cfg, result)` does one entry's work. A `BaseUnknown` clears the
    tier's `watermark` so the next run indexes in full; any other failure is isolated
    to its entry, recorded in `result.errors` and noted on the pass. With
    `entry_locked` the entry's lock is taken without waiting: a full re-index moving
    the checkout makes the entry a skip, not an error. Without it, in Postgres mode, the
    entry's `code_tier:` lease is taken the same way, so two processes never run one
    entry's tier at once; ClickHouse-only takes none. `runs_repo_code` marks a tier
    that executes the repository's own build (C++ CMake configure): a self-registered
    entry gets it only inside the sandbox. Without the sandbox a self-registered
    entry with a network remote gets no tier at all (`unsandboxed_skip`). With
    `gc_checkout` each entry's checkout is repacked when due (`gc_if_due`) after its
    work, under the entry lock where the tier takes it; only this tier's worker moves
    that tree. A failed gc (a checkout this user cannot search) is logged, not recorded:
    a later pass with nothing due could not clear it. Each entry's outcome is its
    `health_tier` record (default: `producer`; `tier_health.record`): a failure, or a
    success unless `run_repo` added a skip; when it returned False (it attempted nothing:
    the entry was not due) the entry gets an ok record only if it holds none
    (`tier_health.owned`), so the tier's records count the entries it owns. An entry
    the tier does not own, or one another Loom instance indexes (no tier of this
    deployment runs it), drops its record (`tier_health.forget`)."""
    from server.code.domain.index.repos import configured_repos
    from server.code.store.index import CodeRepo

    tier = health_tier or producer
    # What an entry this tier does not own drops: the weekly C++ full run goes with it.
    not_run = (tier, "clang_full") if tier == "clang" else (tier,)

    async def run_entry(repo: CodeRepo, cfg: RepoConfig) -> None:
        # The watermark reset is one of the entry's writes: under its lock too.
        skips = len(result.skipped)
        try:
            ran = await run_repo(repo, cfg, result) is not False  # False: leave the record
        except BaseUnknown as e:
            # Not a failure to report: the next run indexes in full.
            await restart_full(repo, cfg, watermark, e, result.errors)
        except TierDegraded as e:
            await tier_health.record(repo, cfg.org, cfg.namespace, tier, e)
        else:
            await _record_success(repo, cfg, tier, ran=ran, skipped=len(result.skipped) > skips)
        if gc_checkout:
            await _gc_checkout(cfg, producer)

    # Recorded so /v1/admin/workers.status shows last_run_at / outcome and a
    # stalled tier is diagnosable.
    with record_pass(worker) as rec:
        repo = CodeRepo()
        # A repo whose org is not active on this cell waits.
        entries = list(
            org_registry.taken(
                configured_repos(), await org_registry.work_refused(), lambda c: c.org
            )
        )
        # A workers pod in Postgres mode runs only the entries its shard owns.
        entries = await shards.owned(entries)
        _keep_runs(tier, entries)
        entries = rotate_to(entries, pass_context.resume_cursor(), key=cut_key)
        started_one = False
        for cfg in entries:
            if externally_indexed(cfg) or not await worker_owns(repo, cfg, producer):
                await tier_health.forget(repo, cfg.org, cfg.namespace, not_run)
                _last_runs.pop((tier, cfg.org, cfg.namespace), None)
                continue
            erased = await erasing.being_erased(cfg.org, cfg.namespace)
            if (
                skip := "being erased"
                if erased
                else unsandboxed_skip(cfg, worker, runs_repo_code=runs_repo_code)
            ):
                result.skipped.append(f"{cfg.namespace}: {skip}")
                continue
            if started_one and (late := _will_not_fit(tier, cfg)):
                # The pass ends before the entry, behind, and the next one starts there.
                result.skipped.append(f"{cfg.namespace}: {late}")
                pass_context.set_cursor(cut_key(cfg))
                # An entry that failed this pass did not stop it: the time did.
                pass_context.mark_behind(despite_failures=True)
                break
            started_one = True
            # Where a pass the deadline cuts resumes.
            pass_context.set_cursor(cut_key(cfg))
            result.repos_checked += 1
            pass_context.set_namespace(cfg.namespace)  # Where a cut pass stopped
            pass_context.check_stop()
            await _visit(worker, tier, repo, cfg, result, run_entry, entry_locked=entry_locked)
        else:
            if entries:  # a full sweep: the next pass starts where this one did
                pass_context.set_cursor(cut_key(entries[0]))
        log_pass_errors(logger, worker, result.errors)
        rec.outcome = tier_outcome(result, **(extras(result) if extras else {}))
    return result


def _will_not_fit(tier: str, cfg: RepoConfig) -> str:
    """Why the entry's last run is longer than the time the pass has left; '' when it
    fits. An entry with no known run fits."""
    last = _last_runs.get((tier, cfg.org, cfg.namespace))
    left = pass_context.time_left()
    if last is None or last[0] <= left:
        return ""
    return (
        f"its last run ({last[0]:.0f} s) would not fit the {left:.0f} s this pass has "
        "left; the next pass starts here"
    )


def _entry_held(
    tier: str, cfg: RepoConfig, *, entry_locked: bool
) -> contextlib.AbstractAsyncContextManager[object]:
    """What one entry's run holds: its lock with `entry_locked`, else in Postgres mode its
    `code_tier:` lease; ClickHouse-only nothing."""
    if entry_locked:
        return entry_lock(cfg.org, cfg.namespace, wait=False)
    if pg.enabled():
        return pass_lease(f"code_tier:{tier}", cfg.org, cfg.namespace)
    return contextlib.nullcontext()


async def _visit[R: TierResult](
    worker: str,
    tier: str,
    repo: CodeRepo,
    cfg: RepoConfig,
    result: R,
    run_entry: Callable[[CodeRepo, RepoConfig], Awaitable[None]],
    *,
    entry_locked: bool,
) -> None:
    """Run one entry under what it holds (`_entry_held`): a held entry is a skip, any
    other failure the entry's error. A run that applied a delta or failed is noted with
    how long it took (`_note_run`). The mirror sweep keeps the entry's mirror and checkout
    while it runs (`shards.running`)."""
    applied, failed, started = result.deltas_applied, len(result.errors), time.monotonic()
    try:
        with shards.running([cfg]):
            async with _entry_held(tier, cfg, entry_locked=entry_locked):
                await run_entry(repo, cfg)
    except EntryLockHeld as held:
        reason = (
            f"{cfg.namespace}: entry lock held (full pass running)"
            if entry_locked
            else f"{cfg.namespace}: entry lease held (another process runs it)"
        )
        logger.warning("%s: %s — skipped (%s)", worker, reason, held.path)
        result.skipped.append(reason)
    except Exception as e:
        logger.exception("%s: %s failed", worker, cfg.namespace)
        result.errors.append(f"{cfg.namespace}: {type(e).__name__}: {e}")
        pass_context.note_failure(e, cfg.namespace)
        if not isinstance(e, EntryLockLost):  # the entry is another host's now
            await tier_health.record(repo, cfg.org, cfg.namespace, tier, e)
    if result.deltas_applied > applied or len(result.errors) > failed:
        _note_run(tier, cfg, time.monotonic() - started)


def _note_run(tier: str, cfg: RepoConfig, seconds: float) -> None:
    _last_runs[(tier, cfg.org, cfg.namespace)] = (seconds, time.time())
    _publish_sweep(tier)


def _keep_runs(tier: str, entries: Sequence[RepoConfig]) -> None:
    """Forget the tier's runs of entries no longer configured."""
    kept = {(tier, c.org, c.namespace) for c in entries}
    for key in [k for k in _last_runs if k[0] == tier and k not in kept]:
        del _last_runs[key]
    _publish_sweep(tier)


def _publish_sweep(tier: str) -> None:
    """loom.code.tier_sweep_seconds for `tier`: the last runs of the entries this process
    runs, summed, all of them and the ones that ran in the last 7 days."""
    now = time.time()
    runs = [run for key, run in _last_runs.items() if key[0] == tier]
    metrics_gauges.set_code_tier_sweep(
        tier,
        all_s=sum(seconds for seconds, _ in runs),
        active_s=sum(seconds for seconds, at in runs if now - at <= _ACTIVE_S),
    )


async def _record_success(
    repo: CodeRepo, cfg: RepoConfig, tier: str, *, ran: bool, skipped: bool
) -> None:
    """The entry's record after a run that raised nothing: a skipped entry keeps it as it
    was, a run records its success, and one that found the entry not due gives it an ok
    record when it holds none (`tier_health.owned`)."""
    if skipped:
        return
    if ran:
        await tier_health.record(repo, cfg.org, cfg.namespace, tier)
    else:
        await tier_health.owned(repo, cfg.org, cfg.namespace, tier)


async def _gc_checkout(cfg: RepoConfig, producer: str) -> None:
    import asyncio

    from server.code.app.index.mirrors import gc_if_due

    checkout = Path(checkout_for(cfg, producer))
    git_dir = checkout / ".git"
    try:
        if await asyncio.to_thread(_checkout_metadata_error, checkout) is None:
            await gc_if_due(str(git_dir))
    except Exception as e:  # noqa: BLE001 — housekeeping never fails the tier: a pass not due records nothing to clear it
        logger.warning(
            "%s: checkout gc of %s failed: %s: %s", producer, git_dir, type(e).__name__, e
        )


UNSANDBOXED_SKIP = "self-registered repository, no build tier without the sandbox"
UNSANDBOXED_NETWORK_SKIP = (
    "self-registered repository with a network remote, no clone, fetch or tier "
    "without the sandbox (nothing would vet the hosts it connects to)"
)
UNSANDBOXED_TIER_SKIP = (
    "self-registered repository with a network remote, no compiler tier without the "
    "sandbox (LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED covers its clone and fetch only)"
)
SANDBOX_REQUIRED_SKIP = (
    "LOOM_CODE_SANDBOX_REQUIRED is set and the sandbox cannot run here: no clone, fetch or tier"
)
# (worker, org, namespace) whose skip was logged.
_unsandboxed_logged: TtlCache[tuple[str, str, str], bool] = TtlCache(
    math.inf, name="code.unsandboxed_logged", maxsize=10_000
)


def unsandboxed_skip(
    cfg: RepoConfig, worker: str, *, runs_repo_code: bool = False, git_only: bool = False
) -> str:
    """Why `worker` must not run this entry's repository jobs, '' when it may.
    Only a host without the sandbox refuses, and only an entry added through
    `code.repo.add` or `code.repo.add_branch` (`source == "registry"`): a job
    running its own build, or any job of an entry whose remote is reached over
    the network, since the plain-process fallback has no egress proxy. An
    operator's entry, and a self-registered local mirror's non-build jobs, run
    either way, unless LOOM_CODE_SANDBOX_REQUIRED says every entry waits for the
    sandbox. `git_only` marks a caller that only clones or fetches the entry:
    with LOOM_CODE_SELF_SERVICE_GIT_UNSANDBOXED those jobs reach a network remote
    as plain processes. Every other caller keeps the skip, so no compiler tier of
    that entry (dependency installs, module downloads, submodules) runs.
    Logged once per entry and worker."""
    required = settings.code_sandbox_required
    if (cfg.source != "registry" and not required) or sandbox_available():
        return ""
    if required:
        reason = SANDBOX_REQUIRED_SKIP
    elif runs_repo_code:
        reason = UNSANDBOXED_SKIP
    elif is_local_remote(cfg.git_remote):
        return ""
    elif not settings.code_self_service_git_unsandboxed:
        reason = UNSANDBOXED_NETWORK_SKIP
    elif git_only:
        return ""
    else:
        reason = UNSANDBOXED_TIER_SKIP
    key = (worker, cfg.org, cfg.namespace)
    if key not in _unsandboxed_logged:
        _unsandboxed_logged.put(key, True)
        logger.warning("%s: %s/%s skipped: %s", worker, cfg.org, cfg.namespace, reason)
    return reason


def tier_outcome(result: TierResult, **extra: Any) -> dict[str, Any]:
    """A compiler-tier pass's outcome: the counts every tier states, the
    tier's own `extra` counters, and one `reason` — applied, the first skip,
    error (every repository failed or restarted), or current."""
    return {
        "repos_checked": result.repos_checked,
        "deltas_applied": result.deltas_applied,
        **extra,
        "skipped": result.skipped[:5],
        "errors": len(result.errors),
        "reason": (
            "applied"
            if result.deltas_applied
            else result.skipped[0]
            if result.skipped
            else "error"
            if result.errors
            else "current"
        ),
    }


def _checkout_git_path(checkout: Path, flag: str) -> Path | None:
    """Resolve Git's path without inherited repository or worktree overrides."""
    from server.code.app.index.gitrepo import auth_env

    probe = subprocess.run(
        ["git", "-C", str(checkout), "rev-parse", flag],
        capture_output=True,
        text=True,
        env=auth_env(),
        timeout=settings.code_git_timeout_s,
    )
    return Path(probe.stdout.removesuffix("\n")).resolve() if probe.returncode == 0 else None


def _checkout_metadata_error(checkout: Path) -> str | None:
    """Validate local Git metadata without creating or changing any directory."""
    metadata = checkout / ".git"
    if metadata.is_symlink() or not metadata.is_dir() or (metadata / "commondir").exists():
        return "compiler checkout needs a standalone .git directory; use a separate empty path"
    if _checkout_git_path(checkout, "--absolute-git-dir") != metadata.resolve():
        return "Git metadata does not match the checkout's local .git directory"
    if _checkout_git_path(checkout, "--show-toplevel") != checkout.resolve():
        return "not the root of its Git working tree"
    return None


# The `.keep` beside a pack a checkout shares with its mirror by hard link: no gc in the
# checkout rewrites a kept pack, and the text tells it from an operator's own `.keep`.
SHARED_PACK_KEEP = "loom: a hard link of the entry's mirror pack\n"
_LINKED = (".pack", ".rev", ".idx")  # in this order: git uses a pack once its .idx is there
_unshared_logged: set[str] = set()


def _shared_stems(pack_dir: Path) -> set[str]:
    stems = set()
    for keep in pack_dir.glob("pack-*.keep"):
        try:
            if keep.read_text() == SHARED_PACK_KEEP:
                stems.add(keep.stem)
        except OSError:
            continue
    return stems


def shared_packs(checkout: Path) -> list[Path]:
    """The checkout's pack files that another directory holds too, by hard link: the
    mirror's packs. Chosen by link count, which a job cannot forge as it can a `.keep`;
    a git job in the checkout mounts them read-only, so it cannot change the mirror's
    packs. An older version's git jobs mount none of them."""
    pack_dir = checkout / ".git" / "objects" / "pack"
    return sorted(p for p in pack_dir.glob("pack-*") if p.suffix in _LINKED and _linked(p))


def _linked(path: Path) -> bool:
    try:
        return path.stat().st_nlink > 1
    except FileNotFoundError:
        return False  # gone since the listing: nothing to mount


def _drop_partial_links(pack_dir: Path) -> None:
    """Remove what a killed pass left: a link temporary, and a shared pack (our `.keep`,
    written before any file is renamed into place) with no `.idx`. Git never uses such
    a pack and no gc removes it, so it would hold a dead mirror pack's blocks for good.
    A pack without our `.keep` is not ours: git may be writing it (`.idx` comes last)."""
    for tmp in pack_dir.glob(".loom-link-*"):
        tmp.unlink()
    for stem in _shared_stems(pack_dir):
        if not (pack_dir / f"{stem}.idx").exists():
            for ext in (".pack", ".rev", ".keep"):
                (pack_dir / f"{stem}{ext}").unlink(missing_ok=True)


def _link_pack(mirror_dir: Path, pack_dir: Path, stem: str) -> bool:
    """Hard-link one mirror pack into the checkout, kept by our `.keep`, replacing a copy
    of the same name (pack names are content hashes); False when it is linked already.
    Every file is linked to a temporary name before any is renamed into place, so a
    failed link leaves nothing behind."""
    files = [
        (src, pack_dir / src.name)
        for src in (mirror_dir / f"{stem}{ext}" for ext in _LINKED)
        if src.suffix != ".rev" or src.exists()
    ]
    keep = pack_dir / f"{stem}.keep"
    if all(dst.exists() and os.path.samefile(src, dst) for src, dst in files):
        if not keep.exists():  # a marker that went missing comes back
            keep.write_text(SHARED_PACK_KEEP)
        return False
    tmps = [pack_dir / f".loom-link-{dst.name}" for _src, dst in files]
    try:
        for (src, _dst), tmp in zip(files, tmps, strict=True):
            os.link(src, tmp)
        if not keep.exists():  # an operator's own `.keep` stays theirs
            keep.write_text(SHARED_PACK_KEEP)
    except OSError:
        for tmp in tmps:
            tmp.unlink(missing_ok=True)
        raise
    for (_src, dst), tmp in zip(files, tmps, strict=True):
        os.replace(tmp, dst)
    return True


def _share_mirror_packs(checkout: Path, bare: Path) -> None:
    """Make the checkout's packs the mirror's files: hard-link each mirror pack it lacks,
    then drop the `.keep` of a shared pack the mirror's gc or a new clone removed. When
    the checkout may now hold objects twice (its own packs, a copy an older version
    fetched, or a pack the mirror dropped), its gc mark goes, so `_gc_checkout`'s
    `gc_if_due` runs after this pass and keeps only what the shared packs lack. The
    checkout stays a standalone repository, so an older version's jobs, which mount
    only the checkout, still read it. Where no pack can be linked (another filesystem,
    a link the kernel refuses under `fs.protected_hardlinks`, a mirror with no pack),
    nothing is marked and the checkout keeps its own copy, gc'd as on every interval.
    Housekeeping: a failure is logged, never returned."""
    from server.code.app.index.mirrors import _GC_MARK

    pack_dir = checkout / ".git" / "objects" / "pack"
    mirror_dir = bare / "objects" / "pack"
    try:
        _drop_partial_links(pack_dir)
        shared = _shared_stems(pack_dir)
        mirror = sorted(p.stem for p in mirror_dir.glob("pack-*.idx"))
        own = {p.stem for p in pack_dir.glob("pack-*.pack")} - shared - set(mirror)
        linked, missed = [], False
        for stem in mirror:
            try:
                if _link_pack(mirror_dir, pack_dir, stem):
                    linked.append(stem)
            except FileNotFoundError:
                missed = True  # the mirror's gc removed it a moment ago; the next pass sees why
        # With a mirror pack unlinked, a stale pack may hold what only that one holds now.
        stale = set() if missed else shared.difference(mirror)
        for stem in stale:
            (pack_dir / f"{stem}.keep").unlink(missing_ok=True)
        if stale or (linked and own):
            (checkout / ".git" / _GC_MARK).unlink(missing_ok=True)
    except OSError as e:
        if str(checkout) not in _unshared_logged:
            _unshared_logged.add(str(checkout))
            logger.warning("compiler tier: %s keeps its own objects: %s", checkout, e)


def _prepare_checkout(checkout: Path, bare: Path) -> str | None:
    """Initialize only empty directories; an existing tree must own its Git root. With
    `code_compiler_share_mirror_packs`, a valid checkout shares the mirror `bare`'s
    packs (`_share_mirror_packs`)."""
    from server.code.app.index.gitrepo import auth_env

    if not checkout.exists():
        try:
            os.makedirs(checkout, mode=PRIVATE_DIR_MODE, exist_ok=True)
            set_repo_dir_mode(str(checkout))
        except OSError as e:
            logger.warning("compiler tier: could not create %s: %s", checkout, e)
            return "mkdir failed"
    try:
        if not checkout.is_dir():
            return "not a directory"
        if not any(checkout.iterdir()):
            set_repo_dir_mode(str(checkout))
            init = subprocess.run(
                ["git", "init", "-q", str(checkout)],
                capture_output=True,
                text=True,
                env=auth_env(),
                timeout=settings.code_git_timeout_s,
            )
            if init.returncode:
                return f"git init: {init.stderr.strip()}"
        if error := _checkout_metadata_error(checkout):
            return error
    except OSError as e:
        logger.warning("compiler tier: checkout %s unavailable: %s", checkout, e)
        return f"checkout unavailable: {caller_text(e)}"
    except subprocess.TimeoutExpired:
        return "checkout Git command timed out"
    if settings.code_compiler_share_mirror_packs:
        _share_mirror_packs(checkout, bare)
    return None


def resolve_checkout(cfg: RepoConfig, producer: str) -> tuple[Path, Path, str | None]:
    """Resolve the producer's checkout and mirror, or explain why they are unusable.

    Callers run this in a thread. The checkout is absolute because a harness changes
    into it before consuming the converter's paths; every branch shares the mirror.
    """
    checkout = Path(checkout_for(cfg, producer)).absolute()
    bare = Path(cfg.git_dir)
    if not bare.exists():
        return checkout, bare, f"bare clone missing at {bare}"
    if reason := _prepare_checkout(checkout, bare.resolve()):
        return checkout, bare, f"checkout missing at {checkout} ({reason})"
    return checkout, bare.resolve(), None


# How much of a failed harness's output its error keeps.
HARNESS_TAIL_CHARS = 2000


def harness_failure(
    returncode: int | None, output: str, printed: Unmasked, *, without_module_lines: bool = False
) -> RuntimeError:
    """The error for a harness exit: `BaseUnknown` for `BASE_UNKNOWN_EXIT`. Its message
    ends with the end of `output` (masked); its kind is read from the output as printed
    (`printed`). With `without_module_lines` the Go harness's module lines are left out
    of both: for a run that failed outright, a module it skipped earlier is not the cause."""
    if without_module_lines:
        output = tier_health_rules.without_module_failures(output)
    tail = output[-HARNESS_TAIL_CHARS:]
    if returncode == BASE_UNKNOWN_EXIT:
        return BaseUnknown(f"harness exit {returncode}: base commit unknown: {tail[-500:]}")
    head = f"harness exit {returncode}: "
    kind = printed.kind(head, chars=HARNESS_TAIL_CHARS, without_module_lines=without_module_lines)
    return tier_health.ToolOutputError(f"{head}{tail}", kind=kind)


async def restart_full(
    repo: CodeRepo, cfg: RepoConfig, watermark_key: str, err: BaseUnknown, errors: list[str]
) -> None:
    """Clear a tier's watermark after `BaseUnknown`, so its next run is a
    full index (which also retires rows the new index no longer emits),
    instead of retrying a window that can never be diffed."""
    check_held()
    # `code.index_status` returns the detail: the harness output (host paths) is logged.
    await repo.set_state(cfg.org, cfg.namespace, watermark_key, "", detail="base unknown")
    errors.append(f"{cfg.namespace}: {err}; {watermark_key} cleared, the next run indexes in full")
    logger.warning(
        "%s: %s base unknown, %s cleared for a full run",
        watermark_key,
        cfg.namespace,
        watermark_key,
    )


def _refusal_hold(base: str, target: str, caps: DeltaCaps, shape: Mapping[str, object]) -> str:
    """What a refused delta holds: the inputs of the run that wrote it, as they read in
    `code_index_state`. That is its window (the watermark `base` to `target`), the caps
    its open read, the entry fields and settings the tier's harness read (`shape`), and
    Loom's version."""
    from server import __version__

    return json.dumps(
        {"base": base, "target": target, "caps": list(caps), "inputs": shape, "loom": __version__},
        sort_keys=True,
    )


def _holds(raw: str | None) -> dict[str, str]:
    """The refusals a tier holds (`open_tier_delta`), each with its target: a JSON list
    of `_refusal_hold` values, or the one value an earlier build wrote."""
    try:
        held = json.loads(raw) if raw else []
    except ValueError:
        return {}
    out: dict[str, str] = {}
    for hold in held if isinstance(held, list) else [raw]:
        if not isinstance(hold, str):
            continue
        try:
            fields = json.loads(hold)
        except (TypeError, ValueError):
            continue
        if isinstance(fields, dict):
            out[hold] = str(fields.get("target", ""))
    return out


async def refusal_held(
    repo: CodeRepo,
    cfg: RepoConfig,
    watermark: str,
    base: str,
    target: str,
    result: TierResult,
    shape: Mapping[str, object],
) -> bool:
    """Whether the tier's delta from `base` to `target` was refused (`open_tier_delta`)
    under the caps and `shape` in effect now: the same run would write the same delta,
    so the harness is not run and the entry is a skip, which leaves its failing record
    and its fix. Any other input releases the hold: a new target, a watermark another
    writer moved, a raised cap (a live setting), a changed entry field or Loom release.
    The pass reads `shape` once and runs its harness under that same snapshot."""
    from server.code.app.index.delta_file import delta_caps

    held = await repo.get_state(cfg.org, cfg.namespace, f"{watermark}_refused")
    if _refusal_hold(base, target, delta_caps(), shape) not in _holds(held):
        return False
    result.skipped.append(f"{cfg.namespace}: delta refused at {target[:12]}; {REFUSAL_HELD}")
    return True


async def open_tier_delta(
    repo: CodeRepo,
    cfg: RepoConfig,
    watermark: str,
    base: str,
    target: str,
    path: Path,
    shape: Mapping[str, object],
    *,
    versions: tuple[int, ...] = DELTA_VERSIONS,
) -> DeltaFile:
    """`open_delta` for the tier's run from `base` to `target` under `shape`, applying
    the delta `versions` the tier reads. A refusal the same run would meet again (over a
    cap, a link, not a regular file) holds the tier (`refusal_held`) under the caps that
    open read, not the ones in effect once it failed; a delta that changed while it was
    read holds nothing."""
    import asyncio

    from server.code.app.index.delta_file import delta_caps, open_delta

    caps = delta_caps()
    try:
        return await asyncio.to_thread(open_delta, path, caps, versions=versions)
    except FileRefused as e:
        if not e.changed:
            check_held()
            key = f"{watermark}_refused"
            # A pass that runs from several bases (the Go tier's retries) holds each
            # refused run: one hold alone would release the other's on alternate passes.
            held = await repo.get_state(cfg.org, cfg.namespace, key)
            holds = {h for h, at in _holds(held).items() if at == target}
            holds.add(_refusal_hold(base, target, caps, shape))
            await repo.set_state(cfg.org, cfg.namespace, key, json.dumps(sorted(holds)))
        raise


async def compiler_target(repo: CodeRepo, cfg: RepoConfig) -> str:
    """The commit a compiler tier indexes next, or "" before the entry's first
    index. It is the branch head in the entry's mirror, which `code_ingest`
    fetches every pass: a compiler tier follows the branch, not the parser
    tier's `git_head` watermark, so a parser backlog does not hold it back.
    Before the first index (no `git_head`) it waits. When the mirror cannot
    answer it falls back to `git_head`."""
    from server.code.app.index import gitrepo

    watermark = str(await repo.get_state(cfg.org, cfg.namespace, "git_head") or "")
    if not watermark or not cfg.git_branch:
        return watermark
    try:
        head = await gitrepo.head_sha(cfg.git_dir, cfg.git_branch)
    except (gitrepo.GitError, OSError) as e:
        logger.warning(
            "compiler_target: %s mirror head unreadable (%s); using git_head", cfg.namespace, e
        )
        return watermark
    return head or watermark


def gone_documents(live: set[str], delta: DeltaFile, producer: str) -> list[str]:
    """The live compiler-tier paths of `producer`'s languages the full-run delta does
    not mention, joined with the paths it already marks deleted — sorted, so the apply
    is deterministic. Another tier's documents in the same namespace are never gone:
    a full TypeScript run must not retire the Python tier's rows. Neither is a document
    the converter skipped (`skipped_files`): the file is there, and its rows stay."""
    from server.code.domain.index.compiler_tiers import owns_path

    present = set(delta.paths)
    mine = {p for p in live if owns_path(producer, p)}
    return sorted(((mine - present) | set(delta.deleted_files)) - set(delta.skipped_files))


def resolve_binary(configured: str) -> Path:
    """Where an indexer binary is. A bare command name (the default,
    "scip-typescript") is looked up on PATH — `.absolute()` alone would turn
    it into `<cwd>/scip-typescript` and fail with exit 127 although the binary
    is on PATH. A path with a directory part is kept as
    written, `.absolute()` and never `.resolve()`: an npm-installed
    binary is a symlink under node_modules/.bin, and the pnpm shim
    the harness needs sits beside the LINK, not beside its target."""
    import shutil

    if os.sep not in configured:
        found = shutil.which(configured)
        if found:
            return Path(found).absolute()
    return Path(configured).absolute()


# The ref a checkout's fetched target lands on. A fetch negotiates from the
# checkout's refs, and the detached HEAD a pass checks out is not one: with only
# a weeks-old branch tip to offer, every fetch re-sent each object since it, a
# ~2 GB pack every pass on a ClickHouse checkout.
SCIP_HEAD_REF = "refs/loom/scip-head"


def checkout_fetch_args(bare: Path | str, target: str) -> list[str]:
    """`git` arguments that fetch `target` from the local bare clone into a
    checkout: no submodule recursion, and the commit recorded on
    `SCIP_HEAD_REF` so the next fetch sends only what is new. A mirror of a remote
    that serves truncated history is shallow, and without `--update-shallow` git
    drops the ref and still exits 0."""
    return [
        "fetch",
        "--recurse-submodules=no",
        "--update-shallow",
        *upload_pack_args(str(bare)),
        str(bare),
        f"+{target}:{SCIP_HEAD_REF}",
    ]


def fetch_timeout_s() -> float:
    """`code_git_fetch_timeout_s` as the supervisor read it when it admitted this pass
    (the value the pass deadline is priced at), the live setting outside a supervised
    pass. A checkout reads it once and gives it to every git step, so a runtime update
    during the checkout cannot outlast the deadline."""
    ctx = pass_context.current()
    if ctx is not None and ctx.git_fetch_timeout_s is not None:
        return ctx.git_fetch_timeout_s
    return float(settings.code_git_fetch_timeout_s)


class GitBudget(TypedDict, total=False):
    """`git`'s time budget, forwarded by a helper that runs several git jobs."""

    timeout_s: float
    retries: int


class GitStep(NamedTuple):
    """One `git` call of a checkout move: its words after `git`, the bare clone a
    fetch reads, and whether the step reaches the network."""

    args: tuple[str, ...]
    local_remote: Path | None = None
    network: bool = False


# The submodule half of a checkout move. `update` fetches from the URL a submodule
# was first initialized with, so the URLs are synced from the checked-out
# .gitmodules: the top level's first, then, once it is at its pins, the nested ones'
# from their parents' new trees. A submodule three levels down that moved syncs a
# pass later.
SUBMODULE_STEPS: tuple[GitStep, ...] = (
    GitStep(("submodule", "sync", "--quiet")),
    GitStep(("submodule", "update", "--init", "--quiet"), network=True),
    GitStep(("submodule", "sync", "--recursive", "--quiet")),
    GitStep(("submodule", "update", "--init", "--recursive", "--quiet"), network=True),
)

# How many times `git` runs a timed-out step again, so one step is up to
# `1 + CHECKOUT_MOVE_RETRIES` attempts.
CHECKOUT_MOVE_RETRIES = 1  # not a setting: the retry count the pass deadline is priced at


def checkout_lead_steps(bare: Path, target: str) -> tuple[GitStep, ...]:
    """The move's steps ahead of the submodules: the fetch of `target` from the bare
    clone and the forced checkout of it. The fetch never recurses: one submodule pin
    rewritten away upstream fatals the whole fetch."""
    return (
        GitStep(tuple(checkout_fetch_args(bare, target)), local_remote=bare),
        GitStep(("checkout", "--force", target)),
    )


def checkout_move_attempts() -> int:
    """The most `git` runs one checkout move can make: the lead steps, then the
    submodule steps (`update_submodules`), each run once more after a timeout. A tier
    whose pass moves a checkout adds this many `code_git_fetch_timeout_s` budgets to
    its deadline (`WorkerSpec.git_fetch_budgets`), read from here so the count cannot
    fall behind the sequence. The empty arguments only size the list: the builders
    take their paths and read no repository."""
    return (len(checkout_lead_steps(Path(), "")) + len(SUBMODULE_STEPS)) * (
        1 + CHECKOUT_MOVE_RETRIES
    )


async def run_checkout_steps(
    checkout: Path, steps: Sequence[GitStep], cfg: RepoConfig, **budget: Unpack[GitBudget]
) -> None:
    """Run `steps` in order as `git` jobs of `checkout`: the fetch reads its bare
    clone and no network, the submodule updates reach the network with the entry's
    token and proxy identity."""
    for step in steps:
        kwargs: dict[str, Any] = {"local_remote": step.local_remote, **budget}
        if step.network:
            kwargs.update(
                network=True,
                token=cfg.github_token,
                remote=cfg.git_remote,
                proxy_identity=cfg.git_proxy_identity,
            )
        await git(checkout, *step.args, **kwargs)


async def update_submodules(checkout: Path, cfg: RepoConfig, **budget: Unpack[GitBudget]) -> None:
    """Check the submodules out at their pins, through `SUBMODULE_STEPS` (the steps a
    checkout move's submodule half is budgeted for)."""
    await run_checkout_steps(checkout, SUBMODULE_STEPS, cfg, **budget)


async def git(
    cwd: Path,
    *args: str,
    timeout_s: float = 600.0,
    retries: int = 0,
    local_remote: Path | None = None,
    network: bool = False,
    token: str = "",
    remote: str = "",
    proxy_identity: str = "",
) -> None:
    """Run one git command in a checkout, as a repository job: the checkout writable,
    `local_remote` (the bare clone a fetch reads) and the packs the checkout shares with
    it read-only, the network only with `network`. `token` authenticates to the owner of
    `remote` (the repository's own https remote), so a private submodule of that owner
    can be fetched; with an operator's git proxy the network job goes through it as
    `proxy_identity` (the entry's git_proxy_identity). On timeout, name the command (a
    bare TimeoutError says nothing) and retry `retries` times — a stall is usually
    transient contention on the shared bare clone."""
    import asyncio

    from server.code.app.index.gitrepo import auth_env

    # The file transport follows the bare clone alone, never the entry's remote.
    if token and remote.startswith(("https://", "http://")):
        env = auth_env(token, remote)
    else:
        env = auth_env(remote=str(local_remote or ""))
    job: JobOptions = {
        "env": env,
        "timeout_s": timeout_s,
        "writable": [cwd],
        "readonly": [
            *([local_remote] if local_remote else []),
            *await asyncio.to_thread(shared_packs, cwd),
        ],
        "network": network,
        "merge_stderr": True,
    }
    if network:
        # It follows the URLs .gitmodules names, not the entry's remote: no remote to name.
        job["network_git"] = NetworkGit(identity=proxy_identity)

    attempt = 0
    while True:
        try:
            done = await run_job(
                # never a repack inside a fetch: the tier's own gc does it (`gc_checkout`)
                ["git", "-C", str(cwd), "-c", "gc.auto=0", "-c", "maintenance.auto=false", *args],
                **job,
            )
        except GitProxyRefused as e:
            raise tier_health.ToolOutputError(e.reason) from None
        except TimeoutError:
            attempt += 1
            if attempt > retries:
                raise TimeoutError(
                    f"git {' '.join(args[:2])} in {cwd} exceeded {timeout_s:.0f}s"
                ) from None
            logger.warning(
                "git %s in %s exceeded %.0fs — retry %d/%d",
                args[0],
                cwd,
                timeout_s,
                attempt,
                retries,
            )
            continue
        if done.returncode != 0:
            tail = done.stdout.decode("utf-8", "replace")[-500:]
            raise tier_health.ToolOutputError(f"git {args[0]} failed: {tail}")
        return


def _passthrough_names() -> set[str]:
    return {n.strip() for n in settings.code_tier_env_passthrough.split(",")} - {""}


def passthrough_env(cfg: RepoConfig) -> dict[str, str]:
    """The worker's own values of the variables `code_tier_env_passthrough` names, for
    an operator's entry; unset ones left out. Any other entry gets none: a self-registered
    repository is chosen by an org member, and its files would read them. A tier spreads
    it first, so a variable the tier sets keeps the tier's value. A job that carries
    them passes `forwarded_values` to `run_job`, which masks them in its output."""
    if cfg.source != "config":
        return {}
    return {n: os.environ[n] for n in sorted(_passthrough_names()) if n in os.environ}


def forwarded_values(env: Mapping[str, str]) -> tuple[str, ...]:
    """The values in a job's `env` of the variables `code_tier_env_passthrough` names
    that are the worker's own (`passthrough_env` forwarded them; a value the tier set
    itself is not one) and not empty: what a job that carries `env` passes `run_job`
    as `forwarded`, to be masked in its output. A value of any length is one: the
    setting may name a short password. A named flag (`true`) costs the masking of its
    characters, and one of one or two bytes (`1`) the job's whole output, which
    `run_job` withholds."""
    return tuple(
        sorted(
            {
                env[name]
                for name in _passthrough_names()
                if env.get(name) and env[name] == os.environ.get(name)
            }
        )
    )


async def run_harness(
    harness: Path,
    checkout: Path,
    args: Sequence[str],
    env: dict[str, str],
    *,
    out_dir: Path,
    timeout_s: float,
    writable: Sequence[Path] = (),
    readonly: Sequence[Path] = (),
    network: bool = False,
) -> tuple[int, str, Unmasked]:
    """A tier harness as a repository job: (exit code, output, output as printed). The
    output is masked (`run_job`); the output as printed is for `harness_failure` and the
    Go tier's module lines alone. It runs the
    repository's own build files, so only the checkout, `out_dir` and `writable`
    are writable; the checkout's .git stays read-only (a hook or config planted
    there would run outside the sandbox later), as do the harness scripts.
    RuntimeError naming the timeout past `timeout_s`. The converter skips a document
    that fails, or stops on it with `code_scip_stop_on_failed_document`; the first
    skipped documents' warning lines are logged here, and how many there were."""
    from server.core.paths import SCIP_HARNESS_DIR

    stop = "1" if settings.code_scip_stop_on_failed_document else "0"
    try:
        done = await run_job(
            ["bash", str(harness), str(checkout), *args],
            env={**env, "SCIP_STOP_ON_FAILED_DOCUMENT": stop},
            timeout_s=timeout_s,
            writable=[checkout, out_dir, *writable],
            readonly=[checkout / ".git", SCIP_HARNESS_DIR, *readonly],
            network=network,
            merge_stderr=True,
            forwarded=forwarded_values(env),
        )
    except TimeoutError:
        raise tier_health.ToolOutputError(f"harness timed out after {timeout_s}s") from None
    out = done.stdout.decode("utf-8", "replace")
    skipped = list(dict.fromkeys(ln for ln in out.splitlines() if ln.startswith(SKIPPED_WARNING)))
    for line in skipped[:_SKIPPED_LOGGED]:
        logger.warning("%s: %s", harness.name, line)
    if len(skipped) > _SKIPPED_LOGGED:
        logger.warning("%s: %d documents skipped in all", harness.name, len(skipped))
    return done.returncode, out, done.printed()
