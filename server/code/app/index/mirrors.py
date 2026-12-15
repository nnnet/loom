"""This host's git mirrors.

Every serving process keeps the mirrors its history reads use; the mirrors are a
cache of the remotes, rebuilt on any host from what ClickHouse names. `start_warmup`
(boot) clones the configured, indexed entries' mirrors this host lacks, a few at a
time after a random wait, then runs the host loop. The ingest pass does the
discovery (`ls-remote` of the branches and PR heads) and leaves what it fetched in
ClickHouse: each entry's branch tip (`clone_head`), the open PRs' heads
(`code_gh_items.head_sha`) and the ledger's merges. Each round of the host loop
fetches, by name, only the refs this mirror holds at another sha, so a current host
makes no network call. It also clones entries added since, runs `git gc` when due and
sweeps the mirrors, checkouts and lock files no active entry names. One process per
host does each mirror's round; every fetch into a mirror holds its fetch lock.

`history_dir` is the one gate a history read goes through: the mirror when it is
here, else the `no_git_mirror: …` answer the read degrades to.
"""

from __future__ import annotations

import asyncio
import contextlib
import glob
import logging
import os
import random
import shutil
import time
from collections import Counter
from collections.abc import AsyncIterator
from typing import Any

from server.code.app.index import gitrepo, pass_fetch, repo_registry, sandbox, shards
from server.code.app.index.bootstrap import (
    clone_and_pin,
    history_enabled,
    holds,
    job_state,
    mirror_job,
    mirror_ready,
    network_refusal,
    restrict_if_restricted,
)
from server.code.app.index.mirror_locks import fetch_lock_path, partial_mirror, try_lock
from server.code.domain.index import repos
from server.code.domain.index.compiler_tiers import TIER_PRODUCERS
from server.code.store import index as code_store
from server.core import readiness
from server.core.background import detached_task
from server.core.ch import set_query_tag
from server.core.ttl_cache import TtlCache
from server.observability import degradations, metrics_gauges
from server.observability.budgets import request_time_left_s
from server.settings import settings

logger = logging.getLogger("loom.code_index.mirrors")

NO_GIT_HISTORY = "no_git_history: this host keeps no git mirrors (LOOM_GIT_HISTORY=none)"
# A namespace no repository entry indexes reads no mirror, the deployment's scalar
# entry's included. The PR overlay answers the same case `pr_overlay.NO_REPO`.
NO_ENTRY_MIRROR = "no_git_mirror: the namespace has no repository entry"
# The random wait before each warm-up clone, so replicas booting together spread out.
_JITTER_S = 30.0
# A mirror, checkout or lock file younger than this is never swept (an entry added a
# moment ago).
_SWEEP_MIN_AGE_S = 600.0
_GC_MARK = "loom-gc-at"
_LOCK_SUFFIXES = (".clone-lock", ".fetch-lock", ".gc-lock")

# git_dirs the warm-up will clone and has not started yet.
_QUEUED: set[str] = set()
# Set once the warm-up has queued its clones: until then `_QUEUED` says nothing.
_LISTED = asyncio.Event()
# (git_dir, namespace) → the PR number the host's ledger-merge sweep continues below.
_MERGE_BELOW: dict[tuple[str, str], int] = {}
_TASK: asyncio.Task[None] | None = None
# git_dir → the branch its HEAD names. Every branch entry of a repository shares the
# mirror, so one read answers for all of them.
_DEFAULT_BRANCH: TtlCache[str, str] = TtlCache(600, name="code.mirror_default_branch", maxsize=1024)


def _groups(cfgs: list[Any]) -> dict[str, list[Any]]:
    """Entries by mirror: the branches of one repository share it. An entry another
    Loom instance indexes has none, so no loop of the host sees it."""
    out: dict[str, list[Any]] = {}
    for cfg in cfgs:
        if cfg.git_dir and not repos.externally_indexed(cfg):
            out.setdefault(cfg.git_dir, []).append(cfg)
    return out


def _absent_reason(cfg: Any) -> str:
    """Why this host will not clone `cfg`'s mirror for a read; '' when it will."""
    if repos.externally_indexed(cfg):
        return repos.INDEXED_ELSEWHERE
    if not cfg.git_remote:
        return "names no remote to clone"
    if reason := network_refusal(cfg):
        return reason
    if not settings.code_history_clone_on_read:
        return "not on this host (code_history_clone_on_read off)"
    return ""


def clones_here(cfg: Any) -> bool:
    """Whether this host clones `cfg`'s mirror for a read, so a read `history_dir` turns
    away while that clone runs or retries can be retried."""
    return history_enabled() and not _absent_reason(cfg)


def _present(cfg: Any) -> bool:
    return bool(cfg.git_dir) and os.path.isdir(cfg.git_dir)


async def dir_on_disk(cfg: Any) -> str:
    """`cfg`'s mirror directory when this host's disk holds it, else '', whatever
    `LOOM_GIT_HISTORY` says. For a writer of the index, which reads the mirror its own
    pass cloned (`history_bound.publish`): a host that keeps no mirrors for its history
    reads still publishes what it indexed. A read made for a request asks `present_dir`
    or `history_dir`, which answer for the setting too. An entry another Loom instance
    indexes has no mirror here: a directory left at its `git_dir` is not read."""
    if cfg is None or repos.externally_indexed(cfg):
        return ""
    return cfg.git_dir if await asyncio.to_thread(_present, cfg) else ""


async def present_dir(cfg: Any) -> str:
    """`cfg`'s mirror when it is on this host (`dir_on_disk`) and the host reads
    history from its mirrors (`LOOM_GIT_HISTORY`), else ''. Never clones: for status
    reads, which fall back to what the leader published."""
    return await dir_on_disk(cfg) if history_enabled() else ""


async def default_branch(cfg: Any) -> str:
    """The remote's default branch as this host's mirror records it: `git clone` names
    it in the bare clone's HEAD, and a fetch leaves HEAD as it is, so a remote that
    changes its default branch keeps the old name until the mirror is cloned again. ''
    without a mirror here, when git fails on it, or with a HEAD that names no branch or a
    name that is not UTF-8. Cached ten minutes per mirror."""
    git_dir = await present_dir(cfg)
    if not git_dir:
        return ""
    if (branch := _DEFAULT_BRANCH.get(git_dir)) is None:
        branch = await _head_branch(git_dir)
        _DEFAULT_BRANCH.put(git_dir, branch)
    return branch


async def _head_branch(git_dir: str) -> str:
    # Asked of git, not read from the HEAD file, which a mirror in the reftable format
    # keeps as a placeholder. Not `--short`: it shortens refs/tags/v1 to v1 as well.
    try:
        ref = (await gitrepo.run(git_dir, "symbolic-ref", "--quiet", "HEAD")).strip()
    except gitrepo.GitError:
        return ""
    branch = ref.removeprefix("refs/heads/")
    return "" if branch == ref or "\ufffd" in branch else branch


def _standing_gap(cfg: Any) -> str:
    """What a read that starts no clone answers for a mirror this host may clone and
    does not hold: the state of the clone this process started for it (a history read,
    the warm-up, the ingest pass), if any."""
    state, reason = job_state(cfg.git_dir)
    if state == "failed":
        return f"no_git_mirror: {cfg.label}: clone failed ({reason})"
    if state == "cloning" or cfg.git_dir in _QUEUED:
        return f"no_git_mirror: cloning {cfg.label}"
    return f"no_git_mirror: {cfg.label} not on this host yet"


async def history_dir(
    cfg: Any, *, op: str = "", head: str = "", clone: bool = True
) -> tuple[str, str]:
    """(git_dir, '') when this host's mirror of `cfg` can serve a history read, else
    ('', what the read answers instead): `NO_ENTRY_MIRROR` when the namespace has no entry
    (`cfg` None). A missing mirror's clone starts here; with `op` the read waits for it up
    to `code_mirror_clone_wait_s` or what is left of the op's budget. With `clone` false
    the mirror is taken as it stands: no clone starts and none is waited for, and the
    answer names the state its clone is in. That is for a read that serves without the
    mirror and says why (a status read, a brief of a posted post-image) and for a pass
    that leaves the clone to the ingest pass. A present mirror that lacks `head` serves
    as it is and fetches its branch in the background; while the last such fetch failed,
    the read names it (`git_mirror: fetch_failed`). An entry another Loom instance
    indexes has no mirror on any host: the answer says so (`repos.INDEXED_ELSEWHERE`)
    before the setting or the disk is read, so a directory left at its `git_dir` serves
    no read."""
    if cfg is None:
        return "", NO_ENTRY_MIRROR
    if repos.externally_indexed(cfg):
        return "", f"no_git_mirror: {cfg.label} {repos.INDEXED_ELSEWHERE}"
    if not history_enabled():
        return "", NO_GIT_HISTORY
    if await asyncio.to_thread(_present, cfg):
        if head and not await holds(cfg, head):
            state, reason = job_state(cfg.git_dir, "fetch")
            if state == "failed":
                degradations.partial("git_mirror", "fetch_failed", reason)
        return cfg.git_dir, ""
    if why := _absent_reason(cfg):
        return "", f"no_git_mirror: {cfg.label} {why}"
    if not clone:
        return "", _standing_gap(cfg)
    wait_s = min(settings.code_mirror_clone_wait_s, request_time_left_s(op)) if op else 0.0
    if await mirror_ready(cfg, wait_s=wait_s):
        return cfg.git_dir, ""
    state, reason = job_state(cfg.git_dir)
    if state == "failed":
        degradations.partial("git_mirror", "clone_failed", reason)
        return "", f"no_git_mirror: {cfg.label}: clone failed ({reason}); retried each minute"
    return "", f"no_git_mirror: cloning {cfg.label}"


def mirror_status() -> dict[str, Any]:
    """How many of this host's mirrors are `ready`, `cloning` (running or queued),
    `failed` (by the last clone's reason) and `absent` (not cloned here, by why), and the
    ledger merges a ready mirror could not pin (its remote no longer serves them). Counts
    only: `/v1/health` answers without a token, and an entry's label names its org and
    namespace. Reads the disk: an async caller runs it in a thread."""
    if not history_enabled():
        return {"history": "none"}
    ready = cloning = unpinned = 0
    failed: Counter[str] = Counter()
    absent: Counter[str] = Counter()
    for git_dir, cfgs in _groups(repos.configured_repos()).items():
        if os.path.isdir(git_dir):
            ready += 1
            unpinned += len(pass_fetch.unpinned(git_dir))
            continue
        state, reason = job_state(git_dir)
        if state == "cloning" or git_dir in _QUEUED:
            cloning += 1
        elif state == "failed":
            failed[reason] += 1
        else:
            absent[_absent_reason(cfgs[0]) or "not asked for on this host yet"] += 1
    return {
        "ready": ready,
        "cloning": cloning,
        "failed": dict(failed),
        "absent": dict(absent),
        "unpinned_merges": unpinned,
    }


def _warms_up() -> bool:
    return bool(settings.code_intel_enabled and history_enabled() and settings.code_mirror_warmup)


async def readiness_check() -> readiness.CheckResult:
    """Ready once the warm-up has queued its clones and no clone is running or
    queued here. A failed clone does not count: its remote fails alike on every
    replica, and doctor names it. With the warm-up off nothing is queued at boot,
    so this waits only for the clones reads start."""
    if _warms_up() and not _LISTED.is_set():
        return readiness.result(False, "mirror warm-up has not listed its clones yet")
    status = await asyncio.to_thread(mirror_status)  # walks the mirror directories
    cloning = status.get("cloning", 0)
    return readiness.result(not cloning, f"mirrors cloning: {cloning}")


# ---- warm-up and the host loop ------------------------------------------------


def start_warmup() -> asyncio.Task[None] | None:
    """Start this process's mirror warm-up and host loop (boot, every serving
    process); None when there is nothing to keep (code intel or history off)."""
    global _TASK
    if not (settings.code_intel_enabled and history_enabled()):
        shards.warmed()  # nothing to clone before a workers pod joins the shards
        return None
    if _TASK is None or _TASK.done():
        _TASK = detached_task(_run(), name="loom-mirror-warmup")
    return _TASK


def stop_warmup() -> None:
    if _TASK is not None:
        _TASK.cancel()


async def _run() -> None:
    set_query_tag("code.mirror_warmup")
    while settings.code_mirror_warmup:
        try:
            await warm_up()
            break
        except Exception as e:  # noqa: BLE001 — retried; a read still clones what it asks for
            logger.warning(
                "mirror warm-up failed, retrying in %.0f s: %s",
                settings.code_mirror_warmup_retry_s,
                e,
            )
            await asyncio.sleep(settings.code_mirror_warmup_retry_s)
    shards.warmed()
    interval = float(settings.code_mirror_fetch_interval_s)
    if interval <= 0:
        return
    while True:
        await asyncio.sleep(interval * random.uniform(0.9, 1.1))
        try:
            await host_round()
        except Exception as e:  # noqa: BLE001 — the next round retries
            logger.warning("mirror host round failed: %s", e)


async def _clone_candidates() -> list[Any]:
    """One entry per mirror this host lacks and may clone, of entries already indexed
    (an entry still building is its ingest pass's to clone; nothing reads its history). A
    workers pod in Postgres mode clones only the mirrors of its shard (`shards.kept`)."""
    await repo_registry.refresh_db_repos()
    repo, out = code_store.CodeRepo(), []
    for git_dir, cfgs in _groups(await shards.kept(repos.configured_repos())).items():
        cfg = cfgs[0]
        if await asyncio.to_thread(os.path.isdir, git_dir) or _absent_reason(cfg):
            continue
        heads = [str(await repo.get_state(c.org, c.namespace, "git_head") or "") for c in cfgs]
        if any(heads):
            out.append(cfg)
    return out


async def warm_up() -> None:
    """Clone every mirror `_clone_candidates` names, `code_mirror_warmup_concurrency`
    at a time, each after a random wait. A workers pod of a forming cell joins first and
    waits for the pods starting with it (`shards.join_cold_cell`)."""
    await shards.join_cold_cell()
    todo = await _clone_candidates()
    _QUEUED.update(c.git_dir for c in todo)
    _LISTED.set()
    gate = asyncio.Semaphore(max(1, int(settings.code_mirror_warmup_concurrency)))
    wait_s = float(settings.code_bootstrap_clone_timeout_s) + 60.0

    async def _one(cfg: Any) -> None:
        async with gate:
            await asyncio.sleep(random.uniform(0, _JITTER_S))
            _QUEUED.discard(cfg.git_dir)
            await mirror_job("clone", clone_and_pin, cfg, wait_s)

    try:
        await asyncio.gather(*(_one(c) for c in todo))
    finally:
        _QUEUED.difference_update(c.git_dir for c in todo)
    if todo:
        logger.info("mirror warm-up: %d mirrors asked for", len(todo))


async def host_round() -> None:
    """One round of the host loop: clone what was added (within the concurrency),
    fetch and gc each present mirror whose turn it is, then sweep."""
    room = max(1, int(settings.code_mirror_warmup_concurrency))
    with repos.derived_once():  # each entry is asked whether it is restricted
        entries = repos.configured_repos()
        for cfg in await _clone_candidates():
            if room <= 0:
                break
            room -= 1
            await mirror_job("clone", clone_and_pin, cfg, 0)
        for git_dir, cfgs in _groups(entries).items():
            if not await asyncio.to_thread(os.path.isdir, git_dir):
                continue
            for cfg in cfgs:
                await restrict_if_restricted(cfg)
            async with _host_lock(fetch_lock_path(git_dir)) as held:
                if held:
                    await _fetch_round(git_dir, cfgs)
            async with _host_lock(f"{git_dir}.gc-lock") as held:
                if held:
                    await gc_if_due(git_dir)
    await sweep()  # derives the entries itself: it reads the errors of that derivation
    await _publish_mirror_bytes(entries)


@contextlib.asynccontextmanager
async def _host_lock(path: str) -> AsyncIterator[bool]:
    """A non-blocking whole-file lock: True when this process holds it."""
    fd = await asyncio.to_thread(try_lock, path)
    try:
        yield fd is not None
    finally:
        if fd is not None:
            os.close(fd)


def _mark_age_s(git_dir: str, mark: str) -> float:
    try:
        return time.time() - os.path.getmtime(os.path.join(git_dir, mark))
    except OSError:
        return float("inf")


def _touch(git_dir: str, mark: str) -> None:
    with contextlib.suppress(OSError), open(os.path.join(git_dir, mark), "w"):
        pass


async def _fetch_round(git_dir: str, cfgs: list[Any]) -> None:
    """Bring this mirror to what the ingest pass last fetched (see the module docstring),
    then one page of each entry's ledger merges. Skipped when a process of the host, the
    pass included, fetched it this interval."""
    cfgs = [c for c in cfgs if c.git_remote and not network_refusal(c)]
    interval = float(settings.code_mirror_fetch_interval_s)
    if not cfgs or _mark_age_s(git_dir, pass_fetch.FETCHED_MARK) < interval * 0.8:
        return
    first, repo = cfgs[0], code_store.CodeRepo()
    # One fetch for the whole mirror, as its first entry: that entry's remote, token
    # and identity at an operator's git proxy.
    remote, token, identity = first.git_remote, first.github_token, first.git_proxy_identity
    try:
        branches, heads = await _published_refs(repo, cfgs)
        local = await gitrepo.local_branch_shas(git_dir)
        stale = [b for b, sha in branches.items() if local.get(b) != sha]
        await gitrepo.fetch_many(git_dir, remote, stale, token=token, proxy_identity=identity)
    except Exception as e:  # noqa: BLE001 — a remote or ClickHouse failure: next round
        logger.info("mirror %s: fetch failed: %s", git_dir, e)
        return
    try:
        local_heads = await gitrepo.local_pull_heads(git_dir)
        behind = [n for n, sha in heads.items() if local_heads.get(n) != sha]
        batch = behind[: max(1, int(settings.code_git_pr_head_batch))]
        await gitrepo.fetch_pull_heads(git_dir, remote, batch, token=token, proxy_identity=identity)
    except Exception as e:  # noqa: BLE001 — a PR head the remote dropped: the branches still count
        logger.info("mirror %s: PR head fetch failed: %s", git_dir, e)
    await asyncio.to_thread(pass_fetch.mark_fetched, git_dir)
    for cfg in cfgs:
        await _merge_page(cfg, git_dir, repo)


async def _published_refs(repo: Any, cfgs: list[Any]) -> tuple[dict[str, str], dict[int, str]]:
    """(branch → tip, PR number → head) the ingest pass fetched for these entries."""
    branches: dict[str, str] = {}
    heads: dict[int, str] = {}
    for cfg in cfgs:
        if tip := await repo.get_state(cfg.org, cfg.namespace, "clone_head"):
            branches[cfg.git_branch] = tip
        if settings.code_git_fetch_pr_heads and cfg.git_fetch_pr_heads:
            heads.update(await repo.open_pr_heads(cfg.org, cfg.namespace))
    return branches, heads


async def _merge_page(cfg: Any, git_dir: str, repo: Any) -> None:
    """One page of the entry's ledger merges, those the mirror lacks fetched and pinned,
    with this host's own cursor (the leader's lives in ClickHouse)."""
    if not settings.code_git_fetch_ledger_merges:
        return
    key = (git_dir, cfg.namespace)
    below = _MERGE_BELOW.get(key, 0)
    page = max(1, int(settings.code_git_ledger_merge_page))
    batch = max(1, int(settings.code_git_ledger_merge_batch))
    try:
        rows = await repo.merge_shas_page(cfg.org, cfg.namespace, below_pr=below, limit=page)
        if not rows:
            _MERGE_BELOW[key] = 0
            return
        gone = pass_fetch.unpinned(git_dir)
        missing = [
            s for s in await gitrepo.missing_commits(git_dir, [s for _, s in rows]) if s not in gone
        ]
        await pass_fetch.pin_merges(cfg, git_dir, missing[:batch])
        _MERGE_BELOW[key] = rows[-1][0] if len(missing) <= batch else below
    except Exception as e:  # noqa: BLE001 — a ledger or remote failure: next round
        logger.info("mirror %s: ledger merges of %s: %s", git_dir, cfg.namespace, e)


def _unkept_packs(git_dir: str) -> int:
    """The packs a gc or repack may merge: a kept pack is never rewritten."""
    try:
        names = os.listdir(os.path.join(git_dir, "objects", "pack"))
    except OSError:
        return 0
    kept = {n.removesuffix(".keep") for n in names if n.endswith(".keep")}
    return sum(1 for n in names if n.endswith(".pack") and n.removesuffix(".pack") not in kept)


async def gc_if_due(git_dir: str) -> None:
    """`git gc --no-prune` of a mirror or a compiler tier's checkout every
    `code_mirror_gc_interval_h`, or once its mark is gone, at low CPU and IO priority,
    only when the disk holds a second copy of what the gc rewrites plus the margin (the
    new pack is written beside the old one); without that room it waits another
    interval. Nothing unreachable is pruned, and a kept pack (a checkout's packs shared
    with its mirror) is never rewritten. Between gcs, more than `code_mirror_gc_pack_limit`
    packs get a geometric repack, which merges the small ones and leaves the large one,
    under the same room check."""
    hours = float(settings.code_mirror_gc_interval_h)
    if hours <= 0:
        return
    due = _mark_age_s(git_dir, _GC_MARK) >= hours * 3600
    if not due and _unkept_packs(git_dir) <= int(settings.code_mirror_gc_pack_limit):
        return
    size = await asyncio.to_thread(_tree_bytes, git_dir)
    free = (await asyncio.to_thread(shutil.disk_usage, git_dir)).free
    if due:
        await asyncio.to_thread(_touch, git_dir, _GC_MARK)
    if free < size + float(settings.code_mirror_gc_margin_gb) * 1024**3:
        logger.warning(
            "mirror %s: %s skipped, %d GB free for a %d GB mirror",
            git_dir,
            "gc" if due else "repack",
            free // 1024**3,
            size // 1024**3,
        )
        return
    if not due:
        rc = await _low_priority_git(git_dir, "repack", "-d", "-l", "--geometric=2", "-q")
        logger.info("mirror %s: repack exit %s", git_dir, rc)
        return
    rc = await _low_priority_git(git_dir, "-c", "gc.auto=0", "gc", "--quiet", "--no-prune")
    logger.info("mirror %s: gc exit %s", git_dir, rc)


async def _low_priority_git(git_dir: str, *args: str) -> int:
    """A housekeeping git command at the lowest CPU priority and, like a repository
    job, OOM score 1000, bounded by `code_mirror_gc_timeout_s`; its exit code, -1 when
    it timed out."""
    argv = [*sandbox.oom_argv(), "nice", "-n", "19", "git", "--git-dir", git_dir, *args]
    proc = await asyncio.create_subprocess_exec(*argv, stdout=asyncio.subprocess.DEVNULL)
    rc = -1
    try:
        rc = await asyncio.wait_for(proc.wait(), settings.code_mirror_gc_timeout_s)
    except TimeoutError:
        pass
    finally:
        if proc.returncode is None:  # timed out, or a cancelled pass: no repack outlives its lock
            proc.kill()
            await proc.wait()
    return rc


def _tree_bytes(path: str) -> int:
    """What a gc of `path` may write again: every file but a kept pack's."""
    total = 0
    for root, _dirs, files in os.walk(path):
        kept = {f.removesuffix(".keep") for f in files if f.endswith(".keep")}
        for f in files:
            if f.split(".", 1)[0] not in kept:
                with contextlib.suppress(OSError):
                    total += os.lstat(os.path.join(root, f)).st_size
    return total


def _pack_bytes(git_dir: str) -> int:
    """The bytes of a mirror's packs: what `git count-objects -v` reports as size-pack."""
    total = 0
    with contextlib.suppress(OSError), os.scandir(os.path.join(git_dir, "objects", "pack")) as it:
        for entry in it:
            if entry.name.endswith(".pack"):
                total += entry.stat().st_size
    return total


def _disk_of(path: str) -> Any:
    """`shutil.disk_usage` of the disk `path` is on, or will be on once it is made: that
    of its nearest directory that exists."""
    path = os.path.abspath(path)
    while not os.path.isdir(path):
        path = os.path.dirname(path)
    return shutil.disk_usage(path)


async def _publish_mirror_bytes(cfgs: list[Any]) -> None:
    """On a workers pod in Postgres mode, `loom.code.mirror_bytes`: the bytes used on the
    disk its mirrors are on, in total and by the member that would take each mirror were
    this pod lost (the used bytes split by the pack bytes of the mirrors each would take, so
    the checkouts and build output that go with them count too), and the size of that disk.
    Nothing elsewhere."""
    heirs = await shards.heirs(cfgs)
    if heirs is None:
        return

    def _measure() -> tuple[dict[str, int], Any]:
        sizes = {key: _pack_bytes(key) for key in heirs if os.path.isdir(key)}
        return sizes, _disk_of(settings.code_repos_root)

    sizes, disk = await asyncio.to_thread(_measure)
    packs = max(1, sum(sizes.values()))
    by_heir: Counter[str] = Counter()
    for key, size in sizes.items():
        if heirs[key]:  # a mirror no other member would take is counted in the total only
            by_heir[heirs[key]] += size
    shares = {heir: disk.used * size // packs for heir, size in by_heir.items()}
    metrics_gauges.set_code_mirror_bytes(shares, used=disk.used, disk=disk.total)


# ---- the sweep ----------------------------------------------------------------


async def _named_paths() -> tuple[set[str], set[str]] | None:
    """(mirrors, checkouts) an active entry names; None when that
    is not known for sure (the registry unreadable, the operator's JSON broken), so
    nothing is swept. An entry another Loom instance indexes names neither: what is
    left from the time this deployment indexed it is swept."""
    cfgs = repos.local_repos()
    if repos.config_error_count():
        return None
    try:
        # An access row's entry uses its own clone, so its self-service paths name nothing.
        rows = [
            r
            for r in await code_store.CodeRepo().registry_rows()
            if r.get("active") and r.get("row_kind") != "access"
        ]
    except Exception as e:  # noqa: BLE001 — unknown registry: sweep nothing
        logger.info("mirror sweep skipped: registry unreadable (%s)", e)
        return None
    # A workers pod in Postgres mode drops the mirrors and checkouts of the entries it has
    # not kept for the shards' grace: another pod owns them now.
    gone = {shards.mirror_key(c) for c in await shards.long_unkept(cfgs)}
    cfgs = [c for c in cfgs if shards.mirror_key(c) not in gone]
    rows = [r for r in rows if repo_registry.git_dir_for(str(r["repo"])) not in gone]
    mirrors = {c.git_dir for c in cfgs} | {repo_registry.git_dir_for(str(r["repo"])) for r in rows}
    # An entry naming no producer runs whichever tiers its tree calls for, so every
    # tier's tree is named; one naming its producer runs that tier and its extras.
    checkouts = {
        repos.checkout_for(c, p)
        for c in cfgs
        for p in (
            (c.scip_producer, *c.scip_extra_producers)
            if c.scip_producer
            else (*TIER_PRODUCERS, *c.scip_extra_producers)
        )
    }
    for r in rows:
        base = repo_registry.checkout_dir_for(str(r["namespace"]))
        checkouts |= {base, *(repos.sibling_checkout(base, p) for p in TIER_PRODUCERS)}
    return mirrors, checkouts


async def sweep() -> list[str]:
    """Remove from `code_repos_root` the mirrors, `checkout-*` trees and mirror lock
    files no active entry names (a removed repository, restricted ones included, on
    every host, not only the one `code.repo.remove` reached) and clones a killed
    process left half done. Returns what it removed. One process per host sweeps at
    a time."""
    if not settings.code_self_service_enabled:
        return []
    root = settings.code_repos_root
    if not await asyncio.to_thread(os.path.isdir, root):
        return []
    async with _host_lock(f"{root.rstrip('/')}/.sweep-lock") as held:
        if not held:
            return []
        named = await _named_paths()
        if named is None:
            return []
        return await asyncio.to_thread(_sweep_root, root, *named)


def _sweep_root(root: str, named_mirrors: set[str], named_checkouts: set[str]) -> list[str]:
    root = os.path.abspath(root)
    mirrors = {os.path.abspath(p) for p in named_mirrors if p}
    checkouts = {os.path.abspath(p) for p in named_checkouts if p}
    removed: list[str] = []
    now = time.time()
    for path in sorted(glob.glob(os.path.join(glob.escape(root), "*"))):
        name = os.path.basename(path)
        if now - os.path.getmtime(path) < _SWEEP_MIN_AGE_S:
            continue
        if not os.path.isdir(path):
            if not name.endswith(_LOCK_SUFFIXES):
                continue
            gone = _remove_lock(path, mirrors)
        elif (mirror := partial_mirror(path)) is not None:
            gone = _remove_under_lock(path, f"{mirror}.clone-lock")
        elif name.endswith(".git") and path not in mirrors:
            gone = _remove_under_lock(path, f"{path}.clone-lock")
        elif name.startswith("checkout-") and path not in checkouts:
            shutil.rmtree(path, ignore_errors=True)
            gone = True
        else:
            continue
        if gone:
            removed.append(path)
            logger.info("mirror sweep: removed %s (no active entry names it)", path)
    return removed


def _remove_under_lock(path: str, lock: str) -> bool:
    """Remove `path` while holding `lock` (a clone holds it), False when it is held."""
    fd = try_lock(lock)
    if fd is None:
        return False
    try:
        shutil.rmtree(path, ignore_errors=True)
        return True
    finally:
        os.close(fd)


def _remove_lock(path: str, mirrors: set[str]) -> bool:
    """A lock file of a mirror that is gone and no entry names, while nobody holds it."""
    mirror = path[: path.rindex(".")]
    if mirror in mirrors or os.path.isdir(mirror):
        return False
    fd = try_lock(path)
    if fd is None:
        return False
    try:
        os.unlink(path)
        return True
    finally:
        os.close(fd)


# ---- loom doctor --------------------------------------------------------------


def doctor_checks() -> list[tuple[str, str, str]]:
    """`loom doctor` lines for the operator's entries' mirrors on this host: a git_dir
    that is missing (the worker would clone the remote there, gigabytes for a large
    repository: a mistyped path is caught here) and ledger merges a mirror could not
    pin. A host that keeps no mirrors (`LOOM_GIT_HISTORY=none`) has none to miss: one
    line says so. A host that clones none is not warned about a missing one.
    (name, PASS | WARN, detail)."""
    if not settings.code_intel_enabled:
        return []
    if not history_enabled():
        return [("code_mirrors", "PASS", NO_GIT_HISTORY)]
    missing, gone, ready = [], 0, 0
    # At boot, on a read, or in the ingest pass of the workers this host runs.
    clones = (
        settings.code_mirror_warmup
        or settings.code_history_clone_on_read
        or settings.workers_mode() != "off"
    )
    for git_dir, cfgs in _groups(repos.configured_repos()).items():
        if os.path.isdir(git_dir):
            ready += 1
            gone += len(pass_fetch.unpinned(git_dir))
        elif clones and cfgs[0].source != "registry":
            missing.append(f"{cfgs[0].label}: {os.path.abspath(git_dir)}")
    out = [
        (
            "code_mirrors",
            "WARN" if missing else "PASS",
            (
                "no mirror at "
                + "; ".join(missing)
                + " — the ingest worker clones the remote there (check the path)"
            )
            if missing
            else f"{ready} mirrors present",
        )
    ]
    if gone:
        out.append(
            (
                "code_mirror_unpinned_merges",
                "WARN",
                f"{gone} ledger merge commits this host could not fetch: the remote no "
                "longer serves them; history reads of those PRs answer without the merge",
            )
        )
    return out


__all__ = [
    "NO_ENTRY_MIRROR",
    "NO_GIT_HISTORY",
    "dir_on_disk",
    "doctor_checks",
    "history_dir",
    "host_round",
    "mirror_status",
    "present_dir",
    "readiness_check",
    "start_warmup",
    "stop_warmup",
    "sweep",
    "warm_up",
]
