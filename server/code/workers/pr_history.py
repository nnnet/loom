"""Merged-PR history sync from the GitHub REST API, or a Forgejo host's (cursor-resumable).

Keeps `loom.code_pr_history` current so code.history / code.examples /
context packs can rank by ownership and recency. Each pass syncs the PRs updated
since `pr_cursor` (the max `updated_at` seen; re-seeing the tail is absorbed by
deterministic RMT upserts), then walks GitHub entries back through
`code_pr_backfill_months` from `pr_backfill_date`, a day at a time. A rate limit
or 5xx leaves the cursor it hit unmoved.

In Postgres mode every workers pod runs the pass over the entries its shard owns, whose
mirrors the head fill and the link resolution read after the sync, each entry under its
lease (`_entry_lease`), and the holder of the workers lease alone walks every GitHub entry
back (`_walks`).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from types import ModuleType
from typing import Any

from server.code.app import run_links
from server.code.app.index.entry_lock import EntryLockHeld, pass_lease
from server.core import org_registry, pg
from server.core.datetimes import naive_utc_now
from server.core.errors import caller_text
from server.core.ttl_cache import TtlCache
from server.settings import settings
from server.workers import leader, pass_context
from server.workers.status import log_pass_errors, record_pass

logger = logging.getLogger("loom.workers.code_pr_history")

_warned_no_token = False
_BUDGET_FRACTION = 0.75
# The history walk's state, this process's: the walk runs under the workers lease
# (`_walks`), so a restart or a lease handover can spend one more hour's share once.
_walked: list[tuple[float, int]] = []  # (when, PRs read)
_searched: dict[str, float] = {}  # token -> when its last search request went out
_HOUR_S = 3600.0  # not a setting: the share and the back-off after a GitHub error are hourly
# (org, namespace) whose walk GitHub failed within the hour.
_walk_failed: TtlCache[tuple[str, str], bool] = TtlCache(
    _HOUR_S, name="code.pr_walk_failed", maxsize=10_000
)
# GitHub's search API allows 30 requests a minute; 2.5 s apart leaves room for another reader.
_SEARCH_GAP_S = 2.5  # not a setting: GitHub's search limit sets it


@dataclass
class CodePrHistoryResult:
    heads_filled: int = 0
    prs_upserted: int = 0
    reviews_upserted: int = 0
    prs_backfilled: int = 0
    cursor: str = ""
    # Pending run commits this pass resolved, and those it read and left pending.
    links_resolved: int = 0
    links_pending: int = 0
    # Markers written for the runs a merged PR's `Loom-Run:` trailer names, and the run
    # ids a trailer named that more than one namespace holds, which link nothing.
    trailer_markers: int = 0
    trailers_ambiguous: int = 0
    errors: list[str] = field(default_factory=list)
    note: str = ""


async def run_pass() -> CodePrHistoryResult:
    result = CodePrHistoryResult()
    with record_pass("code_pr_history") as rec:
        await _run(result)
        log_pass_errors(logger, "code_pr_history", result.errors)
        rec.outcome = {
            "prs_upserted": result.prs_upserted,
            "reviews_upserted": result.reviews_upserted,
            "prs_backfilled": result.prs_backfilled,
            "heads_filled": result.heads_filled,
            "links_resolved": result.links_resolved,
            "links_pending": result.links_pending,
            "trailer_markers": result.trailer_markers,
            "trailers_ambiguous": result.trailers_ambiguous,
            "cursor": result.cursor,
            "errors": len(result.errors),
            "note": result.note,
        }
        pass_context.public_counts(
            links_resolved=result.links_resolved,
            links_pending=result.links_pending,
            trailer_markers=result.trailer_markers,
            trailers_ambiguous=result.trailers_ambiguous,
        )
    return result


async def _run(result: CodePrHistoryResult) -> None:
    from server.code.app.index import shards
    from server.code.app.index.bootstrap import awaits_first_index
    from server.code.app.index.pass_budget import rotate_to
    from server.code.domain.index.repos import configured_repos
    from server.code.store.index import CodeRepo

    repo = CodeRepo()
    budget = _pass_budget()
    # The pass starts at the entry the previous one did not finish, so the
    # entries after a cut are served before the ones already served: a slow
    # entry early in the list cannot keep the later ones from ever syncing.
    # An org that is not active on this cell waits; a shut cell gate takes no entry.
    refused = await org_registry.work_refused()
    configured = [c for c in configured_repos() if org_registry.takes_work(c.org, refused)]
    # A workers pod in Postgres mode syncs the entries its shard owns: it holds their
    # mirrors, which the head fill and the link resolution read after the sync.
    owned = await shards.owned(configured)
    repos = rotate_to(owned, pass_context.resume_cursor())
    walkable: list[Any] = []  # the entries whose forge answered this pass's sync
    for i, cfg in enumerate(repos):
        if budget.exhausted():
            pass_context.set_cursor(cfg.namespace)
            result.note = f"budget reached; the next pass starts at {cfg.namespace}"
            logger.warning(
                "code_pr_history: pass budget (%.0f s) reached before %d entr%s: %s",
                budget.seconds,
                len(repos) - i,
                "y" if len(repos) - i == 1 else "ies",
                ",".join(c.namespace for c in repos[i:]),
            )
            return
        # A pass cancelled inside this entry resumes at the next one, so one
        # entry that outlasts the deadline does not stall the rest; a pass that
        # finishes leaves the configured order's first entry.
        nxt = repos[i + 1] if i + 1 < len(repos) else owned[0]
        pass_context.set_cursor(nxt.namespace)
        pass_context.set_namespace(cfg.namespace)
        if not cfg.pr_source:
            result.note = f"PR history is not available for {cfg.provider} remotes"
            continue
        try:
            if await awaits_first_index(cfg, repo):
                result.note = f"{cfg.label}: no git_head watermark yet; run `loom code backfill`"
                continue
            async with _entry_lease(cfg):
                if await _sync_repo(cfg, repo, result):
                    walkable.append(cfg)
                if cfg.pr_source == "github":  # issues, PR heads and reviews are GitHub's alone
                    await _sync_items(cfg, repo, result)
                    await _fill_pr_heads(cfg, repo, result)
                # After the ledger and the PR heads are current; the trunk entry's alone.
                await run_links.resolve_pending(cfg, repo, result)
        except EntryLockHeld:
            logger.info("code_pr_history: %s runs in another process; skipped", cfg.label)
        except Exception as e:
            result.errors.append(f"{cfg.label}: {type(e).__name__}: {e}")
            logger.exception("code_pr_history: repo %s failed", cfg.label)
            pass_context.note_failure(e, cfg.namespace)
    if leader.runs_shards():
        # The walk's hourly share is one process's: the lease holder walks every entry,
        # synced on this pod or not, and the other pods walk none.
        walkable = configured if _walks() else []
    await _backfill_windows(walkable, repo, budget, result)


def _entry_lease(cfg: Any) -> contextlib.AbstractAsyncContextManager[object]:
    """In Postgres mode the entry's `code_pr_history:` lease, taken without waiting: two
    pods whose reads of the members differ may both reach it; ClickHouse-only, nothing."""
    if pg.enabled():
        return pass_lease("code_pr_history", cfg.org, cfg.namespace)
    return contextlib.nullcontext()


def _walks() -> bool:
    """Whether this process runs the history walk. Its hourly share and search pacing are
    this process's (`_walked`, `_searched`), so on a workers pod in Postgres mode only the
    holder of a fresh workers lease walks; elsewhere always."""
    if not leader.runs_shards():
        return True
    lease = leader.current()
    return lease is not None and lease.fresh()


async def _backfill_windows(
    repos: list[Any], repo: Any, budget: Any, result: CodePrHistoryResult
) -> None:
    """A bounded step of each GitHub entry's walk back through `code_pr_backfill_months`,
    in order, after the syncs, for each entry whose sync answered (on a workers pod, the
    lease holder's walk takes every entry, whichever pod syncs it). GitHub's sync reads
    the newest PRs since its cursor, so without the walk a repository's ledger starts on
    the day of its first pass; Forgejo's sync starts at the window's oldest day and
    needs none. The walk spends what is left of `code_pr_backfill_prs_per_hour` over the
    last hour, each PR charged as it is read. A rate limit stops it for every entry on
    that token until the next pass, and a GitHub error stops that entry's walk for an
    hour."""
    from server.clients.github import RateLimited

    def wrote(n: int) -> None:
        result.prs_backfilled += n

    def stop() -> bool:
        return budget.exhausted() or not _walks()

    limited: set[str] = set()
    for cfg in repos:
        left = _hour_left()
        if left <= 0 or stop():
            return
        if not await _walkable(cfg, repo, limited):
            continue
        pass_context.set_namespace(cfg.namespace)
        try:
            step = await walk_window(
                cfg,
                repo,
                months=settings.code_pr_backfill_months,
                max_prs=left,
                stop=stop,
                wrote=wrote,
            )
        except Exception as e:  # one entry's walk must not stop the others'
            result.errors.append(f"{cfg.label} backfill: {type(e).__name__}")
            logger.exception("code_pr_history: backfill of %s failed", cfg.label)
            pass_context.note_failure(e, cfg.namespace)
            continue
        result.trailer_markers += step.trailer_markers
        result.trailers_ambiguous += step.trailers_ambiguous
        if isinstance(step.error, RateLimited):
            limited.add(cfg.github_token)
            result.note = f"{cfg.label} backfill: {step.error}"
        elif step.error is not None:
            _walk_failed.put((cfg.org, cfg.namespace), True)
            logger.warning(
                "code_pr_history: %s backfill stopped at %s: %s",
                cfg.label,
                step.resume_day,
                step.error,
            )
            result.errors.append(f"{cfg.label} backfill: {step.error}")


def _hour_left() -> int:
    now = time.monotonic()
    _walked[:] = [(t, n) for t, n in _walked if now - t < _HOUR_S]
    return settings.code_pr_backfill_prs_per_hour - sum(n for _, n in _walked)


async def _walkable(cfg: Any, repo: Any, limited: set[str]) -> bool:
    """A GitHub entry with a token this pass has not seen rate limited, whose walk has
    not failed in the last hour, that no erasure is purging and that has its first index."""
    from server.code.app.index import erasing
    from server.code.app.index.bootstrap import awaits_first_index

    if cfg.pr_source != "github" or not cfg.github_token or cfg.github_token in limited:
        return False  # the anonymous 60 requests an hour belong to the sync
    if (cfg.org, cfg.namespace) in _walk_failed:
        return False  # a day GitHub fails is read again an hour later, not every pass
    if await erasing.being_erased(cfg.org, cfg.namespace):
        return False
    # Elsewhere the entry's sync in this pass asked already; a lease holder also walks
    # entries another pod syncs.
    return not (leader.runs_shards() and await awaits_first_index(cfg, repo))


@dataclass
class WindowStep:
    prs: int = 0
    resume_day: str = ""  # the day the next step reads first
    error: Exception | None = None  # the GitHub read that stopped the step, cursor kept
    # What the PRs' `Loom-Run:` trailers wrote, and the run ids several namespaces hold.
    trailer_markers: int = 0
    trailers_ambiguous: int = 0


async def walk_window(
    cfg: Any,
    repo: Any,
    *,
    months: int,
    max_prs: int,
    stop: Callable[[], bool] = lambda: False,
    progress: Callable[[str], None] = lambda _line: None,
    wrote: Callable[[int], None] = lambda _prs: None,
) -> WindowStep:
    """GitHub's merged PRs one calendar day at a time, backward from `pr_backfill_date`
    (today on the first step) to the window's oldest day. merged_at is immutable, so the
    walk is gapless and resumable, and `loom code backfill-prs` runs the same walk to
    its end. A day's PRs the ledger already holds are not read again. Each PR read is
    charged to this process's hour as it is read, whatever its write does; `wrote` hears
    each write's count. The step reads at most `max_prs` PRs and asks `stop` between
    them: a day cut by either, or by a GitHub error, writes the PRs it read, and the
    next step reads the rest. One token's search requests are paced to GitHub's search limit."""
    from server.clients.github import GitHubError, merged_prs_window

    org, ns, token = cfg.org, cfg.namespace, cfg.github_token
    oldest = naive_utc_now().date() - timedelta(days=30 * months)
    cursor = await repo.get_state(org, ns, "pr_backfill_date")
    day = date.fromisoformat(cursor) if cursor else naive_utc_now().date()
    out, taken = WindowStep(), 0  # taken: PRs this step read

    async def pace() -> None:
        last = _searched.get(token, -_SEARCH_GAP_S)
        if (wait := last + _SEARCH_GAP_S - time.monotonic()) > 0:
            await asyncio.sleep(wait)
        _searched[token] = time.monotonic()

    while day >= oldest and taken < max_prs and not stop():
        held = await repo.pr_numbers_merged_on(org, ns, day)
        read: list[Any] = []
        whole = False
        try:
            window = merged_prs_window(
                cfg.repo, token, day.isoformat(), base=cfg.git_branch, skip=held, pace=pace
            )
            async with contextlib.aclosing(window):
                async for pr in window:
                    read.append(pr)
                    taken += 1
                    _walked.append((time.monotonic(), 1))
                    if taken >= max_prs or stop():
                        break
                else:
                    whole = True
        except GitHubError as e:
            out.error = e
        if read:
            rows = await pr_rows(repo, org, ns, read)
            pass_context.check_stop()  # after the reads: a lost lease writes nothing
            # While the full bodies are in hand: the ledger keeps an excerpt.
            marks = await run_links.record_trailers(cfg, read)
            await repo.insert_rows("code_pr_history", rows)
            out.trailer_markers += marks.written
            out.trailers_ambiguous += marks.ambiguous
            out.prs += len(rows)
            wrote(len(rows))
        if not whole:
            break
        progress(f"  {day}: {len(read)} merged PRs (total {out.prs})")
        day -= timedelta(days=1)
        await repo.set_state(org, ns, "pr_backfill_date", day.isoformat())
    out.resume_day = day.isoformat()
    return out


def _pass_budget() -> Any:
    """Stop starting entries at three quarters of the supervisor's deadline, so a
    pass ends cleanly with its cursor instead of being cancelled mid-entry."""
    from server.code.app.index.pass_budget import PassBudget
    from server.workers.registry import default_max_pass_seconds

    started = time.monotonic()
    deadline = default_max_pass_seconds(settings.code_pr_history_interval_seconds)
    return PassBudget(started, started + deadline * _BUDGET_FRACTION)


async def pr_rows(repo: Any, org: str, ns: str, prs: list[Any]) -> list[dict[str, Any]]:
    """Full code_pr_history rows for fetched PRs, lexemes included: title +
    description with the template stripped + the titles of
    the linked issues the items sync already holds. The title lookup is one
    read; a missing title leaves the numbers in linked_issues regardless.
    The numbers are parsed out of the full description without its Loom block, not the
    capped excerpt."""
    from server.code.domain.pr_lexemes import BODY_EXCERPT_CHARS, linked_issues
    from server.code.store.index.rows import pr_history_row
    from server.memory.domain.pr_block import strip_block

    bodies = {pr.number: strip_block(pr.body) for pr in prs}
    linked = {n: linked_issues(body) for n, body in bodies.items()}
    wanted = sorted({n for numbers in linked.values() for n in numbers})
    titles: dict[int, str] = {}
    if wanted:
        try:
            titles = await repo.gh_item_titles(org, ns, wanted)
        except Exception as e:  # noqa: BLE001 — titles enrich, never gate
            logger.debug("code_pr_history: linked-issue titles skipped: %s", e)
    return [
        pr_history_row(
            org=org,
            namespace=ns,
            pr_number=pr.number,
            title=pr.title,
            body_excerpt=bodies[pr.number][:BODY_EXCERPT_CHARS],
            author=pr.author,
            labels=list(pr.labels),
            files=list(pr.files),
            assignees=list(pr.assignees),
            additions=pr.additions,
            deletions=pr.deletions,
            merge_commit_sha=pr.merge_commit_sha,
            merged_at=pr.merged_at,
            opened_at=pr.opened_at,
            linked=linked[pr.number],
            issue_titles=[titles[n] for n in linked[pr.number] if titles.get(n)],
            target_branch=str(getattr(pr, "target_branch", "") or ""),
            head_ref=str(getattr(pr, "head_ref", "") or ""),
        )
        for pr in prs
    ]


def _forge_repo(cfg: Any) -> tuple[ModuleType, str]:
    """The client of the entry's PR source and the repository as that client names it."""
    if cfg.pr_source == "forgejo":
        from server.clients import forgejo
        from server.code.domain.index.remote import forgejo_api_repo

        return forgejo, forgejo_api_repo(cfg.git_remote)
    from server.clients import github

    return github, cfg.repo


async def _merged_prs(cfg: Any, since: datetime) -> list[Any]:
    """The PRs merged into the entry's branch since `since`, from its PR source."""
    client, repo = _forge_repo(cfg)
    prs: list[Any] = await client.merged_prs_since(
        repo, cfg.github_token, since, max_prs=40, base=cfg.git_branch
    )
    return prs


async def merged_pr(cfg: Any, number: int) -> Any:
    """PR `number` of the entry from its PR source (a `MergedPR`), or None when it is not
    merged. Raises the client's `GitHubError`."""
    client, repo = _forge_repo(cfg)
    return await client.merged_pr(repo, cfg.github_token, number)


async def _sync_repo(cfg: Any, repo: Any, result: CodePrHistoryResult) -> bool:
    """The PRs merged since the cursor; False when the forge did not answer."""
    global _warned_no_token
    from server.clients.github import GitHubError, RateLimited

    token = cfg.github_token
    if not token and cfg.pr_source == "github":
        # Public repos read fine anonymously (60 req/h shared per IP; one
        # pass is ~1 request). A private repo 404s and lands in errors —
        # the operator sees it on the Health tab instead of a silent no-op.
        if not _warned_no_token:
            logger.warning(
                "code_pr_history: no github token for %s — anonymous GitHub API "
                "(60 req/h); set LOOM_CODE_GITHUB_TOKEN for headroom",
                cfg.label,
            )
            _warned_no_token = True

    org, ns = cfg.org, cfg.namespace

    cursor_raw = await repo.get_state(org, ns, "pr_cursor")
    since: datetime | None
    if cursor_raw:
        since = datetime.fromisoformat(cursor_raw)
    else:
        since = naive_utc_now() - timedelta(days=30 * settings.code_pr_backfill_months)

    try:
        # Only PRs merged INTO this entry's branch: a release-branch namespace
        # is about its backports, not master's firehose.
        prs = await _merged_prs(cfg, since)
    except RateLimited as e:
        result.note = f"rate limited: {e}"
        return False
    except GitHubError as e:
        # Logged as well as counted: a private repo 404ing or a revoked token
        # would otherwise show only as a count on the Health tab.
        logger.warning(
            "code_pr_history: %s %s error (cursor kept): %s", cfg.label, cfg.pr_source, e
        )
        result.errors.append(f"{cfg.label}: {e}")
        return False

    if not prs:
        result.cursor = cursor_raw
        return True

    rows = await pr_rows(repo, org, ns, prs)
    pass_context.check_stop()  # after the GitHub reads: a lost lease writes nothing
    # While the full bodies are in hand: the ledger keeps an excerpt.
    marks = await run_links.record_trailers(cfg, prs)
    await repo.insert_rows("code_pr_history", rows)
    result.trailer_markers += marks.written
    result.trailers_ambiguous += marks.ambiguous
    result.prs_upserted = len(rows)
    if token and settings.code_pr_reviews_enabled and cfg.pr_source == "github":
        result.reviews_upserted += await _sync_reviews(
            cfg, repo, org, ns, [pr.number for pr in prs]
        )
    new_cursor = max(pr.updated_at for pr in prs).isoformat()
    await repo.set_state(org, ns, "pr_cursor", new_cursor)
    result.cursor = new_cursor
    return True


async def _sync_reviews(cfg: Any, repo: Any, org: str, ns: str, pr_numbers: list[int]) -> int:
    """Inline review comments for these PRs → loom.code_pr_reviews. One
    request per PR; a rate limit stops the batch (the PR rows are already
    written, the backfill CLI catches up). Errors never fail the pass."""
    from server.clients.github import GitHubError, RateLimited, pr_review_comments
    from server.code.store.pr_reviews_rows import review_rows

    written = 0
    rows: list[dict[str, Any]] = []
    for n in pr_numbers:
        try:
            comments = await pr_review_comments(cfg.repo, cfg.github_token, n)
        except RateLimited:
            logger.warning("code_pr_history: rate limited fetching reviews for #%d; stopping", n)
            break
        except GitHubError as e:
            logger.debug("code_pr_history: reviews for #%d: %s", n, e)
            continue
        # An empty fetch still writes its marker row (comment_id 0), so the
        # backfill never re-fetches a comment-less PR.
        rows.extend(review_rows(org, ns, n, comments))
        written += len(comments)
    # One insert for the batch's PRs (the table is ReplacingMergeTree, so a
    # retried pass rewrites the same rows).
    if rows:
        pass_context.check_stop()
        await repo.insert_rows("code_pr_reviews", rows)
    return written


async def _sync_items(cfg: Any, repo: Any, result: CodePrHistoryResult) -> None:
    """Issues + PRs in any state updated since the cursor → loom.code_gh_items.
    Cursor = max GitHub updated_at seen; a GitHub error
    leaves it unmoved. Skipped without a token (the 60 req/h anonymous
    budget belongs to the PR list)."""
    if not settings.code_gh_items_enabled or not cfg.github_token:
        return
    from server.clients.github import GitHubError, RateLimited, github_items_since, items_cursor
    from server.code.store.index import build_row

    org, ns = cfg.org, cfg.namespace
    cursor_raw = await repo.get_state(org, ns, "gh_items_cursor")
    since = (
        datetime.fromisoformat(cursor_raw)
        if cursor_raw
        else naive_utc_now() - timedelta(days=settings.code_gh_items_backfill_days)
    )
    try:
        items = await github_items_since(cfg.repo, cfg.github_token, since, max_pages=5)
    except RateLimited as e:
        result.note = f"rate limited (items): {e}"
        return
    except GitHubError as e:
        logger.warning("code_gh_items: %s github error (cursor kept): %s", cfg.label, e)
        result.errors.append(f"{cfg.label} items: {e}")
        return
    if not items:
        return
    # The upsert replaces the whole row, so the head / base /
    # files a previous pass filled ride along instead of being blanked; a
    # pushed head is refilled by _fill_pr_heads when the mirror's tip moves.
    heads = await _carried_heads(repo, org, ns, [it.number for it in items if it.is_pr])
    rows = [
        build_row(
            "code_gh_items",
            org=org,
            namespace=ns,
            number=it.number,
            is_pr=it.is_pr,
            state=it.state,
            state_reason=it.state_reason,
            author=it.author,
            title=it.title,
            labels=list(it.labels),
            opened_at=it.opened_at,
            closed_at=it.closed_at,
            merged_at=it.merged_at,
            updated_at=it.updated_at,
            **_head_cols(heads.get(it.number)),
        )
        for it in items
    ]
    pass_context.check_stop()
    await repo.insert_rows("code_gh_items", rows)
    nxt = items_cursor(items)
    if nxt is not None:
        await repo.set_state(org, ns, "gh_items_cursor", nxt.isoformat())


# ---- an open PR's head, base and files -----------------------------------------


def _head_cols(prev: dict[str, Any] | None) -> dict[str, Any]:
    if not prev:
        return {}
    return {
        "head_sha": str(prev.get("head_sha") or ""),
        "base_sha": str(prev.get("base_sha") or ""),
        "files": [str(f) for f in (prev.get("files") or [])],
    }


async def _carried_heads(
    repo: Any, org: str, ns: str, numbers: list[int]
) -> dict[int, dict[str, Any]]:
    if not numbers:
        return {}
    heads: dict[int, dict[str, Any]] = await repo.pr_heads_by_number(org, ns, numbers)
    return heads


def _row_from_item(org: str, ns: str, it: dict[str, Any], **head: Any) -> dict[str, Any]:
    from server.code.store.index import build_row

    return build_row(
        "code_gh_items",
        org=org,
        namespace=ns,
        number=int(it["number"]),
        is_pr=True,
        state=str(it.get("state") or "open"),
        state_reason=str(it.get("state_reason") or ""),
        author=str(it.get("author") or ""),
        title=str(it.get("title") or ""),
        labels=[str(x) for x in (it.get("labels") or [])],
        opened_at=it.get("opened_at"),
        closed_at=it.get("closed_at"),
        merged_at=it.get("merged_at"),
        updated_at=it.get("updated_at"),
        **head,
    )


async def _fill_from_mirror(
    cfg: Any,
    git_dir: str,
    rows: list[dict[str, Any]],
    local: dict[int, str],
    branch_tip: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    """(rewritten rows, rows the mirror cannot serve, how many of those its reads
    failed). A row is rewritten only when the mirror's tip differs from its
    `head_sha`: base = the merge-base with `branch_tip`, the entry's branch (none
    when the mirror lacks the branch), files = the range's paths. A row whose
    read fails is one the mirror cannot serve."""
    from server.code.app.index import gitrepo

    out: list[dict[str, Any]] = []
    missing: list[dict[str, Any]] = []
    unread = 0
    for it in rows:
        n = int(it["number"])
        tip = local.get(n, "")
        if not tip:
            missing.append(it)
            continue
        if str(it.get("head_sha") or "") == tip and it.get("files"):
            continue  # filled from this very head already
        try:
            base = await gitrepo.merge_base(git_dir, tip, branch_tip) if branch_tip else ""
            files = await gitrepo.diff_name_only(git_dir, base, tip) if base else []
        except gitrepo.GitError as e:
            logger.info("code_gh_items: PR %d not read from the mirror: %s", n, e)
            missing.append(it)
            unread += 1
            continue
        out.append(
            _row_from_item(cfg.org, cfg.namespace, it, head_sha=tip, base_sha=base, files=files)
        )
    return out, missing, unread


async def _fill_from_github(
    cfg: Any, rows: list[dict[str, Any]], *, limit: int
) -> list[dict[str, Any]]:
    """One `GET /pulls/N` per row the mirror lacks (head and base only; files
    follow once the ingest fetches the head), at most `limit`, paced; a rate
    limit stops the batch."""
    import asyncio

    from server.clients.github import (
        ITEMS_PAGE_PACE_S,
        GitHubError,
        RateLimited,
        pr_head_and_base,
    )

    out: list[dict[str, Any]] = []
    for it in [r for r in rows if not str(r.get("head_sha") or "")][: max(0, limit)]:
        try:
            head, base = await pr_head_and_base(cfg.repo, cfg.github_token, int(it["number"]))
        except RateLimited:
            logger.warning(
                "code_gh_items: rate limited fetching PR head #%s; stopping", it["number"]
            )
            break
        except GitHubError as e:
            logger.debug("code_gh_items: PR head #%s: %s", it["number"], e)
            continue
        if head:
            out.append(
                _row_from_item(cfg.org, cfg.namespace, it, head_sha=head, base_sha=base, files=[])
            )
        await asyncio.sleep(ITEMS_PAGE_PACE_S)
    return out


async def _fill_pr_heads(cfg: Any, repo: Any, result: CodePrHistoryResult) -> None:
    """head_sha / base_sha / files on open-PR rows: from the mirror's
    `refs/pull/N/head` first — no GitHub call — then one `GET /pulls/N` per
    row the mirror lacks, bounded and paced. An entry with no mirror on this
    host's disk (`mirrors.dir_on_disk`: one another Loom instance indexes has
    none) is filled from GitHub alone. New ReplacingMergeTree versions, never
    ALTER UPDATE; errors never fail the pass."""
    from server.code.app.index import gitrepo, mirrors

    if not settings.code_gh_items_enabled:
        return
    org, ns = cfg.org, cfg.namespace
    try:
        rows = await repo.open_prs_for_head_fill(
            org, ns, limit=settings.code_gh_items_head_fill_batch
        )
    except Exception as e:  # noqa: BLE001 — errors never fail the pass
        logger.debug("code_gh_items: head fill skipped (%s)", e)
        return
    if not rows:
        return
    git_dir = await mirrors.dir_on_disk(cfg)
    local: dict[int, str] = {}
    branch_tip = ""
    if git_dir:
        try:
            local = await gitrepo.local_pull_heads(git_dir)
            branch_tip = await gitrepo.branch_tip(git_dir, cfg.git_branch) if local else ""
        except gitrepo.GitError as e:
            logger.info("code_gh_items: %s mirror heads unread: %s", cfg.label, e)
            result.errors.append(f"{cfg.label} pr heads: {caller_text(e)}")
            local = {}
    filled, missing, unread = (
        await _fill_from_mirror(cfg, git_dir, rows, local, branch_tip) if local else ([], rows, 0)
    )
    if unread:
        result.errors.append(f"{cfg.label} pr heads: {unread} not read from the mirror")
    if cfg.github_token and missing:
        filled.extend(
            await _fill_from_github(cfg, missing, limit=settings.code_gh_items_head_github_batch)
        )
    if filled:
        pass_context.check_stop()
        await repo.insert_rows("code_gh_items", filled)
        result.heads_filled += len(filled)
        logger.info(
            "code_gh_items: %s filled head/base/files on %d open PRs (%d from the mirror, %d open "
            "rows read, %d the mirror did not serve)",
            cfg.label,
            len(filled),
            sum(1 for r in filled if r.get("files")),
            len(rows),
            len(missing),
        )
