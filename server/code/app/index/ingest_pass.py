"""Per-merge fast-tier ingest for the code plane.

Poll shape (house convention — no inbound webhook surface): each pass
fetches the bare clone, walks first-parent commits since the `git_head`
watermark (oldest first, bounded), and per commit re-indexes exactly the
changed files: tree-sitter symbols/edges, AST chunks with contextual
embeddings (content-hash memoized — unchanged chunks cost nothing), a
context pack for the merged PR, then advances the watermark. A crash mid-
commit re-runs idempotently from the last complete commit.

LLM descriptions (contextual-retrieval one-liners) are best-effort and
budget-gated; embedding failures degrade to dim=0 stubs the
code_embed_recovery worker retries.
"""

from __future__ import annotations

import asyncio
import bisect
import contextlib
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from typing import TYPE_CHECKING, Any

from server.auth.context import current_caller
from server.code.app.index import erasing, history_bound, tier_lags
from server.code.app.index.entry_lock import entry_fenced, entry_lease_ttl_s, fencing
from server.code.app.index.pass_budget import (
    CodeIngestResult,
    PassBudget,
    RepoPass,
    cut_key,
    cut_points,
    git_text_source,
    pass_budget,
    rotate_to,
)
from server.code.app.index.pass_fetch import _publish_clone_head, fetch_entry, prefetch_mirrors
from server.code.app.index.pass_stream import ingest_round_robin
from server.code.domain.index.repo_documents import STATE_KEY as REPO_DOCUMENTS_KEY
from server.code.store.index.repair_evidence import RetiredRow, capture_repair
from server.core import leases, org_registry, pg
from server.core.errors import caller_text
from server.llm import customer
from server.settings import settings
from server.workers import pass_context
from server.workers.status import log_pass_errors, record_pass, set_worker_identity

if TYPE_CHECKING:
    from server.code.app.index.ingest_stats import FileIngestStats

logger = logging.getLogger("loom.workers.code_ingest")


async def run_pass(org: str = "", namespace: str = "") -> CodeIngestResult:
    """One ingest pass. With org+namespace, only that configured repo runs
    (the code.refresh trigger addresses a single namespace); without, every
    configured repo runs (the poller cadence)."""
    from server.code.domain.index.repos import derived_once

    result = CodeIngestResult()
    with record_pass("code_ingest") as rec:
        with derived_once():  # each entry is asked whether it is restricted
            await _run(result, org, namespace)
        # Only when the pass ran to its end: a cancelled pass may have lost its lease. An
        # entry the leader's pass held a lease for recorded its own under it (`_give_up`).
        await _record_tier_health(result.tier_outcomes)
        log_pass_errors(logger, "code_ingest", result.errors)
        rec.outcome = pass_outcome(result)
    return result


def pass_outcome(result: CodeIngestResult) -> dict[str, Any]:
    """The scalars the pass records: the row's three counts
    under their own names, the partial flag and the resume
    point, then the legs' counters. The first sixteen ride the pass row as
    `outcome_*`; the detail carries them all."""
    return {
        "items_planned": result.files_planned,
        "items_done": result.files_done,
        "rows_written": result.rows_written(),
        "partial": result.partial,
        "resume": result.resume,
        "commits_planned": result.commits_planned,
        "commits_done": result.commits_done,
        "files_planned": result.files_planned,
        "files_done": result.files_done,
        "rechunk_done": result.rechunked,
        "heal_done": result.healed,
        "bootstrap_files": result.bootstrap_files,
        "elapsed_s": result.elapsed_s,
        "budget_s": result.budget_s,
        "errors": len(result.errors),
        "head": result.head[:12],
        "commits": result.commits,
        "files_indexed": result.files_indexed,
        "files_errored": result.files_errored,
        "files_excluded": result.files_excluded,
        "chunks_new": result.chunks_new,
        "embedded": result.embedded,
        "packs_built": result.packs_built,
        "briefs_built": result.briefs_built,
        "briefs_failed": result.briefs_failed,
        "dependents": result.dependents_reingested,
        "closure_resolved": result.closure_resolved,
        "unit_risk_rows": result.unit_risk_rows,
        "namespaces_walked": result.namespaces_walked,
        "read_hits": result.read_hits,
        "read_misses": result.read_misses,
        "note": result.note,
    }


def _ingest_served(cfg: Any, result: CodeIngestResult) -> None:
    """The parser tier is ok on an entry the pass served in full: no budget cut or held
    model call stopped it (its record otherwise stays as it was)."""
    if (cfg.org, cfg.namespace) not in result.unserved:
        result.tier_ok(cfg, "ingest")


async def _record_tier_health(outcomes: Mapping[tuple[str, str, str], str]) -> None:
    """Each entry's fetch and ingest outcome of this pass (`tier_outcomes`) as its
    tier-health record."""
    from server.code.app.index import tier_health
    from server.code.store.index import CodeRepo

    repo = CodeRepo()
    for (org, ns, tier), error in outcomes.items():
        await tier_health.record(repo, org, ns, tier, error or None)


def selected_repos(org: str = "", namespace: str = "") -> list[Any]:
    """The repos a pass covers: all configured repos, or just the addressed
    one. An addressed identity that is NOT configured selects nothing — a
    namespace only gets indexed when an operator put it in the config."""
    from server.code.domain.index.repos import configured_repos

    repos = configured_repos()
    if org and namespace:
        repos = [c for c in repos if c.org == org and c.namespace == namespace]
    return repos


async def _run(result: CodeIngestResult, org: str = "", namespace: str = "") -> None:
    """One pass over the selected entries, in this order: every entry's new commits (the
    watermark is the cursor, written per commit) → the bootstrap slices owed → the walk
    (retiring the paths an entry's rules refuse, the queued dependents while
    reconciliation is off, the reconcile heal and the extractor re-chunk; their cursors
    are written per leg) → the repositories' Markdown files as documents
    (`repo_documents`) → the cheap post-steps (the `embedding` → `ready` flip and the
    table counts), after the last leg, or in the leader's pass in Postgres mode right
    after each entry's own last unit (`_serve`). Each loop checks the pass budget before
    starting a unit; past it the pass records where it stopped and returns a success with
    `partial: true`."""
    # A repository a person added since the last pass is
    # picked up here — the registry snapshot is what configured_repos() reads.
    from server.code.app.index.maintainers import sync_restricted_page_branches
    from server.code.app.index.repo_registry import refresh_db_repos

    budget = pass_budget()
    result.budget_s = round(budget.seconds, 1)
    await refresh_db_repos()
    inactive = await _inactive_namespaces()
    # A deleted directory row means retired — the worker must
    # not keep fetching and indexing it.
    repos = [c for c in selected_repos(org, namespace) if (c.org, c.namespace) not in inactive]
    # An org that is not active on this cell waits, watermark unmoved; a shut cell gate
    # takes no entry.
    repos = list(org_registry.taken(repos, await org_registry.work_refused(), lambda c: c.org))
    # Before any entry can be skipped below (no sandbox, an org switched off, a clone).
    await sync_restricted_page_branches(repos, exhausted=budget.exhausted)
    repos = await _without_indexed_elsewhere(repos)
    repos = _without_unsandboxed(repos, result)
    # Each phase starts at the entry the previous pass cut it
    # at (the cursor that pass left), so the entries after the cut are served
    # before the ones already served; the commit phase leaves the walk its
    # share of the budget instead of every release tree's commits taking all
    # of it, pass after pass.
    starts = cut_points(pass_context.resume_cursor())
    repos = rotate_to(repos, starts.get("commits", ""), key=cut_key)
    if not pg.enabled() or (org and namespace):
        await _serve(result, budget, repos, starts, None)
        return
    # In Postgres mode the leader's pass runs each entry under its refresh lease.
    async with _refresh_leases(repos, result) as leased:
        await _serve(result, budget, repos, starts, leased)


@contextlib.asynccontextmanager
async def _refresh_leases(
    repos: list[Any], result: CodeIngestResult
) -> AsyncIterator[dict[tuple[str, str], leases.Lease]]:
    """The refresh lease of each entry, taken without waiting and kept renewed until the
    block ends or gives it up (`_give_up`): the lease `code.refresh` takes, so this pass
    and a refresh or another process never index one entry at once. An entry another
    process holds waits for the next pass; one whose lease cannot be taken is an error of
    this pass and waits too."""
    from server.code.app.ingest import refresh_lease_name

    leased: dict[tuple[str, str], leases.Lease] = {}
    try:
        for cfg in repos:
            try:
                lease = await leases.take(
                    refresh_lease_name(cfg.org, cfg.namespace),
                    ttl_s=entry_lease_ttl_s(),
                    renew=True,
                )
            except leases.LeaseUnavailable as e:
                result.errors.append(f"{cfg.label}: refresh lease: {caller_text(e)}")
                logger.warning("code_ingest: %s: refresh lease: %s", cfg.label, e.__cause__ or e)
                pass_context.note_failure(e, cfg.namespace)
                result.tier_failed(cfg, "ingest", caller_text(e))
                continue
            if lease is None:
                logger.info("code_ingest: %s is being indexed elsewhere; skipped", cfg.label)
                continue
            leased[(cfg.org, cfg.namespace)] = lease
        # A copy: the block gives some up early, and this finally still releases every
        # lease when the block is cancelled; a second release of one is a no-op.
        yield dict(leased)
    finally:
        # Every release starts before any is awaited, so a second cancellation cannot
        # leave the later leases renewed.
        await asyncio.shield(
            asyncio.gather(*(leases.release_shielded(lease) for lease in leased.values()))
        )


def _in_order(entries: list[Any], start: str, items: Mapping[str, Any]) -> list[Any]:
    """The `items`, by their entry's `cut_key`, in the order of `entries` rotated to the
    entry `start` names. The rotation runs over every entry, so a leg cut at one this pass
    does not serve (another process holds it, it failed or owes nothing) still starts at
    the entry after it."""
    rotated = rotate_to(entries, start, key=cut_key)
    return [items[k] for c in rotated if (k := cut_key(c)) in items]


async def _serve(
    result: CodeIngestResult,
    budget: PassBudget,
    entries: list[Any],
    starts: Mapping[str, str],
    leased: dict[tuple[str, str], leases.Lease] | None,
) -> None:
    """The phases of `_run` over `entries`, given in the commit phase's order, each leg
    starting at the entry `starts` names. With `leased` (the leader's pass in Postgres
    mode), only the entries whose refresh lease the pass holds, each unit of one fenced by
    it (`entry_fenced`): once the lease is lost, the entry's writes fail and the pass goes
    on with the others. Such an entry's post-steps run as soon as its last unit ends, and
    its lease is given up then (`_give_up`), so a `code.refresh` of it waits for its own
    work alone; the post-steps count against the legs' budget for that. Without `leased`
    no refresh waits on this pass, so every entry's post-steps run after the last leg,
    outside the legs' budget."""
    held: dict[tuple[str, str], leases.Lease] = {} if leased is None else leased
    repos = [c for c in entries if leased is None or (c.org, c.namespace) in leased]
    with fencing(held):
        commit_budget = budget.phase(settings.code_ingest_walk_budget_share)
        await prefetch_mirrors(repos, result)  # One fetch per mirror
        plans: list[RepoPass] = []
        for i, cfg in enumerate(repos):
            if commit_budget.exhausted():
                result.cut(f"{cfg.namespace}:commits", cfg=cfg)
                logger.warning(
                    "code_ingest: commit phase budget (%.0f s of %.0f) reached before %d "
                    "entr%s fetched: %s — the next pass starts there",
                    commit_budget.seconds,
                    budget.seconds,
                    len(repos) - i,
                    "y" if len(repos) - i == 1 else "ies",
                    ",".join(c.namespace for c in repos[i:]),
                )
                break
            pass_context.set_namespace(cfg.namespace)  # Where a cut pass stopped
            if await customer.switched_off(cfg.org):
                # Its chunks are embedded and described: the repository waits,
                # watermark unmoved, until the org's model calls are back on.
                continue
            try:
                if await erasing.being_erased(cfg.org, cfg.namespace):
                    continue  # no work on it starts: its purge waits for the work on it
                # Its model calls are the namespace's, and when code.refresh runs the pass,
                # the caller's (its token's subject), as for any request.
                with (
                    entry_fenced(cfg.org, cfg.namespace),
                    customer.for_org(cfg.org, namespace=cfg.namespace, subject=current_caller()[0]),
                ):
                    plan = await _run_repo(cfg, result, commit_budget)
            except customer.HOLDS:
                continue  # a held call is no failure: the repository waits, watermark unmoved
            except Exception as e:
                result.errors.append(f"{cfg.label}: {type(e).__name__}: {e}")
                logger.exception("code_ingest: repo %s failed", cfg.label)
                pass_context.note_failure(e, cfg.namespace)
                result.tier_failed(cfg, "ingest", caller_text(e))
                continue
            if plan is not None:
                plans.append(plan)
        planned = {(p.cfg.org, p.cfg.namespace) for p in plans}
        for org, ns in [k for k in held if k not in planned]:
            await _give_up(org, ns, result, held)
        await ingest_round_robin(plans, result, commit_budget)
        legs = (
            ("bootstrap", _bootstrap_leg, [p for p in plans if p.bootstrap]),
            ("walk", _walk_leg, [p for p in plans if p.walk]),
            ("documents", _documents_leg, [p for p in plans if p.documents]),
        )
        # The leg after which each entry has no unit left, '' for none after its commits.
        last_leg = {(p.cfg.org, p.cfg.namespace): "" for p in plans}
        for leg, _, owing in legs:
            last_leg.update({(p.cfg.org, p.cfg.namespace): leg for p in owing})
        finished: set[tuple[str, str]] = set()

        async def finish_leased(plan: RepoPass, leg: str) -> None:
            key = (plan.cfg.org, plan.cfg.namespace)
            if key in held and last_leg[key] == leg:
                await _finish(plan, result, held)
                finished.add(key)

        for plan in plans:
            await finish_leased(plan, "")
        for leg, run, owing in legs:
            ordered = _in_order(entries, starts.get(leg, ""), {cut_key(p.cfg): p for p in owing})
            await _run_leg(result, budget, ordered, leg, run, finish_leased)
        # The rest: every entry without a lease, and a leased one a budget cut left a leg.
        for plan in plans:
            if (plan.cfg.org, plan.cfg.namespace) not in finished:
                await _finish(plan, result, held)
    result.elapsed_s = round(budget.elapsed(), 1)
    if result.partial:
        pass_context.set_cursor(result.resume)


async def _finish(
    plan: RepoPass, result: CodeIngestResult, held: dict[tuple[str, str], leases.Lease]
) -> None:
    """The entry's post-steps, then its lease, when the pass holds one, given up
    (`_give_up`)."""
    pass_context.set_namespace(plan.cfg.namespace)
    with entry_fenced(plan.cfg.org, plan.cfg.namespace):
        await _post_steps(plan, result)
    _ingest_served(plan.cfg, result)
    await _give_up(plan.cfg.org, plan.cfg.namespace, result, held)


async def _give_up(
    org: str, ns: str, result: CodeIngestResult, held: dict[tuple[str, str], leases.Lease]
) -> None:
    """When the pass holds the entry's lease: its tier outcomes of this pass recorded under
    that lease and taken out of `result`, then the lease given up. A lost lease refuses the
    record, as a refresh may have run the entry and recorded its own since; the end of the
    pass records only the entries without a lease."""
    if (org, ns) not in held:
        return
    mine = [key for key in result.tier_outcomes if key[:2] == (org, ns)]
    outcomes = {key: result.tier_outcomes.pop(key) for key in mine}
    with entry_fenced(org, ns):
        await _record_tier_health(outcomes)
    await leases.release_shielded(held.pop((org, ns)))


async def _run_leg(
    result: CodeIngestResult,
    budget: PassBudget,
    plans: list[RepoPass],
    leg: str,
    run: Any,
    after: Callable[[RepoPass, str], Awaitable[None]] | None = None,
) -> None:
    """One leg over the entries that owe it, the budget checked before each;
    an entry's failure is recorded, never fatal. `after(plan, leg)` follows each entry's
    turn, whatever its outcome."""
    for i, plan in enumerate(plans):
        if budget.exhausted():
            for unserved in plans[i:]:
                result.cut(f"{unserved.cfg.namespace}:{leg}", cfg=unserved.cfg)
            logger.warning(
                "code_ingest: pass budget (%.0f s) reached before the %s of %d entr%s: %s — "
                "the next pass continues there",
                budget.seconds,
                leg,
                len(plans) - i,
                "y" if len(plans) - i == 1 else "ies",
                ",".join(p.cfg.namespace for p in plans[i:]),
            )
            return
        pass_context.set_namespace(plan.cfg.namespace)
        set_worker_identity("code_ingest", org=plan.cfg.org, namespace=plan.cfg.namespace)
        try:
            with (
                entry_fenced(plan.cfg.org, plan.cfg.namespace),
                customer.for_org(
                    plan.cfg.org, namespace=plan.cfg.namespace, subject=current_caller()[0]
                ),
            ):
                await run(plan, result, budget)
        except customer.HOLDS:
            # a held call is no failure: the leg runs once the org is back
            result.held(plan.cfg)
        except Exception as e:
            result.errors.append(f"{plan.cfg.label}: {leg}: {type(e).__name__}: {e}")
            logger.exception("code_ingest: %s of %s failed", leg, plan.cfg.label)
            pass_context.note_failure(e, f"{plan.cfg.namespace}:{leg}")
            result.tier_failed(plan.cfg, "ingest", f"{leg}: {caller_text(e)}")
        if after is not None:
            await after(plan, leg)


async def _bootstrap_leg(plan: RepoPass, result: CodeIngestResult, budget: PassBudget) -> None:
    """The first index is built a slice per pass with a cursor; the slice's
    rounds stop starting at the budget."""
    from server.code.app.index.bootstrap import CURSOR_KEY, index_slice

    cursor = await plan.repo.get_state(plan.cfg.org, plan.cfg.namespace, CURSOR_KEY)
    before = int(cursor) if str(cursor).isdigit() else 0
    with git_text_source(plan.cfg.git_dir, plan.head):
        progress = await index_slice(plan.cfg, plan.repo, plan.head, stop_after=budget.stop_after)
    done = int(progress.get("done") or 0)
    total = int(progress.get("total") or 0)
    planned = min(int(settings.code_bootstrap_files_per_pass), max(0, total - before))
    result.files_planned += planned
    result.files_done += max(0, done - before)
    result.bootstrap_files += max(0, done - before)
    if progress.get("partial"):
        result.cut(f"{plan.cfg.namespace}:bootstrap@{done}/{progress.get('total')}", cfg=plan.cfg)
    result.note = f"bootstrap {progress['stage']}: {progress['done']}/{progress['total']}"


async def _walk_leg(plan: RepoPass, result: CodeIngestResult, budget: PassBudget) -> None:
    result.namespaces_walked += 1
    with git_text_source(plan.cfg.git_dir, plan.head):
        await _steady_state(plan.repo, plan.cfg, plan.head, result, budget=budget)


async def _documents_leg(plan: RepoPass, result: CodeIngestResult, budget: PassBudget) -> None:
    """The repository's Markdown files as documents, for an entry that holds the option."""
    from server.code.app.index import repo_documents

    await repo_documents.run(plan.cfg, plan.repo, plan.head, budget, result)


async def _post_steps(plan: RepoPass, result: CodeIngestResult) -> None:
    """Seconds per entry, after the entry's cursors of the pass are written so a cut
    pass never loses them (`_serve` says when): the lags the pass left behind
    (`tier_lags`), the change-driven table counts for an entry whose commits moved rows
    this pass, where the head now sits in the merged-PR ledger (`history_bound`), and the
    `embedding` → `ready` flip for a self-service entry whose first index exists."""
    await tier_lags.publish(plan.repo, plan.cfg, plan.head)
    if plan.commits:
        # The pass that moved the rows publishes their counts,
        # so the Repositories page reads a point instead of seven FINAL scans.
        try:
            await plan.repo.refresh_table_counts(plan.cfg.org, plan.cfg.namespace)
        except Exception as e:  # noqa: BLE001 — never fail a pass over a cache row
            result.errors.append(f"{plan.cfg.label}: table_counts: {type(e).__name__}: {e}")
        # The same pass publishes the coverage the
        # Repositories page shows, so a health open reads a point instead of
        # FINAL aggregates over the index while it builds.
        try:
            await plan.repo.refresh_coverage(plan.cfg.org, plan.cfg.namespace)
        except Exception as e:  # noqa: BLE001 — never fail a pass over a cache row
            result.errors.append(f"{plan.cfg.label}: coverage: {type(e).__name__}: {e}")
    await history_bound.publish(plan.cfg, plan.repo)
    if not (plan.self_service and plan.walk):
        return
    from server.code.app.index.bootstrap import maybe_finish_embedding

    try:
        stage = await maybe_finish_embedding(plan.cfg, plan.repo)
    except Exception as e:  # noqa: BLE001 — the card keeps its last stage
        result.errors.append(f"{plan.cfg.label}: ready flip: {type(e).__name__}: {e}")
        return
    if stage:
        result.note = f"bootstrap {stage}"


async def _without_indexed_elsewhere(repos: list[Any]) -> list[Any]:
    """`repos` less the entries another Loom instance indexes: the pass fetches and walks
    none of them. Each gets its directory row here, so that roles can be granted on its
    namespace before an index of it arrives, and drops the fetch record left from a
    time this deployment indexed it (no pass runs that tier again). One being erased
    gets neither."""
    from server.code.app.index import tier_health
    from server.code.app.index.registry import ensure_registered
    from server.code.domain.index.repos import externally_indexed
    from server.code.store.index import CodeRepo

    kept: list[Any] = []
    for cfg in repos:
        if not externally_indexed(cfg):
            kept.append(cfg)
        elif not await erasing.being_erased(cfg.org, cfg.namespace):
            await ensure_registered(cfg)
            await tier_health.forget(CodeRepo(), cfg.org, cfg.namespace, ("fetch",))
    return kept


def _without_unsandboxed(repos: list[Any], result: CodeIngestResult) -> list[Any]:
    """`repos` less the self-registered entries a host without the sandbox must
    not clone or fetch (`compiler_tier.unsandboxed_skip`); each one skipped is
    named on the pass note. The pass runs git and the parser on an entry, never
    its build or a dependency install, so it asks as a `git_only` caller."""
    from server.code.app.index.compiler_tier import unsandboxed_skip

    kept: list[Any] = []
    for cfg in repos:
        if reason := unsandboxed_skip(cfg, "code_ingest", git_only=True):
            result.note = f"{cfg.namespace}: {reason}"
        else:
            kept.append(cfg)
    return kept


async def _inactive_namespaces() -> set[tuple[str, str]]:
    """(org, namespace) of configured code entries whose directory row says
    active = false. Fail-open (empty) when the directory cannot be read."""
    from server.code.domain.index.repos import configured_repos
    from server.core.ch import get_client

    keys = [(c.org, c.namespace) for c in configured_repos()]
    if not keys:
        return set()
    try:
        rows = await get_client().query_all(
            """
            SELECT org, namespace FROM loom.namespaces FINAL
            WHERE (org, namespace) IN {keys:Array(Tuple(String, String))} AND active = false
            """,
            params={"keys": keys},
        )
    except Exception:  # noqa: BLE001 — a directory outage must not stop indexing
        return set()
    return {(str(r["org"]), str(r["namespace"])) for r in rows}


async def _run_repo(
    cfg: Any,
    result: CodeIngestResult,
    budget: PassBudget | None = None,
) -> RepoPass | None:
    """Loop one for one entry: the mirror, the head, the watermark and the
    new commits (each written to the watermark as it lands). Returns what the
    later legs need, or None when nothing more is owed this pass."""
    import os

    from server.code.app.index import gitrepo
    from server.code.store.index import CodeRepo

    org, ns = cfg.org, cfg.namespace
    git_dir = cfg.git_dir
    # Provider spans (llm.code_describe, embed.*) created below read this to
    # carry loom.org/namespace/operation — without it they would be nameless
    # root traces in Langfuse and unattributable in ClickStack.
    set_worker_identity("code_ingest", org=org, namespace=ns)

    self_service = cfg.source == "registry"
    repo = CodeRepo()
    if not await asyncio.to_thread(os.path.isdir, git_dir):
        if not cfg.git_remote:
            result.note = f"git dir {git_dir} missing and the entry names no remote"
            return None
        # The mirror is a cache of the remote: a new host (or a moved deployment)
        # clones it again, in the background, so the pass goes on to the next entry.
        from server.code.app.index.bootstrap import clone_in_background

        present, failed = await clone_in_background(cfg, repo)
        if failed:
            result.errors.append(f"{cfg.label}: clone failed (retrying): {failed}")
            result.tier_failed(cfg, "fetch", f"clone {cfg.git_remote}: {failed}")
        if not present:
            result.note = f"{cfg.label}: cloning into {git_dir}"
            return None

    # Directory row so the namespace shows up (kind=code) in the dashboard. Once per
    # process per repo; failures are logged, never fatal.
    from server.code.app.index.bootstrap import restrict_if_restricted
    from server.code.app.index.registry import ensure_registered

    await ensure_registered(cfg)
    # Every pass, not once per process: a mirror an older build cloned, or one whose
    # mode was changed by hand, is set to `repo_dir_mode` once the entry is restricted.
    await restrict_if_restricted(cfg)

    if not await fetch_entry(cfg, git_dir, repo, result):
        return None  # watermark unmoved; supervisor backoff handles cadence

    head = await gitrepo.head_sha(git_dir, cfg.git_branch)
    # The clone's tip is published beside the
    # watermark, so code.repos / code.index_status read a row instead of
    # running `git rev-parse` per repository on every cold open. Soft: a pass
    # never fails on this row.
    await _publish_clone_head(repo, org, ns, head, cfg.git_branch)
    # Each watermark is counted against the tip just fetched, and again in `_post_steps`.
    await tier_lags.publish(repo, cfg, head)
    state = await repo.get_states(org, ns, ["git_head", REPO_DOCUMENTS_KEY])
    watermark = state.get("git_head", "")
    result.head = head
    plan = RepoPass(
        cfg,
        repo,
        head,
        watermark,
        self_service,
        walk=bool(watermark),
        documents=bool(state.get(REPO_DOCUMENTS_KEY)),
    )
    if not watermark:
        if self_service:
            # The first index is built a slice per pass, with a
            # cursor so a restart resumes where it stopped — in its own leg
            # after every entry's commits.
            plan.bootstrap = True
            return plan
        result.note = "no git_head watermark — run `loom code backfill` first"
        return None
    if watermark == head:
        return plan  # nothing new; the walk is still owed

    commits = await gitrepo.commits_between(
        git_dir, watermark, head, settings.code_ingest_max_commits_per_pass
    )
    if not commits:
        # Watermark not an ancestor (force-push / branch swap): reset to head
        # and let operators re-backfill if needed, loudly.
        logger.warning(
            "code_ingest: watermark %s not an ancestor of %s — advancing "
            "without indexing; re-run backfill to heal",
            watermark[:12],
            head[:12],
        )
        await repo.set_state(org, ns, "git_head", head, detail="watermark reset")
        result.note = "watermark reset (non-ancestor)"
        return plan
    plan.pending = commits  # Ingested round-robin across entries
    return plan


async def _steady_state(
    repo: Any,
    cfg: Any,
    head: str,
    result: CodeIngestResult,
    *,
    budget: PassBudget | None = None,
) -> None:
    """The walk every pass owes an entry whose first index exists: retiring the
    paths its rules refuse, the queued dependents while reconciliation is off
    (`_drain_pending_unscheduled`), the reconcile heal, then the extractor re-chunk,
    each in rounds that stop starting at the pass budget. The `embedding` → `ready` flip
    runs after the cursors, in `_post_steps`."""
    for step in (_retire_refused, _drain_pending_unscheduled, _maybe_reconcile):
        await step(repo, cfg, head, result, budget=budget)
        if budget is not None and budget.exhausted():
            result.cut(f"{cfg.namespace}:rechunk", cfg=cfg)
            return
    await _maybe_rechunk(repo, cfg, head, result, budget=budget)


# (path, blob) pairs a backfill found unindexable, kept in the reconcile state so the
# next measure skips them; the newest win when a namespace has more.
_UNINDEXABLE_KEPT = 2000


async def _scope_of(cfg: Any, head: str) -> Any:
    """The entry's scope as a path predicate: under a configured prefix and not
    refused by the path layers of its denylist (content rules need the bytes). A path
    refused only as generated is in scope, as ingest keeps its declarations."""
    from server.code.app.index import gitrepo
    from server.code.app.index.denylist import load_denylist, takes_path

    denylist = await load_denylist(cfg, head, gitrepo.show_file)
    return lambda path: takes_path(cfg.path_prefixes, denylist, path, declared=True)


async def _tombstone_gone(
    repo: Any, cfg: Any, head: str, paths: list[str]
) -> list[FileIngestStats]:
    """Tombstone paths the head no longer indexes and record each successful write."""
    if not paths:
        return []
    from server.code.app.index.ingest import tombstone_file
    from server.embedding.embedder import get_embedder

    done: list[FileIngestStats] = []
    evidence: set[RetiredRow] = set()
    for path in paths:
        try:
            with capture_repair(cfg.org, cfg.namespace) as retired:
                done.append(
                    await tombstone_file(
                        repo,
                        cfg.org,
                        cfg.namespace,
                        path=path,
                        embedding_model=get_embedder().model_name,
                    )
                )
            evidence.update(retired)
        except Exception as e:  # noqa: BLE001 — one bad path must not stop the pass
            logger.warning("code_ingest: reconcile tombstone %s failed: %s", path, e)
    if evidence:
        await repo.set_repair_done(cfg.org, cfg.namespace, head, evidence)
    return done


# The state key holding where the retirement scan resumes: the path the page it stopped on
# starts after ('' is the first page, and no scan in progress).
_RETIRE_SCAN_KEY = "retire_scan_after"
# The state key holding when the last scan reached the last path (epoch seconds).
_RETIRE_DONE_KEY = "retire_scan_done_at"


async def _settle_retired_dependents(
    repo: Any,
    cfg: Any,
    head: str,
    owed: dict[str, Any],
    result: CodeIngestResult,
    budget: PassBudget | None,
    keep: Any,
    after: str,
) -> bool:
    """The dependents step of the retirement scan; False when it failed and the scan
    stops for this pass. A held model call stops it: the owed record stays in storage,
    `keep` saves `after`, the position of the page the scan was on, and the hold is
    raised so the repository waits. Any other failure, including the read of the
    current symbol keys, is recorded here in `result.errors`, leaves the record in
    storage for the next pass, and saves `after` as a hold does."""
    from server.code.app.index.reconcile import resolve_owed_dependents

    try:
        await resolve_owed_dependents(
            repo,
            cfg,
            head,
            owed,
            result=result,
            stop_after=budget.stop_after if budget is not None else None,
            reraise=True,
        )
    except customer.HOLDS:
        await keep(after)
        raise
    except Exception as e:  # noqa: BLE001 — recorded here; the record stays
        result.errors.append(
            f"{cfg.label}: retire: dependents: {type(e).__name__}: {caller_text(e)}"
        )
        logger.warning("code_ingest: retirement dependents failed for %s: %s", cfg.label, e)
        await keep(after)
        return False
    return True


def _report_retired(result: CodeIngestResult, cfg: Any, done: int, batch: int) -> None:
    """Log a retirement batch; its failed tombstones go into the pass's errors."""
    logger.info(
        "code_ingest: %s: retired %d of %d paths the entry's rules refuse", cfg.label, done, batch
    )
    if done < batch:
        result.errors.append(f"{cfg.label}: retire: {batch - done} of {batch} tombstones failed")


def _retire_scan_due(after: str, done_at: str) -> bool:
    """A scan in progress resumes on the next pass; a new one starts once per
    `code_reconcile_interval_seconds`, so a settled namespace is read once an hour."""
    return bool(after) or (
        time.time() - float(done_at or 0) >= settings.code_reconcile_interval_seconds
    )


async def _retire_spent(
    budget: PassBudget | None,
    keep: Any,
    position: str,
    result: CodeIngestResult,
    cfg: Any,
    where: str,
) -> bool:
    """True when the pass budget is spent: the scan saves `position` and cuts the walk."""
    if budget is None or not budget.exhausted():
        return False
    await keep(position)
    result.cut(f"{cfg.namespace}:{where}", cfg=cfg)
    return True


async def _retire_refused(
    repo: Any,
    cfg: Any,
    head: str,
    result: CodeIngestResult,
    *,
    budget: PassBudget | None = None,
) -> None:
    """Tombstone the live paths the entry's rules refuse, on every pass and whatever
    `code_reconcile_enabled` says: a worker of an earlier build indexes under the rules
    it can read, and no later commit need touch what it wrote. It reads the rules at
    `head` and the file rows in ordered pages of `path` (`code_reconcile_heal_per_pass`
    rows), and walks no commits. A pass retires at most that many paths, in one batch a
    page. The budget is checked before each page and each batch. When the budget runs
    out, or a batch brings the pass to that cap or is cut short by it (refused paths
    left on the page), the retirement stops for this pass: the position is saved in the
    namespace's state (`_RETIRE_SCAN_KEY`) and the next pass resumes there. The owed
    record and both marks come from one read of the namespace's state. A scan that
    reaches the last path starts again from the first once
    `code_reconcile_interval_seconds` has passed (`_RETIRE_DONE_KEY`). A tombstone that
    fails is recorded in `result.errors`, and its path, still live and refused, is
    retried by the next scan; it does not count toward the cap, so failing paths
    cannot hold the scan at their page. Dependents are recorded before each batch is
    written, as the reconcile records them. A pass that stopped after the last tombstone
    and before the dependents step left that record with no refused path to find, so the
    record is settled first, ahead of the scan."""
    try:
        from server.code.app.index.dependents import owed_in
        from server.code.app.index.reconcile import owe_dependents
        from server.code.domain.index.compiler_tiers import state_value

        size = max(1, int(settings.code_reconcile_heal_per_pass))
        # One read: the owed record and the scan's two marks are rows of the same state
        state = await repo.all_state(cfg.org, cfg.namespace)
        owed = owed_in(state)
        saved = after = state_value(state, _RETIRE_SCAN_KEY)
        due = _retire_scan_due(after, state_value(state, _RETIRE_DONE_KEY))
        if not due and not owed:
            return
        retired = 0

        async def keep(position: str) -> None:
            nonlocal saved
            if position != saved:
                await repo.set_state(cfg.org, cfg.namespace, _RETIRE_SCAN_KEY, position)
                saved = position

        if owed:
            if await _retire_spent(budget, keep, after, result, cfg, f"retire@0/{len(owed)}"):
                return
            if not await _settle_retired_dependents(
                repo, cfg, head, owed, result, budget, keep, after
            ):
                return
            owed = {}
        if not due:
            return
        in_scope = await _scope_of(cfg, head)
        while True:
            if await _retire_spent(budget, keep, after, result, cfg, "retire@scan"):
                return
            page = await repo.live_paths_page(cfg.org, cfg.namespace, after, size)
            refused = [str(p) for p in page if not in_scope(str(p))]
            batch = refused[: size - retired]
            if batch:
                if await _retire_spent(budget, keep, after, result, cfg, f"retire@0/{len(batch)}"):
                    return
                await owe_dependents(repo, cfg, owed, batch)
                done = await _tombstone_gone(repo, cfg, head, batch)
                _report_retired(result, cfg, len(done), len(batch))
                if not await _settle_retired_dependents(
                    repo, cfg, head, owed, result, budget, keep, after
                ):
                    return
                owed = {}
                retired += len(done)
                if retired >= size or len(batch) < len(refused):
                    # At most `size` paths a pass, and a batch the cap cut short leaves
                    # refused paths on the page: the next pass reads this page again, and
                    # the paths retired here have left it.
                    await keep(after)
                    return
            if len(page) < size:
                await keep("")
                await repo.set_state(
                    cfg.org, cfg.namespace, _RETIRE_DONE_KEY, str(int(time.time()))
                )
                return
            after = str(page[-1])
    except customer.HOLDS:
        raise  # the dependents step re-ingests: the repository waits
    except Exception as e:
        result.errors.append(f"{cfg.label}: retire: {type(e).__name__}: {caller_text(e)}")
        logger.exception("code_ingest: retiring refused paths failed for %s", cfg.label)
        result.tier_failed(cfg, "ingest", f"retire: {caller_text(e)}")


async def _drain_pending_unscheduled(
    repo: Any,
    cfg: Any,
    head: str,
    result: CodeIngestResult,
    *,
    budget: PassBudget | None = None,
) -> None:
    """Drain the queued dependents (`dependents_pending`) when scheduled reconciliation
    is off, as `_drain_dependents` does inside the reconcile: with it off the reconcile
    never runs, and the retirement's overflow and what a stopped pass left would wait
    for ever. With it on, the reconcile drains the queue and this step leaves it. A spent
    budget leaves the queue and cuts the walk at the retirement."""
    if settings.code_reconcile_enabled or not settings.code_ingest_dependents_enabled:
        return
    try:
        from server.code.app.index.dependents import read_pending

        queued, _detail = await read_pending(repo, cfg.org, cfg.namespace)
        if not queued:
            return
        if budget is not None and budget.exhausted():
            result.cut(f"{cfg.namespace}:retire@pending/{len(queued)}", cfg=cfg)
            return
        await _drain_dependents(repo, cfg, head, None, result, budget)
    except customer.HOLDS:
        raise  # the drain re-ingests: the repository waits
    except Exception as e:
        result.errors.append(f"{cfg.label}: pending: {type(e).__name__}: {caller_text(e)}")
        logger.exception("code_ingest: draining dependents failed for %s", cfg.label)
        result.tier_failed(cfg, "ingest", f"pending: {caller_text(e)}")


async def _drain_dependents(
    repo: Any,
    cfg: Any,
    head: str,
    found: Any,
    result: CodeIngestResult,
    budget: PassBudget | None,
) -> tuple[Any, int]:
    """Re-extract the queued dependents (`dependents_pending`) inside the reconcile's
    heal budget, ahead of its heal (`found`, the reconcile's measure; None outside a
    reconcile, which owes nothing). While paths are stale, missing or gone, the heal
    keeps what it owes, up to `code_reconcile_heal_reserve_share` of the budget, and the
    drain takes the rest: the heal's own dependents overflow into that queue, so a drain
    that could take the whole budget would hold the next heals at zero for as many
    reconciles as the queue is long. Returns the drain (None when dependents are off)
    and the budget left for the heal, backfill and tombstones."""
    heal_budget = int(settings.code_reconcile_heal_per_pass)
    if not settings.code_ingest_dependents_enabled:
        return None, heal_budget
    from server.code.app.index.reconcile import drain_dependents_pending
    from server.embedding.embedder import get_embedder

    owed = 0
    if found is not None:
        owed = found.stale_count + len(found.missing) + len(getattr(found, "gone", ()) or ())
    drained = await drain_dependents_pending(
        repo,
        cfg,
        head,
        budget=heal_budget
        - min(owed, int(heal_budget * settings.code_reconcile_heal_reserve_share)),
        embedding_model=get_embedder().model_name,
        stop_after=budget.stop_after if budget is not None else None,
    )
    result.dependents_drained += drained.files
    return drained, max(0, heal_budget - drained.files)


async def _backfill_missing(
    repo: Any,
    cfg: Any,
    head: str,
    found: Any,
    unindexable: dict[str, str],
    budget: PassBudget | None,
    *,
    left: int,
) -> tuple[Any, dict[str, str], dict[str, str]]:
    """A path in scope the index has no row for (the prefix list widened, or the walk
    never reached it) is ingested at head inside what is `left` of the heal budget.
    Returns the heal, the paths ingest refused, and the refusals to keep."""
    from server.code.app.index.reconcile import backfill_missing
    from server.embedding.embedder import get_embedder

    backfilled, refused = await backfill_missing(
        repo,
        cfg,
        head,
        found.missing,
        limit=max(0, left),
        embedder=get_embedder(),
        stop_after=budget.stop_after if budget is not None else None,
    )
    kept = dict(list({**unindexable, **refused}.items())[-_UNINDEXABLE_KEPT:])
    return backfilled, refused, kept


def _owed_after_backfill(
    found: Any,
    backfilled: Any,
    refused: dict[str, str],
    kept: dict[str, str],
    prior: dict[str, str],
) -> int:
    """What the next reconcile of this commit will measure as missing.

    Only files the backfill indexed and refusals the cache still records were
    answered: untried, failed, cancelled and dropped refusals stay owed, as do
    prior-cache paths the cap evicted that are still at head, in scope and without a
    row, as the next measure excludes paths with a row. The eviction check walks the
    prior cache, at most 2,000 entries, so an empty cache costs no scope calls.
    A path whose blob read answered missing (`HealResult.no_source_paths`) is neither
    indexed nor a refusal: `refused` leaves it out, so `files - len(refused)` is the
    indexed count without treating cancelled, failed or unreadable peers as indexed, and
    the path stays owed.
    """
    tree = getattr(found, "tree", {})
    in_scope = getattr(found, "in_scope", None) or (lambda _p: True)
    indexed_rows: set[str] = getattr(found, "indexed", set())
    # The prior cache is at most 2,000 entries and is usually empty; iterating it
    # bounds the second scope scan to the paths the cap could have evicted.
    evicted = sum(
        1
        for p, b in prior.items()
        if kept.get(p) != b and tree.get(p) == b and p not in indexed_rows and in_scope(p)
    )
    if backfilled is None:
        return len(found.missing) + evicted
    indexed = int(backfilled.files - len(refused))
    recorded = sum(1 for p in refused if p in kept)
    return max(0, len(found.missing) - (indexed + recorded)) + evicted


async def _maybe_reconcile(
    repo: Any,
    cfg: Any,
    head: str,
    result: CodeIngestResult,
    *,
    budget: PassBudget | None = None,
) -> None:
    """Once per `code_reconcile_interval_seconds` per namespace: measure the
    paths whose chunks predate their last change and heal a bounded batch.
    The count lands in code_index_state (key `reconcile`, value = stale
    count, detail = JSON) so the `loom.code.entries_with_stale_files` gauge
    reads it without re-running git. Failures are logged, never fatal to the
    pass."""
    import json

    if not settings.code_reconcile_enabled:
        return
    try:
        prev = await repo.all_state(cfg.org, cfg.namespace)
        last = prev.get("reconcile") or {}
        detail = {}
        try:
            detail = json.loads(str(last.get("detail") or "{}"))
        except ValueError:
            detail = {}
        if time.time() - float(detail.get("at") or 0) < settings.code_reconcile_interval_seconds:
            return
        from server.code.app.index.dependents import read_owed
        from server.code.app.index.reconcile import (
            find_stale_paths,
            heal,
            owe_dependents,
            resolve_owed_dependents,
        )
        from server.embedding.embedder import get_embedder

        prior = detail.get("unindexable") or {}
        owed = await read_owed(repo, cfg.org, cfg.namespace)
        found = await find_stale_paths(
            repo,
            cfg.git_dir,
            cfg.org,
            cfg.namespace,
            head,
            max_commits=settings.code_reconcile_max_commits,
            in_scope=await _scope_of(cfg, head),
            unindexable=prior,
        )
        drained, heal_budget = await _drain_dependents(repo, cfg, head, found, result, budget)
        healed = None
        if found.stale and heal_budget:
            result.files_planned += len(found.stale[:heal_budget])
            await owe_dependents(repo, cfg, owed, found.stale[:heal_budget])
            healed = await heal(
                repo,
                cfg,
                head,
                found.stale[:heal_budget],
                embedder=get_embedder(),
                stop_after=budget.stop_after if budget is not None else None,
            )
            result.files_done += int(getattr(healed, "attempted", healed.files) or 0)
            result.read_hits += int(getattr(healed, "read_hits", 0) or 0)
            result.read_misses += int(getattr(healed, "read_misses", 0) or 0)
            if getattr(healed, "partial", False):
                result.cut(
                    f"{cfg.namespace}:heal@{healed.attempted}/{len(found.stale[:heal_budget])}",
                    cfg=cfg,
                )
        left = heal_budget - (healed.files if healed else 0)
        await owe_dependents(repo, cfg, owed, list(found.missing)[: max(0, left)])
        backfilled, refused, kept = await _backfill_missing(
            repo, cfg, head, found, prior, budget, left=left
        )
        # An indexed path the head tree no longer has can never
        # be healed (show_file returns None on every pass); tombstone it like the commit walk
        # would have, inside the same budget.
        gone_paths = list(getattr(found, "gone", ()) or ())
        gone_budget = max(0, left - (backfilled.files if backfilled else 0))
        await owe_dependents(repo, cfg, owed, gone_paths[:gone_budget])
        gone_stats = await _tombstone_gone(repo, cfg, head, gone_paths[:gone_budget])
        deps = await resolve_owed_dependents(
            repo,
            cfg,
            head,
            owed,
            result=result,
            stop_after=budget.stop_after if budget is not None else None,
        )
        remaining = found.stale_count - (healed.files if healed else 0)
        await repo.set_state(
            cfg.org,
            cfg.namespace,
            "reconcile",
            str(max(0, remaining)),
            detail=json.dumps(
                {
                    "at": int(time.time()),
                    "head": head[:12],
                    "paths": found.paths_total,
                    "commits": found.commits_distinct,
                    "checked": found.commits_checked,
                    "failed": found.commits_failed,
                    "stale": found.stale_count,
                    "truncated": found.truncated,
                    "took_ms": found.took_ms,
                    "by_tree": getattr(found, "by_tree", 0),
                    "tree_ok": bool(getattr(found, "tree_ok", False)),
                    "gone": len(gone_paths),
                    "dropped": len(getattr(found, "dropped", ()) or ()),
                    "gone_tombstoned": len(gone_stats),
                    "tree_ms": getattr(found, "tree_ms", 0),
                    "healed": healed.files if healed else 0,
                    "chunks_moved": healed.chunks_moved if healed else 0,
                    "symbols_moved": healed.symbols_moved if healed else 0,
                    "heal_errors": healed.errors if healed else 0,
                    # Indexed files and refusals the cache still records are answered;
                    # untried, failed, cancelled, dropped and evicted paths stay owed.
                    "missing": _owed_after_backfill(found, backfilled, refused, kept, prior),
                    # Tracked paths whose blob read answered missing: git lists them, their
                    # bytes are not there, so the heal repaired nothing for them. Owed on
                    # its own, whatever the tree listing said (`tree_ok`).
                    "blob_missing": len(
                        {
                            *(getattr(healed, "no_source_paths", None) or ()),
                            *(getattr(backfilled, "no_source_paths", None) or ()),
                        }
                    ),
                    "backfilled": backfilled.files - len(refused) if backfilled else 0,
                    "unindexable": kept,
                    "dependents_drained": drained.files if drained else 0,
                    "dependents_pending": (
                        deps.pending_total
                        if deps is not None and deps.enqueued
                        else (drained.remaining if drained else 0)
                    ),
                }
            ),
        )
        result.reconciled = found.stale_count
        result.healed = healed.files if healed else 0
        if found.stale_count:
            logger.warning(
                "code_ingest: reconcile %s: %d of %d paths stale (%d distinct commits, "
                "truncated=%s), healed %d",
                cfg.label,
                found.stale_count,
                found.paths_total,
                found.commits_distinct,
                found.truncated,
                healed.files if healed else 0,
            )
    except customer.HOLDS:
        raise  # the reconcile re-ingests through the embedder: the repository waits
    except Exception as e:
        result.errors.append(f"{cfg.label}: reconcile: {type(e).__name__}: {e}")
        logger.exception("code_ingest: reconcile failed for %s", cfg.label)
        result.tier_failed(cfg, "ingest", f"reconcile: {caller_text(e)}")


def _stage_plan(
    value: str,
    detail: dict[str, Any],
    recorded: dict[str, str],
    current: str,
    current_stages: dict[str, str],
) -> tuple[str, frozenset[str], dict[str, Any]]:
    """Pure: what this pass does about the extractor stamps.

    Returns (action, stages, detail): action is `first` (no record yet:
    record, do not heal), `converged` (nothing), or `heal` with the stages
    to run and the progress detail to continue from — reset to cursor 0 when
    `target` is not the running stamp. A stage with no recorded key (one
    added after the keys were recorded, or the crash window between the two
    completion writes) counts as moved, so the heal is scoped to it plus
    whatever else moved; a combined move that no stage explains heals every
    stage."""
    from server.code.domain.extract.extractor_stamp import STAGES, heal_stages, moved_stages

    if not value:
        return "first", frozenset(), {}
    target = str(detail.get("target") or "")
    if value == current and not target:
        stale = moved_stages(recorded, current_stages)
        if not stale:
            return "converged", frozenset(), {}
        # the combined value agrees but a stage key does not (a stage added
        # after the keys were recorded, or the crash window between the two
        # completion writes): heal exactly those stages
        return "heal", stale, {"target": current, "cursor": 0, "stages": sorted(stale)}
    if target != current:
        # first divergence, or the extractor moved again mid-migration
        moved = moved_stages(recorded, current_stages)
        detail = {"target": current, "cursor": 0, "stages": sorted(moved or STAGES)}
    return "heal", heal_stages(detail), detail


async def _record_stage_stamps(
    repo: Any,
    cfg: Any,
    current_stages: dict[str, str],
    recorded: dict[str, str],
    reason: str,
) -> None:
    """Write every stage key at the running stamps, `detail[reason] = True`."""
    import json

    from server.code.domain.extract.extractor_stamp import STAGES

    now = int(time.time())
    for s in STAGES:
        await repo.set_state(
            cfg.org,
            cfg.namespace,
            f"extractor_stamp_{s}",
            current_stages[s],
            detail=json.dumps({"at": now, "from": recorded.get(s, ""), reason: True}),
        )


def _heal_languages(
    detail: dict[str, Any],
    recorded: Mapping[str, str],
    current: Mapping[str, str],
) -> frozenset[str]:
    """The language families this heal re-derives. A heal in
    progress keeps the families it started with (`detail["languages"]`); a
    fresh one takes the families whose stamp moved; a namespace with no
    family record heals every family, as does a move no family explains."""
    from server.code.domain.extract.extractor_stamp import (
        LANGUAGE_FAMILIES,
        heal_families,
        moved_languages,
    )

    kept = detail.get("languages")
    if isinstance(kept, list) and kept:
        return heal_families(kept)
    if not any(recorded.get(lang) for lang in LANGUAGE_FAMILIES):
        return frozenset(LANGUAGE_FAMILIES)
    moved = moved_languages(recorded, current)
    return moved or frozenset(LANGUAGE_FAMILIES)


def _scope_paths(paths: list[str], langs: frozenset[str]) -> list[str]:
    """The live paths whose family is in `langs` (every path when all are)."""
    from server.code.domain.extract.extractor_stamp import (
        LANGUAGE_FAMILIES,
        language_family_of_path,
    )

    if langs >= frozenset(LANGUAGE_FAMILIES):
        return paths
    return [p for p in paths if language_family_of_path(p) in langs]


async def _record_language_stamps(
    repo: Any,
    cfg: Any,
    current: Mapping[str, str],
    recorded: Mapping[str, str],
    reason: str,
) -> None:
    """Write every family key at the running stamps."""
    import json

    from server.code.domain.extract.extractor_stamp import LANGUAGE_FAMILIES

    now = int(time.time())
    for lang in LANGUAGE_FAMILIES:
        await repo.set_state(
            cfg.org,
            cfg.namespace,
            f"extractor_stamp_lang_{lang}",
            current[lang],
            detail=json.dumps({"at": now, "from": recorded.get(lang, ""), reason: True}),
        )


# The stages a re-chunk that re-derived symbols walks again, over the same paths from the
# first: each file's edges and guards resolved against the name table as its batch found
# it, so a caller that sorts before a definition the walk added or removed resolved
# against the table from before that change.
_EDGE_WALK = frozenset({"edge", "guard"})


async def _end_walk(
    repo: Any,
    cfg: Any,
    value: str,
    current: str,
    current_stages: dict[str, str],
    recorded: dict[str, str],
    current_langs: Mapping[str, str],
    recorded_langs: Mapping[str, str],
    progress: dict[str, Any],
    total: int,
) -> None:
    """A re-chunk walk reached its last path. A walk that re-derived symbols starts the
    edge walk over the same files and leaves every stage key at its recorded stamp, so a
    stamp that moves again re-plans from the stamps the namespace last converged on;
    `code.impact` reads the symbols as current from the walk's stages. Any other walk
    completes the stamp and the keys."""
    import json

    if "symbol" in progress["stages"] and total:
        walk = {**progress, "stages": sorted(_EDGE_WALK), "identical": 0}
        walk.update(target=current, cursor=0, total=total, through="")
        await repo.set_state(cfg.org, cfg.namespace, "extractor_stamp", value, json.dumps(walk))
        logger.info(
            "code_ingest: %s re-derived stages %s onto extractor stamp %s (%d files, "
            "languages %s, %d identical); walking edges again",
            cfg.label,
            ",".join(progress["stages"]),
            current,
            total,
            ",".join(progress["languages"]),
            progress["identical"],
        )
        return
    record = {**progress, "from": value, "files": total, "completed": True}
    await repo.set_state(cfg.org, cfg.namespace, "extractor_stamp", current, json.dumps(record))
    await _record_stage_stamps(repo, cfg, current_stages, recorded, "completed")
    await _record_language_stamps(repo, cfg, current_langs, recorded_langs, "completed")
    logger.info(
        "code_ingest: %s re-chunked onto extractor stamp %s (%d files, "
        "stages %s, languages %s, %d identical)",
        cfg.label,
        current,
        total,
        ",".join(progress["stages"]),
        ",".join(progress["languages"]),
        progress["identical"],
    )


async def _rechunk_batch(
    repo: Any,
    cfg: Any,
    head: str,
    batch: list[str],
    stages: frozenset[str],
    hashes: dict[str, str],
    result: CodeIngestResult,
    budget: PassBudget | None,
    *,
    cursor: int,
    total: int,
) -> tuple[int, int]:
    """Heal one re-chunk batch under the pass budget; returns (paths
    attempted, files identical). A heal the budget cut
    advances the cursor by the rounds it started, so the next pass continues
    at the next path."""
    if not batch:
        return 0, 0
    from server.code.app.index.reconcile import heal
    from server.embedding.embedder import get_embedder

    result.files_planned += len(batch)
    healed = await heal(
        repo,
        cfg,
        head,
        batch,
        embedder=get_embedder(),
        stages=stages,
        live_hashes=hashes,
        stop_after=budget.stop_after if budget is not None else None,
        concurrency=settings.code_extractor_rechunk_concurrency,
    )
    identical = int(getattr(healed, "identical", 0) or 0)
    result.rechunked += healed.files
    result.rechunk_identical += identical
    attempted = int(getattr(healed, "attempted", len(batch)) or 0)
    result.files_done += attempted
    result.read_hits += int(getattr(healed, "read_hits", 0) or 0)
    result.read_misses += int(getattr(healed, "read_misses", 0) or 0)
    if getattr(healed, "partial", False):
        result.cut(f"{cfg.namespace}:rechunk@{cursor + attempted}/{total}", cfg=cfg)
    return attempted, identical


async def _maybe_rechunk(
    repo: Any,
    cfg: Any,
    head: str,
    result: CodeIngestResult,
    *,
    budget: PassBudget | None = None,
) -> None:
    """Converge the namespace onto the running extractor stamps.

    code_index_state key `extractor_stamp`: value = the combined stamp the
    namespace is fully at; detail = JSON. Keys `extractor_stamp_chunk` /
    `_symbol` / `_edge`: the per-stage stamps it is fully
    at. While migrating, `extractor_stamp`'s detail carries {target, cursor,
    total, stages, languages, through} and each pass re-ingests the next
    `code_extractor_rechunk_per_pass` live paths of those language families
    in sorted order, after `through`, the last path healed (`code.impact`
    places the lines of a file up to it; a detail without it starts at the
    first path), through the reconcile heal path — same code as a content
    repair, and it never touches the git_head watermark — scoped to the
    stages whose stamp moved, so an unchanged file skips the blocks whose
    extractor did not. When the cursor reaches the end the value becomes the
    target and the stage keys are rewritten, except after a walk that re-derived
    symbols: that walk restarts the cursor over the edge and guard stages alone
    (`_end_walk`), so the files it re-derived resolve their calls against the
    finished name table before the stamp says they do. A new stamp appearing
    mid-migration restarts the cursor at 0 against the new target with the
    stages re-derived from the recorded (pre-migration) stage stamps, so the
    scope is the union of everything that moved since the namespace last
    converged. An empty recorded value is a first observation: recorded, not
    acted on (`_stage_plan`). Failures are logged, never fatal to the pass."""
    import json

    if not settings.code_extractor_rechunk_enabled:
        return
    try:
        from server.code.domain.extract.extractor_stamp import (
            LANGUAGE_FAMILIES,
            STAGES,
            extractor_stamp,
            language_stamps,
            stage_stamps,
        )

        current, current_stages = extractor_stamp(), stage_stamps()
        current_langs = language_stamps()
        prev = await repo.all_state(cfg.org, cfg.namespace)
        row = prev.get("extractor_stamp") or {}
        value = str(row.get("value") or row.get("state_value") or "")
        try:
            detail = json.loads(str(row.get("detail") or "{}"))
        except ValueError:
            detail = {}
        recorded = {
            s: str((prev.get(f"extractor_stamp_{s}") or {}).get("value") or "") for s in STAGES
        }
        recorded_langs = {
            lang: str((prev.get(f"extractor_stamp_lang_{lang}") or {}).get("value") or "")
            for lang in LANGUAGE_FAMILIES
        }
        action, stages, detail = _stage_plan(value, detail, recorded, current, current_stages)
        if action == "first":
            await repo.set_state(
                cfg.org,
                cfg.namespace,
                "extractor_stamp",
                current,
                detail=json.dumps({"at": int(time.time()), "first_observation": True}),
            )
            await _record_stage_stamps(repo, cfg, current_stages, recorded, "first_observation")
            await _record_language_stamps(
                repo,
                cfg,
                current_langs,
                recorded_langs,
                "first_observation",
            )
            return
        if action != "heal":
            return  # converged
        # Only the files whose language family's modules moved
        langs = _heal_languages(detail, recorded_langs, current_langs)
        hashes = await repo.live_file_hashes(cfg.org, cfg.namespace)
        paths = _scope_paths(sorted(hashes), langs)
        # The heal goes on after the last path it healed, so a file added or deleted between
        # passes moves no path past it unhealed. A detail an older build wrote names no
        # path, and the index it names may have skipped one: the heal starts again at the
        # first path, so `through` never covers a file it did not heal.
        through = str(detail.get("through") or "")
        cursor = bisect.bisect_right(paths, through) if through else 0
        batch = paths[cursor : cursor + settings.code_extractor_rechunk_per_pass]
        identical = int(detail.get("identical") or 0) if through else 0
        attempted, identical_now = await _rechunk_batch(
            repo,
            cfg,
            head,
            batch,
            stages,
            hashes,
            result,
            budget,
            cursor=cursor,
            total=len(paths),
        )
        identical += identical_now
        cursor += attempted
        if attempted:
            through = batch[attempted - 1]
        progress = {
            "at": int(time.time()),
            "stages": sorted(stages),
            "languages": sorted(langs),
            "identical": identical,
        }
        if cursor >= len(paths):
            await _end_walk(
                repo,
                cfg,
                value,
                current,
                current_stages,
                recorded,
                current_langs,
                recorded_langs,
                progress,
                len(paths),
            )
        else:
            await repo.set_state(
                cfg.org,
                cfg.namespace,
                "extractor_stamp",
                value,
                detail=json.dumps(
                    {
                        **progress,
                        "target": current,
                        "cursor": cursor,
                        "total": len(paths),
                        "through": through,
                    }
                ),
            )
            logger.warning(
                "code_ingest: %s extractor stamp %s -> %s (stages %s): "
                "re-chunked %d/%d, %d identical so far",
                cfg.label,
                value,
                current,
                ",".join(sorted(stages)),
                cursor,
                len(paths),
                identical,
            )
    except customer.HOLDS:
        raise  # the re-chunk embeds: the repository waits
    except Exception as e:
        result.errors.append(f"{cfg.label}: rechunk: {type(e).__name__}: {e}")
        logger.exception("code_ingest: extractor re-chunk failed for %s", cfg.label)
        result.tier_failed(cfg, "ingest", f"rechunk: {caller_text(e)}")
