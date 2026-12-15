"""code.why: why lines of a file exist. The merged pull requests that last changed them,
from a blame of the range over the PR history (`code.blame_range`, stage
`last_touched`); the runs linked to those pull requests, and to the direct pushes among
the range's commits, that the caller may read, each with its goal, summary, checks and
decisions; and the decisions and constraints of the repository linked to the file.

The blame window starts at the PR history's oldest merge (the ledger horizon): a line
last changed before it names no pull request, and the answer says so
(`before_pr_history`). A linked run the caller cannot read is left out and not counted,
so an answer whose only linked run is unreadable equals the answer for a pull request no
run is linked to (`no_readable_run`)."""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from server.auth import authz
from server.code.api.models_common import CodeDecisionRef
from server.code.api.models_history import CodeBlameRangeInput, CodeWhyOutput, WhyPr
from server.code.app import at_commit, run_links
from server.code.app.blame import handle_code_blame_range
from server.code.app.common import (
    new_trace_run_id,
    require_code_intel,
    resolve_code_identity,
    schedule_code_trace,
)
from server.code.app.index import gitrepo, mirrors
from server.code.app.index.review_brief import row_kind
from server.code.app.repo_scope import ReadableRepository, readable_repository
from server.code.app.spans import code_span, set_code_span_attributes
from server.code.app.symbol.lines_at import names_at_head
from server.code.domain.index import blame_range as br
from server.code.domain.index.repos import repo_for_namespace
from server.code.store.index import CodeRepo
from server.core.errors import ValidationError
from server.core.ttl_cache import TtlCache
from server.memory.app.code_plane_reads import decisions_for_paths
from server.observability import degradations
from server.observability.metrics import record_code_why_verdict
from server.operations.base import Role
from server.settings import settings
from server.tasks.api.models_run import LinkedRun
from server.tasks.app.linked_runs import LinkedViews

logger = logging.getLogger(__name__)

_OP = "code.why"
# At most this many runs of one pull request, and in all; the newest decisions of each.
# Not settings: the bounds of one answer, as `code.history` and `code.review_brief` keep.
_RUNS_PER_PR = 5
_RUNS = 20
_DECISIONS_PER_RUN = 10
# The decisions and constraints linked to the file.
_RELATED_DECISIONS = 5
# The blame causes an answer passes through; the rest (`tracker_unavailable`) are about
# parts of a blame answer code.why does not serve.
_BLAME_CAUSES = frozenset(
    {
        "window_unresolved",
        "range_past_end",
        "blame_timed_out",
        "blame_failed",
        "ledger_failed",
        "path_not_indexed",
    }
)


@dataclass(frozen=True, slots=True)
class Horizon:
    """Where the PR history begins: the blame window's start (the oldest merge's first
    parent, or the merge itself when the mirror cannot name its parent) and when that
    merge landed."""

    from_sha: str
    merged_at: datetime


# Keyed by the org and the ledgers read, each (namespace, branch): a release-branch
# namespace's horizon with the trunk's ledger is kept apart from the one without it, so a
# caller who cannot read the trunk never gets the trunk's oldest merge. The oldest merge
# moves only when a backfill reaches further back, so ten minutes is fresh enough; a
# namespace with no ledger row is not kept, since the PR history ingest fills it later.
_HORIZON: TtlCache[tuple[str, tuple[tuple[str, str], ...]], Horizon] = TtlCache(
    600.0, name="code.why_horizon", maxsize=256
)


async def ledger_horizon(repo: CodeRepo, org: str, target: ReadableRepository) -> Horizon | None:
    """The PR history's horizon for `target`'s namespace, None when its ledger holds no
    merge. A release-branch namespace's ledger holds its backports only, and its history
    holds the trunk's from before the cut: the oldest merge of the two ledgers counts, the
    trunk's when the caller may read it; an unread trunk grant is named in `degraded`. A
    store failure raises."""
    ns, trunk = target.namespace, target.repository.code_namespace
    reads = [(ns, str(target.cfg.git_branch or ""))]
    reach = await authz.row_reach(org, trunk, Role.VIEWER) if trunk != ns else False
    if reach is None:
        degradations.partial("identity", "why_trunk_unverified")
    if reach:
        trunk_cfg = repo_for_namespace(org, trunk)
        reads.append((trunk, str(trunk_cfg.git_branch or "") if trunk_cfg else ""))
    key = (org, tuple(reads))
    if (cached := _HORIZON.get(key)) is not None:
        return cached
    with code_span("why.horizon"):
        rows = await asyncio.gather(*(repo.ledger_horizon_row(org, n, branch=b) for n, b in reads))
    found = [r for r in rows if r]
    if not found:
        return None
    oldest = min(found, key=lambda r: r["merged_at"])
    merge = oldest["merge_sha"]
    git_dir, gap = await mirrors.history_dir(target.cfg, op=_OP)
    parent = ""
    if git_dir and not gap:
        try:
            parent = await gitrepo.resolve_commit(git_dir, f"{merge}^1")
        except ValueError as e:
            # a root commit, or a merge the mirror does not hold
            logger.info("code.why: the horizon's parent did not resolve: %s", e)
    horizon = Horizon(parent or merge, oldest["merged_at"])
    if parent:
        _HORIZON.put(key, horizon)
    return horizon


async def handle_code_why(input: Any) -> CodeWhyOutput:
    require_code_intel()
    started = time.monotonic()
    if input.end_line < input.start_line:
        raise ValidationError("end_line must not be below start_line")
    org = input.org or settings.code_org
    named = input.named_namespace
    if not input.repo and not named:
        org, named = resolve_code_identity(input.org, input.namespace)
    path = input.path.strip().lstrip("/")
    target = await readable_repository(org, repo=input.repo, namespace=named)
    if target is None:
        # Nothing about the repository: an unknown one and one the caller cannot read
        # answer alike.
        return _answered(CodeWhyOutput(causes=["repo_not_indexed"], path=path))
    out = CodeWhyOutput(
        repo=target.repository.name,
        namespace=target.namespace,
        path=path,
        trace_run_id=new_trace_run_id(),
    )
    if not settings.code_pr_history_enabled:
        out.causes = ["pr_history_off"]
        return _traced(out, input, org, started)
    repo = CodeRepo()
    # The two reads need nothing of each other; a refused `at_commit` cancels the horizon's.
    try:
        async with asyncio.TaskGroup() as tg:
            placing = tg.create_task(_place(repo, org, target.namespace, path, input))
            reading = tg.create_task(_horizon(repo, org, target))
    except ExceptionGroup as eg:
        raise eg.exceptions[0] from None
    placed, start, end, out.mapped, out.causes = placing.result()
    horizon, ledger_failed = reading.result()
    if not placed:
        return _traced(out, input, org, started)
    if ledger_failed or horizon is None:
        out.causes.append("ledger_failed" if ledger_failed else "no_ledger")
        return _traced(out, input, org, started)
    out.pr_history_from = horizon.merged_at.date().isoformat()
    blame = await handle_code_blame_range(
        CodeBlameRangeInput(
            org=org,
            namespace=target.namespace,
            agent=input.agent,
            user_id=input.user_id,
            consumer="code_why",
            path=placed,
            start_line=start,
            end_line=end,
            from_sha=horizon.from_sha,
            stage="last_touched",
            limit=input.limit_prs,
            reviews_per_pr=0,
        ),
        lines_only=True,
    )
    hidden = await _from_blame(out, blame, org, target, placed)
    return _traced(out, input, org, started, hidden_linked=hidden)


async def _from_blame(
    out: CodeWhyOutput, blame: Any, org: str, target: ReadableRepository, path: str
) -> bool:
    """Fill `out` from the blame of its range: the pull requests the blame attributed
    lines to, the runs linked to them and to the direct pushes, the file's decisions, and
    the verdict. Whether a linked run was left out for the caller."""
    rng = blame.range or {}
    out.range = {
        "start": int(rng.get("start") or 0),
        "end": int(rng.get("end") or 0),
        "truncated": bool(rng.get("truncated")),
    }
    out.causes.extend(c for c in blame.causes if c in _BLAME_CAUSES)
    if (blame.legs.get("blame") or {}).get("status") != "ok" or blame.verdict == br.UNKNOWN:
        # never a pull request without the lines attributed to it
        return False
    out.prs = [_pr(c) for c in blame.candidates if int(c.get("lines_blamed") or 0) > 0]
    views, related = await asyncio.gather(
        _linked(org, target, [p.pr_number for p in out.prs], blame.unmapped_commits),
        _related(org, target.repository.code_namespace, path),
    )
    if views is None:
        out.verdict = "unknown"
        out.causes.append("links_unread")
    else:
        out.runs = _runs_in_order(views.by_pr, [p.pr_number for p in out.prs])
        out.causes.extend(c for c in views.causes if c not in out.causes)
        out.verdict = "found" if out.runs else "no_readable_run"
    if related is None:
        out.causes.append("related_decisions_unread")
    else:
        out.related_decisions = related
    lines = blame.lines or {}
    if (
        not out.prs
        and not out.runs
        and int(lines.get("outside_window") or 0) > 0
        and not int(lines.get("attributed") or 0)
        and not int(lines.get("unmapped") or 0)
    ):
        # every line that says something was last changed before the history begins:
        # no pull request and no run can be named for it
        out.verdict = "unknown"
        out.causes.append("before_pr_history")
    return views is not None and views.hidden > 0


async def _horizon(
    repo: CodeRepo, org: str, target: ReadableRepository
) -> tuple[Horizon | None, bool]:
    """(`ledger_horizon`, whether its read failed)."""
    try:
        return await ledger_horizon(repo, org, target), False
    except Exception as e:  # noqa: BLE001 — a failed ledger read answers unknown, as blame's
        degradations.partial("code_index", "merge_ledger_unread", e)
        logger.warning("code.why: ledger horizon read failed: %s", e)
        return None, True


async def _place(
    repo: CodeRepo, org: str, ns: str, path: str, input: Any
) -> tuple[str, int, int, dict[str, Any], list[str]]:
    """(the path at the indexed head, the range's first and last line there, the `mapped`
    block, causes). With an `at_commit` below the head the lines of `path` are placed at
    the head first: a file the head no longer holds gives '' and `path_not_at_head`, a
    line the head rewrote `line_changed_since_at`. A commit that holds no file at the path
    is refused (422), as `at_commit` refuses elsewhere."""
    start, end = int(input.start_line), int(input.end_line)
    at = await at_commit.resolve(repo, org, ns, input.at_commit, op=_OP)
    if at is None or not at.past:
        return path, start, end, {}, []
    names, differs = await names_at_head(at, [f"{path}:{start}", f"{path}:{end}"], op=_OP)
    if not names[0] or not names[1]:
        return "", 0, 0, {}, ["path_not_at_head"]
    head_path, first = _path_line(names[0], path, start)
    _, last = _path_line(names[1], path, end)
    first, last = min(first, last), max(first, last)
    causes = ["line_changed_since_at"] if any(d["line_changed_since_at"] for d in differs) else []
    mapped: dict[str, Any] = {}
    if differs:
        mapped = {
            "from_commit": at.sha,
            "to_commit": at.head,
            "path": head_path,
            "start_line": first,
            "end_line": last,
        }
    return head_path, first, last, mapped, causes


def _path_line(name: str, path: str, line: int) -> tuple[str, int]:
    """A `path:line` name `names_at_head` gave back, split; the name asked for when it
    is not one."""
    head_path, _, text = name.rpartition(":")
    return (head_path, int(text)) if head_path and text.isdigit() else (path, line)


def _pr(c: dict[str, Any]) -> WhyPr:
    return WhyPr(
        pr_number=int(c["pr_number"]),
        title=str(c.get("title") or ""),
        author=str(c.get("author") or ""),
        merged_at=str(c.get("merged_at") or ""),
        url=str(c.get("url") or ""),
        lines_blamed=int(c.get("lines_blamed") or 0),
        merge_sha=br.sha_text(c.get("merge_commit_sha")),
    )


async def _linked(
    org: str, target: ReadableRepository, prs: list[int], direct: list[str]
) -> LinkedViews | None:
    """The runs the caller reads linked to `prs` and to the direct pushes `direct`;
    None when the links or the runs could not be read."""
    try:
        return await run_links.linked_runs(
            org,
            target.repository.repo_id,
            prs=prs,
            direct_shas=direct,
            with_checks=True,
            with_summary=True,
            decisions_per_run=_DECISIONS_PER_RUN,
            per_pr=_RUNS_PER_PR,
            most=_RUNS,
        )
    except Exception as e:  # noqa: BLE001 — the pull requests serve without their runs
        degradations.partial("code_runs", "links_unread", e)
        logger.warning("code.why: linked runs read failed: %s", e)
        return None


async def _related(org: str, trunk: str, path: str) -> list[CodeDecisionRef] | None:
    """The decisions and constraints of the trunk code namespace linked to `path`, as
    `memory.for_file` lists them; None when the read failed."""
    try:
        with code_span("why.related_decisions"):
            read = await decisions_for_paths(org, trunk, [path], limit=_RELATED_DECISIONS)
    except Exception as e:  # noqa: BLE001 — the answer serves without these rows
        degradations.partial("memory", "related_decisions_unread", e)
        logger.warning("code.why: related decisions read failed: %s", e)
        return None
    return [
        CodeDecisionRef(
            memory_key=str(d["memory_key"]),
            namespace=trunk,
            kind=row_kind(d),
            line=str(d.get("line") or "")[:300],
        )
        for d in read.served
    ]


def _runs_in_order(by_pr: dict[int, list[dict[str, Any]]], prs: list[int]) -> list[LinkedRun]:
    """The runs of each pull request in `prs` order, then those of direct pushes."""
    return [LinkedRun.model_validate(run) for pr in [*prs, 0] for run in by_pr.get(pr, ())]


def _answered(out: CodeWhyOutput, *, hidden_linked: bool = False) -> CodeWhyOutput:
    record_code_why_verdict(verdict=out.verdict, hidden_linked=hidden_linked)
    return out


def _traced(
    out: CodeWhyOutput, input: Any, org: str, started: float, *, hidden_linked: bool = False
) -> CodeWhyOutput:
    """`out`, counted and traced: the pull requests it names, never a run."""
    schedule_code_trace(
        org=org,
        ns=out.namespace,
        op=_OP,
        query=f"{out.path}:{input.start_line}-{input.end_line}",
        route="why",
        returned_ids=[f"pr:{p.pr_number}" for p in out.prs],
        returned_paths=[out.path],
        returned_scores=[float(p.lines_blamed) for p in out.prs],
        top_k=input.limit_prs,
        tokens_returned=0,
        abstain=out.verdict == "unknown",
        retrieval_risk="low",
        embedding_model="",
        started_monotonic=started,
        trace_run_id=out.trace_run_id,
        consumer=input.consumer,
        agent=input.agent,
        user_id=input.user_id,
        verdict=out.verdict,
    )
    set_code_span_attributes(route="why", results=len(out.prs), consumer=input.consumer)
    return _answered(out, hidden_linked=hidden_linked)
