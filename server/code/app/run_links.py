"""The commits and pull requests a run produced (`loom.code_run_links`): what a run reports
(`record`), what `run.get` shows of them (`for_run`), the runs linked to pull requests and
direct pushes (`for_prs`, `direct_for_shas`, `linked_runs`, and `linked_runs_in` for a code
answer), the pull requests of runs in the order each run linked them (`prs_of_runs`), and
the PR history worker's two steps, the markers a PR body's `Loom-Run:` trailer writes
(`record_trailers`) and the resolution of pending commits to pull requests
(`resolve_pending`).

A link row copies its run's identity tuple whoever writes it, and as `actor` the run's
person: from the run's live state, else the writer's `label_actor()`. A trailer marker
carries no person, so a user erasure reaches it only through the run's `user_id`.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple

from server.auth.authz import row_reach
from server.code.api.models_common import CodeDecisionRef
from server.code.app.repo_scope import (
    namespace_repo_tag,
    readable_repo_namespace,
    repositories_by_id,
    trunk_namespace_of,
)
from server.code.app.spans import code_span, span_attrs
from server.code.domain.index.blame_range import landed_pr_of
from server.code.domain.index.remote import repo_tag
from server.code.domain.index.repos import RegistryUnread, require_registry_read
from server.code.domain.run_links import (
    SOURCE_CLASS,
    TRAILER_MARKER_VERSION,
    BranchPr,
    CommitRef,
    Decision,
    Evidence,
    Marker,
    PendingCommit,
    RunRef,
    decide,
    marked_pr,
    strongest_source,
    trailer_run_ids,
)
from server.code.store import run_links as store
from server.code.store.run_links import RunLinkRow
from server.core.ch import get_client, own_write_reads, query_tag
from server.core.datetimes import iso_utc_ms, naive_utc_now_ms, parse_iso_dt, to_naive_utc
from server.core.errors import caller_text
from server.identity.app.request_scope import request_narrowed
from server.memory.domain.provenance import source_class_for
from server.observability import degradations, metrics
from server.operations.base import Role
from server.settings import settings
from server.tasks.api.models_run import LinkedRun, RunCode, RunCommit, RunPending, RunPr
from server.tasks.app.linked_runs import LinkedViews, views_for_links
from server.tasks.app.run import run_sessions
from server.workers import pass_context

logger = logging.getLogger("loom.workers.code_pr_history")

# The query tag of the worker's link statements.
LINKS_TAG = "worker.code_pr_history.run_links"
# The resolver's place in a repository's pending links, in its trunk entry's state.
CURSOR_KEY = "run_links_cursor"
# The trunk's first-parent commits the resolver reads, newest first.
FIRST_PARENT_DEPTH = 5000
# How long one mirror read of the resolver may take.
# not a setting: a read that runs out leaves the links pending for the next pass
MIRROR_TIMEOUT_S = 20.0
# Run ids one trailer step locates at once.
_SESSION_READS = 8


def repo_id_of_entry(cfg: Any) -> str:
    """The repository id of a configured entry, '' when its remote names none."""
    return repo_tag(cfg.git_remote or cfg.repo).removeprefix("repo:")


# ------------------------------------------------------------------ writes


async def record(run: RunRef, commits: Sequence[CommitRef], pr_number: int | None) -> int:
    """Store the commits a run reports and the pull request it names, and answer how many
    of the commits' shas were new to the run. Nothing for a run with no repository.

    A sha the run holds in any state is not written again, so the time it was first
    recorded stays the same on every version of its key. A new commit links straight to
    the one PR the run named that can hold it (`holds`: of its branch, and not merged
    before it), else waits as pending for the resolver. A PR number writes the run's
    marker on it (once: a replay writes none). A pending commit of the run moves to that
    PR when it is the only PR the run named that can hold the commit."""
    if not run.repo_id or (not commits and pr_number is None):
        return 0
    ch = get_client()
    # Entered here, not in the caller: a replay a lagging replica has not shown yet would
    # write a second version of a sha with a new recorded_at, or pend a moved one again.
    with own_write_reads():
        stored = await store.link_set(
            ch,
            run.org,
            run.repo_id,
            run.namespace,
            run.run_id,
            [c.sha for c in commits],
            pending=pr_number is not None,
        )
    now, version = naive_utc_now_ms(), time.time_ns()
    held = {str(r["sha"]) for r in stored if r["sha"]}
    fresh: dict[str, CommitRef] = {}
    for c in commits:
        if c.sha not in held:
            fresh.setdefault(c.sha, c)
    marker_rows = [r for r in stored if not r["sha"] and r["state"] == "linked"]
    explicit_branches = {
        int(r["pr_number"]): str(r["branch"]) for r in marker_rows if r["source"] == "explicit"
    }
    trailer_rows = {int(r["pr_number"]): r for r in marker_rows if r["source"] == "trailer"}
    named_branches = dict(explicit_branches)
    if pr_number is not None:
        named_branches.setdefault(pr_number, run.branch)
    moving = [r for r in stored if r["state"] == "pending"] if pr_number is not None else []
    named_markers = (
        await _explicit_markers(run, named_branches, marker_rows) if fresh or moving else {}
    )
    claimed = source_class_for(default=SOURCE_CLASS["explicit"])
    rows: list[RunLinkRow] = []
    for c in fresh.values():
        branch = c.branch or run.branch
        pr = marked_pr(named_markers.values(), branch, c.committed_at or now)
        rows.append(
            _link(
                run,
                pr_number=pr or 0,
                sha=c.sha,
                state="pending" if pr is None else "linked",
                source="" if pr is None else "explicit",
                source_class=claimed,
                recorded_at=now,
                version=version,
                **_commit_cols(branch, c.subject, c.committed_at),
            )
        )
    if pr_number is not None:
        if pr_number not in explicit_branches:
            # An explicit marker replaces the run's trailer marker on the PR, in its
            # partition, and keeps the merge facts it carried.
            prior = trailer_rows.get(pr_number)
            rows.append(
                _link(
                    run,
                    pr_number=pr_number,
                    sha="",
                    state="linked",
                    source="explicit",
                    source_class=claimed,
                    recorded_at=now if prior is None else prior["recorded_at"],
                    version=version,
                    branch=run.branch,
                    **({} if prior is None else _merge_cols(prior)),
                )
            )
        rows += _moved_to(run, pr_number, named_markers, moving, claimed, version)
    await store.insert_links(ch, rows)
    return len(fresh)


def _moved_to(
    run: RunRef,
    pr_number: int,
    markers: Mapping[int, Marker],
    pending: Sequence[Mapping[str, Any]],
    source_class: str,
    version: int,
) -> list[RunLinkRow]:
    """The versions that move each of the run's `pending` commits to `pr_number` when that
    PR is the only one among the run's explicit `markers` that can hold the commit
    (`marked_pr`, the rule a new commit and the resolver's first rule follow): a linked row
    and then the pending row's `moved` version, both with the pending row's `recorded_at`.
    A commit two named PRs can hold stays pending, and so does every one while the PRs'
    merge facts could not be read (`markers` empty): the resolver links them."""
    rows: list[RunLinkRow] = []
    for r in pending:
        cols = _commit_cols(str(r["branch"]), str(r["subject"]), r["committed_at"])
        at = to_naive_utc(r["recorded_at"])
        if marked_pr(markers.values(), cols["branch"], cols["committed_at"] or at) != pr_number:
            continue
        same = {"sha": str(r["sha"]), "source_class": source_class, "recorded_at": at}
        rows.append(
            _link(
                run,
                pr_number=pr_number,
                state="linked",
                source="explicit",
                version=version,
                **same,
                **cols,
            )
        )
        rows.append(
            _link(run, pr_number=0, state="moved", source="", version=version, **same, **cols)
        )
    return rows


async def _explicit_markers(
    run: RunRef, branches: Mapping[int, str], marker_rows: Sequence[Mapping[str, Any]]
) -> dict[int, Marker]:
    """The run's explicit markers by PR, `branches` naming each one's branch, with when its
    PR merged as far as the writer may know it (`_merge_times`). No marker while the
    merges could not be read (`_merge_times` answers None): the commits they would take
    wait for the resolver, which reads the PR history every pass."""
    merged = await _merge_times(run, branches.keys(), marker_rows)
    if merged is None:
        return {}
    return {n: Marker(n, b, "explicit", merged.get(n)) for n, b in branches.items()}


async def _merge_times(
    run: RunRef, prs: Iterable[int], marker_rows: Sequence[Mapping[str, Any]]
) -> dict[int, datetime] | None:
    """When each of `prs` merged, as far as the writer may know it: from the repository's
    PR history, else from the run's marker row on the PR (a trailer marker's merge, or
    the one an explicit marker kept of it). No merge is known with no PR history kept,
    nor to a writer refused the repository's code namespace: which of the run's commits
    a PR takes, as `run.get` shows them, would otherwise tell that writer when the PR
    merged. None when the registry, the writer's grant on that namespace or the PR
    history could not be read: a grant that could not be verified is no refusal."""
    from server.code.store.index import CodeRepo

    nums = sorted(set(prs))
    if not nums or not settings.code_pr_history_enabled:
        return {}
    try:
        repo = repositories_by_id(run.org).get(run.repo_id)
        ns = trunk_namespace_of(run.org, repo.code_namespace) if repo else ""
        reach = await row_reach(run.org, ns, Role.VIEWER) if ns else False
        found = await CodeRepo().pr_merges(run.org, ns, prs=nums, shas=()) if reach else []
    except Exception as e:  # noqa: BLE001 — the report is stored; its commits wait for the resolver
        degradations.partial("run_links", "merges_unread", e)
        return None
    if reach is None:
        degradations.partial("run_links", "merges_unread", "grant unverified")
        return None
    if not reach:
        return {}
    merged = {int(m["pr_number"]): to_naive_utc(m["merged_at"]) for m in found}
    for r in marker_rows:
        if r["merged_at"] is not None:
            merged.setdefault(int(r["pr_number"]), to_naive_utc(r["merged_at"]))
    return merged


def _commit_cols(branch: str, subject: str, committed_at: Any) -> dict[str, Any]:
    return {"branch": branch, "subject": subject, "committed_at": to_naive_utc(committed_at)}


def _merge_cols(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "merged": bool(row.get("merged")),
        "merge_sha": str(row.get("merge_sha") or ""),
        "merged_at": to_naive_utc(row.get("merged_at")),
    }


def _link(
    run: RunRef,
    *,
    pr_number: int,
    sha: str,
    state: str,
    source: str,
    source_class: str,
    recorded_at: datetime,
    version: int,
    branch: str,
    subject: str = "",
    committed_at: datetime | None = None,
    merged: bool = False,
    merge_sha: str = "",
    merged_at: datetime | None = None,
    resolved_at: datetime | None = None,
) -> RunLinkRow:
    """One link version of `run`, its identity, person, client and presence copied."""
    return {
        "org": run.org,
        "repo_id": run.repo_id,
        "pr_number": pr_number,
        "namespace": run.namespace,
        "run_id": run.run_id,
        "sha": sha,
        "agent": run.agent,
        "user_id": run.user_id or "-",
        "session_id": run.session_id or "-",
        "actor": run.actor,
        "source_class": source_class,
        "client": run.client,
        "presence": run.presence,
        "repo_name": run.repo_name,
        "branch": branch,
        "subject": subject,
        "committed_at": committed_at,
        "state": state,
        "source": source,
        "merged": merged,
        "merge_sha": merge_sha,
        "merged_at": merged_at,
        "recorded_at": to_naive_utc(recorded_at),
        "resolved_at": resolved_at,
        "version": version,
    }


# ------------------------------------------------------------------- reads


async def for_run(org: str, ns: str, run_id: str, repo_id: str) -> RunCode:
    """The commits and pull requests of the run, each with its repository, and why each
    pending commit is pending. `repo_id` is the run's repository from its live state, ''
    when it has none left; then the run's links in every repository are read. A PR's
    merge facts come from the PR history when the deployment keeps it, else from what the
    link rows recorded. Of a repository whose code namespace the caller may not read, the
    answer holds only what the run recorded itself (`_as_recorded`)."""
    read = await store.for_run(get_client(), org, ns, run_id, repo_id)
    if not read:
        return RunCode()
    access = await _ledger_access(org, {str(r["repo_id"]) for r in read})
    rows = [shown for r in read if (shown := access.shown(r)) is not None]
    merges = await _ledger_merges(org, access, rows)
    commits: dict[tuple[str, str], Mapping[str, Any]] = {}  # oldest first, as read
    by_pr: dict[tuple[str, int], list[Mapping[str, Any]]] = {}
    for r in rows:
        rid, sha, state = str(r["repo_id"]), str(r["sha"]), str(r["state"])
        if int(r["pr_number"]) > 0:
            by_pr.setdefault((rid, int(r["pr_number"])), []).append(r)
        if sha and state in _COMMIT_RANK:
            held = commits.get((rid, sha))
            if held is None or _COMMIT_RANK[state] < _COMMIT_RANK[str(held["state"])]:
                commits[(rid, sha)] = r
    facts = {key: _merge_of(links, merges.get(key)) for key, links in by_pr.items()}
    prs = []
    for rid, n in sorted(by_pr):
        merged, merged_at, merge_sha = facts[(rid, n)]
        prs.append(
            RunPr(
                repo_id=rid,
                pr_number=n,
                source=strongest_source(str(r["source"]) for r in by_pr[(rid, n)]),
                merged=merged,
                merged_at=iso_utc_ms(merged_at),
                merge_sha=merge_sha,
            )
        )
    out_commits, pending = [], []
    for (rid, sha), link in commits.items():
        n, state = int(link["pr_number"]), str(link["state"])
        merged, merged_at, _ = facts.get((rid, n), _NOT_MERGED)
        out_commits.append(
            RunCommit.model_validate(
                {
                    "sha": sha,
                    "repo_id": rid,
                    "branch": str(link["branch"] or ""),
                    "subject": str(link["subject"] or ""),
                    "committed_at": iso_utc_ms(link["committed_at"]),
                    "pr_number": n,
                    "state": state,
                    "source": str(link["source"] or ""),
                    "merged": merged,
                    "merged_at": iso_utc_ms(merged_at),
                }
            )
        )
        if state == "pending":
            pending.append(
                RunPending.model_validate({"sha": sha, "repo_id": rid, "cause": access.cause(rid)})
            )
    return RunCode(commits=out_commits, prs=prs, pending=pending)


# A commit's row when the run holds several for its sha: a link to a PR, then a direct
# push, then pending.
_COMMIT_RANK = {"linked": 0, "direct": 1, "pending": 2}
# (merged, merged_at, merge commit) of a PR not known to have merged.
_NOT_MERGED: tuple[bool, datetime | None, str] = (False, None, "")
# A link row's merge facts, cleared.
_NO_MERGE: Mapping[str, Any] = {"merged": False, "merge_sha": "", "merged_at": None}


def _as_recorded(row: Mapping[str, Any]) -> Mapping[str, Any] | None:
    """A link row as the run recorded it, for a caller who may not read its repository's
    code namespace; None for a row left out. The resolver decides from that repository's
    PR history, items and mirror, and a trailer marker comes from a PR's body, so a
    commit the resolver decided reads as pending, a trailer marker is left out, and no row
    keeps merge facts: the run's own markers and the links `record` wrote stand."""
    if row["resolved_at"] is not None:
        return {**row, **_NO_MERGE, "pr_number": 0, "state": "pending", "source": ""}
    if not row["sha"] and row["source"] != "explicit":
        return None
    return {**row, **_NO_MERGE}


@dataclass(frozen=True, slots=True)
class _LedgerAccess:
    """Whether the deployment keeps PR history, and the code namespace of each repository
    the caller reads, by repository id."""

    enabled: bool
    readable: Mapping[str, str] = field(default_factory=dict)

    def cause(self, repo_id: str) -> str:
        if not self.enabled:
            return "pr_history_off"
        return "not_merged" if repo_id in self.readable else "repo_not_indexed"

    def shown(self, row: Mapping[str, Any]) -> Mapping[str, Any] | None:
        """`row` as the caller is answered it: whole from a repository it reads, else as
        the run recorded it."""
        return row if str(row["repo_id"]) in self.readable else _as_recorded(row)


async def _ledger_access(org: str, repo_ids: Iterable[str]) -> _LedgerAccess:
    """Whether the deployment keeps PR history, and which of `repo_ids` the caller reads:
    a configured repository whose code namespace the caller may read, whatever the PR
    history setting, since the resolver's rows outlive it. A repository the registry
    lacks and one the caller may not read answer alike, so the answer never reveals the
    registry."""
    enabled = settings.code_pr_history_enabled
    try:
        repos = repositories_by_id(org)
    except RegistryUnread as e:
        degradations.partial("identity", "repo_registry_unread", e)
        return _LedgerAccess(enabled)
    known = sorted(rid for rid in set(repo_ids) if rid in repos)
    spaces = await asyncio.gather(
        *(readable_repo_namespace(org, repos[rid].code_namespace) for rid in known)
    )
    return _LedgerAccess(enabled, {rid: ns for rid, ns in zip(known, spaces, strict=True) if ns})


async def _ledger_merges(
    org: str, access: _LedgerAccess, rows: Sequence[Mapping[str, Any]]
) -> dict[tuple[str, int], tuple[datetime | None, str]]:
    """(repository id, PR number) -> (merged_at, merge commit) from the PR history of each
    repository the caller reads, when the deployment keeps it. A failed read leaves the
    link rows' facts, noted."""
    from server.code.store.index import CodeRepo

    if not access.enabled:
        return {}
    wanted: dict[str, set[int]] = {}
    for r in rows:
        if int(r["pr_number"]) > 0 and str(r["repo_id"]) in access.readable:
            wanted.setdefault(str(r["repo_id"]), set()).add(int(r["pr_number"]))
    if not wanted:
        return {}
    repo = CodeRepo()
    try:
        found = await asyncio.gather(
            *(
                repo.pr_merges(org, access.readable[rid], prs=sorted(prs), shas=())
                for rid, prs in wanted.items()
            )
        )
    except Exception as e:  # noqa: BLE001 — the run's links serve with what they recorded
        degradations.partial("run_get", "code_merges_failed", e)
        return {}
    return {
        (rid, int(m["pr_number"])): (to_naive_utc(m.get("merged_at")), str(m["merge_commit_sha"]))
        for rid, part in zip(wanted, found, strict=True)
        for m in part
    }


def _merge_of(
    rows: Sequence[Mapping[str, Any]], ledger: tuple[datetime | None, str] | None
) -> tuple[bool, datetime | None, str]:
    """(merged, merged_at, merge commit) of a PR: the PR history's, else the first link
    row of the run on the PR that recorded the merge."""
    if ledger is not None:
        return True, ledger[0], ledger[1]
    for r in rows:
        if r.get("merged"):
            return True, to_naive_utc(r.get("merged_at")), str(r.get("merge_sha") or "")
    return _NOT_MERGED


async def for_prs(org: str, repo_id: str, prs: Sequence[int]) -> list[dict[str, Any]]:
    """One row per (PR, run) linked to `prs` in the repository: `pr_number`, `namespace`,
    `run_id`, `link_source` (the strongest of the run's links on the PR), `link_actor`,
    `link_client` and `link_presence`. Unchecked: the caller filters by namespace."""
    if not repo_id or not prs:
        return []
    return _ranked(await store.for_prs(get_client(), org, repo_id, prs))


async def prs_of_runs(
    org: str, repo_id: str, pairs: Sequence[tuple[str, str]], *, explicit_only: bool = False
) -> dict[tuple[str, str], list[tuple[int, datetime]]]:
    """Each `(namespace, run_id)` pair's PRs in the repository, with when the run first
    linked each one (its marker's `recorded_at`), oldest first. A pair with no marker has
    no entry. Unchecked, as `for_prs`: the caller passes pairs it may read.
    `explicit_only` keeps the markers the run wrote itself, for a caller who may not read
    the repository: a trailer marker comes from its PR history (`_as_recorded`)."""
    if not repo_id or not pairs:
        return {}
    rows = await store.markers_for_runs(get_client(), org, repo_id, list(dict.fromkeys(pairs)))
    linked = sorted(
        (to_naive_utc(r["recorded_at"]), int(r["pr_number"]), str(r["namespace"]), str(r["run_id"]))
        for r in rows
        if not explicit_only or r["source"] == "explicit"
    )
    out: dict[tuple[str, str], list[tuple[int, datetime]]] = {}
    for at, pr, namespace, run_id in linked:
        out.setdefault((namespace, run_id), []).append((pr, at))
    return out


async def direct_for_shas(org: str, repo_id: str, shas: Sequence[str]) -> list[dict[str, Any]]:
    """One row per run that pushed one of `shas` straight to the repository's trunk, the
    columns of `for_prs` with `pr_number` 0. Unchecked, as `for_prs`."""
    if not repo_id or not shas:
        return []
    return _ranked(await store.direct_for_shas(get_client(), org, repo_id, shas))


def _ranked(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for r in rows:
        row = {k: v for k, v in r.items() if k != "link_sources"}
        row["link_source"] = strongest_source(r.get("link_sources") or ())
        out.append(row)
    return out


async def linked_runs(
    org: str, repo_id: str, *, prs: Sequence[int], direct_shas: Sequence[str] = (), **view: Any
) -> LinkedViews:
    """The runs linked to `prs` and to the direct-push commits `direct_shas` of one
    repository, as the caller may see them (`views_for_links`). Empty for no repository
    id or nothing asked."""
    if not repo_id or (not prs and not direct_shas):
        return LinkedViews({}, 0, ())
    try:
        async with asyncio.TaskGroup() as tg:
            linked = tg.create_task(for_prs(org, repo_id, prs))
            direct = tg.create_task(direct_for_shas(org, repo_id, direct_shas))
    except ExceptionGroup as eg:
        raise eg.exceptions[0] from None
    return await views_for_links(org, repo_id, [*linked.result(), *direct.result()], **view)


async def linked_runs_in(
    org: str, ns: str, prs: Sequence[int], *, op: str, **view: Any
) -> LinkedViews:
    """The runs linked to `prs` of the repository configured for code namespace `ns`, as
    `linked_runs` reads them for the caller, for code answer `op`. Empty, with no link
    read, for a narrowed token, whose scope run goals and decisions are not filtered by,
    and for a namespace with no repository. A failed read, an unread repository registry
    included, is noted `<op>: runs_unread` and answers empty: the answer serves without
    its runs."""
    if not prs or request_narrowed():
        return LinkedViews({}, 0, ())
    with code_span(f"{op.removeprefix('code.')}.runs", seeds=len(prs)) as sp:
        try:
            # `namespace_repo_tag` answers '' while the registry is unread, as for no repository
            require_registry_read()
            repo_id = namespace_repo_tag(org, ns).removeprefix("repo:")
            views = await linked_runs(org, repo_id, prs=prs, **view)
        except Exception as e:  # noqa: BLE001 — the code answer serves without its runs
            degradations.partial(op, "runs_unread", e)
            return LinkedViews({}, 0, ())
        span_attrs(sp, results=sum(map(len, views.by_pr.values())))
    return views


def run_decision_refs(
    runs: Iterable[LinkedRun], seen: set[tuple[str, str]], limit: int
) -> list[dict[str, Any]]:
    """The decisions `runs` recorded as `CodeDecisionRef` dumps (`via: run`, in the run's
    namespace), runs in their order and each run's newest first, at most `limit`. A
    (namespace, key) in `seen` is left out; each one listed is added to it."""
    out: list[dict[str, Any]] = []
    for run in runs:
        for d in run.decisions or ():
            key = (run.namespace, d.memory_key)
            if key in seen:
                continue
            if len(out) >= limit:
                return out
            seen.add(key)
            line = f"{d.scenario} -> {d.outcome}" if d.outcome else d.scenario
            ref = CodeDecisionRef(
                memory_key=d.memory_key,
                namespace=run.namespace,
                line=line[:300],
                via="run",
                run_id=run.run_id,
            )
            out.append(ref.model_dump())
    return out


# ------------------------------------------------------------------ worker


class TrailerMarks(NamedTuple):
    """What one trailer step did: the markers it wrote, and the run ids it named that
    more than one namespace holds, which get none."""

    written: int = 0
    ambiguous: int = 0


async def _sole_sessions(org: str, ids: Iterable[str]) -> tuple[dict[str, Any], int]:
    """A session of each of `ids` the org holds in exactly one namespace, and how many of
    them more than one namespace holds. A trailer names a run by its id alone, so an id
    two namespaces share (an SDK run's fixed id) names neither run."""
    ids = sorted(set(ids))
    gate = asyncio.Semaphore(_SESSION_READS)

    async def locate(rid: str) -> list[Any]:
        async with gate:
            return await run_sessions(org, rid)

    sole: dict[str, Any] = {}
    ambiguous = 0
    for rid, sessions in zip(ids, await asyncio.gather(*map(locate, ids)), strict=True):
        spaces = {s.namespace for s in sessions}
        if len(spaces) == 1:
            sole[rid] = sessions[0]
        elif spaces:
            ambiguous += 1
    return sole, ambiguous


async def record_trailers(cfg: Any, prs: Sequence[Any]) -> TrailerMarks:
    """Write a marker for each run a merged PR's body names in a `Loom-Run:` trailer, and
    answer how many, with the named run ids more than one namespace holds. Such a run
    gets none, nor does one the org does not hold or one that already has a marker on
    the PR, so a re-ingest writes nothing and an explicit marker is never replaced. A
    marker carries no person, client or presence (the worker has no token and reads no
    live state), the fixed version `TRAILER_MARKER_VERSION` and the PR's merge time as
    `recorded_at`, so it is the same row on every ingest and an explicit marker replaces
    it."""
    named = [(pr, ids) for pr in prs if (ids := trailer_run_ids(pr.body))]
    repo_id = repo_id_of_entry(cfg)
    if not named or not repo_id:
        return TrailerMarks()
    org, ch = cfg.org, get_client()
    with query_tag(LINKS_TAG):
        sole, ambiguous = await _sole_sessions(org, (rid for _, rids in named for rid in rids))
        have = await store.markers_for_prs(ch, org, repo_id, [int(pr.number) for pr, _ in named])
        rows: list[RunLinkRow] = []
        for pr, rids in named:
            for rid in rids:
                s = sole.get(rid)
                if s is None or (int(pr.number), s.namespace, rid) in have:
                    continue
                ref = RunRef(
                    org=org,
                    namespace=s.namespace,
                    run_id=rid,
                    agent=s.agent,
                    user_id=s.user_id,
                    session_id=s.session_id,
                    actor="",
                    client="",
                    presence="off",
                    repo_id=repo_id,
                    repo_name=str(cfg.repo or ""),
                    branch=str(pr.head_ref or ""),
                )
                merged_at = to_naive_utc(pr.merged_at)
                rows.append(
                    _link(
                        ref,
                        pr_number=int(pr.number),
                        sha="",
                        state="linked",
                        source="trailer",
                        source_class=source_class_for(default=SOURCE_CLASS["trailer"]),
                        recorded_at=merged_at,
                        version=TRAILER_MARKER_VERSION,
                        branch=ref.branch,
                        merged=True,
                        merge_sha=str(pr.merge_commit_sha or "").lower(),
                        merged_at=merged_at,
                    )
                )
        # The reads took time in which the lease can have moved.
        pass_context.check_stop()
        await store.insert_links(ch, rows)
    return TrailerMarks(len(rows), ambiguous)


async def mirror_trailers(git_dir: str, tip: str, since: datetime) -> dict[str, set[int]]:
    """Run id -> the PRs whose landing commit on the first-parent chain of `tip`, the
    trunk's tip, since `since` names it in a `Loom-Run:` trailer: a squash merge carries
    the PR's body and its commits' messages. A commit that names a PR without landing it
    counts for none."""
    from server.code.app.index import gitrepo
    from server.code.app.index.review_brief_sources import parse_log_records

    text = await gitrepo.run(
        git_dir,
        "log",
        "--first-parent",
        f"--since={since.replace(tzinfo=UTC).isoformat()}",
        "--grep=^Loom-Run:",
        "--format=%H%x00%s%x00%b%x1e",
        tip,
        "--",
        timeout_s=MIRROR_TIMEOUT_S,
    )
    out: dict[str, set[int]] = {}
    for _sha, subject, body in parse_log_records(text):
        if pr := landed_pr_of(subject):
            for rid in trailer_run_ids(body):
                out.setdefault(rid, set()).add(pr)
    return out


@dataclass(frozen=True, slots=True)
class _Mirror:
    """What the resolver reads from the repository's mirror."""

    pull_heads: Mapping[str, set[int]] = field(default_factory=dict)
    first_parent: frozenset[str] = frozenset()
    trailers: Mapping[str, set[int]] = field(default_factory=dict)


async def _mirror(git_dir: str, branch: str, since: datetime) -> _Mirror:
    """The mirror's pull heads, and the trunk's first-parent commits and trailers since
    `since`. A mirror that lacks the trunk branch has no chain: its pull heads still count,
    as do the rules that read the PR history."""
    from server.code.app.index import gitrepo

    if not git_dir:
        return _Mirror()
    pulls, tip = await asyncio.gather(
        gitrepo.local_pull_heads(git_dir), gitrepo.branch_tip(git_dir, branch)
    )
    heads: dict[str, set[int]] = {}
    for n, sha in pulls.items():
        heads.setdefault(sha.lower(), set()).add(int(n))
    if not tip:
        return _Mirror(heads)
    chain, trailers = await asyncio.gather(
        gitrepo.first_parent_times(git_dir, tip, FIRST_PARENT_DEPTH),
        mirror_trailers(git_dir, tip, since),
    )
    floor = since.replace(tzinfo=UTC).timestamp()
    return _Mirror(heads, frozenset(h for h, t in chain if t >= floor), trailers)


@dataclass
class Resolved:
    """One resolver pass over a repository: links resolved, pending ones read and left,
    and the run ids a trunk commit's trailer names that more than one namespace holds."""

    resolved: int = 0
    pending: int = 0
    ambiguous: int = 0


async def resolve_pending(cfg: Any, repo: Any, result: Any) -> None:
    """Resolve the repository's pending commits to pull requests, once a pass, on its
    trunk entry, a page of `PENDING_BATCH` from the cursor. Adds to the pass's
    `links_resolved`, `links_pending` and `trailers_ambiguous`; a failure is the pass's
    error and leaves the links pending."""
    try:
        with query_tag(LINKS_TAG):
            done = await _resolve(cfg, repo)
    except Exception as e:  # noqa: BLE001 — link resolution never fails the PR history pass
        result.errors.append(f"{cfg.label} run links: {caller_text(e)}")
        logger.warning("code_pr_history: run links of %s left pending: %s", cfg.label, e)
        return
    result.links_resolved += done.resolved
    result.links_pending += done.pending
    result.trailers_ambiguous += done.ambiguous


async def _resolve(cfg: Any, repo: Any) -> Resolved:
    org, ns = cfg.org, cfg.namespace
    if ns != trunk_namespace_of(org, ns):
        return Resolved()
    repo_id = repo_id_of_entry(cfg)
    if not repo_id:
        return Resolved()
    ch = get_client()
    raw = await repo.get_state(org, ns, CURSOR_KEY)
    rows = await store.pending(ch, org, repo_id, _cursor(raw))
    pending = [_pending(r) for r in rows]
    if not pending:
        if raw:
            await repo.set_state(org, ns, CURSOR_KEY, "")
        return Resolved()
    ev, facts, ambiguous = await _evidence(cfg, repo, repo_id, pending)
    now, version = naive_utc_now_ms(), time.time_ns()
    out: list[RunLinkRow] = []
    decided: list[Decision] = []
    for p, r in zip(pending, rows, strict=True):
        d = decide(p, ev)
        if d is None:
            continue
        decided.append(d)
        out += _resolved_rows(
            _ref_of(r, org, repo_id), p, r, d, facts.get(d.pr_number), now, version
        )
    pass_context.check_stop()
    await store.insert_links(ch, out)
    for d in decided:
        metrics.record_run_link_resolved(source=d.source)
    last = rows[-1]
    nxt = (
        json.dumps(
            [
                iso_utc_ms(last["recorded_at"]),
                str(last["namespace"]),
                str(last["run_id"]),
                str(last["sha"]),
            ]
        )
        if len(rows) >= store.PENDING_BATCH
        else ""
    )
    if nxt != raw:
        await repo.set_state(org, ns, CURSOR_KEY, nxt)
    return Resolved(len(decided), len(rows) - len(decided), ambiguous)


def _cursor(raw: str) -> tuple[datetime, str, str, str] | None:
    """The stored cursor; None for none and for one that does not parse (the scan starts
    over)."""
    if not raw:
        return None
    try:
        at, ns, run_id, sha = json.loads(raw)
    except (ValueError, TypeError):
        return None
    when = parse_iso_dt(at)
    return None if when is None else (when, str(ns), str(run_id), str(sha))


def _pending(r: Mapping[str, Any]) -> PendingCommit:
    return PendingCommit(
        namespace=str(r["namespace"]),
        run_id=str(r["run_id"]),
        sha=str(r["sha"]),
        branch=str(r["branch"] or ""),
        at=to_naive_utc(r.get("committed_at") or r["recorded_at"]),
    )


def _ref_of(r: Mapping[str, Any], org: str, repo_id: str) -> RunRef:
    """The run a pending row was written for, as the row copied it."""
    return RunRef(
        org=org,
        namespace=str(r["namespace"]),
        run_id=str(r["run_id"]),
        agent=str(r.get("agent") or ""),
        user_id=str(r.get("user_id") or "-"),
        session_id=str(r.get("session_id") or "-"),
        actor=str(r.get("actor") or ""),
        client=str(r.get("client") or ""),
        presence=str(r.get("presence") or "off"),
        repo_id=repo_id,
        repo_name=str(r.get("repo_name") or ""),
        branch=str(r.get("branch") or ""),
    )


async def _evidence(
    cfg: Any, repo: Any, repo_id: str, pending: Sequence[PendingCommit]
) -> tuple[Evidence, dict[int, tuple[datetime | None, str]], int]:
    """What the rules read for `pending`, each part one statement or one mirror read, the
    merge facts of every PR a rule may name, and how many run ids a trunk commit's
    trailer names that more than one namespace holds. A run's marker takes its PR's merge
    time from the PR history, else from its row. A trunk commit's trailer counts for no
    run whose id more than one namespace holds; for any other it counts as a trailer
    marker on the PR its commit landed, with that PR's head branch and merge time from the
    PR history, so a PR the history lacks yet counts on a later pass."""
    from server.code.app.index import mirrors

    org, ns, ch = cfg.org, cfg.namespace, get_client()
    pairs = sorted({(p.namespace, p.run_id) for p in pending})
    since = min(p.at for p in pending) - timedelta(days=1)
    branches = sorted({p.branch.lower() for p in pending if p.branch})
    wanted = {p.sha for p in pending}
    shas = sorted(wanted)
    git_dir = await mirrors.dir_on_disk(cfg)
    try:
        async with asyncio.TaskGroup() as tg:
            t_marks = tg.create_task(store.markers_for_runs(ch, org, repo_id, pairs))
            t_branch = tg.create_task(repo.prs_by_head_refs(org, ns, branches, since))
            t_head = tg.create_task(repo.prs_by_head_sha(org, ns, shas))
            t_mirror = tg.create_task(_mirror(git_dir, cfg.git_branch, since))
    except ExceptionGroup as eg:
        raise eg.exceptions[0] from None
    marks = t_marks.result()
    by_branch: dict[str, list[BranchPr]] = {}
    for b in t_branch.result():
        by_branch.setdefault(str(b["branch_key"]), []).append(
            BranchPr(int(b["pr_number"]), to_naive_utc(b["merged_at"]))
        )
    mirror = t_mirror.result()
    by_head: dict[str, set[int]] = {s: set(n) for s, n in t_head.result().items()}
    for sha, nums in mirror.pull_heads.items():
        if sha in wanted:
            by_head.setdefault(sha, set()).update(nums)
    sole, ambiguous = await _sole_sessions(
        org, mirror.trailers.keys() & {p.run_id for p in pending}
    )
    candidates = {int(m["pr_number"]) for m in marks}
    candidates |= {b.pr_number for bs in by_branch.values() for b in bs}
    candidates |= {n for nums in by_head.values() for n in nums}
    candidates |= {n for rid in sole for n in mirror.trailers[rid]}
    on_chain = sorted(wanted & mirror.first_parent)
    merges = await repo.pr_merges(org, ns, prs=sorted(candidates), shas=on_chain)
    ledger = {int(m["pr_number"]): m for m in merges}
    markers: dict[tuple[str, str], list[Marker]] = {}
    for m in marks:
        n = int(m["pr_number"])
        merged_at = ledger[n]["merged_at"] if n in ledger else m.get("merged_at")
        markers.setdefault((str(m["namespace"]), str(m["run_id"])), []).append(
            Marker(n, str(m["branch"] or ""), str(m["source"]), to_naive_utc(merged_at))
        )
    for rid, s in sole.items():
        for n in sorted(mirror.trailers[rid]):
            if (landed := ledger.get(n)) is not None:
                markers.setdefault((s.namespace, rid), []).append(
                    Marker(
                        n,
                        str(landed.get("head_ref") or ""),
                        "trailer",
                        to_naive_utc(landed.get("merged_at")),
                    )
                )
    facts = {
        n: (to_naive_utc(m.get("merged_at")), str(m["merge_commit_sha"])) for n, m in ledger.items()
    }
    ev = Evidence(
        markers=markers,
        by_branch=by_branch,
        by_head=by_head,
        first_parent=mirror.first_parent,
        merge_shas={str(m["merge_commit_sha"]) for m in merges if m["merge_commit_sha"]},
        trunk=str(cfg.git_branch or "").lower(),
    )
    return ev, facts, ambiguous


def _resolved_rows(
    ref: RunRef,
    p: PendingCommit,
    r: Mapping[str, Any],
    d: Decision,
    fact: tuple[datetime | None, str] | None,
    now: datetime,
    version: int,
) -> list[RunLinkRow]:
    """The versions one decision writes, each with the pending row's `recorded_at`: the
    direct push in place, or the link to the PR followed by the pending row moved."""
    cols = _commit_cols(p.branch, str(r.get("subject") or ""), r.get("committed_at"))
    same = {"sha": p.sha, "recorded_at": r["recorded_at"], "version": version, **cols}
    klass = source_class_for(default=SOURCE_CLASS[d.source])
    if d.pr_number == 0:
        return [
            _link(
                ref,
                pr_number=0,
                state="direct",
                source="direct",
                source_class=klass,
                resolved_at=now,
                **same,
            )
        ]
    merged: dict[str, Any] = (
        {} if fact is None else {"merged": True, "merged_at": fact[0], "merge_sha": fact[1]}
    )
    return [
        _link(
            ref,
            pr_number=d.pr_number,
            state="linked",
            source=d.source,
            source_class=klass,
            resolved_at=now,
            **same,
            **merged,
        ),
        _link(
            ref,
            pr_number=0,
            state="moved",
            source="",
            source_class=source_class_for(default=SOURCE_CLASS["explicit"]),
            **same,
        ),
    ]
