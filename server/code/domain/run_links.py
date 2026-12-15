"""Links from runs to the commits and pull requests they produced (`loom.code_run_links`):
what a link row copies from its run, the `Loom-Run:` trailer, the order of link sources,
and the rules that resolve a run's pending commit to a pull request. Pure.

A pending commit resolves by the first rule that matches (`decide`): (a) a marker the run
wrote itself naming a PR of the commit's branch not merged before the commit (`explicit`),
(b) a `Loom-Run:` trailer naming the run, in the body of a PR merged from the commit's
branch at or after the commit, or in the trunk commit that landed one (`trailer`), (c) the
first PR merged from the commit's branch at or after the commit (`branch`), (d) the PR
whose head is the commit (`sha`), (e) the commit on the trunk's first-parent chain and in
no PR (`direct`).
"""

from __future__ import annotations

import re
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from server.core.datetimes import fits_datetime_column, to_naive_utc

# The version a trailer marker is written with. It shares its key with the run's explicit
# marker on the PR, whose version is the clock, so an explicit marker replaces it in every
# insert order, and a trailer marker never replaces one.
TRAILER_MARKER_VERSION = 1
# The link sources, strongest first: the run's own word, then a trailer, then what the
# resolver inferred. The one copy of the order (`strongest_source`).
SOURCE_RANK: tuple[str, ...] = ("explicit", "trailer", "sha", "branch", "direct")
# The run ids one text's trailers name: more is a pasted log, not a run's mark.
TRAILER_IDS = 5
# The commits one run.progress or run.complete call reports.
COMMITS_PER_CALL = 50
# A commit subject's bound.
SUBJECT_CHARS = 200
# The largest PR number a link takes.
# not a setting: the column is UInt32, and a client's JSON integer stays signed.
PR_NUMBER_MAX = 2_147_483_647
# How far back the resolver reads pending commits: older ones stay pending.
# not a setting: `COMMITTED_BEFORE` derives from it, and the runs docs give the window
PENDING_DAYS = 30
# How far from its report a commit's own time may lie: one outside reads as unknown, so a
# client's zero or skewed clock cannot widen the resolver's reads to the whole history.
COMMITTED_BEFORE = timedelta(days=PENDING_DAYS)
COMMITTED_AFTER = timedelta(minutes=5)
# The stored class of each source: the run's or the PR's own word is asserted; what the
# resolver matched is derived.
SOURCE_CLASS = {
    "explicit": "asserted",
    "trailer": "asserted",
    "branch": "derived",
    "sha": "derived",
    "direct": "derived",
}

_TRAILER = re.compile(r"^Loom-Run:[ \t]*([A-Za-z0-9._:-]{1,128})[ \t]*\r?$", re.MULTILINE)


@dataclass(frozen=True, slots=True)
class RunRef:
    """What a link row copies from its run: the run's identity tuple, its person
    (`actor`), its client and presence choice at the time of the write, and its
    repository and branch."""

    org: str
    namespace: str
    run_id: str
    agent: str
    user_id: str
    session_id: str
    actor: str
    client: str
    presence: str
    repo_id: str
    repo_name: str
    branch: str


@dataclass(frozen=True, slots=True)
class CommitRef:
    """One commit a run reports: its sha (lower case), the branch it was made on, its
    subject (cleaned) and when it was made."""

    sha: str
    branch: str
    subject: str
    committed_at: datetime | None


@dataclass(frozen=True, slots=True)
class Marker:
    """A PR named for a run: its number, its branch ('' when unknown, as for a fork), its
    source (`explicit` or `trailer`) and when the PR merged, None while that is unknown.
    A run's marker row (`sha = ''`) is one; so is a trailer in the trunk commit that
    landed a PR."""

    pr_number: int
    branch: str
    source: str
    merged_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class BranchPr:
    """A merged PR opened from a branch: its number and when it merged."""

    pr_number: int
    merged_at: datetime


@dataclass(frozen=True, slots=True)
class PendingCommit:
    """A pending link as the rules read it: the run, the sha, the branch it was made on
    and its time (`committed_at`, else when the link was recorded)."""

    namespace: str
    run_id: str
    sha: str
    branch: str
    at: datetime


@dataclass(frozen=True, slots=True)
class Evidence:
    """What one resolver pass knows of a repository. `markers` by `(namespace, run_id)`,
    the trailers of the trunk commits that landed PRs among them; `by_branch` the merged
    PRs by lower-cased head branch; `by_head` the PRs whose head is a sha, from the items
    sync and the mirror's pull heads; `first_parent` the trunk's first-parent shas in the
    window; `merge_shas` the merge commits of PRs; `trunk` the trunk branch, lower-cased."""

    markers: Mapping[tuple[str, str], Sequence[Marker]]
    by_branch: Mapping[str, Sequence[BranchPr]]
    by_head: Mapping[str, Collection[int]]
    first_parent: Collection[str]
    merge_shas: Collection[str]
    trunk: str


@dataclass(frozen=True, slots=True)
class Decision:
    """A pending commit resolved: the PR (0 for a direct push) and the rule's source."""

    pr_number: int
    source: str


def trailer_run_ids(text: str) -> list[str]:
    """The run ids the `Loom-Run:` trailer lines of `text` name, each once, in order, at
    most `TRAILER_IDS`. A line counts only when it starts with the trailer and holds one
    id of at most 128 letters, digits and `._:-`."""
    return list(dict.fromkeys(_TRAILER.findall(text or "")))[:TRAILER_IDS]


def commit_time(committed_at: datetime | None, now: datetime) -> datetime | None:
    """When a reported commit was made, as stored: naive UTC to the millisecond while it
    lies within `COMMITTED_BEFORE` before `now` and `COMMITTED_AFTER` after it, else None,
    and the resolver then reads the time the commit was recorded."""
    if committed_at is None or not fits_datetime_column(committed_at):
        return None
    at = to_naive_utc(committed_at)
    if not now - COMMITTED_BEFORE <= at <= now + COMMITTED_AFTER:
        return None
    return at.replace(microsecond=at.microsecond // 1000 * 1000)


def strongest_source(sources: Iterable[str]) -> str:
    """The strongest of `sources` by `SOURCE_RANK`; '' when none is a known source."""
    known = [s for s in sources if s in SOURCE_RANK]
    return min(known, key=SOURCE_RANK.index) if known else ""


def branches_match(a: str, b: str) -> bool:
    """Whether two branch names name one branch: equal in any case, or either unknown."""
    return not a or not b or a.lower() == b.lower()


def decide(row: PendingCommit, ev: Evidence) -> Decision | None:
    """The PR `row`'s commit resolves to by the first rule that matches, or None while
    none does. A rule with more than one candidate does not match, and the next one is
    tried."""
    marked = ev.markers.get((row.namespace, row.run_id), ())
    for source in ("explicit", "trailer"):
        pr = marked_pr((m for m in marked if m.source == source), row.branch, row.at)
        if pr is not None:
            return Decision(pr, source)
    if (pr := _by_branch(row, ev)) is not None:
        return Decision(pr, "branch")
    heads = set(ev.by_head.get(row.sha, ()))
    if len(heads) == 1:
        return Decision(heads.pop(), "sha")
    if row.sha in ev.first_parent and row.sha not in ev.merge_shas:
        return Decision(0, "direct")
    return None


def marked_pr(markers: Iterable[Marker], branch: str, at: datetime) -> int | None:
    """The one PR among `markers` that can hold a commit made on `branch` at `at`
    (`holds`); None for none or several."""
    prs = {m.pr_number for m in markers if holds(m, branch, at)}
    return prs.pop() if len(prs) == 1 else None


def holds(marker: Marker, branch: str, at: datetime) -> bool:
    """Whether the PR a marker names can hold a commit made on `branch` at `at`: a PR of
    that branch, or of an unknown one, not merged before the commit. A run goes on
    committing once its PR merged, on a new branch or one of the same name, and the git
    hook puts the run's trailer on every commit: a PR merged before the commit names the
    run but not the commit. The run's own marker holds while its PR's merge is unknown (an
    open PR, or no PR history); a trailer is read only of a merged PR."""
    if not branches_match(marker.branch, branch):
        return False
    if marker.merged_at is None:
        return marker.source == "explicit"
    return marker.merged_at >= at


def _by_branch(row: PendingCommit, ev: Evidence) -> int | None:
    """The first PR merged from the commit's branch at or after the commit; None for an
    unknown branch or the trunk (a commit made on the trunk would match every PR named
    after it), and when two PRs merged first in the same second. The PR's open time is
    not read: a commit pushed before its PR was opened belongs to it too, and a PR on a
    reused branch name that merged before the commit is left out by its merge time."""
    branch = row.branch.lower()
    if not branch or branch == ev.trunk:
        return None
    after = [p for p in ev.by_branch.get(branch, ()) if p.merged_at >= row.at]
    if not after:
        return None
    first = min(p.merged_at for p in after)
    firsts = {p.pr_number for p in after if p.merged_at == first}
    return firsts.pop() if len(firsts) == 1 else None
