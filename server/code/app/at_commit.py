"""`at_commit` on `code.test_gate`, `code.tests_for` and the `lead` block of `code.symbol`
and `code.grep`: the answer as of an older commit. (On `code.edit_context` it places the
names a caller read at a commit at the indexed head: `symbol.lines_at`.)

The index keeps one live version of each file, definition, edge and facet row: the
indexed head's. A test the head holds may have come after the commit a reader asks
about, as the regression test of a later fix does. A read at a commit keeps the head's
rows and checks every test file they name against the namespace's mirror, in one
`git cat-file --batch-check` at the commit and at the head. A file the commit does not
hold is left out. One it holds with other content than the head's stays and carries
`changed_since_at`: a test or a call added to it after the commit still links. A
coverage run, or a PR's merge, counts only at a commit the asked one contains.

The change a caller sends to `code.test_gate` is the caller's own and is read as sent,
its hunks against the head's definitions: its test files are never left out, and its
source files are compared in the same batch, so a touched definition in one that differs
at the head carries the flag too.

The commit must be one the indexed head contains, on the mirror of the namespace's
repository entry; the indexed head's full sha needs no mirror. A namespace with no indexed
head is refused before any mirror read, and one no entry indexes is refused with
`mirrors.NO_ENTRY_MIRROR`: it reads no mirror, the scalar entry's (`LOOM_CODE_*`) included. A
commit the mirror lacks or places outside the head, an abbreviation that matches more than
one object on it and no single commit, or hex git reads as a ref to a commit whose sha does
not start with it, is refused with a validation error. The refusal of a commit the mirror
lacks or places outside the head carries `reason: outside_indexed_head` (OUTSIDE_HEAD), so
a client tells a commit the index has not reached, as right after a pull, from the other
refusals. An entry's mirror still cloning, retrying a failed clone or not yet holding the
indexed head answers `BackendUnavailableError`, a retry, when this host clones or fetches
it: the read starts that clone or fetch. Otherwise (this host neither clones nor fetches
it) what the mirror lacks is refused (422). A git call that fails or times out is a retry.
No refusal falls back to an answer at the head.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from typing import Any

from server.code.app.index import commit_coverage, gitrepo, mirrors
from server.code.app.index.bootstrap import fetches_into
from server.code.app.spans import code_span
from server.code.app.symbol.test_links import Links
from server.code.domain.index.repos import repo_for_namespace
from server.code.domain.index.test_gate import is_test_path
from server.core.errors import BackendUnavailableError, ValidationError
from server.settings import settings

# The key a row whose file differs between the commit and the head carries.
CHANGED = "changed_since_at"
# A gate can name a coverage run per row, each an ancestry walk in its own git process.
# This bounds the ancestry walks one read runs at once; the files' batch runs beside them.
# not a setting: a bound on one read's walks, not a throughput to tune
_ANCESTRY_WALKS_AT_ONCE = 8
_SHA40 = re.compile(r"[0-9a-f]{40}")
# The `reason` of the refusal of a commit the indexed head does not contain.
OUTSIDE_HEAD = "outside_indexed_head"


@dataclass(frozen=True)
class AtCommit:
    sha: str  # the commit answered as of, in full
    head: str  # the indexed head the rows were read at
    git_dir: str

    @property
    def past(self) -> bool:
        """Whether the commit is older than the head, so the head's rows need checking."""
        return self.sha != self.head


@dataclass
class FilesAt:
    """The files checked at the commit: the ones it does not hold and the ones whose
    content differs at the head. A file never checked (the head's own, the caller's) is
    present as it is."""

    absent: set[str] = field(default_factory=set)
    changed: set[str] = field(default_factory=set)

    @property
    def dropped(self) -> int:
        return len(self.absent)

    def present(self, path: str) -> bool:
        return path not in self.absent

    def kept(self, rows: list[dict[str, Any]], key: str) -> list[dict[str, Any]]:
        """The rows whose `key` file is present at the commit."""
        return [r for r in rows if self.present(str(r.get(key) or ""))]

    def flag(self, rows: list[dict[str, Any]], key: str) -> list[dict[str, Any]]:
        """The rows, each flagged when its `key` file differs at the head."""
        return [{**r, CHANGED: True} if str(r.get(key) or "") in self.changed else r for r in rows]

    def block(self, at: AtCommit) -> dict[str, Any]:
        """The response's `at_commit`."""
        return {"sha": at.sha, "head": at.head, "dropped": self.dropped}


def retry(op: str, why: str) -> BackendUnavailableError:
    # half the wait before a failed clone or fetch is tried again: one under way, such as
    # the fetch of a missing head the refused read started, lands sooner. At most the 60 s
    # the SDKs wait for a `Retry-After`.
    wait = min(60, max(1, round(settings.code_bootstrap_mirror_retry_s / 2)))
    return BackendUnavailableError(
        f"{op}: `at_commit` reads the namespace's git mirror: {why}",
        operation=op,
        retry_after_s=wait,
    )


def _refused(op: str, why: str) -> ValidationError:
    return ValidationError(f"{op}: `at_commit` reads the namespace's git mirror: {why}")


async def resolve(repo: Any, org: str, ns: str, at: str, *, op: str) -> AtCommit | None:
    """The commit `at_commit` names, None for ''; the module docstring lists its 422s and 503s."""
    at = at.lower()
    if not at:
        return None
    with code_span(f"{op.removeprefix('code.')}.at_resolve"):
        head = str(await repo.get_state(org, ns, "git_head") or "")
        if not head:
            raise ValidationError(f"{op}: at_commit {at}: the namespace has no indexed head")
        if at == head.lower():
            return AtCommit(sha=head, head=head, git_dir="")
        cfg = repo_for_namespace(org, ns)
        if cfg is None:
            raise _refused(op, mirrors.NO_ENTRY_MIRROR)
        # A gap `history_dir` closes on this host (a clone, a fetch of the head) is a retry.
        git_dir, gap = await mirrors.history_dir(cfg, op=op, head=head)
        if not git_dir:
            raise retry(op, gap) if mirrors.clones_here(cfg) else _refused(op, gap)
        try:
            named, ambiguous = await gitrepo.commit_ids(git_dir, (at, head))
        except gitrepo.GitError as e:
            raise retry(op, "git did not answer") from e
        if head not in named:
            why = f"it does not hold the indexed head {head[:12]}"
            raise retry(op, f"{why} yet") if fetches_into(cfg) else _refused(op, why)
        if at in ambiguous:
            raise ValidationError(
                f"{op}: at_commit {at} is ambiguous on the mirror; give more characters"
            )
        outside = ValidationError(
            f"{op}: at_commit {at} is not a commit the indexed head contains", reason=OUTSIDE_HEAD
        )
        sha = named.get(at, "")
        if not sha:
            raise outside
        # git reads a ref name before an abbreviation: a branch named `beef` is not the
        # commit `beef` abbreviates, and git reads a full sha as the commit
        if not sha.startswith(at):
            raise ValidationError(
                f"{op}: at_commit {at} names a branch or tag on the mirror; give the full sha"
            )
        placed = await commit_coverage.covered(git_dir, sha, head)
        if placed is None:  # the mirror holds both: the ancestry walk failed
            raise retry(op, "git did not answer")
        if not placed:
            raise outside
        return AtCommit(sha=sha, head=head, git_dir=git_dir)


async def files_at(
    at: AtCommit, paths: Iterable[str], *, op: str, compare_only: Iterable[str] = ()
) -> FilesAt:
    """Which of `paths` the commit holds, and which of those and of `compare_only` differ
    between the commit and the head: one batch over both revisions, none at the head
    itself. None of `compare_only` is left out or counted as dropped."""
    wanted = {p for p in paths if p}
    compared = wanted | {p for p in compare_only if p}
    if not at.past or not compared:
        return FilesAt()
    try:
        ids = await gitrepo.blob_ids_at(at.git_dir, (at.sha, at.head), compared)
    except gitrepo.GitError as e:
        raise retry(op, f"git did not read the files at {at.sha[:12]}") from e
    then, now = ids[at.sha], ids[at.head]
    absent = {p for p in wanted if p not in then}
    return FilesAt(absent, {p for p in compared - absent if then.get(p) != now.get(p)})


async def held(at: AtCommit, commits: Iterable[str], *, op: str) -> set[str]:
    """The commits among `commits` (coverage runs, PR merges) that `at` contains: one
    ancestry question per distinct commit, remembered per pair (`commit_coverage.covered`).
    A commit the mirror lacks is not one, since the mirror holds all of `at`'s history: a
    run at a parsing commit a force push left off the head (an unchanged file keeps its
    parsing commit), or a merge a history rewrite dropped. An unanswered question about a
    commit the mirror holds is a retry. At most `_ANCESTRY_WALKS_AT_ONCE` of the walks run
    at once."""
    wanted = list(dict.fromkeys(c for c in commits if c))
    gate = asyncio.Semaphore(_ANCESTRY_WALKS_AT_ONCE)

    async def walk(commit: str) -> bool | None:
        async with gate:
            return await commit_coverage.covered(at.git_dir, commit, at.sha)

    placed = await asyncio.gather(*map(walk, wanted))
    unknown = [c for c, ok in zip(wanted, placed, strict=True) if ok is None]
    try:
        on_mirror = (await gitrepo.commit_ids(at.git_dir, unknown))[0] if unknown else {}
    except gitrepo.GitError as e:
        raise retry(op, "git did not answer") from e
    if on_mirror:
        raise retry(op, "git did not answer")
    return {c for c, ok in zip(wanted, placed, strict=True) if ok}


async def merges_held(at: AtCommit, merges: Iterable[str], *, op: str) -> set[str]:
    """The PR merge commits among `merges` (newest first) that `at` contains: those on its
    first-parent line down to the oldest of them (the whole line when the mirror lacks that
    one), read in one `git rev-list`, and the rest by the ancestry walk of `held` (a merge
    after `at`, one off the line, or all of them when the line cannot be read). The bound
    only saves the walk: a merge the line read misses is still walked."""
    wanted = [m for m in dict.fromkeys(merges) if _SHA40.fullmatch(m)]
    if not wanted:
        return set()
    try:
        out = await gitrepo.run(
            at.git_dir,
            "rev-list",
            "--first-parent",
            "--ignore-missing",
            at.sha,
            f"^{wanted[-1]}",
            "--",
        )
    except gitrepo.GitError:
        out = ""
    line = set(out.split())
    on_line = {m for m in wanted if m in line}
    return on_line | await held(at, (m for m in wanted if m not in on_line), op=op)


async def gate_inputs(
    at: AtCommit,
    links: Links,
    test_map: list[dict[str, Any]],
    paths: list[str],
    *,
    op: str,
) -> tuple[Links, list[dict[str, Any]], FilesAt]:
    """`code.test_gate`'s links, test map and checked files as of the commit: every test
    file the index rows name checked in one batch, and `paths`, the change's files: its
    source files are compared in the same batch, its test files stay as sent. The coverage
    runs at commits the commit does not contain are left out with the coverage rows they
    alone measured. A node outside a test file stays: a call chain passes it."""
    if not at.past:
        return links, test_map, FilesAt()
    sent = {p for p in paths if is_test_path(p)}
    measured = links.measured
    seen, runs = await asyncio.gather(
        files_at(
            at,
            _test_paths(links, test_map) - sent,
            op=op,
            compare_only=(p for p in paths if p not in sent),
        ),
        held(at, (str(m.get("commit") or "") for m in measured.values()), op=op),
    )
    kept = {sid: m for sid, m in measured.items() if str(m.get("commit") or "") in runs}
    executed = {sid for sid, m in kept.items() if m.get("executed")}
    coverage = [
        {**c, "roots": roots}
        for c in seen.kept(links.coverage, "test_path")
        if (roots := [r for r in c.get("roots") or () if r in executed])
    ]
    past = replace(
        links,
        impacted={
            sid: v
            for sid, v in links.impacted.items()
            if not is_test_path(p := str(v.get("path") or "")) or seen.present(p)
        },
        neighbors=seen.kept(links.neighbors, "path"),
        measured=kept,
        coverage=coverage,
        named={tp: src for tp, src in links.named.items() if seen.present(tp)},
    )
    return past, seen.kept(test_map, "test_path"), seen


def _test_paths(links: Links, test_map: list[dict[str, Any]]) -> set[str]:
    """Every test file the index rows of the gate name."""
    nodes = (str(v.get("path") or "") for v in links.impacted.values())
    return {
        *(p for p in nodes if is_test_path(p)),
        *(str(n.get("path") or "") for n in links.neighbors),
        *links.named,
        *(str(c.get("test_path") or "") for c in links.coverage),
        *(str(t.get("test_path") or "") for t in test_map),
    } - {""}
