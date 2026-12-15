"""Facts of the git checkout a `loom docs`, `loom rename-plan` or `loom why` command runs
in, read with `git` itself, and the comparison of a marked repository section with the
checkout's copy.

Each read answers None or '' where git is missing, slow, or the directory is not a
checkout: a command then acts as it would outside one."""

from __future__ import annotations

import os
import re
import subprocess
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Literal

from loom._section_split import hashed_sections, text_sha256

GIT_TIMEOUT_S = 1.0  # one read of local refs or config; a hung git never holds a command
LIST_TIMEOUT_S = 30.0  # a listing of a large checkout's files or changes, or a walk of its history
# One walk of the history near HEAD (the remote branches holding it, a merge base) or a
# diff of one file: a command that reads where its lines are waits no longer.
NEAR_TIMEOUT_S = 5.0
# A larger file is not read, so its sections are not compared.
LOCAL_FILE_MAX_BYTES = 1024 * 1024
# A commit as a person or the server names one; any other text is never passed to git,
# which would read one starting with '-' as an option.
COMMIT = re.compile(r"[0-9a-fA-F]{7,40}")
# What the checkout's copy of a section means, as tests/fixtures/checkout_compare/cases.json
# pins it for this module and the file hook.
Verdict = Literal["equal", "different", "predates", "changes", "still_names"]


def run_git(
    args: Sequence[str], cwd: str | None, timeout: float = GIT_TIMEOUT_S
) -> tuple[int, bytes] | None:
    """`git <args>`'s exit code and standard output; None when git is missing or does not
    finish within `timeout` seconds."""
    try:
        done = subprocess.run(
            ["git", *args],
            cwd=cwd,
            capture_output=True,
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return done.returncode, done.stdout


def git(args: Sequence[str], cwd: str | None = None, timeout: float = GIT_TIMEOUT_S) -> str | None:
    """`git <args>`'s standard output without its line end; None when git is missing, does
    not finish within `timeout` seconds, exits non-zero or prints what does not decode (a
    path or remote URL that is not UTF-8)."""
    done = run_git(args, cwd, timeout)
    if done is None or done[0] != 0:
        return None
    try:
        return done[1].decode("utf-8").rstrip("\n")
    except UnicodeDecodeError:
        return None


def toplevel(cwd: str | None = None) -> str | None:
    """The root of the checkout holding `cwd`, a name that is not UTF-8 decoded as the
    file system's (`os.fsdecode`); None outside one."""
    done = run_git(["rev-parse", "--show-toplevel"], cwd)
    if done is None or done[0] != 0:
        return None
    return os.fsdecode(done[1].rstrip(b"\n")) or None


def origin_repo(cwd: str | None = None) -> str:
    """The URL of the checkout's `origin` remote, which the server matches to a configured
    repository; '' outside a checkout or without that remote."""
    return git(["config", "--get", "remote.origin.url"], cwd) or ""


def trunk_ref(root: str | None = None) -> str:
    """The ref the checkout's trunk is read at: `origin/HEAD`'s target, else `origin/main`
    when that ref exists, else `main`."""
    head = git(["symbolic-ref", "--short", "refs/remotes/origin/HEAD"], root)
    if head:
        return head
    if git(["rev-parse", "--verify", "--quiet", "refs/remotes/origin/main"], root) is not None:
        return "origin/main"
    return "main"


def branch_base(root: str, base: str, timeout: float = LIST_TIMEOUT_S) -> str | None:
    """The commit HEAD and `base` share; None when the checkout does not hold `base` or the
    history down to it (a shallow clone), or git does not answer within `timeout` seconds."""
    if base.startswith("-"):  # a ref git would read as an option
        return None
    return git(["merge-base", "HEAD", base], root, timeout) or None


def _paths(listing: str | None) -> list[str] | None:
    return None if listing is None else [p for p in listing.split("\0") if p]


def changed_files(root: str, since: str) -> list[str] | None:
    """The files of the checkout at `root` added or changed since commit `since`, the
    working tree's changes included and deletions left out, then the untracked files git
    does not ignore; paths from the root. None when git cannot list them."""
    changed = _paths(
        git(
            ["diff", "--name-only", "--no-renames", "--diff-filter=d", "-z", since],
            root,
            LIST_TIMEOUT_S,
        )
    )
    untracked = listed_files(root, others_only=True)
    if changed is None or untracked is None:
        return None
    return list(dict.fromkeys([*changed, *untracked]))


def listed_files(
    cwd: str | None, paths: Sequence[str] = (), *, others_only: bool = False
) -> list[str] | None:
    """The files of the checkout holding `cwd` that git tracks or would (untracked and not
    ignored), at or under `paths` (from `cwd`; all of them for none), as paths from the
    checkout root. `others_only`: the untracked ones alone. None when git cannot list
    them."""
    which = ["--others"] if others_only else ["--cached", "--others"]
    args = ["ls-files", *which, "--exclude-standard", "--full-name", "-z", "--", *paths]
    return _paths(git(args, cwd, LIST_TIMEOUT_S))


def commits_ahead(root: str | None, commit: str, ref: str) -> int | None:
    """How many commits `ref` holds that `commit` does not; None when either is unknown to
    the checkout, or `commit` (the server's) is not 7 to 40 hex characters, which git could
    read as an option."""
    if not COMMIT.fullmatch(commit):
        return None
    count = git(["rev-list", "--count", f"{commit}..{ref}"], root)
    return int(count) if count and count.isdigit() else None


def canonical_remote(url: str) -> str:
    """`host/owner/name` of a remote URL or a host/owner/name reference, lowercased, with
    the scheme, user info (credentials included), port and `.git` dropped, as the server
    derives a repository's id from its remote; '' for a reference that states no host."""
    u = re.sub(r"^[a-z+]+://", "", url.strip(), flags=re.I)
    u = re.sub(r"^[^@/]+@", "", u)
    u = re.sub(r":(\d+)?/", "/", u, count=1).replace(":", "/", 1)
    u = re.sub(r"\.git$", "", u.rstrip("/"), flags=re.I).rstrip("/").lower()
    parts = [p for p in u.split("/") if p]
    return "/".join(parts[:3]) if len(parts) >= 3 else ""


@dataclass(frozen=True, slots=True)
class Checkout:
    """The checkout a command runs in."""

    root: str
    # Its origin as `canonical_remote` gives it, never the URL itself, which can hold a
    # credential; '' without an origin that names a host, owner and name.
    remote: str
    head_sha: str
    # HEAD's branch; 'HEAD' when detached.
    branch: str


def find(cwd: str | None = None) -> Checkout | None:
    """The checkout holding `cwd` (the current directory for None); None outside one, or
    in one with no commit yet."""
    root = toplevel(cwd)
    head = git(["rev-parse", "HEAD"], root) if root else None
    if root is None or not head:
        return None
    branch = git(["rev-parse", "--abbrev-ref", "HEAD"], root) or ""
    return Checkout(root, canonical_remote(origin_repo(root)), head, branch)


def relative_path(checkout: Checkout, path: str, *, cwd: str | None = None) -> str:
    """`path`, given from `cwd` (the current directory for None) or absolute, as a path
    from the checkout's root with `/` between its parts; ValueError for one outside the
    checkout. The file need not exist: one deleted here still names its lines."""
    top = os.path.realpath(checkout.root)
    full = os.path.realpath(os.path.join(cwd or os.getcwd(), path))
    rel = os.path.relpath(full, top)
    if rel == os.pardir or rel.startswith(os.pardir + os.sep) or rel == os.curdir:
        raise ValueError(f"{path} is not a file of the checkout at {checkout.root}")
    return rel.replace(os.sep, "/")


def pushed_commit(checkout: Checkout) -> str:
    """The newest commit of HEAD's history that the remote's default branch holds: HEAD
    itself once it is pushed there, else where HEAD's branch left it; with no default
    branch known, where HEAD's history meets its upstream. '' when git names none."""
    return (
        branch_base(checkout.root, "refs/remotes/origin/HEAD", NEAR_TIMEOUT_S)
        or branch_base(checkout.root, "@{upstream}", NEAR_TIMEOUT_S)
        or ""
    )


def differs(checkout: Checkout, rel: str, commit: str) -> bool:
    """Whether the checkout's file `rel` differs from its copy in `commit`: uncommitted
    edits and commits since both count. False when git cannot tell, or `commit` is not 7 to
    40 hex characters."""
    if not COMMIT.fullmatch(commit):
        return False
    done = run_git(["diff", "--quiet", commit, "--", rel], checkout.root, NEAR_TIMEOUT_S)
    return done is not None and done[0] == 1


def owner_name(url: str) -> str:
    """`owner/name`, lowercased, of a remote URL or a repository name; '' for one that names
    no owner and name."""
    parts = [p for p in re.split(r"[:/]", url.strip().rstrip("/").removesuffix(".git")) if p]
    return f"{parts[-2]}/{parts[-1]}".lower() if len(parts) >= 2 else ""


def file_in_checkout(target: str) -> tuple[str, str] | None:
    """(its path from the checkout root, the checkout's origin URL) when `target` is a file
    of the checkout holding the current directory and that checkout has an origin; None
    otherwise."""
    if not os.path.isfile(target) or (root := toplevel()) is None:
        return None
    path = os.path.relpath(os.path.realpath(target), os.path.realpath(root))
    origin = origin_repo(root)
    if path == os.pardir or path.startswith(os.pardir + os.sep) or not origin:
        return None
    return path.replace(os.sep, "/"), origin


def checkout_verdict(
    *,
    local_sha: str,
    trunk_sha: str,
    marked: bool,
    contains_marking: bool | None,
    base_sha: str | None,
    cites_gone: str,
) -> Verdict:
    """What the checkout's copy of a section means for its mark: `equal` to trunk's text;
    `different` when unmarked or when git answered neither containment nor a merge base;
    marked and the branch changed it (`changes`, or `still_names` while it still cites a
    gone name); marked and it predates the commit that marked it (`predates`).
    `local_sha` is '' when the section is not in the checkout's file, `base_sha` '' when
    it was not at the merge base and None when no merge base was read, `contains_marking`
    None when unknown."""
    if local_sha and local_sha == trunk_sha:
        return "equal"
    if not marked or (contains_marking is None and base_sha is None):
        return "different"
    changed = contains_marking is True or (base_sha is not None and local_sha != base_sha)
    if not changed:
        return "predates"
    return "still_names" if cites_gone else "changes"


def is_ancestor(commit: str, root: str | None = None) -> bool | None:
    """Whether the checkout's HEAD holds `commit`; None when the checkout does not know the
    commit or git does not answer."""
    done = run_git(["merge-base", "--is-ancestor", commit, "HEAD"], root)
    return {0: True, 1: False}.get(done[0]) if done is not None else None


def merge_base(commit: str, known: bool | None, root: str | None = None) -> str | None:
    """The merge base of HEAD with `commit` when the checkout knows the commit (`known`,
    as is_ancestor answered), else with `origin/HEAD`; None when git reads none."""
    ref = commit if known is not None else "refs/remotes/origin/HEAD"
    return git(["merge-base", "HEAD", ref], root) or None


def show(base: str, path: str, root: str | None = None) -> str | None:
    """The file at `path` (from the checkout's root) in commit `base`; '' when the commit
    has no such file, None when git does not answer or the file is over
    LOCAL_FILE_MAX_BYTES, which the file hook's git read does not hold either."""
    done = run_git(["show", f"{base}:{path}"], root)
    if done is None or len(done[1]) > LOCAL_FILE_MAX_BYTES:
        return None
    return done[1].decode("utf-8", errors="replace") if done[0] == 0 else ""


class FileCopy:
    """A file's text, split into its hashed sections once."""

    def __init__(self, text: str) -> None:
        self.text = text
        self.sections = hashed_sections(text)

    def section(self, section_path: Sequence[str], ordinal: int) -> tuple[str, str] | None:
        """(text hash, text) of the section at heading path `section_path` (the preamble
        for none), the `ordinal`-th of that path: its body, or for a heading whose own
        body is empty its subtree. None when the file has no such section."""
        sections, want = self.sections, tuple(section_path)
        for i, s in enumerate(sections):
            if s.path != want or s.ordinal != ordinal:
                continue
            end = s.end
            if s.subtree_sha256:
                later = (j for j in range(i + 1, len(sections)) if sections[j].depth <= s.depth)
                end = next((sections[j - 1].end for j in later), len(self.text))
            return text_sha256(s), self.text[s.start : end]
        return None


def local_text(root: str, path: str) -> str | None:
    """The checkout's file at `path` (from its root); None when it is not read: missing,
    outside the checkout, not a file, over LOCAL_FILE_MAX_BYTES or unreadable."""
    top = os.path.realpath(root)
    target = os.path.realpath(os.path.join(top, path))
    if not target.startswith(top + os.sep):
        return None
    try:
        if os.path.getsize(target) > LOCAL_FILE_MAX_BYTES:
            return None
        with open(target, encoding="utf-8", errors="replace", newline="") as f:
            return f.read()
    except OSError:
        return None


def cited_name(text: str, names: Sequence[str]) -> str:
    """The first of `names` that `text` cites as a word, '' for none: a superset of the
    server's citation rule, so an uncertain case still names the name."""
    for name in names:
        if name and re.search(rf"(?<![\w.:]){re.escape(name)}(?!\w)", text):
            return name
    return ""


class CheckoutCopies:
    """The comparisons of one command in the checkout at `root`: each git read, and each
    file read and split, once."""

    def __init__(self, root: str) -> None:
        self.root = root
        self._known: dict[str, bool | None] = {}
        self._bases: dict[str, str | None] = {}
        self._files: dict[tuple[str, str], FileCopy | None] = {}

    def verdict(
        self,
        path: str,
        section_path: Sequence[str],
        ordinal: int,
        *,
        trunk_sha: str,
        commit: str,
        gone_names: Sequence[str],
    ) -> Verdict | None:
        """The verdict of the section at `section_path`/`ordinal` of the checkout's file
        `path`, whose text hash on trunk is `trunk_sha`, marked by `commit` (unmarked when
        it is not a hex sha) with `gone_names` gone on trunk; None when the file is not
        read, which compares nothing. Git is asked only for a marked copy that differs
        from trunk's."""
        local = self._file("", path, lambda: local_text(self.root, path))
        if local is None:
            return None
        found = local.section(section_path, ordinal)
        local_sha = found[0] if found else ""
        marked = COMMIT.fullmatch(commit) is not None
        contains = base_sha = None
        if marked and not (local_sha and local_sha == trunk_sha):
            if commit not in self._known:
                self._known[commit] = is_ancestor(commit, self.root)
            contains = self._known[commit]
            if contains is not True:
                base_sha = self._base_sha(commit, contains, path, section_path, ordinal)
        return checkout_verdict(
            local_sha=local_sha,
            trunk_sha=trunk_sha,
            marked=marked,
            contains_marking=contains,
            base_sha=base_sha,
            cites_gone=cited_name(found[1], gone_names) if found else "",
        )

    def _base_sha(
        self,
        commit: str,
        contains: bool | None,
        path: str,
        section_path: Sequence[str],
        ordinal: int,
    ) -> str | None:
        """The section's text hash at the merge base: '' when it was not there, None when
        no merge base or file was read."""
        key = commit if contains is not None else ""
        if key not in self._bases:
            self._bases[key] = merge_base(commit, contains, self.root)
        base = self._bases[key]
        if base is None:
            return None
        copy = self._file(base, path, lambda: show(base, path, self.root))
        if copy is None:
            return None
        found = copy.section(section_path, ordinal)
        return found[0] if found else ""

    def _file(self, at: str, path: str, read: Callable[[], str | None]) -> FileCopy | None:
        """The file at `path` in commit `at` ('' for the checkout's own copy), read with
        `read` and split once; None when it was not read."""
        if (at, path) not in self._files:
            text = read()
            self._files[at, path] = None if text is None else FileCopy(text)
        return self._files[at, path]
