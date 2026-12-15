"""The code facts a memory's code links are made of and checked against: which trunk
namespace a repository's links live in, the indexed head, the paths a commit range kept,
moved or deleted, and the definitions a file holds at a commit. Those are parsed from the
file in the bare mirror, so they are the commit's own; the index only proposes
candidates.

No git starts on a host without the mirror: a link pass asks `mirror_gap` before a
repository's reads, a lesson read asks `mirror_here` or `mirrors.present_dir`, and
`descends`, which a guidance read asks on every host, asks for itself."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from itertools import batched
from typing import Any

from server.code.app.index import gitrepo, mirrors
from server.code.app.index.bootstrap import holds
from server.code.app.index.denylist import (
    Denylist,
    indexes_symbols,
    load_denylist,
    takes_path,
    under_prefixes,
)
from server.code.domain.anchor import Definition
from server.code.domain.declaration import edit_pattern
from server.code.domain.definitions import definitions
from server.code.domain.extract.treesitter import ParsedFile
from server.code.domain.index.remote import repo_tag
from server.code.domain.index.repos import (
    RepoConfig,
    configured_repos,
    externally_indexed,
    repo_for_namespace,
    repo_members,
)
from server.code.domain.index.state import StateEntry
from server.code.store.index import CodeRepo
from server.code.store.index.files import GLOB_PREFIXES_MAX
from server.settings import settings

log = logging.getLogger(__name__)

# what `grep_lines` raises, for its caller to catch
GrepTimedOut = gitrepo.GrepTimedOut
PathsTooLong = gitrepo.PathsTooLong


def trunk_namespace(org: str, namespace: str) -> str:
    """The repository's trunk code namespace for any of its branch namespaces; '' when
    `namespace` indexes no repository."""
    cfg = repo_for_namespace(org, namespace)
    if cfg is None:
        return ""
    members = repo_members(org, cfg.repo)
    return members[0].namespace if members else namespace


def namespace_for_tags(org: str, tags: list[str]) -> str:
    """The trunk namespace of the repository a `repo:<id>` tag names; '' when none does."""
    wanted = {t for t in tags if t.startswith("repo:")}
    if not wanted:
        return ""
    for cfg in configured_repos():
        if cfg.org == org and repo_tag(cfg.git_remote or cfg.repo) in wanted:
            return trunk_namespace(org, cfg.namespace)
    return ""


def trunk_entries(org: str) -> dict[str, RepoConfig]:
    """`repo:` tag -> the trunk entry of the org's repository it names, for the tag of
    every entry's own remote (a fork's too), in one pass over one registry snapshot.
    Where two repositories share a remote, the first configured entry's decides."""
    entries = [cfg for cfg in configured_repos() if cfg.org == org]
    members: dict[str, list[RepoConfig]] = {}
    for cfg in entries:
        members.setdefault(cfg.repo, []).append(cfg)
    trunks = {repo: repo_members(org, repo, group)[0] for repo, group in members.items()}
    by_tag: dict[str, RepoConfig] = {}
    for cfg in entries:
        by_tag.setdefault(repo_tag(cfg.git_remote or cfg.repo), trunks[cfg.repo])
    return by_tag


def entry_for_tag(org: str, tag: str) -> RepoConfig | None:
    """The trunk entry of the repository a `repo:` tag names; None when none is
    configured."""
    return trunk_entries(org).get(tag)


def code_namespaces() -> list[str]:
    """Every configured repository branch's code namespace."""
    return sorted({cfg.namespace for cfg in configured_repos()})


def configured_code_namespaces() -> list[list[str]]:
    """Every configured repository branch as [org, code namespace]: two orgs may share
    a namespace name."""
    return [list(r) for r in sorted({(cfg.org, cfg.namespace) for cfg in configured_repos()})]


async def indexed_head(org: str, namespace: str) -> str:
    """The commit the namespace's fast tier has ingested; '' before its first pass."""
    return await CodeRepo().get_state(org, namespace, "git_head")


async def caught_up_heads(org: str, namespaces: Sequence[str]) -> dict[str, str]:
    """Indexed heads that include the latest fetched tip of their branch."""
    from server.code.app.common import mirror_fetch_overdue
    from server.code.app.index_status import published_clone_head

    states = await CodeRepo().all_state_many([(org, ns) for ns in namespaces])
    caught_up = {}
    for (_, ns), state in states.items():
        cfg = repo_for_namespace(org, ns)
        if cfg is None or mirror_fetch_overdue((state.get("clone_head") or {}).get("updated_at")):
            continue
        tip = published_clone_head(state, cfg.git_branch)
        if tip and (state.get("git_head") or {}).get("value") == tip:
            caught_up[ns] = tip
    return caught_up


async def kept_paths(org: str, namespace: str, base: str, head: str) -> dict[str, str] | None:
    """path -> its path at `head` ('' = deleted) for the paths `base..head` changed;
    None when `base` is not an ancestor of `head` (a force-push) or git cannot tell."""
    cfg = repo_for_namespace(org, namespace)
    if cfg is None or not base or not head:
        return None
    try:
        if not await gitrepo.is_ancestor(cfg.git_dir, base, head):
            return None
        return await gitrepo.diff_paths_renamed(cfg.git_dir, base, head)
    except gitrepo.GitError as e:
        log.warning(
            "memory links: %s..%s of %s unread, rechecked in full: %s", base, head, namespace, e
        )
        return None


async def mirror_gap(org: str, namespace: str) -> str:
    """Why this host has no mirror of the namespace's repository to read, in
    `mirrors.history_dir`'s words; '' when it has one. A link pass asks before a
    repository's reads below, which run git on the mirror: without one it leaves the
    repository alone and says why. It starts no clone: an entry's first clone is the
    ingest pass's, which records its stage."""
    return (await mirrors.history_dir(repo_for_namespace(org, namespace), clone=False))[1]


async def descends(org: str, namespace: str, ancestor: str, descendant: str) -> bool:
    """Whether `descendant` has `ancestor` in its history; False also when git cannot
    tell (a commit it does not know, an unreadable mirror) and on a host without the
    mirror, where no git is started (a guidance read asks this on every host)."""
    if not ancestor or not descendant:
        return False
    git_dir = await mirrors.present_dir(repo_for_namespace(org, namespace))
    return bool(git_dir) and bool(await gitrepo.is_ancestor(git_dir, ancestor, descendant))


async def commits_after(org: str, namespace: str, base: str, head: str) -> list[str]:
    """The commits `base..head`, `head` among them."""
    cfg = repo_for_namespace(org, namespace)
    if cfg is None or not base or not head:
        return []
    out = await gitrepo.run(cfg.git_dir, "rev-list", "--end-of-options", f"{base}..{head}")
    return out.split()


async def edits_of(
    org: str, namespace: str, base: str, head: str, path: str, name: str
) -> list[tuple[str, str]] | None:
    """(commit, its first parent) of each commit of `base..head` that can change whether
    `path` defines the dotted `name` (`declaration.edit_pattern`), oldest first; None
    when `base` is not an ancestor of `head` or git cannot tell."""
    cfg = repo_for_namespace(org, namespace)
    if cfg is None or not base or not head:
        return None
    try:
        if not await gitrepo.is_ancestor(cfg.git_dir, base, head):
            return None
        return await gitrepo.edits_of(cfg.git_dir, base, head, path, edit_pattern(name, path))
    except gitrepo.GitError:
        return None


async def touched_paths(org: str, namespace: str, base: str, head: str) -> set[str] | None:
    """The paths at `head` that `base..head` added or changed (no rename detection: what
    a rename brought in counts as added); None when `base` is not an ancestor of `head`
    or git cannot tell."""
    cfg = repo_for_namespace(org, namespace)
    if cfg is None or not base or not head:
        return None
    try:
        if not await gitrepo.is_ancestor(cfg.git_dir, base, head):
            return None
        entries = await gitrepo.diff_files(cfg.git_dir, base, head)
    except gitrepo.GitError:
        return None
    return {e.path for e in entries if e.status != "D"}


@dataclass(frozen=True)
class IngestScope:
    """What the ingest of an entry reads at one commit: its prefixes and its denylist."""

    cfg: RepoConfig
    denylist: Denylist

    def under(self, path: str) -> bool:
        """`path` is under the entry's prefixes, before its denylist is matched."""
        return under_prefixes(self.cfg.path_prefixes, path)

    def takes(self, path: str) -> bool:
        """`path` is read by the ingest, its definitions indexed, by its name."""
        return takes_path(self.cfg.path_prefixes, self.denylist, path, declared=True)


async def ingest_scope(org: str, namespace: str, commit: str) -> IngestScope | None:
    """The entry's ingest scope at `commit` (an ignore file git cannot read gives no
    patterns, as for the ingest); None when no repository indexes `namespace`."""
    cfg = repo_for_namespace(org, namespace)
    if cfg is None:
        return None
    return IngestScope(cfg, await load_denylist(cfg, commit, gitrepo.show_file))


async def grep_words(
    scope: IngestScope, commit: str, literal: str, paths: list[str], *, limit: int
) -> list[str] | None:
    """Up to `limit` of `paths` whose text at `commit` holds the word `literal`, read
    from the mirror; an empty list for paths too many to pass to git or to search in its
    time (the index decides, as for a range too wide); None when git cannot tell."""
    return await _grep(scope, commit, literal, paths, limit=limit, word=True)


async def grep_lines(
    scope: IngestScope, commit: str, lines: Sequence[str], paths: list[str], *, limit: int
) -> list[str] | None:
    """Up to `limit` of `paths` whose text at `commit` holds one of `lines` as written.
    None when git cannot tell, and for arguments too long to pass to git: no index
    answers for a line, so a search cut short found nothing out. One git does not finish
    in its time raises `GrepTimedOut`, and one whose `paths` alone are too long to pass
    raises `PathsTooLong`: the same paths fail the same way for any lines."""
    return await _grep(scope, commit, list(lines), paths, limit=limit, word=False)


async def _grep(
    scope: IngestScope,
    commit: str,
    literal: str | list[str],
    paths: list[str],
    *,
    limit: int,
    word: bool,
) -> list[str] | None:
    if not paths or not literal:
        return []
    try:
        return await gitrepo.grep_paths(
            scope.cfg.git_dir,
            commit,
            literal,
            tuple(paths),
            limit=limit,
            literal_paths=True,
            word=word,
        )
    except (gitrepo.ArgumentsTooLong, gitrepo.GrepTimedOut) as e:
        log.warning(  # a missing link the mirror could have followed reads as the index says
            "memory links: mirror search for %s over %d paths of %s cut short: %s",
            # a line of source may hold a literal: only how many were searched for
            literal if isinstance(literal, str) else f"{len(literal)} of its lines",
            len(paths),
            scope.cfg.namespace,
            type(e).__name__,
        )
        if not word and isinstance(e, (GrepTimedOut, PathsTooLong)):
            raise
        return [] if word else None
    except gitrepo.GitError:
        return None


async def indexed_names(scope: IngestScope, commit: str, path: str) -> set[str] | None:
    """The qualified names `path` defines at `commit`, read once for both questions: None
    when the ingest would not index its definitions (over the byte cap, refused by its
    content) or the commit has no such file. A file that does not parse raises
    `ParseFailed`."""
    try:
        data = await gitrepo.file_at(
            scope.cfg.git_dir, commit, path, max_bytes=settings.code_ingest_max_file_bytes
        )
    except gitrepo.BlobTooLarge:
        return None
    if data is None or not indexes_symbols(scope.denylist.refusal(path, data)):
        return None
    pf = await asyncio.to_thread(_parse, path, data)
    return {s.qualified_name for s in pf.symbols} if pf is not None else set()


async def renamed_from(
    org: str, namespace: str, base: str, head: str, paths: list[str]
) -> dict[str, str] | None:
    """path at `head` -> its path at `base` for those of `paths` renamed since; None when
    `base` is not an ancestor of `head` or git cannot tell."""
    cfg = repo_for_namespace(org, namespace)
    if cfg is None or not base or not head:
        return None
    try:
        if not await gitrepo.is_ancestor(cfg.git_dir, base, head):
            return None
        return await gitrepo.renamed_from(cfg.git_dir, base, head, paths)
    except gitrepo.GitError:
        return None


async def candidates(
    org: str,
    namespace: str,
    *,
    names: list[str] | None = None,
    qualified_names: list[str] | None = None,
) -> list[Definition]:
    """Indexed tree-sitter definitions by bare name or qualified name, with their kind
    and the lines of every overload of a name in a file (the first start, the last end):
    where to look, to be confirmed with `parsed`."""
    rows = await CodeRepo().parser_definitions(
        org, namespace, names=names, qualified_names=qualified_names
    )
    return _definitions(rows)


async def symbol_definitions(
    org: str, namespace: str, mention: str, *, file: str, limit: int
) -> tuple[list[Definition], bool]:
    """The definitions `mention` names (`anchor.names_symbol`), of `file` unless it is ''
    (`anchor.path_matches`), in (path, qualified_name) order from a read of at most
    `limit` rows, and whether the read held more: a definition that names it was not
    read."""
    rows, cut = await CodeRepo().symbol_definitions(org, namespace, mention, file=file, limit=limit)
    return _definitions(rows), cut


async def file_candidates(
    org: str, namespace: str, path: str, *, names: list[str], qualified_names: list[str]
) -> list[Definition]:
    """`candidates` defined in `path`, read from that file's rows alone: a bare name the
    whole repository defines costs what its definitions in `path` cost."""
    rows = await CodeRepo().file_parser_definitions(
        org, namespace, path, names=names, qualified_names=qualified_names
    )
    return _definitions(rows)


def _definitions(rows: Iterable[Mapping[str, Any]]) -> list[Definition]:
    """One definition per (path, qualified_name) of `rows`, in their order, spanning its
    overloads."""
    unique: dict[tuple[str, str], Definition] = {}
    for r in rows:
        d = Definition(
            path=str(r["path"]),
            qualified_name=str(r["qualified_name"]),
            name=str(r.get("name") or ""),
            symbol_id=str(r["symbol_id"]),
            start_line=int(r.get("start_line") or 0),
            end_line=int(r.get("end_line") or 0),
            kind=str(r.get("kind") or ""),
        )
        held = unique.get((d.path, d.qualified_name))
        if held is not None:
            d = replace(
                d,
                start_line=min(held.start_line, d.start_line),
                end_line=max(held.end_line, d.end_line),
            )
        unique[(d.path, d.qualified_name)] = d
    return list(unique.values())


@dataclass(frozen=True)
class IndexedFile:
    """A file as the index holds it: its blob and the commit it was parsed at."""

    blob_sha: str
    indexed_commit: str


async def indexed_files(org: str, namespace: str, paths: list[str]) -> dict[str, IndexedFile]:
    """Each live indexed file of `paths`; a file the index does not hold is absent."""
    rows = await CodeRepo().file_rows_for_paths(org, namespace, paths)
    return {p: IndexedFile(str(r["blob_sha"]), str(r["indexed_commit"])) for p, r in rows.items()}


class ParseFailed(Exception):
    """A file the parser failed on: its missing symbols are no evidence of removal."""

    def __init__(self, path: str, error: str) -> None:
        super().__init__(f"{path}: {error}")
        self.path = path


def _parse(path: str, source: bytes) -> ParsedFile | None:
    """The index's parse of `path`; None for a file it does not index. A parse that
    failed raises `ParseFailed`."""
    from server.code.app.index.ingest_parse import parse_for_ingest

    pf, error = parse_for_ingest(path, source)
    if error:
        raise ParseFailed(path, error)
    return pf


@dataclass(frozen=True)
class FileAt:
    """A file at a commit as the index reads it: its lines and its definitions."""

    lines: list[str]
    defs: list[Definition]


async def mirror_here(org: str, namespace: str, head: str) -> bool:
    """Whether this host's mirror holds `head` now; never waits. A host without the
    mirror starts its clone in the background and answers False; one without `head`
    answers False and fetches the branch only when `head` is the namespace's indexed
    head (a PR head is not on the branch, so a fetch would not bring it)."""
    cfg = repo_for_namespace(org, namespace)
    git_dir, _gap = await mirrors.history_dir(cfg)
    if not git_dir:
        return False

    async def _indexed() -> bool:
        return await indexed_head(org, namespace) == head

    return await holds(cfg, head, fetchable=_indexed)


async def has_commit(org: str, namespace: str, sha: str) -> bool:
    """Whether the repository's mirror holds commit `sha`; one it cannot read raises."""
    cfg = repo_for_namespace(org, namespace)
    if cfg is None:
        raise gitrepo.GitError(f"no repository indexes {namespace}")
    return await gitrepo.has_commit(cfg.git_dir, sha)


async def parsed(
    org: str, namespace: str, commit: str, path: str, *, named: str = ""
) -> FileAt | None:
    """`path` at `commit` from the bare mirror with its definitions (with `named`, only
    those of that bare name, without rename shapes); None when the commit has no such
    file. A mirror that cannot be read or a file that does not parse raises."""
    data = await _file_at(org, namespace, commit, path)
    if data is None:
        return None
    # parsing and fingerprinting is CPU work: off the event loop
    return await asyncio.to_thread(file_at, path, data, named)


async def parsed_link_paths(
    org: str, namespace: str, commit: str, paths: Sequence[str], *, named: str
) -> list[FileAt | None]:
    """Read the files of a mirror already checked for the commit."""
    return await asyncio.gather(
        *(parsed(org, namespace, commit, path, named=named) for path in paths)
    )


async def parsed_link_path(
    org: str, namespace: str, commit: str, path: str, *, named: str
) -> list[FileAt | None] | None:
    """Read one lesson file, checking mirror availability if the local read misses."""
    if local := await _parsed_local_commit(org, namespace, commit, path, named):
        return [local]
    if not await mirror_here(org, namespace, commit):
        return None
    return [await parsed(org, namespace, commit, path, named=named)]


async def _parsed_local_commit(
    org: str, namespace: str, commit: str, path: str, named: str
) -> FileAt | None:
    cfg = repo_for_namespace(org, namespace)
    git_dir = await mirrors.present_dir(cfg)
    if not git_dir:
        return None
    try:
        data = await gitrepo.show_local_commit_file(
            git_dir, commit, path, settings.code_ingest_max_file_bytes
        )
    except gitrepo.BlobTooLarge:
        raise ParseFailed(path, "over code_ingest_max_file_bytes") from None
    except gitrepo.GitError:
        return None
    return await asyncio.to_thread(file_at, path, data, named) if data is not None else None


async def _file_at(org: str, namespace: str, commit: str, path: str) -> bytes | None:
    """`path` at `commit` from the bare mirror; None when the commit has no such file. A
    mirror that cannot be read raises; a file over `code_ingest_max_file_bytes` raises
    `ParseFailed`, unread."""
    if not commit or not path:
        return None
    cfg = repo_for_namespace(org, namespace)
    if cfg is None:
        raise gitrepo.GitError(f"no repository indexes {namespace}")
    try:
        cap = settings.code_ingest_max_file_bytes
        return await gitrepo.file_at(cfg.git_dir, commit, path, max_bytes=cap)
    except gitrepo.BlobTooLarge:
        raise ParseFailed(path, "over code_ingest_max_file_bytes") from None


async def names_at(org: str, namespace: str, commit: str, path: str) -> set[str] | None:
    """The qualified names `path` defines at `commit`, read without fingerprints; None
    when the commit has no such file. A mirror that cannot be read, or a file that does
    not parse, raises."""
    data = await _file_at(org, namespace, commit, path)
    if data is None:
        return None
    pf = await asyncio.to_thread(_parse, path, data)
    return {s.qualified_name for s in pf.symbols} if pf is not None else set()


def file_at(path: str, source: bytes, named: str = "") -> FileAt:
    """`source` as the index reads it (a notebook's code cells) with its definitions,
    fingerprinted (`definitions`); with `named`, only those of that bare name, without
    rename shapes. A parse or fingerprint that failed raises `ParseFailed`."""
    pf = _parse(path, source)
    if pf is None:
        return FileAt(source.decode("utf-8", "replace").split("\n"), [])
    text = pf.source or source
    try:
        defs = definitions(path, text, pf.symbols, pf.tree, named=named)
    except Exception as e:  # one file must not wedge its repository's checks
        log.exception("memory links: fingerprinting %s failed", path)
        raise ParseFailed(path, f"fingerprinting failed: {e!r}") from e
    return FileAt(text.decode("utf-8", "replace").split("\n"), defs)


def file_definitions(path: str, source: bytes, named: str = "") -> list[Definition]:
    """`file_at`'s definitions."""
    return file_at(path, source, named).defs


async def present_paths(org: str, namespace: str, paths: Sequence[str]) -> set[str]:
    """Which of `paths` the index holds live, exactly as written (no basename match),
    500 per read."""
    repo = CodeRepo()
    present: set[str] = set()
    # the store answers for at most 500 paths of one read
    for some in batched(sorted(set(paths)), 500):
        present |= await repo.live_paths_present(org, namespace, list(some))
    return present


async def glob_hits(org: str, namespace: str, globs: Sequence[tuple[str, str]]) -> set[int]:
    """The indexes of `globs` ((prefix, re2) pairs) that match at least one live file of
    the namespace's index. One statement per GLOB_PREFIXES_MAX distinct prefixes, run
    concurrently."""
    by_prefix: dict[str, list[int]] = {}
    for i, (prefix, _) in enumerate(globs):
        by_prefix.setdefault(prefix, []).append(i)
    groups = [
        [i for prefix in some for i in by_prefix[prefix]]
        for some in batched(sorted(by_prefix), GLOB_PREFIXES_MAX)
    ]
    repo = CodeRepo()
    found = await asyncio.gather(
        *(repo.glob_hits(org, namespace, [globs[i] for i in group]) for group in groups)
    )
    return {group[k] for group, hits in zip(groups, found, strict=True) for k in hits}


async def live_paths(org: str, namespace: str, refs: list[str]) -> dict[str, str]:
    """ref -> the live path it names: itself when indexed, else the one live path whose
    basename it is. Unresolved or ambiguous refs are absent."""
    repo = CodeRepo()
    out: dict[str, str] = {}
    for some in batched(sorted(set(refs)), 500):
        present = await present_paths(org, namespace, some)
        out.update((r, r) for r in some if r in present)
        bare = [r for r in some if r not in present and "/" not in r]
        named = await repo.live_paths_by_basename(org, namespace, bare) if bare else {}
        out.update((r, paths[0]) for r, paths in named.items() if len(paths) == 1)
    return out


async def refresh_repos() -> None:
    """Re-read the self-service repositories when their snapshot is stale."""
    from server.code.app.index.repo_registry import refresh_db_repos

    await refresh_db_repos()


# the state key of the head a namespace's memory links were last checked at
MEMORY_CHECKED = "memory_links_checked"


async def checked_head(org: str, namespace: str, *, mark: str = MEMORY_CHECKED) -> str:
    """The head the namespace's anchors were last checked at, under their subject's
    `mark`."""
    return await CodeRepo().get_state(org, namespace, mark)


async def set_checked_head(
    org: str, namespace: str, head: str, *, mark: str = MEMORY_CHECKED
) -> None:
    await CodeRepo().set_state(org, namespace, mark, head)


def followed_trunks() -> set[tuple[str, str]]:
    """(org, trunk namespace) of every configured repository this deployment indexes: a
    trunk another Loom instance indexes has no mirror here, so no pass follows it."""
    # One snapshot of the entries for the pass: deriving them costs a parse and a stat
    # of every entry, and this runs on the event loop.
    members: dict[tuple[str, str], list[RepoConfig]] = {}
    for cfg in configured_repos():
        members.setdefault((cfg.org, cfg.repo), []).append(cfg)
    return {
        (org, trunk.namespace)
        for (org, repo), group in members.items()
        if not externally_indexed(trunk := repo_members(org, repo, group)[0])
    }


async def unchecked_heads(
    ch: Any | None = None, *, mark: str = MEMORY_CHECKED
) -> dict[tuple[str, str], str]:
    """(org, trunk namespace) -> the head its anchors were last checked at under `mark`
    ('' = never) for each configured repository whose indexed head is another commit,
    in one read. Anchors live in a repository's trunk namespace, so no other is listed.
    A trunk another Loom instance indexes is left out: no pass here can follow its
    anchors, since this deployment keeps no mirror of it."""
    marks = await CodeRepo(ch).state_values_for_keys(["git_head", mark])
    checked = marks[mark]
    trunks = followed_trunks()
    return {
        entry: checked.get(entry, "")
        for entry, head in marks["git_head"].items()
        if head and head != checked.get(entry, "") and entry in trunks
    }


async def git_heads(ch: Any | None = None) -> dict[tuple[str, str], str]:
    """(org, code namespace) -> its indexed head, for every namespace that has one, in
    one read."""
    return (await CodeRepo(ch).state_values_for_keys(["git_head"]))["git_head"]


async def item_states(org: str, ns: str, numbers: list[int]) -> dict[int, list[dict[str, Any]]]:
    """number -> the PR-history mirror's rows of that PR or issue in the trunk `ns`, as
    they are now (`CodeRepo.item_states`); a number the mirror does not hold is absent."""
    return await CodeRepo().item_states(org, ns, numbers)


async def branch_states(org: str, ns: str, names: list[str]) -> dict[str, dict[str, Any]]:
    """branch name -> the newest merged PR opened from it in the trunk `ns` (`pr`,
    `last_merged_at`), as the PR-history mirror holds it now (`CodeRepo.branch_states`);
    a branch no merged PR came from is absent."""
    return await CodeRepo().branch_states(org, ns, names)


# the state namespace of the memory link worker's cursors
MEMORY_CURSOR_NS = "memory_code_links"


async def link_cursor(name: str, *, namespace: str) -> str:
    """The cursor `name` a worker keeps under the state `namespace` ('' before its first
    pass)."""
    return await CodeRepo().get_state("", namespace, name)


async def set_link_cursor(name: str, value: str, *, namespace: str) -> None:
    await CodeRepo().set_state("", namespace, name, value)


async def last_commits(
    org: str, namespace: str, base: str, head: str, paths: Sequence[str]
) -> dict[str, gitrepo.CommitRef]:
    """path -> the newest first-parent commit of `base..head` that changed it (`base` ''
    reads `head`'s history); {} without a mirror or when git cannot tell."""
    cfg = repo_for_namespace(org, namespace)
    if cfg is None or not head or not paths:
        return {}
    try:
        return await gitrepo.last_commits(cfg.git_dir, base, head, paths)
    except gitrepo.GitError as e:
        log.warning(
            "document anchors: commits of %s..%s in %s unread: %s", base, head, namespace, e
        )
        return {}


async def index_states(
    pairs: Sequence[tuple[str, str]], keys: Sequence[str]
) -> dict[tuple[str, str], dict[str, StateEntry]]:
    """(org, code namespace) -> its state rows of `keys`, for every pair, in one read."""
    found = await CodeRepo().all_state_many(list(pairs))
    wanted = set(keys)
    return {pair: {k: v for k, v in state.items() if k in wanted} for pair, state in found.items()}


async def state_rows_for_keys(
    keys: Sequence[str],
    ch: Any | None = None,
    *,
    pairs: Sequence[tuple[str, str]] | None = None,
) -> tuple[dict[str, dict[tuple[str, str], StateEntry]], int]:
    """key -> (org, code namespace) -> the `keys` rows of every trunk (value, detail and
    version), or of the (org, code namespace) `pairs` only, and ClickHouse's clock in ns,
    in one read."""
    return await CodeRepo(ch).state_rows_for_keys(
        list(keys), None if pairs is None else list(pairs)
    )


async def write_states(key: str, rows: Mapping[tuple[str, str], tuple[str, str]]) -> None:
    """(org, code namespace) -> (value, detail): one state insert for many trunks."""
    await CodeRepo().write_key_rows(key, dict(rows))


async def worker_cursors(prefix: str, *, namespace: str) -> dict[str, str]:
    """name -> value of a worker's non-empty cursors under `namespace` whose name starts
    with `prefix`."""
    return await CodeRepo().state_with_prefix("", namespace, prefix)


async def named_worker_cursors(names: Sequence[str], *, namespace: str) -> dict[str, str]:
    """name -> value of those of a worker's cursors under `namespace` that are set."""
    return await CodeRepo().state_of_keys("", namespace, list(names))


async def write_worker_cursors(values: Mapping[str, str], *, namespace: str) -> None:
    """Several of a worker's cursors: one version read and one insert for each group of
    names one parameter carries (`CodeRepo.set_states`)."""
    if values:
        await CodeRepo().set_states("", namespace, dict(values))


async def delete_worker_cursors(names: Sequence[str], *, namespace: str) -> None:
    """Every version of those cursors."""
    if names:
        await CodeRepo().delete_state_keys("", namespace, list(names))
