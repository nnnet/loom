"""Content-based reconciliation for the fast tier.

Watermarks (`git_head`, `scip_commit`) say which commits were WALKED; they say nothing
about whether every row those commits should have refreshed actually was: rows can carry
wrong line numbers while every lag gauge reads 0. This module measures drift directly: for
each indexed path, the commit at which the file was last fully parsed
(`code_files.indexed_commit`, rewritten on every successful ingest of the path) versus the
branch head — if the file changed in between, the path is stale. Chunk-row commits are NOT
the marker: an unmoved chunk keeps its original indexed_commit forever, and any min()/max()
over commit hashes orders hex strings, not history. One `git diff --name-only` per distinct
commit (a few dozen after a healthy week, bounded by `max_commits`), never one per file.

`find_stale_paths` is pure measurement; `heal` re-ingests a bounded batch at
head through the same `ingest_file` the worker uses (moved chunks are
re-versioned for free, only genuinely new content is embedded).

Per-file identity is compared against the tree rather than replaying history: a
`code_files` row carries `blob_sha`, git's own id of the
bytes that were parsed. Those rows are judged by ONE `git ls-tree -r <head>` — stale iff
the blob at head differs, gone iff the path is absent — with no per-commit diff and no
`max_commits` ceiling; the cost is the same whether the namespace is one commit or a
thousand behind. Rows without a blob keep the diff walk. Both halves land in
the same `stale` list.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import defaultdict
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from server.code.domain.extract.extractor_stamp import STAGES
from server.code.domain.index.state import NAME_TABLE_KEY
from server.code.store.index.repair_evidence import capture_repair
from server.core.background import gather_or_cancel
from server.core.errors import caller_text
from server.llm import customer

if TYPE_CHECKING:
    from server.code.app.index.dependents import DependentsResult
    from server.code.app.index.ingest_stats import FileIngestStats
    from server.code.app.index.pass_budget import CodeIngestResult

logger = logging.getLogger("loom.code_index.reconcile")


@dataclass
class ReconcileResult:
    head: str
    paths_total: int = 0
    commits_distinct: int = 0
    commits_checked: int = 0
    commits_failed: int = 0  # unknown to the clone (force-push, GC): unverifiable, not stale
    stale: list[str] = field(default_factory=list)
    truncated: bool = False  # more distinct commits than max_commits — stale is a floor
    took_ms: int = 0
    # Paths judged by blob identity against one ls-tree of head (no diff, no ceiling),
    # and indexed paths the head tree no longer has.
    by_tree: int = 0
    gone: list[str] = field(default_factory=list)
    tree_ms: int = 0
    # The head tree as measured and the scope predicate the measure used, so a
    # consumer can answer presence and scope questions without re-reading git.
    tree: dict[str, str] = field(default_factory=dict)
    # True only when `ls-tree` of head succeeded: `gone` and `missing` are measures of that
    # tree, so a failed read leaves them empty without saying the head holds nothing owed.
    tree_ok: bool = False
    in_scope: Any = None
    # Paths that already have a row at head, as the missing measure saw them.
    indexed: set[str] = field(default_factory=set)
    # Paths at head inside the entry's scope that have no row at all (a widened prefix
    # list, a file the commit walk never reached), with the blob each one has at head.
    # Only measured when the caller passes `in_scope`.
    missing: dict[str, str] = field(default_factory=dict)
    # Indexed paths the entry's rules refuse: a branch an older build bootstrapped under
    # `.loomignore` before this build's row was readable, a prefix list or exclude file
    # narrowed since. Reported gone with the paths head no longer has, so the heal
    # tombstones them and never re-indexes what the rules exclude.
    dropped: list[str] = field(default_factory=list)

    @property
    def stale_count(self) -> int:
        return len(self.stale)


async def _judge_by_tree(
    rows3: list[tuple[str, str, str]],
    git_dir: str,
    head: str,
    ls_tree_blobs: Any,
    res: ReconcileResult,
    *,
    need_tree: bool = False,
) -> tuple[set[str], bool, Mapping[str, str]]:
    """The tree pass: rows that recorded the blob they parsed are judged against ONE
    ls-tree of head — stale iff the blob differs, gone iff head lacks the path. Returns
    (stale, judged, tree); judged=False means the head could not be listed and every row
    takes the diff walk. `need_tree` lists head even when no row has a blob, for the
    missing-path measure."""
    stale: set[str] = set()
    with_blob = [(p, b) for p, _c, b in rows3 if b]
    if not with_blob and not need_tree:
        return stale, False, {}
    t_tree = time.monotonic()
    try:
        tree = await ls_tree_blobs(git_dir, head)
    except Exception as e:  # noqa: BLE001 — unreadable head: those rows take the diff walk
        logger.info("reconcile: ls-tree %s failed, falling back to diffs: %s", head[:12], e)
        return stale, False, {}
    finally:
        res.tree_ms = int((time.monotonic() - t_tree) * 1000)
    res.tree_ok = True
    gone: list[str] = []
    for path, blob in with_blob:
        at_head = tree.get(path)
        if at_head is None:
            gone.append(path)
        elif at_head != blob:
            stale.add(path)
    res.by_tree = len(with_blob)
    res.gone = sorted(gone)
    return stale, bool(with_blob), tree


async def find_stale_paths(
    repo: Any,
    git_dir: str,
    org: str,
    ns: str,
    head: str,
    *,
    diff_files: Any = None,
    ls_tree_blobs: Any = None,
    max_commits: int = 1000,
    concurrency: int = 8,
    in_scope: Callable[[str], bool] | None = None,
    unindexable: Mapping[str, str] | None = None,
) -> ReconcileResult:
    """Paths whose last full parse predates a change to the file at `head`.

    With `in_scope`, also the paths at head the index has no row for (`missing`),
    leaving out each path `unindexable` records at the same blob — a file an earlier
    backfill read and ingest refused (binary, generated, no parser) stays out until
    its bytes change — and the indexed paths `in_scope` refuses (`dropped`), which are
    judged gone: the entry's rules, not the row, say what its namespace holds, so a row
    an earlier build wrote under a wider profile does not keep its path settled."""
    if diff_files is None:
        from server.code.app.index.gitrepo import diff_files as _df

        diff_files = _df
    if ls_tree_blobs is None:
        from server.code.app.index.gitrepo import ls_tree_blobs as _lt

        ls_tree_blobs = _lt
    started = time.monotonic()
    res = ReconcileResult(head=head)
    rows3 = [
        (str(p), str(c or ""), str(b or "")) for p, c, b in await repo.file_identities(org, ns)
    ]
    res.paths_total = len(rows3)
    stale, judged, tree = await _judge_by_tree(
        rows3, git_dir, head, ls_tree_blobs, res, need_tree=in_scope is not None
    )
    res.tree = dict(tree)
    res.in_scope = in_scope
    if in_scope is not None:
        indexed = {p for p, _c, _b in rows3}
        res.indexed = indexed
        refused = unindexable or {}
        res.missing = {
            p: b
            for p, b in sorted(tree.items())
            if p not in indexed and refused.get(p) != b and in_scope(p)
        }
        res.dropped = sorted(p for p in indexed if not in_scope(p))
    # -- diff walk for the rest (rows without a blob, or a head the mirror could not list)
    groups: dict[str, set[str]] = defaultdict(set)
    for path, commit, blob in rows3:
        if judged and blob:
            continue
        c = str(commit or "")
        if not c or c == head:
            continue
        groups[c].add(str(path))
    res.commits_distinct = len(groups)
    # most-populated commits first, so a truncated pass still covers the bulk
    ordered = sorted(groups.items(), key=lambda kv: -len(kv[1]))
    if len(ordered) > max_commits:
        res.truncated = True
        ordered = ordered[:max_commits]
    sem = asyncio.Semaphore(max(1, concurrency))

    async def _one(commit: str, paths: set[str]) -> None:
        async with sem:
            try:
                changed = {e.path for e in await diff_files(git_dir, commit, head)}
            except Exception as e:  # noqa: BLE001 — unknown commit: unverifiable
                res.commits_failed += 1
                logger.info("reconcile: diff %s..%s failed: %s", commit[:12], head[:12], e)
                return
            res.commits_checked += 1
            stale.update(paths & changed)

    await asyncio.gather(*(_one(c, p) for c, p in ordered))
    dropped = set(res.dropped)
    res.stale = sorted(stale - dropped)
    res.gone = sorted({*res.gone, *dropped})
    res.took_ms = int((time.monotonic() - started) * 1000)
    return res


async def drain_dependents_pending(
    repo: Any,
    cfg: Any,
    head: str,
    *,
    budget: int,
    embedding_model: str,
    ingest_file: Any = None,
    show_file: Any = None,
    stop_after: float | None = None,
) -> Any:
    """Re-extract up to `budget` paths a commit's dependents cap left in
    code_index_state `dependents_pending`, at `head` and edges-only, before the
    stale-path heal spends the rest of the budget. Never touches the git_head watermark."""
    if ingest_file is None:
        from server.code.app.index.ingest import ingest_file as _if

        ingest_file = _if
    if show_file is None:
        from server.code.app.index.gitrepo import show_file as _sf

        show_file = _sf
    from server.code.app.index.denylist import load_denylist
    from server.code.app.index.dependents import drain_pending

    async def rules() -> Any:
        return await load_denylist(cfg, head, show_file)

    return await drain_pending(
        repo,
        cfg.org,
        cfg.namespace,
        head=head,
        git_dir=cfg.git_dir,
        budget=budget,
        show_file=show_file,
        ingest_file=ingest_file,
        embedding_model=embedding_model,
        load_rules=rules,
        stop_after=stop_after,
    )


async def resolve_heal_dependents(
    repo: Any,
    cfg: Any,
    head: str,
    stats: list[FileIngestStats],
    *,
    result: CodeIngestResult,
    stop_after: float | None = None,
    reraise: bool = False,
) -> DependentsResult | None:
    """The files a heal re-ingested, backfilled or tombstoned at `head` (their `stats`)
    change the name table as a commit's files do, so the untouched files whose edges or
    declined sites name what they added, removed or retired are re-resolved the same way
    (`pass_commit.resolve_dependents`): the per-commit caps, the overflow queued in
    `dependents_pending` for the next reconcile to drain. None when nothing ran; with
    `reraise`, a failed step raises once it is recorded. A failure reading what the step
    needs (the denylist, the embedder) is recorded the same way."""
    if not stats:
        return None
    from server.code.app.index import gitrepo
    from server.code.app.index.denylist import load_denylist
    from server.code.app.index.ingest import ingest_file
    from server.code.app.index.pass_commit import resolve_dependents
    from server.embedding.embedder import get_embedder

    try:
        embedding_model = get_embedder().model_name
        denylist = await load_denylist(cfg, head, gitrepo.show_file)
    except Exception as e:
        result.errors.append(f"{head[:12]} dependents: {caller_text(e)}")
        logger.warning("reconcile: dependents at %s failed: %s: %s", head[:12], type(e).__name__, e)
        if reraise:
            raise
        return None
    return await resolve_dependents(
        repo,
        cfg.org,
        cfg.namespace,
        cfg.git_dir,
        head,
        list(stats),
        {s.path for s in stats if s.path},
        embedding_model=embedding_model,
        gitrepo=gitrepo,
        ingest_file=ingest_file,
        denylist=denylist,
        result=result,
        stop_after=stop_after,
        reraise=reraise,
    )


async def symbol_keys(repo: Any, org: str, ns: str, paths: list[str]) -> dict[str, list[list[str]]]:
    """Each path's live parser-tier symbols as sorted `[name, symbol_id]` pairs, the
    keys `ingest_file` compares a file's symbols on; an empty list for a path with none."""
    if not paths:
        return {}
    rows = await repo.live_symbols_for_paths(org, ns, sorted(set(paths)), "treesitter")
    return {
        path: [
            list(key)
            for key in sorted(
                {
                    (
                        str(r.get("name") or str(r.get("qualified_name") or "").split("::")[-1]),
                        str(r.get("symbol_id") or ""),
                    )
                    for r in rows.get(path, [])
                }
            )
        ]
        for path in paths
    }


def changes_since(
    before: Mapping[str, list[list[str]]], now: Mapping[str, list[list[str]]]
) -> list[FileIngestStats]:
    """Each path's change between two `symbol_keys` reads, as `ingest_file` reports it:
    a key only `now` has is an added name, a key only `before` had is a removed name and
    a retired id."""
    from server.code.app.index.ingest_stats import FileIngestStats

    out: list[FileIngestStats] = []
    for path in sorted(before):
        was = {(str(n), str(i)) for n, i in before[path]}
        is_now = {(str(n), str(i)) for n, i in now.get(path, [])}
        out.append(
            FileIngestStats(
                path=path,
                symbol_names_added=[n for n, _i in sorted(is_now - was)],
                symbol_names_removed=[n for n, _i in sorted(was - is_now)],
                symbols_tombstoned_ids=[i for _n, i in sorted(was - is_now)],
            )
        )
    return out


async def resolve_owed_dependents(
    repo: Any,
    cfg: Any,
    head: str,
    owed: Mapping[str, list[list[str]]],
    *,
    result: CodeIngestResult,
    stop_after: float | None = None,
    reraise: bool = False,
) -> DependentsResult | None:
    """The dependents step over the files a reconcile changed, from `owed`: each
    path's `symbol_keys` as the reconcile recorded them (`dependents.OWED_KEY`) before
    writing the path. The delta is what the rows say changed since, so the record, not
    memory, carries the work: its paths are cleared once the step has run, and a
    reconcile that died after its writes, or whose step failed, leaves them for the next
    one. With `reraise`, a failed step raises once it is recorded."""
    if not owed:
        return None
    from server.code.app.index.dependents import settle_owed

    now = await symbol_keys(repo, cfg.org, cfg.namespace, list(owed))
    try:
        deps = await resolve_heal_dependents(
            repo,
            cfg,
            head,
            changes_since(owed, now),
            result=result,
            stop_after=stop_after,
            reraise=True,
        )
    except Exception:  # recorded in result.errors; the record stays
        if reraise:
            raise
        return None
    await settle_owed(repo, cfg.org, cfg.namespace, owed)
    return deps


async def owe_dependents(repo: Any, cfg: Any, owed: dict[str, Any], paths: list[str]) -> None:
    """Before a writer changes `paths` (the reconcile's heal, backfill and tombstones,
    `loom code reconcile --heal`), record their symbols as they are (`symbol_keys`)
    in their own row (`dependents.OWED_KEY`) and in `owed`. Once the write
    lands a path is no longer stale, so this record is what tells the next run the
    dependents step is still owed when this one dies before it. A path already owed
    keeps its older record."""
    from server.settings import settings

    if not (settings.code_ingest_dependents_enabled or settings.code_closure_repair_enabled):
        return
    new = [p for p in paths if p not in owed]
    if not new:
        return
    from server.code.app.index.dependents import owe

    keys = await symbol_keys(repo, cfg.org, cfg.namespace, new)
    owed.update(keys)
    await owe(repo, cfg.org, cfg.namespace, keys)


@dataclass
class HealResult:
    files: int = 0
    chunks_new: int = 0
    chunks_moved: int = 0
    symbols_moved: int = 0
    errors: int = 0
    # Scoped heals only: files ingested under the scope (their content matched the
    # recorded hash, the other stages were skipped) and, of those, files where the
    # scoped stages found nothing to write.
    scoped: int = 0
    identical: int = 0
    # Paths the heal took on (every path of a started round, whether it was found,
    # ingested or failed) — what a cursor advances by; `partial` when the budget stopped
    # it before the last round.
    attempted: int = 0
    partial: bool = False
    rounds: int = 0
    # Per-file resolution reads the rounds answered from memory / sent on.
    read_hits: int = 0
    read_misses: int = 0
    # Paths ingest took on and indexed nothing for (absent at head, refused by the
    # denylist or its content rules, or no parser claims them).
    skipped_paths: list[str] = field(default_factory=list)
    # Paths no ingest call ran for because show_file had no bytes at head: the other
    # `skipped_paths` producer, counted in neither `files` nor `errors`.
    no_source: int = 0
    # The paths behind `no_source`: names a tracked path whose blob read answered missing
    # (the reconcile owes it and counts it as `blob_missing`, whatever its tree listing said).
    no_source_paths: list[str] = field(default_factory=list)
    # Each ingested file's stats: what the heal changed in the name table, which the
    # caller re-resolves the untouched files against (`dependents.CommitDelta`).
    file_stats: list[FileIngestStats] = field(default_factory=list)

    def record(self, path: str, recorded: FileIngestStats | Literal[False]) -> None:
        """An oversize file's record (`read_capped`): its stats count as an ingested
        file's; a failed one is an error with no row, which the next reconcile asks for
        again, so the heal does not name it a skipped path either."""
        if recorded is False:
            self.errors += 1
        else:
            self.count(path, recorded, scoped=False)

    def count(self, path: str, stats: Any, *, scoped: bool) -> None:
        """One ingested file's counts (`scoped`: the heal ran under a stage scope)."""
        self.files += 1
        self.file_stats.append(stats)
        if getattr(stats, "skipped", False):
            self.skipped_paths.append(path)
        self.chunks_new += stats.chunks_new
        self.chunks_moved += stats.chunks_moved
        self.symbols_moved += stats.symbols_moved
        if scoped and len(getattr(stats, "stages_run", ())) < len(STAGES):
            self.scoped += 1
        if getattr(stats, "identical", False):
            self.identical += 1


async def heal(
    repo: Any,
    cfg: Any,
    head: str,
    paths: list[str],
    *,
    embedder: Any,
    ingest_file: Any = None,
    show_file: Any = None,
    concurrency: int = 4,
    stages: frozenset[str] | None = None,
    live_hashes: Mapping[str, str] | None = None,
    stop_after: float | None = None,
    round_files: int | None = None,
) -> HealResult:
    """Re-ingest `paths` at `head` — the repair half. Never touches the
    git_head watermark: a targeted repair proves nothing about the rest.

    `stages` scopes the heal to the extractor stages that moved; `live_hashes` (path ->
    `code_files.content_hash`) is what lets `ingest_file` prove a file's content is
    unchanged before it skips the other stages. Without a scope every stage runs, as a
    content repair must.

    The paths go in rounds of `round_files` (default `code_ingest_round_files`; 0 = one
    round), each round's per-file resolution reads answered from two round-wide
    statements (`RoundReads`). `stop_after` (a monotonic instant) is checked before
    every round: past it no further round starts, the in-flight one finishes, and the
    result says how many paths were attempted and that it is partial — the caller's
    cursor advances by `attempted`. A held model call (`customer.HOLDS`) raises
    instead, its round's peers cancelled, so the caller's cursor stays.

    Once a file's rows may have been written, the heal records `name_table` on its way
    out, when it raises too, so every caller (the server's reconcile and re-chunk, and
    `loom code reconcile --heal`) moves the state generation. A heal that wrote nothing
    records nothing. When no file failed, it records only the durable tombstones captured
    from its own writes."""
    if ingest_file is None:
        from server.code.app.index.ingest import ingest_file as _if

        ingest_file = _if
    inner = ingest_file
    started: list[str] = []  # files whose ingest began: their rows may be written

    async def _ingest(*a: Any, **k: Any) -> Any:
        started.append(str(k.get("path") or ""))
        return await inner(*a, **k)

    out = HealResult()
    try:
        with capture_repair(cfg.org, cfg.namespace) as retired:
            await _heal_rounds(
                out,
                repo,
                cfg,
                head,
                paths,
                embedder=embedder,
                ingest_file=_ingest,
                show_file=show_file,
                concurrency=concurrency,
                stages=stages,
                live_hashes=live_hashes,
                stop_after=stop_after,
                round_files=round_files,
            )
    except BaseException:
        if started or out.files or out.errors:
            await _record_heal(repo, cfg, head, out, raising=True)
        raise
    if started or out.files or out.errors:
        await _record_heal(repo, cfg, head, out, raising=False)
        if retired and not out.errors:
            await repo.set_repair_done(cfg.org, cfg.namespace, head, retired)
    return out


async def record_name_table(
    repo: Any, org: str, ns: str, head: str, *, by: str, files: int, errors: int
) -> None:
    """Record that `by` rewrote the namespace's name table at `head` without moving
    `git_head`. Written after the rows, the row moves `CodeRepo.state_generation`, so a
    server that keeps name answers under the old generation reads them again."""
    detail = {"at": int(time.time()), "by": by, "files": files, "errors": errors}
    await repo.set_state(org, ns, NAME_TABLE_KEY, head, detail=json.dumps(detail))


async def _record_heal(repo: Any, cfg: Any, head: str, out: HealResult, *, raising: bool) -> None:
    """The heal's `name_table` row. While the heal raises, a failed write is logged, so
    the caller still sees the heal's own exception (a held model call keeps its cursor)."""
    try:
        await record_name_table(
            repo, cfg.org, cfg.namespace, head, by="heal", files=out.files, errors=out.errors
        )
    except Exception as e:
        if not raising:
            raise
        logger.warning("reconcile heal: name_table not recorded at %s: %s", head[:12], e)


async def _heal_rounds(
    out: HealResult,
    repo: Any,
    cfg: Any,
    head: str,
    paths: list[str],
    *,
    embedder: Any,
    ingest_file: Any,
    show_file: Any = None,
    concurrency: int = 4,
    stages: frozenset[str] | None = None,
    live_hashes: Mapping[str, str] | None = None,
    stop_after: float | None = None,
    round_files: int | None = None,
) -> None:
    """The heal's rounds, counted into `out` (see `heal`)."""
    if show_file is None:
        from server.code.app.index.gitrepo import show_file as _sf

        show_file = _sf
    from server.code.app.index.denylist import load_denylist
    from server.code.app.index.ingest import read_capped
    from server.code.app.index.round_reads import RoundReads, round_size, rounds
    from server.settings import settings

    denylist = await load_denylist(cfg, head, show_file)
    sem = asyncio.Semaphore(max(1, concurrency))
    size = round_size() if round_files is None else max(0, int(round_files))
    oversize: set[str] = set()  # read by their size alone: counted or left for later

    async def _source(path: str) -> tuple[str, bytes | None]:
        async with sem:
            source, recorded = await read_capped(
                show_file,
                repo,
                cfg.org,
                cfg.namespace,
                git_dir=cfg.git_dir,
                path=path,
                commit_sha=head,
                embedding_model=embedder.model_name,
                denylist=denylist,
            )
        if recorded is not None:
            oversize.add(path)
            out.record(path, recorded)
        return path, source

    async def _one(reads: Any, path: str, source: bytes) -> None:
        async with sem:
            scoped: dict[str, Any] = {}
            if stages is not None:
                scoped = {
                    "stages": stages,
                    "live_content_hash": str((live_hashes or {}).get(path) or ""),
                }
            try:
                stats = await ingest_file(
                    reads,
                    cfg.org,
                    cfg.namespace,
                    path=path,
                    source=source,
                    commit_sha=head,
                    embedding_model=embedder.model_name,
                    embedder=embedder,
                    max_chunk_chars=settings.code_chunk_max_chars,
                    embed_reuse_from=cfg.embed_reuse_from,
                    denylist=denylist,
                    parsed=reads.parsed.get(path),
                    **scoped,
                )
            except customer.HOLDS:
                raise  # the org's model calls are held: the caller keeps its cursor
            except Exception as e:  # noqa: BLE001 — per-file
                out.errors += 1
                logger.warning("reconcile heal: %s failed: %s", path, e)
                return
            out.count(path, stats, scoped=stages is not None)

    for batch in rounds(list(paths), size):
        if stop_after is not None and time.monotonic() >= stop_after:
            out.partial = True
            break
        out.rounds += 1
        out.attempted += len(batch)
        found = dict(await asyncio.gather(*(_source(p) for p in batch)))
        sources = {p: src for p, src in found.items() if src is not None}
        no_source = [p for p in batch if p not in sources and p not in oversize]
        out.skipped_paths.extend(no_source)
        out.no_source += len(no_source)
        out.no_source_paths.extend(no_source)
        async with RoundReads(repo, cfg.org, cfg.namespace) as reads:
            if size > 0:
                await reads.prefetch(sources, denylist, embedding_model=embedder.model_name)
            # A held file ends the heal, its peers cancelled before the reads close.
            await gather_or_cancel(*(_one(reads, p, sources[p]) for p in batch if p in sources))
        _count_round_reads(out, head, reads)


def _count_round_reads(out: HealResult, head: str, reads: Any) -> None:
    if reads.unwritten:
        out.errors += 1
        logger.warning(
            "reconcile heal: writes left unwritten at %s: %s", head[:12], reads.unwritten
        )
    out.read_hits += reads.hits
    out.read_misses += reads.misses


async def backfill_missing(
    repo: Any,
    cfg: Any,
    head: str,
    missing: Mapping[str, str],
    *,
    limit: int,
    embedder: Any,
    stop_after: float | None = None,
    heal_fn: Any = None,
) -> tuple[HealResult | None, dict[str, str]]:
    """Ingest up to `limit` of the `missing` paths at `head` through `heal`, and
    return (the heal, {path: blob} of the attempted paths ingest indexed nothing for).
    The caller keeps that map so the next measure leaves those files out until their
    bytes change, instead of re-reading a binary every interval."""
    paths = list(missing)[: max(0, limit)]
    if not paths:
        return None, {}
    healed = await (heal_fn or heal)(
        repo, cfg, head, paths, embedder=embedder, stop_after=stop_after
    )
    tried = set(paths[: healed.attempted])
    # A path whose blob read answered missing is not a refusal: git lists it and its bytes
    # are not there, so it stays owed (`blob_missing`) and the cache never records it.
    unread = set(healed.no_source_paths)
    refused = {p: missing[p] for p in healed.skipped_paths if p in tried and p not in unread}
    return healed, refused
