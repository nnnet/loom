"""`loom code backfill`: the full-checkout index pass, its edge and dialect
folder passes, and the embed phase."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import itertools
import logging
import math
import os
import pathlib
import shlex
import sys
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

from server.cli import code_backfill_workers
from server.cli._ch import connect_code_plane
from server.cli.code_maintenance import _compact_after_bulk
from server.cli.code_run import _identity, _local_entry, _note, _repo_cfg
from server.code.store.index.repair_evidence import capture_repair
from server.core.background import gather_or_cancel
from server.llm import customer

if TYPE_CHECKING:
    from server.code.app.index.ingest_stats import FileIngestStats

log = logging.getLogger("loom.cli.code")


def _count_record(counters: dict[str, int], recorded: FileIngestStats | Literal[False]) -> None:
    """Count an oversize file's record as `_Run.one` counts an ingested file."""
    key = "errors" if recorded is False else "excluded" if recorded.excluded else "files"
    counters[key] = counters.get(key, 0) + 1


def _edge_source(
    git_dir: str, head: str, sem: asyncio.Semaphore
) -> Callable[[str], Awaitable[tuple[str, bytes | None]]]:
    """The edges-only pass's reader: a file over `code_ingest_max_file_bytes` reads as
    absent, its row left as the index phase (this run's or an earlier one's) wrote it."""
    from server.code.app.index import gitrepo
    from server.code.app.index.gitrepo import BlobTooLarge
    from server.settings import settings

    async def _source(path: str) -> tuple[str, bytes | None]:
        cap = int(settings.code_ingest_max_file_bytes)
        async with sem:
            try:
                return path, await gitrepo.show_file(git_dir, head, path, max_bytes=cap)
            except BlobTooLarge:
                return path, None

    return _source


def _batch_files(files: int, workers: int) -> int:
    """Files in a cursor batch: about four batches per worker, so a worker that draws
    the heaviest batch does not leave the others without one, and from 25 to 200
    files."""
    return min(200, max(25, math.ceil(files / (4 * workers))))


def _cursor_batches(paths: list[str], start: int = 0, *, size: int) -> list[tuple[int, list[str]]]:
    """The paths from `start` in cursor batches of `size`, each with its first index.
    The cursor is an index into `paths`, so a run resumes at it whatever size the run
    that wrote it cut by. The headers `headers_first` put first end their own batch, so
    no batch holds both a header and a source: every header can be written before any
    source batch starts."""
    from server.code.app.index.ingest_headers import HEADER_EXTS

    split = next((i for i, p in enumerate(paths) if not p.endswith(HEADER_EXTS)), len(paths))
    cuts = {*range(0, split, size), *range(split, len(paths), size), start, len(paths)}
    return [(a, paths[a:b]) for a, b in itertools.pairwise(sorted(c for c in cuts if c >= start))]


async def _refused_credential(embedder: Any, org: str, ns: str) -> str:
    """The provider's refusal of the credentials (`refused_credentials`) to one call
    made as the run's are, or '' when it answered or failed any other way, which the
    run's per-batch handling covers. A local model has no credential to check."""
    from server.clients._http_errors import refused_credentials
    from server.embedding.embedder import provider_for

    if provider_for(embedder.model_name) == "local":
        return ""
    try:
        with customer.for_org(org, namespace=ns):
            await embedder.embed("loom code backfill: credential check")
    except Exception as e:  # noqa: BLE001 — only a refused credential stops the run here
        return refused_credentials(e)
    return ""


def index_counters() -> dict[str, int]:
    return {"files": 0, "chunks": 0, "symbols": 0, "edges": 0, "errors": 0}


def edge_counters() -> dict[str, int]:
    return {"files": 0, "edges": 0, "errors": 0}


def add_counters(total: dict[str, int], part: dict[str, int]) -> None:
    for key, n in part.items():
        total[key] = total.get(key, 0) + n


# Counter keys `unwritten:<table>`: rows a failed write left out of the index. They ride
# a batch's counters, so a `--workers` process reports them as it reports its errors.
UNWRITTEN = "unwritten:"


def count_unwritten(counters: dict[str, int], by_table: dict[str, int]) -> None:
    add_counters(counters, {UNWRITTEN + table: n for table, n in by_table.items()})


def unwritten(counters: dict[str, int]) -> dict[str, int]:
    """table -> rows a pass's failed writes left out, from its counters."""
    return {
        key.removeprefix(UNWRITTEN): n
        for key, n in counters.items()
        if key.startswith(UNWRITTEN) and n
    }


def write_failed(counters: dict[str, int]) -> str:
    """The reason a batch stops its run when a failed write left rows out of it, else
    ""."""
    return "a write failed" if unwritten(counters) else ""


@dataclass
class _Run:
    """What the index phase's cursor batches and its edge pass run with: one in the CLI
    process, and one in each `--workers` process (`code_backfill_workers`)."""

    repo: Any
    cfg: Any
    args: argparse.Namespace
    org: str
    ns: str
    head: str
    model_name: str
    embedder: Any
    denylist: Any
    sem: asyncio.Semaphore
    counters: dict[str, int] = field(default_factory=index_counters)
    edges: dict[str, int] = field(default_factory=edge_counters)

    @classmethod
    async def open(
        cls,
        repo: Any,
        cfg: Any,
        args: argparse.Namespace,
        head: str,
        *,
        org: str,
        ns: str,
        embedder: Any,
    ) -> _Run:
        from server.code.app.index import gitrepo
        from server.code.app.index.denylist import load_denylist
        from server.embedding.embedder import get_embedder

        return cls(
            repo=repo,
            cfg=cfg,
            args=args,
            org=org,
            ns=ns,
            head=head,
            model_name=get_embedder().model_name
            + str(getattr(args, "embedding_model_suffix", "") or ""),
            embedder=embedder,
            denylist=await load_denylist(cfg, head, gitrepo.show_file),
            sem=asyncio.Semaphore(max(1, args.concurrency)),
        )

    async def source(self, path: str) -> tuple[str, bytes | None]:
        from server.code.app.index import gitrepo
        from server.code.app.index.ingest import read_capped

        async with self.sem:
            source, recorded = await read_capped(
                gitrepo.show_file,
                self.repo,
                self.org,
                self.ns,
                git_dir=self.cfg.git_dir,
                path=path,
                commit_sha=self.head,
                embedding_model=self.model_name,
                denylist=self.denylist,
            )
        if recorded is not None:
            _count_record(self.counters, recorded)
        return path, source

    async def one(self, reads: Any, path: str, source: bytes) -> None:
        from server.code.app.index.ingest import ingest_file
        from server.settings import settings

        counters, args = self.counters, self.args
        async with self.sem:
            try:
                stats = await ingest_file(
                    reads,
                    self.org,
                    self.ns,
                    path=path,
                    source=source,
                    commit_sha=self.head,
                    embedding_model=self.model_name,
                    embedder=self.embedder,
                    max_chunk_chars=settings.code_chunk_max_chars,
                    embed_reuse_from=self.cfg.embed_reuse_from,
                    denylist=self.denylist,
                    context_callees=str(getattr(args, "context_callees", "") or "off"),
                    callers_namespace=str(getattr(args, "callers_from", "") or ""),
                    parsed=reads.parsed.get(path),
                )
            except customer.HOLDS:
                raise  # the org's model calls are held: the run stops, its cursor kept
            except Exception as e:  # noqa: BLE001 — per-file, keep going
                counters["errors"] += 1
                print(f"  ! {path}: {type(e).__name__}: {e}", file=sys.stderr)
                return
            if stats.excluded:
                counters["excluded"] = counters.get("excluded", 0) + 1
                return
            counters["files"] += 1
            counters["chunks"] += stats.chunks_new
            counters["symbols"] += stats.symbols_new
            counters["moved"] = counters.get("moved", 0) + stats.chunks_moved + stats.symbols_moved
            counters["edges"] += stats.edges_new
            counters["embed_reused"] = counters.get("embed_reused", 0) + stats.embed_reused

    async def batch(self, paths: list[str]) -> str:
        """One cursor batch of the index phase: "" once written, else why it stops the
        run: the org's switch held it, or a write of it failed."""
        repair = _is_repair(self.args)
        with capture_repair(self.org, self.ns) if repair else contextlib.nullcontext() as retired:
            held = await _held_batch(
                self.repo,
                self.org,
                self.ns,
                paths,
                source=self.source,
                one=self.one,
                denylist=self.denylist,
                git_dir=self.cfg.git_dir,
                head=self.head,
                counters=self.counters,
                embedding_model=self.model_name,
                # Only an embedding run asks the reuse namespace for vectors.
                reuse_from=self.cfg.embed_reuse_from if self.embedder is not None else "",
            )
        if retired and not held and not self.counters["errors"] and not unwritten(self.counters):
            await self.repo.set_repair_done(self.org, self.ns, self.head, retired)
        return held or write_failed(self.counters)

    async def edge_one(self, reads: Any, path: str, src: bytes) -> None:
        from server.code.app.index.ingest import ingest_file

        async with self.sem:
            try:
                stats = await ingest_file(
                    reads,
                    self.org,
                    self.ns,
                    path=path,
                    source=src,
                    commit_sha=self.head,
                    embedding_model=self.model_name,
                    edges_only=True,
                    denylist=self.denylist,
                    parsed=reads.parsed.get(path),
                )
            except Exception as e:  # noqa: BLE001 — per-file, keep going
                self.edges["errors"] += 1
                print(f"  ! second pass {path}: {type(e).__name__}: {e}", file=sys.stderr)
                return
            self.edges["files"] += 1
            self.edges["edges"] += stats.edges_new

    async def edge_batch(self, paths: list[str]) -> str:
        """One batch of the edge pass: "" once written, else why it stops the run."""
        await _backfill_batch_rounds(
            self.repo,
            self.org,
            self.ns,
            paths,
            source=_edge_source(self.cfg.git_dir, self.head, self.sem),
            one=self.edge_one,
            denylist=self.denylist,
            git_dir=self.cfg.git_dir,
            head=self.head,
            counters=self.edges,
            embedding_model=self.model_name,
            edges_only=True,
        )
        return write_failed(self.edges)


async def worker_run(args: argparse.Namespace, head: str, started: int) -> _Run:
    """A `--workers` process's run, one of the `started` the run runs: its own
    connection, the entry's config and denylist at the parent's `head`. The worker is
    the command itself (`code_backfill_workers`), so this runs once the registry is
    read and the active configuration loaded."""
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client
    from server.embedding.embedder import get_embedder

    cfg = _local_entry(_repo_cfg(args))
    await connect_code_plane(get_client(), args)
    org, ns = _identity(args)
    embedder = get_embedder() if args.embed else None
    _share_cpus(embedder, started)  # not `--workers`: a run starts no more than it has batches
    return await _Run.open(CodeRepo(), cfg, args, head, org=org, ns=ns, embedder=embedder)


def _share_cpus(embedder: Any, processes: int) -> None:
    """A local model embeds on this process's share of the CPUs when `processes` embed
    side by side, as one-thread streams (`LocalEmbedder.one_thread_streams`); a hosted
    model's calls are left as they are."""
    streams = getattr(embedder, "one_thread_streams", None)
    if streams is not None:
        streams(processes)


def _workers_for(
    args: argparse.Namespace, head: str, batches: int, edge_batches: int
) -> contextlib.AbstractAsyncContextManager[code_backfill_workers.Workers | None]:
    """The run's `--workers` processes, for both passes and no more than either has
    batches; None runs them in this one."""
    n = min(args.workers, max(batches, edge_batches))
    if n > 1:
        return code_backfill_workers.opened(n, args, head)
    return contextlib.nullcontext(None)


def _worker_count(
    args: argparse.Namespace, files: int, embedder: Any, *, edge_pass: bool, reused: bool
) -> int:
    """The run's worker processes: `--workers`, else `code_backfill_workers`, else
    sized from the host, the run's `files` and what embeds its chunks inline
    (`code_backfill_workers.sized`). A run that embeds few of its chunks (`reused`:
    the entry copies their vectors from another namespace, or the namespace is
    already indexed under the run's label) is not counted as one its local model
    embeds.

    A run that names no count starts workers only when it runs the edge pass anyway
    (`edge_pass`): batches written side by side owe that pass, and a run that declined
    it, a `--paths-file` repair and a resumed run with none recorded would gain it."""
    from server.embedding.embedder import provider_for
    from server.settings import settings

    asked = args.workers or settings.code_backfill_workers
    if asked:
        return int(asked)
    if not edge_pass:
        return 1
    provider = "" if embedder is None else provider_for(embedder.model_name)
    n = code_backfill_workers.sized(
        files,
        hosted=provider not in ("", "local", "fake"),
        local=provider == "local" and not reused,
    )
    if n > 1:
        print(f"workers: {n}, sized from this host (--workers N sets the count)")
    return n


async def _index_batches(
    run: _Run, batches: list[tuple[int, list[str]]], workers: code_backfill_workers.Workers | None
) -> AsyncGenerator[tuple[int, list[str], dict[str, int], str], None]:
    """The index phase's cursor batches in order, each with its own counters and why it
    stops the run ("" once written): in this process, or across `workers`."""
    if workers is not None:
        async for done in workers.index_batches(batches):
            yield done
        return
    for b, chunk in batches:
        run.counters = index_counters()
        held = await run.batch(chunk)
        yield b, chunk, run.counters, held
        if held:
            return


async def _index_phase(
    run: _Run,
    paths: list[str],
    batches: list[tuple[int, list[str]]],
    workers: code_backfill_workers.Workers | None,
    *,
    counters: dict[str, int],
    cursor_key: str,
    started: float,
) -> str:
    """Run the batches, moving the cursor past each one once every earlier one is
    written; why one stopped the run (the org's switch held it, or a write of it
    failed), "" once all are written. A batch written beside that one is counted and
    the cursor stays, so the next run resumes there."""
    held = ""
    repair = _is_repair(run.args)
    async with contextlib.aclosing(_index_batches(run, batches, workers)) as done:
        async for b_start, chunk_paths, part, why in done:
            add_counters(counters, part)
            if held:
                continue
            if why:
                held = why
                print(f"backfill stopped at {b_start}/{len(paths)}: {held}", file=sys.stderr)
                continue
            if not repair:
                await run.repo.set_state(
                    run.org, run.ns, cursor_key, str(b_start + len(chunk_paths))
                )
            rate = counters["files"] / max(time.monotonic() - started, 1e-9)
            print(
                f"  [{b_start + len(chunk_paths)}/{len(paths)}] files={counters['files']} "
                f"chunks={counters['chunks']} symbols={counters['symbols']} "
                f"edges={counters['edges']} errors={counters['errors']} "
                f"({rate:.1f} files/s)"
            )
    return held


async def _backfill(args: argparse.Namespace) -> int:
    # The run's `--workers` processes close on this stack once the run returns, its
    # records written, as one process retires after its command returns.
    async with contextlib.AsyncExitStack() as stack:
        return await _backfill_run(args, stack)


async def _backfill_run(args: argparse.Namespace, stack: contextlib.AsyncExitStack) -> int:
    from server.code.store.index import CodeRepo
    from server.core.ch import get_client, set_query_tag

    if refused := _repair_refusal(args):
        print(refused, file=sys.stderr)
        return 2
    if getattr(args, "contract_facets", False):
        set_query_tag("code.contract_facets.backfill")
    if args.phase == "embed":
        if (args.workers or 1) > 1:
            print("--workers applies to --phase index", file=sys.stderr)
            return 2
        return await _backfill_embed(CodeRepo(), *_identity(args), args)
    if (worker := getattr(args, "backfill_worker", None)) is not None:
        run = await worker_run(args, worker.head, worker.started)
        return await code_backfill_workers.serve(run, worker)
    # Before declaring the org: an unconfigured entry records nothing.
    cfg = _local_entry(_repo_cfg(args))
    await connect_code_plane(get_client(), args)
    org, ns = _identity(args)
    repo = CodeRepo()

    git_dir = cfg.git_dir
    if not await asyncio.to_thread(os.path.isdir, git_dir):
        print(f"git dir {git_dir} missing — run `loom code init`", file=sys.stderr)
        return 2

    head = await _backfill_head(git_dir, cfg, args)
    prefixes = cfg.path_prefixes
    repair = _is_repair(args)
    paths, tree = await _backfill_paths(cfg, args, head)
    print(
        f"backfill: {cfg.org}/{cfg.namespace} branch={cfg.git_branch} "
        f"{len(paths)} files at {head[:12]} (prefixes {prefixes}"
        + (f", vectors reused from {cfg.embed_reuse_from}" if cfg.embed_reuse_from else "")
        + ")"
    )

    from server.embedding.embedder import get_embedder

    embedder = None
    if args.embed:
        embedder = get_embedder()
        if "fake" in embedder.model_name and not getattr(args, "allow_fake_embedder", False):
            print(
                f"refusing to backfill with the fallback embedder {embedder.model_name!r}: "
                "the vectors would be unusable. Set OPENAI_API_KEY (or a local model) "
                "or pass --allow-fake-embedder for a dev run.",
                file=sys.stderr,
            )
            return 2
        if refused := await _refused_credential(embedder, org, ns):
            print(
                f"the embedding provider refused the credentials for {embedder.model_name!r} "
                f"({refused}): every chunk would be stored as a stub. Fix the key, or run "
                "without --embed and fill the stubs with --phase embed after.",
                file=sys.stderr,
            )
            return 2
        print(f"embedding inline with {embedder.model_name}")
    else:
        model = get_embedder().model_name
        print(f"chunks stored as dim=0 stubs for model {model}; run --phase embed after")

    suffix = str(getattr(args, "embedding_model_suffix", "") or "")
    cursor_key = f"backfill_cursor:index{suffix}"
    owed_key = f"backfill_edges_owed:index{suffix}"
    mode = "repair" if repair else "twin" if suffix else "backfill"
    done_upto = "" if repair else await repo.get_state(org, ns, cursor_key)
    recorded = "" if repair else await repo.get_state(org, ns, owed_key)
    owed_in_one_process = _edge_pass(args, done_upto, recorded, side_by_side=False)
    # A chunk with a live row under the run's label is not embedded again.
    indexed = not suffix and await repo.get_state(org, ns, "git_head")
    args.workers = _worker_count(
        args,
        len(paths),
        embedder,
        edge_pass=bool(owed_in_one_process),
        reused=bool(indexed) or cfg.embed_reuse_from not in ("", ns),  # as the ingest reads it
    )
    size = _batch_files(len(paths), args.workers)
    run = await _Run.open(repo, cfg, args, head, org=org, ns=ns, embedder=embedder)
    model_name = run.model_name
    if suffix:
        print(f"twin label: rows written under embedding_model={model_name!r}")
    start_idx = int(done_upto) if done_upto.isdigit() else 0
    batches = _cursor_batches(paths, start_idx, size=size)
    side_by_side = args.workers > 1 and code_backfill_workers.side_by_side(batches)
    owed = _edge_pass(args, done_upto, recorded, side_by_side=side_by_side)
    if not repair and owed != recorded:
        # Before the first batch: a run interrupted from here on leaves the pass owed.
        await repo.set_state(org, ns, owed_key, owed)
    started = time.monotonic()
    counters = index_counters()
    second: dict[str, int] | None = None
    edge_batches = len(_cursor_batches(paths, size=size)) if owed else 0
    workers = await stack.enter_async_context(_workers_for(args, head, len(batches), edge_batches))
    if workers is None:
        _share_cpus(embedder, 1)  # this process embeds only when it starts no worker
    held = await _index_phase(
        run, paths, batches, workers, counters=counters, cursor_key=cursor_key, started=started
    )
    if tree is not None and not suffix and not held:
        # Before the edge pass, so that it binds against this commit's files only: a
        # call to a function that moved out of a gone file otherwise keeps no edge.
        await _retire_gone(run, tree, counters)
    if getattr(args, "contract_facets", False) and not held:
        await _retire_orphan_contracts(run, counters)
    if owed and not held:
        if recorded:
            print(f"edge second pass owed by an earlier run of this backfill ({recorded})")
        elif owed == "first-backfill":
            print("first full backfill of this namespace: edge second pass implied")
        elif owed == "workers":
            print("workers: batches were written side by side; the edge pass binds them")
        second = await _second_edge_pass(run, paths, workers, size=size)
    # By pass, read before the edge pass's rows join the run's counters below.
    lost = {"index phase": unwritten(counters), "second edge pass": unwritten(second or {})}
    if second is not None:
        counters["edges_second_pass"] = second["edges"]
        # The run's counters, printed and recorded, hold both passes' errors and rows
        # left out; the lines on stderr split the rows by pass.
        counters["errors"] += second["errors"]
        count_unwritten(counters, lost["second edge pass"])
    if held or lost["second edge pass"]:
        # A hold or a failed write stopped the run: no watermark, and the cursor and the
        # owed edge pass say where the next run starts. The batches written before the
        # stop are compacted, republished and recorded.
        await _close_index(repo, counters, org, ns, model_name, started, head, mode)
        _say_unwritten(head, lost)
        return 1
    if second is not None and not repair:
        # The pass ran to its end and every write landed. A file that failed in it is
        # counted and named, and does not keep the pass owed, whatever raised (its own
        # content, or a read that timed out) and whatever the exit code: a file that
        # always fails would otherwise keep the pass owed by every later run. A full
        # rerun owes the pass again; only `--no-edges-second-pass` then skips it.
        await repo.set_state(org, ns, owed_key, "")
    if getattr(args, "dialect_folder_pass", False):
        folder = await _dialect_folder_pass(repo, org, ns, head)
        counters["dialect_inherited"] = folder["inherited"]
    # A targeted repair proves nothing about the rest of the tree, and a twin label
    # nothing about the live label's coverage: the per-merge watermark keeps walking
    # every commit it has not seen, from where the live backfill left it.
    if not repair and not suffix:
        await repo.set_state(org, ns, "git_head", head, detail="backfill")
        from server.code.app.index import history_bound
        from server.code.app.index.bootstrap import record_backfill_stamps

        await record_backfill_stamps(repo, org, ns)
        # Where the commit sits in the merged-PR ledger, so a backfill of an older
        # commit is not ranked or linked by changes merged after it.
        await history_bound.publish(cfg, repo)
    await _close_index(repo, counters, org, ns, model_name, started, head, mode)
    if not repair:
        # Cleared once the phase has published: an interrupted run resumes at the end.
        await repo.set_state(org, ns, cursor_key, "")
    if repair:
        print(f"repair complete at {head[:12]} (watermark untouched): {counters}")
        return backfill_index_exit_code(counters["files"], counters["errors"])
    if suffix:
        print(f"twin backfill complete at {head[:12]} (watermark untouched): {counters}")
        return backfill_index_exit_code(counters["files"], counters["errors"])
    print(f"backfill index phase complete at {head[:12]}: {counters}")
    _note(phase="index", head=head[:12], total_paths=len(paths), **counters)
    if not args.embed:
        print("run: loom code backfill --phase embed")
    return backfill_index_exit_code(counters["files"], counters["errors"])


def prefix_coverage_note(all_paths: list[str], prefixes: tuple[str, ...], *, top: int = 6) -> str:
    """What the entry's path prefixes leave outside the
    index, by top-level directory — '' when nothing is left out. The default
    prefixes are ClickHouse-shaped (src/, base/, programs/, tests/, ci/); on
    another layout they can silently drop whole trees (docs/, include/) and
    root files. The operator reads this line at the start of the backfill,
    not in a census afterwards."""
    if not prefixes:
        return ""
    outside = [p for p in all_paths if not p.startswith(prefixes)]
    if not outside:
        return ""
    counts: dict[str, int] = {}
    for path in outside:
        key = path.split("/", 1)[0] + "/" if "/" in path else "(root files)"
        counts[key] = counts.get(key, 0) + 1
    ranked = sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[:top]
    listed = ", ".join(f"{k} {n}" for k, n in ranked)
    more = len(counts) - len(ranked)
    tail = f", +{more} more" if more > 0 else ""
    return (
        f"prefixes leave {len(outside)} of {len(all_paths)} files outside the index: "
        f"{listed}{tail} — set the entry's path_prefixes if any belong in it"
    )


async def _tree_paths_with_coverage(
    git_dir: str, head: str, prefixes: tuple[str, ...]
) -> tuple[list[str], list[str]]:
    """The paths a full backfill indexes (`ls_tree` under the prefixes) and the
    commit's whole listing, which they are cut from and which feeds the coverage
    line."""
    from server.code.app.index import gitrepo

    everything = await gitrepo.ls_tree(git_dir, head)
    paths = [p for p in everything if p.startswith(prefixes)] if prefixes else everything
    note = prefix_coverage_note(everything, prefixes)
    if note:
        print(f"backfill: {note}")
    return paths, everything


async def _retire_gone(run: _Run, tree: list[str], counters: dict[str, int]) -> None:
    """Tombstone the namespace's live files that `tree`, the whole listing of the
    run's commit, does not have, with the ingest worker's rule for a deleted file
    (`tombstone_file`); each is counted as `retired`. A file outside the entry's path
    prefixes that the commit still has is kept. A file whose tombstones fail is named
    on stderr and counted in `errors`, and the next full run retires it."""
    from server.code.app.index.ingest import tombstone_file

    live = await run.repo.file_identities(run.org, run.ns)
    gone = sorted({path for path, _commit, _blob in live}.difference(tree))
    for path in gone:
        try:
            await tombstone_file(
                run.repo, run.org, run.ns, path=path, embedding_model=run.model_name
            )
        except Exception as e:  # noqa: BLE001 — per-file, keep going
            counters["errors"] += 1
            print(f"  ! retire {path}: {type(e).__name__}: {e}", file=sys.stderr)
            continue
        counters["retired"] = counters.get("retired", 0) + 1
    if gone:
        print(
            f"retired {counters.get('retired', 0)} of {len(gone)} indexed files "
            f"that {run.head[:12]} does not have"
        )


def lane_languages(text: str) -> tuple[str, ...]:
    """The argparse type of `--languages`: its comma-separated lane ids, each a lane of
    `LANE_EXTENSIONS` this build parses (`FAST_TIER_LANGS`)."""
    from server.code.app.index.ingest_parse import FAST_TIER_LANGS
    from server.code.domain.extract.lang_text import LANE_EXTENSIONS

    langs = tuple(dict.fromkeys(s.strip().lower() for s in text.split(",") if s.strip()))
    if not langs:
        raise argparse.ArgumentTypeError("name at least one language, such as csharp")
    lanes = tuple(dict.fromkeys(lane for lane, _name in LANE_EXTENSIONS.values()))
    for lang in langs:
        if lang not in lanes:
            raise argparse.ArgumentTypeError(
                f"{lang}: not a lane that replaced a text reading ({', '.join(lanes)})"
            )
        if lang not in FAST_TIER_LANGS:
            raise argparse.ArgumentTypeError(
                f"{lang}: this build has no parser for it; nothing to re-read"
            )
    return langs


async def _retire_orphan_contracts(run: _Run, counters: dict[str, int]) -> None:
    """The orphan sweep of `--contract-facets`: tombstone the live contract facts of the
    paths the index no longer holds, 100 paths at a time, each path counted in
    `contracts_retired`. Those are the rows of files deleted or renamed while a build
    that did not retire them served, which the re-read of the tip cannot see. A path's
    rows younger than two ingest passes are kept (`orphan_contract_paths`): the sweep
    holds no ingest lease, and a file being ingested writes them before its file row.
    A failed read or write is named on stderr and counted in `errors`, and the run
    still closes its index phase; the next run retires what is left."""
    from server.code.store.index import CodeRepo
    from server.settings import settings

    grace_s = 2 * int(settings.code_ingest_max_pass_seconds)
    try:
        orphans = await run.repo.orphan_contract_paths(run.org, run.ns, grace_s)
    except Exception as e:  # noqa: BLE001 — the index phase must still close
        counters["errors"] += 1
        print(f"  ! read the orphan contract paths: {type(e).__name__}: {e}", file=sys.stderr)
        return
    retired = 0
    for start in range(0, len(orphans), 100):
        batch = orphans[start : start + 100]
        try:
            live = await run.repo.live_contracts_for_paths(run.org, run.ns, batch)
            rows = [
                CodeRepo.tombstone_of("code_contract_facets", r) for rs in live.values() for r in rs
            ]
            if rows:
                await run.repo.insert_rows("code_contract_facets", rows)
        except Exception as e:  # noqa: BLE001 — the index phase must still close
            counters["errors"] += 1
            print(
                f"  ! retire the contract facts of {len(batch)} paths from {batch[0]}: "
                f"{type(e).__name__}: {e}",
                file=sys.stderr,
            )
            continue
        retired += sum(1 for rs in live.values() if rs)
    counters["contracts_retired"] = retired
    print(f"retired the contract facts of {retired} files the index no longer holds")


def _repair_refusal(args: argparse.Namespace) -> str:
    """Why the run refuses its flags, or "": `--languages` and `--contract-facets` each
    re-read every file of a set at the tip, which a path list, a sample or the other
    set would cut."""
    languages = getattr(args, "languages", ())
    contracts = getattr(args, "contract_facets", False)
    cut = getattr(args, "paths_file", "") or getattr(args, "limit", 0)
    if languages and contracts:
        return (
            "--languages and --contract-facets each choose the files to re-read: "
            "run them one at a time"
        )
    if languages and cut:
        return "--languages re-reads every file of its languages: drop --paths-file and --limit"
    if contracts and cut:
        return (
            "--contract-facets re-reads every file that can state a contract fact: "
            "drop --paths-file and --limit"
        )
    return ""


def _is_repair(args: argparse.Namespace) -> bool:
    """Whether the run re-reads chosen files (`--paths-file`, `--languages`,
    `--contract-facets`) and leaves the watermark, the cursor and the rest of the tree
    alone."""
    return bool(
        getattr(args, "paths_file", "")
        or getattr(args, "languages", ())
        or getattr(args, "contract_facets", False)
    )


async def _backfill_paths(
    cfg: Any, args: argparse.Namespace, head: str
) -> tuple[list[str], list[str] | None]:
    """The paths the run indexes, headers first, and the commit's whole listing when
    the run walks all of it: None for a `--paths-file`, `--languages` or
    `--contract-facets` repair and a `--limit` sample, which say nothing about the files
    they leave out."""
    from server.code.app.index.ingest_headers import headers_first
    from server.code.domain.extract.lang_text import lane_for_path

    tree = None
    prefixes = cfg.path_prefixes
    if paths_file := getattr(args, "paths_file", ""):
        listed = await asyncio.to_thread(pathlib.Path(paths_file).read_text, "utf-8")
        wanted = [ln.strip() for ln in listed.splitlines() if ln.strip()]
        paths = [p for p in wanted if p.startswith(prefixes)]
        print(f"repair mode: {len(paths)} of {len(wanted)} listed paths are inside {prefixes}")
    elif languages := getattr(args, "languages", ()):
        indexed, _ = await _tree_paths_with_coverage(cfg.git_dir, head, prefixes)
        paths = [p for p in indexed if lane_for_path(p) in languages]
        print(f"repair mode: {len(paths)} files of {', '.join(languages)} at the tip")
    elif getattr(args, "contract_facets", False):
        from server.code.domain.contracts import is_contract_path
        from server.code.domain.extract.lang_detect import detect_by_extension
        from server.code.domain.extract.treesitter import lang_for_path

        indexed, _ = await _tree_paths_with_coverage(cfg.git_dir, head, prefixes)
        paths = [
            p for p in indexed if is_contract_path(p, lang_for_path(p) or detect_by_extension(p))
        ]
        print(f"repair mode: {len(paths)} files that can state a contract fact at the tip")
    else:
        paths, tree = await _tree_paths_with_coverage(cfg.git_dir, head, prefixes)
    if args.limit:
        paths, tree = paths[: args.limit], None
    return headers_first(paths), tree


def _edge_pass(
    args: argparse.Namespace, done_upto: str, recorded: str, *, side_by_side: bool
) -> str:
    """Why this run of `args` owes the edge pass (`edge_pass_owed`), given why an earlier
    run recorded it owed; a repair reads and records nothing. A `--languages` run asks for
    the pass unless declined: a call between two of its files binds only once the name
    table holds both."""
    declined = bool(getattr(args, "no_edges_second_pass", False))
    implied = bool(getattr(args, "languages", ())) and not declined
    return edge_pass_owed(
        explicit=bool(getattr(args, "edges_second_pass", False) or implied),
        declined=declined,
        repair=_is_repair(args),
        done_upto=done_upto,
        recorded=recorded,
        side_by_side=side_by_side,
    )


def edge_pass_owed(
    *,
    explicit: bool,
    declined: bool,
    repair: bool,
    done_upto: str,
    recorded: str,
    side_by_side: bool,
) -> str:
    """Why this run owes the edges-only second pass, '' when it does not. A
    namespace's FIRST full backfill indexes files in tree order, so a call to a
    function whose file comes later binds nothing (a call in fastify.js to
    `buildRouting(…)` reads `unresolved, 0 candidates` while lib/route.js is not
    yet indexed); the second pass repairs that, so a first full backfill implies
    it. `--edges-second-pass` asks for it on any run, `--no-edges-second-pass`
    declines it. A cursor run records the reason before its first batch and
    clears it once the pass is done (`recorded`), so a resumed run, or a rerun
    after an interrupted pass, still runs it. A resumed run with nothing
    recorded, and a repair (`--paths-file`, `--languages`, `--contract-facets`), imply
    nothing; `_edge_pass` asks for the pass on a `--languages` run.

    A run whose workers wrote batches side by side (`side_by_side`) owes it
    whatever the flags say: a file there resolved against a name table the other
    workers were still filling, where one process would have bound it, so a
    repair runs it too and `--no-edges-second-pass` does not
    decline it. A run sized from the host starts no worker unless it owes the pass
    in one process (`_worker_count`), so a run that declines the pass writes side by
    side only under a count the operator set. The pass such a run recorded
    (`recorded == "workers"`) stays owed by every later run until one finishes it,
    whether the earlier count was sized or set: a later run cannot decline it, and
    because it runs the pass anyway it is sized from the host too."""
    if side_by_side or recorded == "workers":
        return "workers"
    if explicit:
        return "requested"
    if declined or repair:
        return ""
    if recorded:
        return recorded
    return "" if done_upto else "first-backfill"


async def _second_edge_pass(
    run: _Run, paths: list[str], workers: code_backfill_workers.Workers | None, *, size: int
) -> dict[str, int]:
    """The edges-only pass over the same paths once the whole
    tree is indexed. The first pass resolved each file against the name table
    as it stood — a fresh namespace's dbt model indexed before the model it
    `ref()`s bound nothing (bench callers F1 0.286 → 1.0 on the second
    pass). Same rounds as the index phase; chunks, symbols and facets are
    left alone, edges are key-diffed against the live rows. It starts from the
    index as it now stands (`forget_index_reads`), not what the index phase cached
    of it. Across `workers` its batches run in any order: names resolve against the
    finished symbols, but a Python class's inherited members are read from the edges
    the pass has rewritten so far, in tree order or in no order, so the files below a
    class whose bases the pass wrote are resolved again once it ends
    (`_rebind_subclasses`). `size` is the run's files per cursor batch, the one its
    workers were counted by."""
    from server.code.app.index.ingest_resolve import forget_index_reads
    from server.code.store.index import version_now

    forget_index_reads()
    started = time.monotonic()
    since = version_now()
    counters = run.edges
    batches = _cursor_batches(paths, size=size)
    print(f"second edge pass: {len(paths)} files against the finished name table")
    if not await _edge_round(run, workers, batches, counters):
        again = await _rebind_subclasses(run, workers, set(paths), since, size=size)
        add_counters(counters, again | {"files": 0})  # each file counts once in `files`
    why = write_failed(counters)
    ended = f"stopped: {why}" if why else "complete"
    print(
        f"second edge pass {ended}: files={counters['files']} edges=+{counters['edges']} "
        f"errors={counters['errors']} in {time.monotonic() - started:.0f}s"
    )
    return counters


# not a setting: rounds of the second resolution; a file the pass failed can write its
# bases in one, whose subclasses the next takes, and another writer can add more
_REBIND_ROUNDS = 3


async def _rebind_subclasses(
    run: _Run,
    workers: code_backfill_workers.Workers | None,
    covered: set[str],
    since: int,
    *,
    size: int,
) -> dict[str, int]:
    """A second resolution, across `workers` as the pass ran, of the pass's Python files
    (`covered`) below a class whose `inherits` rows were written from `since` on.

    A subclass resolved before its base's edge landed left the calls it makes through that
    base (`super().m()`, an inherited `self.m()`) unbound. An `inherits` edge binds against
    the finished name table alone, so after the pass the hierarchy is final but for the
    files that failed in it. One round binds the subclasses; a file the pass failed that
    it resolves writes its own classes' bases, and the next round takes the files below
    those. Its reads are sequential: the pass's rows came from other connections. A file
    outside the pass stays as the revision that indexed it left it. Counted apart from the
    pass, where each file counts once."""
    from server.code.store.index import version_now

    counters = edge_counters()
    python = covered & set(await run.repo.live_paths_for_lang(run.org, run.ns, "python"))
    if not python:
        return counters
    for _ in range(_REBIND_ROUNDS):
        stamp = version_now()
        paths = await _below_rewritten_classes(run, python, since)
        if not paths:
            break
        since = stamp
        print(f"second edge pass: {len(paths)} files below a class whose bases it wrote")
        batches = _cursor_batches(paths, size=size)
        if await _edge_round(run, workers, batches, counters, sequential=True):
            break
    if counters["files"] or counters["errors"]:
        print(
            f"second edge pass, files resolved again: files={counters['files']} "
            f"edges=+{counters['edges']} errors={counters['errors']}"
        )
    return counters


async def _edge_round(
    run: _Run,
    workers: code_backfill_workers.Workers | None,
    batches: list[tuple[int, list[str]]],
    counters: dict[str, int],
    *,
    sequential: bool = False,
) -> str:
    """Edges-only batches into `counters`, across `workers` when the run has them, their
    reads sequential if asked: "" once written, else why the run stops."""
    from server.core.ch import sequential_reads

    if workers is not None:
        for part in await workers.edge_batches(batches, sequential=sequential):
            add_counters(counters, part)
        return write_failed(counters)
    kept, run.edges = run.edges, counters
    try:
        with sequential_reads() if sequential else contextlib.nullcontext():
            for _b, chunk in batches:
                if await run.edge_batch(chunk):
                    break
    finally:
        run.edges = kept
    return write_failed(counters)


async def _below_rewritten_classes(run: _Run, python: set[str], since: int) -> list[str]:
    """The `python` files holding a class up to `PY_BASES_DEPTH` levels below a class of
    a `python` file whose `inherits` rows were written from `since` on: the levels a
    file's hierarchy read climbs; the walk passes through classes of other files. A row
    to a base declared in the subclass's own file does not add that file: the file takes
    that base's bases from its parse, not from the base's rows. The walk still passes
    through the subclass. Read sequentially, right after other connections' inserts: a
    replica that lags them would miss a class."""
    from server.code.app.index.ingest_edges import PY_BASES_DEPTH
    from server.code.store.index.edges import EDGE_READ_IDS_MAX as cap
    from server.code.store.index.edges import INHERITS_WRITTEN_PAGE
    from server.core.ch import sequential_reads

    repo, org, ns = run.repo, run.org, run.ns
    paths: set[str] = set()
    with sequential_reads():
        after = ""
        file_of: dict[str, str] = {}  # each walked class's declaring file
        while page := await repo.inherits_written_since(org, ns, since, after=after):
            file_of |= {cls: path for cls, path in page if path in python}
            if len(page) < INHERITS_WRITTEN_PAGE:
                break
            after = page[-1][0]
        ids = list(file_of)
        for _ in range(PY_BASES_DEPTH):
            below = []
            for i in range(0, len(ids), cap):
                rows = await repo.edges_for_symbols(
                    org,
                    ns,
                    ids[i : i + cap],
                    direction="callers",
                    edge_kinds=["inherits"],
                    limit=100_000,
                )
                for r in rows:
                    frm, path = str(r["from_symbol_id"]), str(r["path"])
                    if file_of[str(r["to_symbol_id"])] != path:
                        paths.add(path)
                    if frm not in file_of:
                        file_of[frm] = path
                        below.append(frm)
            ids = below
    return sorted(paths & python)


async def _dialect_folder_pass(repo: Any, org: str, ns: str, head: str) -> dict[str, int]:
    """Every live SQL file without a `dialect` facet takes
    the dialect its own directory's text-decided files agree on, written as
    a file-level facet at confidence 0.5 (`CONF_FOLDER`) — a reader filtering
    by dialect sees the whole folder, and the confidence says which rows
    were the folder's word rather than the file's. Two reads and one insert
    for the namespace."""
    from server.code.domain.extract.lang_sql_dialect import (
        CONF_FOLDER,
        FACET_DIALECT,
        folder_dialects,
    )
    from server.code.domain.extract.lang_sql_model import SQL_LANG
    from server.code.store.index import build_row

    facets = await repo.live_dialect_facets(org, ns)
    decided = [(str(r["path"]), str(r["name"]), float(r["confidence"])) for r in facets]
    have = {p for p, _d, _c in decided}
    sql_paths = await repo.live_paths_for_lang(org, ns, SQL_LANG)
    undecided = sorted(p for p in sql_paths if p not in have)
    assigned = folder_dialects(decided, undecided)
    rows = [
        build_row(
            "code_test_facets",
            org=org,
            namespace=ns,
            facet_kind=FACET_DIALECT,
            name=d,
            path=p,
            ordinal=0,
            line=1,
            confidence=CONF_FOLDER,
            indexed_commit=head,
        )
        for p, d in assigned.items()
    ]
    if rows:
        await repo.insert_rows("code_test_facets", rows)
    by_dialect: dict[str, int] = {}
    for d in assigned.values():
        by_dialect[d] = by_dialect.get(d, 0) + 1
    print(
        f"dialect folder pass: {len(sql_paths)} SQL files, {len(have & set(sql_paths))} decided by "
        f"text, {len(undecided)} undecided, {len(assigned)} inherit their folder's {by_dialect}"
    )
    return {"undecided": len(undecided), "inherited": len(assigned)}


async def _close_index(
    repo: Any,
    counters: dict[str, int],
    org: str,
    ns: str,
    model_name: str,
    started: float,
    head: str,
    mode: str,
) -> None:
    """The index phase's end, after its last watermark write: compact what it wrote,
    record its pass and republish its counts. A repair moves no watermark, so it records
    `name_table`: the state generation then moves with the name rows it rewrote."""
    if mode == "repair":
        from server.code.app.index.reconcile import record_name_table

        await record_name_table(
            repo, org, ns, head, by="repair", files=counters["files"], errors=counters["errors"]
        )
    await _compact_after_bulk(counters["chunks"] + counters.get("moved", 0), model_name)
    await _record_manual_pass(
        "code_ingest",
        org,
        ns,
        started=started,
        done=counters["files"],
        rows_written=counters["chunks"] + counters["symbols"] + counters["edges"],
        # A row a failed write left out is a failure of the pass, as a file's error is:
        # the number adds failed files and rows left out.
        errors=counters["errors"] + sum(unwritten(counters).values()),
        counters=counters,
        phase="index",
        head=head[:12],
        mode=mode,
    )
    await _republish_counts(repo, org, ns)


async def _republish_counts(repo: Any, org: str, ns: str) -> None:
    """The shared coverage and counts rows the ingest pass publishes after it moves
    rows. They are read with sequential consistency, because the run's own writes,
    the `git_head` the fingerprint carries included, may not have reached the
    replica that serves the read. The counts row is written last and only once the
    coverage row is: while it trails the chunk table, the next embed phase
    republishes both."""
    from server.core.ch import sequential_reads

    with sequential_reads():
        try:
            await repo.refresh_coverage(org, ns, must_land=True)
        except Exception as e:  # noqa: BLE001 — never fail a finished phase over a cache row
            print(
                f"  coverage and counts not republished: {type(e).__name__}: {e}", file=sys.stderr
            )
            return
        try:
            await repo.refresh_table_counts(org, ns)
        except Exception as e:  # noqa: BLE001 — never fail a finished phase over a cache row
            print(f"  table counts not republished: {type(e).__name__}: {e}", file=sys.stderr)


async def _held_batch(
    repo: Any,
    org: str,
    ns: str,
    batch_paths: list[str],
    *,
    source: Any,
    one: Any,
    denylist: Any,
    git_dir: str,
    head: str,
    counters: dict[str, int],
    embedding_model: str,
    reuse_from: str,
) -> str:
    """One cursor batch as the org's model calls, so its switch applies to them;
    "" once written, else why the switch held it (the cursor stays). The rows its
    failed writes left out are added to `counters` either way."""
    try:
        with customer.for_org(org, namespace=ns):
            await _backfill_batch_rounds(
                repo,
                org,
                ns,
                batch_paths,
                source=source,
                one=one,
                denylist=denylist,
                git_dir=git_dir,
                head=head,
                counters=counters,
                embedding_model=embedding_model,
                reuse_from=reuse_from,
            )
    except customer.HOLDS as e:
        return str(e)
    return ""


async def _backfill_batch_rounds(
    repo: Any,
    org: str,
    ns: str,
    batch_paths: list[str],
    *,
    source: Any,
    one: Any,
    denylist: Any,
    git_dir: str,
    head: str,
    counters: dict[str, int],
    embedding_model: str = "",
    reuse_from: str = "",
    edges_only: bool = False,
) -> None:
    """One cursor batch of the CLI backfill in rounds of
    `code_ingest_round_files`: the round's sources
    are read first, `RoundReads.prefetch` parses them and answers every
    file's live-edge / live-symbol / declined-site / caller-guard / name reads
    from one statement each, and `ingest_file` runs against the wrapper with
    the parse it already holds. A per-file `live_symbols_for_path` read is one
    whole-namespace-slice scan per file (~1 s, growing with the branch), which
    caps a 50k-file release branch at ~2 files/s whatever `--concurrency`.
    With `embedding_model` the round also reads its chunk index, a refused path's
    rows and, from `reuse_from`, the vectors its new files copy, once each; the
    edge pass (`edges_only`) reads no chunk but a refused path's.
    Round size 0 keeps the per-file reads (the wrapper then only delegates).

    The rows a round's failed writes left out are added to `counters` as the round
    ends, however it ends, and the batch ends with that round: the run stops there
    and the next one resumes at this batch. A write is sent when a later read or write
    of the round needs the buffer written, so its failure raises in that file's
    ingest, where it is one file's error or a stage's logged failure; the rows it
    dropped belong to any file of the round. The write as a round ends is sent here,
    in no file's ingest: its failure is printed."""
    from server.code.app.index.pass_budget import git_text_source
    from server.code.app.index.round_reads import RoundReads, round_size, rounds

    size = round_size()
    with git_text_source(git_dir, head):
        for rnd in rounds(batch_paths, size):
            found = dict(await asyncio.gather(*(source(p) for p in rnd)))
            sources = {p: src for p, src in found.items() if src is not None}
            reads = RoundReads(repo, org, ns)
            try:
                async with reads:
                    if size > 0:
                        await reads.prefetch(
                            sources,
                            denylist,
                            embedding_model=embedding_model,
                            edges_only=edges_only,
                            reuse_from=reuse_from,
                        )
                    await gather_or_cancel(
                        *(one(reads, p, sources[p]) for p in rnd if p in sources)
                    )
                    # Written here so a failure is printed and counted. `__aexit__` then
                    # finds nothing buffered; after a hold or a cancellation it is the
                    # only write, and its failure ends the command.
                    try:
                        await reads.flush()
                    except Exception as e:  # noqa: BLE001 — counted below; the run reports it
                        print(
                            f"  ! write as the round of {rnd[0]} ended: {type(e).__name__}: {e}",
                            file=sys.stderr,
                        )
            finally:
                count_unwritten(counters, reads.unwritten)
            if reads.unwritten:
                return


async def _backfill_head(git_dir: str, cfg: Any, args: argparse.Namespace) -> str:
    """The commit a backfill indexes. `--commit` pins it (resolved in the
    clone, never fetched); otherwise the branch tip after the usual fetch."""
    from server.code.app.index import gitrepo

    pinned = str(getattr(args, "commit", "") or "").strip()
    if pinned:
        return await gitrepo.resolve_commit(git_dir, pinned)
    if not getattr(args, "no_fetch", False):
        await gitrepo.fetch(
            git_dir,
            cfg.git_remote,
            cfg.git_branch,
            token=cfg.github_token,
            proxy_identity=cfg.git_proxy_identity,
        )
    return await gitrepo.head_sha(git_dir, cfg.git_branch)


def _say_unwritten(head: str, lost: dict[str, dict[str, int]]) -> None:
    """Say on stderr what the run's failed writes left out of the index, by pass and
    table, and the command that writes it; nothing when every write landed. The count
    is an upper bound: a write the client gave up on can still have landed."""
    rows = sum(n for by_table in lost.values() for n in by_table.values())
    if not rows:
        return
    passes = "; ".join(
        f"{name}: " + ", ".join(f"{table} {n}" for table, n in by_table.items())
        for name, by_table in lost.items()
        if by_table
    )
    print(
        f"backfill at {head[:12]}: failed writes left up to {rows} rows out of the index "
        f"({passes})\nre-run to write them (rows already in the index are kept): "
        + shlex.join(["loom", *sys.argv[1:]]),
        file=sys.stderr,
    )


def backfill_index_exit_code(files: int, errors: int) -> int:
    """Per-file parse errors are skipped and reported inline, and the
    watermark advances regardless — so the exit code must describe the
    PHASE, not demand a perfect corpus. All-or-nothing here would abort a
    `set -e` runbook AFTER the phase completed, before embeddings,
    over one pathological generated file in 10K. Tolerate up
    to 1% file errors on runs large enough for a rate to mean something;
    small delta passes stay strict, where one error IS the signal.

    A failed write is not a file's error: it drops rows of every file whose rows
    shared its buffer, so it stops the run before this allowance applies."""
    tolerated = files // 100 if files >= 100 else 0
    return 0 if errors <= tolerated else 1


def manual_pass_status(done: int, errors: int) -> str:
    """The census vocabulary for an operator-run pass: `idle` did nothing,
    `partial` did some with per-item errors, `failed` only errored, else `ok`."""
    if done and errors:
        return "partial"
    if errors:
        return "failed"
    return "ok" if done else "idle"


async def _record_manual_pass(
    worker: str,
    org: str,
    ns: str,
    *,
    started: float,
    done: int,
    rows_written: int,
    errors: int,
    counters: dict[str, Any],
    **extra: Any,
) -> None:
    """A pass an operator runs outside
    the supervisor leaves a `loom.worker_status` row too, `trigger='manual'`,
    under the worker whose work it did — so the census can tell an operator's
    backfill from the worker's own passes and the row says which namespace
    it ran on. Written now (the process exits); fail-quiet."""
    try:
        from server.workers import status_store

        pass_started, pass_finished = status_store.wall_from_monotonic(started)
        await status_store.record_manual_pass(
            worker,
            namespace=ns,
            status=manual_pass_status(done, errors),
            started=pass_started,
            finished=pass_finished,
            items_done=done,
            rows_written=rows_written,
            partial_failures=errors,
            detail=status_store.detail_text(
                counters,
                {"command": "loom code", **({"org": org} if org else {}), **extra},
            ),
        )
    except Exception as e:  # noqa: BLE001 — health reporting never fails the command
        log.debug("worker_status manual row not written: %s", e)


async def _backfill_embed(repo: Any, org: str, ns: str, args: argparse.Namespace) -> int:
    from server.code.workers.embed_recovery import CodeEmbedRecoveryResult, _embed_rows
    from server.core import org_registry
    from server.embedding.embedder import get_embedder
    from server.settings import settings

    embedder = get_embedder()
    total = 0
    started = time.monotonic()
    result = CodeEmbedRecoveryResult()
    declared = False

    async def _finish(code: int) -> int:
        _note(
            phase="embed",
            embedded=total,
            reused=result.reused,
            failed=result.failed,
            poisoned=result.poisoned,
            switched_off=result.switched_off,
            credentials_refused=result.credentials_refused,
        )
        await _compact_after_bulk(total, embedder.model_name)
        if declared:
            await _republish_counts(repo, org, ns)
        await _record_manual_pass(
            "code_embed_recovery",
            org,
            ns,
            started=started,
            done=total,
            rows_written=total,
            errors=result.failed + result.credentials_refused,
            counters={
                "embedded": total,
                "embed_reused": result.reused,
                "failed": result.failed,
                "poisoned": result.poisoned,
                "credentials_refused": result.credentials_refused,
            },
            phase="embed",
        )
        return code

    async def _pending() -> list[Any]:
        # --include-poisoned: rows that exhausted their attempts get one more
        # pass (inputs are bounded now).
        rows: list[Any] = await repo.pending_embed_chunks(
            org,
            ns,
            embedder.model_name,
            settings.code_embed_max_attempts,
            500,
            include_poisoned=bool(getattr(args, "include_poisoned", False)),
        )
        return rows

    # The first page and the published chunk counts are read before the org is
    # declared (on the client `code_run` connected): a mistyped --org has neither
    # pending rows nor chunks, so a `recording` cell records nothing, and the pass's
    # status row, keyed by namespace, needs no org.
    rows = await _pending()
    declared = bool(rows) or await repo.published_chunks_behind(org, ns)
    if declared:
        from server.core.ch import get_client

        await connect_code_plane(get_client(), args)  # declares the org it now writes
    while rows:
        # Read per page: an org suspended mid-run stops the command, as it stops a worker.
        refused = await org_registry.work_refused()
        if refused is None or not org_registry.takes_work(org, refused):
            print(f"  {org} is not active on this cell — stopping", file=sys.stderr)
            return await _finish(1)
        n = await _embed_rows(
            repo,
            "code_chunks",
            rows,
            embedder,
            text_of=lambda r: str(r.get("context_text") or r.get("content") or ""),
            max_attempts=settings.code_embed_max_attempts,
            result=result,
            refused=refused,
        )
        total += n
        print(
            f"  embedded {total} (+{n}); reused={result.reused} "
            f"failed={result.failed} poisoned={result.poisoned}"
        )
        if result.switched_off:
            # Its rows stay as they are, so the next page would be the same one.
            print(f"  {org}'s model calls are switched off — stopping", file=sys.stderr)
            return await _finish(1)
        if result.credentials_refused:
            # Its rows stay as they are, so the next page would be the same one.
            print(
                f"  the embedding provider refused the credentials "
                f"({result.key_refused.get(org, '')}) — "
                "stopping; fix the key and re-run",
                file=sys.stderr,
            )
            return await _finish(1)
        if n == 0 and result.failed:
            print("  stalling on failures — stopping; re-run to retry", file=sys.stderr)
            return await _finish(1)
        rows = await _pending()
    print(f"embed phase complete: {total} chunks embedded")
    return await _finish(0)
