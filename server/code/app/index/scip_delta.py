"""SCIP delta wire format (versioned) + application to the scip tier.

The producer (CI job or scripts/scip_harness) converts scip-clang protobuf
output into THIS normalized JSON shape — the server never parses protobuf.
Uploaded chunked via code.scip_ingest, assembled and applied by the
code_scip_apply worker. Symbol ids come from the SAME shared hash
(server/code/domain/extract/treesitter.symbol_id) the fast tier uses.

Apply semantics per touched file: upsert every symbol/edge the delta
emits for it, tombstone scip rows in that file the delta no longer emits;
files in `deleted_files` tombstone entirely. A file in `skipped_files` (its
document failed to convert) keeps its rows and is marked stale. Idempotent —
re-applying the same delta converges to the same live set.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import Callable, Generator
from contextlib import AbstractAsyncContextManager
from typing import Annotated, Any, Literal, Protocol

from pydantic import BaseModel, Field

from server.code.app.index.entry_lock import check_held
from server.code.domain.extract.treesitter import symbol_id
from server.code.domain.index.state import SCIP_STALE_PREFIX
from server.code.store.index import CodeRepo, build_row
from server.workers import pass_context

DELTA_VERSION = 1
# The delta versions this build applies. A version-2 delta lists skipped files, whose
# stale marks a build that applies version 1 only does not write, so that build refuses it.
DELTA_VERSIONS = (1, 2)


class ScipSymbol(BaseModel):
    qualified_name: str
    name: str = ""
    kind: str = "function"
    signature: str = ""
    line_start: int = 0
    line_end: int = 0
    doc: str = ""
    scip_symbol: str = ""
    decl_paths: list[str] = Field(default_factory=list)


class ScipEdge(BaseModel):
    edge_kind: Literal["calls", "includes", "inherits", "overrides", "uses_type"] = "calls"
    from_qualified_name: str
    from_signature: str = ""
    to_qualified_name: str
    to_signature: str = ""
    line: int = 0
    # Compiler edges are exact (1.0). The one graded shape is a constructor reached
    # through a factory (`std::make_shared<T>`) on a class with several constructors:
    # the type is exact, the overload is not, so the converter emits one edge per
    # overload at 0.8. Absent from the wire when 1.0.
    confidence: float = Field(default=1.0, ge=0.0, le=1.0)


class ScipFile(BaseModel):
    path: str
    deleted: bool = False
    symbols: list[ScipSymbol] = Field(default_factory=list)
    edges: list[ScipEdge] = Field(default_factory=list)
    # TypeScript references to a term whose definition the converted index does not hold
    # (a member the pass did not index): the converter cannot tell an arrow-function const
    # from a plain one, so it lists the edge it would write for a function apart from
    # `edges`. The apply moves one into `edges` when the stored compiler-tier row of its
    # target is a function. A build that does not know the list ignores it and writes no
    # such edge. Absent from the wire when empty.
    held_edges: list[ScipEdge] = Field(default_factory=list)


# Producer capabilities a delta may declare. `ctor_calls`: a FULL index converted with
# its source, so every file's constructor calls through factories are in the delta; a
# `clang`-tier apply records it in code_index_state (`scip_ctor_calls`) and the read side
# stops labelling a constructor's empty answer `ctor_edges_absent` for scip-covered seeds.
# `full`: a C++ index converted whole. Such a delta speaks for the namespace's
# constructor calls whether it claims them or not: without `ctor_calls` its `clang`-tier
# apply records "0", which withdraws an earlier claim.
FEATURE_CTOR_CALLS = "ctor_calls"
FEATURE_FULL = "full"
STATE_SCIP_CTOR_CALLS = "scip_ctor_calls"


class ScipDelta(BaseModel):
    """A delta held whole: an upload's (`code.scip_ingest`). A harness's delta file is
    read a round at a time (`delta_file.DeltaFile`); `apply_delta` takes either through
    `_Delta`."""

    delta_version: int = DELTA_VERSION
    # a commit is a sha (40 or 64 hex); the header stays small for the whole apply
    commit: str = Field(max_length=64)
    base: str = Field(default="", max_length=64)
    files: list[ScipFile] = Field(default_factory=list)
    deleted_files: list[str] = Field(default_factory=list)
    # documents the converter skipped: their rows stay, marked stale
    skipped_files: list[str] = Field(default_factory=list)
    features: list[Annotated[str, Field(max_length=64)]] = Field(
        default_factory=list, max_length=16
    )

    def rounds(self, max_files: int, keep: Callable[[str], bool]) -> Generator[list[ScipFile]]:
        """Its kept files, then its deleted paths, `max_files` a round."""
        todo = [f for f in self.files if keep(f.path)]
        todo += [ScipFile(path=path, deleted=True) for path in self.deleted_files]
        for start in range(0, len(todo), max_files):
            yield todo[start : start + max_files]


class _Delta(Protocol):
    """What the apply reads of a delta: `ScipDelta` or `delta_file.DeltaFile`."""

    commit: str
    deleted_files: list[str]
    skipped_files: list[str]
    features: list[str]

    def rounds(self, max_files: int, keep: Callable[[str], bool]) -> Generator[list[ScipFile]]: ...


class ScipApplyStats(BaseModel):
    files: int = 0
    symbols_new: int = 0
    symbols_tombstoned: int = 0
    ctor_calls_recorded: bool = False
    ctor_calls_withdrawn: bool = False
    edges_new: int = 0
    edges_tombstoned: int = 0
    edges_dropped_declarations: int = 0
    edges_dropped_unresolved: int = 0  # held on the target's kind, which is not a function
    files_skipped_out_of_scope: int = 0
    files_skipped_excluded: int = 0  # the entry's path denylist


def _path_refusal(org: str, ns: str) -> Any:
    """`path -> reason` from the entry's path-level denylist; an unknown namespace
    refuses nothing."""
    try:
        from server.code.app.index.denylist import denylist_for
        from server.code.domain.index.repos import repo_for_namespace

        cfg = repo_for_namespace(org, ns)
        if cfg is None:
            return lambda _p: ""
        rules = denylist_for(cfg)
        return rules.reason
    except Exception:  # noqa: BLE001 — unknown namespace: apply unfiltered
        return lambda _p: ""


def _indexable_prefixes(org: str, ns: str) -> tuple[str, ...]:
    try:
        from server.code.domain.index.repos import repo_for_namespace

        cfg = repo_for_namespace(org, ns)
        return tuple(cfg.path_prefixes) if cfg else ()
    except Exception:  # noqa: BLE001 — unknown namespace: apply unfiltered
        return ()


async def _declaration_line_test(
    repo: CodeRepo, org: str, ns: str, path: str
) -> Callable[[int], bool] | None:
    """Cross-tier validation: scip-clang 0.4.0 emits no enclosing_range, so
    the converter attributes references to the nearest preceding function
    definition — which turns member-function DECLARATIONS in class bodies
    into false call edges from whatever inline method precedes them
    (e.g. ReplicatedMergeTreeSink::getName 'calling' commitPart from the
    declaration in ReplicatedMergeTreeSink.h). The treesitter
    chunker DOES know body extents: a reference line inside a class
    skeleton but inside no function body is a declaration, not a call.
    Returns None when the file has no treesitter coverage (keep all edges)."""
    try:
        spans = await repo.chunk_spans_for_path(org, ns, path)
    except Exception:  # noqa: BLE001 — validation is best-effort
        return None
    fn_symbol_spans: list[tuple[int, int]] = []
    try:
        fn_symbol_spans = _function_symbol_spans(
            await repo.live_symbols_for_path(org, ns, path, "treesitter")
        )
    except Exception:  # noqa: BLE001 — validation is best-effort
        pass
    return _declaration_line_test_from_spans(spans, fn_symbol_spans)


def _function_symbol_spans(rows: list[dict[str, Any]]) -> list[tuple[int, int]]:
    """The (start, end) spans of the parser tier's function symbols among `rows`: a
    function SYMBOL's span is a body too. The chunker files a component declared through
    a wrapper (`const Grid = forwardRef((…) => …)`) as skeleton windows, and
    the chunk test alone would call every call inside it a "declaration"."""
    return [
        (int(r.get("start_line") or 0), int(r.get("end_line") or 0))
        for r in rows
        if str(r.get("kind") or "") in ("function", "method")
    ]


def _declaration_line_test_from_spans(
    spans: list[tuple[str, int, int]],
    fn_symbol_spans: list[tuple[int, int]] = (),  # type: ignore[assignment]
) -> Callable[[int], bool] | None:
    """`_declaration_line_test` over spans already read (a round's), plus the parser
    tier's function-symbol spans."""
    if not spans:
        return None
    fn_spans = [(s, e) for k, s, e in spans if k == "function"] + list(fn_symbol_spans)
    skel_spans = [(s, e) for k, s, e in spans if k == "class_skeleton"]
    if not skel_spans:
        return None

    def _test(line: int) -> bool:
        if any(s <= line <= e for s, e in fn_spans):
            return False
        return any(s <= line <= e for s, e in skel_spans)

    return _test


APPLY_ROUND_FILES = 100
"""Files per round of `apply_delta`: the live symbols, edges and chunk spans
of a round are read in one statement per table (the repository batches 100
paths a statement) and the round's rows land in one insert per table.
Walking files one at a time costs three reads and two inserts a file, each
insert waiting under async committed inserts (a lone writer waits the busy
timeout for company); per round the same rows take a few statements a
hundred files."""


class _RoundSink:
    """The rows a round collects for its one insert per table."""

    def __init__(self) -> None:
        self.symbols: list[dict[str, Any]] = []
        self.edges: list[dict[str, Any]] = []


def _has_round_reads(repo: Any) -> bool:
    """The repository (or a stand-in that says so) serves the round reads.
    Attribute presence is not the test: a mock answers every name."""
    return isinstance(repo, CodeRepo) or getattr(repo, "supports_round_reads", False) is True


async def apply_delta(
    repo: CodeRepo,
    org: str,
    ns: str,
    delta: _Delta,
    *,
    tier: str,
    leased: Callable[[], AbstractAsyncContextManager[Any]] = contextlib.nullcontext,
) -> ScipApplyStats:
    """Apply `delta` a round of files at a time, each round read off the event loop;
    its deleted paths go last. `tier` is the compiler tier the delta comes from: its
    skipped files are marked stale under it (`_mark_stale`). Each write phase (a round,
    the stale marks, each constructor-call record) runs in `leased()`: a caller that
    holds a job renews it there and bounds the phase's inserts by the renewed lease."""
    stats = ScipApplyStats()
    skipped_paths = set(delta.skipped_files)
    prefixes = _indexable_prefixes(org, ns)
    refused = _path_refusal(org, ns)

    def out_of_scope(path: str) -> bool:
        return bool(prefixes) and not any(path.startswith(p) for p in prefixes)

    def keep(path: str) -> bool:
        # Server-side scope enforcement: a full scip index sweeps the whole compile
        # graph (contrib/, build/, system headers). Only the repo's configured
        # prefixes belong in the index.
        if out_of_scope(path):
            stats.files_skipped_out_of_scope += 1
            return False
        # The entry's path denylist (exclude globs, the built-in rules) binds the
        # compiler tier too — a path the parser tier refuses must not enter through a
        # scip index. The content rule (generated headers) is the producer's
        # (`scip_to_delta.py --exclude-generated`): the delta carries no source.
        if refused(path):
            stats.files_skipped_excluded += 1
            return False
        # Two documents of one path, one failed: this entry lacks what the failed one
        # defined, so a key diff against it would tombstone those rows. They stay.
        return path not in skipped_paths

    cxx = tier == "clang"  # only scip-clang's converter speaks for constructor calls
    claims = cxx and FEATURE_CTOR_CALLS in delta.features
    if cxx and FEATURE_FULL in delta.features and not claims:
        # A full run that withholds the claim, for any reason, withdraws it. No source, or a
        # document the scan missed outside its files, leaves no stale mark to stand in; a
        # skipped document leaves marks, but the claim waits, as the converter's does, for a
        # full run that skips none. Before the rounds, as a claim is recorded after them: a
        # run without the claim that stops partway leaves no claim over what it wrote.
        async with leased():
            await _record_ctor_calls(repo, org, ns, delta.commit, "0")
        stats.ctor_calls_withdrawn = True
    rounds = delta.rounds(APPLY_ROUND_FILES, keep)
    reading = False
    refreshed: set[str] = set()
    marked: set[str] = set()
    try:
        # The tier's marks, read before the rounds: `_mark_stale` empties those of the files
        # this delta applied. A read that fails here aborts the apply with the rounds' file
        # released.
        marked = await repo.scip_stale_marks(org, ns, tier)
        while True:
            reading = True
            batch = await asyncio.to_thread(next, rounds, None)
            reading = False
            if batch is None:
                break
            # a skipped path keeps its rows, deleted or not (the full run's rule)
            batch = [f for f in batch if not (f.deleted and f.path in skipped_paths)]
            if not batch:
                continue
            refreshed.update(f.path for f in batch)
            async with leased():
                await _apply_files(repo, org, ns, delta.commit, batch, stats)
            del batch  # freed before the next round is read
    finally:
        # a failed apply releases the read's file now; a read cancelled while it runs in
        # its thread keeps it until that read returns and the rounds are collected
        if not reading:
            rounds.close()
    # a skipped file the entry would not keep is never marked, and a marked one it no
    # longer keeps (its paths narrowed, an exclude added) is emptied: no apply of the
    # file would come to clear it
    skipped = {p for p in delta.skipped_files if not out_of_scope(p) and not refused(p)}
    refreshed |= {p for p in marked if out_of_scope(p) or refused(p)}
    async with leased():
        await _mark_stale(repo, org, ns, tier, delta.commit, skipped, refreshed, marked)
    if claims:
        async with leased():
            await _record_ctor_calls(repo, org, ns, delta.commit, "1")
        stats.ctor_calls_recorded = True
    return stats


async def _record_ctor_calls(repo: Any, org: str, ns: str, commit: str, value: str) -> None:
    """`scip_ctor_calls` at `commit`: "1" records the claim, "0" withdraws it."""
    check_held()
    await repo.set_state(
        org,
        ns,
        STATE_SCIP_CTOR_CALLS,
        value,
        detail=json.dumps({"commit": commit, "at": int(time.time())}),
    )


async def _gone_at(org: str, ns: str, commit: str, paths: set[str]) -> set[str]:
    """The marked `paths` with no file at `commit` in the entry's mirror. Empty when the
    mirror cannot say (no entry, no mirror, a commit it lacks, a failed or short read),
    so a failed read keeps every mark. A path holding a line break, which `cat-file`
    cannot take, is asked of the tree, and the tree answers its blobs only: a path holding
    a gitlink is not a source file, and a mark kept there outlives every read that could
    answer it. The tree's names decode with `replace`, so such a path also reads as
    present while the tree holds a name that is not UTF-8 and decodes to it."""
    if not paths or not commit:
        return set()
    try:
        from server.code.app.index import gitrepo
        from server.code.domain.index.repos import repo_for_namespace

        cfg = repo_for_namespace(org, ns)
        if cfg is None or not cfg.git_dir or not await gitrepo.has_commit(cfg.git_dir, commit):
            return set()
        asked = {p for p in paths if "\n" not in p and "\r" not in p}
        gone = asked - await gitrepo.blob_paths_at(cfg.git_dir, commit, asked)
        if unasked := set(paths) - asked:
            gone |= unasked - set(await gitrepo.ls_tree(cfg.git_dir, commit))
        return gone
    except Exception:  # noqa: BLE001 — a failed read can only keep a mark
        return set()


async def _mark_stale(
    repo: Any,
    org: str,
    ns: str,
    tier: str,
    commit: str,
    skipped: set[str],
    refreshed: set[str],
    marked: set[str],
) -> None:
    """One `set_states` call over `tier`'s marks only (`SCIP_STALE_PREFIX`): each skipped
    file marked at `commit`, and the mark of each file in `refreshed` emptied (this delta
    applied or deleted it, or the entry no longer keeps it), as is the mark of a file the
    commit holds no file at (one the previous build deleted, which no apply of this build
    names again). `marked` is the tier's marks read
    once by the caller (`apply_delta`), before the rounds ran. Another tier's marks are
    never read or written, so tiers applying side by side keep both."""
    refreshed -= skipped
    prefix = f"{SCIP_STALE_PREFIX}{tier}:"
    gone = await _gone_at(org, ns, commit, marked - refreshed - skipped)
    rows = {prefix + p: commit for p in sorted(skipped)}
    rows.update({prefix + p: "" for p in sorted((marked & refreshed) | gone)})
    if rows:
        check_held()
        await repo.set_states(org, ns, rows)


async def _apply_files(
    repo: Any, org: str, ns: str, commit: str, files: list[ScipFile], stats: ScipApplyStats
) -> None:
    """One round of files: one read and insert per table where the store has the round
    reads, else file by file."""
    # A pass that lost its workers' lease writes no further round.
    pass_context.check_stop()
    await _settle_held_edges(repo, org, ns, files, stats)
    if _has_round_reads(repo):
        await _apply_round(repo, org, ns, commit, files, stats)
        return
    for f in files:
        pass_context.check_stop()
        await _apply_file(repo, org, ns, commit, f, stats)
        stats.files += 1


def _target_key(edge: ScipEdge) -> tuple[str, str]:
    return edge.to_qualified_name, symbol_id(edge.to_qualified_name, edge.to_signature)


async def _settle_held_edges(
    repo: Any, org: str, ns: str, files: list[ScipFile], stats: ScipApplyStats
) -> None:
    """The edges a round holds on their target's kind (`ScipFile.held_edges`): one read of
    the targets' stored compiler-tier kinds, then the edge joins its file's `edges` when its
    target is a function. A target the store does not hold, or holds as anything else, takes
    its edge with it, as a full pass writes no edge to it."""
    keys = sorted({_target_key(e) for f in files for e in f.held_edges})
    if not keys:
        return
    kinds = await repo.scip_kinds_for_keys(org, ns, keys)
    for f in files:
        kept = [e for e in f.held_edges if kinds.get(_target_key(e)) == "function"]
        stats.edges_dropped_unresolved += len(f.held_edges) - len(kept)
        f.edges = [*f.edges, *kept]
        f.held_edges = []


async def _publish(repo: Any, table: str, rows: list[dict[str, Any]]) -> None:
    """Insert index rows, unless the entry lease of the pass was lost."""
    check_held()
    await repo.insert_rows(table, rows)


async def _apply_round(
    repo: Any,
    org: str,
    ns: str,
    commit: str,
    files: list[ScipFile],
    stats: ScipApplyStats,
) -> None:
    """One round: the three reads once for every path, the per-file
    key-diff unchanged, the rows of the round in one insert per table."""
    paths = sorted({f.path for f in files})
    symbols = await repo.live_symbols_for_paths(org, ns, paths, "scip")
    edges = await repo.live_edges_for_paths(org, ns, paths, "scip")
    spans_by_path = await repo.chunk_spans_for_paths(org, ns, paths)
    # The parser tier's function spans, one more read a round
    fast_symbols = await repo.live_symbols_for_paths(org, ns, paths, "treesitter")
    sink = _RoundSink()
    for f in files:
        spans = [
            (str(r["kind"]), int(r["start_line"]), int(r["end_line"]))
            for r in spans_by_path.get(f.path, [])
        ]
        await _apply_file(
            repo,
            org,
            ns,
            commit,
            f,
            stats,
            existing=symbols.get(f.path, []),
            existing_edges=edges.get(f.path, []),
            spans=spans,
            fn_symbol_spans=_function_symbol_spans(fast_symbols.get(f.path, [])),
            sink=sink,
        )
        stats.files += 1
    if sink.symbols:
        await _publish(repo, "code_symbols", sink.symbols)
    if sink.edges:
        await _publish(repo, "code_edges", sink.edges)


def _symbol_metadata(symbol: ScipSymbol) -> dict[str, Any]:
    """Serving fields; the raw producer token changes only when the row is rewritten."""
    return {
        "name": symbol.name or symbol.qualified_name.split("::")[-1],
        "kind": symbol.kind,
        "signature": symbol.signature,
        "decl_paths": list(symbol.decl_paths),
        "doc_comment": symbol.doc[:2000],
    }


async def _apply_file(
    repo: CodeRepo,
    org: str,
    ns: str,
    commit: str,
    f: ScipFile,
    stats: ScipApplyStats,
    *,
    existing: list[dict[str, Any]] | None = None,
    existing_edges: list[dict[str, Any]] | None = None,
    spans: list[tuple[str, int, int]] | None = None,
    fn_symbol_spans: list[tuple[int, int]] | None = None,
    sink: _RoundSink | None = None,
) -> None:
    """One file's key-diff. Alone it reads its own live rows and inserts;
    inside a round (`_apply_round`) the live rows and chunk spans come in
    and the rows go to `sink` for the round's insert."""
    # ---- symbols ---------------------------------------------------------
    if existing is None:
        existing = await repo.live_symbols_for_path(org, ns, f.path, "scip")
    existing_keys = {(str(r["qualified_name"]), str(r["symbol_id"])): r for r in existing}
    new_keys: set[tuple[str, str]] = set()
    sym_rows = []
    if not f.deleted:
        for s in f.symbols:
            sid = symbol_id(s.qualified_name, s.signature)
            key = (s.qualified_name, sid)
            if key in new_keys:
                continue
            new_keys.add(key)
            live = existing_keys.get(key)
            metadata = _symbol_metadata(s)
            if live is not None and (
                int(live.get("start_line") or 0) == int(s.line_start)
                and int(live.get("end_line") or 0) == int(s.line_end)
                and all(live.get(field) == value for field, value in metadata.items())
            ):
                continue
            # new symbol, the same symbol at a new line (an edit above it), or the same
            # symbol under a new kind (the id is name|signature, so a converter that
            # re-reads `const` as `function` changes nothing the key sees): write the
            # fresh row; same key + higher version replaces under FINAL
            sym_rows.append(
                build_row(
                    "code_symbols",
                    org=org,
                    namespace=ns,
                    tier="scip",
                    qualified_name=s.qualified_name,
                    symbol_id=sid,
                    **metadata,
                    path=f.path,
                    start_line=s.line_start,
                    end_line=s.line_end,
                    scip_symbol=s.scip_symbol,
                    indexed_commit=commit,
                )
            )
    tombstones = [
        CodeRepo.tombstone_of("code_symbols", row)
        for key, row in existing_keys.items()
        if key not in new_keys
    ]
    stats.symbols_new += len(sym_rows)
    stats.symbols_tombstoned += len(tombstones)
    if sink is not None:
        sink.symbols.extend(sym_rows + tombstones)
    else:
        await _publish(repo, "code_symbols", sym_rows + tombstones)

    edge_rows = await _diff_edges(
        repo,
        org,
        ns,
        commit,
        f,
        stats,
        existing_edges,
        spans,
        fn_symbol_spans=fn_symbol_spans,
    )
    if sink is not None:
        sink.edges.extend(edge_rows)
    else:
        await _publish(repo, "code_edges", edge_rows)


async def _diff_edges(
    repo: Any,
    org: str,
    ns: str,
    commit: str,
    f: ScipFile,
    stats: ScipApplyStats,
    existing_edges: list[dict[str, Any]] | None,
    spans: list[tuple[str, int, int]] | None,
    fn_symbol_spans: list[tuple[int, int]] | None = None,
) -> list[dict[str, Any]]:
    """The edge rows a file writes — fresh edges, declaration lines dropped —
    plus the tombstones of live edges the delta no longer holds. Reads the
    live edges and chunk spans itself unless the round handed them in."""
    if existing_edges is None:
        existing_edges = await repo.live_edges_for_path(org, ns, f.path, "scip")
    existing_edge_keys: dict[tuple[str, str, str, str, int], dict[str, Any]] = {
        (
            str(r["edge_kind"]),
            str(r["from_symbol_id"]),
            str(r["to_symbol_id"]),
            str(r["path"]),
            int(r["line"]),
        ): r
        for r in existing_edges
    }
    new_edge_keys: set[tuple[str, str, str, str, int]] = set()
    edge_rows = []
    is_declaration_line = None
    if not f.deleted and f.edges:
        is_declaration_line = (
            _declaration_line_test_from_spans(spans, fn_symbol_spans or [])
            if spans is not None
            else await _declaration_line_test(repo, org, ns, f.path)
        )
    if not f.deleted:
        for e in f.edges:
            # Only a CALL on a declaration line is the false edge this test exists for;
            # an `inherits` edge sits on the class line and a `uses_type` from an
            # interface's field on the interface's, by definition
            if (
                e.edge_kind == "calls"
                and is_declaration_line is not None
                and is_declaration_line(e.line)
            ):
                stats.edges_dropped_declarations += 1
                continue
            fid = symbol_id(e.from_qualified_name, e.from_signature)
            tid = symbol_id(e.to_qualified_name, e.to_signature)
            ekey = (str(e.edge_kind), fid, tid, f.path, e.line)
            if ekey in new_edge_keys:
                continue
            new_edge_keys.add(ekey)
            if ekey in existing_edge_keys:
                continue
            edge_rows.append(
                build_row(
                    "code_edges",
                    org=org,
                    namespace=ns,
                    tier="scip",
                    edge_kind=e.edge_kind,
                    to_symbol_id=tid,
                    from_symbol_id=fid,
                    path=f.path,
                    line=e.line,
                    from_qualified_name=e.from_qualified_name,
                    to_qualified_name=e.to_qualified_name,
                    confidence=float(e.confidence),
                    indexed_commit=commit,
                )
            )
    edge_tombstones = [
        CodeRepo.tombstone_of("code_edges", row)
        for ekey, row in existing_edge_keys.items()
        if ekey not in new_edge_keys
    ]
    stats.edges_new += len(edge_rows)
    stats.edges_tombstoned += len(edge_tombstones)
    return edge_rows + edge_tombstones
