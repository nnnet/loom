"""What edge resolution reads from the namespace beyond the file: its live paths, the
mirror's text (package manifests, tsconfig, workspaces, Go modules, barrels, Python
roots), each cached and read once per path while in flight."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import posixpath
import sys
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

from server.code.app.index.ingest_headers import forget_headers, include_candidates
from server.code.app.index.ingest_parse import (
    _LANE_INCLUDE_LANGS,
    CODE_ISLAND_LANGS,
    TS_LANGS,
)
from server.code.app.index.untrusted_files import PACKAGE_JSON_MAX_BYTES
from server.code.domain.extract.lane_units import LANE_UNIT_LANGS, lane_module
from server.code.domain.extract.treesitter import ParsedFile
from server.code.store.index import CodeRepo
from server.core.single_flight import SingleFlight
from server.core.ttl_cache import TtlCache
from server.settings import settings

if TYPE_CHECKING:
    from server.code.domain.extract.lang_typescript_imports import Manifest
    from server.code.domain.extract.py_layouts import Layout

logger = logging.getLogger("loom.code_index.ingest")

_PY_LAYOUT_CACHE: TtlCache[tuple[str, ...], Layout] = TtlCache(
    lambda: settings.code_ingest_sibling_text_ttl_s, name="code.py_layout"
)
_PY_LAYOUT_READS: SingleFlight[tuple[str, ...], Layout] = SingleFlight()


def layout_manifests(paths: Iterable[str]) -> list[str]:
    """The manifests among `paths` a Python layout reads: the shallow ones first, the
    repository's own before a fixture package's, at most `MAX_MANIFESTS`. A rename plan
    reads the ones the ingest read, so its import roots are the ingest's."""
    from server.code.domain.extract import py_layouts as pl

    manifests = (p for p in paths if pl.is_manifest_path(p))
    return sorted(manifests, key=lambda p: (p.count("/"), p))[: pl.MAX_MANIFESTS]


async def _py_layout(repo: CodeRepo, org: str, ns: str, present: set[str]) -> Layout:
    """The namespace's Python layout — the roots its manifests declare (`pyproject.toml` /
    `setup.py` / `setup.cfg` / `pytest.ini` / `tox.ini`, read the way package.json is: from
    the mirror in a pass, up to `PACKAGE_JSON_MAX_BYTES`) and its entry points — from
    `present`, the namespace's live set, cached ten minutes. A manifest read before it is
    indexed (a first backfill) is not cached, unless every one is known over its cap or
    empty."""
    from server.code.domain.extract import py_layouts as pl

    key = _source_key(org, ns)
    hit = _PY_LAYOUT_CACHE.get(key)
    if hit is not None:
        return hit

    async def _read() -> Layout:
        texts = {p: await _package_json_text(repo, org, ns, p) for p in layout_manifests(present)}
        # off the event loop: the manifests are repository text, up to their cap each; the
        # live set is copied here, since `_live_paths` adds to it while the thread reads
        layout = await asyncio.to_thread(
            pl.layout_from_texts, {p: t for p, t in texts.items() if t}, frozenset(present)
        )
        if all(
            t or _is_empty_verdict(org, ns, p, PACKAGE_JSON_MAX_BYTES) for p, t in texts.items()
        ):
            _PY_LAYOUT_CACHE.put(key, layout)
        return layout

    # One read for every file that misses the cache at once, not a thread each.
    return await _PY_LAYOUT_READS.run(key, _read)


async def _py_roots_for(
    repo: CodeRepo,
    org: str,
    ns: str,
    pf: ParsedFile,
    present: set[str],
) -> tuple[str, ...]:
    """The manifest roots this importer may start an absolute specifier
    from (a vendored root only for the files under it)."""
    layout = await _py_layout(repo, org, ns, present)
    return layout.roots_for(pf.path)


_MAX_INCLUDE_PROBES = 3000  # one bloom-filtered membership read per file
# The package directories one Go file lists for imports no conventional file name satisfied
# not a setting: each is a store read, and changing it changes the stored include edges
_MAX_GO_LISTINGS = 256

# (org, ns) -> live path set. The probing form — every candidate a file's specifiers might
# name, one `IN` read of at most 500 of them — drops the imports of any file with more than
# about ten. The set is the whole oracle. A reader gets the set from `_live_paths`, never
# from here, so a set the cap or its TTL dropped is read again rather than missed.
_LIVE_PATHS_CACHE: TtlCache[tuple[str, str], set[str]] = TtlCache(
    lambda: settings.code_ingest_live_paths_ttl_s, name="code.live_paths", maxsize=256
)
_LIVE_PATHS_READS: SingleFlight[tuple[str, str], set[str]] = SingleFlight()


async def _live_paths(repo: CodeRepo, org: str, ns: str, pf: ParsedFile) -> set[str] | None:
    """The namespace's live paths, cached per process for
    `code_ingest_live_paths_ttl_s`; the file being ingested joins the set
    at once so the files after it resolve to it. None when the repository
    has no set read (a fake in tests): the caller probes instead."""
    import time

    reader = getattr(repo, "live_path_set", None)
    if reader is None:
        return None
    key = (org, ns)
    live = _LIVE_PATHS_CACHE.get(key)
    if live is None:
        # One reload for every caller that saw it expire — otherwise concurrent
        # dependents each reload it, and each reload replaces the set the others have
        # just added paths to.
        async def _reload() -> set[str]:
            started = time.monotonic()
            fresh = set(await reader(org, ns))
            _LIVE_PATHS_CACHE.put(key, fresh, started=started)
            return fresh

        live = await _LIVE_PATHS_READS.run(key, _reload)
    live.add(pf.path)
    return live


def forget_index_reads() -> None:
    """Forget what this process cached of the index for a file's edges: the header
    texts and, for import resolution, the live path sets, layouts, manifests, listings
    and barrels. A pass that must read the finished index (the edges-only second pass)
    starts here, whichever process wrote the rows."""
    forget_headers()
    _LIVE_PATHS_CACHE.clear()
    for cache in (
        _PY_LAYOUT_CACHE,
        _GO_LISTING_CACHE,
        _GO_MODULE_INDEX_CACHE,
        _PACKAGE_JSON_CACHE,
        _TSCONFIG_CACHE,
        _WORKSPACE_CACHE,
        _BARREL_CACHE,
    ):
        cache.clear()


def _probes(wanted: Callable[[str], list[str]], specs: list[str]) -> list[str]:
    """The first `_MAX_INCLUDE_PROBES` distinct candidates of the specifiers, in order, read
    one specifier at a time and no further than the cut: a file's whole list can run to
    hundreds of megabytes."""
    out: dict[str, None] = {}
    for spec in specs:
        for path in wanted(spec):
            out[path] = None
            if len(out) >= _MAX_INCLUDE_PROBES:
                return list(out)
    return list(out)


async def _probed(
    repo: CodeRepo,
    org: str,
    ns: str,
    wanted: Callable[[str], list[str]],
    specs: list[str],
) -> set[str]:
    """The probing membership read over the specifiers' candidates, built only for it."""
    probes = _probes(wanted, specs)
    if not probes:
        return set()
    return set(await repo.live_paths_present(org, ns, probes))


async def _resolve_lane_includes(repo: CodeRepo, org: str, ns: str, pf: ParsedFile) -> None:
    """A TypeScript import specifier or a Rust `use` path names a repository file only
    through a probing ladder; the namespace's live paths are the oracle, read once per
    file. A specifier nothing indexed satisfies (a package, `std`) is not an edge."""
    if (cached := _LIVE_PATHS_CACHE.get((org, ns))) is not None:
        # Every file joins a set already read, also one whose own lane reads none: a
        # Kotlin import names a Java file
        cached.add(pf.path)
    if pf.lang in CODE_ISLAND_LANGS and pf.lang not in LANE_UNIT_LANGS:
        await _resolve_code_lane_imports(repo, org, ns, pf)
        return
    if pf.lang == "config" and not pf.includes:
        from server.code.domain.extract.lang_gotemplate import (
            chart_dependency_candidates,
            is_chart_manifest,
        )

        if is_chart_manifest(pf.path):
            # A chart's dependencies are include edges to the dependency charts the
            # repository holds
            wanted = chart_dependency_candidates(pf.path, pf.source.decode("utf-8", "replace"))
            present = await repo.live_paths_present(org, ns, wanted) if wanted else set()
            pf.includes = [c for c in wanted if c in present]
        return
    live = None
    if pf.lang in TS_LANGS or pf.lang in ("rust", "python") or pf.lang in LANE_UNIT_LANGS:
        live = await _live_paths(repo, org, ns, pf)  # This file joins the set now
    if not pf.includes:
        return
    if pf.lang == "python":
        await _resolve_py_includes(repo, org, ns, pf, live)
        return
    if pf.lang in LANE_UNIT_LANGS:
        # A proto import's root is protoc's `-I`, unknown here — the file's directory and
        # its nearest ancestors (`MAX_ANCESTOR_DIRS` in all), then the root, + the specifier
        unit_lane = lane_module(pf.lang)
        specs = list(pf.includes)
        present = (
            live
            if live is not None
            else await _probed(repo, org, ns, lambda s: unit_lane.wanted_paths(pf.path, [s]), specs)
        )
        pf.includes = unit_lane.resolve_imports(pf.path, specs, present)
        return
    if pf.lang == "shell":
        # A `?cwd:` alternate (root-relative reading of a relative `source`) is an edge
        # only when the namespace holds it
        from server.code.domain.extract.lang_shell_islands import CWD_MARK, settle_cwd_includes

        marked = [i[len(CWD_MARK) :] for i in pf.includes if i.startswith(CWD_MARK)]
        present = await repo.live_paths_present(org, ns, marked) if marked else set()
        pf.includes = settle_cwd_includes(pf.includes, set(present))
        return
    if pf.lang in _LANE_INCLUDE_LANGS:
        await _resolve_simple_lane_includes(repo, org, ns, pf)
        return
    if pf.lang in TS_LANGS:
        from server.code.domain.extract import lang_typescript_imports as lane
    elif pf.lang == "rust":
        from server.code.domain.extract import lang_rust as lane  # type: ignore[no-redef]
    else:
        return
    present = (
        live
        if live is not None
        else await _probed(repo, org, ns, lambda s: lane.wanted_paths(pf.path, [s]), pf.includes)
    )
    if pf.lang in TS_LANGS:
        # The governing tsconfig's paths / baseUrl, exact, first; A workspace member's
        # real directory before the guesses
        extra = await _tsconfig_candidates(repo, org, ns, pf, live)
        for spec, cands in (await _workspace_candidates(repo, org, ns, pf, live)).items():
            extra[spec] = [*extra.get(spec, []), *cands]
        resolved = lane.resolve_imports(pf.path, pf.includes, present, extra)
    else:
        resolved = lane.resolve_uses(pf.path, pf.includes, present)  # type: ignore[attr-defined]
    if pf.lang in TS_LANGS:
        # A workspace package's subpath export resolves only through its package.json
        # `exports` table
        exports = await _resolve_package_exports(repo, org, ns, pf.path, pf.includes, present, live)
        resolved = list(dict.fromkeys([*resolved, *exports]))
    pf.includes = resolved


async def _resolve_py_includes(
    repo: CodeRepo, org: str, ns: str, pf: ParsedFile, live: set[str] | None
) -> None:
    """An import names a repository module through the interpreter's own ladder (`a.b` → `a/b.py`,
    `a/b/__init__.py` under the importer's ancestors, the root and their `src/`; a relative
    specifier under its package), plus the roots the checkout's manifests declare. A specifier
    nothing indexed satisfies (the standard library, a dependency) is not an edge. `live` is
    the namespace's live path set; without one, the specifiers' candidates are probed."""
    from server.code.domain.extract import lang_python as py_lane

    specs = list(pf.includes)
    roots: tuple[str, ...] = ()
    if live is not None:
        roots = await _py_roots_for(repo, org, ns, pf, live)
        present = live
    else:
        present = await _probed(repo, org, ns, lambda s: py_lane.wanted_paths(pf.path, [s]), specs)
    pf.includes = [
        p for p in py_lane.resolve_imports(pf.path, specs, present, roots) if p != pf.path
    ]


async def _resolve_code_lane_imports(repo: CodeRepo, org: str, ns: str, pf: ParsedFile) -> None:
    """Go import paths inside the repository's modules and Java imports under the file's own source
    root resolve to indexed files through one membership read; everything else names no edge. The Go
    side reads the namespace's shallowest `GO_MODS_MAX` `go.mod` files once (the module index) so
    a multi-module repository's cross-module imports resolve like `go build` resolves them."""
    if pf.lang == "go":
        await _resolve_go_imports(repo, org, ns, pf)
        return
    from server.code.domain.extract.lang_java import (
        java_import_candidates,
        java_imports,
        java_package,
        java_resolve_imports,
        java_source_root,
    )

    specs = java_imports(pf)
    root = java_source_root(pf.path, java_package(pf))
    if not specs or root is None:
        return
    roots = [root]
    wanted = [c for s in specs for c in java_import_candidates(s, roots)][:_MAX_INCLUDE_PROBES]
    present = await repo.live_paths_present(org, ns, wanted) if wanted else set()
    pf.includes = [p for p in java_resolve_imports(specs, roots, set(present)) if p != pf.path]


async def _resolve_go_imports(repo: CodeRepo, org: str, ns: str, pf: ParsedFile) -> None:
    """Go import resolution for one file: the conventional file names of each in-module
    import probed in one membership read, then one directory listing per package the
    names missed, up to `_MAX_GO_LISTINGS` of them."""
    from server.code.domain.extract.lang_go import (
        go_imports,
        go_package_file,
        go_resolve_imports_indexed,
        go_wanted_paths,
    )

    specs = go_imports(pf)
    if not specs:
        return
    index = await _go_module_index(repo, org, ns)
    if not index:
        pf.includes = []
        return
    wanted = go_wanted_paths(specs, index)[:_MAX_INCLUDE_PROBES]
    present = await repo.live_paths_present(org, ns, wanted) if wanted else set()
    resolved, unresolved = go_resolve_imports_indexed(specs, index, set(present))
    found = dict.fromkeys(resolved)
    hit_dirs = {p.rsplit("/", 1)[0] for p in resolved}
    listed: set[str] = set()
    for _spec, pkg_dir in unresolved:
        if pkg_dir in hit_dirs or pkg_dir in listed:
            continue
        if len(listed) >= _MAX_GO_LISTINGS:
            break
        listed.add(pkg_dir)
        file = go_package_file(await _go_package_listing(repo, org, ns, pkg_dir), pkg_dir)
        if file:
            found[file] = None
            hit_dirs.add(pkg_dir)
    pf.includes = [p for p in found if p != pf.path]


_GO_LISTING_CACHE: TtlCache[tuple[str, str, str], list[str]] = TtlCache(
    lambda: settings.code_ingest_sibling_text_ttl_s, name="code.go_listing", maxsize=50_000
)


async def _go_package_listing(repo: CodeRepo, org: str, ns: str, pkg_dir: str) -> list[str]:
    """The listing rung's directory read, cached like the module index — a package is
    imported by many files of one backfill, and the listing rung can fire thousands of
    times on a large monorepo (one read each, the backfill's critical path). A listing taken
    before the package was indexed is empty for the cache's lifetime; the edges-only
    second pass re-derives what the first pass missed."""
    key = (org, ns, pkg_dir)
    hit = _GO_LISTING_CACHE.get(key)
    if hit is not None:
        return hit
    listing = await repo.live_paths_under(org, ns, pkg_dir + "/")
    _GO_LISTING_CACHE.put(key, listing)
    return listing


# A go.mod names a module, its Go version and its requirements: a few KiB.
# not a setting: what the resolver reads of a go.mod, parsed per namespace
GO_MOD_MAX_BYTES = 64 * 1024
# not a setting: like the 200 TypeScript workspace members, the go.mod files read
GO_MODS_MAX = 200
_GO_MODULE_INDEX_CACHE: TtlCache[tuple[str, ...], list[tuple[str, str]]] = TtlCache(
    lambda: settings.code_ingest_sibling_text_ttl_s, name="code.go_module_index"
)


async def _go_module_index(repo: CodeRepo, org: str, ns: str) -> list[tuple[str, str]]:
    """The namespace's Go module index — its shallowest `GO_MODS_MAX` live `go.mod` files, each
    read once up to `GO_MOD_MAX_BYTES` (the same cached live-text read used for package.json),
    cached ten minutes like it. A repository with one `go.mod` at the root is the index's
    one-entry case."""
    from server.code.domain.extract.lang_go import go_module_index

    key = _source_key(org, ns)
    hit = _GO_MODULE_INDEX_CACHE.get(key)
    if hit is not None:
        return hit
    paths = sorted(await repo.live_paths_named(org, ns, "go.mod"), key=lambda p: (p.count("/"), p))[
        :GO_MODS_MAX
    ]
    texts = {p: await _package_json_text(repo, org, ns, p, GO_MOD_MAX_BYTES) for p in paths}
    index = go_module_index(texts)
    if index or _read_or_empty_verdict(org, ns, texts, GO_MOD_MAX_BYTES):
        # An EMPTY index is not cached — a first backfill reaching .go files before any
        # go.mod is indexed would otherwise treat every cross-package import as a
        # library for ten minutes — unless every go.mod was read or is known over its
        # cap or empty, which the next file would find again
        _GO_MODULE_INDEX_CACHE.put(key, index)
    return index


# The manifest texts a pass reads, by path; a repository chooses their sizes, so the
# cache is bounded by the bytes each str holds (its widest character sets every one's
# width) and by count.
# not a setting: a memory bound on texts the TTL keeps; a miss only re-reads the mirror
PACKAGE_JSON_CACHE_BYTES = 64 * 1024 * 1024
_PACKAGE_JSON_CACHE: TtlCache[tuple[tuple[str, ...], str, int], str] = TtlCache(
    lambda: settings.code_ingest_sibling_text_ttl_s,
    name="code.package_json",
    maxsize=50_000,
    weigh=sys.getsizeof,
    maxweight=PACKAGE_JSON_CACHE_BYTES,
)
_PACKAGE_JSON_READS: SingleFlight[tuple[tuple[str, ...], str, int], str] = SingleFlight()

# Parsed package.json views, by text: every importer of a package asks again. A view
# holds up to about 7 times its text's size, so the cache is bounded by the bytes its
# texts held as well as by count.
# not a setting: a memory bound on a parse cache; a miss only parses again
MANIFEST_VIEWS_BYTES = 4 * 1024 * 1024
_MANIFEST_VIEWS: TtlCache[bytes, tuple[Manifest | None, int]] = TtlCache(
    lambda: settings.code_ingest_sibling_text_ttl_s,
    name="code.manifest_views",
    maxsize=256,
    weigh=lambda hit: hit[1],
    maxweight=MANIFEST_VIEWS_BYTES,
)


def _manifest_view(text: str) -> Manifest | None:
    """`manifest_view(text)`, parsed once per text."""
    from server.code.domain.extract.lang_typescript_imports import manifest_view

    key = hashlib.blake2b(text.encode(), digest_size=16).digest()
    hit = _MANIFEST_VIEWS.get(key)
    if hit is None:
        hit = (manifest_view(text), sys.getsizeof(text))
        _MANIFEST_VIEWS.put(key, hit)
    return hit[0]


# The (git_dir, sha) a worker pass is ingesting at. Set, a sibling file's text (a
# package.json, a barrel's re-exports) comes from the mirror at that commit, a few
# milliseconds each, instead of reassembling the file from code_chunks FINAL (~0.33 s
# and ~6 MiB a read, enough to starve the fast tier of the other repositories).
_GIT_TEXT_SOURCE: ContextVar[tuple[str, str] | None] = ContextVar("git_text_source", default=None)


def _source_key(org: str, ns: str) -> tuple[str, ...]:
    """Keep indexed text and each pinned Git revision in separate cache entries."""
    return (org, ns, *(_GIT_TEXT_SOURCE.get() or ()))


async def _git_blob_paths(paths: set[str]) -> set[str]:
    source = _GIT_TEXT_SOURCE.get()
    if source is None or not paths:
        return set()
    from server.code.app.index import gitrepo

    try:
        return await gitrepo.blob_paths_at(*source, paths)
    except gitrepo.GitError:
        return set()


@contextmanager
def git_text_source(git_dir: str, sha: str) -> Iterator[None]:
    """Read sibling texts from `git_dir` at `sha` inside the block; tasks
    started inside inherit it."""
    token = _GIT_TEXT_SOURCE.set((git_dir, sha) if git_dir and sha else None)
    try:
        yield
    finally:
        _GIT_TEXT_SOURCE.reset(token)


# The sibling files whose "" is a verdict, by path and cap and by where it came from:
# (git_dir, sha) for the mirror's at a pass's commit (a file over the cap, or empty there),
# (org, namespace) for the indexed chunks' (over the cap), which a pass also reaches when
# the mirror fails. The text cache keeps no empty read, so without this every import that
# needs the file would read it again; a file over one cap may be within a larger one.
_EMPTY_VERDICTS: TtlCache[tuple[str, str, str, int], bool] = TtlCache(
    lambda: settings.code_ingest_sibling_text_ttl_s,
    name="code.empty_verdicts",
    maxsize=65_536,  # a verdict is a few bytes; the barrels of one pass do not evict a manifest's
)


def _is_empty_verdict(org: str, ns: str, path: str, max_bytes: int) -> bool:
    """Whether `path` is known over `max_bytes` or empty, at the pass's commit or in the
    indexed chunks: its "" is a verdict."""
    src = _GIT_TEXT_SOURCE.get()
    keys = [(*src, path, max_bytes)] if src else []
    keys.append((org, ns, path, max_bytes))
    return any(_EMPTY_VERDICTS.get(k) is not None for k in keys)


def _over_cap(key: tuple[str, str, str, int], org: str, ns: str, why: object) -> str:
    """ "" for a file over its cap, recorded under `key` and logged once."""
    _EMPTY_VERDICTS.put(key, True)
    logger.warning("code ingest: %s/%s: sibling file skipped: %s", org, ns, why)
    return ""


async def _git_text(org: str, ns: str, path: str, max_bytes: int) -> str | None:
    """The exact sibling source at the indexing pass's commit, when available."""
    src = _GIT_TEXT_SOURCE.get()
    if src is None:
        return None
    from server.code.app.index import gitrepo

    at_commit = (*src, path, max_bytes)
    if _EMPTY_VERDICTS.get(at_commit) is not None:
        return ""
    try:
        blob = await gitrepo.show_file(src[0], src[1], path, max_bytes=max_bytes)
    except gitrepo.BlobTooLarge as e:
        return _over_cap(at_commit, org, ns, e)
    except Exception:  # noqa: BLE001 — some sibling readers can use indexed chunks
        return None
    if not blob and blob is not None:
        _EMPTY_VERDICTS.put(at_commit, True)
    return blob.decode("utf-8", "replace") if blob is not None else None


async def _live_text(repo: CodeRepo, org: str, ns: str, path: str, max_bytes: int) -> str:
    """One file's text from the pinned mirror or its indexed chunks.

    A file over `max_bytes` reads as empty. The mirror's verdict is kept for its
    commit and the chunks', which may hold an older version, for the namespace.
    """
    git_text = await _git_text(org, ns, path, max_bytes)
    if git_text is not None:
        return git_text
    in_chunks = (org, ns, path, max_bytes)
    if _EMPTY_VERDICTS.get(in_chunks) is not None:
        return ""
    text = await repo.live_text_for_path(org, ns, path)
    # the chunks hold files up to the ingest cap: the caller's cap holds on this path too
    if max_bytes and (size := len(text.encode())) > max_bytes:
        return _over_cap(in_chunks, org, ns, f"{path} is {size} bytes; max {max_bytes}")
    return text


_TSCONFIG_CACHE: TtlCache[tuple[str, ...], Any] = TtlCache(
    lambda: settings.code_ingest_sibling_text_ttl_s, name="code.tsconfig", maxsize=50_000
)
_WORKSPACE_CACHE: TtlCache[tuple[str, ...], dict[str, str]] = TtlCache(
    lambda: settings.code_ingest_sibling_text_ttl_s, name="code.workspace"
)


async def _workspace_registry(
    repo: CodeRepo,
    org: str,
    ns: str,
    live: set[str] | None,
) -> dict[str, str]:
    """{package name: directory} for the namespace's workspace members, from
    `pnpm-workspace.yaml` / the root `package.json` `workspaces` expanded against the live
    set; cached ten minutes; {} when the repository declares no workspace or there is no
    live set (None)."""
    from server.code.domain.extract import ts_workspace as tw

    if live is None:
        return {}
    key = _source_key(org, ns)
    hit = _WORKSPACE_CACHE.get(key)
    if hit is not None:
        return hit
    read: dict[str, str] = {}

    async def _opt(path: str) -> str:
        if path in live:
            read[path] = await _package_json_text(repo, org, ns, path)
        return read.get(path, "")

    globs = tw.workspace_globs(
        await _opt("pnpm-workspace.yaml"), await _opt("package.json")
    ) + tw.extra_manifest_globs(
        await _opt("lerna.json"),
        await _opt("rush.json"),
        await _opt("nx.json"),
    )
    dirs = tw.member_dirs(globs, live)
    texts = {d: await _package_json_text(repo, org, ns, f"{d}/package.json") for d in dirs[:200]}
    read.update((f"{d}/package.json", t) for d, t in texts.items())
    reg = tw.registry(texts)
    # An empty registry in a first backfill is the manifests not yet indexed, not a fact;
    # one empty because a manifest is over its cap or empty is.
    if reg or (
        any(_is_empty_verdict(org, ns, p, PACKAGE_JSON_MAX_BYTES) for p in read)
        and _read_or_empty_verdict(org, ns, read, PACKAGE_JSON_MAX_BYTES)
    ):
        _WORKSPACE_CACHE.put(key, reg)
    return reg


def _read_or_empty_verdict(org: str, ns: str, texts: dict[str, str], max_bytes: int) -> bool:
    """Every manifest read gave its text or is known over `max_bytes` or empty, and one was
    read."""
    return bool(texts) and all(
        t or _is_empty_verdict(org, ns, p, max_bytes) for p, t in texts.items()
    )


def _registry_dirs(registry: dict[str, str], spec: str) -> list[str]:
    """The registry's directory for a specifier's package, first, then the
    conventional guesses."""
    from server.code.domain.extract.lang_typescript_imports import package_dirs_for
    from server.code.domain.extract.ts_workspace import package_name_of

    exact = registry.get(package_name_of(spec))
    if not exact:
        return package_dirs_for(spec)
    return [exact, *[d for d in package_dirs_for(spec) if d != exact]]


async def _tsconfig_candidates(
    repo: CodeRepo,
    org: str,
    ns: str,
    pf: ParsedFile,
    live: set[str] | None,
) -> dict[str, list[str]]:
    """Per import specifier, the repository files the governing tsconfig / jsconfig maps
    it to — `paths` (longest prefix, `*` substituted, fallbacks in order, relative to
    `baseUrl` or the config that wrote the pattern) then `baseUrl` for a bare specifier
    — through the `extends` chain (relative, or a workspace config package). Only under
    the live set (the probing fallback has no config list); {} when no config governs
    the file."""
    from server.code.domain.extract import ts_config as tc
    from server.code.domain.extract.lang_typescript_imports import stem_forms

    if live is None:
        return {}
    configs = {p for p in live if p.endswith(tc.CONFIG_NAMES)}
    d = tc.config_dir_for(pf.path, configs)
    cp = tc.config_path_in(d, configs) if d is not None else None
    if cp is None:
        return {}
    key = (*_source_key(org, ns), cp)
    cfg = _TSCONFIG_CACHE.get(key)
    if cfg is None:
        texts: dict[str, str] = {}
        cur: str | None = cp
        reg = await _workspace_registry(repo, org, ns, live)

        def dirs_for(spec: str) -> list[str]:
            return _registry_dirs(reg, spec)

        while cur is not None and cur not in texts and len(texts) < 8:
            texts[cur] = await _package_json_text(repo, org, ns, cur)
            cur = tc.next_extends(cur, texts[cur], dirs_for, live)
        cfg = tc.resolve_config(cp, texts, dirs_for, live)
        # one read before it is indexed is not cached
        if texts.get(cp) or _is_empty_verdict(org, ns, cp, PACKAGE_JSON_MAX_BYTES):
            _TSCONFIG_CACHE.put(key, cfg)
    out: dict[str, list[str]] = {}
    for spec in pf.includes:
        stems = tc.paths_candidates(spec, cfg)
        if stems:
            out[spec] = [f for stem in stems for f in stem_forms(stem)]
    return out


async def _workspace_candidates(
    repo: CodeRepo,
    org: str,
    ns: str,
    pf: ParsedFile,
    live: set[str] | None,
) -> dict[str, list[str]]:
    """Per specifier naming a workspace member, the files it may mean under the member's
    REAL directory — the subpath as written and under `src/`, the entry (`src/index`,
    `index`), and what the member's `exports` table maps it to — tried before the
    guesses."""
    from server.code.domain.extract.lang_typescript_imports import exports_candidates, stem_forms
    from server.code.domain.extract.ts_workspace import package_name_of

    reg = await _workspace_registry(repo, org, ns, live)
    if not reg:
        return {}
    out: dict[str, list[str]] = {}
    for spec in pf.includes:
        name = package_name_of(spec)
        d = reg.get(name)
        if d is None:
            continue
        sub = spec[len(name) :].lstrip("/")
        stems = (
            [posixpath.join(d, sub), posixpath.join(d, "src", sub)]
            if sub
            else [
                posixpath.join(d, "src/index"),
                posixpath.join(d, "index"),
            ]
        )
        cands = [f for stem in stems for f in stem_forms(stem)]
        text = await _package_json_text(repo, org, ns, f"{d}/package.json")
        view = _manifest_view(text)
        cands.extend(c for c in exports_candidates(spec, d, view) if c not in cands)
        out[spec] = cands
    return out


async def _package_json_text(
    repo: CodeRepo, org: str, ns: str, path: str, max_bytes: int = PACKAGE_JSON_MAX_BYTES
) -> str:
    """The live text of one manifest (a package.json, a go.mod), at most `max_bytes`
    from the mirror, cached ten minutes per namespace: a backfill reads it once per
    package, a worker pass a few times."""
    source = _source_key(org, ns)
    key = (source, path, max_bytes)
    hit = _PACKAGE_JSON_CACHE.get(key)
    if hit is not None:
        return hit
    # The dependents of one commit miss the cache at once: one read serves them all.
    text = await _PACKAGE_JSON_READS.run(key, lambda: _live_text(repo, org, ns, path, max_bytes))
    if text:
        # An empty read (the file not yet indexed in a first backfill) is not a fact to
        # keep — it would poison every dependent of a manifest or component file for
        # ten minutes, the second pass included
        _PACKAGE_JSON_CACHE.put(key, text)
    return text


async def _resolve_package_exports(
    repo: CodeRepo,
    org: str,
    ns: str,
    from_path: str,
    specs: list[str],
    present: set[str],
    live: set[str] | None,
) -> list[str]:
    """For every package-shaped specifier the ladder left unresolved, find the workspace
    package's package.json among the live paths, read its `exports` table and probe the
    mapped target. `present` is `live`, or the probing read's answer without a live set."""
    from server.code.domain.extract.lang_typescript_imports import (
        exports_candidates,
        unresolved_package_specs,
    )

    pending = unresolved_package_specs(from_path, specs, present)
    if not pending:
        return []
    reg = await _workspace_registry(repo, org, ns, live)
    manifests = [f"{d}/package.json" for spec in pending for d in _registry_dirs(reg, spec)]
    # The live set answers membership itself
    live_manifests = (
        {m for m in manifests if m in live}
        if live is not None
        else await repo.live_paths_present(org, ns, list(dict.fromkeys(manifests)))
    )
    out: dict[str, None] = {}
    for spec in pending:
        pkg_dir = next(
            (d for d in _registry_dirs(reg, spec) if f"{d}/package.json" in live_manifests),
            None,
        )
        if pkg_dir is None:
            continue
        text = await _package_json_text(repo, org, ns, f"{pkg_dir}/package.json")
        cands = exports_candidates(spec, pkg_dir, _manifest_view(text))
        if not cands:
            continue
        found = (
            {c for c in cands if c in live}
            if live is not None
            else set(await repo.live_paths_present(org, ns, cands[:64]))
        )
        hit = next((c for c in cands if c in found), None)
        if hit:
            out[hit] = None
    return list(out)


_BARREL_CACHE: TtlCache[tuple[str, ...], tuple[str, ...]] = TtlCache(
    lambda: settings.code_ingest_sibling_text_ttl_s, name="code.barrels", maxsize=50_000
)
_BARREL_READS: SingleFlight[tuple[str, ...], str] = SingleFlight()


async def _barrel_targets_of(repo: CodeRepo, org: str, ns: str, path: str) -> tuple[str, ...]:
    """The files one indexed TypeScript module re-exports from, one level,
    cached ten minutes per path (a barrel is read once per backfill)."""
    from server.code.domain.extract.lang_typescript_imports import (
        barrel_targets,
        import_candidates,
        reexport_specs,
    )

    key = (*_source_key(org, ns), path)
    hit = _BARREL_CACHE.get(key)
    if hit is not None:
        return hit
    text = await _BARREL_READS.run(
        key, lambda: _live_text(repo, org, ns, path, settings.code_ingest_max_file_bytes)
    )
    specs = [s for s in reexport_specs(text) if s.startswith(".")]
    targets: tuple[str, ...] = ()
    if specs:
        wanted = [c for s in specs for c in import_candidates(path, s)][:_MAX_INCLUDE_PROBES]
        present = await repo.live_paths_present(org, ns, wanted) if wanted else set()
        targets = tuple(barrel_targets(path, text, set(present)))
    _BARREL_CACHE.put(key, targets)
    return targets


async def _resolve_simple_lane_includes(repo: CodeRepo, org: str, ns: str, pf: ParsedFile) -> None:
    """An EXTENDS'd module, an included schema, an add_subdirectory, a doc's relative
    link — the includer's directory first, then its nearest ancestors (the C++ ladder,
    `MAX_ANCESTOR_DIRS` directories in all), then the root, kept when the namespace holds
    the file."""
    wanted = _probes(lambda s: include_candidates(pf.path, s), pf.includes)
    present: set[str] = set()
    if wanted:
        present = await repo.live_paths_present(org, ns, wanted)
    resolved: dict[str, None] = {}
    for inc in pf.includes:
        hit = next((c for c in include_candidates(pf.path, inc) if c in present), None)
        if hit and hit != pf.path:
            resolved[hit] = None
    pf.includes = list(resolved)
