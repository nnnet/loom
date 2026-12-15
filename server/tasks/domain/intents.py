"""What a run is changing, and how it meets what other runs are changing: the paths an
intent never records, and the overlap classifier `run.intent` applies to the rows the
overlap read returns.

Pure: the app passes the code plane's generated and vendored predicates in, and the rows
it read. Every path and symbol is matched with its repository, `(repo_id, path)` and
`(repo_id, symbol)`: the same path in two repositories of a group is two files, and the
same name two symbols.
"""

from __future__ import annotations

import posixpath
import re
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

# Dependency lockfiles, by name: every change of dependencies rewrites one, so two runs
# that touch one share no code.
LOCKFILES = frozenset(
    {
        "package-lock.json",
        "npm-shrinkwrap.json",
        "pnpm-lock.yaml",
        "yarn.lock",
        "bun.lock",
        "bun.lockb",
        "poetry.lock",
        "uv.lock",
        "Pipfile.lock",
        "Cargo.lock",
        "go.sum",
        "Gemfile.lock",
        "composer.lock",
        "mix.lock",
        "pubspec.lock",
        "flake.lock",
    }
)

# What one call may name.
INTENT_PATHS = 200
INTENT_PATH_CHARS = 512
INTENT_SYMBOLS = 50
INTENT_SYMBOL_CHARS = 300
INTENT_DIFF_CHARS = 200_000
INTENT_SUMMARY_CHARS = 200
INTENT_SUBAGENT_CHARS = 128
# The rows one call writes, per kind: what it names is bounded above, and the code index
# can add symbols a diff touches and their callers.
PATH_ROWS = 200  # not a setting: one call's file rows, the most paths a call names
SYMBOL_ROWS = 250  # not a setting: one call's symbol rows, named and touched by its diff
RADIUS_ROWS = 500  # not a setting: one call's caller rows, the bound of its caller read
# What one answer lists.
OVERLAPS = 20
THEIR_PATHS = 5

IntentSource = Literal["edited", "declared"]
OverlapKind = Literal["same_path", "same_symbol", "radius"]
# For a radius overlap: `calls` when the caller's file calls a symbol the other run
# changes, `called_by` when the other run's file calls a symbol the caller changes.
OverlapDirection = Literal["", "calls", "called_by"]
# The rank of each kind, the most specific first.
_KIND_RANK: Mapping[str, int] = {"same_symbol": 0, "radius": 1, "same_path": 2}

_DRIVE = re.compile(r"^[A-Za-z]:")
# Any control character, tabs and line breaks included: no file or qualified name holds
# one, and the names a run reports are served to other runs.
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")


def normal_path(p: str) -> str | None:
    """`p` repo-relative: leading '/' and './' stripped, '\\' read as '/', empty and '.'
    segments folded; None for '', a path with a '..' segment, a drive-letter path and a
    path with a control character."""
    path = p.strip().replace("\\", "/")
    if _DRIVE.match(path) or _CONTROL.search(path):
        return None
    parts = [s for s in path.split("/") if s not in ("", ".")]
    if not parts or ".." in parts:
        return None
    return "/".join(parts)


def normal_symbol(s: str) -> str | None:
    """`s` stripped; None for '' and a name with a control character."""
    symbol = s.strip()
    return symbol if symbol and not _CONTROL.search(symbol) else None


def excluded(
    path: str, *, generated: Callable[[str], bool], vendored: Callable[[str], bool]
) -> bool:
    """A path an intent never records: a lockfile (by its name), a generated file or a
    vendored one."""
    return posixpath.basename(path) in LOCKFILES or generated(path) or vendored(path)


def from_code_index(kind: str, path: str) -> bool:
    """Whether only a read of the code index writes a row of `kind` at `path`: a radius
    row (a file that calls a symbol the run changes), or a symbol row at its definition
    file. A run that cannot read the code index writes neither."""
    return kind == "radius" or (kind == "symbol" and bool(path))


RepoPath = tuple[str, str]  # (repo_id, path)
RepoSymbol = tuple[str, str]  # (repo_id, qualified name)


@dataclass(frozen=True, slots=True)
class Mine:
    """What the calling run changes, in the repositories the overlap read binds."""

    # The paths the call edits or declares.
    paths: frozenset[RepoPath] = frozenset()
    # The files that define the symbols it changes (resolved in the code index).
    def_paths: frozenset[RepoPath] = frozenset()
    # The qualified names it changes in its repository: touched by its diff, plus
    # declared.
    symbols: frozenset[RepoSymbol] = frozenset()
    # Each file that calls a symbol it changes, keyed by the file's own repository, with
    # the symbols that file calls.
    caller_paths: Mapping[RepoPath, frozenset[str]] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class IntentHit:
    """One row of the overlap read: another run's merged intent key."""

    repo_id: str
    path: str
    symbol: str
    namespace: str
    run_id: str
    kind: str  # path | symbol | radius
    seen_last: datetime


@dataclass(frozen=True, slots=True)
class OverlapPair:
    other: tuple[str, str]  # (namespace, run_id)
    kind: OverlapKind
    direction: OverlapDirection
    path: str  # the caller's path, '' for called_by
    symbol: str  # the shared or radius symbol
    their_path: str  # the other run's path (never shown when hidden)
    seen: datetime  # when the other run last reported the key


def classify(mine: Mine, theirs: Iterable[IntentHit]) -> list[OverlapPair]:
    """The overlaps of the other runs' rows with the caller's intent:

    - a row of a symbol the caller changes, in the same repository, on any path:
      `same_symbol`;
    - any other path or symbol row on a file the caller changes: `same_path`, one per
      file;
    - a radius row on a file the caller changes: `radius`/`calls` (that file calls the
      other run's symbol);
    - a path or symbol row on a file that calls a symbol the caller changes:
      `radius`/`called_by`, once per such symbol.

    Each overlap comes once, at the most recently seen of the rows that make it; the rows
    of one symbol of a run are one `same_symbol`, at its file when one of them has one,
    and at the first file by name of rows that tie, so the answer does not depend on the
    order of `theirs`. A radius row against the caller's radius is never an overlap."""
    own = mine.paths | mine.def_paths
    out: list[tuple[tuple[object, ...], OverlapPair]] = []
    for hit in theirs:
        at: RepoPath = (hit.repo_id, hit.path)
        mine_here = bool(hit.path) and at in own
        if hit.kind == "radius":
            if mine_here:
                out.append(_pair(hit, "radius", "calls", hit.path, hit.symbol))
            continue
        if hit.symbol and (hit.repo_id, hit.symbol) in mine.symbols:
            out.append(_pair(hit, "same_symbol", "", hit.path, hit.symbol))
        elif mine_here:
            out.append(_pair(hit, "same_path", "", hit.path, ""))
        if hit.path:
            for symbol in sorted(mine.caller_paths.get(at, ())):
                out.append(_pair(hit, "radius", "called_by", "", symbol))
    closest: dict[tuple[object, ...], OverlapPair] = {}
    for key, pair in out:
        held = closest.get(key)
        if held is None or _closer(pair, held):
            closest[key] = pair
    return list(closest.values())


def _closer(pair: OverlapPair, held: OverlapPair) -> bool:
    """Whether `pair` is answered for its overlap rather than `held`: a row with a file
    before one with none (only a symbol's key holds both), then the most recently seen,
    then the first file by name."""
    new, old = (bool(pair.their_path), pair.seen), (bool(held.their_path), held.seen)
    return new > old or (new == old and pair.their_path < held.their_path)


def _pair(
    hit: IntentHit, kind: OverlapKind, direction: OverlapDirection, path: str, symbol: str
) -> tuple[tuple[object, ...], OverlapPair]:
    """The overlap `hit` makes, with the key that makes it one: a symbol of the other
    run's, at whatever file it was recorded, or else the file and symbol on each side."""
    other = (hit.namespace, hit.run_id)
    if kind == "same_symbol":
        key: tuple[object, ...] = (other, kind, hit.repo_id, symbol)
    else:
        key = (other, kind, direction, path, symbol, hit.path)
    return key, OverlapPair(other, kind, direction, path, symbol, hit.path, hit.seen_last)


def rank(pairs: Iterable[OverlapPair]) -> list[OverlapPair]:
    """Each run's closest overlap, then each run's next one, and so on, so a run with
    many overlaps never pushes another run out of a cut list. Within each round:
    `same_symbol` before `radius` before `same_path`, then the most recently seen, then
    by run, path and symbol, so equal pairs always come in one order."""
    ordered = sorted(pairs, key=lambda p: (p.other, p.direction, p.path, p.symbol, p.their_path))
    ordered.sort(key=lambda p: p.seen, reverse=True)
    ordered.sort(key=lambda p: _KIND_RANK[p.kind])
    # The round of each pair: how many of its run's pairs come before it.
    taken: Counter[tuple[str, str]] = Counter()
    rounds: list[int] = []
    for p in ordered:
        rounds.append(taken[p.other])
        taken[p.other] += 1
    return [p for _, p in sorted(zip(rounds, ordered, strict=True), key=lambda t: t[0])]


def their_paths(pairs: Iterable[OverlapPair]) -> dict[tuple[str, str], list[str]]:
    """Each other run's files that meet the caller's, in the order of `pairs`, at most
    `THEIR_PATHS`."""
    out: dict[tuple[str, str], list[str]] = {}
    for p in pairs:
        listed = out.setdefault(p.other, [])
        if p.their_path and p.their_path not in listed and len(listed) < THEIR_PATHS:
            listed.append(p.their_path)
    return out


def own_intent(hits: Iterable[IntentHit]) -> Mine:
    """What a run changes, read back from its own rows: the files of its path rows, the
    files and names of its symbol rows, and each file of its radius rows with the symbols
    that file calls."""
    paths: set[RepoPath] = set()
    defs: set[RepoPath] = set()
    symbols: set[RepoSymbol] = set()
    callers: dict[RepoPath, set[str]] = {}
    for h in hits:
        if h.kind == "path":
            paths.add((h.repo_id, h.path))
        elif h.kind == "symbol":
            symbols.add((h.repo_id, h.symbol))
            if h.path:
                defs.add((h.repo_id, h.path))
        elif h.kind == "radius":
            callers.setdefault((h.repo_id, h.path), set()).add(h.symbol)
    return Mine(
        paths=frozenset(paths),
        def_paths=frozenset(defs),
        symbols=frozenset(symbols),
        caller_paths={k: frozenset(v) for k, v in callers.items()},
    )


def shared_pairs(
    hits: Iterable[IntentHit], runs: Iterable[tuple[str, str]]
) -> dict[tuple[str, str], list[OverlapPair]]:
    """Each of `runs`' overlaps with the other runs, from the rows of the keys two runs
    or more hold: a file (`(repo_id, path)`, any kind of row on it) or a symbol
    (`(repo_id, symbol)` of a symbol row). Every overlap `classify` answers meets on one
    such key, so each run is classified against the other runs' rows on the keys it holds,
    its own rows on them read back as its intent (`own_intent`). A run with no overlap is
    absent."""
    by_key: dict[tuple[str, str, str], list[IntentHit]] = {}
    held: dict[tuple[str, str], set[tuple[str, str, str]]] = {}
    for h in hits:
        keys = [("path", h.repo_id, h.path)] if h.path else []
        if h.kind == "symbol" and h.symbol:
            keys.append(("symbol", h.repo_id, h.symbol))
        for key in keys:
            by_key.setdefault(key, []).append(h)
            held.setdefault((h.namespace, h.run_id), set()).add(key)
    out: dict[tuple[str, str], list[OverlapPair]] = {}
    for run in runs:
        near = {h for key in held.get(run, ()) for h in by_key[key]}
        mine = own_intent(h for h in near if (h.namespace, h.run_id) == run)
        if pairs := classify(mine, (h for h in near if (h.namespace, h.run_id) != run)):
            out[run] = pairs
    return out
