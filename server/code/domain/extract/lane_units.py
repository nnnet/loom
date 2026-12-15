"""What the lanes cut on their own symbol spans share.

The protobuf and Go-template lanes read their files with hand-written
scanners: `ParsedFile.tree` stays None, so `chunker.chunk_file` would fall
back to line windows and `edges_treesitter.extract_edges_and_misses` would
walk no call sites. The two helpers here give such a lane the shape the
grammar lanes get for free:

  * `span_chunks` — chunks cut on the lane's own symbol spans (one unit per
    top-level block, a file header, the leftovers as windows), in the
    chunker's `Chunk` shape and ordinal rule, so the chunk stage writes and
    key-diffs them like any other file's;
  * `bind_sites` — the reference binder: a lane lists (line, name, kind)
    sites, with the symbol each is read in when its tree knows it, names a
    rule per kind (edge kind, target symbol kinds, whether the
    repository-unique rung is allowed), and the reference ladder
    binds them — same-file unique at 1.0, repository-unique at 0.6, nothing
    when ambiguous or unknown.

Outside the extractor stamp with the lane modules: neither `chunker.py` nor
`edges_treesitter.py` changes for a new lane. That is why the Ruby, C#, Kotlin, Swift, PHP
and Scala lanes, which have a grammar, take their chunks and edges from here too.
"""

from __future__ import annotations

import functools
import heapq
import importlib
import io
from bisect import bisect_left, bisect_right
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from typing import Any

from server.code.domain.extract.chunker import (
    Chunk,
    _assign_ordinals,
    _doc_rows,
    _split_oversized,
)
from server.code.domain.extract.edges_treesitter import REPO_WIDE_CONFIDENCE, Edge
from server.code.domain.extract.lang_python import module_scope
from server.code.domain.extract.lang_sql_model import STATEMENT_KIND
from server.code.domain.extract.treesitter import FileUnit, ParsedFile, Symbol

_MIN_CHUNK_CHARS = 40  # the chunker's floor for a body / leftover chunk
_HEADER_MIN_CHARS = 10  # and its lower floor for a header

Site = tuple[int, str, str]  # (1-indexed line, bare name, site kind)
# a site and the index in `pf.symbols` of the symbol its tree reads it in, -1 for none
OwnedSite = tuple[int, str, str, int]


@dataclass(frozen=True)
class SiteRule:
    """How one kind of site binds: the edge it records, the symbol kinds it may land on,
    whether a repository-unique definition counts, whether the caller's own definition
    of the name makes a same-file one ambiguous, the kinds whose name wins on a rung
    over the members under it (a class over the constructors named after it), and, when
    set, whether it lands only on members of another definition (`<scope>::<Type>::<name>`)
    or only on definitions at their file's top (`<scope>::<name>`)."""

    edge_kind: str
    target_kinds: frozenset[str]
    allow_repo_wide: bool = True
    caller_counts: bool = False
    prefer_kinds: frozenset[str] = frozenset()
    members: bool | None = None

    def lands_on(self, kind: str, qualified_name: str) -> bool:
        """Whether a definition of `kind` named `qualified_name` is a target of the rule."""
        return kind in self.target_kinds and (
            self.members is None or (qualified_name.count("::") > 1) == self.members
        )


def dotted_scope(path: str) -> str:
    """The dotted scope a lane file's definitions are qualified by: `lib/a/b.rb` → `lib.a.b`,
    `Rakefile` → `root.Rakefile`. Always dotted, because the name gate classes a definition
    by the shape of its scope and reads one without a `.` as native."""
    scope = module_scope(path)
    return scope if "." in scope else f"root.{scope}"


def lane_file_unit(pf: ParsedFile) -> FileUnit:
    """The file as the unit of its own top-level code (C# top-level statements), whose id is
    the file pseudo symbol: `treesitter.file_unit` without its language gate."""
    return FileUnit(
        qualified_name=pf.path,
        name=pf.path.rsplit("/", 1)[-1],
        kind="file",
        signature="",
        path=pf.path,
        start_line=1,
        end_line=pf.source.count(b"\n") + 1,
    )


def _top_level(symbols: list[Symbol]) -> list[Symbol]:
    """The symbols no other of them encloses, in file order. One that starts on the last
    line of the previous block and runs past it (`end; def b`) is a block of its own."""
    ordered = sorted(symbols, key=lambda s: (s.start_line, -s.end_line))
    out: list[Symbol] = []
    end = 0
    for s in ordered:
        if s.start_line < end or s.end_line <= end:
            continue  # inside the previous top-level block
        out.append(s)
        end = s.end_line
    return out


def lane_symbols(pf: ParsedFile) -> list[Symbol]:
    """The lane's own symbols: those of the SQL a file runs follow them, statements first
    (`ingest_parse._join_island_symbols`)."""
    own = next((i for i, s in enumerate(pf.symbols) if s.kind == STATEMENT_KIND), len(pf.symbols))
    return pf.symbols[:own]


def _comment_run_above(
    src_lines: list[str],
    start: int,
    leaders: tuple[str, ...],
    blocks: tuple[tuple[str, str], ...],
    floor: int,
    first_open: dict[str, int],
) -> int:
    """First line (1-indexed) of the comment run directly above `start` —
    line comments by their leaders, block comments by their (opener,
    closer) pairs — or `start` when there is none. Lines above `floor` are not
    read: a run that reaches it starts there, as does a block comment whose
    opener is only above it (`first_open`: the first line holding each opener)."""
    i = start - 1  # 1-indexed line above
    while i >= floor:
        s = src_lines[i - 1].strip()
        if not s:
            break
        opener = next((o for o, c in blocks if s.endswith(c)), None)
        if opener is not None:
            j = i
            while j >= floor and opener not in src_lines[j - 1]:
                j -= 1
            if j < floor:
                return floor if first_open.get(opener, floor) < floor else i + 1
            i = j - 1
            continue
        if s.startswith(leaders):
            i -= 1
            continue
        break
    return max(i + 1, floor)


DEFAULT_COMMENT_LEADERS: tuple[str, ...] = ("//", "/*", "*")


def lane_leader(comment_leaders: Sequence[str]) -> str:
    """The leader a lane's continuation pieces are written with: its first comment leader."""
    return comment_leaders[0] if comment_leaders else "//"


# The lanes cut on their symbol spans and bound by their reference sites, by their module
# under `server.code.domain.extract`: those without a grammar, and the grammar lanes that
# stay out of the stamped chunker and edge walker (Ruby, C#, Kotlin, Swift, PHP, Scala)
_LANE_MODULES: dict[str, str] = {
    "csharp": "lang_csharp",
    "gotemplate": "lang_gotemplate",
    "graphql": "lang_graphql",
    "hcl": "lang_hcl",
    "jsonnet": "lang_jsonnet",
    "k8s": "lang_k8s",
    "kotlin": "lang_kotlin",
    "lua": "lang_lua",
    "php": "lang_php",
    "proto": "lang_proto",
    "ruby": "lang_ruby",
    "scala": "lang_scala",
    "swift": "lang_swift",
    "thrift": "lang_thrift",
}
LANE_UNIT_LANGS: frozenset[str] = frozenset(_LANE_MODULES)


def lane_module(lang: str) -> Any:
    """The lane module of a `LANE_UNIT_LANGS` lane: `parse_*`, `reference_sites`,
    `SITE_RULES`, `CHUNK_OPTIONS`, `TOP_LEVEL_UNIT` for a lane whose top-level code binds
    from the file, `wanted_paths` / `resolve_imports` for a lane with imports, and `facets`
    for one with facet rows. A language outside `LANE_UNIT_LANGS` raises `KeyError`; every
    caller checks `lang in LANE_UNIT_LANGS` first."""
    return importlib.import_module(f"server.code.domain.extract.{_LANE_MODULES[lang]}")


def lane_leaders() -> frozenset[str]:
    """The continuation leader of every `LANE_UNIT_LANGS` lane, from its `CHUNK_OPTIONS`."""
    return frozenset(
        lane_leader(lane_module(lang).CHUNK_OPTIONS.get("comment_leaders", DEFAULT_COMMENT_LEADERS))
        for lang in LANE_UNIT_LANGS
    )


def span_chunks(
    pf: ParsedFile,
    max_chars: int = 6000,
    *,
    comment_leaders: tuple[str, ...] = DEFAULT_COMMENT_LEADERS,
    comment_blocks: tuple[tuple[str, str], ...] = (("/*", "*/"),),
    header_prefixes: tuple[str, ...] = (),
    unit_kinds: frozenset[str] | None = None,
    leaf_kinds: frozenset[str] = frozenset(),
) -> list[Chunk]:
    """Chunks for a `LANE_UNIT_LANGS` file: one `function` chunk per top-level
    symbol block (its leading comment run attached, oversize blocks split
    on line boundaries), a `file_header` chunk for the leading run of
    header lines (`header_prefixes`, comments, blanks), and every leftover
    run of lines as an `other` chunk. Symbols that sit inside another
    symbol's span (a nested message, an rpc inside a service) ride the
    enclosing block's chunk and are listed in its `symbol_ids`, those of an
    oversize block in the first piece their first line is in. A block
    comment (`comment_blocks`: opener / closer pairs, `{{/* … */}}` for a
    template) directly above a unit rides the unit like a line comment. With
    `unit_kinds`, only symbols of those kinds with a body are units (a Ruby method, not the
    class around it, nor an interface member), and so is a symbol of `leaf_kinds` whose span
    holds none of them (an enum, a record or an interface of a C# file); every other line
    with text is in a chunk: the lines between two units are one `other` chunk however
    short, blank lines inside it included."""
    text = pf.source.decode("utf-8", "replace")
    src_lines = list(io.StringIO(text, newline="\n"))  # Parser coordinates count LF.
    covered = [False] * (len(src_lines) + 2)
    leader = lane_leader(comment_leaders)
    chunks = _unit_chunks(
        pf,
        src_lines,
        covered,
        max_chars,
        leader,
        comment_leaders,
        comment_blocks,
        _units(lane_symbols(pf), unit_kinds, leaf_kinds),
    )
    header = _header_chunk(pf, src_lines, covered, (*header_prefixes, *comment_leaders))
    if header is not None:
        chunks.append(header)
    keep_all = unit_kinds is not None
    chunks.extend(_leftover_chunks(pf, src_lines, covered, keep_all, max_chars, leader))
    chunks.sort(key=lambda c: (c.start_line, c.end_line))
    _assign_ordinals(chunks)
    return chunks


def _units(
    symbols: list[Symbol], unit_kinds: frozenset[str] | None, leaf_kinds: frozenset[str]
) -> list[Symbol]:
    """The symbol blocks `span_chunks` cuts a `function` chunk for, in file order: every
    top-level symbol without `unit_kinds`; with them, the bodied symbols of `unit_kinds` and
    each symbol of `leaf_kinds` whose span holds none, those no other of them encloses."""
    if unit_kinds is None:
        return _top_level(symbols)
    bodied = sorted(
        (s for s in symbols if s.kind in unit_kinds and s.has_body), key=lambda s: s.start_line
    )
    starts = [s.start_line for s in bodied]

    def holds_unit(s: Symbol) -> bool:
        # the first bodied unit at or after the start: one inside the span starts no later
        i = bisect_left(starts, s.start_line)
        return i < len(bodied) and bodied[i].end_line <= s.end_line

    leaves = [s for s in symbols if s.kind in leaf_kinds and not holds_unit(s)]
    return _top_level([*bodied, *leaves])


def _unit_chunks(
    pf: ParsedFile,
    src_lines: list[str],
    covered: list[bool],
    max_chars: int,
    leader: str,
    comment_leaders: tuple[str, ...],
    comment_blocks: tuple[tuple[str, str], ...],
    units: list[Symbol],
) -> list[Chunk]:
    """One `function` chunk per unit (`_units`), comment run attached."""
    n = len(src_lines)
    chunks: list[Chunk] = []
    by_start = sorted(pf.symbols, key=lambda s: s.start_line)
    starts = [s.start_line for s in by_start]
    first_open: dict[str, int] = {}
    for opener, _ in comment_blocks:
        line = next((k for k, ln in enumerate(src_lines, 1) if opener in ln), 0)
        if line:
            first_open[opener] = line
    prev_end = 0
    for top in units:
        # a unit's comment run reads no line of the unit before it, so each line is read for
        # one unit; a comment above a unit that starts on the previous one's last line is
        # that unit's
        start = min(
            _comment_run_above(
                src_lines,
                top.start_line,
                comment_leaders,
                comment_blocks,
                prev_end + 1,
                first_open,
            ),
            top.start_line,
        )
        end = min(top.end_line, n)
        prev_end = top.end_line
        if end < start:
            continue
        # units share a line at most, so each symbol is read for two units at most
        lo = bisect_left(starts, top.start_line)
        hi = bisect_right(starts, top.end_line)
        top_id = top.id
        content = "".join(src_lines[start - 1 : end])
        for i in range(start, end + 1):
            covered[i] = True
        header = src_lines[top.start_line - 1]
        pieces = (
            [(content, start, end)]
            if len(content) <= max_chars
            else _split_oversized(content, header, start, max_chars, leader=leader)
        )
        # the comment run this chunk attached above the unit is the unit's doc: the record
        # a calibration probe reads, so it never has to guess a comment from the text
        run = (start, top.start_line - 1) if top.doc_comment.strip() else (0, 0)
        for index, (piece, s_ln, e_ln) in enumerate(pieces):
            # a held symbol rides the first piece its start line is in, so the pieces of a
            # unit list each of its symbols once between them, a line cut mid-way included
            cut = bisect_right(starts, e_ln, lo, hi)
            inner = [s.id for s in by_start[lo:cut] if s is not top and s.end_line <= top.end_line]
            lo = cut
            chunks.append(
                Chunk(
                    path=pf.path,
                    scope=top.qualified_name,
                    kind="function",
                    start_line=s_ln,
                    end_line=e_ln,
                    content=piece,
                    symbol_ids=[top_id, *dict.fromkeys(inner)],
                    doc_lines=_doc_rows("", s_ln, e_ln, span=run, continuation=index > 0),
                )
            )
    return chunks


def _header_chunk(
    pf: ParsedFile,
    src_lines: list[str],
    covered: list[bool],
    prefixes: tuple[str, ...],
) -> Chunk | None:
    """The leading run of header / comment / blank lines, stopping at the
    first line a unit already covers (a unit's doc comment is the unit's)."""
    header_end = 0
    for i, ln in enumerate(src_lines):
        s = ln.strip()
        if covered[i + 1]:
            break
        if s == "" or s.startswith(prefixes):
            header_end = i + 1
            if header_end > 200:
                break
        else:
            break
    if not header_end or covered[1]:
        return None
    head = "".join(src_lines[:header_end])
    if len(head.strip()) < _HEADER_MIN_CHARS:
        return None
    for i in range(1, header_end + 1):
        covered[i] = True
    return Chunk(
        path=pf.path, scope="", kind="file_header", start_line=1, end_line=header_end, content=head
    )


def _leftover_chunks(
    pf: ParsedFile,
    src_lines: list[str],
    covered: list[bool],
    keep_all: bool,
    max_chars: int,
    leader: str,
) -> list[Chunk]:
    """Every uncovered run of non-blank lines as an `other` chunk of at least the floor;
    with `keep_all`, every uncovered run with text, blank lines inside it included."""
    n = len(src_lines)
    runs: list[tuple[int, int]] = []
    run_start: int | None = None
    for i in range(1, n + 1):
        uncovered = not covered[i] and (keep_all or src_lines[i - 1].strip() != "")
        if uncovered and run_start is None:
            run_start = i
        boundary = (not uncovered) or i == n
        if run_start is not None and boundary:
            runs.append((run_start, i if (uncovered and i == n) else i - 1))
            run_start = None
    chunks: list[Chunk] = []
    for a, b in runs:
        while a <= b and not src_lines[a - 1].strip():
            a += 1
        while b >= a and not src_lines[b - 1].strip():
            b -= 1
        content = "".join(src_lines[a - 1 : b])
        if a > b or (len(content.strip()) < _MIN_CHUNK_CHARS and not keep_all):
            continue
        pieces = (
            [(content, a, b)]
            if len(content) <= max_chars
            else _split_oversized(content, src_lines[a - 1], a, max_chars, leader=leader)
        )
        for piece, s_ln, e_ln in pieces:
            chunks.append(
                Chunk(
                    path=pf.path,
                    scope="",
                    kind="other",
                    start_line=s_ln,
                    end_line=e_ln,
                    content=piece,
                )
            )
    return chunks


def _enclosing_by_line(pf: ParsedFile, lines: set[int]) -> dict[int, Symbol]:
    """The innermost symbol around each line (the first of two alike spans), in one sweep.
    The SQL a file runs gives none: a call written in it is its method's."""
    starts = sorted((s.start_line, i) for i, s in enumerate(lane_symbols(pf)))
    open_spans: list[tuple[int, int]] = []  # (span length, index in pf.symbols)
    out: dict[int, Symbol] = {}
    k = 0
    for line in sorted(lines):
        while k < len(starts) and starts[k][0] <= line:
            s = pf.symbols[starts[k][1]]
            heapq.heappush(open_spans, (s.end_line - s.start_line, starts[k][1]))
            k += 1
        while open_spans and pf.symbols[open_spans[0][1]].end_line < line:
            heapq.heappop(open_spans)
        if open_spans:
            out[line] = pf.symbols[open_spans[0][1]]
    return out


def _under(name: str, owner: str) -> bool:
    """Whether `name` is a member under `owner`, after `::` or Java's `.`."""
    return name.startswith((f"{owner}::", f"{owner}."))


class _Rung:
    """One rung's candidates for a name and site kind, filtered once per file: `holds` and
    `pick` answer for a site with the definitions of one qualified name left out (the
    caller's own) in time that does not grow with the candidates."""

    __slots__ = ("cands", "first", "preferred", "under")

    def __init__(self, cands: list[tuple[str, str, str]], prefer: frozenset[str]) -> None:
        self.cands = cands  # (symbol_id, qualified_name, kind)
        # each qualified name → the index of its first candidate, and of its first of a
        # `prefer` kind
        self.first: dict[str, int] = {}
        self.preferred: dict[str, int] = {}
        for i, (_, qn, kind) in enumerate(cands):
            self.first.setdefault(qn, i)
            if kind in prefer:
                self.preferred.setdefault(qn, i)
        # how many other names are under each preferred one; read only when leaving one
        # name out leaves one preferred, so when two at most are
        self.under = (
            {o: sum(_under(n, o) for n in self.first if n != o) for o in self.preferred}
            if len(self.preferred) <= 2
            else {}
        )

    def holds(self, left_out: str | None) -> bool:
        """Whether a candidate is not named `left_out`."""
        return len(self.first) > (left_out in self.first)

    def pick(self, left_out: str | None) -> tuple[str, str, str] | None:
        """Of the candidates not named `left_out`: the one name they hold, or of several,
        the one name of a `prefer` kind when every other is a member under it (a class and
        the constructors named after it); None otherwise."""
        out = left_out if left_out in self.first else None
        names = len(self.first) - (out is not None)
        if names == 1:
            return next(self.cands[i] for n, i in self.first.items() if n != out)
        if names == 0 or len(self.preferred) - (out in self.preferred) != 1:
            return None
        owner = next(o for o in self.preferred if o != out)
        inside = self.under[owner] - (out is not None and _under(out, owner))
        return self.cands[self.preferred[owner]] if inside == names - 1 else None


def bind_sites(
    pf: ParsedFile,
    sites: Sequence[Site | OwnedSite],
    name_table: dict[str, list[tuple[str, str, str]]],
    rules: dict[str, SiteRule],
    top_level: Symbol | None = None,
) -> list[Edge]:
    """Edges for the sites under `rules`: from an `OwnedSite`'s owner or a `Site`'s innermost
    enclosing symbol, to the lane's same-file unique target of the rule (`SiteRule.lands_on`)
    at 1.0 (one qualified name, which a file may write twice, as Ruby reopens a class),
    else the repository-unique candidate (`name_table`: bare name →
    [(symbol_id, qualified_name, kind)], already gated to the lane's
    language class) at `REPO_WIDE_CONFIDENCE` when the rule allows it,
    else nothing. Either rung settles a name of the rule's `prefer_kinds` over the members
    under it (a class over its constructors). A site outside every definition binds from
    `top_level` when given (the file's own unit), else records nothing, as do a name that stays
    ambiguous, a self-reference and a repeat of one (edge, source, target,
    line). An object the file's SQL creates is no target."""
    own = lane_symbols(pf)
    sql_ids = {s.id for s in pf.symbols[len(own) :]}
    local: dict[str, list[Symbol]] = {}
    for s in own:
        local.setdefault(s.name, []).append(s)
    # (name, site kind) → its candidates in the file, and in the repository once a site
    # reads them
    same_rungs: dict[tuple[str, str], _Rung] = {}
    repo_rungs: dict[tuple[str, str], _Rung] = {}
    edges: list[Edge] = []
    seen: set[tuple[str, str, str, int]] = set()
    callers = _enclosing_by_line(pf, {site[0] for site in sites if len(site) == 3})
    for site in sites:
        line, name, site_kind = site[0], site[1], site[2]
        rule = rules.get(site_kind)
        if len(site) == 3:
            src = callers.get(line, top_level)
        else:
            src = pf.symbols[site[3]] if site[3] >= 0 else top_level
        if rule is None or src is None:
            continue
        rung = (name, site_kind)
        same = same_rungs.get(rung)
        if same is None:
            mine = [
                (s.id, s.qualified_name, s.kind)
                for s in local.get(name, [])
                if rule.lands_on(s.kind, s.qualified_name)
            ]
            same = same_rungs[rung] = _Rung(mine, rule.prefer_kinds)
        left_out = None if rule.caller_counts else src.qualified_name
        if same.holds(left_out):  # several same-file definitions never fall to the repository
            hit, conf = same.pick(left_out), 1.0
        elif rule.allow_repo_wide:
            repo = repo_rungs.get(rung)
            if repo is None:
                cands = [
                    c
                    for c in name_table.get(name, [])
                    if rule.lands_on(c[2], c[1]) and c[0] not in sql_ids
                ]
                repo = repo_rungs[rung] = _Rung(cands, rule.prefer_kinds)
            # nothing inherits from itself: `class Admin::User < ::User` names another User
            left_out = src.qualified_name if rule.edge_kind == "inherits" else None
            hit, conf = repo.pick(left_out), REPO_WIDE_CONFIDENCE
        else:
            continue
        if hit is None or hit[1] == src.qualified_name:
            continue
        src_id, to_id, to_qn = src.id, hit[0], hit[1]
        key = (rule.edge_kind, src_id, to_id, line)
        if key in seen:
            continue
        seen.add(key)
        edges.append(
            Edge(rule.edge_kind, src_id, to_id, src.qualified_name, to_qn, pf.path, line, conf)
        )
    return edges


def bind_lane_sites(
    pf: ParsedFile,
    lane: Any,
    sites: Sequence[Site | OwnedSite],
    name_table: dict[str, list[tuple[str, str, str]]],
    present: Collection[str] = frozenset(),
) -> list[Edge]:
    """`bind_sites` under the lane module's `SITE_RULES`, with the file's own unit for the
    sites outside every definition when the lane sets `TOP_LEVEL_UNIT`: what the ingest and
    the lanes corpus both bind, so the two never drift. A lane with `type_origins` (F1)
    keeps the repository candidates of the names its `TYPE_SITE_KINDS` sites read to the
    files those names can come from, given the live path set `present`; a type the file
    declares binds on the same-file rung before the table is read."""
    top = lane_file_unit(pf) if getattr(lane, "TOP_LEVEL_UNIT", False) else None
    typed = {s[1] for s in sites if s[2] in getattr(lane, "TYPE_SITE_KINDS", ())}
    if typed and hasattr(lane, "type_origins"):
        origins = lane.type_origins(pf, sites, name_table, present)
        name_table = {
            **name_table,
            **{n: origins.candidates(n, name_table.get(n, [])) for n in typed},
        }
    return bind_sites(pf, sites, name_table, lane.SITE_RULES, top_level=top)


# The directories a specifier is tried under, the file's own and its nearest ancestors,
# before the repository root
# not a setting: each adds a candidate per import; changing it changes the stored edges
MAX_ANCESTOR_DIRS = 32


def ancestor_candidates(from_path: str, spec: str) -> list[str]:
    """The repository paths a root-relative specifier may name when the
    lane's include root is unknown (protobuf's `-I` roots, a chart's
    template directory): the importing file's directory + spec, then each
    ancestor directory + spec, `MAX_ANCESTOR_DIRS` directories in all, then the bare
    spec — nearest first, duplicates dropped."""
    spec = spec.strip().lstrip("/")
    if not spec:
        return []
    bases = (*ancestor_dirs(from_path), "")
    return list(dict.fromkeys(f"{base}/{spec}" if base else spec for base in bases))


@functools.lru_cache(maxsize=256)
def ancestor_dirs(from_path: str) -> tuple[str, ...]:
    """The file's directory and its ancestors, nearest first, `MAX_ANCESTOR_DIRS` of them
    at most counting the file's own, the root left out; read once per file."""
    parts = from_path.split("/")[:-1]
    depths = range(len(parts), max(len(parts) - MAX_ANCESTOR_DIRS, 0), -1)
    return tuple("/".join(parts[:depth]) for depth in depths)


__all__ = [
    "MAX_ANCESTOR_DIRS",
    "OwnedSite",
    "Site",
    "SiteRule",
    "ancestor_candidates",
    "ancestor_dirs",
    "bind_lane_sites",
    "bind_sites",
    "dotted_scope",
    "lane_file_unit",
    "lane_symbols",
    "span_chunks",
]
