"""What the grammar lanes outside the stamp share: one iterative, source-order walk over a
tree-sitter tree that declares symbols and records reference sites against them.

A lane subclasses `LaneWalk` with its own `visit`. `parse_<lang>` runs the walk for the
symbols, and `reference_sites` runs the same walk again over the same tree for the sites:
the walk is deterministic, so each site's owner index lines up with `pf.symbols`.

Qualified names are file-scoped, `<dotted file scope>::<Type>[::<Nested>]::<member>`, with
`::` as the only separator: the shape `members_of` and the dispatch hierarchy walk read, and
two files that declare one namespace and class keep apart in `code_symbols`, whose sort key
holds no path. A lane whose language spells members after a `.` (Scala, as Java and the JVM
compiler tier do) sets `MEMBER_SEPARATOR`: `<dotted file scope>::<Type>.<Nested>.<member>`.

The route modules of these lanes (`cs_routes`, `php_routes`) collect a file's `http_route`
facets in a `RouteFacets` and read call and attribute arguments with `arguments`.
"""

from __future__ import annotations

import codecs
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from typing import Any

from server.code.domain.extract.lane_units import OwnedSite, dotted_scope
from server.code.domain.extract.lang_sql_model import Facet
from server.code.domain.extract.treesitter import ParsedFile, Symbol, node_text

MAX_DOC = 2000  # not a setting: the cut every doc_comment of these lanes takes
MAX_SIGNATURE = 300  # not a setting: a longer parameter list is cut, ids stay stable

SITE_CALL, SITE_BARE, SITE_NEW, SITE_HERITAGE = "call", "bare", "new", "heritage"
KIND_FUNCTION = "function"

FACET_ROUTE = "http_route"
# not a setting: changing it renames the stored route facets it cuts (as ts_routes)
MAX_ROUTE_NAME = 200
# not a setting: a path is cut to this before it is read, so a prefix that every route of a
# class or group joins costs each route a constant
MAX_ROUTE_PATH = 2 * MAX_ROUTE_NAME
MAX_ROUTE_FACETS = 400  # not a setting: a file's route facets are cut here, as py_routes'
MAX_ROUTE_STEPS = 16 * MAX_ROUTE_FACETS  # not a setting: loops that add no route stop here too


class Skip:
    """The type of `SKIP`."""


SKIP = Skip()  # a `visit` result: do not descend into the node


@dataclass(slots=True)
class Frame:
    """Where a node reads: the enclosing definitions' names, outermost first; the index in
    `LaneWalk.symbols` of the innermost one, -1 at the top level; and the parameter and
    local names of the innermost function, one set shared by the frames inside its body."""

    names: tuple[str, ...]
    owner: int
    locals: set[str]


class LaneWalk:
    """One file's symbols and reference sites, read from its tree in source order without
    recursion. A lane subclasses it with `visit(node, frame)`, which returns the frame the
    node's children read in, None to read them in `frame`, or `SKIP`. ERROR nodes are
    named, so a lane that does not know them descends into them like any other node."""

    COMMENT_TYPES: frozenset[str] = frozenset({"comment"})
    # what joins the enclosing definitions' names and the name after the file scope's `::`
    MEMBER_SEPARATOR = "::"

    def __init__(self, pf: ParsedFile) -> None:
        self.pf, self.source = pf, pf.source
        self.scope = dotted_scope(pf.path)
        self.symbols: list[Symbol] = []
        self.sites: list[OwnedSite] = []
        # the include specifiers of a lane whose imports name files (`resolve_imports`)
        self.includes: list[str] = []
        # the node `visit` reads, the named siblings of it or of the wrapper it starts, and
        # its index among them: where `doc_above` reads
        self._node: Any = None
        self._siblings: Sequence[Any] = ()
        self._index = 0

    def run(self) -> LaneWalk:
        root = self.pf.tree.root_node
        stack: list[tuple[Any, Frame, Sequence[Any], int]] = [
            (root, Frame((), -1, set()), (root,), 0)
        ]
        while stack:
            self._node, frame, self._siblings, self._index = stack.pop()
            node = self._node
            got = self.visit(node, frame)
            if got is SKIP:
                continue
            inner = got if isinstance(got, Frame) else frame
            kids = node.named_children
            if len(kids) == 1 and kids[0].start_byte == node.start_byte:
                # a wrapper that starts with its only child (C#'s `global_statement`) leaves
                # the child in its place, beside the comment run above both
                stack.append((kids[0], inner, self._siblings, self._index))
            else:
                stack.extend((kids[i], inner, kids, i) for i in range(len(kids) - 1, -1, -1))
        return self

    def visit(self, node: Any, frame: Frame) -> Frame | Skip | None:
        raise NotImplementedError

    def text(self, node: Any) -> str:
        return node_text(node, self.source)

    def declare(
        self,
        node: Any,
        name: str,
        kind: str,
        frame: Frame,
        *,
        signature: str,
        has_body: bool = True,
        return_type: str = "",
        doc: str = "",
    ) -> Frame:
        """Append the symbol `node` defines, spanning the node's lines, and return the frame
        its body reads in: a function's with a set of locals of its own, which starts as a
        copy of the enclosing body's when the function is local to one and so captures them;
        any other's with the locals around it."""
        names = (*frame.names, name)
        self.symbols.append(
            Symbol(
                qualified_name=f"{self.scope}::{self.MEMBER_SEPARATOR.join(names)}",
                name=name,
                kind=kind,
                signature=signature[:MAX_SIGNATURE],
                path=self.pf.path,
                start_line=node.start_point[0] + 1,
                end_line=node.end_point[0] + 1,
                doc_comment=doc,
                has_body=has_body,
                return_type=return_type,
            )
        )
        if kind == KIND_FUNCTION:
            local = set(frame.locals) if self.in_body(frame) else set()
        else:
            local = frame.locals
        return Frame(names, len(self.symbols) - 1, local)

    def site(self, node: Any, name: str, kind: str, frame: Frame) -> None:
        """Record a site of `kind` on the line of `node`, read in `frame`'s owner; an empty
        name, or a `bare` one that names a parameter or local, is none."""
        if name and not (kind == SITE_BARE and name in frame.locals):
            self.sites.append((node.start_point[0] + 1, name, kind, frame.owner))

    def in_body(self, frame: Frame) -> bool:
        """Whether `frame` reads inside a function body or the file's top-level statements,
        where a declared name is a local, not a member."""
        return frame.owner < 0 or self.symbols[frame.owner].kind == KIND_FUNCTION

    def doc_above(self) -> str:
        """The run of comments that ends on the line above the node `visit` reads, joined
        and cut at `MAX_DOC`; a blank line breaks the run, and a comment after code on its
        line is not in it. Read from the sibling list: a node's own `prev_named_sibling`
        walks its parent's children from the first. A node that is the only child of a
        wrapper starting where it starts reads the run above the wrapper."""
        return self.comment_run(self._siblings, self._index - 1, self._node.start_point[0] - 1)

    def comment_run(self, siblings: Sequence[Any], j: int, expect: int) -> str:
        """The run of comments among `siblings` that ends with the one at index `j` on the
        0-based line `expect`, read as `doc_above` reads it."""
        parts: list[str] = []
        while j >= 0:
            sib = siblings[j]
            if sib.type not in self.COMMENT_TYPES or sib.end_point[0] != expect:
                break
            # code before it on its line, an opening brace included, makes it a trailing
            # comment; a UTF-8 BOM that opens the file is no code
            line_start = self.source.rfind(b"\n", 0, sib.start_byte) + 1
            if self.source[line_start : sib.start_byte].strip().removeprefix(codecs.BOM_UTF8):
                break
            parts.append(self.text(sib))
            expect = sib.start_point[0] - 1
            j -= 1
        return "\n".join(reversed(parts))[:MAX_DOC]


def squash(text: str) -> str:
    return " ".join(text.split())


class RouteFacets:
    """The `http_route` facets of one file, in the order they are added: each named
    `<METHOD> <path>` with the path as `route_path` writes it, cut at `MAX_ROUTE_NAME`; one
    name on one line is one facet, and ordinals count from 1. A file keeps its first
    `MAX_ROUTE_FACETS`, and every loop that adds routes steps through `each`, so the loops of
    a cross product stop together once the file is full."""

    def __init__(self) -> None:
        self.facets: list[Facet] = []
        self._seen: set[tuple[str, int]] = set()
        self._steps = 0

    @property
    def full(self) -> bool:
        """Whether the file takes no more routes: `MAX_ROUTE_FACETS` kept or `MAX_ROUTE_STEPS`
        taken."""
        return len(self.facets) >= MAX_ROUTE_FACETS or self._steps >= MAX_ROUTE_STEPS

    def each[T](self, items: Iterable[T]) -> Iterator[T]:
        """`items` one step apiece, until the file is full."""
        for item in items:
            if self.full:
                return
            self._steps += 1
            yield item

    def add(self, method: str, path: str, line: int, confidence: float) -> None:
        if self.full:
            return
        name = f"{method.upper()} {route_path(path[:MAX_ROUTE_PATH])}"[:MAX_ROUTE_NAME]
        if (name, line) in self._seen:
            return
        self._seen.add((name, line))
        self.facets.append(Facet(FACET_ROUTE, name, len(self.facets) + 1, line, confidence))


def arguments(args: Any, kind: str, source: bytes) -> tuple[list[Any], dict[str, Any]]:
    """The values of an argument list's `kind` children: the positional ones in order, and the
    named ones (`Route = "…"`, `methods: […]`) by name, the first of each name kept."""
    positional: list[Any] = []
    named: dict[str, Any] = {}
    for arg in args.named_children if args is not None else ():
        if arg.type != kind or not arg.named_children:
            continue
        name = arg.child_by_field_name("name")
        if name is None:
            positional.append(arg.named_children[-1])
        else:
            named.setdefault(node_text(name, source), arg.named_children[-1])
    return positional, named


def route_join(prefix: str, path: str) -> str:
    """`path` under `prefix`, cut at `MAX_ROUTE_PATH`; `route_path` settles the slashes."""
    if not path:
        return prefix[:MAX_ROUTE_PATH]
    return f"{prefix[:MAX_ROUTE_PATH]}/{path[:MAX_ROUTE_PATH]}"[:MAX_ROUTE_PATH]


def route_path(path: str) -> str:
    """A route template as a facet names it: one `/` between segments, a leading `/` and no
    trailing one, `~/` read as `/`, and each parameter written `{name}`, its constraint,
    default, optional mark and catch-all stars dropped (`{id:int}`, `{id?}`, `{**rest}`,
    `{id<\\d+>}`, `{page=1}`). Braces inside a constraint nest; an unclosed `{` stays as
    written."""
    path = path.strip()
    if path.startswith("~/"):
        path = path[1:]
    out: list[str] = []
    i, n = 0, len(path)
    while i < n:
        start = path.find("{", i)
        if start < 0:
            out.append(path[i:])
            break
        out.append(path[i:start])
        end, depth = start, 0
        while end < n:
            if path[end] == "{":
                depth += 1
            elif path[end] == "}":
                depth -= 1
                if depth == 0:
                    break
            end += 1
        if end == n:
            out.append(path[start:])
            break
        body = path[start + 1 : end].lstrip("*")
        cut = min((k for k in map(body.find, ":?=<") if k >= 0), default=len(body))
        out.append(f"{{{body[:cut]}}}")
        i = end + 1
    return "/" + "/".join(s for s in "".join(out).split("/") if s)


__all__ = [
    "FACET_ROUTE",
    "KIND_FUNCTION",
    "MAX_DOC",
    "MAX_ROUTE_FACETS",
    "MAX_ROUTE_NAME",
    "MAX_ROUTE_PATH",
    "MAX_ROUTE_STEPS",
    "MAX_SIGNATURE",
    "SITE_BARE",
    "SITE_CALL",
    "SITE_HERITAGE",
    "SITE_NEW",
    "SKIP",
    "Frame",
    "LaneWalk",
    "RouteFacets",
    "Skip",
    "arguments",
    "route_join",
    "route_path",
    "squash",
]
