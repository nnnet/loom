"""Scala: classes, case classes, objects, traits, enums, type aliases, named givens with a
body, functions, calls, constructions and the supertypes a definition lists.

Chunks and edges come from `lane_units`, not the stamped chunker and edge walker, so the
lane moves no stamp: a namespace gains its Scala rows by `loom code backfill --languages
scala --embed`. A name is the file's dotted scope, `::`, then the enclosing definitions and
the name joined by `.` (`src.main.scala.com.acme.Folio::Folio.blank`), the spelling of Java
and of the JVM compiler tier, so the two tiers' rows fold. A package does not enter it. A
case class and its companion object share one name as two symbols; a secondary
constructor (`def this(...)`) is named after its class, as Java names a constructor; a
package object is a class named `package`; the `def`s of an `extension` are members of the
definition around it. Code outside every definition (a `.sc` script, a Scala 3 top-level
statement) calls from the file's own unit. A construction or a supertype binds repository-wide
only to a type in a file its name can come from (`type_origins`, F1): the file's imports
decide it, and Scala lets a wildcard import shadow the file's own package.
"""

from __future__ import annotations

import dataclasses
import functools
from collections.abc import Collection, Sequence
from typing import Any

from server.code.domain.extract import bounded_parse, jvm_imports
from server.code.domain.extract.lane_tree import (
    KIND_FUNCTION,
    SITE_BARE,
    SITE_CALL,
    SITE_HERITAGE,
    SITE_NEW,
    SKIP,
    Frame,
    LaneWalk,
    Skip,
    squash,
)
from server.code.domain.extract.lane_units import OwnedSite, SiteRule
from server.code.domain.extract.treesitter import ParsedFile, Symbol, node_text

LANG_SCALA = "scala"
# a `.sc` script's and a Scala 3 file's top-level code binds from the file's own unit
TOP_LEVEL_UNIT = True

KIND_CLASS = "class"  # a class, a case class, an object, a package object, a named given
KIND_INTERFACE = "interface"  # a trait
KIND_ENUM = "enum"
KIND_TYPE = "type"  # a type alias or an opaque type

# The receiver's type is unknown, so a method the caller's class defines under the same
# name is as likely a target as another class's
SITE_RULES: dict[str, SiteRule] = {
    SITE_CALL: SiteRule("calls", frozenset({KIND_FUNCTION}), caller_counts=True),
    SITE_BARE: SiteRule("calls", frozenset({KIND_FUNCTION}), caller_counts=True),
    # an upper-case call constructs a case class through its companion's `apply`, or calls
    # a function named like one; a class wins over the secondary constructors named after it
    SITE_NEW: SiteRule(
        "calls", frozenset({KIND_CLASS, KIND_FUNCTION}), prefer_kinds=frozenset({KIND_CLASS})
    ),
    SITE_HERITAGE: SiteRule("inherits", frozenset({KIND_CLASS, KIND_INTERFACE})),
}
# The site kinds that name a type: `bind_lane_sites` keeps their repository candidates to the
# files `type_origins` allows (F1)
TYPE_SITE_KINDS = frozenset({SITE_NEW, SITE_HERITAGE})

# how `lane_units.span_chunks` cuts a Scala file: one chunk per bodied function, and one
# per type that holds none (a case class, a trait of abstract members, an enum)
CHUNK_OPTIONS: dict[str, Any] = {
    "comment_leaders": ("//", "/*", "*"),
    "comment_blocks": (("/*", "*/"),),
    "header_prefixes": ("package ", "import ", "//> using", "#!"),
    "unit_kinds": frozenset({KIND_FUNCTION}),
    "leaf_kinds": frozenset({KIND_CLASS, KIND_INTERFACE, KIND_ENUM, KIND_TYPE}),
}

# Functions of the standard library, and the words ScalaTest's matchers and the test
# libraries (ScalaTest, MUnit, ZIO Test, ScalaCheck) call bare or infix, that never name
# repository code: a site only as a call on `this` or `super`. A repository function of a
# test word (an invoke task's `def test(c)`) would otherwise collect a call from every test
# case of the repository.
_NOISE: frozenset[str] = frozenset(
    (
        "map flatMap filter filterNot foreach fold foldLeft foldRight reduce collect "
        "collectFirst find exists forall count head headOption last lastOption tail init take "
        "drop takeWhile dropWhile zip zipWithIndex groupBy sortBy sortWith sorted distinct "
        "flatten toList toSeq toSet toMap toVector toArray mkString getOrElse orElse get "
        "isEmpty nonEmpty isDefined contains size length sum max min apply unapply copy equals "
        "hashCode toString println print printf require assert assume ensuring identity "
        "implicitly summon locally pure traverse sequence recover recoverWith andThen compose "
        "to until by in and or eq ne should shouldBe shouldEqual must mustBe test suite "
        "property forAll assertTrue assertEquals describe it they behavior ignore intercept "
        "assertThrows assertResult withClue eventually before after beforeEach afterEach "
        "beforeAll afterAll"
    ).split()
)
_OWN_RECEIVERS = frozenset({"this", "super"})
_COMMENTS = frozenset({"comment", "block_comment"})
# the definitions whose `name` declares a type, by kind and the keyword of its signature
_TYPES: dict[str, tuple[str, str]] = {
    "class_definition": (KIND_CLASS, "class"),
    "object_definition": (KIND_CLASS, "object"),
    "trait_definition": (KIND_INTERFACE, "trait"),
    "enum_definition": (KIND_ENUM, "enum"),
}
_FUNCTIONS = frozenset({"function_definition", "function_declaration"})
_VALUES = frozenset({"val_definition", "var_definition"})
# the nodes whose `name` binds a value an import may start from (`import ctx.implicits._`)
_NAMED_VALUES = frozenset(
    {"parameter", "class_parameter", "binding", "val_declaration", "var_declaration"}
)


@functools.lru_cache(maxsize=1)
def _parser() -> Any:
    import tree_sitter
    import tree_sitter_scala

    return tree_sitter.Parser(tree_sitter.Language(tree_sitter_scala.language()))


def _name(text: str) -> str:
    """A declared or called name, backticks stripped; '' for one that holds `:` or `.`,
    which the qualified-name parse splits on, and for a symbolic one (`+`, `<*>`, `::`),
    which no site ever names."""
    name = text.strip("`")
    if ":" in name or "." in name or not any(c.isalnum() or c == "_" for c in name):
        return ""
    return name


def _simple_type(node: Any) -> Any:
    """The `type_identifier` an unqualified type names, its generic arguments dropped
    (`Monad[F]` → `Monad`); None for a qualified type (`cats.Monad`, `Outer.Inner`), whose
    package or owner no import settles, and for any other type."""
    if node is not None and node.type == "generic_type":
        node = node.child_by_field_name("type")
    return node if node is not None and node.type == "type_identifier" else None


def _supertypes(node: Any) -> list[Any]:
    """The unqualified types a supertype names: each of a compound type (`A with B`)."""
    if node.type == "compound_type":
        parts = [node.child_by_field_name("base"), *node.children_by_field_name("extra")]
        return [t for p in parts if p is not None and (t := _simple_type(p)) is not None]
    t = _simple_type(node)
    return [] if t is None else [t]


def _code_end(node: Any) -> int:
    """The 1-based last line of the last descendant of `node` that is no comment: a Scala 3
    indented body ends where the next definition starts, and may hold the comment above
    it."""
    while node.children:
        last = next((c for c in reversed(node.children) if c.type not in _COMMENTS), None)
        if last is None:
            break
        node = last
    return int(node.end_point[0]) + 1


class _ScalaWalk(LaneWalk):
    """The Scala lane's walk: a type, an object, a named given with a body and a function
    are symbols; a call, a construction and a supertype are sites."""

    COMMENT_TYPES = _COMMENTS
    MEMBER_SEPARATOR = "."

    def __init__(self, pf: ParsedFile) -> None:
        super().__init__(pf)
        self.nodes: list[Any] = []  # the node of each symbol, in `symbols` order
        # the class parameters of each type, by its index in `symbols`: locals of its `def`s
        self._class_params: dict[int, set[str]] = {}

    def declare(self, node: Any, name: str, kind: str, frame: Frame, **kw: Any) -> Frame:
        self.nodes.append(node)
        return super().declare(node, name, kind, frame, **kw)

    def visit(self, node: Any, frame: Frame) -> Frame | Skip | None:
        t = node.type
        if t == "call_expression":
            self._call(node, frame)
        elif t == "infix_expression":
            self._infix(node, frame)
        elif t == "instance_expression":
            self._new(node, frame)
        elif t in _TYPES:
            kind, word = _TYPES[t]
            case = "case " if any(c.type == "case" for c in node.children) else ""
            name = self._declared(node)
            return self._type(node, name, kind, f"{case}{word} {name}", frame)
        elif t == "package_object":
            sig = f"package object {self._declared(node)}"
            return self._type(node, "package", KIND_CLASS, sig, frame)
        elif t in _FUNCTIONS:
            return self._function(node, frame)
        elif t == "given_definition":
            return self._given(node, frame)
        elif t == "type_definition":
            name = self._declared(node)
            if name:
                opaque = any(c.type == "opaque_modifier" for c in node.children)
                sig = f"{'opaque ' if opaque else ''}type {name}"
                self.declare(node, name, KIND_TYPE, frame, signature=sig, doc=self.doc_above())
            return SKIP
        elif t == "parameter":
            self._local(node.child_by_field_name("name"), frame)
        elif t == "class_parameter":
            name = node.child_by_field_name("name")
            if name is not None and frame.owner >= 0:
                params = self._class_params.setdefault(frame.owner, set())
                params.add(self.text(name).strip("`"))
        elif t in _VALUES:
            self._local(node.child_by_field_name("pattern"), frame)
        elif t == "lambda_expression":
            self._local(node.child_by_field_name("parameters"), frame)
        elif t == "case_clause":
            self._local(node.child_by_field_name("pattern"), frame)
        elif t == "enumerator":
            self._local(node.named_children[0] if node.named_children else None, frame)
        elif t in ("import_declaration", "export_declaration") or t in _COMMENTS:
            return SKIP
        return None

    def doc_above(self) -> str:
        """`LaneWalk.doc_above`, or, with no comment sibling above, the trailing comment run
        of the previous sibling's last-child chain when it ends on the line above: a
        comment between two indented definitions parses inside the first one's body."""
        doc = super().doc_above()
        if doc or self._index == 0:
            return doc
        prev = self._siblings[self._index - 1]
        if prev.type in self.COMMENT_TYPES:
            return ""
        while prev.named_children:
            kids = prev.named_children
            if kids[-1].type in self.COMMENT_TYPES:
                return self.comment_run(kids, len(kids) - 1, self._node.start_point[0] - 1)
            prev = kids[-1]
        return ""

    def clipped(self) -> list[Symbol]:
        """The symbols, each ending at its node's last line of code (`_code_end`)."""
        return [
            dataclasses.replace(s, end_line=max(s.start_line, min(s.end_line, _code_end(n))))
            for s, n in zip(self.symbols, self.nodes, strict=True)
        ]

    def _declared(self, node: Any) -> str:
        name = node.child_by_field_name("name")
        return _name(self.text(name)) if name is not None else ""

    def _local(self, node: Any, frame: Frame) -> None:
        """Every identifier a parameter, a pattern or a lambda's parameters bind joins the
        locals of the function or the top-level code it is read in; a member is no local."""
        if node is None or not self.in_body(frame):
            return
        stack = [node]
        while stack:
            n = stack.pop()
            if n.type == "identifier":
                frame.locals.add(self.text(n).strip("`"))
            else:
                stack.extend(n.named_children)

    def _type(self, node: Any, name: str, kind: str, sig: str, frame: Frame) -> Frame | None:
        """Declare a type, and a `heritage` site for each unqualified type its `extends`
        lists; its constructor arguments read in its frame."""
        if not name or sig.endswith(" "):
            return None
        inner = self.declare(node, name, kind, frame, signature=sig, doc=self.doc_above())
        extend = node.child_by_field_name("extend")
        for t in extend.children_by_field_name("type") if extend is not None else ():
            if t.is_named:
                self._heritage(t, inner)
        return inner

    def _heritage(self, node: Any, frame: Frame) -> None:
        for target in _supertypes(node):
            self.site(target, _name(self.text(target)), SITE_HERITAGE, frame)

    def _given(self, node: Any, frame: Frame) -> Frame | Skip | None:
        """A named given with a template body is a class of the given's name whose
        supertype is its type; an anonymous one has no stable owner, and a given alias
        (`given ec: T = make()`) is no symbol whose expression reads in the frame."""
        name = self._declared(node)
        if not name:
            return SKIP
        body = node.child_by_field_name("body")
        if body is None or body.type != "with_template_body":
            return None
        inner = self.declare(
            node, name, KIND_CLASS, frame, signature=f"given {name}", doc=self.doc_above()
        )
        returns = node.child_by_field_name("return_type")
        if returns is not None:
            self._heritage(returns, inner)
        return inner

    def _function(self, node: Any, frame: Frame) -> Frame | None:
        name = self._declared(node)
        if not name:
            return None
        if name == "this":  # a secondary constructor, named after its class as Java's is
            if not frame.names:  # outside every type: only a tree with an error has one
                return None
            name = frame.names[-1]
        sig = "".join(
            self.text(c) for c in node.named_children if c.type in ("type_parameters", "parameters")
        )
        returns = node.child_by_field_name("return_type")
        inner = self.declare(
            node,
            name,
            KIND_FUNCTION,
            frame,
            signature=squash(sig),
            has_body=node.type == "function_definition",
            return_type=squash(self.text(returns)) if returns is not None else "",
            doc=self.doc_above(),
        )
        # the class's parameters are in scope in its methods
        inner.locals.update(self._class_params.get(frame.owner, ()))
        parent = node.parent
        if parent is not None and parent.type == "extension_definition":
            # the extension's parameters (its receiver) are the function's own
            for params in parent.children_by_field_name("parameters"):
                self._local(params, inner)
        return inner

    def _call(self, node: Any, frame: Frame) -> None:
        """The site a call names: a bare word, a member on a receiver (`a.f(x)`) or a
        construction by its companion's `apply` (`Folio(1)`); a call of a call's result
        (`f(a)(b)`) is the inner call's. A library name is a site only on `this` or
        `super`."""
        fn = node.child_by_field_name("function")
        if fn is not None and fn.type == "generic_function":
            fn = fn.child_by_field_name("function")
        if fn is None:
            return
        own = False
        if fn.type == "identifier":
            target, kind = fn, SITE_BARE
        elif fn.type == "field_expression":
            target, kind = fn.child_by_field_name("field"), SITE_CALL
            own = self._own(fn.child_by_field_name("value"))
        else:
            return
        if target is None or target.type != "identifier":
            return
        name = _name(self.text(target))
        if name in _OWN_RECEIVERS or (name in _NOISE and not own):
            return
        self.site(
            target, name, SITE_NEW if kind == SITE_BARE and name[:1].isupper() else kind, frame
        )

    def _infix(self, node: Any, frame: Frame) -> None:
        """`xs map f`: a call of an alphanumeric operator; a symbolic one (`a + b`) is none."""
        op = node.child_by_field_name("operator")
        if op is None or op.type != "identifier":
            return
        name = _name(self.text(op))
        if name not in _NOISE or self._own(node.child_by_field_name("left")):
            self.site(op, name, SITE_CALL, frame)

    def _new(self, node: Any, frame: Frame) -> None:
        """`new Foo(x)`, `new Foo[T]`, `new Foo with Bar { … }`: a construction of the first
        type when it is unqualified."""
        first = next(
            (c for c in node.named_children if c.type not in ("arguments", "template_body")),
            None,
        )
        if first is not None and first.type == "compound_type":
            first = first.child_by_field_name("base")
        target = _simple_type(first)
        if target is not None:
            self.site(target, _name(self.text(target)), SITE_NEW, frame)

    def _own(self, receiver: Any) -> bool:
        """Whether a call's receiver is `this`, `super` or `super[T]`."""
        if receiver is not None and receiver.type == "generic_function":
            receiver = receiver.child_by_field_name("function")
        return (
            receiver is not None
            and receiver.type == "identifier"
            and self.text(receiver) in _OWN_RECEIVERS
        )


def _bound_names(node: Any, source: bytes) -> list[str]:
    """The identifiers a pattern, a parameter or a value declaration binds."""
    out: list[str] = []
    stack = [node]
    while stack:
        n = stack.pop()
        if n.type == "identifier":
            out.append(node_text(n, source).strip("`"))
        else:
            stack.extend(n.named_children)
    return out


def _import_record(
    pf: ParsedFile, package: str, segs: list[str], name: str, values: Collection[str]
) -> jvm_imports.JvmImport | None:
    """The F1 record of one imported path (`name` '' for a wildcard): its specifiers are the
    path's own and, inside a package, the package-relative one; none for a platform path or
    one that starts at a value the file binds. None for an Ammonite directive (`$ivy`)."""
    rooted = bool(segs) and segs[0] == "_root_"
    segs = segs[1:] if rooted else segs
    if not segs or segs[0].startswith("$"):
        return None
    dotted = ".".join(segs)
    if (not rooted and segs[0] in values) or jvm_imports.is_platform(dotted):
        return jvm_imports.JvmImport(name, dotted, ())
    specs = jvm_imports.import_specs(pf.path, package, dotted)
    if package and not rooted and not dotted.startswith(f"{package}."):
        specs += jvm_imports.import_specs(pf.path, package, f"{package}.{dotted}")
    tail = "" if name else "/*"
    return jvm_imports.JvmImport(name, dotted, tuple(dict.fromkeys(f"{s}{tail}" for s in specs)))


def _selector_records(
    pf: ParsedFile, package: str, segs: list[str], sel: Any, values: Collection[str]
) -> list[jvm_imports.JvmImport | None]:
    """The records of one selector after `segs`: a name, a rename (`D => E`, `F as G`; one
    to `_` hides a name and binds none), a wildcard (`_`, `*`), or a group of them. A
    `given` selector imports instances, never a type."""
    t = sel.type
    if t == "identifier":
        name = node_text(sel, pf.source).strip("`")
        return [_import_record(pf, package, [*segs, name], name, values)]
    if t in ("arrow_renamed_identifier", "as_renamed_identifier"):
        name, alias = sel.child_by_field_name("name"), sel.child_by_field_name("alias")
        if name is None or alias is None or alias.type == "wildcard":
            return []
        bound = node_text(alias, pf.source).strip("`")
        written = node_text(name, pf.source).strip("`")
        return [_import_record(pf, package, [*segs, written], bound, values)]
    if t == "namespace_wildcard":
        given = node_text(sel, pf.source) == "given"
        return [] if given else [_import_record(pf, package, segs, "", values)]
    if t == "namespace_selectors":
        return [
            r for c in sel.named_children for r in _selector_records(pf, package, segs, c, values)
        ]
    return []


def _declaration_records(
    pf: ParsedFile, node: Any, package: str, values: Collection[str]
) -> list[jvm_imports.JvmImport]:
    """The records of one `import_declaration`, whose comma-separated paths are its
    children: a plain path imports its last name."""
    out: list[jvm_imports.JvmImport | None] = []
    segs: list[str] = []
    for child in node.children:
        if child.type == "identifier":
            segs.append(node_text(child, pf.source).strip("`"))
        elif child.type == ",":
            if segs:
                out.append(_import_record(pf, package, segs, segs[-1], values))
            segs = []
        elif child.is_named:
            out.extend(_selector_records(pf, package, segs, child, values))
            segs = []
    if segs:
        out.append(_import_record(pf, package, segs, segs[-1], values))
    return [r for r in out if r is not None]


def import_list(pf: ParsedFile) -> tuple[list[str], list[jvm_imports.JvmImport]]:
    """(packages in force, import records) for F1, file-wide whatever an import's scope.
    The packages: the file-level package (`package a.b` then `package c` is `a.b.c`, '' with
    no clause), the outer ones of its chain (`a.b`), then each packaging block's. Each
    import's specifiers are built under the package in force where it is written."""
    if pf.tree is None:
        return [""], []
    chain: list[str] = []
    blocks: list[str] = []
    found: list[tuple[Any, str]] = []
    values: set[str] = {"this", "super"}
    stack: list[tuple[Any, str, bool]] = [(pf.tree.root_node, "", True)]
    while stack:
        node, package, top = stack.pop()
        t = node.type
        if t == "import_declaration":
            found.append((node, package))
            continue
        if t in _NAMED_VALUES or t in _VALUES:
            bound = node.child_by_field_name("name" if t in _NAMED_VALUES else "pattern")
            values.update(_bound_names(bound, pf.source) if bound is not None else ())
        later: list[tuple[Any, str, bool]] = []
        for child in node.named_children:
            if child.type != "package_clause":
                later.append((child, package, False))
                continue
            name_node = child.child_by_field_name("name")
            name = node_text(name_node, pf.source).replace(" ", "") if name_node else ""
            inner = ".".join(p for p in (package, name) if p)
            body = child.child_by_field_name("body")
            if body is not None:
                blocks.append(inner)
                later.append((body, inner, False))
            else:  # the clause holds for the rest of the file or block
                package = inner
                (chain if top else blocks).append(inner)
        stack.extend(reversed(later))
    packages = list(dict.fromkeys([*(reversed(chain) if chain else [""]), *blocks]))
    return packages, [r for n, pk in found for r in _declaration_records(pf, n, pk, values)]


def type_origins(
    pf: ParsedFile,
    sites: Sequence[OwnedSite],
    name_table: dict[str, list[tuple[str, str, str]]],
    present: Collection[str],
) -> jvm_imports.TypeOrigins:
    """F1 for the file's type sites (`jvm_imports.TypeOrigins`): its packages and imports,
    the live path set, and the candidates of its type names, which tell a repository
    package's wildcard from a library's. A file whose tree has an error allows no file."""
    packages, records = import_list(pf)
    typed = {s[1] for s in sites if s[2] in TYPE_SITE_KINDS}
    return jvm_imports.TypeOrigins(
        pf.path,
        LANG_SCALA,
        packages,
        records,
        pf.includes,
        present,
        has_error=pf.tree is None or pf.tree.root_node.has_error,
        type_table={n: name_table[n] for n in typed if n in name_table},
    )


def parse_scala(path: str, source: bytes) -> ParsedFile:
    """Every type, object, named given and function of one Scala file. The tree stays on the
    result for the sites; read node text with `node_text(node, pf.source)`, not
    `Node.text`."""
    pf = ParsedFile(
        path=path, lang=LANG_SCALA, tree=bounded_parse.parse(_parser(), source), source=source
    )
    walk = _ScalaWalk(pf)
    walk.run()
    pf.symbols = walk.clipped()
    return pf


def reference_sites(pf: ParsedFile) -> list[OwnedSite]:
    """(line, name, kind, symbol) of every `call`, `bare`, `new` and `heritage` site, in
    source order, with the index in `pf.symbols` of the definition it is read in, -1 for
    the file's top-level code: the parse's walk run again over its tree."""
    if pf.tree is None:
        return []
    return _ScalaWalk(pf).run().sites


__all__ = [
    "CHUNK_OPTIONS",
    "KIND_CLASS",
    "KIND_ENUM",
    "KIND_INTERFACE",
    "KIND_TYPE",
    "LANG_SCALA",
    "SITE_RULES",
    "TOP_LEVEL_UNIT",
    "TYPE_SITE_KINDS",
    "import_list",
    "parse_scala",
    "reference_sites",
    "type_origins",
]
