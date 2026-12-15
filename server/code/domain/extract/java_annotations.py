"""Java annotations and the strings their values spell, read from a tree-sitter-java tree.

- `annotations_of(decl)`: the annotations on a declaration's `modifiers`, each with its simple
  name, the name as written, the line of its `@` and its elements by name (a lone value is
  `value`). `counts(annotation, packages, imported)`: whether one is a framework's.
- `strings(node)`: the strings an element value spells. A literal, an array of values, a `+`
  of values and a constant are read; a constant is read only where Java's scope finds it in
  the file, a `static final String` field of the type being read or of a type enclosing it
  (`BASE`, `UserController.BASE`). A text block, any other expression, and a name the scope
  may take from another file (a member a type inherits, a static import) are unread: `None`.
  `element_strings(annotation, keys)` reads the elements named `keys`.
- `names(node)`: the last identifier of each element (`RequestMethod.GET` → `GET`).

Read for `java_routes.py` and `java_clients.py`. Pure over the parse.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from server.code.domain.extract.lane_tree import MAX_ROUTE_PATH
from server.code.domain.extract.lang_java import java_string_value
from server.code.domain.extract.treesitter import node_text

# each `+`, parenthesis, array element and constant's value counts one node
# not a setting: a value is read this many nodes deep, then unread
MAX_CONSTANT_DEPTH = 8

_ANNOTATION_NODES = frozenset({"annotation", "marker_annotation"})
_FIELD_NODES = frozenset({"field_declaration", "constant_declaration"})
# the children that give a type members declared in another file
_HERITAGE_NODES = frozenset({"superclass", "super_interfaces", "extends_interfaces"})


@dataclass(frozen=True)
class Annotation:
    name: str  # the last segment: `GetMapping` for `@org.springframework…GetMapping`
    written: str  # the name as written, qualified or not
    line: int  # 1-based line of the `@`
    # element name ('value' for the single unnamed element) → its node
    elements: dict[str, Any]


@dataclass(frozen=True)
class TypeScope:
    """Where Java resolves a simple name: one type declaration and the types around it."""

    name: str  # the type's simple name
    # string_constants(decl): every field name, None if not a String constant
    constants: dict[str, Any]
    inherits: bool  # it has a `superclass`, `super_interfaces` or `extends_interfaces` child
    outer: TypeScope | None  # the enclosing type's scope; None for a top-level type


def type_scope(decl: Any, source: bytes, outer: TypeScope | None) -> TypeScope:
    """The scope of the type `decl` declares, inside `outer`."""
    name = decl.child_by_field_name("name")
    return TypeScope(
        name=node_text(name, source) if name is not None else "",
        constants=string_constants(decl, source),
        inherits=any(c.type in _HERITAGE_NODES for c in decl.children),
        outer=outer,
    )


def modifier_keywords(decl: Any) -> frozenset[str]:
    """The keywords of a declaration's `modifiers` (`public`, `static`, `abstract`, …)."""
    mods = next((c for c in decl.children if c.type == "modifiers"), None)
    return (
        frozenset(c.type for c in mods.children if not c.is_named)
        if mods is not None
        else frozenset()
    )


def body_members(decl: Any) -> list[Any]:
    """The declarations directly in a type's body, an enum's after its constants included."""
    body = decl.child_by_field_name("body")
    out: list[Any] = []
    for kid in body.named_children if body is not None else ():
        if kid.type == "enum_body_declarations":
            out.extend(kid.named_children)
        else:
            out.append(kid)
    return out


def annotations_of(decl: Any, source: bytes) -> list[Annotation]:
    """The annotations of a declaration, in source order."""
    out: list[Annotation] = []
    for mods in decl.children:
        if mods.type != "modifiers":
            continue
        for node in mods.named_children:
            name = node.child_by_field_name("name") if node.type in _ANNOTATION_NODES else None
            if name is None:
                continue
            last = name.child_by_field_name("name") if name.type == "scoped_identifier" else name
            elements: dict[str, Any] = {}
            args = node.child_by_field_name("arguments")
            for element in _values(args) if args is not None else ():
                if element.type != "element_value_pair":
                    elements.setdefault("value", element)
                elif (key := element.child_by_field_name("key")) is not None and (
                    value := element.child_by_field_name("value")
                ) is not None:
                    elements.setdefault(node_text(key, source), value)
            out.append(
                Annotation(
                    name=node_text(last, source) if last is not None else "",
                    written=node_text(name, source),
                    line=node.start_point[0] + 1,
                    elements=elements,
                )
            )
    return out


def counts(annotation: Annotation, packages: tuple[str, ...], imported: bool) -> bool:
    """Whether an annotation is a framework's: written unqualified in a file that imports one
    of its `packages` (`imported`), or written with one of them."""
    if annotation.written == annotation.name:
        return imported
    return annotation.written.startswith(tuple(p + "." for p in packages))


def imports_any(imports: Iterable[str], packages: tuple[str, ...]) -> bool:
    """Whether an import text (`lang_java.java_imports`) is of a class or member of one of
    `packages`: single-type, on-demand and static imports alike."""
    prefixes = tuple(p + "." for p in packages)
    return any(i.startswith(prefixes) for i in imports)


def string_constants(decl: Any, source: bytes) -> dict[str, Any]:
    """Every field name one type declares directly in its body: a `static final String` field
    or an interface's `String` constant → its value node (None without one); any other field,
    an enum constant and a record component → None. Java resolves a simple name to the
    innermost type that declares a field of that name, whatever its type, so such a field
    hides a constant of an enclosing type. A name declared twice maps to None."""
    out: dict[str, Any] = {}

    def put(name: Any, value: Any) -> None:
        if name is not None:
            text = node_text(name, source)
            out[text] = None if text in out else value

    params = decl.child_by_field_name("parameters") if decl.type == "record_declaration" else None
    for param in params.named_children if params is not None else ():
        put(param.child_by_field_name("name"), None)
    for member in body_members(decl):
        if member.type == "enum_constant":
            put(member.child_by_field_name("name"), None)
        elif member.type in _FIELD_NODES:
            kind = member.child_by_field_name("type")
            constant = (
                kind is not None
                and node_text(kind, source) == "String"
                and (
                    member.type == "constant_declaration"
                    or {"static", "final"} <= modifier_keywords(member)
                )
            )
            for declarator in member.children_by_field_name("declarator"):
                value = declarator.child_by_field_name("value")
                put(declarator.child_by_field_name("name"), value if constant else None)
    return out


def strings(
    node: Any, source: bytes, scope: TypeScope | None, *, header: bool = False
) -> list[str | None]:
    """The strings an element value spells, each cut at `MAX_ROUTE_PATH`, None for one that is
    not read. `scope` is the type whose declaration holds `node`. With `header`, `node` is in
    one of that type's own annotations, which Java reads outside the type's body: a simple
    name is looked up from the enclosing type outward, and `Type.NAME` from the type itself."""
    simple_scope = scope.outer if header and scope is not None else scope
    return _strings(node, source, simple_scope, scope, 0)


def element_strings(
    annotation: Annotation,
    keys: tuple[str, ...],
    source: bytes,
    scope: TypeScope | None,
    *,
    header: bool = False,
) -> list[str | None]:
    """`strings` of an annotation's elements named `keys`, in that order; [] when it has none
    of them."""
    return [
        s
        for key in keys
        if key in annotation.elements
        for s in strings(annotation.elements[key], source, scope, header=header)
    ]


def _strings(
    node: Any,
    source: bytes,
    simple_scope: TypeScope | None,
    qualified_scope: TypeScope | None,
    depth: int,
) -> list[str | None]:
    """`strings` with a simple name (`BASE`) looked up from `simple_scope` outward and a
    qualified one (`UserController.BASE`) from `qualified_scope` outward, `depth` nodes into
    the value."""
    if depth >= MAX_CONSTANT_DEPTH:
        return [None]
    kind = node.type
    if kind == "string_literal":
        if node_text(node, source).startswith('"""'):
            return [None]  # a text block, whose indentation and line rules are not read
        return [java_string_value(node, source)[0][:MAX_ROUTE_PATH]]
    if kind == "element_value_array_initializer":
        return [
            s
            for v in _values(node)
            for s in _strings(v, source, simple_scope, qualified_scope, depth + 1)
        ]
    if kind == "parenthesized_expression":
        inner = _values(node)
        return (
            _strings(inner[0], source, simple_scope, qualified_scope, depth + 1)
            if inner
            else [None]
        )
    if kind == "binary_expression":
        left, op, right = (node.child_by_field_name(f) for f in ("left", "operator", "right"))
        if left is None or right is None or op is None or op.type != "+":
            return [None]
        heads = _strings(left, source, simple_scope, qualified_scope, depth + 1)
        tails = _strings(right, source, simple_scope, qualified_scope, depth + 1)
        return [
            None if a is None or b is None else (a + b)[:MAX_ROUTE_PATH]
            for a in heads
            for b in tails
        ]
    if kind == "identifier":
        return _constant(node_text(node, source), source, simple_scope, depth)
    if kind == "field_access":
        owner, field = node.child_by_field_name("object"), node.child_by_field_name("field")
        if owner is None or field is None or owner.type != "identifier":
            return [None]
        written = node_text(owner, source)
        scope = qualified_scope
        while scope is not None and scope.name != written:
            scope = scope.outer
        value = scope.constants.get(node_text(field, source)) if scope is not None else None
        return [None] if value is None else _strings(value, source, scope, scope, depth + 1)
    return [None]


def _constant(name: str, source: bytes, scope: TypeScope | None, depth: int) -> list[str | None]:
    """The value of the simple name `name` looked up from `scope` outward: the first type
    that declares a field of the name answers; a type that may inherit one from another file
    stops the lookup unread, and so does a name no type on the path declares."""
    while scope is not None:
        if name in scope.constants:
            value = scope.constants[name]
            return [None] if value is None else _strings(value, source, scope, scope, depth + 1)
        if scope.inherits:
            return [None]
        scope = scope.outer
    return [None]


def names(node: Any, source: bytes) -> list[str]:
    """The last identifier of each element (`RequestMethod.GET` → `GET`, `{GET, POST}` →
    both), '' for an element that ends in none."""
    out: list[str] = []
    stack = [node]
    while stack:
        n = stack.pop()
        if n.type == "element_value_array_initializer":
            stack.extend(reversed(_values(n)))
            continue
        if n.type == "field_access":
            n = n.child_by_field_name("field")
        elif n.type == "scoped_identifier":
            n = n.child_by_field_name("name")
        out.append(node_text(n, source) if n is not None and n.type == "identifier" else "")
    return out


def _values(node: Any) -> list[Any]:
    """A node's named children less its comments."""
    return [c for c in node.named_children if not c.type.endswith("comment")]


__all__ = [
    "MAX_CONSTANT_DEPTH",
    "Annotation",
    "TypeScope",
    "annotations_of",
    "body_members",
    "counts",
    "element_strings",
    "imports_any",
    "modifier_keywords",
    "names",
    "string_constants",
    "strings",
    "type_scope",
]
