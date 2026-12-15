"""Spring MVC and WebFlux, JAX-RS and Micronaut annotation routes in Java as `http_route`
facets, read only where the reading is unambiguous.

- **Gates.** A file whose tree has a syntax error gives no route: each skip below proves that
  something is absent from the tree (a `superclass`, an annotation, a field of a name), and
  error recovery can leave a declaration's or an annotation's tokens in an ERROR node, or in
  a sibling before the class they belong to, where no check sees them. Otherwise a
  framework is read only in a file whose source names one of its packages, and an
  annotation counts for it when the file imports the package (single-type, on-demand or
  static) or the annotation is written with the package.
- **Classes.** Only a concrete, non-generic class is read: no interface, enum, record,
  annotation type, `abstract` or generic class, and nothing inside an interface. Interfaces
  also declare clients (Feign, MicroProfile REST Client) and generated API contracts. A
  member class is read on its own, and only when `static`: an inner or local class is never
  a bean, and an enclosing class's prefix never applies.
- **Spring.** A class needs `@RestController` or `@Controller`; one with `@RepositoryRestController`
  or `@BasePathAwareController` is skipped (its paths sit under a configured base path). The
  class's `@RequestMapping` `value` or `path` (aliases, an array gives several) prefixes each
  method's `@GetMapping` … `@PatchMapping` or `@RequestMapping`, whose `method=` the class's
  own unions with; no verb at all is `ANY`. A class with no `@RequestMapping` of its own is
  skipped when it extends a class, implements an interface, or carries an annotation outside
  `_SPRING_PLAIN_CLASS_ANNOTATIONS`: a superclass, an interface or a composed annotation can
  give it a prefix that is not read.
- **JAX-RS.** A class's `@Path` prefixes each method's `@Path` (none: the class's alone)
  under each of the method's `@GET` … `@OPTIONS`. A method with `@Path` and no verb is a
  sub-resource locator, whose routes depend on its caller: none.
- **Micronaut.** A `@Controller` class's value (else `/`) prefixes each `@Get` … `@Options`
  method's `value`, `uri` or `uris` (else `/`), its query and fragment expansions dropped.
- **Spring functional routes.** Spring serves a `RouterFunction` as a bean, at the prefix it
  is composed into, so only a value built in the one `return` of a root is read: a `@Bean`
  method returning a `RouterFunction`, its name declared once, in a class annotated with one
  of `_SPRING_CONFIGURATIONS` that extends no other class and sits in no class that does.
  From that `return` the walk follows only the DSL's own calls (`route`, `nest`, `andRoute`,
  a builder's `GET` …), `nest(path(…))` and `.path(…)` prefixes, and builder lambdas; a
  value that leaves the expression (a local, a field, a helper's argument, another method's
  result) gives nothing, and no call of a method is followed, because Java picks the method
  a call runs by its arguments. A verb counts only as a route's own predicate. A bare DSL
  call counts only under its static import with nothing in the file that can hide it, a
  qualified one only under a single-type import of its class or with its package written.
  The functional routes come after the annotation routes, at `FUNCTIONAL_CONFIDENCE`, and
  only when the walk of the whole file ended within the step bound.

A value that is not read (`java_annotations.strings`) or holds `${` (configuration) skips its
route, and an unread class prefix skips the class. Whitespace is dropped from a path. An
annotation route sits on the method's mapping annotation, inside the method's span; a
functional route on its verb. A file keeps its first `lane_tree.MAX_ROUTE_FACETS` routes.
Pure over the parse.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

from server.code.domain.extract.java_annotations import (
    Annotation,
    TypeScope,
    annotations_of,
    body_members,
    imports_any,
    modifier_keywords,
    named_values,
    names,
    strings,
    type_scope,
)
from server.code.domain.extract.lane_tree import KIND_FUNCTION, RouteFacets, route_join
from server.code.domain.extract.lang_java import java_imports
from server.code.domain.extract.lang_sql_model import Facet
from server.code.domain.extract.treesitter import ParsedFile, node_text

SPRING_WEB: tuple[str, ...] = ("org.springframework.web.bind.annotation",)
JAX_RS: tuple[str, ...] = ("javax.ws.rs", "jakarta.ws.rs")
MICRONAUT: tuple[str, ...] = ("io.micronaut.http.annotation",)
SPRING_FUNCTIONAL: tuple[str, ...] = (
    "org.springframework.web.reactive.function.server",
    "org.springframework.web.servlet.function",
)
_FRAMEWORKS = (SPRING_WEB, JAX_RS, MICRONAUT, SPRING_FUNCTIONAL)
# not a setting: a functional route is a value that may be composed elsewhere
FUNCTIONAL_CONFIDENCE = 0.9

_SPRING_VERBS = {
    "GetMapping": "GET",
    "PostMapping": "POST",
    "PutMapping": "PUT",
    "DeleteMapping": "DELETE",
    "PatchMapping": "PATCH",
}
_SPRING_STEREOTYPES = frozenset({"RestController", "Controller"})
# The class annotations that never carry a request mapping. A Spring class is read only
# when it has a stereotype; one with no `@RequestMapping` of its own, only when every
# annotation on it is here: a composed annotation meta-annotated with `@RequestMapping`
# gives the class a prefix this reader cannot see.
_SPRING_PLAIN_CLASS_ANNOTATIONS = frozenset(
    {
        "RestController",
        "Controller",
        "ResponseBody",
        "CrossOrigin",
        "Validated",
        "ResponseStatus",
        "SessionAttributes",
        "Transactional",
        "PreAuthorize",
        "PostAuthorize",
        "Secured",
        "RolesAllowed",
        "PermitAll",
        "DenyAll",
        "Profile",
        "Lazy",
        "Scope",
        "Primary",
        "Order",
        "Timed",
        "Observed",
        "Tag",
        "Tags",
        "Api",
        "Hidden",
        "SecurityRequirement",
        "SecurityRequirements",
        "Slf4j",
        "Log4j2",
        "Log",
        "CommonsLog",
        "RequiredArgsConstructor",
        "AllArgsConstructor",
        "NoArgsConstructor",
        "Getter",
        "Setter",
        "Deprecated",
        "SuppressWarnings",
    }
)
# Spring Data REST controllers: their paths sit under a base path set in configuration
_SPRING_DATA_REST = frozenset({"RepositoryRestController", "BasePathAwareController"})
# The verbs a route facet names besides `ANY`, which are also JAX-RS's verb annotations. A
# Spring `method=` that names another (`TRACE`) or is not read gives its mapping up rather
# than a route under a verb it does not serve.
_HTTP_VERBS = frozenset({"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"})
_MICRONAUT_VERBS = {
    "Get": "GET",
    "Post": "POST",
    "Put": "PUT",
    "Delete": "DELETE",
    "Patch": "PATCH",
    "Head": "HEAD",
    "Options": "OPTIONS",
}
_RFC6570_DROP = re.compile(r"\{[?&#][^{}]*\}")  # Micronaut query and fragment expansions
# A framework's class annotation: the elements its prefix is read from, and the prefixes it
# has without them (JAX-RS's `@Path` requires a value)
_PREFIXES: dict[tuple[str, ...], tuple[tuple[str, ...], list[str | None]]] = {
    SPRING_WEB: (("value", "path"), [""]),
    JAX_RS: (("value",), []),
    MICRONAUT: (("value",), ["/"]),
}
# The types whose bodies are walked; nothing inside an interface or an annotation type is
# read
_CLASS_LIKE = frozenset({"class_declaration", "enum_declaration", "record_declaration"})

# The class annotations that make a class a bean whose own `@Bean` methods Spring runs
_SPRING_CONFIGURATIONS = frozenset(
    {
        "Configuration",
        "SpringBootConfiguration",
        "SpringBootApplication",
        "AutoConfiguration",
        "Component",
    }
)
# The RequestPredicates that never test the path; `all()` matches every request
_PLAIN_PREDICATES = frozenset({"accept", "contentType", "headers", "method", "queryParam", "all"})
# The RouterFunction and RouterFunctions.Builder calls that keep every route's path: a
# chain the walk reads passes through them, and their arguments are never read
_PATH_KEEPING = frozenset(
    {"build", "filter", "before", "after", "onError", "withAttribute", "withAttributes"}
)
_ROUTER_FUNCTIONS, _REQUEST_PREDICATES = "RouterFunctions", "RequestPredicates"
# Each static function of the DSL the walk reads → the class that declares it
_DSL_FUNCTIONS: dict[str, str] = {
    "route": _ROUTER_FUNCTIONS,
    "nest": _ROUTER_FUNCTIONS,
    "path": _REQUEST_PREDICATES,
    **dict.fromkeys(_HTTP_VERBS | _PLAIN_PREDICATES, _REQUEST_PREDICATES),
}
# Each use of a DSL class name; a qualified call counts only when every use is followed by
# `.` or ends a single-type import (`_Dsl`)
_DSL_CLASS_WORD_RE = re.compile(rb"(?<![\w$])(RouterFunctions|RequestPredicates)(?![\w$])\s*")
# The subtypes of tree-sitter-java's `expression` and `primary_expression` supertypes, from
# its node-types.json, less `switch_expression`, which is also how the grammar parses a
# `switch` statement. The own-`return` scan enters none of them.
_EXPRESSION_TYPES: frozenset[str] = frozenset(
    {
        "assignment_expression",
        "binary_expression",
        "cast_expression",
        "instanceof_expression",
        "lambda_expression",
        "ternary_expression",
        "unary_expression",
        "update_expression",
        "array_access",
        "array_creation_expression",
        "class_literal",
        "field_access",
        "identifier",
        "method_invocation",
        "method_reference",
        "object_creation_expression",
        "parenthesized_expression",
        "template_expression",
        "this",
        "binary_integer_literal",
        "character_literal",
        "decimal_floating_point_literal",
        "decimal_integer_literal",
        "false",
        "hex_floating_point_literal",
        "hex_integer_literal",
        "null_literal",
        "octal_integer_literal",
        "string_literal",
        "true",
    }
)
# What the own-`return` scan does not enter: an expression (a lambda included) and a type
# body, whose `return` statements belong to methods of their own
_NOT_OWN = _EXPRESSION_TYPES | {"class_body", "interface_body", "enum_body", "annotation_type_body"}
# What one call of a read chain reads: a route predicate (its first argument); a
# nest predicate and a routes argument; a prefix and a routes argument; a routes argument; a
# builder verb's path
_ROUTE, _NEST, _PATH, _ADD, _VERB = "route", "nest", "path", "add", "verb"
# The counting `route` and `nest` calls a read chain is rooted at, by argument count;
# `route()` starts a builder and reads nothing itself
_ROOTS: dict[tuple[str, int], str | None] = {
    ("route", 0): None,
    ("route", 2): _ROUTE,
    ("nest", 2): _NEST,
}
# The RouterFunction and RouterFunctions.Builder calls a read chain reads, by argument count
_LINKS: dict[tuple[str, int], str] = {
    ("andRoute", 2): _ROUTE,
    ("route", 2): _ROUTE,
    ("andNest", 2): _NEST,
    ("nest", 2): _NEST,
    ("path", 2): _PATH,
    ("and", 1): _ADD,
    ("andOther", 1): _ADD,
    ("add", 1): _ADD,
    **{(verb, n): _VERB for verb in _HTTP_VERBS for n in (2, 3)},
}
# The nodes whose `identifier` children a method declares besides its `name` fields: the
# parameters of a lambda written without types, and pattern variables
_DECLARING = frozenset({"inferred_parameters", "type_pattern", "record_pattern_component"})
# The walk's stack entries: a flow position; a routes argument, which may also be a builder
# lambda; an expression statement of a builder lambda; one call of a read chain; a route
# predicate
_FLOW, _ROUTES, _BUILDER, _LINK, _PREDICATE = "flow", "routes", "builder", "link", "predicate"


@dataclass(frozen=True)
class _Controller:
    """A class whose methods one framework reads: the class's scope, its route prefixes as
    written and tidied (none when one is not read), and the `method=` verbs of a Spring
    class's `@RequestMapping`, which its methods' mappings union with."""

    framework: tuple[str, ...]
    scope: TypeScope
    prefixes: list[str]
    verbs: list[str]


class _JavaRoutes:
    def __init__(self, source: bytes, imported: dict[tuple[str, ...], bool]) -> None:
        self.source = source
        # each framework whose package the file names → whether the file imports it
        self.imported = imported
        self.out = RouteFacets()
        # the functional roots, each with its class's scope, in source order
        self.roots: list[tuple[Any, TypeScope]] = []

    def run(self, root: Any) -> None:
        # (a declaration, the scope of the type around it, the controllers of the class
        # whose body holds it)
        stack: list[tuple[Any, TypeScope | None, list[_Controller]]] = [
            (kid, None, []) for kid in reversed(root.named_children)
        ]
        while stack and not self.out.full:
            node, outer, controllers = stack.pop()
            if node.type == "method_declaration":
                for controller in controllers:
                    self._method(node, controller)
                continue
            if node.type not in _CLASS_LIKE:
                continue
            if (
                outer is not None
                and node.type == "class_declaration"
                and "static" not in modifier_keywords(node)
            ):
                continue  # an inner class, never a bean of its own
            scope = type_scope(node, self.source, outer)
            read: list[_Controller] = []
            if node.type == "class_declaration" and _concrete(node):
                read = self._controllers(node, scope)
                if SPRING_FUNCTIONAL in self.imported and not _extends(scope):
                    self.roots += [(m, scope) for m in _roots(node, self.source)]
            stack.extend((kid, scope, read) for kid in reversed(body_members(node)))

    def _counts(self, annotation: Annotation, framework: tuple[str, ...]) -> bool:
        """Whether an annotation is the framework's: imported, or written with its package."""
        if annotation.written == annotation.name:
            return self.imported[framework]
        return annotation.written.startswith(tuple(p + "." for p in framework))

    def _own(
        self, anns: list[Annotation], name: str, framework: tuple[str, ...]
    ) -> Annotation | None:
        return next((a for a in anns if a.name == name and self._counts(a, framework)), None)

    def _controllers(self, decl: Any, scope: TypeScope) -> list[_Controller]:
        """The frameworks that read the methods of a concrete, non-generic class: each one
        whose class annotation it carries."""
        anns = annotations_of(decl, self.source)
        out: list[_Controller] = []
        if SPRING_WEB in self.imported:
            simple = {a.name for a in anns}
            own = self._own(anns, "RequestMapping", SPRING_WEB)
            if (
                simple & _SPRING_STEREOTYPES
                and not simple & _SPRING_DATA_REST
                and (
                    own is not None
                    or not (scope.inherits or simple - _SPRING_PLAIN_CLASS_ANNOTATIONS)
                )
            ):
                out.append(self._controller(SPRING_WEB, own, scope))
        for framework, name in ((JAX_RS, "Path"), (MICRONAUT, "Controller")):
            if framework in self.imported and (own := self._own(anns, name, framework)):
                out.append(self._controller(framework, own, scope))
        return out

    def _controller(
        self, framework: tuple[str, ...], mapping: Annotation | None, scope: TypeScope
    ) -> _Controller:
        """The class as `framework` reads it under its route-prefix annotation `mapping`
        (None for a Spring class without one)."""
        keys, default = _PREFIXES[framework]
        found = (
            _element_strings(mapping, keys, self.source, scope, header=True)
            if mapping is not None
            else []
        ) or default
        verbs = (
            names(mapping.elements["method"], self.source)
            if mapping is not None and "method" in mapping.elements
            else []
        )
        return _Controller(
            framework=framework,
            scope=scope,
            prefixes=[] if None in found else _tidy(found, framework),
            verbs=verbs,
        )

    def _method(self, decl: Any, controller: _Controller) -> None:
        framework, source = controller.framework, self.source
        anns = [a for a in annotations_of(decl, source) if self._counts(a, framework)]
        if framework == SPRING_WEB:
            for a in anns:
                if a.name in _SPRING_VERBS:
                    verbs = [_SPRING_VERBS[a.name]]
                elif a.name == "RequestMapping":
                    verbs = names(a.elements["method"], source) if "method" in a.elements else []
                else:
                    continue
                verbs = list(dict.fromkeys([*verbs, *controller.verbs]))
                if _HTTP_VERBS.issuperset(verbs):
                    paths = _element_strings(a, ("value", "path"), source, controller.scope) or [""]
                    self._add(verbs or ["ANY"], controller, paths, a.line)
        elif framework == JAX_RS:
            path = next((a for a in anns if a.name == "Path"), None)
            paths = (
                [""]
                if path is None
                else _element_strings(path, ("value",), source, controller.scope)
            )
            for a in anns:
                if a.name in _HTTP_VERBS:
                    self._add([a.name], controller, paths, a.line)
        else:
            for a in anns:
                if a.name in _MICRONAUT_VERBS:
                    paths = _element_strings(
                        a, ("value", "uri", "uris"), source, controller.scope
                    ) or ["/"]
                    self._add([_MICRONAUT_VERBS[a.name]], controller, paths, a.line)

    def _add(
        self, verbs: list[str], controller: _Controller, paths: list[str | None], line: int
    ) -> None:
        """One route per verb × class prefix × method path, a path not read skipped."""
        kept = _tidy(paths, controller.framework)
        for verb in self.out.each(verbs):
            for prefix in self.out.each(controller.prefixes):
                for path in self.out.each(kept):
                    self.out.add(verb, route_join(prefix, path), line, 1.0)


def _element_strings(
    annotation: Annotation,
    keys: tuple[str, ...],
    source: bytes,
    scope: TypeScope,
    *,
    header: bool = False,
) -> list[str | None]:
    """The strings of an annotation's elements named `keys`, in that order; [] when it has
    none of them."""
    return [
        s
        for key in keys
        if key in annotation.elements
        for s in strings(annotation.elements[key], source, scope, header=header)
    ]


def _tidy(paths: list[str | None], framework: tuple[str, ...]) -> list[str]:
    """The paths that are read and hold no `${…}` placeholder, whitespace dropped; Micronaut's
    with their query and fragment expansions dropped, `{/x}` written `/{x}` and `{+x}`
    written `{x}`."""
    out: list[str] = []
    for path in paths:
        if path is None or "${" in path:
            continue
        path = "".join(path.split())
        if framework == MICRONAUT:
            path = _RFC6570_DROP.sub("", path).replace("{/", "/{").replace("{+", "{")
        out.append(path)
    return out


def _concrete(decl: Any) -> bool:
    """Whether a class is neither `abstract` nor generic: only such a class is read."""
    return (
        "abstract" not in modifier_keywords(decl)
        and decl.child_by_field_name("type_parameters") is None
    )


def _extends(scope: TypeScope | None) -> bool:
    """Whether a type or one enclosing it extends a class: a member the superclass declares
    in another file (a method, a member type, a `@Bean` method) can hide a static import or
    a DSL class's name, or share a root's bean name. A default method or a member type of an
    implemented interface can too and is not checked, a stated limit: `WebFluxConfigurer`
    and `WebMvcConfigurer`, which configuration classes often implement, declare none."""
    while scope is not None:
        if scope.extends:
            return True
        scope = scope.outer
    return False


def _roots(decl: Any, source: bytes) -> list[Any]:
    """The methods of a configuration class that Spring runs as `RouterFunction` beans: each
    `@Bean` method that declares a `RouterFunction` return type, has a body and has a name
    the class declares once (Spring makes one bean of a name from one of its methods)."""
    if not {a.name for a in annotations_of(decl, source)} & _SPRING_CONFIGURATIONS:
        return []
    methods = [m for m in body_members(decl) if m.type == "method_declaration"]
    declared = Counter(_name(m, source) for m in methods)
    return [
        m
        for m in methods
        if declared[_name(m, source)] == 1
        and (kind := m.child_by_field_name("type")) is not None
        and node_text(kind, source).split("<", 1)[0].rsplit(".", 1)[-1].strip() == "RouterFunction"
        and m.child_by_field_name("body") is not None
        and any(a.name == "Bean" for a in annotations_of(m, source))
    ]


def _name(node: Any, source: bytes) -> str:
    name = node.child_by_field_name("name")
    return node_text(name, source) if name is not None else ""


def _arguments(call: Any) -> list[Any]:
    args = call.child_by_field_name("arguments")
    return named_values(args) if args is not None else []


def _unparen(node: Any) -> Any:
    while node.type == "parenthesized_expression" and (inner := named_values(node)):
        node = inner[0]
    return node


def _popping(stack: list[Any]) -> Iterator[Any]:
    while stack:
        yield stack.pop()


def _declared(method: Any, source: bytes) -> frozenset[str]:
    """Every name a method declares anywhere in it: its parameters, its locals, the
    parameters of its lambdas, its pattern variables, and the fields and parameters of the
    classes in its body. Each hides a constant of that name from an argument read there."""
    out: set[str] = set()
    stack = [method]
    while stack:
        node = stack.pop()
        if node.type in _DECLARING:
            out.update(node_text(c, source) for c in node.named_children if c.type == "identifier")
        elif node.type == "lambda_expression":
            params = node.child_by_field_name("parameters")
            if params is not None and params.type == "identifier":
                out.add(node_text(params, source))
        elif node.type != "method_invocation":
            name = node.child_by_field_name("name")
            if name is not None and name.type == "identifier":
                out.add(node_text(name, source))
        stack.extend(node.named_children)
    return frozenset(out)


def _lambda_parameters(node: Any, source: bytes) -> list[str] | None:
    """The names of a lambda's parameters; None for a shape the walk does not read."""
    params = node.child_by_field_name("parameters")
    if params is None:
        return None
    if params.type == "identifier":
        return [node_text(params, source)]
    if params.type == "inferred_parameters":
        return [node_text(c, source) for c in params.named_children if c.type == "identifier"]
    out = []
    for param in params.named_children if params.type == "formal_parameters" else ():
        if (name := param.child_by_field_name("name")) is None:
            return None
        out.append(node_text(name, source))
    return out


class _Dsl:
    """Which calls of one file count as the functional DSL's. Java finds a method of the
    name in the class, an enclosing class or one they inherit, and a single-static import
    of the name, before an on-demand static import; and a variable or a type of the class's
    name, a member type inherited and a type of the file's own package before an on-demand
    import. So a bare call counts under the static import of its name when no method of the
    file has the name and no single import of another class ends with it; a qualified call
    when the file imports the class by name or the call writes its package, and the file
    declares nothing of the class's name. The walk reads no class that extends a class or
    sits in one that does (`_extends`)."""

    def __init__(self, pf: ParsedFile, imports: list[str]) -> None:
        self.source = pf.source
        texts = set(imports)
        spring = tuple(f"{p}." for p in SPRING_FUNCTIONAL)
        hidden = {s.name for s in pf.symbols if s.kind == KIND_FUNCTION}  # methods anywhere
        hidden |= {i.rsplit(".", 1)[-1] for i in imports if not i.startswith(spring)}
        self.bare = frozenset(
            name
            for name, cls in _DSL_FUNCTIONS.items()
            if name not in hidden
            and any(f"{p}.{cls}.{n}" in texts for p in SPRING_FUNCTIONAL for n in ("*", name))
        )
        declared = {
            m[1].decode()
            for m in _DSL_CLASS_WORD_RE.finditer(pf.source)
            if not _a_use(pf.source, m)
        }
        # a qualifier as written → the DSL class it names
        self.qualifiers: dict[str, str] = {}
        for cls in (_ROUTER_FUNCTIONS, _REQUEST_PREDICATES):
            if cls in declared:
                continue
            for p in SPRING_FUNCTIONAL:
                self.qualifiers[f"{p}.{cls}"] = cls
                if f"{p}.{cls}" in texts:
                    self.qualifiers[cls] = cls

    def function(self, call: Any) -> str:
        """The DSL function a `method_invocation` calls when it counts, else ''."""
        name = _name(call, self.source)
        cls = _DSL_FUNCTIONS.get(name)
        if cls is None:
            return ""
        qualifier = call.child_by_field_name("object")
        if qualifier is None:
            return name if name in self.bare else ""
        return name if self.qualifiers.get(node_text(qualifier, self.source)) == cls else ""


def _a_use(source: bytes, match: re.Match[bytes]) -> bool:
    """Whether a DSL class name is used rather than declared: followed by `.`, or ending a
    single-type import (`….RequestPredicates;`)."""
    after = source[match.end() : match.end() + 1]
    return after == b"." or (after == b";" and source[match.start() - 1 : match.start()] == b".")


class _RouterWalk:
    """The functional routes of a file's roots: per root, the own-`return` scan, then the
    read chains from its one returned expression, one step per entry popped from the stack,
    the step bound shared with the annotation walk through `out.each`. Each facet waits in
    `kept` until every root is walked, and a cut walk gives none."""

    def __init__(self, dsl: _Dsl, out: RouteFacets) -> None:
        self.dsl = dsl
        self.source = dsl.source
        self.out = out
        # (the byte of the verb's name, the verb, the path, the line)
        self.kept: list[tuple[int, str, str, int]] = []
        self.scope: TypeScope | None = None
        self.shadowed: frozenset[str] = frozenset()

    def read(self, roots: list[tuple[Any, TypeScope]]) -> None:
        for method, scope in roots:
            self._root(method, scope)
        if self.out.full:
            return  # a cut walk may have left out a `return` or a link: no functional route
        for _byte, verb, path, line in sorted(self.kept, key=lambda k: k[0]):
            self.out.add(verb, path, line, FUNCTIONAL_CONFIDENCE)

    def _root(self, method: Any, scope: TypeScope) -> None:
        flow = self._returned(method.child_by_field_name("body"))
        if flow is None:
            return
        self.scope, self.shadowed = scope, _declared(method, self.source)
        stack: list[tuple[str, Any, str, str]] = [(_FLOW, flow, "", "")]
        for kind, node, prefix, extra in self.out.each(_popping(stack)):
            if kind == _LINK:
                self._link(node, prefix, extra, stack)
            elif kind == _PREDICATE:
                self._route_predicate(node, prefix)
            else:
                self._flow(kind, node, prefix, extra, stack)

    def _returned(self, block: Any) -> Any:
        """The expression of a block's one own `return` statement; None when the
        own-`return` scan finds none or two. It enters every node but an expression other
        than `switch_expression` and a type body, so it reaches a `return` in any
        statement, and the count proves no other exists only on a tree without errors."""
        found: list[Any] = []
        stack = [block]
        for node in self.out.each(_popping(stack)):
            for kid in node.named_children:
                if kid.type == "return_statement":
                    found.append(kid)
                elif kid.type not in _NOT_OWN:
                    stack.append(kid)
            if len(found) > 1:
                return None
        value = named_values(found[0]) if found else []
        return value[0] if value else None

    def _flow(
        self, kind: str, node: Any, prefix: str, param: str, stack: list[tuple[str, Any, str, str]]
    ) -> None:
        """A flow position, a routes argument (which may be a builder lambda) or a builder
        lambda's statement (rooted at `param`): its links, when it is a read chain."""
        node = _unparen(node)
        if node.type == "lambda_expression":
            if kind == _ROUTES:
                self._lambda(node, prefix, stack)
            return
        for role, call in reversed(self._chain(node, param)):
            stack.append((_LINK, call, prefix, role))

    def _chain(self, node: Any, param: str) -> list[tuple[str, Any]]:
        """The calls of a read chain with what each reads, innermost first; [] for anything
        else. Its root is a counting `route` or `nest` call, or, in a builder lambda, the
        lambda's parameter; every other call is a counting link or keeps the path."""
        calls = []
        base = node
        while base is not None and base.type == "method_invocation":
            calls.append(base)
            base = base.child_by_field_name("object")
        if not calls:
            return []
        calls.reverse()
        links: list[tuple[str, Any]] = []
        if param:
            if base is None or base.type != "identifier" or node_text(base, self.source) != param:
                return []
        else:
            root = calls.pop(0)
            key = (self.dsl.function(root), len(_arguments(root)))
            if key not in _ROOTS:
                return []
            if (role := _ROOTS[key]) is not None:
                links.append((role, root))
        for call in calls:
            name = _name(call, self.source)
            if (role := _LINKS.get((name, len(_arguments(call))))) is not None:
                links.append((role, call))
            elif name not in _PATH_KEEPING:
                return []
        return links

    def _link(
        self, call: Any, prefix: str, role: str, stack: list[tuple[str, Any, str, str]]
    ) -> None:
        args = _arguments(call)
        if role == _ROUTE:
            stack.append((_PREDICATE, args[0], prefix, ""))
        elif role == _VERB:
            self._verb(call, args[0], prefix)
        elif role == _ADD:
            stack.append((_ROUTES, args[0], prefix, ""))
        else:
            if role == _NEST:
                pushed = self._nested(args[0], prefix)
            else:  # a builder's `.path("/p", …)`
                one = self._one(args[0])
                pushed = None if one is None else route_join(prefix, one)
            if pushed is not None:  # else blocked: nothing under it is read
                stack.append((_ROUTES, args[1], pushed, ""))

    def _lambda(self, node: Any, prefix: str, stack: list[tuple[str, Any, str, str]]) -> None:
        """A lambda in a routes argument: with no parameter, a flow position of its own (its
        expression, or its block's one own `return`); with one, a builder whose own
        parameter roots the chains of its expression or of its block's expression
        statements, unless the body assigns to the parameter."""
        params = _lambda_parameters(node, self.source)
        body = node.child_by_field_name("body")
        if params is None or body is None:
            return
        if not params:
            flow = body if body.type != "block" else self._returned(body)
            if flow is not None:
                stack.append((_FLOW, flow, prefix, ""))
        elif len(params) == 1 and not self._assigns(body, params[0]):
            statements = (
                [body]
                if body.type != "block"
                else [
                    value[0]
                    for s in body.named_children
                    if s.type == "expression_statement" and (value := named_values(s))
                ]
            )
            stack += [(_BUILDER, s, prefix, params[0]) for s in reversed(statements)]

    def _assigns(self, body: Any, param: str) -> bool:
        stack = [body]
        for node in self.out.each(_popping(stack)):
            if node.type == "assignment_expression":
                left = node.child_by_field_name("left")
                if left is not None and node_text(left, self.source) == param:
                    return True
            stack.extend(node.named_children)
        return False

    def _route_predicate(self, node: Any, prefix: str) -> None:
        """A verb call that is a route's predicate, itself or under `.and(…)`, gives its
        routes; a verb anywhere else in it (under `or`, `negate()`) gives none."""
        node = _unparen(node)
        while (
            node.type == "method_invocation"
            and _name(node, self.source) == "and"
            and len(_arguments(node)) == 1
            and (receiver := node.child_by_field_name("object")) is not None
        ):
            node = _unparen(receiver)
        if node.type == "method_invocation" and self.dsl.function(node) in _HTTP_VERBS:
            args = _arguments(node)
            if len(args) == 1:
                self._verb(node, args[0], prefix)

    def _nested(self, predicate: Any, prefix: str) -> str | None:
        """The prefix a nest predicate pushes: `path(p)` adds `p`, a plain predicate keeps
        the prefix; None (blocked) for anything else."""
        node = _unparen(predicate)
        if node.type == "method_invocation" and self.dsl.function(node) == "path":
            args = _arguments(node)
            one = self._one(args[0]) if len(args) == 1 else None
            return None if one is None else route_join(prefix, one)
        return prefix if self._plain(node) else None

    def _plain(self, node: Any) -> bool:
        """Whether a predicate never tests the path: counting `_PLAIN_PREDICATES` calls
        combined by `and`, `or` and `negate()`."""
        stack = [node]
        while stack:
            node = _unparen(stack.pop())
            if node.type != "method_invocation":
                return False
            name, args = _name(node, self.source), _arguments(node)
            receiver = node.child_by_field_name("object")
            if name in _PLAIN_PREDICATES and self.dsl.function(node) == name:
                continue
            if receiver is not None and name in ("and", "or") and len(args) == 1:
                stack += [receiver, args[0]]
            elif receiver is not None and name == "negate" and not args:
                stack.append(receiver)
            else:
                return False
        return True

    def _strings(self, node: Any) -> list[str | None]:
        return strings(node, self.source, self.scope, shadowed=self.shadowed)

    def _one(self, node: Any) -> str | None:
        """The one path an argument reads to; None for none, several or one not read."""
        read = self._strings(node)
        kept = _tidy(read, SPRING_FUNCTIONAL)
        return kept[0] if len(read) == 1 and kept else None

    def _verb(self, call: Any, path: Any, prefix: str) -> None:
        name = call.child_by_field_name("name")
        verb, line = node_text(name, self.source), name.start_point[0] + 1
        for s in _tidy(self._strings(path), SPRING_FUNCTIONAL):
            self.kept.append((name.start_byte, verb, route_join(prefix, s), line))


def route_facets(pf: ParsedFile) -> list[Facet]:
    """The `http_route` facets of one Java file (`RouteFacets`): the annotation routes in
    source order, then the functional routes in source order. A file whose tree has an
    error gives none: a recovered tree cannot show that a clause or a statement is absent."""
    if pf.tree is None or pf.tree.root_node.has_error:
        return []
    named = [f for f in _FRAMEWORKS if any(p.encode() in pf.source for p in f)]
    if not named:
        return []
    imports = java_imports(pf)
    walk = _JavaRoutes(pf.source, {f: imports_any(imports, f) for f in named})
    walk.run(pf.tree.root_node)
    if walk.roots:
        _RouterWalk(_Dsl(pf, imports), walk.out).read(walk.roots)
    return walk.out.facets


def may_have_routes(pf: ParsedFile) -> bool:
    """Whether this reader decides the file's routes: its tree has an error, or its source
    names a package of `SPRING_WEB`, `JAX_RS`, `MICRONAUT` or `SPRING_FUNCTIONAL`. Such a
    file rides the facet stage, so a re-read that gives no route tombstones the routes of
    its last read."""
    if pf.tree is not None and pf.tree.root_node.has_error:
        return True
    return any(p.encode() in pf.source for f in _FRAMEWORKS for p in f)


__all__ = [
    "FUNCTIONAL_CONFIDENCE",
    "JAX_RS",
    "MICRONAUT",
    "SPRING_FUNCTIONAL",
    "SPRING_WEB",
    "may_have_routes",
    "route_facets",
]
