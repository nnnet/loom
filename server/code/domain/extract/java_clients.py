"""Declarative HTTP client interfaces in Java as `http_call` contract facets: at most one
call per method, at its mapping annotation's line, with the spellings `contracts.call_names`
gives.

- Spring Cloud OpenFeign: a `@FeignClient` interface's Spring mappings (`@GetMapping` …
  `@RequestMapping`, which with no `method` Feign sends as a GET), under its `path`, after
  its `url` when that is an absolute literal, as absolute paths on the service its name
  finds when it has no `url`, and after an unknown base for any other `url`.
- OpenFeign core: `@RequestLine("GET /users/{id}")` on a method, after an unknown base (the
  client's builder sets it).
- MicroProfile REST Client: a `@RegisterRestClient` interface's JAX-RS `@GET` … with their
  `@Path` under the interface's, after its `baseUri` when that is an absolute literal and
  after an unknown base otherwise.
- Micronaut: a `@Client` interface's `@Get` … `@Options`, under its `path`, after its
  `value` or `id` when that is an absolute literal and after an unknown base otherwise.

A Spring HTTP interface (`@HttpExchange`, `@GetExchange` …) is not read: a controller can
implement one to serve its API, and nothing in the interface's file tells that from a
client.

- **Gates.** A file whose tree has a syntax error gives none: the base and prefix rules prove
  that an annotation is absent (no Feign `url` or `path`, no interface `@Path`, no
  Micronaut `path`), and error recovery can leave an interface's annotation in an ERROR
  node before a clean interface, where no check sees it. Otherwise a client is read only in
  a file whose source names its package, and an annotation counts for a framework when the
  file imports the package or the annotation is written with it (`java_annotations.counts`):
  a Feign method's `@GetMapping` under Spring's web annotations, a MicroProfile method's
  `@GET` and `@Path` under JAX-RS, a Micronaut method's `@Get` under Micronaut's HTTP
  annotations.
- **Interfaces.** Only an interface's methods without a body are read: a client makes no
  request through a `default` or `static` method. An interface that extends another gives
  none, since its supertype, often in another file, can give its methods a base or a prefix
  that is not read; so does a Feign interface that carries `@RequestMapping`, which some
  Feign versions read as a prefix and others refuse.
- **URLs.** The base, the interface's path and the method's path, one `/` between them.
  Only the base may be unknown, and the calls are then `^M /p`. A path that is not read
  (`java_annotations.strings`), holds `${` (configuration) or is one of several skips its
  method (the interface's skips every method): one call of a method sends one request, so a
  method with more than one mapping, or whose mapping names more than one verb or path,
  gives none, and Feign refuses such a method. A verb outside `contracts.METHODS` states no
  call.

A file states at most `contracts.MAX_FACETS_PER_FILE` of these facts. Pure over the parse;
`http_calls.java_calls` reads the same file's receiver calls from its text.
"""

from __future__ import annotations

from collections.abc import Iterator
from itertools import islice
from typing import Any, NamedTuple

from server.code.domain.contracts import HOLE, MAX_FACETS_PER_FILE
from server.code.domain.extract.http_calls import JAVA_ABSOLUTE_RE, java_facets
from server.code.domain.extract.java_annotations import (
    Annotation,
    TypeScope,
    annotations_of,
    body_members,
    counts,
    element_strings,
    imports_any,
    type_scope,
)
from server.code.domain.extract.java_routes import (
    JAX_RS,
    MICRONAUT,
    SPRING_WEB,
    Mapping,
    mappings,
    tidy,
)
from server.code.domain.extract.lang_java import java_imports
from server.code.domain.extract.lang_sql_model import Facet
from server.code.domain.extract.treesitter import ParsedFile

FEIGN: tuple[str, ...] = ("org.springframework.cloud.openfeign",)
FEIGN_CORE: tuple[str, ...] = ("feign",)
MP_REST_CLIENT: tuple[str, ...] = ("org.eclipse.microprofile.rest.client.inject",)
MICRONAUT_CLIENT: tuple[str, ...] = ("io.micronaut.http.client.annotation",)
_CLIENTS = (FEIGN, FEIGN_CORE, MP_REST_CLIENT, MICRONAUT_CLIENT)

# The declarations whose bodies are walked for member interfaces; a method body is not
_TYPES = frozenset(
    {"class_declaration", "interface_declaration", "enum_declaration", "record_declaration"}
)


def _absolute(values: list[str | None]) -> str | None:
    """The one absolute URL literal a base element spells, else None."""
    if len(values) != 1 or values[0] is None or "${" in values[0]:
        return None
    return values[0] if JAVA_ABSOLUTE_RE.match(values[0]) else None


def _prefix(values: list[str | None], framework: tuple[str, ...]) -> str | None:
    """The one path an interface's path element spells, tidied ('' without one); None when it
    is not read, holds `${` or is one of several."""
    if not values:
        return ""
    kept = tidy(values, framework)
    return kept[0] if len(values) == 1 and kept else None


def _url(base: str, *paths: str) -> str:
    """`paths` under `base`, one `/` between each part."""
    tail = "/".join(p.strip("/") for p in paths if p.strip("/"))
    return f"{base.rstrip('/')}/{tail}"


def _call(
    verbs: list[str],
    base: str,
    prefix: str,
    paths: list[str | None],
    line: int,
    framework: tuple[str, ...],
) -> list[Facet]:
    """The call of one method mapping under `base` and `prefix`: none unless it names one
    verb and one path, read and holding no `${`."""
    kept = tidy(paths, framework)
    if len(verbs) != 1 or len(paths) != 1 or len(kept) != 1:
        return []
    return java_facets(verbs[0], _url(base, prefix, kept[0]), line)


class _Client(NamedTuple):
    """One client an interface is: the framework of its methods' mappings, its base, the
    interface's path ('' without one, None when it is not read) and the verb of a mapping
    that names none."""

    framework: tuple[str, ...]
    base: str
    prefix: str | None
    default: tuple[str, ...] = ()


class _JavaClients:
    def __init__(self, source: bytes, imported: dict[tuple[str, ...], bool]) -> None:
        self.source = source
        # each framework → whether the file imports one of its packages
        self.imported = imported

    def run(self, root: Any) -> Iterator[Facet]:
        stack: list[tuple[Any, TypeScope | None]] = [
            (kid, None) for kid in reversed(root.named_children)
        ]
        while stack:
            node, outer = stack.pop()
            if node.type not in _TYPES:
                continue
            scope = type_scope(node, self.source, outer)
            if node.type == "interface_declaration" and not scope.inherits:
                yield from self._interface(node, scope)
            stack.extend((kid, scope) for kid in reversed(body_members(node)))

    def _of(self, anns: list[Annotation], framework: tuple[str, ...]) -> list[Annotation]:
        imported = self.imported[framework]
        return [a for a in anns if counts(a, framework, imported)]

    def _own(
        self, anns: list[Annotation], name: str, framework: tuple[str, ...]
    ) -> Annotation | None:
        return next((a for a in self._of(anns, framework) if a.name == name), None)

    def _head(self, annotation: Annotation, scope: TypeScope, *keys: str) -> list[str | None]:
        """The strings of the interface's own annotation's elements named `keys`."""
        return element_strings(annotation, keys, self.source, scope, header=True)

    def _interface(self, decl: Any, scope: TypeScope) -> Iterator[Facet]:
        anns = annotations_of(decl, self.source)
        # OpenFeign core marks only the methods, after the base the client's builder sets
        clients = [_Client(FEIGN_CORE, HOLE, "")]
        feign = self._own(anns, "FeignClient", FEIGN)
        if feign is not None and not any(a.name == "RequestMapping" for a in anns):
            urls = self._head(feign, scope, "url")
            base = "" if urls in ([], [""]) else _absolute(urls) or HOLE
            prefix = _prefix(self._head(feign, scope, "path"), SPRING_WEB)
            # Feign sends a mapping that names no `method` as a GET
            clients.append(_Client(SPRING_WEB, base, prefix, ("GET",)))
        client = self._own(anns, "RegisterRestClient", MP_REST_CLIENT)
        if client is not None:
            path = self._own(anns, "Path", JAX_RS)
            prefix = "" if path is None else _prefix(self._head(path, scope, "value"), JAX_RS)
            base = _absolute(self._head(client, scope, "baseUri")) or HOLE
            clients.append(_Client(JAX_RS, base, prefix))
        client = self._own(anns, "Client", MICRONAUT_CLIENT)
        if client is not None:
            prefix = _prefix(self._head(client, scope, "path"), MICRONAUT)
            base = _absolute(self._head(client, scope, "value", "id")) or HOLE
            clients.append(_Client(MICRONAUT, base, prefix))
        for member in body_members(decl):
            if (
                member.type != "method_declaration"
                or member.child_by_field_name("body") is not None
            ):
                continue  # a client sends no request through a `default` or `static` method
            method = annotations_of(member, self.source)
            found = [(c, m) for c in clients for m in self._mappings(method, c.framework, scope)]
            if len(found) != 1:  # a call of the method sends one request
                continue
            (framework, base, prefix, default), (verbs, paths, line) = found[0]
            if prefix is not None:
                yield from _call(verbs or [*default], base, prefix, paths, line, framework)

    def _mappings(
        self, method: list[Annotation], framework: tuple[str, ...], scope: TypeScope
    ) -> list[Mapping]:
        """`java_routes.mappings` of a method's annotations that count for `framework`, and
        for OpenFeign core its `@RequestLine("M /p")`: the verb before the first space, the
        path after it (None when the line is not read)."""
        anns = self._of(method, framework)
        if framework != FEIGN_CORE:
            return mappings(anns, framework, self.source, scope)
        out: list[Mapping] = []
        for a in anns:
            if a.name == "RequestLine":
                lines = element_strings(a, ("value",), self.source, scope)
                if len(lines) == 1 and lines[0] is not None:
                    verb, _, path = lines[0].strip().partition(" ")
                    out.append(([verb], [path], a.line))
                else:
                    out.append(([], [None], a.line))
        return out


def client_calls(pf: ParsedFile) -> list[Facet]:
    """`http_call` facts of the declarative HTTP client interfaces in one Java file: at
    most one call per method, at its mapping annotation's line. A file whose tree has an
    error gives none: a recovered tree cannot show that an annotation is absent."""
    if pf.tree is None or pf.tree.root_node.has_error:
        return []
    if not any(p.encode() in pf.source for client in _CLIENTS for p in client):
        return []
    imports = java_imports(pf)
    imported = {f: imports_any(imports, f) for f in (*_CLIENTS, SPRING_WEB, JAX_RS, MICRONAUT)}
    return list(
        islice(_JavaClients(pf.source, imported).run(pf.tree.root_node), MAX_FACETS_PER_FILE)
    )


__all__ = [
    "FEIGN",
    "FEIGN_CORE",
    "MICRONAUT_CLIENT",
    "MP_REST_CLIENT",
    "client_calls",
]
