"""Declarative HTTP client interfaces in Java as `http_call` contract facets: one call per
method mapping, at the mapping annotation's line, with the spellings `contracts.call_names`
gives.

- Spring Cloud OpenFeign: a `@FeignClient` interface's Spring mappings (`@GetMapping` …
  `@RequestMapping`, which with no `method` Feign sends as a GET), under its `path`, after
  its `url` when that is an absolute literal, as absolute paths on the service its name
  finds when it has no `url`, and after an unknown base for any other `url`.
- OpenFeign core: `@RequestLine("GET /users/{id}")` on a method, after an unknown base (the
  client's builder sets it).
- Spring HTTP interface: `@GetExchange` … `@PatchExchange`, or `@HttpExchange(method = "M")`,
  on a method, under the interface's `@HttpExchange` URL, read after an unknown base unless
  absolute.
- MicroProfile REST Client: a `@RegisterRestClient` interface's JAX-RS `@GET` … with their
  `@Path` under the interface's, after its `baseUri` when that is an absolute literal and
  after an unknown base otherwise.
- Micronaut: a `@Client` interface's `@Get` … `@Options`, under its `path`, after its
  `value` when that is an absolute literal and after an unknown base otherwise.

- **Gates.** A file whose tree has a syntax error gives none: the base and prefix rules prove
  that an annotation is absent (no Feign `url` or `path`, no interface `@Path` or
  `@HttpExchange`, no Micronaut `path`), and error recovery can leave an interface's
  annotation in an ERROR node before a clean interface, where no check sees it. Otherwise a
  client is read only in a file whose source names its package, and an annotation counts
  for a framework when the file imports the package or the annotation is written with it
  (`java_annotations.counts`): a Feign method's `@GetMapping` under Spring's web
  annotations, a MicroProfile method's `@GET` and `@Path` under JAX-RS, a Micronaut
  method's `@Get` under Micronaut's HTTP annotations.
- **Interfaces.** Only an interface's methods without a body are read: a client makes no
  request through a `default` or `static` method. An interface that extends another gives
  none, since its supertype, often in another file, can give its methods a base or a prefix
  that is not read; so does a Feign interface that carries `@RequestMapping`, which some
  Feign versions read as a prefix and others refuse.
- **URLs.** The base, the interface's path and the method's path, one `/` between them. A
  path that is not read (`java_annotations.strings`), holds `${` (configuration) or is one
  of several skips its method (the interface's skips every method); only the base may be
  unknown, and the calls are then `^M /p`. A verb outside `contracts.METHODS` states no
  call.

A file states at most `contracts.MAX_FACETS_PER_FILE` of these facts. Pure over the parse;
`http_calls.java_calls` reads the same file's receiver calls from its text.
"""

from __future__ import annotations

from collections.abc import Iterator
from itertools import islice
from typing import Any

from server.code.domain.contracts import HOLE, MAX_FACETS_PER_FILE
from server.code.domain.extract.http_calls import _JAVA_ABSOLUTE_RE, _after_base, _java_facets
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
from server.code.domain.extract.java_routes import JAX_RS, MICRONAUT, SPRING_WEB, mappings, tidy
from server.code.domain.extract.lang_java import java_imports
from server.code.domain.extract.lang_sql_model import Facet
from server.code.domain.extract.treesitter import ParsedFile

FEIGN: tuple[str, ...] = ("org.springframework.cloud.openfeign",)
FEIGN_CORE: tuple[str, ...] = ("feign",)
HTTP_EXCHANGE: tuple[str, ...] = ("org.springframework.web.service.annotation",)
MP_REST_CLIENT: tuple[str, ...] = ("org.eclipse.microprofile.rest.client.inject",)
MICRONAUT_CLIENT: tuple[str, ...] = ("io.micronaut.http.client.annotation",)
_CLIENTS = (FEIGN, FEIGN_CORE, HTTP_EXCHANGE, MP_REST_CLIENT, MICRONAUT_CLIENT)

_EXCHANGE_VERBS = {
    "GetExchange": "GET",
    "PostExchange": "POST",
    "PutExchange": "PUT",
    "DeleteExchange": "DELETE",
    "PatchExchange": "PATCH",
}
# The declarations whose bodies are walked for member interfaces; a method body is not
_TYPES = frozenset(
    {"class_declaration", "interface_declaration", "enum_declaration", "record_declaration"}
)


def _absolute(values: list[str | None]) -> str | None:
    """The one absolute URL literal a base element spells, else None."""
    if len(values) != 1 or values[0] is None or "${" in values[0]:
        return None
    return values[0] if _JAVA_ABSOLUTE_RE.match(values[0]) else None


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


def _facts(
    verbs: list[str],
    base: str,
    prefix: str,
    paths: list[str | None],
    line: int,
    framework: tuple[str, ...],
) -> Iterator[Facet]:
    """The calls of one method mapping: each verb × path under `base` and `prefix`; none
    when a path is not read or holds `${`."""
    if any(p is None or "${" in p for p in paths):
        return
    for verb in dict.fromkeys(verbs):
        for path in dict.fromkeys(tidy(paths, framework)):
            yield from _java_facets(verb, _url(base, prefix, path), line)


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
        # each abstract method's annotations
        methods = [
            annotations_of(m, self.source)
            for m in body_members(decl)
            if m.type == "method_declaration" and m.child_by_field_name("body") is None
        ]
        feign = self._own(anns, "FeignClient", FEIGN)
        if feign is not None and not any(a.name == "RequestMapping" for a in anns):
            urls = self._head(feign, scope, "url")
            base = "" if urls in ([], [""]) else _absolute(urls) or HOLE
            prefix = _prefix(self._head(feign, scope, "path"), SPRING_WEB)
            # Feign sends a mapping that names no `method` as a GET
            yield from self._mapped(methods, SPRING_WEB, base, prefix, scope, ("GET",))
        yield from self._request_lines(methods, scope)
        yield from self._exchanges(anns, methods, scope)
        client = self._own(anns, "RegisterRestClient", MP_REST_CLIENT)
        if client is not None:
            path = self._own(anns, "Path", JAX_RS)
            prefix = "" if path is None else _prefix(self._head(path, scope, "value"), JAX_RS)
            base = _absolute(self._head(client, scope, "baseUri")) or HOLE
            yield from self._mapped(methods, JAX_RS, base, prefix, scope)
        client = self._own(anns, "Client", MICRONAUT_CLIENT)
        if client is not None:
            prefix = _prefix(self._head(client, scope, "path"), MICRONAUT)
            base = _absolute(self._head(client, scope, "value", "id")) or HOLE
            yield from self._mapped(methods, MICRONAUT, base, prefix, scope)

    def _mapped(
        self,
        methods: list[list[Annotation]],
        framework: tuple[str, ...],
        base: str,
        prefix: str | None,
        scope: TypeScope,
        default: tuple[str, ...] = (),
    ) -> Iterator[Facet]:
        """The calls of the methods `framework`'s mappings map under `base` and `prefix`
        (none when the prefix is not read), a mapping with no verb taking `default`."""
        if prefix is None:
            return
        for method in methods:
            for verbs, paths, line in mappings(
                self._of(method, framework), framework, self.source, scope
            ):
                yield from _facts(verbs or [*default], base, prefix, paths, line, framework)

    def _request_lines(self, methods: list[list[Annotation]], scope: TypeScope) -> Iterator[Facet]:
        """OpenFeign core's `@RequestLine("M /p")` methods, after the base the client's
        builder sets."""
        for method in methods:
            for a in self._of(method, FEIGN_CORE):
                if a.name != "RequestLine":
                    continue
                lines = element_strings(a, ("value",), self.source, scope)
                if len(lines) == 1 and lines[0] is not None:
                    verb, _, path = lines[0].strip().partition(" ")
                    yield from _facts([verb], HOLE, "", [path], a.line, FEIGN_CORE)

    def _exchanges(
        self, anns: list[Annotation], methods: list[list[Annotation]], scope: TypeScope
    ) -> Iterator[Facet]:
        """A Spring HTTP interface's calls: the interface's `@HttpExchange` URL is the base,
        read after an unknown one unless absolute."""
        marker = self._own(anns, "HttpExchange", HTTP_EXCHANGE)
        urls = [] if marker is None else self._head(marker, scope, "value", "url")
        base = _after_base(urls[0]) if len(urls) == 1 and urls[0] is not None else HOLE
        for method in methods:
            for a in self._of(method, HTTP_EXCHANGE):
                if a.name in _EXCHANGE_VERBS:
                    verbs = [_EXCHANGE_VERBS[a.name]]
                elif a.name == "HttpExchange":
                    verbs = [v or "" for v in element_strings(a, ("method",), self.source, scope)]
                else:
                    continue
                paths = element_strings(a, ("value", "url"), self.source, scope) or [""]
                yield from _facts(verbs, base, "", paths, a.line, HTTP_EXCHANGE)


def client_calls(pf: ParsedFile) -> list[Facet]:
    """`http_call` facts of the declarative HTTP client interfaces in one Java file: one
    call per method mapping, at the mapping annotation's line. A file whose tree has an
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
    "HTTP_EXCHANGE",
    "MICRONAUT_CLIENT",
    "MP_REST_CLIENT",
    "client_calls",
]
