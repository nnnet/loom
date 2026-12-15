"""Spring, JAX-RS and Micronaut annotation routes and Spring functional routes in Java as
`http_route` facets (`java_routes`): the gates (a tree with an error gives no route; a
framework counts only in a file that names its package), the class rule and Spring's class
skips, constants read where Java's scope finds them, the facet on the mapping annotation
inside the handler's span, the functional roots and the return-flow walk with its counting
rules and step bound, the facet ride that lets a re-read tombstone given-up routes, and the
walk's cost."""

from __future__ import annotations

import posixpath
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("tree_sitter_java")

from server.code.app.index.ingest_chunks import _chunks_for
from server.code.app.index.ingest_parse import _facets_ride_symbols, parse_for_ingest
from server.code.domain import contracts
from server.code.domain.extract import java_annotations, lane_tree
from server.code.domain.extract.java_routes import (
    _NOT_OWN,
    _SPRING_PLAIN_CLASS_ANNOTATIONS,
    FUNCTIONAL_CONFIDENCE,
    may_have_routes,
    route_facets,
)
from server.code.domain.extract.lane_tree import MAX_ROUTE_FACETS, MAX_ROUTE_STEPS
from server.code.domain.extract.treesitter import ParsedFile
from tests.code_lanes.corpus import ROOT
from tests.unit.lane_walks import _WALK_N, RATIO, WALKS, walk_cost
from tests.unit.test_contract_facets_ingest import _ingest_one, _IngestStore, _live

WEB = "java/src/main/java/com/acme/web"
PATH = "src/main/java/com/acme/web/A.java"
SPRING = "package com.acme.web;\nimport org.springframework.web.bind.annotation.*;\n"
BROKEN = "class Z { void f() { int x = ; } }\n"


def _pf(src: str, path: str = PATH) -> ParsedFile:
    pf, err = parse_for_ingest(path, src.encode())
    assert pf is not None and not err and pf.lang == "java"
    return pf


def _fixture(name: str) -> str:
    with open(posixpath.join(ROOT, WEB, name), encoding="utf-8") as fh:
        return fh.read()


def _routes(src: str) -> list[tuple[str, int, float]]:
    return [(f.name, f.line, f.confidence) for f in route_facets(_pf(src))]


def _names(src: str) -> list[str]:
    return [f.name for f in route_facets(_pf(src))]


def _broken(src: str) -> ParsedFile:
    """A file whose tree has an error: the row cannot pass on a clean tree."""
    pf = _pf(src)
    assert pf.tree is not None and pf.tree.root_node.has_error
    return pf


def test_the_spring_fixture_reads_its_mappings_under_the_class_prefix() -> None:
    assert _routes(_fixture("UserController.java")) == [
        ("GET /api/users", 11, 1.0),
        ("GET /api/users/{id}", 14, 1.0),  # a class constant, its constraint dropped
        # `value` and `method` arrays: each path under each verb, on the annotation's line
        ("POST /api/users/{id}/disable", 17, 1.0),
        ("POST /api/users/{id}/off", 17, 1.0),
        ("PUT /api/users/{id}/disable", 17, 1.0),
        ("PUT /api/users/{id}/off", 17, 1.0),
        # nothing for `resetUsers`: a `${…}` path is configuration
    ]


def test_jaxrs_resource() -> None:
    """`@Path` under the class's, each `@GET` … a verb; a locator (`@Path` and no verb)
    serves routes that depend on its caller, so none."""
    assert _routes(_fixture("OrderResource.java")) == [
        ("GET /orders/{id}", 10, 1.0),  # `{ id : \\d+ }`: whitespace and constraint dropped
        ("POST /orders", 14, 1.0),
    ]


def test_micronaut_controller() -> None:
    assert _routes(_fixture("BookController.java")) == [
        ("GET /books/{isbn}", 8, 1.0),  # `{?fields}`, a query expansion, dropped
        ("GET /books", 11, 1.0),  # no value: `/`
    ]
    src = (
        "import io.micronaut.http.annotation.*;\n"
        '@Controller\nclass C {\n  @Post(uris = {"/a{/b}", "/c{+d}"}) void m() {}\n}\n'
    )
    assert _routes(src) == [("POST /a/{b}", 4, 1.0), ("POST /c{d}", 4, 1.0)]


def test_spring_verbs_union_with_the_class_and_default_to_any() -> None:
    src = SPRING + (
        '@RestController\n@RequestMapping(path = "/v", method = RequestMethod.GET)\n'
        "class A {\n"
        '  @PostMapping(path = "/p") void p() {}\n'
        '  @RequestMapping("/q") void q() {}\n'
        "}\n"
        '@Controller\nclass B {\n  @RequestMapping("/r") void r() {}\n'
        '  @RequestMapping(value = "/t", method = RequestMethod.TRACE) void t() {}\n'
        '  @RequestMapping(value = "/u", method = VERBS) void u() {}\n}\n'
    )
    assert _names(src) == ["POST /v/p", "GET /v/p", "GET /v/q", "ANY /r"]


def test_interfaces_abstract_and_generic_classes_serve_nothing() -> None:
    src = SPRING + (
        '@FeignClient("users")\ninterface UsersClient {\n'
        '  @GetMapping("/users") String users();\n'
        '  @RestController class Nested { @GetMapping("/n") String n() { return ""; } }\n}\n'
        '@RestController\nabstract class Base { @GetMapping("/b") String b() { return ""; } }\n'
        '@RestController\nclass Generic<T> { @GetMapping("/g") String g() { return ""; } }\n'
    )
    assert _names(src) == []


def test_only_a_class_spring_can_make_a_bean_of_is_read() -> None:
    """A member class is read on its own, without the enclosing class's prefix, and only
    when it is `static`: an inner class is never a bean."""
    src = SPRING + (
        '@RestController\n@RequestMapping("/outer")\nclass Outer {\n'
        '  @RestController static class Nested { @GetMapping("/n") String n() { return ""; } }\n'
        '  @RestController class Inner { @GetMapping("/i") String i() { return ""; } }\n'
        "  void local() {\n"
        '    @RestController class Local { @GetMapping("/l") String l() { return ""; } }\n'
        "  }\n}\n"
        'enum E { X; @RestController static class InEnum { @GetMapping("/e") String e() { return ""; } } }\n'
    )
    assert _names(src) == ["GET /n", "GET /e"]


def test_a_controller_that_may_inherit_its_mapping_is_skipped() -> None:
    def admin(own: str, heritage: str) -> str:
        return (
            SPRING
            + f'@RestController\n{own}class Admin {heritage}{{\n  @GetMapping("/x") void x() {{}}\n}}\n'
        )

    assert _names(admin("", "extends BaseController ")) == []
    assert _names(admin('@RequestMapping("/admin")\n', "extends BaseController ")) == [
        "GET /admin/x"
    ]
    assert _names(admin("", "implements UsersApi ")) == []
    assert _names(admin('@RequestMapping("/c")\n', "implements UsersApi ")) == ["GET /c/x"]


@pytest.mark.parametrize(
    ("head", "want"),
    [
        ("@RestController @ApiV1", []),  # a composed annotation may carry a prefix
        ('@RestController @Slf4j @RequiredArgsConstructor @Tag(name = "b")', ["GET /x"]),
        ("", []),  # no stereotype: it may be the base of a controller
        ('@RequestMapping("/base")', []),
        ("@RepositoryRestController", []),  # Spring Data REST's base path
        ('@BasePathAwareController @RequestMapping("/e")', []),
        # its own mapping and a stereotype: only Spring Data REST's skip decides
        ('@RestController @RepositoryRestController @RequestMapping("/e")', []),
        ('@Controller @BasePathAwareController @RequestMapping("/e")', []),
        ('@RestController @ApiV1 @RequestMapping("/f")', ["GET /f/x"]),  # its own mapping wins
    ],
)
def test_a_spring_class_whose_prefix_may_come_from_another_annotation_is_skipped(
    head: str, want: list[str]
) -> None:
    assert _names(SPRING + f'{head}\nclass A {{\n  @GetMapping("/x") void x() {{}}\n}}\n') == want


def test_the_overview_lists_the_plain_class_annotations() -> None:
    """The set is closed, so the page writes it out for a user to check their annotation."""
    page = (Path(__file__).parents[2] / "docs/features/code-index/overview.md").read_text()
    listed = page.split("outside this list", 1)[1].split("each matched by its simple", 1)[0]
    assert set(re.findall(r"`@(\w+)`", listed)) == _SPRING_PLAIN_CLASS_ANNOTATIONS


def test_a_file_without_a_framework_import_serves_nothing() -> None:
    body = '@RestController\nclass A {\n  @GetMapping("/q") void q() {}\n}\n'
    assert _names("package com.acme.web;\n" + body) == []
    qualified = (
        "package com.acme.web;\n"
        "@org.springframework.web.bind.annotation.RestController\nclass A {\n"
        '  @org.springframework.web.bind.annotation.GetMapping("/q") void q() {}\n}\n'
    )
    assert _names(qualified) == ["GET /q"]  # the gate holds through the package's text
    commented = "// built on org.springframework.web.bind.annotation\n" + body
    assert _names(commented) == []
    # a mapping written with another package is not Spring's
    other = SPRING + '@RestController\nclass A {\n  @com.acme.GetMapping("/q") void q() {}\n}\n'
    assert _names(other) == []


def test_a_file_whose_tree_has_an_error_serves_no_route() -> None:
    controller = '@RestController class A { @GetMapping("/x") String x() { return ""; } }\n'
    pf = _broken(SPRING + '<#if v1>@RequestMapping("/v1")</#if>\n' + controller)
    assert pf.tree is not None
    cls = next(c for c in pf.tree.root_node.children if c.type == "class_declaration")
    before = cls.prev_sibling
    # recovery puts the class's mapping in an ERROR node before a clean class: a check on
    # the class's own node would read `GET /x`, which the rendered class may serve at /v1/x
    assert not cls.has_error and before is not None and before.type == "ERROR"
    assert any(c.type == "annotation" for c in before.children)
    assert route_facets(pf) == []
    assert route_facets(_broken(SPRING + controller + BROKEN)) == []
    assert _names(SPRING + controller) == ["GET /x"]


def test_constants_resolve_within_the_file_only() -> None:
    def controller(fields: str, value: str) -> list[str]:
        return _names(
            SPRING
            + f"@RestController\nclass A {{\n  {fields}\n  @GetMapping({value}) void x() {{}}\n}}\n"
        )

    assert controller('static final String BASE = "/api";', 'BASE + "/x"') == ["GET /api/x"]
    assert controller('static final String BASE = "/api";', '(BASE + "/x")') == ["GET /api/x"]
    assert controller("", "Paths.X") == []
    twice = 'static final String BASE = "/a"; static final String BASE = "/b";'
    assert controller(twice, "BASE") == []
    assert controller("static final String A = B; static final String B = A;", "A") == []
    # not a `static final String` with a value: unread
    for field in (
        'private String BASE = "/y";',
        'static String BASE = "/y";',
        "static final String BASE;",
    ):
        assert controller(field, "BASE") == []
    assert controller('static final String BASE = """\n/y""";', "BASE") == []  # a text block


def test_a_constant_chain_past_the_depth_is_unread() -> None:
    def chain(n: int) -> list[str]:
        """`C0 = C1 + "/c"` … `C{n-1} = "/b"`: n constants, `/b` then n - 1 `/c`."""
        links = "".join(f'static final String C{i} = C{i + 1} + "/c"; ' for i in range(n - 1))
        fields = f'{links}static final String C{n - 1} = "/b";'
        return _names(
            SPRING
            + f"@RestController\nclass A {{\n  {fields}\n  @GetMapping(C0) void x() {{}}\n}}\n"
        )

    # each constant spends two of the depth's nodes, its name and its value
    reads = java_annotations.MAX_CONSTANT_DEPTH // 2
    assert chain(reads) == ["GET /b" + "/c" * (reads - 1)]
    assert chain(reads + 1) == []


def test_constants_follow_java_scope() -> None:
    inner_constant = SPRING + (
        "import static com.acme.Paths.BASE;\n"
        '@RestController\nclass UserController {\n  static class Defaults { static final String BASE = "/x"; }\n'
        "  @GetMapping(BASE) void x() {}\n}\n"
    )
    assert _names(inner_constant) == []

    def nested(heritage: str = "", own: str = "") -> str:
        return SPRING + (
            f'class Outer {{\n  static final String BASE = "/x";\n'
            f"  @RestController {own}static class Inner {heritage}{{ @GetMapping(BASE) void x() {{}} }}\n}}\n"
        )

    assert _names(nested()) == ["GET /x"]
    # an inherited `BASE` would shadow the outer one; with no mapping of its own the class is
    # skipped anyway, so it carries one
    assert _names(nested("extends Base ", '@RequestMapping("/i") ')) == []
    implements = SPRING + (
        '@RestController\n@RequestMapping("/c")\nclass A implements Api {\n  @GetMapping(BASE) void x() {}\n}\n'
    )
    assert _names(implements) == []
    own = SPRING + (
        '@RestController\n@RequestMapping("/c")\nclass A extends Base {\n'
        '  static final String BASE = "/x";\n  @GetMapping(BASE) void x() {}\n}\n'
    )
    assert _names(own) == ["GET /c/x"]  # its own declaration hides an inherited one
    # a class's own annotations sit outside its body
    header = SPRING + (
        "@RestController\n@RequestMapping({value})\nclass UserController {{\n"
        '  static final String BASE = "/x";\n  @GetMapping("/y") void y() {{}}\n}}\n'
    )
    assert _names(header.format(value="BASE")) == []
    assert _names(header.format(value="UserController.BASE")) == ["GET /x/y"]


def test_route_line_is_inside_the_handler_span() -> None:
    for name, handlers in (
        ("UserController.java", {"listUsers", "userById", "disableUser"}),
        ("OrderResource.java", {"orderById", "createOrder"}),
        ("BookController.java", {"bookByIsbn", "allBooks"}),
    ):
        pf = _pf(_fixture(name), f"{WEB}/{name}")
        found = set()
        for f in route_facets(pf):
            (handler,) = [
                s.name
                for s in pf.symbols
                if s.kind == "function" and s.start_line <= f.line <= s.end_line
            ]
            found.add(handler)
        assert found == handlers, name


def test_a_java_file_the_route_reader_decides_rides_symbols() -> None:
    def ride(pf: ParsedFile) -> tuple[bool, list[Any]]:
        _chunks, _prefixes, facets = _chunks_for(pf, pf.path, pf.source, 6000)
        assert not any(s.kind == "statement" for s in pf.symbols)  # it runs no SQL
        return _facets_ride_symbols(pf, pf.path, False, facets), facets

    served, facets = ride(
        _pf(SPRING + '@RestController class A { @GetMapping("/x") void x() {} }\n')
    )
    assert served and [f.kind for f in facets] == ["http_route"]
    abstract = SPRING + '@RestController abstract class A { @GetMapping("/x") void x() {} }\n'
    assert ride(_pf(abstract)) == (True, [])
    # a file that names only the functional package and has no root
    assert ride(_pf(_fixture("UserRoutes.java").replace("  @Bean\n", ""))) == (True, [])
    assert ride(_broken(BROKEN))[0]
    clean = _pf("package com.acme.web;\nclass A { void f() {} }\n")
    assert ride(clean) == (False, []) and not may_have_routes(clean)


class _JavaIngestStore(_IngestStore):
    """`_IngestStore` with the read a Java file's import resolution makes."""

    async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
        return set()


# The six live rows of the fixture controller: lines 11, 14 and 17
_LIVE = [
    {**_live(f"{WEB}/UserController.java", f.kind, f.name, line=f.line), "ordinal": f.ordinal}
    for f in route_facets(_pf(_fixture("UserController.java")))
]


@pytest.mark.parametrize(
    ("edit", "moved_span"),
    [
        # three import lines after `package`, one the parser does not read: `listUsers`
        # moves onto the line of the `GET /api/users/{id}` row
        (
            lambda src: src.replace(
                "package com.acme.web;\n",
                "package com.acme.web;\nimport module java.base;\nimport java.util.Map;\nimport java.util.Set;\n",
            ),
            (14, 15),
        ),
        # a clean tree the class rule gives up, its lines unmoved
        (
            lambda src: src.replace(
                "public class UserController", "public abstract class UserController"
            ),
            None,
        ),
    ],
    ids=["syntax-error", "abstract"],
)
async def test_a_controller_whose_routes_are_given_up_tombstones_them(
    edit: Any, moved_span: tuple[int, int] | None
) -> None:
    path = f"{WEB}/UserController.java"
    source = edit(_fixture("UserController.java"))
    pf = _pf(source, path)
    assert route_facets(pf) == [] and _facets_ride_symbols(pf, path, False, [])
    store = _JavaIngestStore(facets={path: [dict(r) for r in _LIVE]})
    await _ingest_one(store, path, source)
    rows = store.written("code_test_facets")
    assert len(rows) == 6 and all(r["tombstoned_at"] is not None for r in rows)
    assert {(r["name"], r["line"]) for r in rows} == {(r["name"], r["line"]) for r in _LIVE}
    gone = {(r["name"], r["ordinal"]) for r in rows}
    still_live = [r for r in _LIVE if (r["name"], r["ordinal"]) not in gone]
    (list_users,) = [s for s in pf.symbols if s.name == "listUsers"]
    span = {"path": path, "qualified_name": list_users.qualified_name, "kind": "function"}
    span |= {"start_line": list_users.start_line, "end_line": list_users.end_line}
    # the stale `GET /api/users/{id}` row would give the moved `listUsers` its key
    if moved_span is not None:
        assert (span["start_line"], span["end_line"]) == moved_span
        assert "GET /api/users/{}" in contracts.target_keys_at([span], _LIVE, [])[0]
    assert contracts.target_keys_at([span], still_live, []) == ([], [], [])


@pytest.mark.parametrize(
    "name", ["java-route-product-class", "java-route-product-constants", "java-route-functional"]
)
def test_route_cost_is_linear(name: str, settings_override: Any) -> None:
    """A class's prefixes times its method's paths, as literals or as constants of the
    class, and functional roots' chains of routes and nested routes, read under a step bound
    above the text's size (`lane_walks._java_router_walk`): the walk (whose parse
    `lane_walks._routes` checks has no error at both sizes, so the timing covers a whole
    walk) fills the file at N and grows linearly to 4N."""
    settings_override(code_parse_timeout_s=600)  # the deadline the walk's parse sets
    walk, text = next((w[1], w[2]) for w in WALKS if w[0] == name)
    routes: Any = walk(text(_WALK_N))
    assert len(routes) == MAX_ROUTE_FACETS
    if name == "java-route-functional":
        assert {f.confidence for f in routes} == {FUNCTIONAL_CONFIDENCE}
    small, big = walk_cost(name, floor=0.1)
    assert big < 0.1 or big < RATIO * small, (small, big)


# Spring functional routes (`java_routes._RouterWalk`): the imports of `UserRoutes.java`
FUNCTIONAL = (
    "package com.acme.web;\n"
    "import static org.springframework.web.reactive.function.server.RequestPredicates.*;\n"
    "import static org.springframework.web.reactive.function.server.RouterFunctions.*;\n"
    "import org.springframework.context.annotation.Bean;\n"
    "import org.springframework.context.annotation.Configuration;\n"
    "import org.springframework.web.reactive.function.server.RouterFunction;\n"
    "import org.springframework.web.reactive.function.server.ServerResponse;\n"
)
# the same file with no static import: `gate[SPRING_FUNCTIONAL]` still holds
NO_STATIC = "".join(line for line in FUNCTIONAL.splitlines(True) if "import static" not in line)
# with `RouterFunctions` and `RequestPredicates` imported by name
QUALIFIED = NO_STATIC + (
    "import org.springframework.web.reactive.function.server.RequestPredicates;\n"
    "import org.springframework.web.reactive.function.server.RouterFunctions;\n"
)
ROUTER = "RouterFunction<ServerResponse>"
GET_U = 'return route(GET("/u"), h::u);'
QUALIFIED_U = 'return RouterFunctions.route(RequestPredicates.GET("/u"), h::u);'
V2 = 'return nest(path("/v2"), route(GET("/users"), h::list).andRoute(POST("/users"), h::create));'
QUALIFIED_V2 = (
    'return RouterFunctions.nest(RequestPredicates.path("/v2"), RouterFunctions.route('
    'RequestPredicates.GET("/users"), h::list).andRoute(RequestPredicates.POST("/users"), '
    "h::create));"
)
BOTH = ["GET /v2/users", "POST /v2/users"]
# a method of the class named like the DSL's `route`
ROUTE_METHOD = (
    f"  {ROUTER} route(RequestPredicate p, HandlerFunction<ServerResponse> f) "
    "{ return RouterFunctions.route(p, f); }\n"
)
USERS_HELPER = f'  {ROUTER} userRoutes() {{ return route(GET("/users"), h::list); }}\n'
SECURED = f"  {ROUTER} secured({ROUTER} r) {{ return r.filter(auth); }}\n"


def _config(
    members: str, *, head: str = "@Configuration", imports: str = FUNCTIONAL, heritage: str = ""
) -> str:
    return f"{imports}{head}\nclass Routes {heritage}{{\n{members}}}\n"


def _bean(body: str, name: str = "r", params: str = "UserHandler h", kind: str = ROUTER) -> str:
    return f"  @Bean {kind} {name}({params}) {{ {body} }}\n"


def _inner(members: str) -> str:
    return f"  @Configuration static class Inner {{\n{members}  }}\n"


def _clean(src: str) -> list[str]:
    """The routes of a file whose tree has no error, so a row that reads none does so by
    its rule and not by the syntax-error gate."""
    pf = _pf(src)
    assert pf.tree is not None and not pf.tree.root_node.has_error, src
    return [f.name for f in route_facets(pf)]


def test_spring_functional_routes() -> None:
    fixture = _fixture("UserRoutes.java")
    assert _routes(fixture) == [("GET /v2/users", 15, 0.9), ("POST /v2/users", 15, 0.9)]
    assert _clean(fixture.replace("  @Bean\n", "")) == []  # no root
    # no bean of its own: it may be the base of a configuration that overrides its methods
    assert _clean(fixture.replace("@Configuration\n", "")) == []
    assert _clean(fixture.replace("@Configuration\n", "@Component\n")) == BOTH
    builder = 'return route().GET("/u", h::u);'  # Spring collects only `RouterFunction` beans
    assert _clean(_config(_bean(builder, kind="RouterFunctions.Builder"))) == []
    elsewhere = V2.replace('path("/v2")', "path(PREFIX_FROM_ELSEWHERE)")
    assert _clean(_config(_bean(elsewhere))) == []


@pytest.mark.parametrize(
    ("src", "want"),
    [
        # a bare call counts only under its static import
        (_config(_bean(V2), imports=NO_STATIC), []),
        (_config(_bean(QUALIFIED_V2), imports=QUALIFIED), BOTH),
        (
            _config(
                _bean(
                    "return org.springframework.web.reactive.function.server.RouterFunctions"
                    ".route(org.springframework.web.reactive.function.server.RequestPredicates"
                    '.GET("/u"), h::u);'
                ),
                imports=NO_STATIC,
            ),
            ["GET /u"],
        ),
        # a class of the file's own package wins over an on-demand import
        (
            _config(
                _bean(QUALIFIED_V2),
                imports=NO_STATIC + "import org.springframework.web.reactive.function.server.*;\n",
            ),
            [],
        ),
        # a nested type, or a variable, of the class's name hides the import
        (
            _config(
                _bean(QUALIFIED_V2)
                + "  static class RequestPredicates { static RequestPredicate path(String p) "
                "{ return org.springframework.web.reactive.function.server.RequestPredicates"
                '.path("/api" + p); } }\n',
                imports=QUALIFIED,
            ),
            [],
        ),
        (
            _config(
                _bean(QUALIFIED_V2) + "  static final Object RequestPredicates = null;\n",
                imports=QUALIFIED,
            ),
            [],
        ),
        # a method of the class, or of an enclosing class, hides the static import
        (_config(_bean(GET_U)), ["GET /u"]),
        (_config(_bean(GET_U) + ROUTE_METHOD), []),
        (_config(_inner(_bean(GET_U)), head=""), ["GET /u"]),
        (_config(_inner(_bean(GET_U)) + ROUTE_METHOD, head=""), []),
        # a class with a superclass holds no root, and one nested in it counts no call
        (_config(_bean(GET_U), heritage="extends BaseRoutes "), []),
        (_config(_bean(QUALIFIED_U), imports=QUALIFIED, heritage="extends BaseRoutes "), []),
        (_config(_inner(_bean(GET_U)), head="", heritage="extends BaseRoutes "), []),
        (
            _config(
                _inner(_bean(QUALIFIED_U)),
                head="",
                imports=QUALIFIED,
                heritage="extends BaseRoutes ",
            ),
            [],
        ),
        # a default `route` of an implemented interface would hide the static import and is
        # not checked, a stated limit: `WebFluxConfigurer` and `WebMvcConfigurer` declare none
        (_config(_bean(GET_U), heritage="implements WebFluxConfigurer "), ["GET /u"]),
        (
            _config(_inner(_bean(GET_U)), head="", heritage="implements WebFluxConfigurer "),
            ["GET /u"],
        ),
        # a single-static import of another class shadows the on-demand Spring one
        (
            _config(
                _bean('return nest(path("/users"), route(GET("/{id}"), h::get));'),
                imports=FUNCTIONAL + "import static com.acme.web.Api.path;\n",
            ),
            [],
        ),
        (_config(_bean(GET_U), imports=FUNCTIONAL + "import static com.acme.web.Api.GET;\n"), []),
        # a method named `path` anywhere in the file stops a bare `path` from counting
        (
            _config(_bean('return nest(path("/v2"), route(GET("/u"), h::u));'))
            + 'class Paths { static RequestPredicate path(String p) { return RequestPredicates.path("/x" + p); } }\n',
            [],
        ),
        (_config(_bean('return nest(path("/v2"), route(GET("/u"), h::u));')), ["GET /v2/u"]),
    ],
)
def test_spring_functional_calls_count_only_where_nothing_hides_the_dsl(
    src: str, want: list[str]
) -> None:
    assert _clean(src) == want


@pytest.mark.parametrize(
    ("body", "members", "want"),
    [
        (
            'return route(GET("/a"), h::a).andNest(path("/x"), route(GET("/b"), h::b));',
            "",
            ["GET /a", "GET /x/b"],
        ),
        ('return route().nest(path("/y"), b -> b.GET("/c", h::c)).build();', "", ["GET /y/c"]),
        ('return route().path("/z", b -> b.GET("/d", h::d)).build();', "", ["GET /z/d"]),
        # a lambda with no parameter has a flow position of its own
        ('return route().path("/s", () -> route(GET("/e"), h::e)).build();', "", ["GET /s/e"]),
        (
            'return route().path("/t", b -> { b.GET("/f", h::f); b.POST("/g", h::g); }).build();',
            "",
            ["GET /t/f", "POST /t/g"],
        ),
        # a statement nested in another statement of the block is not read
        (
            'return route().path("/t", b -> { if (legacy) b.GET("/v1/u", h::u); '
            'b.GET("/f", h::f); }).build();',
            "",
            ["GET /t/f"],
        ),
        # a lambda that assigns to its parameter adds to another builder
        (
            'return route().path("/t", b -> { b = other; b.GET("/u", h::u); }).build();',
            "  RouterFunctions.Builder other;\n",
            [],
        ),
        ('return route(GET("/u"), h::u).filter(auth);', "", ["GET /u"]),
        ('return route().GET("/u", h::u).filter(auth).build();', "", ["GET /u"]),
        (
            'return nest(path("/v2").and(accept(APPLICATION_JSON)), route(GET("/users"), h::list));',
            "",
            [],
        ),
        ('return nest(path("/a").or(path("/b")), route(GET("/u"), h::u));', "", []),
        ('return nest(accept(APPLICATION_JSON), route(GET("/u"), h::u));', "", ["GET /u"]),
        (
            "return nest(accept(APPLICATION_JSON).and(contentType(APPLICATION_JSON)).negate(), "
            'route(GET("/u"), h::u));',
            "",
            ["GET /u"],
        ),
        (
            'RequestPredicate V2 = path("/v2"); return nest(V2, route(GET("/users"), h::list));',
            "",
            [],
        ),
        (
            'return nest(apiV2(), route(GET("/users"), h::list));',
            '  RequestPredicate apiV2() { return path("/v2"); }\n',
            [],
        ),
        ('return nest(GET("/v2"), route(GET("/users"), h::list));', "", []),
        (
            'return nest(apiV2(), route(GET("/users"), h::list));',
            '  RequestPredicate apiV2() { return GET("/v2"); }\n',
            [],
        ),
        ('RequestPredicate p = GET("/u"); return nest(path("/api"), route(p, h::u));', "", []),
        ('return route(GET("/u").or(GET("/v")), h::u);', "", []),
        ('return route(GET("/u").negate(), h::u);', "", []),
        (
            'return route().path("/api", b -> b.GET("/u", accept(APPLICATION_JSON), h::u)).build();',
            "",
            ["GET /api/u"],
        ),
        # a builder held in a local
        (
            'RouterFunctions.Builder b = route(); b.GET("/u", h::u); return b.build();',
            "",
            [],
        ),
        # a name the method declares shadows the constant
        (
            'String BASE = "/y"; return route(GET(BASE), h::u);',
            '  static final String BASE = "/x";\n',
            [],
        ),
        ("return route(GET(BASE), h::u);", '  static final String BASE = "/x";\n', ["GET /x"]),
        # a variable named like the class hides it: `Routes.BASE` reads the variable's field
        (
            "Paths Routes = null; return route(GET(Routes.BASE), h::u);",
            '  static final String BASE = "/x";\n',
            [],
        ),
        (
            "return route(GET(Routes.BASE), h::u);",
            '  static final String BASE = "/x";\n',
            ["GET /x"],
        ),
    ],
)
def test_spring_functional_nest_forms(body: str, members: str, want: list[str]) -> None:
    assert _clean(_config(_bean(body) + members)) == want


def test_an_and_in_a_route_predicate_holds_no_routes() -> None:
    json_only = "  static final RequestPredicate JSON_ONLY = accept(APPLICATION_JSON);\n"
    body = 'return nest(path("/api"), route(GET("/u").and(JSON_ONLY), h::u));'
    assert _clean(_config(_bean(body) + json_only)) == ["GET /api/u"]
    qualified = (
        'return nest(path("/api"), route(RequestPredicates.GET("/u")'
        ".and(RequestPredicates.accept(MediaType.APPLICATION_JSON)), h::u));"
    )
    imports = (
        FUNCTIONAL + "import org.springframework.web.reactive.function.server.RequestPredicates;\n"
    )
    assert _clean(_config(_bean(qualified), imports=imports)) == ["GET /api/u"]


def test_a_field_of_a_nested_configuration_hides_the_outer_constant() -> None:
    inner = "  @Configuration static class Inner {\n    private String BASE;\n"
    src = _config(
        '  static final String BASE = "/x";\n'
        + inner
        + _bean("return route(GET(BASE), h::u);")
        + "  }\n",
        head="",
    )
    assert _clean(src) == []
    assert _clean(src.replace("    private String BASE;\n", "")) == ["GET /x"]


@pytest.mark.parametrize(
    ("members", "want"),
    [
        (_bean('return nest(path("/api"), userRoutes());') + USERS_HELPER, []),
        # routes built in a method of the class that a root calls
        (_bean('return route(GET("/a"), h::a).and(userRoutes());') + USERS_HELPER, ["GET /a"]),
        (USERS_HELPER, []),
        # a bean is served at the root too, and the call in `nest` gives nothing
        (
            _bean('return nest(path("/api"), users());', name="api", params="")
            + _bean('return route(GET("/users"), h::list);', name="users"),
            ["GET /users"],
        ),
        # two `@Bean` methods of one name: Spring makes one bean from one of them
        (
            _bean(GET_U, name="users", params="")
            + _bean('return route(GET("/v"), h::v);', name="users"),
            [],
        ),
        (
            _bean(GET_U, name="users", params="") + f"  {ROUTER} users(int v) {{ return null; }}\n",
            [],
        ),
        # a call of a method of the class roots no read chain
        (
            _bean('return builder().GET("/u", h::u).build();')
            + "  RouterFunctions.Builder builder() { return route(); }\n",
            [],
        ),
        (
            _bean('return builder().GET("/u", h::u).build();')
            + "  RouteDsl builder() { return new RouteDsl(); }\n",
            [],
        ),
    ],
)
def test_spring_functional_routes_follow_no_method_call(members: str, want: list[str]) -> None:
    assert _clean(_config(members)) == want


def test_spring_functional_routes_follow_no_inherited_overload() -> None:
    """`routes("v1")` runs an overload that `ApiRoutes`, a class or an interface of another
    file, declares, which nests the class's `routes()` under `/v1`: Spring serves only
    `/v1/users`."""
    for heritage, own in (
        ("extends ApiRoutes ", "@Override protected"),
        ("implements ApiRoutes ", "public"),
    ):
        overload = (
            _bean('return routes("v1");', name="userApi", params="")
            + f"  {own} {ROUTER} routes() {{ return RouterFunctions.route("
            'RequestPredicates.GET("/users"), h::list); }\n'
        )
        assert _clean(_config(overload, imports=QUALIFIED, heritage=heritage)) == []


@pytest.mark.parametrize(
    ("members", "want"),
    [
        (
            _bean(
                f'{ROUTER} users = route(GET("/users"), h::list); return nest(path("/api"), users);'
            ),
            [],
        ),
        (
            _bean(
                'Consumer<RouterFunctions.Builder> c = b -> b.GET("/users", h::list); '
                'return route().path("/api", c).build();'
            ),
            [],
        ),
        (
            _bean(
                'var b = route(); b.GET("/users", h::list); '
                'return route().nest(path("/api"), () -> b.build()).build();'
            ),
            [],
        ),
        (
            _bean(
                'var b = route(); b.GET("/users", h::list); '
                'return route().nest(path("/api"), b::build).build();'
            ),
            [],
        ),
        (
            _bean(
                'var users = route(GET("/users"), h::list); '
                'return route(GET("/a"), h::a).andNest(path("/api"), users);'
            ),
            ["GET /a"],
        ),
        (_bean('var users = userRoutes(); return nest(path("/api"), users);') + USERS_HELPER, []),
        (
            _bean(
                'Consumer<RouterFunctions.Builder> c = b2 -> b2.GET("/v", h::v); '
                'return route().path("/api", b -> { b.GET("/u", h::u); c.accept(b); }).build();'
            ),
            ["GET /api/u"],
        ),
        (
            _bean(
                f"{ROUTER} users = null; "
                'return nest(path("/api"), route(GET("/a"), h::a).and(users));'
            ),
            ["GET /api/a"],
        ),
        (
            _bean('var users = route(GET("/users"), h::list); return route().add(users).build();'),
            [],
        ),
        (
            _bean(
                'var users = route(GET("/users"), h::list); '
                'return route(GET("/a"), h::a).and(users);'
            ),
            ["GET /a"],
        ),
        (
            _bean(
                'var users = route(GET("/users"), h::list); '
                "return nest(accept(APPLICATION_JSON), users);"
            ),
            [],
        ),
        (
            _bean(
                'var users = route(GET("/users"), h::list); '
                'return nest(path("/api"), secured(users));'
            )
            + SECURED,
            [],
        ),
        (
            _bean('return nest(path("/api"), secured(route(GET("/users"), h::list)));') + SECURED,
            [],
        ),
        # a value wrapped by a helper
        (_bean('return secured(route(GET("/u"), h::u));') + SECURED, []),
        (_bean(f"{ROUTER} users = null; return secured(users);") + SECURED, []),
        (
            _bean('return api(route(GET("/users"), h::list));')
            + f'  {ROUTER} api({ROUTER} x) {{ return nest(path("/api"), x); }}\n',
            [],
        ),
        (
            _bean('return withApi(b -> b.GET("/users", h::list));')
            + f"  {ROUTER} withApi(Consumer<RouterFunctions.Builder> c) "
            '{ return route().path("/api", c).build(); }\n',
            [],
        ),
        # a builder passed as a parameter
        (
            _bean("return users(route());")
            + f'  {ROUTER} users(RouterFunctions.Builder b) {{ return b.GET("/u", h::u).build(); }}\n',
            [],
        ),
        # a field, read back directly, through a getter or through a helper
        (
            f"  {ROUTER} users;\n"
            + _bean('users = route(GET("/users"), h::list); return route(GET("/a"), h::a);', "a")
            + _bean('return nest(path("/api"), users);', "b", ""),
            ["GET /a"],
        ),
        (
            f"  {ROUTER} users;\n"
            + _bean('users = route(GET("/users"), h::list); return route(GET("/a"), h::a);', "a")
            + _bean('return nest(path("/api"), users());', "b", "")
            + f"  {ROUTER} users() {{ return users; }}\n",
            ["GET /a"],
        ),
        (
            f"  {ROUTER} users;\n"
            + _bean('users = route(GET("/users"), h::list); return route(GET("/a"), h::a);', "a")
            + _bean('return nest(path("/api"), wrap());', "b", "")
            + f"  {ROUTER} wrap() {{ return route().add(users).build(); }}\n",
            ["GET /a"],
        ),
        # a field initializer
        (
            f'  Function<{ROUTER}, {ROUTER}> api = r -> nest(path("/api"), r);\n'
            + _bean('return api.apply(route(GET("/u"), h::u));'),
            [],
        ),
        # two `return` statements: in a method a root calls, or in the root itself
        (
            _bean("return users(false);")
            + f'  {ROUTER} users(boolean api) {{ if (api) return nest(path("/api"), '
            'route(GET("/u"), h::u)); return route(GET("/u"), h::u); }\n',
            [],
        ),
        (
            _bean(
                'if (strict) return nest(path("/api"), route(GET("/u"), h::u)); '
                'return route(GET("/u"), h::u);'
            ),
            [],
        ),
        # the own-`return` scan enters a `switch`, a block, try-with-resources, `catch`,
        # `finally` and an enhanced `for`
        (
            _bean(
                'switch (mode) { case "v1": return nest(path("/v1"), route(GET("/u"), h::u)); '
                'default: break; } return route(GET("/u"), h::u);'
            ),
            [],
        ),
        (
            _bean(
                'switch (mode) { case "v1" -> { return nest(path("/v1"), route(GET("/u"), h::u)); } '
                'default -> {} } return route(GET("/u"), h::u);'
            ),
            [],
        ),
        (
            _bean(
                '{ if (legacy) return nest(path("/v1"), route(GET("/u"), h::u)); } '
                'return route(GET("/u"), h::u);'
            ),
            [],
        ),
        (
            _bean(
                'try (var s = scope()) { if (legacy) return nest(path("/v1"), route(GET("/u"), '
                'h::u)); } return route(GET("/u"), h::u);'
            ),
            [],
        ),
        (
            _bean(
                'try { log(); } catch (RuntimeException e) { if (legacy) return nest(path("/v1"), '
                'route(GET("/u"), h::u)); } return route(GET("/u"), h::u);'
            ),
            [],
        ),
        (
            _bean(
                'try { log(); } finally { if (legacy) return nest(path("/v1"), route(GET("/u"), '
                'h::u)); } return route(GET("/u"), h::u);'
            ),
            [],
        ),
        (
            _bean(
                'for (var m : modes) if (m.legacy()) return nest(path("/v1"), route(GET("/u"), '
                'h::u)); return route(GET("/u"), h::u);'
            ),
            [],
        ),
        # a lambda with no parameter gets the same scan
        (
            _bean(
                'return route().path("/s", () -> { if (legacy) return nest(path("/v1"), '
                'route(GET("/u"), h::u)); return route(GET("/u"), h::u); }).build();'
            ),
            [],
        ),
        (
            _bean(
                'return route().path("/s", () -> { log(); return route(GET("/e"), h::e); }).build();'
            ),
            ["GET /s/e"],
        ),
        # one own `return` nested in a statement
        (_bean('try { return route(GET("/u"), h::u); } finally { log(); }'), ["GET /u"]),
        # a value chosen by an expression is no read chain
        (
            _bean(
                'return legacy ? nest(path("/v1"), route(GET("/u"), h::u)) : route(GET("/u"), h::u);'
            ),
            [],
        ),
        (
            _bean(
                'return switch (mode) { case "v1" -> nest(path("/v1"), route(GET("/u"), h::u)); '
                'default -> route(GET("/u"), h::u); };'
            ),
            [],
        ),
        # a method that is no root is never walked
        (
            f'  {ROUTER} wrap({ROUTER} x) {{ return nest(path("/api"), x); }}\n'
            + _bean('return route(GET("/a"), h::a);', "a"),
            ["GET /a"],
        ),
        # a `return` that is not the root's own: a lambda's, an anonymous class's
        (
            _bean(
                f'Supplier<{ROUTER}> s = () -> {{ return route(GET("/x"), h::x); }}; '
                'return route(GET("/a"), h::a);'
            ),
            ["GET /a"],
        ),
        (
            _bean(
                f"Supplier<{ROUTER}> s = new Supplier<{ROUTER}>() {{ public {ROUTER} get() "
                '{ return route(GET("/x"), h::x); } }; return route(GET("/a"), h::a);'
            ),
            ["GET /a"],
        ),
        # ... and a local class's, record's, interface's or enum's
        (
            _bean(
                f'class L {{ {ROUTER} x() {{ return route(GET("/x"), h::x); }} }} '
                f'record Q() {{ {ROUTER} y() {{ return route(GET("/y"), h::y); }} }} '
                f'interface I {{ default {ROUTER} z() {{ return route(GET("/z"), h::z); }} }} '
                f'enum E {{ A; {ROUTER} w() {{ return route(GET("/w"), h::w); }} }} '
                'return route(GET("/a"), h::a);'
            ),
            ["GET /a"],
        ),
    ],
)
def test_spring_functional_reads_only_what_flows_into_a_return(
    members: str, want: list[str]
) -> None:
    assert _clean(_config(members)) == want


def test_spring_functional_reads_only_what_flows_into_a_return_from_other_classes() -> None:
    """A function of another class, or of the enclosing class, or of a base in the same
    file, applies a prefix the walk does not read."""
    static_helper = _config(
        _bean(
            'var users = route(GET("/users"), h::list); return nest(path("/api"), secured(users));'
        ),
        imports=FUNCTIONAL + "import static com.acme.Filters.secured;\n",
    )
    assert _clean(static_helper) == []
    enclosing = _config(
        _inner(_bean('return api(route(GET("/u"), h::u));'))
        + f'  {ROUTER} api({ROUTER} x) {{ return nest(path("/api"), x); }}\n',
        head="",
    )
    assert _clean(enclosing) == []
    base = (
        QUALIFIED + f"abstract class BaseRoutes {{\n  {ROUTER} api({ROUTER} x) "
        '{ return RouterFunctions.nest(RequestPredicates.path("/api"), x); }\n}\n'
        + "@Configuration\nclass Routes extends BaseRoutes {\n"
        + _bean('return api(RouterFunctions.route(RequestPredicates.GET("/u"), h::u));')
        + "}\n"
    )
    assert _clean(base) == []


def test_a_functional_route_needs_a_tree_without_errors() -> None:
    """Each functional give-up proves an absence; recovery can hide the `return` it counts."""
    hidden = _config(
        _bean(
            'if (legacy) return nest(path("/v1"), route(GET("/u"), h::u)) ${semi}\n'
            '    return route(GET("/u"), h::u);'
        )
    )
    pf = _broken(hidden)
    assert pf.tree is not None
    (method,) = [n for n in _nodes(pf.tree.root_node) if _method_named(n, b"r")]
    returns = [n for n in _nodes(method) if n.type == "return_statement"]
    assert len(returns) == 1  # the first `return` sits in an ERROR node
    assert route_facets(pf) == []
    clean = _config(_bean(GET_U))
    pf = _broken(clean + BROKEN)
    assert pf.tree is not None
    (root,) = [n for n in _nodes(pf.tree.root_node) if _method_named(n, b"r")]
    assert not root.has_error and route_facets(pf) == []
    assert _clean(clean) == ["GET /u"]


def _method_named(node: Any, name: bytes) -> bool:
    return node.type == "method_declaration" and node.child_by_field_name("name").text == name


def _nodes(node: Any) -> list[Any]:
    out, stack = [], [node]
    while stack:
        n = stack.pop()
        out.append(n)
        stack.extend(reversed(n.children))
    return out


def _routes_bounded(src: str, steps: int) -> list[str]:
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(lane_tree, "MAX_ROUTE_STEPS", steps)
        return _names(src)


def _least_bound(src: str, holds: Callable[[list[str]], bool]) -> int:
    """The least step bound under whose walk of `src` the routes hold; they hold under the
    default bound, and under every bound past the least one."""
    lo, hi = 1, MAX_ROUTE_STEPS
    assert holds(_routes_bounded(src, hi))
    while lo < hi:
        mid = (lo + hi) // 2
        if holds(_routes_bounded(src, mid)):
            hi = mid
        else:
            lo = mid + 1
    return lo


def test_spring_functional_routes_need_the_whole_walk() -> None:
    first = _bean('return route(GET("/a"), h::a).and(userRoutes());') + USERS_HELPER
    api = _bean('return nest(path("/api"), userRoutes());', "api", "")
    config = _config(first + api)
    assert _names(config) == ["GET /a"]  # neither call of `userRoutes` is followed
    whole = _least_bound(config, lambda r: r == ["GET /a"])
    # past the steps `r` takes alone, the bound falls inside `api`, the second root walked
    alone = _least_bound(_config(first), lambda r: r == ["GET /a"])
    inside = (alone + whole) // 2
    assert alone < inside < whole
    assert _routes_bounded(config, inside) == []
    # an annotation controller first: its routes are read before a bound that falls inside
    # the functional walk, which then gives none
    controller = (
        '@RestController\nclass Users {\n  @GetMapping({"/x", "/y"}) String x() { return ""; }\n}\n'
    )
    web = "import org.springframework.web.bind.annotation.*;\n"
    both = _config(first + api, imports=FUNCTIONAL + web + controller)
    assert _names(both) == ["GET /x", "GET /y", "GET /a"]
    read = _least_bound(both, lambda r: r[:2] == ["GET /x", "GET /y"])
    whole = _least_bound(both, lambda r: r == ["GET /x", "GET /y", "GET /a"])
    inside = (read + whole) // 2
    assert read < inside < whole
    assert _routes_bounded(both, inside) == ["GET /x", "GET /y"]


def test_the_return_scan_skips_only_names_of_the_grammar() -> None:
    """`_NOT_OWN` (`_EXPRESSION_TYPES` and the type bodies) spells node types
    tree-sitter-java has: a misspelt expression would be entered, at a cost in steps only, a
    misspelt type body would let a nested method's `return` count, and the list would not
    say what it skips."""
    import tree_sitter
    import tree_sitter_java

    language = tree_sitter.Language(tree_sitter_java.language())
    missing = [t for t in _NOT_OWN if language.id_for_node_kind(t, True) is None]
    assert not missing and "switch_expression" not in _NOT_OWN
