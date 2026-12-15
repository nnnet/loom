"""Declarative HTTP client interfaces in Java as `http_call` contract facts
(`java_clients`): OpenFeign, OpenFeign core, MicroProfile REST Client and Micronaut
`@Client`, each under its own gate and its method mappings' gates; the base each client
reads, a path only after it; the rules that give an interface or a method up rather than
state a call it may not make (a tree with an error, a supertype, a Feign `@RequestMapping`,
a path not read, a method that maps more than one verb or path, a Spring HTTP interface);
and the fact cap."""

from __future__ import annotations

from server.code.app.index.ingest_parse import parse_for_ingest
from server.code.domain.contracts import MAX_FACETS_PER_FILE
from server.code.domain.extract.contract_facets import contract_facets
from server.code.domain.extract.java_clients import client_calls
from server.code.domain.extract.treesitter import ParsedFile

PATH = "src/main/java/com/acme/clients/UsersClient.java"
FEIGN = (
    "package com.acme.clients;\n"
    "import org.springframework.cloud.openfeign.FeignClient;\n"
    "import org.springframework.web.bind.annotation.*;\n"
)
JAXRS_CLIENT = (
    "package com.acme.clients;\n"
    "import javax.ws.rs.*;\n"
    "import org.eclipse.microprofile.rest.client.inject.RegisterRestClient;\n"
)
MICRONAUT = (
    "package com.acme.clients;\n"
    "import io.micronaut.http.client.annotation.Client;\n"
    "import io.micronaut.http.annotation.*;\n"
)

Row = tuple[str, int, float]


def _pf(src: str) -> ParsedFile:
    pf, err = parse_for_ingest(PATH, src.encode())
    assert pf is not None and not err and pf.lang == "java"
    return pf


def _calls(src: str) -> list[Row]:
    pf = _pf(src)
    assert pf.tree is not None and not pf.tree.root_node.has_error
    return [(f.name, f.line, f.confidence) for f in client_calls(pf)]


def _exact(name: str, line: int, *tails: str) -> list[Row]:
    return [(name, line, 1.0), *((t, line, 0.6) for t in tails)]


def test_feign_client_with_and_without_url() -> None:
    def feign(attrs: str, imports: str = FEIGN) -> list[Row]:
        return _calls(
            f'{imports}@FeignClient(name = "users", path = "/api"{attrs})\n'
            "public interface UsersClient {\n"
            '  @GetMapping("/users/{id}") User one(@PathVariable long id);\n'
            "}\n"
        )

    # no `url`: the service its name finds, where the path is absolute
    assert feign("") == _exact("GET /api/users/{}", 6, "~GET /users/{}")
    # a `url` from configuration is an unknown base
    assert feign(', url = "${users.url}"') == [("^GET /api/users/{}", 6, 0.8)]
    assert feign(', url = "https://users.example/v1"') == _exact(
        "GET /v1/api/users/{}", 6, "~GET /api/users/{}", "~GET /users/{}"
    )
    # the method mapping counts under Spring's web annotations, which the file does not import
    spring_less = FEIGN.replace("import org.springframework.web.bind.annotation.*;\n", "")
    assert feign("", spring_less) == []


def test_feign_reads_spring_mappings_as_feign_sends_them() -> None:
    """A `@RequestMapping` with no `method` is a GET; a verb outside the route methods, or a
    `path` element that is not read, states nothing."""
    assert _calls(
        f'{FEIGN}@FeignClient("orders")\ninterface OrdersClient {{\n'
        '  @RequestMapping("/orders") List<Order> all();\n'
        '  @RequestMapping(value = "/orders", method = RequestMethod.POST) Order make(Order o);\n'
        '  @RequestMapping(value = "/orders", method = RequestMethod.TRACE) void trace();\n'
        "}\n"
    ) == [("GET /orders", 6, 1.0), ("POST /orders", 7, 1.0)]
    for path in ("Paths.API", '"${api.prefix}"'):
        assert (
            _calls(
                f'{FEIGN}@FeignClient(name = "users", path = {path})\ninterface UsersClient {{\n'
                '  @GetMapping("/users/{id}") User one(long id);\n}\n'
            )
            == []
        ), path


def test_a_method_that_maps_more_than_one_verb_or_path_states_no_call() -> None:
    """A call of a method sends one request, so of several verbs or paths at most one is
    real; Feign refuses such a method. Two mappings on one method count alike, whichever
    clients' they are."""
    assert _calls(
        f"{FEIGN}import feign.RequestLine;\n"
        '@FeignClient("orders")\ninterface OrdersClient {\n'
        '  @PostMapping(path = {"/a/b", "/c/d"}) void paths();\n'
        '  @RequestMapping(value = "/e", method = {RequestMethod.GET, RequestMethod.POST})\n'
        "  void verbs();\n"
        '  @GetMapping("/f") @PostMapping("/g") void pair();\n'
        '  @GetMapping("/h") @RequestLine("GET /h") void lines();\n'
        '  @GetMapping("/i") void one();\n'
        "}\n"
    ) == [("GET /i", 12, 1.0)]
    assert (
        _calls(
            f'{JAXRS_CLIENT}@RegisterRestClient(baseUri = "http://x/svc")\n'
            'interface B { @GET @POST @Path("/b") String b(); }\n'
        )
        == []
    )
    assert (
        _calls(
            f'{MICRONAUT}@Client("https://users.example") interface C {{\n'
            '  @Get(uris = {"/c", "/d"}) String c();\n}\n'
        )
        == []
    )


def test_a_spring_http_interface_states_no_call() -> None:
    """A controller can implement an HTTP interface to serve its API, and nothing in the
    interface's file tells that from a client."""
    exchange = "package com.acme.clients;\nimport org.springframework.web.service.annotation.*;\n"
    assert (
        _calls(
            f'{exchange}@HttpExchange("https://pay.example") interface Pay {{\n'
            '  @GetExchange("/v1/charges/{id}") Charge charge(long id);\n'
            '  @HttpExchange(url = "/v1/refunds", method = "PUT") Refund refund(Refund r);\n}\n'
        )
        == []
    )


def test_a_rest_client_interface() -> None:
    assert _calls(
        f'{JAXRS_CLIENT}@RegisterRestClient(baseUri = "http://x/svc") @Path("/b")\n'
        'interface B { @GET @Path("{id}") String one(long id); }\n'
    ) == _exact("GET /svc/b/{}", 5, "~GET /b/{}")


def test_a_client_file_whose_tree_has_an_error_states_no_client_call() -> None:
    interface = (
        '@RegisterRestClient(baseUri = "http://x/svc") public interface B '
        '{ @GET @Path("{id}") String one(long id); }\n'
    )
    directive = f'{JAXRS_CLIENT}<#if v1>@Path("/v1")</#if>\n{interface}'
    pf = _pf(directive)
    assert pf.tree is not None and pf.tree.root_node.has_error
    kids = pf.tree.root_node.children
    at = next(i for i, k in enumerate(kids) if k.type == "interface_declaration")
    assert not kids[at].has_error
    before = kids[at - 1]
    assert before.type == "ERROR"
    assert any(
        k.type == "annotation" and b"@Path" in pf.source[k.start_byte : k.end_byte]
        for k in before.children
    )
    # a reader without the rule would write `GET /svc/{}`
    assert client_calls(pf) == []

    assert _calls(f'{JAXRS_CLIENT}@Path("/v1")\n{interface}') == _exact(
        "GET /svc/v1/{}", 5, "~GET /v1/{}"
    )

    # the receiver calls are read from the text, which recovery does not affect
    gateway = (
        "class Gateway {\n  RestTemplate rest;\n"
        '  String x() { return rest.getForObject("http://billing/api/x", String.class); }\n}\n'
    )
    pf = _pf(directive + gateway)
    assert pf.tree is not None and pf.tree.root_node.has_error
    assert [(f.kind, f.name, f.line, f.confidence) for f in contract_facets(pf, PATH)] == [
        ("http_call", "GET /api/x", 8, 1.0)
    ]


def test_feign_request_line() -> None:
    src = (
        "package com.acme.clients;\nimport feign.*;\ninterface Orders {\n"
        '  @RequestLine("POST /orders") void make(Order o);\n'
        '  @RequestLine("TRACE /orders") void trace();\n'
        "}\n"
    )
    assert _calls(src) == [("^POST /orders", 4, 0.8)]


def test_micronaut_client() -> None:
    body = 'interface UsersClient { @Get("/u/{id}") String userById(long id); }\n'
    assert _calls(f'{MICRONAUT}@Client(id = "users", path = "/api") {body}') == [
        ("^GET /api/u/{}", 4, 0.8)
    ]
    assert _calls(f'{MICRONAUT}@Client("https://users.example/v1") {body}') == _exact(
        "GET /v1/u/{}", 4, "~GET /u/{}"
    )
    no_import = MICRONAUT.replace("import io.micronaut.http.client.annotation.Client;\n", "")
    assert _calls(f'{no_import}@Client("https://users.example/v1") {body}') == []
    # written with its package, the marker counts without the import
    assert _calls(
        f'{no_import}@io.micronaut.http.client.annotation.Client("https://users.example/v1") {body}'
    ) == _exact("GET /v1/u/{}", 3, "~GET /u/{}")


def test_a_client_whose_base_or_prefix_may_come_from_elsewhere_states_nothing() -> None:
    """A supertype can give an interface's methods a base or a prefix, and some Feign
    versions read a Feign interface's own `@RequestMapping` as one."""
    method = '  @GetMapping("/users/{id}") User one(long id);\n}\n'
    assert _calls(f'{FEIGN}@FeignClient("users")\ninterface A extends Base {{\n{method}') == []
    assert (
        _calls(f'{FEIGN}@FeignClient("users")\n@RequestMapping("/v2")\ninterface A {{\n{method}')
        == []
    )


def test_only_abstract_methods_make_requests() -> None:
    """A client sends no request through a `default` or `static` method, whatever its
    annotations."""
    assert _calls(
        f'{FEIGN}@FeignClient("users")\ninterface UsersClient {{\n'
        '  @GetMapping("/users/{id}") User one(long id);\n'
        '  @GetMapping("/users") default List<User> all() { return List.of(); }\n'
        "}\n"
    ) == _exact("GET /users/{}", 6)


def test_client_paths_read_constants_in_java_scope() -> None:
    """A method's mapping reads the interface's constants; the interface's own annotations
    read the enclosing class's, and its own only as `Type.NAME`."""
    src = (
        f"{FEIGN}class Clients {{\n"
        '  static final String API = "/api";\n'
        '  @FeignClient(name = "users", path = API)\n'
        "  interface Users {\n"
        '    String BASE = "/users";\n'
        '    @GetMapping(BASE + "/{id}") User one(long id);\n'
        "  }\n"
        '  @FeignClient(name = "carts", path = Carts.ROOT)\n'
        '  interface Carts { String ROOT = "/carts"; @GetMapping("/{id}") Cart one(long id); }\n'
        "}\n"
    )
    assert _calls(src) == [
        *_exact("GET /api/users/{}", 9, "~GET /users/{}"),
        *_exact("GET /carts/{}", 12),
    ]


def test_a_file_states_at_most_the_fact_cap() -> None:
    # each `GET /v1/r<i>/x` with its `~GET /r<i>/x` tail: 300 facts written
    methods = "".join(f'  @GetMapping("/v1/r{i}/x") void r{i}();\n' for i in range(150))
    pf = _pf(f'{FEIGN}@FeignClient("x")\ninterface Many {{\n{methods}}}\n')
    assert len(client_calls(pf)) == MAX_FACETS_PER_FILE
