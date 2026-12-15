"""The contract key spellings (`server/code/domain/contracts.py`): how a route path and a
client URL normalise, the names a call stores and the keys a route asks for (they meet
only exact to exact, `~` to the route's full path and `^` to its tails), the IDL suffix
levels, the package keys composed from a symbol's path, and a definition's name and
owner."""

from __future__ import annotations

import itertools

import pytest

from server.code.domain.contracts import (
    METHODS,
    call_names,
    idl_names,
    normalise_route,
    package_keys,
    route_query_keys,
    symbol_and_owner,
    target_keys_at,
)


@pytest.mark.parametrize(
    ("raw", "want"),
    [
        ("https://api.example.com/v1/orders?x=1#top", "/v1/orders"),
        ("//cdn.example.com/v1/orders", "/v1/orders"),
        ("/v1/orders/{order_id}", "/v1/orders/{}"),
        ("/users/:id/posts", "/users/{}/posts"),
        ("/items/<int:item_id>", "/items/{}"),
        ("/items/<slug>", "/items/{}"),
        ("/v1/${version}/orders", "/v1/{}/orders"),
        ("/docs/*slug", "/docs/{}"),
        ("/v1/orders/%s", "/v1/orders/{}"),
        ("/v1/orders/", "/v1/orders"),
        ("/v1//orders", "/v1/orders"),
        ("v1/orders/<pk>/", "/v1/orders/{}"),
        ("/", "/"),
    ],
)
def test_normalise_route(raw: str, want: str) -> None:
    assert normalise_route(raw) == want


@pytest.mark.parametrize(
    ("method", "raw", "want"),
    [
        # an absolute path: the exact name and up to three tails of two literal-bearing segments
        ("get", "/v1/orders/{}", [("GET /v1/orders/{}", 1.0), ("~GET /orders/{}", 0.6)]),
        (
            "GET",
            "/api/v1/orders/{}",
            [("GET /api/v1/orders/{}", 1.0), ("~GET /v1/orders/{}", 0.6), ("~GET /orders/{}", 0.6)],
        ),
        (
            "post",
            "https://api.example.com/a/b/c/d/e?q=1",
            [
                ("POST /a/b/c/d/e", 1.0),
                ("~POST /b/c/d/e", 0.6),
                ("~POST /c/d/e", 0.6),
                ("~POST /d/e", 0.6),
            ],
        ),
        # a tail that keeps no literal segment ends the tails
        ("get", "/v1/{}/{}", [("GET /v1/{}/{}", 1.0)]),
        # the base URL unknown: the visible path
        ("get", "${API}/orders/${id}", [("^GET /orders/{}", 0.8)]),
        ("post", "{BASE}/v1/orders", [("^POST /v1/orders", 0.8)]),
        ("get", "%s/v1/orders/%d", [("^GET /v1/orders/{}", 0.8)]),
        # a relative path after a client's base URL
        ("delete", "v1/orders/{}", [("^DELETE /v1/orders/{}", 0.8)]),
        # a method that is not written out
        ("request", "/v1/orders", [("ANY /v1/orders", 1.0)]),
    ],
)
def test_call_names(method: str, raw: str, want: list[tuple[str, float]]) -> None:
    assert call_names(method, raw) == want


@pytest.mark.parametrize(
    "raw",
    [
        "orders",  # no path
        "{}",  # nothing literal
        "/{}/{}",  # no literal segment
        "/",  # the root
        "https://api.example.com",  # a host alone
        "/static/app.js",  # assets
        "/img/logo.PNG",
        "/" + "/".join(["s"] * 17),  # more than 16 segments
        "/" + "x" * 200,  # longer than 200 characters
    ],
)
def test_a_url_with_no_usable_path_names_nothing(raw: str) -> None:
    assert call_names("get", raw) == []


def test_route_query_keys_for_a_method_route() -> None:
    keys = route_query_keys("GET /v1/orders/{order_id}")
    assert keys == [
        "GET /v1/orders/{}",
        "~GET /v1/orders/{}",
        "^GET /v1/orders/{}",
        "^GET /orders/{}",
        "ANY /v1/orders/{}",
        "~ANY /v1/orders/{}",
        "^ANY /v1/orders/{}",
        "^ANY /orders/{}",
    ]


def test_an_any_route_asks_for_every_method() -> None:
    keys = route_query_keys("ANY /api/users/:id")
    assert {k.split(" ")[0].lstrip("~^") for k in keys} == {*METHODS, "ANY"}
    assert "^POST /users/{}" in keys and "~DELETE /api/users/{}" in keys


@pytest.mark.parametrize("route", ["PAGE /dashboard", "WS /socket", "GET"])
def test_a_page_a_socket_or_a_route_with_no_path_takes_no_call(route: str) -> None:
    assert route_query_keys(route) == []


# Every path of up to four segments over two literals and a placeholder
_PATHS = [
    "/" + "/".join(segments)
    for n in range(1, 5)
    for segments in itertools.product(["v1", "orders", "{}"], repeat=n)
]


def test_a_call_meets_a_route_only_through_the_three_pairings() -> None:
    """Over every pair of those paths, as an absolute call or one after an unknown base
    and with a written or an unwritten method on either side: a `~` call name meets only
    the route's full path, a `^` one only a tail of it, an exact one only the same path."""
    calls = {
        (path, base_known, method): {
            n for n, _ in call_names(method, path if base_known else "${API}" + path)
        }
        for path in _PATHS
        for base_known in (True, False)
        for method in ("get", "request")
    }
    routes = {
        (path, method): set(route_query_keys(f"{method} {path}"))
        for path in _PATHS
        for method in ("GET", "ANY")
    }
    hits = 0
    for (route, _), keys in routes.items():
        full = normalise_route(route)
        route_segments = full.strip("/").split("/")
        for (call, _, _), names in calls.items():
            for hit in names & keys:
                hits += 1
                marker, path = hit[0], hit.split(" ", 1)[1]
                if marker == "~":
                    assert path == full
                elif marker == "^":
                    segments = path.strip("/").split("/")
                    assert segments == route_segments[len(route_segments) - len(segments) :]
                else:
                    assert path == full == normalise_route(call)
    assert hits  # the pairs do meet


def test_idl_names_for_a_reference_and_a_definition() -> None:
    comps = ["acme", "orders", "v1", "api", "x"]
    assert idl_names("proto", comps, "Order", every_suffix=True) == [
        ("proto:acme.orders.v1.api.x.Order", 1.0),
        ("~proto:orders.v1.api.x.Order", 0.7),
        ("~proto:v1.api.x.Order", 0.7),
        ("~proto:api.x.Order", 0.7),
    ]
    assert idl_names("proto", comps, "Order", every_suffix=False) == [
        ("proto:acme.orders.v1.api.x.Order", 1.0),
        ("~proto:orders.v1.api.x.Order", 0.7),
    ]
    # a consumer under a longer path meets a short package through the package's suffix row
    consumer = {
        n
        for n, _ in idl_names("proto", ["gen", "acme", "orders", "v1"], "Order", every_suffix=True)
    }
    provider = {
        n for n, _ in idl_names("proto", ["acme", "orders", "v1"], "Order", every_suffix=False)
    }
    assert consumer & provider == {"~proto:acme.orders.v1.Order"}
    # a one-component package matches exactly only; no package is the bare tail
    assert idl_names("thrift", ["orders"], "Svc.get", every_suffix=True) == [
        ("thrift:orders.Svc.get", 1.0)
    ]
    assert idl_names("graphql", [""], "Query.orders", every_suffix=False) == [
        ("graphql:Query.orders", 1.0)
    ]


_EXPORTS = [
    ("package.json", "npm:@acme/web"),
    ("packages/sdk/package.json", "npm:@acme/sdk"),
    ("pyproject.toml", "pypi:acme_sdk"),
    ("go.mod", "go:github.com/acme/apis"),
]


@pytest.mark.parametrize(
    ("path", "symbol", "owner", "want"),
    [
        # the nearest manifest decides
        ("packages/sdk/src/client.ts", "makeClient", "", ["npm:@acme/sdk#makeClient"]),
        ("src/app.tsx", "App", "", ["npm:@acme/web#App"]),
        # a method is imported by its class
        ("packages/sdk/src/client.ts", "get", "Client", ["npm:@acme/sdk#Client"]),
        # a src layout, and every parent package for a re-export
        (
            "src/acme_sdk/client/http.py",
            "Foo",
            "",
            ["pypi:acme_sdk.client.http#Foo", "pypi:acme_sdk.client#Foo", "pypi:acme_sdk#Foo"],
        ),
        ("acme_sdk/__init__.py", "Foo", "", ["pypi:acme_sdk#Foo"]),
        # a Go sub-package, exported names only
        ("orders/v1/client.go", "NewClient", "", ["go:github.com/acme/apis/orders/v1#NewClient"]),
        ("main.go", "Run", "", ["go:github.com/acme/apis#Run"]),
        ("orders/v1/client.go", "newClient", "", []),
        # no manifest of the file's ecosystem
        ("lib/x.rb", "X", "", []),
    ],
)
def test_package_keys(path: str, symbol: str, owner: str, want: list[str]) -> None:
    assert package_keys(path, symbol, owner, _EXPORTS) == want


def test_a_file_outside_every_manifest_of_its_ecosystem_has_no_package_key() -> None:
    assert (
        package_keys("tools/x.ts", "X", "", [("packages/sdk/package.json", "npm:@acme/sdk")]) == []
    )


def test_symbol_and_owner_reads_the_java_dot_chain() -> None:
    java = {
        "qualified_name": "src.main.java.a.CacheService::CacheService.get",
        "name": "get",
        "kind": "function",
        "path": "src/main/java/a/CacheService.java",
    }
    assert symbol_and_owner(java) == ("get", "CacheService")
    inner = {**java, "qualified_name": "src.main.java.a.Outer::Outer.Inner.run", "name": "run"}
    assert symbol_and_owner(inner) == ("run", "Inner")
    top = {**java, "qualified_name": "src.main.java.a.CacheService::CacheService", "kind": "class"}
    assert symbol_and_owner({**top, "name": "CacheService"}) == ("CacheService", "")
    python = {"qualified_name": "mod::Cls::m", "name": "m", "kind": "function", "path": "mod.py"}
    assert symbol_and_owner(python) == ("m", "Cls")
    # a Java definition is in no manifest's package
    assert target_keys_at([{**java, "start_line": 3, "end_line": 5}], [], _EXPORTS)[2] == []
