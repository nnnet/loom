"""The contract facts each language's file yields (`contract_facets`), exactly: HTTP
client calls, IDL definitions and references, GraphQL operations, published packages
and package imports, with their lines, ordinals and confidences, and the caps and skips
that keep a file from stating what it does not own."""

from __future__ import annotations

import pytest

from server.code.app.index.ingest_parse import parse_for_ingest
from server.code.domain.contracts import MAX_FACETS_PER_FILE, MAX_IMPORTS_PER_FILE
from server.code.domain.extract.contract_facets import MAX_SOURCE_BYTES, contract_facets

Row = tuple[str, str, int, float]


def _facts(path: str, text: str) -> list[Row]:
    pf, _err = parse_for_ingest(path, text.encode())
    assert pf is not None
    return [(f.kind, f.name, f.line, f.confidence) for f in contract_facets(pf, path)]


def _names(path: str, text: str, kind: str) -> list[str]:
    return [name for k, name, _, _ in _facts(path, text) if k == kind]


def _proto(scheme: str, comps: str, tail: str, *levels: str) -> list[str]:
    return [f"{scheme}:{comps}.{tail}", *(f"~{scheme}:{c}.{tail}" for c in levels)]


# ------------------------------------------------------------------ TypeScript


def test_a_fetch_of_a_template_literal_after_an_unknown_base() -> None:
    text = "export async function getOrder(id) {\n  return fetch(`${API}/v1/orders/${id}`);\n}\n"
    assert _facts("src/orders.ts", text) == [("http_call", "^GET /v1/orders/{}", 2, 0.8)]


def test_a_fetch_takes_its_method_from_the_options() -> None:
    text = 'await fetch("/v1/orders/" + id, { method: "DELETE" });\nfetch(url);\n'
    assert _facts("a.ts", text) == [
        ("http_call", "DELETE /v1/orders/{}", 1, 1.0),
        ("http_call", "~DELETE /orders/{}", 1, 0.6),
    ]


def test_an_axios_instance_is_a_client() -> None:
    text = (
        'const http2 = axios.create({ baseURL: API });\nhttp2.post("v1/orders", body);\n'
        'axios({ url: "/v1/carts", method: "put" });\n'
    )
    assert _facts("a.js", text) == [
        ("http_call", "^POST /v1/orders", 2, 0.8),
        ("http_call", "PUT /v1/carts", 3, 1.0),
    ]


def test_an_imported_api_is_a_client_only_in_a_file_that_serves_nothing() -> None:
    client = 'import { api } from "./api";\napi.get<Order>("/api/v1/orders/" + id);\n'
    assert _facts("src/orders.ts", client) == [
        ("http_call", "GET /api/v1/orders/{}", 2, 0.9),
        ("http_call", "~GET /v1/orders/{}", 2, 0.54),
        ("http_call", "~GET /orders/{}", 2, 0.54),
    ]
    server = (
        'import express from "express";\nimport { api } from "./api";\nconst app = express();\n'
        'app.get("/v1/orders", list);\napi.get("/v1/orders");\n'
    )
    assert _names("server.ts", server, "http_call") == []


def test_an_openapi_fetch_client_calls_with_upper_case_methods() -> None:
    text = (
        "const client = createClient<paths>({ baseUrl });\n"
        'const { data } = await client.GET("/v1/orders/{order_id}", { params });\n'
    )
    assert _names("a.ts", text, "http_call") == ["GET /v1/orders/{}", "~GET /orders/{}"]


def test_a_connect_client_message_and_service_from_generated_modules() -> None:
    text = (
        'import { OrderRequest } from "../gen/acme/orders/v1/orders_pb";\n'
        'import { OrderService } from "@acme/apis/gen/acme/orders/v1/orders_connect";\n'
        "const client = createPromiseClient(OrderService, transport);\n"
        "await client.getOrder(new OrderRequest({ id }));\n"
    )
    levels = ("gen.acme.orders.v1", "acme.orders.v1", "orders.v1")
    assert _facts("src/orders.ts", text) == [
        ("pkg_import", "npm:@acme/apis#OrderService", 2, 0.9),
        *(
            ("idl_ref", n, 3, 1.0 if n[0] != "~" else 0.7)
            for n in _proto("proto", "gen.acme.orders.v1", "OrderService", *levels)
        ),
        *(
            ("idl_ref", n, 4, 1.0 if n[0] != "~" else 0.7)
            for n in _proto("proto", "gen.acme.orders.v1", "OrderRequest", *levels)
        ),
        *(
            ("idl_ref", n, 4, 1.0 if n[0] != "~" else 0.7)
            for n in _proto("proto", "gen.acme.orders.v1", "OrderService.GetOrder", *levels)
        ),
    ]


def test_an_unused_generated_import_is_a_reference_at_the_import() -> None:
    text = 'import { Unused } from "./orders_pb";\n'
    assert _facts("a.ts", text) == [("idl_ref", "proto:Unused", 1, 1.0)]


def test_a_gql_operation_names_its_root_fields() -> None:
    text = (
        "const Q = gql`\n  query Orders($id: ID!) {\n    orders(id: $id) { id ...F }\n"
        "    me: viewer { id }\n    __typename\n  }\n  ${F}\n`;\n"
    )
    assert _facts("a.ts", text) == [
        ("idl_ref", "graphql:Query.orders", 3, 1.0),
        ("idl_ref", "graphql:Query.viewer", 4, 1.0),
    ]
    # an inline fragment's fields are its parent's, whatever its directives
    text = "const Q = gql`query { ... @include(if: $x) { orders } viewer { id } }`;\n"
    assert _names("a.ts", text, "idl_ref") == ["graphql:Query.orders", "graphql:Query.viewer"]


def test_typescript_imports_of_published_packages() -> None:
    text = (
        'import React, { useState, type FC as F } from "react";\n'
        'import * as sdk from "@acme/sdk/client";\n'
        'const { readFile } = require("fs");\n'
        'const { Pool } = require("pg");\n'
        'import { helper } from "./helper";\n'
        'import { join } from "node:path";\n'
        "sdk.makeClient();\nsdk.makeClient();\nsdk.Order;\n"
    )
    assert _facts("a.ts", text) == [
        ("pkg_import", "npm:react#useState", 1, 0.9),
        ("pkg_import", "npm:react#FC", 1, 0.9),
        ("pkg_import", "npm:react#default", 1, 0.9),
        ("pkg_import", "npm:pg#Pool", 4, 0.9),
        ("pkg_import", "npm:@acme/sdk#makeClient", 7, 0.9),
        ("pkg_import", "npm:@acme/sdk#Order", 9, 0.9),
    ]


def test_comments_in_an_import_list_name_nothing() -> None:
    text = (
        "import {\n  OrderClient, // the client\n  /* a type, for now */ Order,\n"
        '} from "@acme/sdk";\n'
    )
    assert _facts("a.ts", text) == [
        ("pkg_import", "npm:@acme/sdk#OrderClient", 2, 0.9),
        ("pkg_import", "npm:@acme/sdk#Order", 3, 0.9),
    ]


# ------------------------------------------------------------------ Python


def test_python_clients_sessions_and_url_forms() -> None:
    text = (
        "import requests\nimport httpx\nfrom urllib.parse import urljoin\n"
        "class C:\n"
        "    def __init__(self):\n        self.s = requests.Session()\n"
        "    async def go(self, oid):\n"
        '        requests.post(f"{BASE}/v1/orders")\n'
        "        async with httpx.AsyncClient(timeout=Timeout(5)) as client:\n"
        '            await client.get("/v1/orders/%s" % oid)\n'
        '        self.s.request("PATCH", urljoin(BASE, "/v1/orders"))\n'
        '        other.get("/v1/never")\n'
    )
    assert _facts("app/client.py", text) == [
        ("http_call", "^POST /v1/orders", 8, 0.8),
        ("http_call", "GET /v1/orders/{}", 10, 1.0),
        ("http_call", "~GET /orders/{}", 10, 0.6),
        ("http_call", "PATCH /v1/orders", 11, 1.0),
    ]


def test_python_pb2_messages_and_a_grpc_stub() -> None:
    text = (
        "from acme.orders.v1 import orders_pb2, orders_pb2_grpc\n"
        "stub = orders_pb2_grpc.OrderServiceStub(channel)\n"
        "req = orders_pb2.OrderRequest(id=1)\n"
        "x = orders_pb2.Outer.Inner.FromString(b'')\n"
        "stub.GetOrder(req)\n"
    )
    refs = [(n, line) for k, n, line, _ in _facts("app/billing.py", text) if k == "idl_ref"]
    levels = ("acme.orders.v1", "orders.v1")
    assert refs == [
        *((n, 2) for n in _proto("proto", "acme.orders.v1", "OrderService", *levels)),
        *((n, 3) for n in _proto("proto", "acme.orders.v1", "OrderRequest", *levels)),
        *((n, 4) for n in _proto("proto", "acme.orders.v1", "Outer.Inner", *levels)),
        *((n, 5) for n in _proto("proto", "acme.orders.v1", "OrderService.GetOrder", *levels)),
    ]


def test_python_thrift_types_and_a_service_client() -> None:
    text = (
        "from acme.orders.ttypes import Order\n"
        "from acme.orders import OrderService\n"
        "client = OrderService.Client(protocol)\n"
        "client.get_order(Order(id=1))\n"
    )
    refs = [(n, line) for k, n, line, _ in _facts("app/t.py", text) if k == "idl_ref"]
    assert refs == [
        ("thrift:acme.orders.OrderService", 3),
        ("~thrift:acme.orders.OrderService", 3),
        ("thrift:acme.orders.Order", 4),
        ("~thrift:acme.orders.Order", 4),
        ("thrift:acme.orders.OrderService.get_order", 4),
        ("~thrift:acme.orders.OrderService.get_order", 4),
    ]


def test_python_imports_of_installed_packages() -> None:
    text = (
        "import os\nimport acme_sdk.models as m\nfrom acme_sdk.client import Foo, Bar as B\n"
        "from . import local\nfrom .x import y\nfrom json import loads\nfrom z import *\n"
        "m.Order()\nm.Order()\n"
    )
    assert _facts("app/a.py", text) == [
        ("pkg_import", "pypi:acme_sdk.client#Foo", 3, 0.9),
        ("pkg_import", "pypi:acme_sdk.client#Bar", 3, 0.9),
        ("pkg_import", "pypi:acme_sdk.models#Order", 8, 0.9),
    ]


def test_comments_in_a_parenthesised_import_name_nothing() -> None:
    text = "from acme_sdk.client import (  # noqa: F401\n    Foo,  # the client\n    Bar,\n)\n"
    assert _facts("app/a.py", text) == [
        ("pkg_import", "pypi:acme_sdk.client#Foo", 2, 0.9),
        ("pkg_import", "pypi:acme_sdk.client#Bar", 3, 0.9),
    ]


# ------------------------------------------------------------------ Go


def test_go_requests_generated_packages_and_module_imports() -> None:
    text = (
        "package main\n\nimport (\n"
        '\t"fmt"\n\t"net/http"\n'
        '\tordersv1 "github.com/acme/apis/gen/go/acme/orders/v1"\n'
        '\t"github.com/acme/lib/util"\n'
        '\t"google.golang.org/protobuf/proto"\n'
        ")\n\nfunc main() {\n"
        '\treq, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/orders", nil)\n'
        '\thttp.Get(fmt.Sprintf("%s/v1/orders/%d", base, 1))\n'
        "\tc := ordersv1.NewOrderServiceClient(conn)\n"
        "\tc.GetOrder(ctx, &ordersv1.OrderRequest{})\n"
        "\tutil.Do()\n\tproto.Marshal(m)\n}\n"
    )
    path = "github.com/acme/apis/gen/go/acme/orders/v1"
    levels = ("go.acme.orders.v1", "acme.orders.v1", "orders.v1")

    def refs(tail: str) -> list[str]:
        return [*_proto("proto", path.replace("/", "."), tail, *levels), f"proto:{path}.{tail}"]

    facts = _facts("cmd/main.go", text)
    assert [(n, line) for k, n, line, _ in facts if k == "http_call"] == [
        ("^GET /v1/orders", 12),
        ("^GET /v1/orders/{}", 13),
    ]
    assert [(n, line) for k, n, line, _ in facts if k == "idl_ref"] == [
        *((n, 14) for n in refs("OrderService")),
        *((n, 15) for n in refs("OrderRequest")),
        *((n, 15) for n in refs("OrderService.GetOrder")),
    ]
    assert [(n, line) for k, n, line, _ in facts if k == "pkg_import"] == [
        (f"go:{path}#NewOrderServiceClient", 14),
        (f"go:{path}#OrderRequest", 15),
        ("go:github.com/acme/lib/util#Do", 16),
        ("go:google.golang.org/protobuf/proto#Marshal", 17),
    ]


def test_an_unaliased_go_import_is_used_by_the_name_go_tooling_assumes() -> None:
    text = (
        "package db\n\nimport (\n"
        '\t"github.com/jackc/pgx/v5"\n'
        '\t"gopkg.in/yaml.v3"\n'
        '\t"github.com/mattn/go-sqlite3"\n'
        '\t"k8s.io/api/core/v1"\n'
        ")\n\nfunc f() {\n"
        "\tpgx.Connect(ctx, dsn)\n\tyaml.Unmarshal(b, &v)\n\tsqlite3.Version()\n\tv1.Pod{}\n}\n"
    )
    assert _names("db/db.go", text, "pkg_import") == [
        "go:github.com/jackc/pgx/v5#Connect",
        "go:gopkg.in/yaml.v3#Unmarshal",
        "go:github.com/mattn/go-sqlite3#Version",
        "go:k8s.io/api/core/v1#Pod",
    ]
    # a module's major version is no generated package; an API version directory is one
    dotted = "k8s.io.api.core.v1"
    assert _names("db/db.go", text, "idl_ref") == [
        *_proto("proto", dotted, "Pod", dotted, "api.core.v1", "core.v1"),
        "proto:k8s.io/api/core/v1.Pod",
    ]


def test_comments_in_a_go_import_block_name_nothing() -> None:
    text = (
        "package db\n\nimport (\n"
        '\t// "github.com/acme/old"\n'
        '\t"github.com/lib/pq" // the driver (registers itself)\n'
        '\t/* "github.com/acme/older" */\n'
        '\t"github.com/acme/store"\n'
        ")\n\nfunc f() {\n\told.Open()\n\tolder.Open()\n\tpq.Open()\n\tstore.Open()\n}\n"
    )
    assert _facts("db/db.go", text) == [
        ("pkg_import", "go:github.com/lib/pq#Open", 13, 0.9),
        ("pkg_import", "go:github.com/acme/store#Open", 14, 0.9),
    ]


@pytest.mark.parametrize(
    "path",
    [
        "github.com/golang/protobuf/proto",
        "github.com/gogo/protobuf/proto",
        "github.com/gogo/protobuf/jsonpb",
        "github.com/cosmos/gogoproto/proto",
    ],
)
def test_a_protobuf_runtime_import_is_no_idl_reference(path: str) -> None:
    name = path.rpartition("/")[2]
    text = f'package main\n\nimport "{path}"\n\nfunc f() {{\n\t{name}.Marshal(m)\n}}\n'
    assert _facts("main.go", text) == [("pkg_import", f"go:{path}#Marshal", 6, 0.9)]


# ------------------------------------------------------------------ Java

JAVA = "src/main/java/com/acme/shop/BillingGateway.java"
BILLING_GATEWAY = """import org.springframework.web.client.RestTemplate;
import org.springframework.web.reactive.function.client.WebClient;
class BillingGateway {
  private final RestTemplate rest;
  private final WebClient web;
  Invoice invoice(long id) { return rest.getForObject("http://billing/api/invoices/{id}", Invoice.class, id); }
  void pay(long id) { rest.exchange("/api/invoices/" + id + "/pay", HttpMethod.POST, null, Void.class); }
  Mono<Invoice> later(long id) { return web.get().uri("/api/invoices/{id}", id).retrieve().bodyToMono(Invoice.class); }
}
"""


def test_java_rest_template_web_client_and_rest_client() -> None:
    """An absolute URL is `M /p` with its tails; a path alone is read after the unknown base
    every Java client sets elsewhere (`^M /p`)."""
    assert _facts(JAVA, BILLING_GATEWAY) == [
        ("http_call", "GET /api/invoices/{}", 6, 1.0),
        ("http_call", "~GET /invoices/{}", 6, 0.6),
        ("http_call", "^POST /api/invoices/{}/pay", 7, 0.8),
        ("http_call", "^GET /api/invoices/{}", 8, 0.8),
    ]
    rest_client = (
        "class Users {\n  Users(RestClient http) { this.http = http; }\n"
        '  User one(long id) { return this.http.method(HttpMethod.DELETE).uri("users/{id}", id)'
        ".retrieve().body(User.class); }\n}\n"
    )
    assert _facts(JAVA, rest_client) == [("http_call", "^DELETE /users/{}", 3, 0.8)]


def test_java_clients_only_on_declared_receivers() -> None:
    """A call counts only on a name the file declares with a client type; `\\b` keeps
    `TestRestTemplate` out."""
    text = (
        "class C {\n  RestTemplate rest;\n  WebClient web;\n  Map<String, Object> cache;\n"
        "  TestRestTemplate t;\n  Other o;\n"
        '  void f(Object v) { cache.put("/x/y", v); t.getForObject("/x/y", String.class); }\n'
        '  void g() { o.get().uri("/x/y"); rest.delete("/x/z"); }\n}\n'
    )
    assert _facts(JAVA, text) == [("http_call", "^DELETE /x/z", 8, 0.8)]


def test_java_exchange_needs_a_spelled_method() -> None:
    text = (
        "class C {\n  RestOperations rest;\n"
        '  void f(HttpMethod method) { rest.exchange("/x/y", method, null, String.class); '
        'rest.execute("/x/y", HttpMethod.TRACE, null, null); }\n}\n'
    )
    # a variable method names no verb, and `TRACE` is no method a route facet names
    assert _facts(JAVA, text) == []


def test_java_string_format_url() -> None:
    text = (
        "class C {\n  RestTemplate rest;\n"
        '  void f() { rest.getForObject(String.format("%s/users/%d", base, id), User.class); }\n'
        '  void g() { rest.getForObject("""\n    /users\n    """, User.class); }\n}\n'
    )
    # a text block's indentation and line rules are not read
    assert _facts(JAVA, text) == [("http_call", "^GET /users/{}", 3, 0.8)]


def test_java_call_regexes_are_linear() -> None:
    """Adversarial 1 MB texts: a dotted run before an unclosed `uri(`, and a run of
    declarations."""
    from server.code.domain.extract.http_calls import java_calls
    from tests.unit.code_fixtures import grows_linearly

    def dotted(n: int) -> None:
        text = "WebClient a;\n" + "a." * (n // 2) + "uri("
        assert java_calls(text, []) == []

    def declared(n: int) -> None:
        text = "RestTemplate x," * (n // 15) + "\nx.getForObject(url"
        assert java_calls(text, []) == []

    grows_linearly(dotted, 250_000, 1_000_000)
    grows_linearly(declared, 250_000, 1_000_000)


# ------------------------------------------------------------------ definitions


def test_proto_definitions_with_a_go_package() -> None:
    text = (
        'syntax = "proto3";\npackage acme.orders.v1;\n'
        'option go_package = "github.com/acme/apis/gen/go/acme/orders/v1;ordersv1";\n'
        "message OrderRequest {\n  string id = 1;\n}\n"
        "service OrderService {\n  rpc GetOrder(OrderRequest) returns (OrderRequest);\n}\n"
    )
    go = "proto:github.com/acme/apis/gen/go/acme/orders/v1"
    assert _facts("acme/orders/v1/orders.proto", text) == [
        ("idl_def", "proto:acme.orders.v1.OrderRequest", 4, 1.0),
        ("idl_def", "~proto:acme.orders.v1.OrderRequest", 4, 0.7),
        ("idl_def", f"{go}.OrderRequest", 4, 1.0),
        ("idl_def", "proto:acme.orders.v1.OrderService", 7, 1.0),
        ("idl_def", "~proto:acme.orders.v1.OrderService", 7, 0.7),
        ("idl_def", f"{go}.OrderService", 7, 1.0),
        ("idl_def", "proto:acme.orders.v1.OrderService.GetOrder", 8, 1.0),
        ("idl_def", "~proto:acme.orders.v1.OrderService.GetOrder", 8, 0.7),
        ("idl_def", f"{go}.OrderService.GetOrder", 8, 1.0),
    ]


def test_thrift_definitions_under_each_namespace_and_the_stem() -> None:
    text = "namespace py acme.orders\nnamespace * acme.all\nstruct Order {\n  1: string id\n}\n"
    assert _names("idl/orders.thrift", text, "idl_def") == [
        "thrift:acme.all.Order",
        "~thrift:acme.all.Order",
        "thrift:acme.orders.Order",
        "~thrift:acme.orders.Order",
        "thrift:orders.Order",
    ]


def test_graphql_schema_roots_and_object_types() -> None:
    text = (
        "schema { query: RootQuery mutation: Mutation }\n"
        "type RootQuery { orders: [Order] }\n"
        "type Mutation { placeOrder(id: ID): Order }\n"
        "type Order { id: ID }\ninput OrderInput { id: ID }\n"
    )
    assert _facts("schema.graphql", text) == [
        ("idl_def", "graphql:Query.orders", 2, 1.0),
        ("idl_def", "graphql:Mutation.placeOrder", 3, 1.0),
        ("idl_def", "graphql:Order", 4, 1.0),
    ]


def test_a_graphql_operation_file() -> None:
    text = (
        "query Orders { orders { id } }\nmutation { placeOrder(input: $x) { id } }\n"
        "fragment F on Order { id }\n{ viewer { id } }\n"
    )
    assert _facts("ops.graphql", text) == [
        ("idl_ref", "graphql:Query.orders", 1, 1.0),
        ("idl_ref", "graphql:Mutation.placeOrder", 2, 1.0),
        ("idl_ref", "graphql:Query.viewer", 4, 1.0),
    ]


def test_a_literal_grpc_path() -> None:
    text = 'conn.Invoke(ctx, "/acme.orders.v1.OrderService/GetOrder", req, resp)\n'
    assert _names("x.go", "package x\n" + text, "idl_ref") == _proto(
        "proto", "acme.orders.v1", "OrderService.GetOrder", "acme.orders.v1", "orders.v1"
    )


# ------------------------------------------------------------------ manifests


def test_manifests_publish_their_package() -> None:
    assert _facts("package.json", '{\n  "version": "1",\n  "name": "@acme/sdk"\n}\n') == [
        ("pkg_export", "npm:@acme/sdk", 3, 1.0)
    ]
    assert _facts("web/package.json", '{"name": "web", "private": true}') == []
    assert _facts(
        "pyproject.toml", '[tool.x]\nname = "no"\n\n[project]\nname = "Acme.SDK-x"\n'
    ) == [("pkg_export", "pypi:acme_sdk_x", 5, 1.0)]
    assert _facts("go.mod", "module github.com/acme/apis\n\ngo 1.22\n") == [
        ("pkg_export", "go:github.com/acme/apis", 1, 1.0)
    ]
    assert _facts("package.json", "{not json") == []


# ------------------------------------------------------------------ caps and skips


def test_a_file_states_at_most_two_hundred_facts_of_which_one_hundred_imports() -> None:
    imports = "".join(f'import {{ N{i} }} from "pkg{i}";\n' for i in range(150))
    calls = "".join(f'fetch("/v1/r{i}/x");\n' for i in range(150))
    facts = _facts("a.ts", imports + calls)
    assert len(facts) == MAX_FACETS_PER_FILE
    assert sum(k == "pkg_import" for k, *_ in facts) == MAX_IMPORTS_PER_FILE
    assert facts[MAX_IMPORTS_PER_FILE] == ("http_call", "GET /v1/r0/x", 151, 1.0)
    pf, _ = parse_for_ingest("a.ts", (imports + calls).encode())
    assert pf is not None
    numbered = contract_facets(pf, "a.ts")
    assert [f.ordinal for f in numbered if f.kind == "pkg_import"] == list(range(1, 101))
    assert [f.ordinal for f in numbered if f.kind == "http_call"][:3] == [1, 2, 3]


def test_generated_vendored_and_oversized_files_state_nothing() -> None:
    text = 'fetch("/v1/orders");\n'
    for path in (
        "gen/orders_pb.ts",
        "gen/orders_connect.ts",
        "gen/orders_pb.js",
        "node_modules/x/index.js",
        "vendor/x/a.js",
        "dist/app.js",
    ):
        assert _facts(path, text) == [], path
    for path in ("gen/orders_pb2.py", "gen/acme/ttypes.py"):
        assert _facts(path, 'requests.get("/v1/orders")\n') == [], path
    # a module whose name only ends in `ttypes` is no Thrift stub
    assert _facts("app/eventtypes.py", 'requests.get("/v1/orders")\n') == [
        ("http_call", "GET /v1/orders", 1, 1.0)
    ]
    assert _facts("a.ts", text + " " * MAX_SOURCE_BYTES) == []
