"""The cross-repository leg of `code.callers` and `code.impact`.

Given `repo_group`, the leg keys the call's targets (the routes served inside their
spans, the IDL names defined at their first lines, the published packages they are in)
and matches the keys against the calls, references and imports of the group's other
repositories; without it, a call whose namespace a group holds says the group was not
searched. A stubbed repository answers the leg's reads with fixed rows, and a stubbed
ClickHouse client records how the real statements would be sent.
"""

from __future__ import annotations

import asyncio
import time
from collections import Counter
from dataclasses import asdict
from datetime import datetime
from typing import Any
from unittest.mock import patch

import pytest

from server.code.api.models_repo_groups import CrossRepoBlock, CrossRepoRow
from server.code.api.models_symbol import CodeCallersInput
from server.code.app import cross_repo, groups, repos
from server.code.app.index.ingest_chunks import _chunks_for
from server.code.app.index.ingest_parse import parse_for_ingest
from server.code.app.symbol import graph as graph_mod
from server.code.app.symbol.diff import _parse_unified_diff_full
from server.code.domain import contracts
from server.code.domain.extract.chunker import continuation_prefixes
from server.code.domain.extract.java_routes import FUNCTIONAL_CONFIDENCE
from server.code.domain.index.epistemic import Envelope
from server.code.domain.index.grep_plan import GREP_FINAL_SETTINGS
from server.code.domain.repo_groups import GroupRecord
from server.code.store import repo_groups as group_store
from server.code.store.index import CodeRepo
from server.code.store.index.contracts import FACET_ROWS_LIMIT
from server.core import ch as ch_mod
from server.core.errors import AuthInsufficientError, NotFoundError, ValidationError
from server.core.ttl_cache import clear_all
from server.observability import degradations
from server.observability.budget_shape import current_budget_shape
from tests.unit import test_code_structural_verdicts as verdicts
from tests.unit.test_code_structural_verdicts import (  # noqa: F401 — the fixture pins org/ns
    _impact,
    _intel_on,
)

ORG = "o"
API = "n"  # the namespace the settings below default a code call to
# Each member's repository and the key two entries of one repository share.
REPOS = {
    API: ("acme/orders-api", "github.com/acme/orders-api"),
    "web": ("acme/web", "github.com/acme/web"),
    "mobile": ("acme/mobile", "github.com/acme/mobile"),
    "docs-site": ("acme/docs", "github.com/acme/docs"),
    "orders-fork": ("acme/orders-api", "github.com/acme/orders-api"),
}

GET_ORDER = {
    "symbol_id": "s1",
    "qualified_name": "app.orders::get_order",
    "name": "get_order",
    "kind": "function",
    "path": "app/orders.py",
    "start_line": 9,
    "end_line": 10,
    "tier": "treesitter",
    "signature": "",
    "language": "python",
}
LIST_ORDERS = {
    "qualified_name": "app.views::list_orders",
    "name": "list_orders",
    "kind": "function",
    "path": "app/views.py",
    "start_line": 5,
    "end_line": 8,
}
ORDER_REQUEST = {
    "qualified_name": "acme.orders.v1.orders::OrderRequest",
    "name": "OrderRequest",
    "kind": "struct",
    "path": "acme/orders/v1/orders.proto",
    "start_line": 4,
    "end_line": 12,
}
ROUTE_KEY = "^GET /v1/orders/{}"


def _route(path: str, line: int, name: str, confidence: float = 1.0) -> dict[str, Any]:
    return {
        "path": path,
        "facet_kind": "http_route",
        "name": name,
        "line": line,
        "confidence": confidence,
    }


def _idl(path: str, line: int, name: str) -> dict[str, Any]:
    return {"path": path, "facet_kind": "idl_def", "name": name, "line": line}


def _site(ns: str, path: str, line: int, name: str = ROUTE_KEY) -> dict[str, Any]:
    return {
        "namespace": ns,
        "path": path,
        "line": line,
        "facet_kind": "http_call",
        "name": name,
        "confidence": 0.9,
    }


def _chunk(path: str, start: int, lines: list[str], ns: str = "") -> dict[str, Any]:
    row = {
        "path": path,
        "start_line": start,
        "end_line": start + len(lines) - 1,
        "content": "".join(f"{line}\n" for line in lines),
        "kind": "function",
    }
    return {**row, "namespace": ns} if ns else row


class _Repo:
    """The leg's reads over fixed rows, recording each call; `route_sites` leaves out the
    Java annotation routes (`.java` sites at confidence 1), as its statement does. `slow`
    delays and `fail` raises in the named read. `types` are the type definitions
    `name_candidates` answers by simple name."""

    def __init__(
        self,
        *,
        facets: list[dict[str, Any]] | None = None,
        exports: list[tuple[str, str]] | None = None,
        route_sites: list[dict[str, Any]] | None = None,
        chunks: list[dict[str, Any]] | None = None,
        matched: list[dict[str, Any]] | None = None,
        present: set[str] | None = None,
        site_chunks: list[dict[str, Any]] | None = None,
        types: list[dict[str, Any]] | None = None,
        slow: str = "",
        fail: str = "",
    ) -> None:
        self.facets = facets or []
        self.exports = exports or []
        self.sites = route_sites or []
        self.chunks = chunks or []
        self.matched = matched or []
        self.present = present
        self.site_chunks = site_chunks or []
        self.types = types or []
        self.slow, self.fail = slow, fail
        self.definitions: list[dict[str, Any]] = []
        self.calls: list[tuple[Any, ...]] = []

    async def _read(self, name: str, *args: Any) -> None:
        self.calls.append((name, *args))
        if self.slow == name:
            await asyncio.sleep(5)
        if self.fail == name:
            raise RuntimeError(f"{name} failed")

    async def target_facets(self, org: str, ns: str, paths: list[str]) -> list[dict[str, Any]]:
        await self._read("target_facets", ns, tuple(paths))
        return [f for f in self.facets if f["path"] in paths]

    async def package_exports(self, org: str, ns: str) -> list[tuple[str, str]]:
        await self._read("package_exports", ns)
        return list(self.exports)

    async def route_sites(self, org: str, ns: str) -> list[dict[str, Any]]:
        await self._read("route_sites", ns)
        return [s for s in self.sites if not (s["path"].endswith(".java") and s["confidence"] == 1)]

    async def lines_naming(
        self, org: str, ns: str, model: str, sites: list[tuple[str, int]], name: str
    ) -> list[dict[str, Any]]:
        await self._read("lines_naming", name, tuple(sites))
        return list(self.chunks)

    async def name_candidates(
        self, org: str, ns: str, names: list[str]
    ) -> dict[str, list[tuple[str, str, str]]]:
        await self._read("name_candidates", tuple(names))
        out: dict[str, list[tuple[str, str, str]]] = {}
        for i, t in enumerate(self.types):
            if t["name"] in names:
                out.setdefault(t["name"], []).append((f"s{i}", t["qualified_name"], t["kind"]))
        return out

    async def match_contract_keys(
        self, org: str, members: list[str], keys: list[str]
    ) -> list[dict[str, Any]]:
        await self._read("match_contract_keys", tuple(members), tuple(keys))
        rows = [r for r in self.matched if r["namespace"] in members and r["name"] in keys]
        per: Counter[str] = Counter()
        out = []
        for r in rows:
            per[r["namespace"]] += 1
            if per[r["namespace"]] <= 11:
                out.append(r)
        return out

    async def consumer_kinds_present(self, org: str, members: list[str]) -> set[str]:
        await self._read("consumer_kinds_present", tuple(members))
        return set(members) if self.present is None else self.present & set(members)

    async def site_lines(
        self, org: str, model: str, sites: list[tuple[str, str, int]]
    ) -> list[dict[str, Any]]:
        await self._read("site_lines", tuple(sites))
        return list(self.site_chunks)

    async def functions_for_paths(
        self, org: str, ns: str, paths: list[str], *, kinds: tuple[str, ...], limit: int = 400
    ) -> list[dict[str, Any]]:
        await self._read("functions_for_paths", tuple(paths), kinds)
        return [r for r in self.definitions if r["path"] in paths and r["kind"] in kinds]

    def called(self, name: str) -> list[tuple[Any, ...]]:
        return [c for c in self.calls if c[0] == name]


def _record(name: str, *members: str) -> GroupRecord:
    at = datetime(2026, 1, 1)
    return GroupRecord(
        org=ORG,
        repo_group=name,
        members=members,
        description="",
        created_at=at,
        updated_at=at,
        is_deleted=False,
        version=1,
    )


GROUPS = [
    _record("orders", API, "web", "mobile"),
    _record("everything", API, "web", "mobile", "docs-site", "orders-fork"),
    _record("payments", API, "web"),
    _record("platform", API, "mobile"),
    _record("mixed", API, "web", "secret"),
    _record("elsewhere", "web", "mobile"),
]


@pytest.fixture(autouse=True)
def world(monkeypatch: pytest.MonkeyPatch) -> None:
    """The org's groups, every member configured, `secret` hidden from the caller, and
    empty caches."""

    async def groups_of_org(org: str, *, fresh: bool = False, ch: Any = None) -> list[Any]:
        # the store answers in name order
        return sorted(GROUPS, key=lambda g: g.repo_group) if org == ORG else []

    async def listing_gates(auth: Any, org: str, namespaces: Any = None) -> dict[str, Any]:
        return {ns: (None if ns == "secret" else True) for ns in namespaces or ()}

    async def scope_refusal(message: str, *a: Any) -> AuthInsufficientError:
        return AuthInsufficientError(message)

    def repositories(org: str, members: Any) -> dict[str, tuple[str, str]]:
        return {m: REPOS[m] for m in members if m in REPOS}

    monkeypatch.setattr(group_store, "groups_of_org", groups_of_org)
    monkeypatch.setattr(repos, "listing_gates", listing_gates)
    monkeypatch.setattr(groups, "scope_refusal", scope_refusal)
    monkeypatch.setattr(cross_repo, "_repositories", repositories)
    for cache in (
        groups._ORG_GROUPS,
        cross_repo._EXPORTS,
        cross_repo._ROUTE_SITES,
        cross_repo._COVERAGE,
    ):
        cache.clear()


def _envelope() -> Envelope:
    return Envelope(epistemic="exact", causes=[])


async def _merged(
    repo: Any, members: list[str], targets: list[dict[str, Any]], ns: str = API
) -> tuple[CrossRepoBlock | None, Envelope]:
    side = cross_repo.Side(members)
    env = _envelope()
    side.start(repo, ORG, ns, targets)
    try:
        return await side.merge(env), env
    finally:
        side.cancel()


# ---- target keys ----------------------------------------------------------------------


async def test_a_route_served_inside_the_target_span_keys_it_and_one_outside_does_not() -> None:
    repo = _Repo(
        facets=[
            _route("app/orders.py", 9, "GET /v1/orders/{order_id}"),
            _route("app/orders.py", 30, "POST /v1/orders"),
        ]
    )
    keys, cut = await cross_repo.target_keys(repo, ORG, API, [GET_ORDER], registration=False)
    assert keys[ROUTE_KEY] == contracts.MATCH_ROUTE and not cut
    assert not any("POST" in k for k in keys)
    assert repo.called("target_facets") == [("target_facets", API, ("app/orders.py",))]


async def test_a_registered_route_keys_a_handler_only_when_its_line_names_it_as_a_word() -> None:
    repo = _Repo(
        route_sites=[
            {"path": "app/urls.py", "line": 3, "name": "GET /v1/orders"},
            {"path": "app/urls.py", "line": 4, "name": "GET /v1/items"},
            # inside the handler's own span: not a registration
            {"path": "app/views.py", "line": 6, "name": "GET /inside"},
        ],
        chunks=[
            _chunk(
                "app/urls.py",
                1,
                [
                    "from app import views",
                    "urlpatterns = [",
                    "    path('v1/orders', views.list_orders),",
                    "    path('v1/items', views.list_orders_v2),",
                    "]",
                ],
            )
        ],
    )
    keys, _ = await cross_repo.target_keys(repo, ORG, API, [LIST_ORDERS], registration=True)
    assert "^GET /v1/orders" in keys and keys["^GET /v1/orders"] == "http_route"
    assert not any("items" in k or "inside" in k for k in keys)
    ((_, name, sites),) = repo.called("lines_naming")
    assert name == "list_orders" and sites == (("app/urls.py", 3), ("app/urls.py", 4))


_EXPRESS = [_chunk("src/routes.ts", 1, ["router.get('/v1/orders', listOrders);"])]


@pytest.mark.parametrize(
    ("target", "keyed"),
    [
        ({"qualified_name": "src.orders::listOrders", "name": "listOrders"}, True),
        # the registration call's verb is called, not passed
        ({"qualified_name": "src.orders::OrdersRepo::get", "name": "get", "kind": "method"}, False),
        # a segment of the route's path is inside a string
        ({"qualified_name": "src.orders::orders", "name": "orders"}, False),
    ],
)
async def test_a_registration_keys_the_handler_it_passes_not_its_verb_or_its_path(
    target: dict[str, Any], keyed: bool
) -> None:
    repo = _Repo(
        route_sites=[{"path": "src/routes.ts", "line": 1, "name": "GET /v1/orders"}],
        chunks=_EXPRESS,
    )
    handler = {"kind": "function", "path": "src/orders.ts", "start_line": 3, "end_line": 9}
    keys, _ = await cross_repo.target_keys(
        repo, ORG, API, [{**handler, **target}], registration=True
    )
    assert ("^GET /v1/orders" in keys) is keyed


async def test_a_registration_keys_a_method_it_passes_as_a_word_after_its_class() -> None:
    repo = _Repo(
        route_sites=[{"path": "src/routes.ts", "line": 1, "name": "GET /v1/orders"}],
        chunks=[_chunk("src/routes.ts", 1, ["router.get('/v1/orders', OrdersController.list);"])],
    )
    target = {
        "qualified_name": "src.orders::OrdersController::list",
        "name": "list",
        "kind": "method",
        "path": "src/orders.ts",
        "start_line": 3,
        "end_line": 9,
    }
    keys, _ = await cross_repo.target_keys(repo, ORG, API, [target], registration=True)
    assert "^GET /v1/orders" in keys


ORDER_SHOW = {
    "qualified_name": "app.Http.Controllers.OrderController::OrderController::show",
    "name": "show",
    "kind": "function",
    "path": "app/Http/Controllers/OrderController.php",
    "start_line": 6,
    "end_line": 9,
}
# a function of the same name: no Laravel action names it, having no class
HELPER_SHOW = {**ORDER_SHOW, "qualified_name": "app.helpers::show", "path": "app/helpers.php"}


@pytest.mark.parametrize(
    ("target", "line", "keyed"),
    [
        (ORDER_SHOW, "Route::get('/orders/{id}', [OrderController::class, 'show']);", True),
        (ORDER_SHOW, "Route::get('/orders/{id}', 'OrderController@show');", True),
        # the class under its namespace, in either quotes
        (
            ORDER_SHOW,
            r"Route::get('/orders/{id}', [\App\Http\Controllers\OrderController::class, 'show']);",
            True,
        ),
        (ORDER_SHOW, r'Route::get("/orders/{id}", "App\\Http\\OrderController@show");', True),
        (ORDER_SHOW, "$router->get('/orders/{id}', ['uses' => 'OrderController@show']);", True),
        # another class's method of the same name
        (ORDER_SHOW, "Route::get('/orders/{id}', [ShowController::class, 'show']);", False),
        (ORDER_SHOW, "Route::get('/orders/{id}', 'MyOrderController@show');", False),
        (ORDER_SHOW, "Route::get('/orders/{id}', 'OrderController@showAll');", False),
        # a quoted word in a string that names no class: a view's name
        (ORDER_SHOW, "Route::view('/orders/{id}', 'show');", False),
        (HELPER_SHOW, "Route::get('/orders/{id}', 'OrderController@show');", False),
    ],
)
async def test_a_laravel_registration_keys_the_method_it_names_after_its_class(
    target: dict[str, Any], line: str, keyed: bool
) -> None:
    repo = _Repo(
        route_sites=[{"path": "routes/web.php", "line": 2, "name": "GET /orders/{id}"}],
        chunks=[_chunk("routes/web.php", 1, ["<?php", line])],
    )
    keys, _ = await cross_repo.target_keys(repo, ORG, API, [target], registration=True)
    assert ("GET /orders/{}" in keys) is keyed


async def test_controllers_sharing_a_method_name_each_key_the_route_naming_their_class() -> None:
    """The two `show` targets share one read of the route lines."""
    user_show = {
        **ORDER_SHOW,
        "qualified_name": "app.Http.Controllers.UserController::UserController::show",
        "path": "app/Http/Controllers/UserController.php",
    }
    repo = _Repo(
        route_sites=[
            {"path": "routes/web.php", "line": 2, "name": "GET /orders/{id}"},
            {"path": "routes/web.php", "line": 3, "name": "GET /users/{id}"},
        ],
        chunks=[
            _chunk(
                "routes/web.php",
                1,
                [
                    "<?php",
                    "Route::get('/orders/{id}', [OrderController::class, 'show']);",
                    "Route::get('/users/{id}', 'UserController@show');",
                ],
            )
        ],
    )
    keys, _ = await cross_repo.target_keys(
        repo, ORG, API, [ORDER_SHOW, user_show], registration=True
    )
    assert "GET /orders/{}" in keys and "GET /users/{}" in keys
    ((_, name, _),) = repo.called("lines_naming")
    assert name == "show"


def _indexed(
    path: str, src: bytes
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """One file as the index stores it: its definitions, its `http_route` facets and its
    chunks."""
    pf, err = parse_for_ingest(path, src)
    assert pf is not None and not err
    chunks, _, facets = _chunks_for(pf, path, src, 6000)
    routes = [
        _route(path, f.line, f.name, f.confidence) for f in facets if f.kind == contracts.HTTP_ROUTE
    ]
    return [asdict(s) for s in pf.symbols], routes, [asdict(c) for c in chunks]


ORDER_CONTROLLER = b"""<?php
namespace App\\Http\\Controllers;

class OrderController extends Controller
{
    public function show(string $id)
    {
        return Order::findOrFail($id);
    }
}
"""
LARAVEL_ROUTES = b"""<?php
use App\\Http\\Controllers\\OrderController;

Route::get('/orders/{id}', [OrderController::class, 'show']);
Route::get('/legacy/orders/{id}', 'OrderController@show');
Route::get('/shows/{id}', [ShowController::class, 'show']);
Route::view('/show', 'show');
Route::resource('photos', OrderController::class);
"""


async def test_a_laravel_route_file_keys_the_controller_method_each_line_names() -> None:
    """Over the PHP lane's own rows: the route facets on the registration lines, and the
    method's class from its qualified name. Another class's `show`, a view named `show` and
    a resource route, which names no method, are not linked."""
    pytest.importorskip("tree_sitter_php")
    defs, _, _ = _indexed(ORDER_SHOW["path"], ORDER_CONTROLLER)
    _, routes, chunks = _indexed("routes/web.php", LARAVEL_ROUTES)
    (show,) = [d for d in defs if d["name"] == "show"]
    repo = _Repo(route_sites=routes, chunks=chunks)
    keys, _ = await cross_repo.target_keys(repo, ORG, API, [show], registration=True)
    assert {k for k in keys if k.startswith("GET ")} == {"GET /orders/{}", "GET /legacy/orders/{}"}


SYMFONY_CONTROLLER = b"""<?php
namespace App\\Controller;

use Symfony\\Component\\Routing\\Attribute\\Route;

class CartController
{
    #[Route('/carts/{id}', methods: ['GET'])]
    public function show(string $id)
    {
        return null;
    }
}
"""
ASPNET_CONTROLLER = b"""using Microsoft.AspNetCore.Mvc;

namespace Shop.Api;

[ApiController]
[Route("carts")]
public class CartsController : ControllerBase
{
    [HttpGet("{id}")]
    public IActionResult Show(int id) => Ok();
}
"""
SPRING_CONTROLLER = b"""package com.acme.web;

import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/carts")
public class CartsController {
    @GetMapping("/{id}")
    public String show(@PathVariable long id) { return ""; }
}
"""


@pytest.mark.parametrize(
    ("grammar", "path", "src"),
    [
        ("tree_sitter_php", "src/Controller/CartController.php", SYMFONY_CONTROLLER),
        ("tree_sitter_c_sharp", "src/Api/CartsController.cs", ASPNET_CONTROLLER),
        ("tree_sitter_java", "src/main/java/com/acme/web/CartsController.java", SPRING_CONTROLLER),
    ],
)
async def test_an_attribute_route_keys_its_method_with_no_registration_read(
    grammar: str, path: str, src: bytes
) -> None:
    """A Symfony, ASP.NET Core or Spring route attribute is inside its method's span."""
    pytest.importorskip(grammar)
    defs, facets, _ = _indexed(path, src)
    (show,) = [d for d in defs if d["name"].lower() == "show"]
    repo = _Repo(facets=facets)
    keys, _ = await cross_repo.target_keys(repo, ORG, API, [show], registration=True)
    assert "GET /carts/{}" in keys and not repo.called("route_sites")


USER_CONTROLLER = "src/main/java/com/acme/web/UserController.java"


async def test_a_java_annotation_line_is_no_registration() -> None:
    """An annotation route keys its handler through the handler's span; a word on its line
    (`method`, `value`) names no other target, in Java or in another language: `route_sites`
    leaves the route out."""
    site = _route(USER_CONTROLLER, 7, "GET /u/{id}")
    line = '    @RequestMapping(value = "/u/{id}", method = RequestMethod.GET)'
    chunk = _chunk(USER_CONTROLLER, 6, ["", line, "    User user() {"])
    repo = _Repo(route_sites=[site], chunks=[chunk])
    method = {**LIST_ORDERS, "qualified_name": "app.views::Settings::method", "name": "method"}
    value = {
        "qualified_name": "src.main.java.com.acme.web.Settings::Settings.value",
        "name": "value",
        "kind": "function",
        "path": "src/main/java/com/acme/web/Settings.java",
        "start_line": 3,
        "end_line": 5,
    }
    for target in (method, value):
        assert await cross_repo._registered_routes(repo, ORG, API, [target]) == []
    assert not repo.called("lines_naming")


async def test_a_given_up_java_route_says_the_index_holds_none() -> None:
    """A handler in a file the parser does not fully read has no route row, so no key: the
    note says what the index holds, never that the handler serves no route."""
    pytest.importorskip("tree_sitter_java")
    src = SPRING_CONTROLLER.replace(
        b"package com.acme.web;\n", b"package com.acme.web;\nimport module java.base;\n"
    )
    path = "src/main/java/com/acme/web/CartsController.java"
    pf, _ = parse_for_ingest(path, src)
    assert pf is not None and pf.tree is not None and pf.tree.root_node.has_error
    defs, facets, _ = _indexed(path, src)
    assert facets == []
    (show,) = [d for d in defs if d["name"] == "show"]
    block, env = await _merged(_Repo(facets=facets), [API, "web"], [show])
    assert block is not None and block.keys == 0 and block.causes == []
    assert block.note == cross_repo._NO_KEYS
    assert block.note.startswith("the index holds no HTTP route")
    assert "the index does not see a route it skipped" in block.note
    assert env.epistemic == "exact" and env.causes == []


JAVA_WEB = "src/main/java/com/acme/web"
ROUTER_HEAD = (
    "package com.acme.web;\n\n"
    "import static org.springframework.web.reactive.function.server.RequestPredicates.*;\n"
    "import static org.springframework.web.reactive.function.server.RouterFunctions.*;\n\n"
)
USER_ROUTER = [
    "@Bean",
    "RouterFunction<ServerResponse> userRouter(UserHandler h) {",
    '  return route().GET("/u/{id}", h::get).build();',
    "}",
]
U_ID = contracts.route_query_keys("GET /u/{id}")


def _router(members: list[str], cls: str = "UserRoutes") -> bytes:
    lines = "".join(f"  {line}\n" for line in members)
    return f"{ROUTER_HEAD}@Configuration\npublic class {cls} {{\n{lines}}}\n".encode()


def _handler(cls: str, *methods: str, package: str = "com.acme.web") -> bytes:
    body = "".join(
        f"  Mono<ServerResponse> {m}(ServerRequest r) {{ return null; }}\n" for m in methods
    )
    return f"package {package};\n\npublic class {cls} {{\n{body}}}\n".encode()


def _java_namespace(
    files: dict[str, bytes], types: tuple[dict[str, Any], ...] = ()
) -> tuple[_Repo, list[dict[str, Any]]]:
    """A namespace of Java files as the index stores them, its chunks smallest first per
    path as `lines_naming` returns them, and the definitions of its files; `name_candidates`
    answers every type the files declare and `types`."""
    defs: list[dict[str, Any]] = []
    sites: list[dict[str, Any]] = []
    chunks: list[dict[str, Any]] = []
    for path, src in files.items():
        d, r, c = _indexed(path, src)
        defs, sites, chunks = defs + d, sites + r, chunks + c
    chunks.sort(key=lambda c: (c["path"], c["end_line"] - c["start_line"]))
    declared = [d for d in defs if d["kind"] == "class"]
    return _Repo(route_sites=sites, chunks=chunks, types=declared + list(types)), defs


def _defined(defs: list[dict[str, Any]], tail: str) -> dict[str, Any]:
    (found,) = [d for d in defs if d["qualified_name"].endswith(tail)]
    return found


async def _java_keys(repo: _Repo, target: dict[str, Any]) -> list[str]:
    clear_all()  # each read is of its own namespace: no route sites cached from another
    repo.calls.clear()
    return await cross_repo._registered_routes(repo, ORG, API, [target])


PY_GET = {
    "qualified_name": "app.cache::get",
    "name": "get",
    "kind": "function",
    "path": "app/cache.py",
    "start_line": 1,
    "end_line": 2,
}


async def test_a_java_method_reference_links_only_its_own_type() -> None:
    files = {
        f"{JAVA_WEB}/UserRoutes.java": _router(USER_ROUTER),
        f"{JAVA_WEB}/UserHandler.java": _handler("UserHandler", "get"),
        f"{JAVA_WEB}/CacheService.java": _handler("CacheService", "get"),
    }
    repo, defs = _java_namespace(files)
    assert await _java_keys(repo, _defined(defs, "CacheService.get")) == []
    assert await _java_keys(repo, PY_GET) == []
    assert not repo.called("name_candidates")  # a Python target reads no owner
    assert await _java_keys(repo, _defined(defs, "UserHandler.get")) == U_ID
    assert repo.called("name_candidates") == [("name_candidates", ("UserHandler",))]
    for written, keys in (("UserHandler::get", U_ID), ("this::get", [])):
        routes = [line.replace("h::get", written) for line in USER_ROUTER]
        repo, defs = _java_namespace({**files, f"{JAVA_WEB}/UserRoutes.java": _router(routes)})
        assert await _java_keys(repo, _defined(defs, "UserHandler.get")) == keys, written
    # `this` is given up, not checked per file: the class may take `list` from an interface
    own = [
        '@Bean RouterFunction<ServerResponse> r() { return route(GET("/a"), this::list); }',
        "Mono<ServerResponse> list(ServerRequest r) { return null; }",
        "static class AdminHandler { Mono<ServerResponse> list(ServerRequest r) { return null; } }",
    ]
    repo, defs = _java_namespace({f"{JAVA_WEB}/Routes.java": _router(own, "Routes")})
    assert await _java_keys(repo, _defined(defs, "Routes.AdminHandler.list")) == []
    assert await _java_keys(repo, _defined(defs, "Routes.list")) == []


async def test_a_java_target_reads_only_java_sites_and_any_other_target_only_the_others() -> None:
    files = {
        f"{JAVA_WEB}/UserRoutes.java": _router(USER_ROUTER),
        f"{JAVA_WEB}/UserHandler.java": _handler("UserHandler", "get"),
    }
    urls = _chunk("app/urls.py", 1, ["urlpatterns = [", "    path('p/<id>', views.get),", "]"])
    p_id = contracts.route_query_keys("GET /p/{id}")
    repo, defs = _java_namespace(files)
    repo.sites.append(_route("app/urls.py", 2, "GET /p/{id}"))
    repo.chunks.append(urls)
    user_get = _defined(defs, "UserHandler.get")
    assert await _java_keys(repo, user_get) == U_ID
    assert await _java_keys(repo, PY_GET) == p_id
    # the Python line names `get` as a word, which keys no Java method
    repo.sites = [s for s in repo.sites if not s["path"].endswith(".java")]
    assert await _java_keys(repo, user_get) == []
    assert not repo.called("lines_naming")


async def test_a_java_handler_type_must_be_the_only_one_of_its_name() -> None:
    routes = [line.replace('"/u/{id}", h::get', '"/v2/users", h::list') for line in USER_ROUTER]
    files = {
        f"{JAVA_WEB}/UserRoutes.java": _router(routes),
        "src/main/java/com/acme/v1/UserHandler.java": _handler(
            "UserHandler", "list", package="com.acme.v1"
        ),
    }
    repo, defs = _java_namespace(files)
    assert await _java_keys(repo, _defined(defs, "UserHandler.list")) == (
        contracts.route_query_keys("GET /v2/users")
    )
    v2 = {
        "src/main/java/com/acme/v2/UserHandler.java": _handler(
            "UserHandler", "list", package="com.acme.v2"
        )
    }
    repo, defs = _java_namespace({**files, **v2})
    for target in ("v1.UserHandler::UserHandler.list", "v2.UserHandler::UserHandler.list"):
        assert await _java_keys(repo, _defined(defs, target)) == []
    kotlin = {
        "name": "UserHandler",
        "qualified_name": "src.main.kotlin.com.acme.v2::UserHandler",
        "kind": "class",
    }
    repo, defs = _java_namespace(files, (kotlin,))
    assert await _java_keys(repo, _defined(defs, "UserHandler.list")) == []


@pytest.mark.parametrize(
    ("members", "target", "want"),
    [
        # a field declared outside the method's chunk
        (
            ["private final UserHandler handler;", ""]
            + [line.replace("h::get", "handler::get") for line in USER_ROUTER],
            "UserHandler.get",
            [],
        ),
        # a field outside the chunk, and a loop variable, a typed lambda parameter or a
        # local of the method's body: only a parameter of the method is read, since a body's
        # declaration may be out of scope at the reference, where the field answers
        *(
            (
                [
                    "private final OrderHandler h;",
                    "UserRoutes(OrderHandler h) { this.h = h; }",
                    "@Bean",
                    "RouterFunction<ServerResponse> r(List<UserHandler> all) {",
                    f"  {declared}",
                    '  return route().GET("/o", h::list).build();',
                    "}",
                ],
                target,
                [],
            )
            for declared in (
                "for (UserHandler h : all) log(h);",
                "all.forEach((UserHandler h) -> log(h));",
                "UserHandler h = all.get(0);",
            )
            for target in ("UserHandler.list", "OrderHandler.list")
        ),
        # a parameter hides the field
        (
            [
                "private final OrderHandler h;",
                "UserRoutes(OrderHandler h) { this.h = h; }",
                "@Bean",
                "RouterFunction<ServerResponse> r(UserHandler h) {",
                '  return route().GET("/o", h::list).build();',
                "}",
            ],
            "UserHandler.list",
            contracts.route_query_keys("GET /o"),
        ),
        # type arguments one level deep, and two
        (
            [
                line.replace("(UserHandler h)", "(UserHandler<Map<String, Long>> h)")
                for line in USER_ROUTER
            ],
            "UserHandler.get",
            U_ID,
        ),
        (
            [
                line.replace("(UserHandler h)", "(UserHandler<Map<String, List<Long>>> h)")
                for line in USER_ROUTER
            ],
            "UserHandler.get",
            [],
        ),
        # a variable declared twice before the reference
        *(
            (
                [
                    "@Bean",
                    "RouterFunction<ServerResponse> r(UserHandler uh, OrderHandler oh) {",
                    "  return route()",
                    '      .path("/s", () -> { UserHandler h = uh;',
                    '          return route(GET("/a"), h::a); })',
                    '      .path("/t", () -> { OrderHandler h = oh;',
                    '          return route(GET("/o"), h::list); })',
                    "      .build();",
                    "}",
                ],
                target,
                [],
            )
            for target in ("UserHandler.list", "OrderHandler.list")
        ),
        # two route sites on one line
        *(
            (
                [
                    "@Bean",
                    "RouterFunction<ServerResponse> userRouter(UserHandler h) {",
                    '  return nest(path("/v2"), route(GET("/users"), h::list).andRoute(POST("/users"), h::create));',
                    "}",
                ],
                target,
                [],
            )
            for target in ("UserHandler.list", "UserHandler.create")
        ),
        # two route sites and one reference on one line
        (
            [
                "@Bean",
                "RouterFunction<ServerResponse> userRouter(UserHandler h) {",
                '  return route(GET("/a"), h::list).andRoute(GET("/b"), req -> ok().build());',
                "}",
            ],
            "UserHandler.list",
            [],
        ),
        # one registration over two lines
        *(
            (
                [
                    "@Bean",
                    "RouterFunction<ServerResponse> userRouter(UserHandler h) {",
                    '  return nest(path("/v2"),',
                    '      route(GET("/users"), h::list)',
                    '          .andRoute(POST("/users"), h::create));',
                    "}",
                ],
                target,
                contracts.route_query_keys(route),
            )
            for target, route in (
                ("UserHandler.list", "GET /v2/users"),
                ("UserHandler.create", "POST /v2/users"),
            )
        ),
        # a reference that belongs to the line above
        *(
            (
                [
                    "@Bean",
                    "RouterFunction<ServerResponse> userRouter(UserHandler h) {",
                    '  return route(GET("/users").and(accept(APPLICATION_JSON)),',
                    '      h::list).andRoute(POST("/users"), h::create);',
                    "}",
                ],
                target,
                [],
            )
            for target in ("UserHandler.list", "UserHandler.create")
        ),
        # a route that deduplication hides
        *(
            (
                [
                    "@Bean",
                    "RouterFunction<ServerResponse> userRouter(UserHandler h) {",
                    '  return route(GET("/u"), h::first).andRoute(GET("/u"), h::second);',
                    "}",
                ],
                target,
                [],
            )
            for target in ("UserHandler.first", "UserHandler.second")
        ),
        # a reference that is no handler, after the verb call or before it
        (
            [
                "@Bean",
                "RouterFunction<ServerResponse> userRouter(UserHandler h) {",
                '  return route().GET("/u", req -> ok().build()).filter(Auth::check).build();',
                "}",
            ],
            "Auth.check",
            [],
        ),
        (
            [
                "@Bean",
                "RouterFunction<ServerResponse> userRouter(UserHandler h) {",
                '  return route().filter(Auth::check).GET("/u", req -> ok().build()).build();',
                "}",
            ],
            "Auth.check",
            [],
        ),
        # a second call of the verb whose registration the walk gave up: it left no site
        (
            [
                "@Bean",
                "RouterFunction<ServerResponse> userRouter(UserHandler h) {",
                '  return route().GET(Paths.USERS, h::list).GET("/health", req -> ok().build()).build();',
                "}",
            ],
            "UserHandler.list",
            [],
        ),
        # a reference wrapped in another call
        (
            [
                "@Bean",
                "RouterFunction<ServerResponse> userRouter(UserHandler h) {",
                '  return route(GET("/u"), Handlers.wrap(h::show));',
                "}",
            ],
            "UserHandler.show",
            [],
        ),
    ],
)
async def test_a_java_registration_line_names_one_handler(
    members: list[str], target: str, want: list[str]
) -> None:
    methods = ("get", "list", "create", "first", "second", "show")
    files = {
        f"{JAVA_WEB}/UserRoutes.java": _router(members),
        f"{JAVA_WEB}/UserHandler.java": _handler("UserHandler", *methods),
        f"{JAVA_WEB}/OrderHandler.java": _handler("OrderHandler", "list"),
        f"{JAVA_WEB}/Auth.java": _handler("Auth", "check"),
    }
    repo, defs = _java_namespace(files)
    assert repo.sites, "the router file carries its routes"
    assert await _java_keys(repo, _defined(defs, target)) == want


@pytest.mark.parametrize(
    "lines",
    [
        # two `@Bean` methods in one chunk, the site in the second
        [
            "  @Bean RouterFunction<ServerResponse> userRouter(UserHandler h) {",
            '    return route().GET("/u", h::get).build(); }',
            "  @Bean RouterFunction<ServerResponse> orderRouter(OrderHandler h) {",
            '    return route().GET("/o", h::list).build(); }',
        ],
        # a Javadoc that names the variable: three matches of the count pattern
        [
            "  /** @param h the UserHandler h */",
            "  @Bean RouterFunction<ServerResponse> r(OrderHandler h) {",
            '    return route().GET("/o", h::list).build(); }',
        ],
    ],
)
async def test_a_java_variable_named_twice_in_its_chunk_links_nothing(lines: list[str]) -> None:
    path = f"{JAVA_WEB}/UserRoutes.java"
    files = {
        f"{JAVA_WEB}/UserHandler.java": _handler("UserHandler", "list"),
        f"{JAVA_WEB}/OrderHandler.java": _handler("OrderHandler", "list"),
    }
    repo, defs = _java_namespace(files)
    repo.sites = [_route(path, len(lines), "GET /o", FUNCTIONAL_CONFIDENCE)]
    repo.chunks = [_chunk(path, 1, lines)]
    for target in ("UserHandler.list", "OrderHandler.list"):
        assert await _java_keys(repo, _defined(defs, target)) == []
    # the same site with the variable named once: linked
    repo.chunks = [_chunk(path, 1, lines[-2:])]
    repo.sites = [_route(path, 2, "GET /o", FUNCTIONAL_CONFIDENCE)]
    assert await _java_keys(repo, _defined(defs, "OrderHandler.list")) == (
        contracts.route_query_keys("GET /o")
    )


@pytest.mark.parametrize(
    ("written", "keys"),
    [("h::list", []), ("UserHandler::list", contracts.route_query_keys("GET /o"))],
)
async def test_a_later_piece_of_a_split_java_method_reads_no_variable(
    written: str, keys: list[str]
) -> None:
    """A method longer than one chunk is split at its statements, and a later piece's
    first `{` is no parameter list: there, the loop's `UserHandler h` is out of scope at
    the reference, which names the field. A type's own name still links."""
    filler = [f'  log("{"x" * 80}{i}");' for i in range(80)]
    router = [
        "private final OrderHandler h;",
        "@Bean",
        "RouterFunction<ServerResponse> r(List<UserHandler> all) {",
        *filler,
        "  for (UserHandler h : all) {",
        "    log(h);",
        "  }",
        f'  return route().GET("/o", {written}).build();',
        "}",
    ]
    files = {
        f"{JAVA_WEB}/UserRoutes.java": _router(router),
        f"{JAVA_WEB}/UserHandler.java": _handler("UserHandler", "list"),
        f"{JAVA_WEB}/OrderHandler.java": _handler("OrderHandler", "list"),
    }
    repo, defs = _java_namespace(files)
    (site,) = repo.sites
    (piece, *_) = [
        c
        for c in repo.chunks
        if c["path"] == site["path"] and c["start_line"] <= site["line"] <= c["end_line"]
    ]
    assert piece["content"].startswith(continuation_prefixes())
    assert await _java_keys(repo, _defined(defs, "UserHandler.list")) == keys
    assert await _java_keys(repo, _defined(defs, "OrderHandler.list")) == []


@pytest.mark.parametrize(
    "lines",
    [
        ["UserHandler<" * (2**20 // 12)],
        ["UserHandler<" * (2**20 // 12), '    return route().GET("/u/{id}", h::get).build();'],
        ["UserHandler h " * (2**20 // 14), '    return route().GET("/u/{id}", h::get).build();'],
    ],
    ids=["site-line", "type-run-above", "declarations-above"],
)
async def test_a_megabyte_java_chunk_reads_in_linear_time(lines: list[str]) -> None:
    path = f"{JAVA_WEB}/UserRoutes.java"
    repo, defs = _java_namespace({f"{JAVA_WEB}/UserHandler.java": _handler("UserHandler", "get")})
    repo.sites = [_route(path, len(lines), "GET /u/{id}", FUNCTIONAL_CONFIDENCE)]
    repo.chunks = [_chunk(path, 1, lines)]
    started = time.perf_counter()
    assert await _java_keys(repo, _defined(defs, "UserHandler.get")) == []
    assert time.perf_counter() - started < 1.0


@pytest.mark.parametrize(
    ("fillers", "keys"), [(FACET_ROWS_LIMIT - 1, []), (FACET_ROWS_LIMIT - 2, U_ID)]
)
async def test_a_java_site_on_the_last_line_of_a_full_list_links_nothing(
    fillers: int, keys: list[str]
) -> None:
    """A full `route_sites` list may have cut the other sites of its last line."""
    files = {
        f"{JAVA_WEB}/UserRoutes.java": _router(USER_ROUTER),
        f"{JAVA_WEB}/UserHandler.java": _handler("UserHandler", "get"),
    }
    repo, defs = _java_namespace(files)
    (site,) = repo.sites
    repo.sites = [_route("app/urls.py", i + 1, f"GET /x{i}") for i in range(fillers)] + [site]
    assert await _java_keys(repo, _defined(defs, "UserHandler.get")) == keys


async def test_a_name_too_short_for_the_ngram_index_reads_no_registration() -> None:
    short = {**LIST_ORDERS, "qualified_name": "app.views::go", "name": "go"}
    repo = _Repo(route_sites=[{"path": "app/urls.py", "line": 3, "name": "GET /go"}])
    assert await cross_repo.target_keys(repo, ORG, API, [short], registration=True) == ({}, False)
    assert not repo.called("lines_naming") and not repo.called("route_sites")


async def test_an_idl_definition_keys_the_target_only_on_its_first_line() -> None:
    proto = ORDER_REQUEST["path"]
    repo = _Repo(
        facets=[
            _idl(proto, 4, "proto:acme.orders.v1.OrderRequest"),
            _idl(proto, 4, "~proto:v1.OrderRequest"),
            _idl(proto, 7, "proto:acme.orders.v1.OrderRequest.Line"),
        ]
    )
    keys, _ = await cross_repo.target_keys(repo, ORG, API, [ORDER_REQUEST], registration=False)
    assert keys == {"proto:acme.orders.v1.OrderRequest": "idl", "~proto:v1.OrderRequest": "idl"}


@pytest.mark.parametrize(
    "row",
    [
        {"qualified_name": "OrdersClient::get", "name": "get", "kind": "method"},
        # the fast tier stores a method as a function with its class in the name
        {"qualified_name": "src.client::OrdersClient::get", "name": "get", "kind": "function"},
    ],
)
async def test_a_method_is_keyed_under_its_class_in_a_published_package(
    row: dict[str, Any],
) -> None:
    target = {**row, "path": "src/client.ts", "start_line": 3, "end_line": 5}
    repo = _Repo(exports=[("package.json", "npm:@acme/sdk")])
    keys, _ = await cross_repo.target_keys(repo, ORG, API, [target], registration=False)
    assert keys == {"npm:@acme/sdk#OrdersClient": "package_export"}


TEST_GET_ORDER = {
    **GET_ORDER,
    "qualified_name": "tests.test_orders::test_get_order",
    "name": "test_get_order",
    "path": "tests/test_orders.py",
}
_PYPI_APP = [("pyproject.toml", "pypi:app")]


async def test_a_function_of_a_published_package_is_keyed_and_a_test_function_is_not() -> None:
    repo = _Repo(exports=_PYPI_APP)
    keyed, _ = await cross_repo.target_keys(repo, ORG, API, [GET_ORDER], registration=False)
    assert keyed == {
        "pypi:app.orders#get_order": "package_export",
        "pypi:app#get_order": "package_export",
    }
    test_keys, _ = await cross_repo.target_keys(
        repo, ORG, API, [TEST_GET_ORDER], registration=False
    )
    assert test_keys == {}


async def test_a_test_function_in_a_namespace_a_group_holds_is_not_a_missed_search() -> None:
    block, env = await _merged(_Repo(exports=_PYPI_APP), [], [TEST_GET_ORDER])
    assert block is None and env.epistemic == "exact" and env.causes == []


def test_a_top_level_function_has_no_owner() -> None:
    assert contracts.symbol_and_owner(GET_ORDER) == ("get_order", "")


def test_keys_are_capped_idl_first_and_a_key_keeps_its_first_match() -> None:
    idl = [f"proto:T{i}" for i in range(300)]
    routes = ["proto:T0", *(f"^GET /r{i}" for i in range(300))]
    keys, cut = contracts.capped_keys(routes, idl, ["npm:x#Y"])
    assert len(keys) == contracts.MAX_TARGET_KEYS == 400 and cut
    assert keys["proto:T0"] == "idl"
    assert sum(v == "http_route" for v in keys.values()) == 100 and "npm:x#Y" not in keys


def test_a_key_already_held_at_the_cap_is_no_cut() -> None:
    idl = [f"proto:T{i}" for i in range(contracts.MAX_TARGET_KEYS)]
    keys, cut = contracts.capped_keys(["proto:T0"], idl, ["proto:T1"])
    assert len(keys) == contracts.MAX_TARGET_KEYS and not cut


_PROTO_DIFF = """--- a/acme/orders/v1/orders.proto
+++ b/acme/orders/v1/orders.proto
@@ -7,2 +7,3 @@ message OrderRequest {
   string id = 1;
+  string note = 3;
   string customer = 2;
--- a/app/orders.py
+++ b/app/orders.py
@@ -9,1 +9,1 @@
-    return 1
+    return 2
"""
# The diff as code.impact parses it, which the leg places the change by.
_PROTO_HUNKS = _parse_unified_diff_full(_PROTO_DIFF)[2]


def test_a_change_is_inside_a_definition_when_it_replaces_or_adds_between_its_lines() -> None:
    inserted = cross_repo.Changed(after=(7,))
    assert inserted.touches(4, 12) and not inserted.touches(1, 7) and not inserted.touches(8, 9)
    replaced = cross_repo.Changed(removed=((12, 14),))
    assert replaced.touches(4, 12) and replaced.touches(14, 20) and not replaced.touches(1, 11)
    assert cross_repo.Changed(whole=True).touches(1, 1)


def test_only_idl_files_of_a_change_are_placed() -> None:
    changed = cross_repo._changed_idl(_PROTO_HUNKS, ["schema/api.graphql", "src/app.ts"])
    assert changed == {
        "schema/api.graphql": cross_repo.Changed(whole=True),
        "acme/orders/v1/orders.proto": cross_repo.Changed(after=(7,)),
    }


async def test_a_file_both_named_and_diffed_is_placed_by_its_hunks() -> None:
    # code.impact on a pull request sends its changed paths and its diff
    proto = ORDER_REQUEST["path"]
    changed = cross_repo._changed_idl(_PROTO_HUNKS, [proto, "app/orders.py"])
    assert changed == {proto: cross_repo.Changed(after=(7,))}
    repo = _Repo()
    other = {**ORDER_REQUEST, "qualified_name": "acme.orders.v1.orders::Other", "start_line": 14}
    repo.definitions = [ORDER_REQUEST, {**other, "end_line": 16}]
    placed, cut = await cross_repo.idl_targets(repo, ORG, API, changed)
    assert [r["qualified_name"] for r in placed] == [ORDER_REQUEST["qualified_name"]] and not cut


async def test_a_change_inside_a_message_keys_the_message_for_the_impact_leg() -> None:
    proto = ORDER_REQUEST["path"]
    repo = _Repo(
        facets=[_idl(proto, 4, "proto:acme.orders.v1.OrderRequest")],
        matched=[_site("billing", "billing/charge.py", 5, "proto:acme.orders.v1.OrderRequest")],
    )
    other = {**ORDER_REQUEST, "qualified_name": "acme.orders.v1.orders::Other", "start_line": 14}
    repo.definitions = [ORDER_REQUEST, {**other, "end_line": 16}]
    side = cross_repo.Side([API, "billing"])
    env = _envelope()
    with patch.dict(REPOS, {"billing": ("acme/billing", "github.com/acme/billing")}):
        side.start(repo, ORG, API, [], hunks=_PROTO_HUNKS)
        block = await side.merge(env)
    assert block is not None and [r.site for r in block.rows] == ["billing/charge.py:5"]
    assert block.rows[0].match == "idl" and env.causes == ["contract_match"]
    ((_, paths, _kinds),) = repo.called("functions_for_paths")
    assert paths == (proto,)


async def test_a_changed_message_is_keyed_however_many_definitions_the_change_touches() -> None:
    """The targets' cap cuts a diff's touched rows before the message the leg places, and
    says it cut them."""
    proto = ORDER_REQUEST["path"]
    repo = _Repo(
        facets=[_idl(proto, 4, "proto:acme.orders.v1.OrderRequest")],
        matched=[_site("billing", "billing/charge.py", 5, "proto:acme.orders.v1.OrderRequest")],
    )
    repo.definitions = [ORDER_REQUEST]
    touched = [
        {**GET_ORDER, "qualified_name": f"app.orders::f{i}", "name": f"f{i}", "start_line": i}
        for i in range(cross_repo.MAX_TARGETS + 5)
    ]
    side = cross_repo.Side([API, "billing"])
    with patch.dict(REPOS, {"billing": ("acme/billing", "github.com/acme/billing")}):
        side.start(repo, ORG, API, touched, hunks=_PROTO_HUNKS)
        block = await side.merge(_envelope())
    ((_, _members, keys),) = repo.called("match_contract_keys")
    assert "proto:acme.orders.v1.OrderRequest" in keys
    assert block is not None and [r.site for r in block.rows] == ["billing/charge.py:5"]
    assert block.truncated and block.causes[-1] == "truncated"


async def test_a_changed_message_is_keyed_beside_touched_routes_past_the_key_cap() -> None:
    """A touched controller whose span serves routes worth more than the 400 keys leaves
    the changed message its keys: the cap cuts routes."""
    proto = ORDER_REQUEST["path"]
    controller = {**GET_ORDER, "qualified_name": "app.orders::Orders", "end_line": 200}
    routes = [_route(GET_ORDER["path"], 10 + i, f"ANY /api/v1/orders{i}/{{id}}") for i in range(15)]
    repo = _Repo(facets=[_idl(proto, 4, "proto:acme.orders.v1.OrderRequest"), *routes])
    repo.definitions = [ORDER_REQUEST]
    side = cross_repo.Side([API, "billing"])
    with patch.dict(REPOS, {"billing": ("acme/billing", "github.com/acme/billing")}):
        side.start(repo, ORG, API, [controller], hunks=_PROTO_HUNKS)
        block = await side.merge(_envelope())
    ((_, _members, keys),) = repo.called("match_contract_keys")
    assert len(keys) == contracts.MAX_TARGET_KEYS
    assert "proto:acme.orders.v1.OrderRequest" in keys
    # the routes the cap left out are a cut, though no member matched
    assert block is not None and block.rows == [] and block.truncated
    assert block.causes == ["deployment_unknown", "truncated"]


_BILLING = {"billing": ("acme/billing", "github.com/acme/billing")}


async def test_a_consumer_of_a_target_past_the_cap_makes_the_block_truncated() -> None:
    """A member that calls only the 41st target matches nothing, and the block says the
    cap cut targets instead of answering a member at 0 as whole."""
    targets = [
        {**GET_ORDER, "qualified_name": f"app.orders::f{i}", "name": f"f{i}", "start_line": i}
        for i in range(cross_repo.MAX_TARGETS + 1)
    ]
    last = cross_repo.MAX_TARGETS
    repo = _Repo(
        facets=[_route("app/orders.py", i, f"GET /v1/orders{i}") for i in range(last + 1)],
        matched=[_site("billing", "billing/charge.py", 5, f"^GET /v1/orders{last}")],
    )
    with patch.dict(REPOS, _BILLING):
        block, env = await _merged(repo, [API, "billing"], targets)
    ((_, _members, keys),) = repo.called("match_contract_keys")
    assert not any(k.endswith(f"/v1/orders{last}") for k in keys)
    assert block is not None and block.rows == [] and block.per_member == {"billing": 0}
    assert block.truncated and block.causes == ["deployment_unknown", "truncated"]
    assert env.causes == ["contract_match"]


async def test_a_named_proto_with_more_messages_than_the_cap_is_truncated() -> None:
    """`files` places every message of a named IDL file; past the cap they are cut."""
    proto = ORDER_REQUEST["path"]
    messages = [
        {**ORDER_REQUEST, "qualified_name": f"acme.orders.v1.orders::M{i}", "start_line": i}
        for i in range(1, cross_repo.MAX_TARGETS + 2)
    ]
    repo = _Repo(facets=[_idl(proto, 1, "proto:acme.orders.v1.M1")])
    repo.definitions = messages
    side = cross_repo.Side([API, "billing"])
    with patch.dict(REPOS, _BILLING):
        side.start(repo, ORG, API, [], files=[proto])
        block = await side.merge(_envelope())
    assert block is not None and block.keys == 1
    assert block.truncated and block.causes == ["deployment_unknown", "truncated"]


async def test_changed_idl_files_past_the_cap_make_a_keyless_block_truncated() -> None:
    """Only the first 40 changed IDL files are read: past them the block is truncated,
    and with no key its note says the rest were not keyed."""
    files = [f"proto/v{i:02}.proto" for i in range(cross_repo.MAX_TARGETS + 1)]
    repo = _Repo()
    side = cross_repo.Side([API, "billing"])
    with patch.dict(REPOS, _BILLING):
        side.start(repo, ORG, API, [], files=files)
        block = await side.merge(_envelope())
    ((_, paths, _kinds),) = repo.called("functions_for_paths")
    assert paths == tuple(files[: cross_repo.MAX_TARGETS])
    assert block is not None and block.keys == 0 and not repo.called("match_contract_keys")
    assert block.truncated and block.causes == ["truncated"]
    assert block.note == cross_repo._NO_KEYS_CUT and ", and the rest were not keyed;" in block.note


async def test_without_a_group_holding_the_namespace_a_change_reads_no_definition() -> None:
    repo = _Repo()
    side = cross_repo.Side()
    with patch.object(cross_repo, "_changed_idl", wraps=cross_repo._changed_idl) as parse:
        side.start(repo, ORG, "lonely", [], hunks=_PROTO_HUNKS)
        assert await side.merge(_envelope()) is None
    assert not repo.called("functions_for_paths") and not parse.called


# ---- picking --------------------------------------------------------------------------


def test_picking_takes_ten_per_member_then_fifty_round_robin() -> None:
    members = [f"m{i}" for i in range(7)]
    rows = [_site(m, f"src/{m}.ts", line) for m in members for line in range(1, 12)]
    picked, truncated = cross_repo._pick(rows, members)
    assert len(picked) == cross_repo.MAX_ROWS == 50 and truncated
    assert [r["namespace"] for r in picked[:7]] == members
    per = Counter(r["namespace"] for r in picked)
    assert max(per.values()) <= contracts.PER_MEMBER and per["m0"] == 8 and per["m6"] == 7


def test_picking_is_truncated_only_when_a_member_had_more_or_the_total_cut() -> None:
    few = [_site(m, "src/a.ts", line) for m in ("web", "mobile") for line in (1, 2, 3)]
    assert cross_repo._pick(few, ["web", "mobile"]) == (
        [few[0], few[3], few[1], few[4], few[2], few[5]],
        False,
    )
    eleven = [_site("web", "src/a.ts", line) for line in range(1, 12)]
    picked, truncated = cross_repo._pick(eleven, ["web"])
    assert len(picked) == 10 and truncated


def test_a_member_indexing_the_same_repository_is_not_another_repository() -> None:
    members = [API, "orders-fork", "web", "retired"]
    entries = cross_repo._repositories(ORG, members)
    assert cross_repo._others(API, members, entries) == {"web": "acme/web"}


# ---- the leg --------------------------------------------------------------------------


def _orders_repo(**kw: Any) -> _Repo:
    return _Repo(facets=[_route("app/orders.py", 9, "GET /v1/orders/{order_id}")], **kw)


async def test_the_leg_lists_each_site_with_its_line_and_counts_every_member() -> None:
    repo = _orders_repo(
        matched=[_site("web", "src/orders.ts", 12), _site("web", "src/admin.ts", 4)],
        present={"web", "mobile"},
        site_chunks=[
            _chunk(
                "src/orders.ts", 10, ["", "", "  return fetch(`${API}/v1/orders/${id}`)"], "web"
            ),
            _chunk("src/admin.ts", 1, ["", "", "", "fetch(url)"], "web"),
        ],
    )
    block, env = await _merged(repo, [API, "web", "mobile", "docs-site"], [GET_ORDER])
    assert block is not None
    assert [(r.namespace, r.repo, r.site, r.match, r.key) for r in block.rows] == [
        ("web", "acme/web", "src/orders.ts:12", "http_route", ROUTE_KEY),
        ("web", "acme/web", "src/admin.ts:4", "http_route", ROUTE_KEY),
    ]
    assert block.rows[0].line_text == "return fetch(`${API}/v1/orders/${id}`)"
    assert block.rows[0].hint == (
        "code.read namespace=web path=src/orders.ts start_line=7 end_line=32"
    )
    assert block.per_member == {"web": 2, "mobile": 0, "docs-site": 0}
    assert block.causes == ["contract_match", "deployment_unknown", "calls_not_extracted:docs-site"]
    assert block.epistemic == "lower_bound" and block.keys == len(
        contracts.route_query_keys("GET /v1/orders/{order_id}")
    )
    assert "docs-site holds no extracted call" in block.note
    # the backfill helps only a repository indexed before contract facts were extracted
    assert "on a repository indexed before contract facts were extracted" in block.note
    assert block.note.endswith("or that calls no route, IDL type or package, stays named")
    # contract_match turns the in-repo answer into a lower bound
    assert env.epistemic == "lower_bound" and env.causes == ["contract_match"]
    # the match reads the other repositories only
    ((_, members, _keys),) = repo.called("match_contract_keys")
    assert members == ("web", "mobile", "docs-site")


async def test_the_causes_come_in_order_with_truncated_after_deployment_unknown() -> None:
    repo = _orders_repo(matched=[_site("web", "src/a.ts", line) for line in range(1, 13)])
    block, _ = await _merged(repo, [API, "web"], [GET_ORDER])
    assert block is not None and block.truncated and len(block.rows) == 10
    assert block.causes == ["contract_match", "deployment_unknown", "truncated"]


async def test_at_most_five_members_are_named_as_not_extracted() -> None:
    others = [f"svc-{i}" for i in range(7)]
    with patch.dict(REPOS, {m: (f"acme/{m}", f"github.com/acme/{m}") for m in others}):
        block, env = await _merged(_orders_repo(present=set()), [API, *others], [GET_ORDER])
    assert block is not None and block.rows == []
    assert block.causes == ["deployment_unknown", *(f"calls_not_extracted:{m}" for m in others[:5])]
    assert block.per_member == dict.fromkeys(others, 0)
    # keys were matched, so the in-repo answer is a lower bound even with no row
    assert env.causes == ["contract_match"]


async def test_a_member_with_matched_rows_is_never_named_as_not_extracted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The coverage read can predate a member's backfill: its matched rows show it holds
    consumer rows, and the cache keeps that. A member found holding none is read again
    after a minute."""
    puts: list[tuple[tuple[str, str], bool, float | None]] = []
    put = cross_repo._COVERAGE.put

    def recorded(key: tuple[str, str], value: bool, **kw: Any) -> None:
        puts.append((key, value, kw.get("ttl_s")))
        put(key, value, **kw)

    monkeypatch.setattr(cross_repo._COVERAGE, "put", recorded)
    repo = _orders_repo(matched=[_site("web", "src/orders.ts", 12)], present=set())
    block, _ = await _merged(repo, [API, "web", "mobile"], [GET_ORDER])
    assert block is not None and block.per_member == {"web": 1, "mobile": 0}
    assert block.causes == ["contract_match", "deployment_unknown", "calls_not_extracted:mobile"]
    assert "web" not in block.note
    assert puts == [
        ((ORG, "web"), False, cross_repo._UNCOVERED_TTL_S),
        ((ORG, "mobile"), False, cross_repo._UNCOVERED_TTL_S),
        ((ORG, "web"), True, None),
    ]
    assert cross_repo._COVERAGE.get((ORG, "web")) is True


async def test_a_target_with_no_contract_key_says_so_and_leaves_the_answer_exact() -> None:
    block, env = await _merged(_Repo(), [API, "web"], [GET_ORDER])
    assert block is not None and block.keys == 0 and block.causes == []
    assert block.note.startswith("the index holds no HTTP route")
    assert env.epistemic == "exact" and env.causes == []


def test_the_note_agrees_in_number_with_its_sites_and_keys() -> None:
    row = CrossRepoRow(
        namespace="web",
        repo="acme/web",
        site="src/orders.ts:12",
        line_text="",
        match="http_route",
        key=ROUTE_KEY,
        hint="",
    )
    note = cross_repo._matched_note
    assert note([row], 1, 1, []).startswith(
        "1 site in 1 of the group's 1 other repository matches the target's contracts;"
    )
    assert note([row, row], 2, 2, []).startswith(
        "2 sites in 1 of the group's 2 other repositories match the target's contracts;"
    )
    assert note([], 1, 2, []).startswith(
        "no site in the group's 2 other repositories matches the target's 1 contract key;"
    )
    assert note([], 3, 1, []).startswith(
        "no site in the group's 1 other repository matches the target's 3 contract keys;"
    )


async def test_a_group_with_no_other_repository_reads_nothing() -> None:
    repo = _orders_repo()
    block, env = await _merged(repo, [API, "orders-fork"], [GET_ORDER])
    assert block is not None and block.note == "no other indexed repository in the group"
    assert repo.calls == [] and env.epistemic == "exact"


async def test_past_its_deadline_the_leg_answers_the_deadline_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cross_repo, "CROSS_REPO_DEADLINE_S", 0.05)
    degradations.begin()
    block, env = await _merged(_orders_repo(slow="match_contract_keys"), [API, "web"], [GET_ORDER])
    assert block is not None and block.rows == []
    assert block.causes == ["deadline", "deployment_unknown"]
    assert block.note == "the cross-repository leg ran past its deadline"
    assert "code_index: cross_repo_deadline" in degradations.current()
    assert env.epistemic == "exact"


async def test_a_failed_read_answers_deployment_unknown_and_notes_it() -> None:
    degradations.begin()
    block, _ = await _merged(_orders_repo(fail="match_contract_keys"), [API, "web"], [GET_ORDER])
    assert block is not None and block.causes == ["deployment_unknown"]
    assert block.note == "the cross-repository leg failed"
    assert any(e.startswith("code_index: cross_repo_failed") for e in degradations.current())


# ---- not searched ---------------------------------------------------------------------


async def test_without_a_group_the_answer_names_the_group_that_holds_the_namespace() -> None:
    block, env = await _merged(_orders_repo(), [], [GET_ORDER], ns="mobile")
    assert block is not None and block.rows == [] and block.per_member == {}
    # `mobile` is in four groups; the first three in name order are named
    assert block.causes == [
        "cross_repo_not_searched:elsewhere",
        "cross_repo_not_searched:everything",
        "cross_repo_not_searched:orders",
    ]
    assert env.epistemic == "lower_bound" and env.causes == block.causes


async def test_one_group_holding_the_namespace_is_named_in_the_next_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cross_repo.groups, "org_groups", _org_groups(GROUPS[0]))
    block, env = await _merged(_orders_repo(), [], [GET_ORDER])
    assert block is not None and block.causes == ["cross_repo_not_searched:orders"]
    assert block.note == (
        "callers in repository group 'orders' were not searched; call again with repo_group=orders"
    )
    assert env.causes == ["cross_repo_not_searched:orders"]


async def test_at_most_three_groups_are_named() -> None:
    # `n` is in five groups, read in name order
    block, _ = await _merged(_orders_repo(), [], [GET_ORDER])
    assert block is not None
    assert block.causes == [
        "cross_repo_not_searched:everything",
        "cross_repo_not_searched:mixed",
        "cross_repo_not_searched:orders",
    ]
    assert "call again with repo_group set to one of them" in block.note


async def test_no_group_holding_the_namespace_reads_no_facet() -> None:
    repo = _orders_repo()
    block, env = await _merged(repo, [], [GET_ORDER], ns="lonely")
    assert block is None and repo.calls == [] and env.epistemic == "exact"


async def test_a_group_with_no_other_indexed_repository_is_not_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A call with such a group would search nothing: its other member is another
    branch of the namespace's repository, or one no longer indexed."""
    groups_of_ns = _org_groups(_record("forks", API, "orders-fork"), _record("old", API, "gone"))
    monkeypatch.setattr(cross_repo.groups, "org_groups", groups_of_ns)
    repo = _orders_repo()
    block, env = await _merged(repo, [], [GET_ORDER])
    assert block is None and repo.calls == [] and env.epistemic == "exact"
    # beside a group that has one, only that group is named
    both = _org_groups(_record("forks", API, "orders-fork"), _record("orders", API, "web"))
    monkeypatch.setattr(cross_repo.groups, "org_groups", both)
    block, _ = await _merged(repo, [], [GET_ORDER])
    assert block is not None and block.causes == ["cross_repo_not_searched:orders"]


async def test_a_target_without_keys_is_not_a_missed_search() -> None:
    block, env = await _merged(_Repo(), [], [GET_ORDER])
    assert block is None and env.epistemic == "exact"


async def test_the_not_searched_check_never_reads_registrations() -> None:
    repo = _Repo(route_sites=[{"path": "app/urls.py", "line": 3, "name": "GET /v1/orders"}])
    block, _ = await _merged(repo, [], [LIST_ORDERS])
    assert block is None
    assert not repo.called("route_sites") and not repo.called("lines_naming")


@pytest.mark.parametrize("cut", [{"slow": "target_facets"}, {"fail": "target_facets"}])
async def test_past_its_deadline_or_failed_the_not_searched_check_says_nothing(
    monkeypatch: pytest.MonkeyPatch, cut: dict[str, str]
) -> None:
    monkeypatch.setattr(cross_repo, "CROSS_REPO_DEADLINE_S", 0.05)
    degradations.begin()
    repo = _orders_repo(**cut)
    block, env = await _merged(repo, [], [GET_ORDER])
    assert repo.called("target_facets") and block is None and env.epistemic == "exact"
    assert degradations.current() == []


async def test_no_targets_and_no_group_start_nothing() -> None:
    repo = _orders_repo()
    block, _ = await _merged(repo, [], [])
    assert block is None and repo.calls == []


def _org_groups(*records: GroupRecord) -> Any:
    """The org's groups, in name order, as `groups.org_groups` answers them."""

    async def org_groups(org: str) -> tuple[GroupRecord, ...]:
        return records

    return org_groups


# ---- side_for: refusals and authorization ---------------------------------------------


async def test_callees_refuses_a_group() -> None:
    with pytest.raises(ValidationError, match="code.callees: repo_group is not supported"):
        await cross_repo.side_for("orders", ORG, API, op="code.callees")
    side = await cross_repo.side_for("", ORG, API, op="code.callees")
    assert not side.active


async def test_a_namespace_outside_the_group_is_refused_once_the_caller_reads_it() -> None:
    with pytest.raises(ValidationError, match="pass namespace set to a member"):
        await cross_repo.side_for("elsewhere", ORG, API, op="code.callers")
    # an unknown group is a 404 before the membership check
    with pytest.raises(NotFoundError, match="no repository group 'nope'"):
        await cross_repo.side_for("nope", ORG, "lonely", op="code.callers")


async def test_a_group_with_an_unreadable_member_is_refused_without_a_namespaces_clause() -> None:
    with pytest.raises(AuthInsufficientError) as caught:
        await cross_repo.side_for("mixed", ORG, API, op="code.callers")
    text = str(caught.value)
    assert "ask a maintainer of those repositories for access" in text
    assert "call again without repo_group" in text and "namespaces=" not in text


async def test_a_group_call_prices_the_group_shape() -> None:
    side = await cross_repo.side_for(" orders ", ORG, API, op="code.impact")
    assert side.members == [API, "web", "mobile"] and current_budget_shape() == "group"


# ---- the ops --------------------------------------------------------------------------


class _CallersRepo(_Repo):
    """The walk's reads for one seed with no caller, beside the leg's."""

    async def symbols_by_name(self, org: str, ns: str, name: str, limit: int = 10) -> list[Any]:
        return [GET_ORDER]

    async def symbols_by_ids(self, org: str, ns: str, ids: list[str]) -> list[Any]:
        return [GET_ORDER]

    async def members_of(self, org: str, ns: str, qns: list[str], limit: int = 64) -> list[Any]:
        return []

    async def edges_for_symbols(self, org: str, ns: str, ids: list[str], **kw: Any) -> list[Any]:
        return []

    async def all_state(self, org: str, ns: str) -> dict[str, Any]:
        return {}

    async def scip_stale_sample(self, *a: Any, **kw: Any) -> set[str]:
        return set()


def _callers(repo: _CallersRepo, **kw: Any) -> Any:
    async def no_dispatch(*a: Any, **k: Any) -> list[Any]:
        return []

    traces: list[dict[str, Any]] = []

    async def go() -> Any:
        degradations.begin()
        with (
            patch.object(graph_mod, "CodeRepo", return_value=repo),
            patch.object(graph_mod, "_dispatch_seeds", new=no_dispatch),
            patch.object(graph_mod, "schedule_code_trace", new=lambda **k: traces.append(k)),
        ):
            out = await graph_mod.handle_code_callers(
                CodeCallersInput(**{"name": "get_order", "include_ambiguous": False, **kw})
            )
        return out, degradations.current(), traces

    return asyncio.run(go())


def test_callers_with_a_group_carries_the_block_and_the_lower_bound() -> None:
    repo = _CallersRepo(
        facets=[_route("app/orders.py", 9, "GET /v1/orders/{order_id}")],
        matched=[_site("web", "src/orders.ts", 12)],
    )
    out, _, _ = _callers(repo, repo_group="orders")
    assert out.edges == [] and out.cross_repo is not None
    assert [r.site for r in out.cross_repo.rows] == ["src/orders.ts:12"]
    assert out.epistemic == "lower_bound" and "contract_match" in out.causes
    wire = out.model_dump()
    assert wire["cross_repo"]["per_member"] == {"web": 1, "mobile": 0}


def test_callers_reads_the_candidate_sites_while_the_leg_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The candidate sites never read the envelope the leg folds its causes into, so
    they are read beside the leg, not after it: a leg that answers only once they were
    read answers before its deadline."""
    read = asyncio.Event()

    async def leg(*a: Any, **kw: Any) -> CrossRepoBlock:
        await read.wait()
        return CrossRepoBlock(rows=[], per_member={"web": 0}, truncated=False, causes=[], keys=1)

    async def candidates(*a: Any, **kw: Any) -> None:
        read.set()

    monkeypatch.setattr(cross_repo, "callers_leg", leg)
    monkeypatch.setattr(graph_mod, "_spanned_candidates", candidates)
    out, notes, _ = _callers(_CallersRepo(), repo_group="orders", include_ambiguous=True)
    assert read.is_set() and out.cross_repo is not None and out.cross_repo.causes == []
    assert not [n for n in notes if "cross_repo" in n]
    assert out.causes[-1] == "contract_match"


def test_callers_answers_when_the_leg_fails() -> None:
    repo = _CallersRepo(
        facets=[_route("app/orders.py", 9, "GET /v1/orders/{order_id}")],
        fail="match_contract_keys",
    )
    out, notes, _ = _callers(repo, repo_group="orders")
    assert out.seed_symbols == ["app.orders::get_order"]
    assert out.cross_repo is not None and out.cross_repo.causes == ["deployment_unknown"]
    assert any(n.startswith("code_index: cross_repo_failed") for n in notes)


def test_callers_without_a_group_names_the_groups_not_searched_and_drops_an_empty_block(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cross_repo.groups, "org_groups", _org_groups(GROUPS[0]))
    repo = _CallersRepo(facets=[_route("app/orders.py", 9, "GET /v1/orders/{order_id}")])
    out, _, (trace,) = _callers(repo)
    assert out.causes[-1] == "cross_repo_not_searched:orders"
    assert out.cross_repo is not None and "repo_group=orders" in out.cross_repo.note
    # the trace's reason groups empty walks by why the walk is empty
    assert trace["reason"] == (",".join(out.causes[:-1]) or "no_edges_from_seeds")
    out, _, _ = _callers(_CallersRepo())
    assert out.cross_repo is None and "cross_repo" not in out.model_dump()


def test_impact_keeps_the_contract_cause_past_the_exact_verdict_reset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.app.symbol import impact as impact_mod

    async def leg(*a: Any, **kw: Any) -> CrossRepoBlock:
        return CrossRepoBlock(
            rows=[],
            per_member={"web": 0},
            truncated=False,
            causes=["deployment_unknown"],
            keys=3,
        )

    monkeypatch.setattr(impact_mod, "verdict_is_exact", lambda *a: True)
    monkeypatch.setattr(cross_repo, "callers_leg", leg)
    out, _ = _impact(monkeypatch, name="DB::A::f", repo_group="payments")
    assert out.epistemic == "lower_bound" and out.causes == ["contract_match"]
    assert out.cross_repo is not None and out.cross_repo.keys == 3


def test_impact_traces_an_empty_walk_by_the_walks_causes(monkeypatch: pytest.MonkeyPatch) -> None:
    async def not_searched(*a: Any) -> CrossRepoBlock:
        return CrossRepoBlock(
            rows=[],
            per_member={},
            truncated=False,
            causes=["cross_repo_not_searched:orders"],
            keys=1,
        )

    monkeypatch.setattr(cross_repo, "not_searched", not_searched)
    out, (trace,) = _impact(monkeypatch, name="DB::A::g")
    assert out.verdict == "no_static_callers"
    assert out.causes[-1] == "cross_repo_not_searched:orders"
    assert trace["reason"] == (",".join(out.causes[:-1]) or "no_edges_from_seeds")


def test_the_review_briefs_impact_read_names_no_group_it_did_not_search(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The brief calls code.impact in-process, and no reader of a stored brief can call
    again with `repo_group`: in a namespace a group holds, its read runs no not-searched
    check, and the brief's symbols section keeps the walk's envelope."""
    from server.code.app import review_brief
    from server.code.app.index import review_brief as rb
    from server.code.app.index import review_brief_build
    from server.code.app.symbol import impact as impact_mod

    checked: list[str] = []

    async def not_searched(
        repo: Any, org: str, ns: str, targets: Any, searchable: Any
    ) -> CrossRepoBlock:
        checked.append(ns)
        return CrossRepoBlock(
            rows=[],
            per_member={},
            truncated=False,
            causes=["cross_repo_not_searched:orders"],
            keys=1,
        )

    monkeypatch.setattr(impact_mod, "verdict_is_exact", lambda *a: True)
    monkeypatch.setattr(cross_repo, "not_searched", not_searched)
    diff = verdicts._diff("src/A.cpp", 32, "void g()")
    direct, _ = _impact(monkeypatch, diff=diff)
    assert direct.epistemic == "lower_bound" and direct.causes == ["cross_repo_not_searched:orders"]

    body = {"files": [], "diff": diff, "depth": 1, "touched_ids": True}
    with patch.object(impact_mod, "CodeRepo", return_value=verdicts._Repo()):
        impact = asyncio.run(review_brief.call_code_op("code.impact", body))
    assert checked == [API] and "cross_repo" not in impact
    assert impact["epistemic"] == "exact" and impact["causes"] == []

    inp = rb.BriefInputs(
        org=ORG,
        ns=API,
        pr_number=1,
        merge_sha="",
        title="",
        changed_paths=["src/A.cpp"],
        diff=diff,
        diff_unread=False,
    )
    section, _, _ = asyncio.run(
        review_brief_build._symbols_section(
            impact,
            impact["touched_symbols"],
            inp,
            None,
            facts=rb.parse_diff(diff),
            diff=diff,
            failed=[],
            kinds={},
        )
    )
    assert section["epistemic"] == "exact" and section["causes"] == []


# ---- how the statements go out --------------------------------------------------------


class _Client:
    """A ClickHouse client that answers each statement by the table and kind it reads
    and records the settings the real client would send it with."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
        self.sent.append((sql, ch_mod.statement_settings(sql)))
        if "code_test_facets" in sql and "IN {paths" in sql:
            return [_route("app/orders.py", 9, "GET /v1/orders/{order_id}")]
        if "LIMIT {per_member" in sql:
            return [_site("web", "src/orders.ts", 12)]
        if "LIMIT 1 BY namespace\n" in sql:
            return [{"namespace": "web"}]
        return []


@pytest.mark.parametrize("members", [[API, "web"], []])
async def test_every_leg_read_is_cut_with_the_call_and_bounded_by_the_deadline(
    members: list[str],
) -> None:
    client = _Client()
    block, _ = await _merged(CodeRepo(client), members, [GET_ORDER])
    assert block is not None
    cached = ("= 'pkg_export'", "LIMIT 1 BY namespace\n")  # the exports and coverage fills
    cut = [(sql, s) for sql, s in client.sent if not any(c in sql for c in cached)]
    assert cut and all(s.get("readonly") == 2 for _, s in cut)
    assert all(0 < s["max_execution_time"] <= 1.5 for _, s in client.sent)
    # a cache fill is every later call's answer: it is not cut with this one
    fills = [s for sql, s in client.sent if any(c in sql for c in cached)]
    assert fills and all("readonly" not in s for s in fills)
    assert "readonly" not in ch_mod.statement_settings("SELECT 1")


async def test_the_registration_read_narrows_by_ngram_and_reads_one_model() -> None:
    client = _Client()
    await CodeRepo(client).lines_naming(ORG, API, "model-x", [("app/urls.py", 3)], "list_orders")
    ((sql, _),) = client.sent
    assert "lower(content) LIKE" in sql and "position(content, {name:String}) > 0" in sql
    assert "embedding_model = {model:String}" in sql and GREP_FINAL_SETTINGS in sql


def test_the_leg_caches_are_listed() -> None:
    from server.core.ttl_cache import CACHE_NAMES

    assert {"code.pkg_exports", "code.route_sites", "code.contract_coverage"} <= CACHE_NAMES
