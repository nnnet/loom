"""`code.callers` and `code.impact` across a repository group's repositories, against a
live ClickHouse and real git repositories indexed by an in-process `loom code backfill`.

A TypeScript call of a Python route, of a Laravel route registered away from its
controller method, or of a Spring annotation route, and a Java `RestTemplate` or `WebClient`
call of a Spring route, show as callers of the route's handler, a change to a protobuf
message lists the Python and Go repositories that use it, and a call without `repo_group`
names the group it did not search. A renamed, edited or deleted client file leaves no
caller at its old path. The group is a stored row; the caller reads every configured
namespace, since authorization is the group tests' subject.

Skips without LOOM_CH_HOST (house rule).
"""

from __future__ import annotations

import argparse
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

_ROUTES = """from fastapi import APIRouter

router = APIRouter()


@router.get("/v1/orders/{order_id}")
def get_order(order_id: str):
    return {"id": order_id}
"""
_LARAVEL_ROUTES = """<?php
use App\\Http\\Controllers\\OrderController;

Route::get('/v1/orders/{id}', [OrderController::class, 'show']);
"""
_LARAVEL_CONTROLLER = """<?php
namespace App\\Http\\Controllers;

class OrderController extends Controller
{
    public function show(string $id)
    {
        return Order::findOrFail($id);
    }
}
"""
_SPRING_CONTROLLER = """package com.acme.orders;

import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1/orders")
public class OrderController {
    @GetMapping(value = "/{id}", produces = "application/json")
    public Order show(@PathVariable String id) {
        return Order.find(id);
    }
}
"""
_INVOICE_CONTROLLER = """package com.acme.billing;

import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/invoices")
public class InvoiceController {
    @GetMapping("/{id}")
    public Invoice one(@PathVariable long id) {
        return Invoice.find(id);
    }
}
"""
_BILLING_GATEWAY = """import org.springframework.web.client.RestTemplate;
import org.springframework.web.reactive.function.client.WebClient;
class BillingGateway {
  private final RestTemplate rest;
  private final WebClient web;
  Invoice invoice(long id) { return rest.getForObject("http://billing/api/invoices/{id}", Invoice.class, id); }
  void pay(long id) { rest.exchange("/api/invoices/" + id + "/pay", HttpMethod.POST, null, Void.class); }
  Mono<Invoice> later(long id) { return web.get().uri("/api/invoices/{id}", id).retrieve().bodyToMono(Invoice.class); }
}
"""
_WEB_ORDERS = """const API = process.env.API_URL;

export async function loadOrder(id: string) {
  return fetch(`${API}/v1/orders/${id}`);
}
"""
_WEB_ADMIN = """const API = process.env.API_URL;

export async function inspect(id: string) {
  const res = await fetch(`${API}/v1/orders/${id}`);
  return res.json();
}
"""
_WEB_ADMIN_EDITED = """export async function inspect(id: string) {
  return id;
}
"""
_PROTO = """syntax = "proto3";
package acme.orders.v1;

option go_package = "github.com/acme/apis/gen/go/acme/orders/v1;ordersv1";

message OrderRequest {
  string id = 1;
  string customer = 2;
}
"""
_BILLING = """from acme.orders.v1 import orders_pb2


def charge(order_id: str):
    request = orders_pb2.OrderRequest(id=order_id)
    return request
"""
_FULFIL = """package fulfil

import (
	ordersv1 "github.com/acme/apis/gen/go/acme/orders/v1"
)

func Ship(id string) *ordersv1.OrderRequest {
	return &ordersv1.OrderRequest{Id: id}
}
"""
# A field added inside `OrderRequest` (lines 6-9 of the proto).
_PROTO_DIFF = """--- a/acme/orders/v1/orders.proto
+++ b/acme/orders/v1/orders.proto
@@ -7,2 +7,3 @@ message OrderRequest {
   string id = 1;
+  string note = 3;
   string customer = 2;
"""


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=root, check=True, capture_output=True, text=True
    ).stdout.strip()


def _commit(
    root: Path, files: dict[str, str | None], *, moves: dict[str, str] | None = None
) -> str:
    """Move `moves`, write (or, for None, remove) `files`, and commit; the commit's sha."""
    for old, new in (moves or {}).items():
        (root / new).parent.mkdir(parents=True, exist_ok=True)
        _git(root, "mv", old, new)
    for path, text in files.items():
        if text is None:
            _git(root, "rm", "-q", path)
            continue
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(text)
        _git(root, "add", path)
    _git(root, "commit", "-q", "-m", "change")
    return _git(root, "rev-parse", "HEAD")


class _World:
    """The test's repositories: each a git checkout, its entry and its namespace."""

    def __init__(self, org: str, tmp_path: Path, monkeypatch: Any) -> None:
        self.org, self.tmp, self.monkeypatch = org, tmp_path, monkeypatch
        self.entries: dict[str, Any] = {}
        self.roots: dict[str, Path] = {}

    async def repository(self, name: str, files: dict[str, str]) -> str:
        """A new repository `acme/<name>` holding `files`, indexed; its namespace."""
        from server.code.domain.index.repos import RepoConfig

        root = self.tmp / name
        root.mkdir()
        _git(root, "init", "-q", "-b", "main")
        _git(root, "config", "user.email", "it@example.com")
        _git(root, "config", "user.name", "it")
        sha = _commit(root, files)
        ns = f"code-{name}-{os.urandom(3).hex()}"
        self.entries[ns] = RepoConfig(
            org=self.org,
            namespace=ns,
            repo=f"acme/{name}",
            git_dir=str(root / ".git"),
            git_remote=f"https://github.com/acme/{name}.git",
            git_branch="main",
            path_prefixes=("",),
            github_token="",
        )
        self.roots[ns] = root
        await self.backfill(ns, sha)
        return ns

    async def change(
        self, ns: str, files: dict[str, str | None], *, moves: dict[str, str] | None = None
    ) -> None:
        await self.backfill(ns, _commit(self.roots[ns], files, moves=moves))

    async def backfill(self, ns: str, commit: str) -> None:
        """`loom code backfill --commit <commit> --no-fetch --phase index` for `ns`."""
        from server.cli import code_backfill

        async def _nothing(*_a: object, **_k: object) -> None:
            return None

        cfg = self.entries[ns]
        self.monkeypatch.setattr(code_backfill, "_repo_cfg", lambda _args: cfg)
        # The test holds the connection, and the operator's pass row is not its subject.
        self.monkeypatch.setattr(code_backfill, "connect_code_plane", _nothing)
        self.monkeypatch.setattr(code_backfill, "_record_manual_pass", _nothing)
        args = argparse.Namespace(
            org=cfg.org,
            namespace=cfg.namespace,
            phase="index",
            embed=False,
            commit=commit,
            no_fetch=True,
            paths_file="",
            contract_facets=False,
            limit=0,
            concurrency=2,
            workers=1,
            edges_second_pass=False,
            no_edges_second_pass=False,
            dialect_folder_pass=False,
            embedding_model_suffix="",
        )
        assert await code_backfill._backfill(args) == 0

    async def group(self, name: str, *members: str) -> None:
        """Store repository group `name`, and let every entry be listed as readable."""
        from server.code.app import groups, repos
        from server.code.domain.index import repos as entries
        from server.code.domain.repo_groups import GroupRecord
        from server.code.store.repo_groups import write_group
        from server.core.datetimes import naive_utc_now

        now = naive_utc_now()
        record = GroupRecord(
            org=self.org,
            repo_group=name,
            members=members,
            description="",
            created_at=now,
            updated_at=now,
            is_deleted=False,
            version=1,
        )
        await write_group(record, base_version=0)
        groups._ORG_GROUPS.clear()

        async def readable(auth: Any, org: str, namespaces: Any = None) -> dict[str, bool]:
            return {ns: True for ns in self.entries if namespaces is None or ns in namespaces}

        self.monkeypatch.setattr(entries, "configured_repos", lambda: list(self.entries.values()))
        self.monkeypatch.setattr(repos, "listing_gates", readable)


@pytest.fixture
async def world(ch_client: Any, tmp_path: Path, monkeypatch: Any) -> _World:
    from server.code.app import cross_repo
    from server.core.ch import get_client
    from server.settings import settings

    monkeypatch.setattr(settings, "code_intel_enabled", True)
    await get_client().connect()
    for cache in (cross_repo._EXPORTS, cross_repo._ROUTE_SITES, cross_repo._COVERAGE):
        cache.clear()
    return _World(unique_org("crossrepo"), tmp_path, monkeypatch)


async def _callers(world: _World, ns: str, name: str = "get_order", **kw: Any) -> Any:
    from server.code.api.models_symbol import CodeCallersInput
    from server.code.app.symbol.graph import handle_code_callers

    return await handle_code_callers(CodeCallersInput(org=world.org, namespace=ns, name=name, **kw))


def _sites(out: Any) -> list[str]:
    return sorted(r.site for r in out.cross_repo.rows)


async def test_a_typescript_call_of_a_python_route_is_a_caller_of_its_handler(
    world: _World,
) -> None:
    api = await world.repository("orders-api", {"app/orders.py": _ROUTES})
    web = await world.repository("web", {"src/orders.ts": _WEB_ORDERS, "src/admin.ts": _WEB_ADMIN})
    await world.group("orders", api, web)

    out = await _callers(world, api, repo_group="orders")
    assert out.cross_repo is not None
    rows = {r.site: r for r in out.cross_repo.rows}
    assert set(rows) == {"src/orders.ts:4", "src/admin.ts:4"}
    row = rows["src/orders.ts:4"]
    assert (row.namespace, row.repo, row.match, row.key) == (
        web,
        "acme/web",
        "http_route",
        "^GET /v1/orders/{}",
    )
    assert row.line_text == "return fetch(`${API}/v1/orders/${id}`);"
    assert out.cross_repo.per_member == {web: 2}
    assert out.epistemic == "lower_bound" and "contract_match" in out.causes
    assert out.cross_repo.causes == ["contract_match", "deployment_unknown"]

    # Without the group the answer says which group it did not search.
    single = await _callers(world, api)
    assert "cross_repo_not_searched:orders" in single.causes
    assert single.epistemic == "lower_bound"
    assert single.cross_repo is not None and single.cross_repo.rows == []
    assert "repo_group=orders" in single.cross_repo.note

    # A renamed client file is a caller at its new path only.
    await world.change(web, {}, moves={"src/orders.ts": "src/api/orders.ts"})
    assert _sites(await _callers(world, api, repo_group="orders")) == [
        "src/admin.ts:4",
        "src/api/orders.ts:4",
    ]

    # A commit that removes a call takes its site out.
    await world.change(web, {"src/admin.ts": _WEB_ADMIN_EDITED})
    assert _sites(await _callers(world, api, repo_group="orders")) == ["src/api/orders.ts:4"]

    # A deleted client file leaves no caller.
    await world.change(web, {"src/api/orders.ts": None})
    out = await _callers(world, api, repo_group="orders")
    assert out.cross_repo is not None and out.cross_repo.rows == []
    assert out.cross_repo.per_member == {web: 0}


async def test_a_typescript_call_of_a_laravel_route_is_a_caller_of_its_controller_method(
    world: _World,
) -> None:
    """The route is registered in `routes/web.php`, away from the method, which the
    registration names only inside quotes after its class."""
    api = await world.repository(
        "orders-php",
        {
            "routes/web.php": _LARAVEL_ROUTES,
            "app/Http/Controllers/OrderController.php": _LARAVEL_CONTROLLER,
        },
    )
    web = await world.repository("web", {"src/orders.ts": _WEB_ORDERS})
    await world.group("orders", api, web)

    out = await _callers(world, api, "show", repo_group="orders")
    assert out.cross_repo is not None
    assert [(r.site, r.match, r.key) for r in out.cross_repo.rows] == [
        ("src/orders.ts:4", "http_route", "^GET /v1/orders/{}")
    ]


async def test_a_typescript_call_of_a_spring_route_is_a_caller_of_its_handler(
    world: _World,
) -> None:
    """The route sits on the handler's mapping annotation, under the class's prefix."""
    api = await world.repository(
        "orders-java", {"src/main/java/com/acme/orders/OrderController.java": _SPRING_CONTROLLER}
    )
    web = await world.repository("web", {"src/orders.ts": _WEB_ORDERS})
    await world.group("orders", api, web)

    out = await _callers(world, api, "show", repo_group="orders")
    assert out.cross_repo is not None
    assert [(r.site, r.match, r.key) for r in out.cross_repo.rows] == [
        ("src/orders.ts:4", "http_route", "^GET /v1/orders/{}")
    ]


async def test_a_java_client_call_of_a_spring_route_is_a_caller_of_its_handler(
    world: _World,
) -> None:
    """An absolute URL meets the route by its exact path; a path alone is read after an
    unknown base and meets it by one of the route's `^` spellings. Another verb's call on a
    longer path is no caller."""
    billing = await world.repository(
        "billing", {"src/main/java/com/acme/billing/InvoiceController.java": _INVOICE_CONTROLLER}
    )
    shop = await world.repository(
        "shop", {"src/main/java/com/acme/shop/BillingGateway.java": _BILLING_GATEWAY}
    )
    await world.group("billing", billing, shop)

    out = await _callers(world, billing, "one", repo_group="billing")
    assert out.cross_repo is not None
    path = "src/main/java/com/acme/shop/BillingGateway.java"
    assert sorted((r.namespace, r.site, r.match, r.key) for r in out.cross_repo.rows) == [
        (shop, f"{path}:6", "http_route", "GET /api/invoices/{}"),
        (shop, f"{path}:8", "http_route", "^GET /api/invoices/{}"),
    ]
    assert out.cross_repo.per_member == {shop: 2}


async def test_a_protobuf_message_change_lists_every_consuming_repository(
    world: _World,
) -> None:
    from server.code.api.models_symbol import CodeImpactInput
    from server.code.app import cross_repo
    from server.code.app.symbol.impact import handle_code_impact

    apis = await world.repository("apis", {"acme/orders/v1/orders.proto": _PROTO})
    billing = await world.repository("billing", {"billing/charge.py": _BILLING})
    fulfil = await world.repository(
        "fulfil", {"go.mod": "module github.com/acme/fulfil\n", "ship.go": _FULFIL}
    )
    await world.group("orders", apis, billing, fulfil)

    out = await handle_code_impact(
        CodeImpactInput(org=world.org, namespace=apis, diff=_PROTO_DIFF, repo_group="orders")
    )
    # a message is no function the walk seeds; the leg places the change itself
    assert out.cross_repo is not None and out.cross_repo.keys >= 1
    assert out.cross_repo.per_member[billing] >= 1 and out.cross_repo.per_member[fulfil] >= 1
    assert {r.match for r in out.cross_repo.rows} == {"idl"}
    assert "billing/charge.py:5" in {r.site for r in out.cross_repo.rows}
    assert out.epistemic == "lower_bound" and "contract_match" in out.causes

    # The group's contract edges: each consumer's sites counted once, however many of a
    # site's names match (an exact name and its `~` suffixes), and the message shown by
    # its package, never by its `go_package` import path.
    edges = await cross_repo.contract_edges(world.org, [apis, billing, fulfil])
    assert sorted((e.src_ns, e.dst_ns, e.kind, e.key, e.count) for e in edges) == sorted(
        [
            (billing, apis, "idl", "proto:acme.orders.v1.OrderRequest", 1),
            (fulfil, apis, "idl", "proto:acme.orders.v1.OrderRequest", 2),
        ]
    )
