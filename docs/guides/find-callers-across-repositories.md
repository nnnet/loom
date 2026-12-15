---
title: Find who calls this across our repositories
description: Group the repositories that call each other, then ask code.callers and code.impact for the call sites in the other repositories that reach a route handler, a protobuf message or a published package's symbol.
---

# Find who calls this across our repositories

A route handler in one service is called from a frontend in another repository, and a
protobuf message is used by every service that talks to its owner. `code.callers` and
`code.impact` read one repository's call graph, so those callers are not in their
`edges`. Given a repository group, they also list the call sites in the group's other
repositories that reach the target through a contract: an HTTP route, an IDL type or
service, or a package the target is published in. This guide covers grouping the
repositories, the two calls, reading the answer and its limits.

## Before you start

- Each repository is indexed in the same org
  ([index an org's repositories](code-index-for-an-org.md)), and its index holds
  contract facts. A repository indexed before they were extracted holds none: run
  `loom code backfill --contract-facets --org <org> --namespace <namespace>` once for it. The answer
  names such a repository in `calls_not_extracted:<namespace>`.
- You read every repository of the group (`viewer`), and you maintain every one of them
  to create the group (`admin`).

## Group the repositories

A maintainer of every member creates the group once, with **New group** on the
[Repositories page](../features/code-index/repositories.md#repository-groups) or from a
terminal:

```bash
loom repo-group set checkout --member code-orders-api --member code-web --member code-billing \
  --member code-apis
```

What a group holds and who edits it are in
[repository groups](../features/code-index/repository-groups.md).

## Find the callers of a route handler

Call `code.callers` on the handler in its own namespace, with the group:

```bash
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.callers" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"code-orders-api","name":"get_order","repo_group":"checkout"}'
```

`edges` lists the callers in `code-orders-api`, as without the group. `cross_repo.rows`
lists the call sites in `code-web` and `code-billing` that call the handler's route:

```json
{
  "namespace": "code-web",
  "repo": "acme/web",
  "site": "src/orders.ts:4",
  "line_text": "return fetch(`${API}/v1/orders/${id}`);",
  "match": "http_route",
  "key": "^GET /v1/orders/{}",
  "hint": "code.read namespace=code-web path=src/orders.ts start_line=1 end_line=24"
}
```

Run the `hint` to read the site. A handler registered by name away from its definition,
such as an Express `router.get("/v1/orders", listOrders)`, a Django `path(...)` or a
Laravel `Route::get('/v1/orders/{id}', [OrderController::class, 'show'])`, is found by the
name the registration's line passes. A name inside the route's path, or one the line
calls, such as `get` in `router.get(`, is not a handler. A Laravel method is found only
when the line names it after its own class, as above or as `'OrderController@show'`: a
route that `Route::resource` registers, or one in a `Route::controller` group, is not. A
Java annotation route is found through the method its annotation is on. A Spring
functional route, such as `route().GET("/v1/orders", h::list)`, is found through the method
reference after its verb when the reference spells the handler's type
(`OrderHandler::list`, or `h` declared once as the registering method's parameter
`OrderHandler h`), its line registers one route and holds one method reference, and no
other type in the repository has that simple name; a `this::list` reference is not.

## List the repositories a change reaches

Call `code.impact` with the diff, in the namespace the diff is of:

```bash
git diff origin/main > change.diff
jq -n --rawfile diff change.diff \
  '{org:"acme", namespace:"code-apis", diff:$diff, repo_group:"checkout"}' |
  curl -fsS -X POST "$LOOM_BASE_URL/v1/code.impact" \
    -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' -d @-
```

A change inside a protobuf, Thrift or GraphQL message, enum or service lists the
references to it in the other repositories' code that uses its generated stubs (the stubs
themselves are not read). `cross_repo.per_member` counts the rows shown for each other
repository, zero included, so a repository at 0 holds no site the index matched unless
`truncated` says a cap left some targets or keys out.

## Read the answer

- The rows are a lower bound. A gateway, a rewrite, a URL built at run time or a client
  the index does not extract hides a caller, so `causes` holds `deployment_unknown`
  whenever the lookup ran. A target with no contract, or a group with no other
  repository, runs no lookup: its `note` says which.
- When the target has a contract, the whole answer is `lower_bound` and its `causes` end
  with `contract_match`.
- At most 10 sites per repository and 50 in all are shown, and at most 40 targets, 40
  changed IDL files and 400 contract keys are looked up; `truncated` says when more
  matched or some were left out.
- A repository indexed as another branch of the call's repository is not searched.
- Without `repo_group`, a call on a target with a contract, in a namespace a group holds
  beside another indexed repository, ends its `causes` with
  `cross_repo_not_searched:<group>`, and `cross_repo.note` names the call to make.

The fields, causes and limits are in
[repository groups](../features/code-index/repository-groups.md#callers-in-other-repositories).

## Troubleshooting

| Answer                                      | Cause                                                                                                                                                                    | Fix                                                                                                                                                                                                                                                                                                                               |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `calls_not_extracted:<namespace>` in causes | that repository's index holds no extracted call, reference or import                                                                                                     | if it was indexed before contract facts were extracted, run `loom code backfill --contract-facets --org <org> --namespace <namespace>`, and the cause clears within a minute; a repository with no TypeScript, JavaScript, Python, Go, protobuf, Thrift or GraphQL code, or that calls no route, IDL type or package, stays named |
| `cross_repo.keys` is 0                      | the index holds no route, IDL type or published package for the target: it has none, or the index skipped its route, such as one in a Java file it could not fully parse | call it on the handler, the message or the exported symbol itself; if the handler's file was indexed before the build that reads its routes, re-read it ([code index operations](../operations/code-index-operations.md#repairs)); the index does not see a route in a file it could not fully parse                              |
| `deadline` in `cross_repo.causes`           | the lookup ran past 1.5 seconds                                                                                                                                          | call again; the rest of the answer is whole                                                                                                                                                                                                                                                                                       |
| 422 "is not a member of repository group"   | `namespace` is not a member                                                                                                                                              | set the namespace of the target's repository                                                                                                                                                                                                                                                                                      |
| 422 on `code.callees`                       | `code.callees` takes no group                                                                                                                                            | call `code.callers` or `code.impact`                                                                                                                                                                                                                                                                                              |
| 403 "has members you cannot read"           | you cannot read a member of the group                                                                                                                                    | **Request access** on each member it names, or call again without the group                                                                                                                                                                                                                                                       |

## Related

- [Repository groups](../features/code-index/repository-groups.md)
- [Index an org's repositories for its members](code-index-for-an-org.md)
- [Code operations](../features/code-index/operations.md#structure-and-change)
