# Repository groups

A repository group is a named set of 2 to 16 code namespaces of one org, such as the services that call each other. A maintainer of every member creates, changes and deletes it, on the [Repositories page](repositories.md#repository-groups), with `loom repo-group` or with the `code.repo_group.*` operations, and a reader of every member searches them all in one call. This page covers what a group holds, who sees and edits one, the reads that take one, the commands, the limits, the refusals and the callers a group finds in other repositories. How groups are stored and kept consistent is in [repository groups architecture](../../architecture/repository-groups.md).

## What a group holds

| Field         | Holds                                                                                                                                   |
| ------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `repo_group`  | the name: lowercase letters, digits and `-`, starting with a letter or a digit, at most 63 characters                                   |
| `members`     | 2 to 16 indexed code namespaces of the org ([one namespace is one branch](overview.md#one-namespace-is-one-branch)), in the order given |
| `description` | at most 280 characters                                                                                                                  |
| `version`     | changes with every edit; send it as `if_version` to replace the group only while nobody else has changed it                             |

A namespace can be a member of several groups. `code.repos` and `code.index_status` list the groups holding each namespace you read in its `groups` field, in name order. A member whose repository is removed stays in the group: it is counted as `not_indexed` and skipped until the repository is added again.

## Who sees a group

`code.repo_group.list` answers every group of the org with a member you read, with the gate `code.repos` uses for each repository ([who can read](repositories.md#who-can-read)). With `member`, a code namespace, it answers only the groups holding it, and none when you do not read it. A token of another org is refused with 403 `token is for another org`, whether or not the org holds groups.

| Field            | In the answer                                                                                                               |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `members`        | the members you read or may request, in the group's order                                                                   |
| `unreadable`     | the members you may request: **Join** or **Request access** beside the member on the Repositories page, or `namespace.join` |
| `hidden_members` | how many members you cannot see; they are not named                                                                         |
| `not_indexed`    | how many members are no longer indexed                                                                                      |
| `readable`       | `true` when you read every indexed member                                                                                   |
| `maintainer`     | `true` when you are admin on every member, so `code.repo_group.set` and `code.repo_group.delete` accept your edit           |

## Who edits a group

`code.repo_group.set` creates a group or replaces its members and description. The caller must be admin on every member, the stored ones and the ones sent, and every member sent must be an indexed code namespace of the org. `code.repo_group.delete` needs admin on every stored member. So a maintainer of one repository can neither add it to a group of repositories it does not maintain nor remove another maintainer's repository from one.

`if_version` makes an edit conditional: `0` creates the group only if no live group has the name, and a version replaces the group only while it is at that version. Otherwise the edit answers 409 `PRECONDITION_FAILED` with `current_version`, 0 when no live group has the name: list the group again and decide.

Each edit is written to the audit log with the group, its members, the members added and removed, and, for a set, the version it wrote; the description is recorded as a digest. The row belongs to no single member, so `audit.list` over the org shows it to a platform admin or an org admin whose token claims `*`, and not to a member's readers. It names to each reader only the members `code.repos` lists to that reader, and counts the others in `hidden_members`. MCP does not serve the edits; a session lists groups with `code.repo_group.list` through `loom_op`.

`code.repo_group.list` shows an edit at once. The `groups` field of `code.repos` and `code.index_status`, and `code.callers` and `code.impact` given the group, show it within 30 seconds.

## Reads across a group

`repo_group` on a read stands for the group's indexed members, in the group's order:

| Op            | Takes `repo_group`  | Answers                                                                                             |
| ------------- | ------------------- | --------------------------------------------------------------------------------------------------- |
| `code.search` | always              | the members' rankings interleaved by rank, as for `namespaces`; `fanout.repo_group` names the group |
| `code.grep`   | in `mode: presence` | one row per member: whether it contains the pattern, with the first matching file                   |
| `code.symbol` | with `presence`     | one row per member: whether it defines the name, with the definition's path and span                |

```bash
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.grep" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"code-orders","pattern":"retry budget exhausted","mode":"presence","repo_group":"checkout"}'
```

```python
# Python SDK
from loom import Agent

async with Agent("acme", "support", "review-bot") as agent:
    hits = await agent.code.search("where is the retry budget spent?", repo_group="checkout")
    found = await agent.code.grep("retry budget exhausted", mode="presence", repo_group="checkout")
    for row in found["presence"]:
        print(row["namespace"], row["verdict"])
    # agent.code.* names no namespace: callers and impact read from the server's
    # default code namespace, so name another member through the generic call
    callers = await agent.call(
        "code.callers", namespace="code-orders", name="get_order", repo_group="checkout"
    )
```

`agent.code.search`, `grep`, `symbol`, `callers` and `impact` take `repo_group`; `agent.code.symbol` given one asks for presence.

- You must read every indexed member. A group whose members you read none of answers as a group that does not exist, so a read cannot tell you which group names are taken.
- `namespace`, when you set it, must be an indexed member, and leads the answer. `repo_group` and `namespaces` are exclusive.
- A token scoped to namespaces names a member in `namespace`, unless it reads the deployment's default code namespace (`LOOM_CODE_NAMESPACE`): the server checks the token on `namespace`, or on that default when the request names none, before it reads the group. Over MCP, the repository the plugin's connection names for the checkout leads when it is a member and is passed over otherwise, even when `namespace` names it.
- At most 8 members run at once (`LOOM_CODE_SEARCH_FANOUT_MAX_NAMESPACES`); the others wait their turn within the same 3-second deadline (`LOOM_CODE_SEARCH_FANOUT_TIMEOUT_MS`), or within the request's `deadline_ms` when that is shorter: a member that starts late gets only what is left of it. A member that has not answered by then is listed in `fanout.dropped` by `code.search`, and answers `unknown` with reason `deadline` in a presence check.
- `code.search` takes no `cursor` with a group, as with `namespaces`. A group with one indexed member left is a search of that member alone. A group search, whatever its size, carries no `lessons`.
- Each member's search writes its own trace row, as a single-namespace call does.
- The compact and plugin MCP listings leave `repo_group` out of the schema; the call accepts it.

For lines rather than a verdict, call `code.grep` or `code.symbol` again with `namespace` set to the member.

## The command

`loom repo-group` uses the stored session (`loom login`) and acts in its org, or in `--org`.

```bash
loom repo-group list
loom repo-group list --namespace code-orders --json
loom repo-group set checkout --member code-orders --member code-billing --description "Checkout path"
loom repo-group set checkout --add code-ledger --remove code-billing
loom repo-group delete checkout
```

- `list` prints one line for each group: its name, how many members you read out of those you can see or count, whether you maintain it, and its description.
- `set` with `--member` replaces the members, in the order given, and the description; without `--description` the group has none.
- `set` with `--add` and `--remove` changes the group as you read it, keeps its description unless `--description` gives one, and sends the version it read, or `--if-version` when given. When the group changed since the version it read, the command says so and exits 1: run it again. `--add` on a name no group has creates the group. A member no longer indexed is not in the list, so such an edit drops it and prints it as removed.
- `delete` asks before it deletes in a terminal, and needs `--yes` otherwise. It prints the `loom repo-group set` command that creates the group again.

The full flags are in the [CLI reference](../../reference/cli.md).

## Limits

| Limit                         | Value |
| ----------------------------- | ----- |
| Members of a group            | 2–16  |
| Characters of a member's name | 200   |
| Characters of a description   | 280   |
| Live groups of an org         | 200   |
| Members a read runs at once   | 8     |

## Refusals

| Refusal                                                                                                 | Cause                                                                                                | What to do                                                                                                                                                                                                                                 |
| ------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 403 `AUTH_INSUFFICIENT`: "you do not maintain these members of repository group"                        | you are not admin on a member, stored or sent                                                        | ask a maintainer of those repositories to make the change                                                                                                                                                                                  |
| 422 `VALIDATION_FAILED`: "not indexed code namespaces of org"                                           | a member sent is not an indexed code namespace of the org                                            | add the repository first ([adding repositories](repositories.md)), or correct the name                                                                                                                                                     |
| 422 `VALIDATION_FAILED`: "needs at least 2 distinct members"                                            | fewer than 2 members once blanks and repeats are dropped                                             | name two or more                                                                                                                                                                                                                           |
| 422 `VALIDATION_FAILED`: "this org has 200 repository groups"                                           | the org is at its limit                                                                              | delete a group first                                                                                                                                                                                                                       |
| 409 `PRECONDITION_FAILED`                                                                               | `if_version` is not the live version                                                                 | list the group again and send its `current_version`, or 0 to create it                                                                                                                                                                     |
| 404 `RESOURCE_NOT_FOUND` on `code.repo_group.delete`                                                    | no live group has the name                                                                           | list the groups                                                                                                                                                                                                                            |
| 503 `OVERLOADED`: "another repository group edit in org"                                                | another edit of the org's groups ran for more than 5 seconds                                         | retry                                                                                                                                                                                                                                      |
| 404 `RESOURCE_NOT_FOUND` on a read: "no repository group"                                               | no live group has the name, or you read none of its members                                          | list the groups you see with `code.repo_group.list`                                                                                                                                                                                        |
| 403 `AUTH_INSUFFICIENT` on a read: "has members you cannot read" or "has N repositories you cannot see" | you cannot read a member of the group                                                                | **Request access** on each named member, or call again without `repo_group`; `code.search` and `code.grep` name the `namespaces=[…]` of the members you read; `code.diagram`, which draws the group itself, offers only the access request |
| 400 `IDENTITY_INCOMPLETE`: "scoped token requires org and namespace in the request body"                | a token scoped to namespaces named no `namespace`, and the deployment sets no default code namespace | pass one of the group's members as `namespace`                                                                                                                                                                                             |
| 422 `VALIDATION_FAILED`: "repo_group and namespaces are exclusive"                                      | a read sent both                                                                                     | send one                                                                                                                                                                                                                                   |
| 422 `VALIDATION_FAILED`: "is not an indexed member of repository group"                                 | the read's `namespace` is not a member, or its repository is no longer indexed                       | pass one of its members as `namespace`                                                                                                                                                                                                     |
| 422 `VALIDATION_FAILED`: "repo_group works in mode 'presence'" (or "with presence: true")               | `code.grep` outside presence mode, `code.symbol` without `presence`                                  | ask for presence, or call with `namespace` set to one member                                                                                                                                                                               |

The 403 on an edit names each refused member that `code.repos` lists to you, and every member you typed, and counts the others. A member you typed is named the same way whether it exists or not, so an edit does not tell you which namespaces exist. Group names are unique in the org, so an edit of a group you read no member of still tells you that the name is taken and how many of its members you cannot see. The 403 on a read names only the members you may request, and counts the members you cannot see. A read checks that you read the group before it checks `namespace`, so it never tells you the members of a group you cannot use.

## Callers in other repositories

`code.callers` and `code.impact` given `repo_group` add a `cross_repo` block: the call sites in the group's other repositories that reach the target through a contract. The target is the symbol `code.callers` names, or the definitions a `code.impact` change touches, with the messages, enums and services of the IDL files it changes.

| The target                                                                                        | `match`          | Matched against                                                                                                                 |
| ------------------------------------------------------------------------------------------------- | ---------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| serves an HTTP route: a route declared inside its span, or a handler registered by name elsewhere | `http_route`     | the HTTP calls of the route's path, path parameters normalised, behind a base URL too                                           |
| defines a protobuf, Thrift or GraphQL message, enum, service or method                            | `idl`            | the references to it by qualified name in the code that uses it through its generated stubs (the stubs themselves are not read) |
| is in a published package (`package.json`, `pyproject.toml`, `go.mod`)                            | `package_export` | the imports of the package and the symbol, or of its class for a method                                                         |

A handler registered by name elsewhere is one the route's registration line passes by name, such as `listOrders` in an Express `router.get('/v1/orders', listOrders)` or `views.list_orders` in a Django `path(...)`. A Laravel controller method also counts when the line names it after its own class, under any namespace: `[OrderController::class, 'show']` or `'OrderController@show'`; a quoted `show` alone, such as a view's name, or another class's `show` does not. A Laravel route registered by `Route::resource` or `Route::apiResource`, or to an invokable controller, names no method, and one in a `Route::controller` group names its method without its class, so neither links to a method. A Java annotation route is found through the method its annotation is on. A Spring functional route, such as `route().GET("/v1/orders", h::list)`, is found through the method reference after its verb when the reference spells the handler's type (`OrderHandler::list`, or `h` declared once as the registering method's parameter `OrderHandler h`), its line registers one route and holds one method reference, and no other type in the repository has that simple name; a `this::list` reference is not.

```bash
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.callers" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"code-orders","name":"get_order","repo_group":"checkout"}'
```

Each row of `cross_repo.rows` is one call site:

| Field       | Holds                                                                        |
| ----------- | ---------------------------------------------------------------------------- |
| `namespace` | the member that holds the site                                               |
| `repo`      | its repository                                                               |
| `site`      | `path:line`                                                                  |
| `line_text` | the site's line, at most 200 characters; empty when no chunk maps it         |
| `match`     | `http_route`, `idl` or `package_export`                                      |
| `key`       | the contract key that matched, such as `^GET /v1/orders/{}`                  |
| `hint`      | the `code.read` call that shows the site, with `namespace` set to the member |

The block also carries `per_member`, the rows shown for each other member, zero included; `keys`, how many contract keys the target has; `note`, the block in words; `truncated`; and `causes`:

| Cause                          | Means                                                                                                                                                                                                                                                                                                                                                                       |
| ------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `contract_match`               | rows were found                                                                                                                                                                                                                                                                                                                                                             |
| `deployment_unknown`           | the lookup ran: a gateway, a rewrite, a dynamic URL or a client the index does not extract hides a caller                                                                                                                                                                                                                                                                   |
| `truncated`                    | a member had more than 10 sites, the 50 in all cut some, or past 40 targets, 40 changed IDL files or 400 contract keys some were not looked up                                                                                                                                                                                                                              |
| `calls_not_extracted:<member>` | the member holds no extracted call, reference or import (at most 5 named); a member indexed before contract facts were extracted needs `loom code backfill --contract-facets`, after which the cause clears within a minute, and one with no TypeScript, JavaScript, Python, Go, protobuf, Thrift or GraphQL code, or that calls no route, IDL type or package, stays named |
| `deadline`                     | the lookup ran past 1.5 seconds and answered nothing                                                                                                                                                                                                                                                                                                                        |

The block is always `lower_bound`. When the target has a contract key, the answer's own `epistemic` is `lower_bound` too and its `causes` end with `contract_match`, since callers in other repositories are not in `edges`. A member that indexes the same repository as the call's namespace, another branch of it, is not searched. A lookup that fails answers `deployment_unknown` and lists `code_index: cross_repo_failed` in `degraded`; one past its deadline lists `code_index: cross_repo_deadline`. The rest of the answer is the same either way.

Without `repo_group`, a call whose target has a contract key, in a namespace a group holds beside another indexed repository, says which groups it did not search: its `causes` end with `cross_repo_not_searched:<group>` (at most 3 groups, in name order), and `cross_repo` holds no rows and a `note` naming the call to make. Such a call reads no line text, and a check that fails or runs past its deadline adds nothing to the answer, `degraded` included. The callers in `code.symbol`'s lead block and the impact read of a review brief make no such check.

- `namespace` must be a member of the group; a call outside it answers 422 "is not a member of repository group". It is checked after you are known to read the group.
- A group with a member you cannot read is refused with 403, as for the other reads, without the `namespaces=[…]` suggestion.
- `code.callees` refuses `repo_group` with 422: cross-repository edges are callers.
- The compact and plugin MCP listings leave `repo_group` out of the schema; the call accepts it.

| Limit                              | Value |
| ---------------------------------- | ----- |
| Targets a lookup keys              | 40    |
| Contract keys a lookup matches     | 400   |
| Sites shown per member             | 10    |
| Sites shown in all                 | 50    |
| Characters of a site's line        | 200   |
| Groups a not-searched answer names | 3     |
| The lookup's deadline              | 1.5 s |

## A group's services

`code.diagram` with `kind: "service"` draws the group as one Mermaid flowchart: a node per
member and a dotted edge from a member to each other member whose HTTP routes it calls,
whose IDL types it uses or whose published package it imports, labelled with the
contract kind and the call sites. Edges come from the same contract facts as the
`cross_repo` block, so they are a lower bound in the same way; a member that indexes
another branch of the same repository draws no edge to it.

```bash
curl -fsS -X POST "$LOOM_BASE_URL/v1/code.diagram" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"code-orders","kind":"service","repo_group":"checkout"}'
```

- `namespace`, when you set it, must be a member, checked after you are known to read
  the group, and its node is highlighted; without it, no node is. Over MCP, the
  repository the plugin's connection names for the checkout is highlighted when it is a
  member and is passed over otherwise, even when `namespace` names it.
- A group with a member you cannot read is refused with 403, naming the members you may
  ask for and counting the ones you cannot see, as for the other reads; ask a maintainer
  of those repositories for access.
- A diagram with no edge says so: a member indexed before contract facets were read
  needs `loom code backfill --contract-facets`.
- The caps, the `more` node and the reply fields are in
  [operations](operations.md#draw-a-mermaid-diagram).

## Related

- [Repository groups architecture](../../architecture/repository-groups.md)
- [Adding repositories](repositories.md)
- [Index an org's repositories for its members](../../guides/code-index-for-an-org.md)
- [Find who calls this across our repositories](../../guides/find-callers-across-repositories.md)
- [Operations reference: code](../../reference/operations/code.md)
