# Repository groups

A repository group is a named set of 2 to 16 code namespaces of one org, stored in `loom.code_repo_groups`. This page describes the table, how an edit is serialized, the cache readers use, why a group and its audit rows show a caller nothing it could not already list, how a read runs on a group's members, the cross-repository leg of `code.callers` and `code.impact`, the rolling-upgrade rule and the erasure classification. What a group is from the caller's side, the commands and the refusals are in [repository groups](../features/code-index/repository-groups.md).

## The table

`loom.code_repo_groups` (`schemas/migrations/208_code_repo_groups.sql`) holds one row per `(org, repo_group)` version:

| Column                     | Holds                                                                        |
| -------------------------- | ---------------------------------------------------------------------------- |
| `org`, `repo_group`        | the key, `ORDER BY (org, repo_group)`                                        |
| `members`                  | the member namespaces, in the order the maintainer gave them                 |
| `description`              | at most 280 characters                                                       |
| `created_at`, `updated_at` | the first write of the live group, and this version's                        |
| `is_deleted`               | 1 on the version a delete writes                                             |
| `version`                  | server microseconds, `max(now, stored + 1)`: the `ReplacingMergeTree` column |

Every write carries every column, and a delete is a version with `is_deleted = 1`, so a `FINAL` read of the key answers the newest version, a deleted one included. A group created again under a deleted name continues its versions, so a client holding the old version cannot replace the new group with it.

The version is in microseconds, not nanoseconds, so it stays within 2^53 − 1, the largest integer a JavaScript client parses exactly. The dashboard sends the version it read back as `if_version`; a nanosecond version, about 1.8 × 10^18, would come back rounded to a multiple of 256, and every such edit would answer 409.

The table has no `namespace` column. When a repository is removed, `code_tables_keyed_by_namespace` (`server/code/app/index/retire.py`) purges every `loom.code_*` table that carries both `org` and `namespace`; a group that names the removed namespace must stay, because the maintainers chose its members and may add the repository again. Readers skip a member that is no longer indexed and count it in `not_indexed`.

An org holds at most 200 live groups. Every read leads with `org`, so an org's list is one short key range.

## An edit

ClickHouse has no compare-and-set, so `code.repo_group.set` and `code.repo_group.delete` (`server/code/app/repo_groups.py`) run under one lease per org, `code.repo_group/<org>` (`server.core.leases.holding`, a 30-second TTL and a 5-second wait). Under it an edit:

1. reads the stored row with `select_sequential_consistency`, so it sees another replica's last write;
2. checks `if_version` against the live version (409 `PRECONDITION_FAILED` with `current_version`, 0 when no live group has the name);
3. checks that the caller is admin on every member, the stored ones and the ones sent (`row_in_scope`, all at once; a check that cannot decide refuses);
4. checks that every member sent is an indexed code namespace of the org, and that a create stays within the org's 200 groups;
5. inserts the next version, with the deduplication token `code.repo_group:<org>:<name>:<base version>`.

Of two edits that read one version, the second waits on the lease, reads the first one's row and answers 409. The lease covers the org rather than the group, so a create's count of the org's groups sees every other create: of two creates at the org's 200th group, the second answers 422. Edits are rare, so edits of different groups waiting on each other cost little. An edit that waits longer than 5 seconds answers 503 `OVERLOADED`. The deduplication token (the table keeps `non_replicated_deduplication_window = 1000`) makes an insert whose lease ran out land at most once per base version.

The admin check runs before the indexed check, so only a caller who maintains every name sent learns which of them are not indexed, and that caller could list them anyway. A refusal names a refused member that `code.repos` lists to the caller, and every member the caller typed, with the same words whether that member is hidden, unknown or visible; the other refused members are counted.

## The cache

The `groups` field of `code.repos` and `code.index_status`, and every read that resolves a group (`server/code/app/groups.py`), read an org's group list from the process cache `code.repo_groups` (30 seconds, 256 orgs). An edit drops the org's entry on the replica that made it, and these readers show the edit within 30 seconds on every replica: a fill that began before the edit can put the old list back, and a fill's read is not sequentially consistent. Only the membership is cached: each call decides afresh which members its caller reads.

`code.repo_group.list` reads the table with `select_sequential_consistency` instead, one key range of at most 201 rows. An edit sends the version the list answered back as `if_version`, so a list served from a cache another replica's edit left stale would make that edit answer 409 for up to 30 seconds.

## Isolation

A group adds no read path to a namespace. Every decision about a member is the one `code.repos` already makes for the caller (`repos.listing_gates`): readable, request-only or hidden.

- `code.repo_group.list` answers a group only when the caller reads one of its members. It names the members the caller reads or may request, and counts the hidden ones, so the answer names no namespace `code.repos` would not list. A `member` filter on a namespace the caller does not read gets `[]`, as for a namespace no group holds. The filter is not `namespace`: both transports fill an absent `namespace` of a code op with the caller's default code namespace (`gates.with_target` over HTTP, the connection's code scope over MCP), which would narrow every unfiltered list. A token of another org is refused by the transport with 403 `token is for another org`, the same whether or not the org holds groups.
- `groups` on a `code.repos` row is stamped on readable rows only, and `code.index_status` answers only a caller who reads the namespace.
- A read that resolves a group (`groups.authorize`) answers a missing group and one whose members the caller reads none of with the same 404, so a read cannot probe group names. A group with a member the caller cannot read is refused with 403, naming the request-only members and counting the hidden ones. A gate that cannot decide lists its member request-only or hides it, as `code.repos` does, and notes `identity/listing_gate_unchecked`, so the group is refused: the path fails closed. For `code.search` and `code.grep` the refusal suggests at most as many readable members as one call fans out to (`code_search_fanout_max_namespaces`).
- An edit needs admin on every member, old and new: a maintainer of one repository cannot add it to a group of repositories it does not maintain, nor remove another maintainer's repository from one. A grant check that cannot decide refuses and marks the request unverified (`row_in_scope`).
- An edit shows a caller of the org that a group name is taken, and how many of its members the caller cannot see, even when the caller reads none of them: a delete of a missing name answers 404 and of a taken one 403 with the hidden count, a set answers that same 403, and a set with `if_version` 0 answers 409 with `current_version`. Group names are unique in the org, so a create of a taken name must fail, as a collection name does. The answer names no member the caller cannot list, and a group name holds no content. A read op cannot probe names, since `groups.authorize` answers both cases with one 404.

The transport checks the role alone (`skip_namespace_authz`, `deployment_scoped`), since a group names namespaces only its handlers can authorize.

## Reads across a group

`code.search`, and `code.grep` and `code.symbol` in presence mode, take `repo_group`. The handler resolves it with `groups.scope_of` before any other work:

1. `repo_group` with `namespaces` is refused (422).
2. `groups.authorize` decides every member (above); a refusal ends the request.
3. Only then is `namespace` checked: one the request named must be an indexed member, and it leads. Checking it after authorization keeps the 422 from telling a caller who cannot use the group whether a namespace is a member.

The namespace the request named is kept as it was validated (`_NamedNamespace`, `server/code/api/models_common.py`). The transport fills an absent `namespace` with the code plane's default only after validation (`gates.with_target`), and that default is not a member anyone chose, so it neither leads nor fails the membership check. An MCP connection that names the checkout's repository (`X-Loom-Code-Scope`) fills it before validation instead (`apply_code_scope`, `server/code/domain/scope.py`), so `groups.lead_of` compares a namespace outside the group with that scope (`current_code_scope`): the checkout's namespace leads only when it is a member and is passed over otherwise, whether the scope filled it or the arguments named it, since `lead_of` cannot tell the two apart. Any other namespace outside the group gets the 422. The service diagram (`code.diagram` with `kind: "service"`) authorizes the group and picks its highlighted member by the same two calls, and highlights no node when `lead_of` picks none.

Before the handler runs, the transport authorizes a group read as it does any code read: on `namespace`, or on the plane's default code namespace when the request names none (`gates.authz_target`). A token scoped to namespaces therefore names a member unless it reads that default; on a deployment with no default, a scoped token that names none gets 400 `IDENTITY_INCOMPLETE`.

The members then run where an explicit `namespaces` list runs: `search_fanout.fan_out` interleaves the `code.search` rankings by rank, and `presence.run` answers one verdict per member. Neither authorizes the members again, and both take up to 16, where an explicit list stays capped at `code_search_fanout_max_namespaces` (8, the wire model's cap). Each member runs as the single-namespace op with `repo_group` cleared, so it keeps its memo and writes its own trace row. A group with one indexed member left is a single-namespace call on it.

Every fan-out, a group's or a list's, runs at most `code_search_fanout_max_namespaces` members at once behind a semaphore (`search_fanout.bounded`). A member's call is made only when it holds a slot, so a member cancelled while it waits leaves no call behind. The deadline, `code_search_fanout_timeout_ms`, covers the wait, and the request's own budget (`deadline_ms` of `code.search` and `code.grep`) shortens it (`search_fanout.fanout_timeout_ms`). A member that gets its slot late is given only what is left of that budget (`search_fanout.budget_left`), so queued members never stretch the reply past it. A member still waiting or running at the deadline is cancelled and disclosed, in `fanout.dropped` for a search and as `unknown` with reason `deadline` in a presence check. The member tasks are created inside `stops_when_cut()` (`server/core/ch.py`), so their reads are sent with `readonly = 2` and ClickHouse stops each one when the deadline cancels its task, instead of running it to the read deadline.

A group read notes the budget shape `group` (`server.observability.budget_shape`), priced at 3,500 ms for each of the three ops: the fan-out deadline plus the group's authorization. The span carries `group_members`; the group's name is in the request's arguments, never in a span attribute.

## Audit

`code.repo_group.set` and `code.repo_group.delete` write one `loom.audit_log` row each: the org, the group, its sorted members, the members added and removed, whether it was created or deleted, and, for a set, the version it wrote. The description is recorded as a digest, never as text. The table itself holds no user identifier: who changed a group is in the audit log.

The row names several namespaces, so it is filed under namespace `-`, as an erasure that spans namespaces is. No member's scope reaches it: `audit.list` over the org serves it only to a caller that reads the org whole (a platform admin, or an org admin whose claim is `*`). Even such a caller may not list every member: a restricted namespace answers a caller with no grant there as an absent name. So `audit.list` and `erasure.export` answer each row with only the members `code.repos` lists to the caller named (`groups.listed_members`, one directory read for the page); the others are left out of `members`, `added` and `removed` and counted in `hidden_members` (`scoped_audit_subject`). A row whose members the caller all lists is answered as stored.

## The cross-repository leg

`code.callers` and `code.impact` given `repo_group` authorize the group as every group read does (`cross_repo.side_for`): `groups.authorize` first, then the call's `namespace` must be a member. `code.callees` refuses the field. The leg (`server/code/app/cross_repo.py`) then runs as a task beside the in-repo walk, started once the targets are known: `code.callers`' seeds, or `code.impact`'s touched rows after the messages, enums and services of the IDL files its diff or files change, which the diff shape does not touch (`idl_targets`, one read of the files' symbol rows, the change placed by the hunks `code.impact` parsed). They come first, so the 40-target cap cuts touched rows before a changed message. Only the first 40 changed IDL files are read.

1. **Other repositories.** The members other than the call's namespace whose repository key differs from its own, from one pass over the configured entries. Another branch of the same repository is not another repository.
2. **Keys.** For at most 40 targets: the `route_query_keys` of every `http_route` test facet inside a target's span, the `idl_def` names stored at a target's first line, and the `package_keys` of each target under its namespace's published packages. A function with no route in its span also takes the route of a registration line that passes it as an argument (an Express, Django or Laravel registration): the namespace's route sites outside every target, and per name of at least 3 bytes one chunk read whose `lower(content) LIKE` term the n-gram index narrows. The name counts as a word outside the line's string literals and not followed by `(`, so neither the route's path nor its registration call (`router.get(`) names a handler. A Laravel action names its method only inside quotes, so a method also counts as `'OrderController@show'` or `[OrderController::class, 'show']` with its own class, under any namespace; a quoted name without its class, such as a view's name, or after another class does not. A route site in a `.java` file links only a Java method, and a Java method links only to such a site, through a method reference that spells the handler's type (`UserHandler::list`, or `h::list` with `h` declared once as the registering method's parameter `UserHandler h`; never `this::list`) as an argument of the route's call after its verb. The parameter is read in the text before the first `{` of a chunk that opens the method, never in a later piece of a method split for its size: a declaration in the method's body, such as a loop variable, may be out of scope at the reference, where a field of another type has its name. The site must be the only route site on its line, the line must hold no other method reference, and the type's simple name must name one type in the namespace (one `name_candidates` read, over both tiers and every language); a site on the last line of a full route-site read, whose other sites the read may have cut, links none. The route-site read leaves out annotation routes, the `.java` routes written at confidence 1: each keys its handler through the handler's span, and its line holds no method reference. At most 400 keys, IDL names first: a definition has a few, and a route its path's spellings for each of 2 methods (8 for `ANY`), so the cap cuts routes first.
3. **Match.** One statement on `loom.code_contract_facets` whose sort key `(org, namespace, facet_kind, name, …)` makes `namespace IN members AND facet_kind IN (http_call, idl_ref, pkg_import) AND name IN keys` a set of key ranges: one row per site, its most confident key, at most 11 per member. Beside it, which members hold any consumer row at all.
4. **Pick.** 10 per member, then 50 in all, one member at a time so no member takes every place; `truncated` when a member had 11, the total cut some, or the target, IDL file or key cap above left some out, even when no target kept has a key. The line of each site shown comes from one read of `loom.code_chunks`.

Every read of the leg goes out under `stops_when_cut()` and `statement_timeout(1.5)`: the task is created inside both, so a leg cut at its 1.5-second deadline (`asyncio.wait_for`) stops its statements in ClickHouse too. Three process caches hold a namespace's published packages (`code.pkg_exports`), its route sites (`code.route_sites`) and whether it holds consumer rows (`code.contract_coverage`), keyed `(org, namespace)`, for 600 seconds each, except a member found holding no consumer row, kept so for 60 seconds so that its backfill clears `calls_not_extracted` within a minute. A member with a matched row holds consumer rows whatever the cache said. The caches hold facts, never authorization, are read only for members the caller was authorized on, and are filled as shared work, outside the call's cut. A re-ingest shows within their TTL, which the lower bound allows.

The leg never fails the call. Past its deadline the block answers `deadline` and the request notes `code_index: cross_repo_deadline`; a failed read answers `deployment_unknown` and notes `code_index: cross_repo_failed`. The block is merged into the answer's envelope once the envelope is final: for `code.impact`, after the verdict that resets an exact answer, which would otherwise drop the cause. A target with a contract key adds `contract_match` and makes the answer `lower_bound`, since its callers in other repositories are not in `edges`. Rows are never stored and never become edges.

Without `repo_group`, a call whose namespace a group holds beside another indexed repository runs the same keys with no registration lookup (one facet read beside the cached packages, no chunk read) and, when the targets carry a key, answers a block with no rows and the cause `cross_repo_not_searched:<group>` for at most 3 groups. The caller reads the namespace and the group holds it, so naming the group shows nothing the caller could not list. A group with no other indexed repository, such as one whose other member is another branch of the namespace's repository, is not named, since a call with it would search nothing. No such group costs no facet read, and no placement of a `code.impact` change. A check that fails or runs past the deadline answers nothing and notes nothing in the answer, since the caller did not ask for it; a failed leg, checked or grouped, is logged at debug level. Two in-process reads run no check. The review brief's `code.impact`: the cause asks for a call with `repo_group`, which no reader of a stored brief can make. The `code.callers` of `code.symbol`'s lead block: its compact entry carries no cause, and the check's reads would share the legs' best-effort claim and wall, where a refused or slow read turns a walk that answered into `busy` or `deadline`.

`contract_edges(org, members)` folds what each member provides (routes, IDL definitions, published packages) with what the others consume into consumer-to-provider edges with a site count, for the service diagram (`code.diagram` with `kind: "service"`, `server/code/app/diagram/service.py`), which authorizes the group as every group read does and keeps its reply in a process cache keyed by every member's graph stamp ([code index architecture](code-index-architecture.md#diagrams)). A site, one path and line, counts once on an edge however many of its names match (an IDL reference's exact and `~` spellings, an import of two symbols), and an IDL definition is shown by one exact name: a proto message by its package, not its `go_package` import path. An import goes to the longest published package its module is in, matched at a module boundary (`.` for Python, `/` for Go and npm), so `acme_sdk.client` is in `acme_sdk` and a Go package under a module's directory is in that module. It drops a member's edges to itself and to another branch of its repository, reads at most 20,000 provider keys and 50 packages, and notes `code_index: contract_edges_capped` past either.

A build before the leg takes `repo_group` on `code.callers` and `code.impact` as a field it does not know: it names it in `ignored_args` and answers the in-repo walk alone.

## Rolling upgrades

A build before the table neither reads nor writes it, and answers the three ops with the unknown-op error. Its `code.repos` and `code.index_status` rows carry no `groups` field, which a client reads as `[]`. `code.repos` returns `groups` whatever `fields` names, so a client never names it, which that build would refuse. That build answers an edit's audit row as stored, which is why the row is filed under `-`: there only a caller that reads the org whole reads it. It takes `repo_group` on `code.search`, `code.grep` and `code.symbol` as a field it does not know: it names it in `ignored_args` and answers for the request's `namespace` alone, the default one when unset. A rollback leaves the table in place, unread. The rule is [rule 226](rolling-upgrades.md#the-rules) of the rolling-upgrade rules.

## Erasure

The table holds group names, member namespaces and a short description: no memory content and no user identifier. The erasure census classifies it as `NO_MEMORY_CONTENT` (`server/erasure/store/census.py`), and a user erasure has nothing to remove from it.

## Invariants

- Every member of a stored group was admin-checked for the caller that wrote it, and every member it dropped too.
- A group, and an edit's audit row, name to a caller no namespace `code.repos` does not list to that caller.
- A version never goes back: `max(now, stored + 1)` over the newest stored version, a deleted one included.
- A namespace retire leaves every group in place.

## Source entry points

- `server/code/domain/repo_groups.py`: the limits, `normalise_members`, `member_diff`, `next_version`, `refusal_text`, `scoped_audit_subject`.
- `server/code/app/repo_groups.py`: the three handlers, the lease (`_claim`), `_check_version`, `_require_admin`, the audit subject and namespace.
- `server/code/app/groups.py`: the cache, `resolve`, `holding`, `holding_map`, `authorize`, `lead_of`, `scope_of`, `listed_members`.
- `server/code/app/search_fanout.py`: `fan_out` with `group`, `fanout_cap`, `bounded`, `run_all`.
- `server/code/app/presence.py`: `_scope`, `run` with `group`.
- `server/erasure/domain/failure_reason.py`: `caller_audit_subject`, which `audit.list`, `erasure.export` and `namespace.snapshot` answer each audit row through.
- `server/code/app/repos.py`: `listing_gates`, `_stamp_groups`.
- `server/code/store/repo_groups.py`: every statement on the table.
- `server/code/app/cross_repo.py`: `side_for`, `Side`, `target_keys`, `idl_targets`, `callers_leg`, `not_searched`, `contract_edges`.
- `server/code/app/diagram/service.py`: the service diagram's member state read and edge read; `_service` in `server/code/app/diagram/handler.py` authorizes the group and picks the highlighted member (`groups.authorize`, `groups.lead_of`); `service_graph` in `server/code/domain/diagram.py` draws it.
- `server/code/domain/contracts.py`: `target_keys_at`, `capped_keys`, `edge_owners`, `fold_edges`, `ContractEdge`.
- `server/code/store/index/contracts.py`: the leg's statements and the edge reads.

## Related

- [Repository groups](../features/code-index/repository-groups.md)
- [Code index architecture](code-index-architecture.md)
- [Storage layout](storage-layout.md)
