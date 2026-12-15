---
description: Use namespaces, roles and scoped credentials to give each AI agent access to the shared memories it needs.
seo:
  title: Access controls for shared agent memory
---

# Namespaces and sharing

A namespace is the unit of isolation and sharing inside an org. Every read is scoped to `(org, namespace)`, every
grant names one, and every per-namespace setting (conflict policy, retention, retrieval defaults, reranker) lives on
its row in `loom.namespaces`. The identity model is in
[identities and namespaces](../concepts/identities-and-namespaces.md).

## Registering a namespace

`namespace.register` creates the registry row and makes the caller its admin. Any principal may call it (viewer);
re-registering an existing namespace needs admin. A name with no row that already holds data or a live grant is
refused unless the caller is already its admin ([what a new name may
claim](../architecture/security.md#what-a-new-name-may-claim)). With `LOOM_NAMESPACE_AUTOREGISTER_ENABLED` on
(default), a first write into a namespace with no row registers it, with the token subject as owner (no owner when
the name is already in use or the token is of another org, as a platform administrator's is) and `retention_days = 0`.
That owner may complete the registration while nobody else holds a live grant on the name.

Re-registering is a partial update: an omitted field keeps its stored value. `tags` is replaced whole. For
`conflict_threshold`, `capture_generation_io` and `coverage_sweep`, omitted keeps the stored choice and an explicit
`null` returns to the server default. The namespace's **Settings** in the [dashboard](dashboard.md) set
`proposal_policy`, `coverage_sweep`, `curator_mode` and `review_policy` too.

`review_policy` is `off` (the default) or `independent`, under which new shared memory from a service account or a
pipeline is refused ([the review rule](memory/writing.md#the-review-rule)). `namespace.get`, `namespace.list` and the
register's answer serve it. A call that sends the value the namespace already holds, or none, changes nothing. A call
that changes it is checked after the admin check:

- Only a person changes it, in either direction. A service account answers 403 `AUTH_INSUFFICIENT`, and a call with
  no signed-in subject 422 `VALIDATION_FAILED` with `reason: "signed_out"`.
- It turns on only on a server that requires sign-in (422 `VALIDATION_FAILED`, `reason: "signed_out"`, otherwise):
  where a call without a token is taken, no write could be told from a person's.
- It turns on only once every live replica enforces it. Until then the call answers 503 `OVERLOADED` with
  `retry_after_s: 30`; send it again after the rollout.

The change is committed before the call answers and leaves an audit row `namespace.review_policy` that names the
person and the two values.

The namespace's **Settings** in the [dashboard](dashboard.md) set the rule under **Independent review**, and say there
who it covers and why a caller cannot change it. From the command line, `loom proposals review-policy` prints the
stored rule, or with `off` or `independent` the `namespace.register` row that sets it (the stored owner and tags, and
the rule), and sends that row with `--apply` ([CLI reference](../reference/cli.md#commands)):

```bash
loom proposals review-policy --namespace <ns>
loom proposals review-policy --namespace <ns> independent --apply
```

| Field                                                           | What it controls                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| --------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `kind`                                                          | `memory`, `code` (one indexed repo and branch; read-only reference data) or `bench` (a throwaway harness namespace the GC erases once idle). Omitted on a fresh row, the name decides: a `LOOM_NAMESPACE_BENCH_PREFIXES` prefix is `bench`, anything else `memory`, as on a first write.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `visibility`, `join_policy`, `requires_approval`                | Who can find and join it: `private` (members only) or `public` (listed by `namespace.browse`); `join_policy` `open`, `approval`, `closed` or `inherit`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `default_conflict_policy`                                       | `auto_reinforce` (default), `manual_review`, `newest_wins` or `append_only` — how a write is judged against its peers. See [conflicts and refusal](memory/conflicts-and-refusal.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `conflict_threshold`                                            | The cosine at which a close write is a conflict; an explicit `null` inherits `LOOM_CONFLICT_THRESHOLD`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `proposal_policy`                                               | The graded-run thresholds for facts on trial: pass counts mark one ready for a person to review, and under an owner-set `auto`, `run.grade` rejects one at `reject_after_fails` failed graded runs. No policy accepts one: a human administrator who is not its proposer does. See [writing memory](memory/writing.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `retrieval_defaults`                                            | What an unpinned `memory.search` runs with (`search_mode`, `top_k`, `min_similarity`, `floor_mode`, `recency_pool_weight`, …); `{}` clears it. See [search and ask](memory/search-and-ask.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `rerank_endpoint`, `classify_endpoint`                          | Optional reranker (a builtin or a `LOOM_RERANK_ENDPOINTS_JSON` name, never a URL) and classifier URL (https at a public address, or a host `LOOM_MEMORY_CLASSIFY_PRIVATE_HOSTS` names; at a `LOOM_INFERENCE_GATEWAY_HOSTS` host while the gateway is required; at a listed gateway host, https at the default port even while it is not), with their prompt templates. Both fail open, except that a gateway refusal of the call's identity fails the write.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `retention_days`, `warm_days`, `tag_registry`                   | Namespace retention and tiering, and per-type retention / dedup thresholds. `0` keeps forever. See [retention and erasure](memory/retention-and-erasure.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `conversation_logging_enabled`, `capture_generation_io`         | Consent for storing transcripts, and for sending prompt and completion text to Langfuse. Both opt-in.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `consolidation_enabled`, `daily_cost_cap_usd`, `coverage_sweep` | Background consolidation, the namespace's upstream spend cap, and the extraction coverage sweep.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `curator_mode`                                                  | Whether the curator's scheduled pass reads the namespace: `off` (the default), `findings`, which reports what `curator.status` reports and calls no model, or `assist`, which also asks a model whether each pending proposal fits the namespace's guide and drafts an answer to a question people keep asking, or to an open missing-knowledge report, from a shared document that answers it, as a candidate an administrator reviews, and prepares a correction plan for a reported fact that a shared document contradicts, which changes nothing until a person accepts it. In this mode the curator sends content of this namespace to the deployment's model provider: the namespace's guide, the text of each pending proposal of its shared scope that is not marked `high`, cut to 2,000 characters, the questions people keep asking that no search answered, the text of open missing-knowledge reports, cut to 600 characters, the passages of its shared documents that answer them, and each reported fact of its shared scope that is not marked `high`, with the words of the report about it and the passages of its shared documents on the subject. Only a shared memory namespace takes `findings` or `assist`: a person's own namespace and a namespace of another kind take `off`. A pass also needs the deployment's own switch: `curator.status` lists [what the curator needs](../architecture/curator.md#what-the-curator-needs) in the namespace, whether each is met and who can change it. In `findings` and in `assist` a pass also stores the namespace's [finding counts](../architecture/curator.md#the-finding-counts), one row a day: they are stored only while the curator worker is on and the namespace's mode is not `off`. See [the namespace's mode](../architecture/curator.md#the-namespaces-mode). |

```python
from loom import Agent

async with Agent(org="acme", namespace="eng-tooling", agent="setup") as agent:
    await agent.namespaces.register(
        owner_email="platform@acme.example",
        description="Shared memory for the build tooling agents",
        visibility="public",
        default_conflict_policy="newest_wins",
        retrieval_defaults={"search_mode": "hybrid", "top_k": 8},
    )
    # Fields the SDK method does not take go through Agent.call:
    await agent.call(
        "namespace.register",
        owner_email="platform@acme.example",
        join_policy="approval",
        daily_cost_cap_usd=5.0,
    )
```

### The documents' repository

Two settings decide how the namespace's documents anchor code. `document_repo` names the
repository its documents describe when they name none themselves (no `repo:` tag, no
`loom-repo:` frontmatter): a repository id, `owner/name` or a remote URL the
administrator reads; one they cannot read is refused as an unknown one is, and `''`
clears it. `document_auto_anchors: false` turns off the
[automatic anchors](knowledge.md#automatic-anchors) of every document here; the anchors
it removes close their open marks in the administrator's name. Each is kept when left
out, and the answer carries the stored rules in `document_rules`, which `namespace.get`
serves too: the repository's name only to a caller who reads it, and the reference as
the administrator wrote it to every member.

`protected_prefixes` lists the address prefixes under which agents may not change a
document ([protected prefixes](living-documents.md#protected-prefixes)); only a person
sets it, over HTTP, and the list replaces the stored one.

A collection takes the same rules, and `document_review`, through
`collection.document_rules_set` (admin of the collection, a person over HTTP), since
`namespace.register` refuses a collection. They cover that collection alone: the answer's
`children_without` names the collections inside it that lack a rule the call set. A
collection created inside one with rules starts with a copy of them, and
`collection.list` serves each row's `document_rules`
([rules of a collection](living-documents.md#rules-of-a-collection)).

`namespace.delete` (admin) marks the row inactive; it does not touch the data. To remove
the data, run an erasure first
(`erasure.request(scope_type="namespace")`, see
[retention and erasure](memory/retention-and-erasure.md)). An `all_mine` search skips a
soft-deleted namespace, and a call that names no namespace never lands in one, so its
memories stop reaching an agent's recall; a call that addresses it still reads it.
`namespace.register` with `active=true` reactivates it. A namespace with an active
[legal hold](memory/retention-and-erasure.md#legal-holds) is not deleted:
`namespace.delete` and `collection.delete` answer 423 `LEGAL_HOLD` naming the holds until
they are released.

## Membership and grants

A grant gives a subject (a person's login handle, the verified email of an SSO or linked
account, or a service account `sa:<name>`) a role on one namespace: `viewer` reads,
`writer` writes, `admin` manages grants and settings. The token carries the org and the
namespaces it may reach; the grant table decides the role. A platform admin reaches
every standard namespace without either ([the gate](../architecture/security.md#the-gate)).

| Operation                                                            | Role               | Does                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| -------------------------------------------------------------------- | ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `grants.create`                                                      | admin              | Grant a role. A create below the subject's current role is refused with 409 `GRANT_WOULD_DOWNGRADE` unless `replace=true`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `grants.invite`                                                      | admin              | Give a person a role by login handle or email. A handle that owns an active namespace or holds a live grant, or an email verified for an account, is granted at once; any other email gets a single-use invitation link, emailed only to an address an account of the org signs in with, or, under single sign-on only, a grant as typed. Any other handle is refused. A request with no token, which only auth off serves, grants any other handle or email as typed.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `grants.list_invites`, `grants.cancel_invite`                        | admin              | The open invitations, and withdraw one.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `grants.accept_invite`                                               | a signed-in person | Accept an invitation link: its role goes to the account the caller signs in as.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `grants.list`                                                        | viewer             | Who has access, at which role, and any `pending_role`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `grants.revoke`                                                      | admin              | Remove a grant.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `grants.approve`                                                     | admin              | Approve or reject a pending request, optionally with a different role.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `grants.pending_for_me`                                              | viewer             | The newest pending requests in the namespaces the caller administers, org-wide, and, for an org admin, those on a namespace with no admin that the gate admits them to as its admin (`has_admin: false`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `namespace.browse`                                                   | viewer             | Public namespaces and repositories in the org, never a collection or a restricted namespace (by its directory row or its repository config), other than a repository (a `code` directory row) whose rule resolves to `approval` (`closed` ones only with `include_closed`, and then only where the caller, or a delegated token's creator, holds a grant or request, or to a flat admin). Each row carries the caller's standing; a delegated token's is its own grant or request, with the role its gate admits.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `namespace.join`                                                     | viewer             | Self-join a namespace, or ask its admins for a role. On an open one that is not restricted, `viewer` is granted at once; a join for more than the caller holds waits for an admin's approval, with no access meanwhile for a caller with no live grant (a member keeps their role; a platform admin, or a token whose `*` claim does not name the namespace, keeps what that gives; a [delegated token](../guides/tokens-and-grants.md#delegated-tokens) and a service account that inherits its creator's grants keep what the creator's grant gives; and every principal of its org but a service's end user reads an org-readable repository). A closed namespace, one that is restricted where the caller has no grant or request (except a repository, a `code` directory row, whose rule resolves to `approval`), a collection and a repository `writer` join are refused. When the server sends mail, a new request that lands pending emails the namespace's admins. On a namespace with no admin, a request waits on the org's admins; on a restricted one with no admin, it is refused (409, `reason: "no_admin"`). |
| `namespace.leave`, `namespace.cancel_request`, `namespace.mark_seen` | viewer             | Drop one's own grant, withdraw a pending request, record a visit (clears the namespace's new mark and takes the namespace up).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `namespace.list_mine`                                                | viewer             | The namespaces the caller belongs to, each with its `kind` (`collection` for a collection), its `title` and [whether it is in the caller's sessions](#what-a-session-is-given-from-other-namespaces) (`in_sessions`). With `include_review_counts: true`, each row where the caller publishes (writer through any grant) carries `open_document_drafts` and `open_marks`; the others carry null, as every row does when the counts could not be read, and `degraded` then names `review_counts_unread`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `namespace.list`                                                     | org admin          | Every namespace in the org.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `insights.sql_access`                                                | viewer             | The SQL users whose `loom sql-access` grant covers the namespace, each with the views it holds and how the grant covers the namespace; their names only for an admin of the namespace ([who can see a grant](../reference/sql-surface.md#who-can-see-a-grant)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |

A SQL grant is not a membership: it gives a ClickHouse user the
[SQL views](../reference/sql-surface.md) over the namespace and no role on it, so
`grants.list` does not show it and `insights.sql_access` does.

A password account's email is never verified, so a grant by email reaches such an
account only through an invitation. The link is `/spaces#invite=…` on the dashboard,
works once, within seven days by default (`LOOM_INVITE_TTL_SECONDS`), and gives its role
to whoever opens it signed in, under their own login handle, as granted by the admin who
made it, while they still stand behind it: their grants make them admin there, their
account is active, and neither their subject nor their tokens as old as the link are
revoked. An admin only by token (a platform admin, or an operator's token) makes no
link: on a password server, `grants.invite` refuses them an email no account has
verified.

The server emails only an address an account of the org signs in with, whatever its
domain: the link goes to a password account's address, a person granted at once by a
verified email is told where the role is, and a namespace's admins (at most four, the
first in address order) are told of a new request to join it, or a member's request for a
higher role, at their accounts' addresses. Anyone else gets no email, and the dashboard
shows the link for the admin to send. A password account's address is not checked, so
where sign-up is open, anyone can make an address count by signing up under it; the mail
limits then bound what it gets. To send mail, set `LOOM_SMTP_URL`
(`smtps://user:password@host:465`, or `smtp://…:587` with STARTTLS), `LOOM_MAIL_FROM`,
the sender's address, and `LOOM_PUBLIC_BASE_URL`, the address people open the dashboard
at (such as `https://loom.example.com`), which every emailed link starts with. Without
them, or when a send fails, the dashboard shows the link to copy, and a join request
waits in its admins' pending approvals. A request on a namespace with no admin emails no
one and waits in the pending approvals of the org's admins
([tokens and grants](../guides/tokens-and-grants.md#let-people-join-a-namespace)). The design is in
[sharing](../architecture/sharing.md#invitations).

Minting tokens, service accounts, read scopes and restricted namespaces are covered in
the [tokens and grants guide](../guides/tokens-and-grants.md).

## Sharing facts across agents and namespaces

For repository agents that share reviewed team rules, see the [repository sharing exercise](../use-cases/agent-memory.md#share-memory-across-repositories).

Inside a namespace every writer's rows are visible to every reader by default
(`agent="*"`). Crossing a boundary is always a copy with lineage, never a shared row:

| Operation              | Role                 | Does                                                                                                                                                                                                                                                      |
| ---------------------- | -------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory.promote`       | admin                | Copy a private memory into the namespace's shared layer (`loom.shared`), readable with `memory.search(scope="shared")`. Reversible for `reversible_for_days` (default 7). Refused with 409 `CHECKS_REQUIRED` under a required regression suite, as below. |
| `memory.demote`        | admin                | Tombstone the shared copy and its embedding; `was_reversible` says whether it was inside the window.                                                                                                                                                      |
| `memory.copy_to`       | writer on the target | Self-service copy of a memory you can read into a namespace you can write, by key. Non-destructive; the target is re-embedded by its own embedder.                                                                                                        |
| `memory.cross_promote` | admin on both ends   | The operator form, addressed by memory id, with `cross_promoted_from_*` lineage on the target.                                                                                                                                                            |

Where a [regression suite is required](regression-suites.md#require-passing-results), `memory.promote` answers 409
`CHECKS_REQUIRED` while the suite has no passing results for the source's text under the key the shared row would be
served under (`target_key`, else the source's key). The refusal names that key and the content hash to record results
under, and writes nothing; the same promotion goes through once the results are recorded. Text the shared row already
holds is not held, and `memory.demote` never is. When the suites cannot be read, a promotion of new text answers 503.

`memory.copy_to` reads the source row by key and records the caller as the copy's actor, so it needs a caller: with
sign-in on, a token that reads the source and writes the target; with sign-in off, the one user of a single-user
server only its own machine reaches ([the one user](../architecture/security.md#the-one-user)). Any other server with
sign-in off refuses it. The Python SDK reaches it through `agent.client`:

```python
from loom import Agent
from loom.errors import NotFound

async with Agent(org="acme", namespace="support", agent="triage-bot") as agent:
    try:
        result = await agent.client.memory.copy_to(
            from_org="acme",
            from_namespace="support",
            memory_key="customer/4812/plan",
            to_namespace="billing",
            rationale="Billing checks invoices against this plan.",
        )
    except NotFound:
        ...  # no live row under that key in the source namespace
    else:
        print(result["copied"], result["target_key"])  # True customer/4812/plan
```

The copy keeps the source key unless `target_key` names another, and it is namespace-owned in the target
(`target_agent="-"`) unless you name an agent. `from_agent="*"` (the default) copies the most recently written row
for the key. The rationale is not stored as text: the audit row keeps its SHA-256 and length.

Copies are not atomic across namespaces: a copy that fails
halfway leaves the source intact and the target without the row. The learnings queue
(`learnings.*`), which proposes rows worth promoting, is covered in
[procedures and learnings](memory/procedures-and-learnings.md).

### Copy rules

A copy rule is a namespace's saved criteria for copying memories into it from another
namespace of the same org. It is stored in the namespace it writes into, so that
namespace's viewers see what feeds it and its administrators can delete it. A stored rule
copies nothing: it records a source, conditions and an owner. A preview shows what it
would propose, and its owner runs it to propose each new match for another administrator
to decide.

| Operation                 | Role   | Does                                                                                    |
| ------------------------- | ------ | --------------------------------------------------------------------------------------- |
| `memory.copy_rule.set`    | writer | Save a rule, or replace your own. The whole rule is sent each time.                     |
| `memory.copy_rule.list`   | viewer | List the namespace's rules, or the one named by `rule_id`.                              |
| `memory.copy_rule.delete` | writer | Delete a rule: its owner, or an administrator of the namespace. No memory is deleted.   |
| `memory.copy_rule.run`    | writer | Preview what a rule would propose, memory by memory. With `dry_run: false`, propose it. |

A rule stores:

- `rule_id`: lowercase letters, digits, `_` and `-`, at most 64 characters.
- `from_namespace`: the source, which the person saving the rule must be able to read. A
  rule keeps its source; to read another namespace, delete the rule and save a new one.
- `conditions`: `memory_type`, `key_prefix`, `tags_all`, `tags_any`, `pinned` and
  `verified` select memories, and `updated_within_days` and `agent` narrow the selection.
  All of them must hold, a rule needs at least one of the first six, and an unknown
  condition is refused.
- `enabled`: false unless the save says true, so a new rule is paused.
- `revision`: counted from 1, raised each time the conditions change.
- `owner`: the subject of the person who saved it.

Only a signed-in person saves a rule. A service account is refused, and so is every
caller on a deployment with sign-in off, except the one user of a single-user server only
its own machine reaches, who owns its rules as `you`. A service account that administers the
namespace can list and delete rules. Another writer cannot replace or delete a rule they
do not own, and a namespace holds at most 100 rules.

`memory.copy_rule.list` shows each rule's source name, conditions and owner to every
viewer of the destination namespace, including viewers who cannot read the source.
Choose a source name and conditions you are willing to show them.

```console
$ loom call memory.copy_rule.set --namespace team-support rule_id=runbooks \
    from_namespace=alice-notes conditions:='{"tags_all": ["runbook"], "verified": true}'
$ loom call memory.copy_rule.list --namespace team-support
$ loom call memory.copy_rule.run --namespace team-support rule_id=runbooks
$ loom call memory.copy_rule.delete --namespace team-support rule_id=runbooks
```

The typed calls take the same fields. In Python:

```python
from loom import Agent

async with Agent(org="acme", namespace="team-support", agent="alice") as agent:
    saved = await agent.client.memory.copy_rule_set(
        {
            "rule_id": "runbooks",
            "from_namespace": "alice-notes",
            "conditions": {"tags_all": ["runbook"], "verified": True},
        }
    )
    print(saved["rule"]["revision"], saved["rule"]["enabled"])  # 1 False
```

In TypeScript:

```ts
const saved = await client.memory.copyRuleSet({
  org: "acme",
  namespace: "team-support",
  rule_id: "runbooks",
  from_namespace: "alice-notes",
  conditions: { tags_all: ["runbook"], verified: true },
});
console.log(saved.rule.revision, saved.rule.enabled); // 1 false
```

#### What a condition selects

A memory is selected when it meets every condition the rule states. Any writer of the
source namespace can make a memory meet a condition, except `verified` and `served_to`:

| Condition             | A memory meets it when                                                                             | Who can make it so                                                 |
| --------------------- | -------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| `memory_type`         | Its type equals the value.                                                                         | The writer who saves it.                                           |
| `key_prefix`          | Its key starts with the value.                                                                     | The writer who saves it.                                           |
| `tags_all`            | It carries every tag listed.                                                                       | Any writer of the source.                                          |
| `tags_any`            | It carries at least one tag listed.                                                                | Any writer of the source.                                          |
| `pinned`              | It is pinned.                                                                                      | Any writer of the source.                                          |
| `verified`            | A person verified its current text, and that person is not the one who wrote it.                   | A person who writes to the source, other than the memory's writer. |
| `updated_within_days` | It was last updated at most that many days ago.                                                    | Any writer of the source, by saving it again.                      |
| `agent`               | It is filed under that agent label.                                                                | The writer who saves it, who chooses the label.                    |
| `served_to`           | Its current text was served to at least that many readers other than its writer in that many days. | The source's readers, by reading it.                               |

An edit ends a verification, since the verification names the text that was verified. A
match selects a memory for a proposal: it approves nothing in the destination.

`served_to` selects by use: only memories that other people's reads were served. It takes
two numbers, `readers` (1 to 20) and `within_days` (1 to 90), and narrows a rule that
states another condition:

```json
{ "tags_all": ["runbook"], "served_to": { "readers": 3, "within_days": 30 } }
```

A reader is the user a read ran as, else the token's subject, counted once however often
they read. The memory's writer does not count, and neither does a read of an earlier text
of the memory, so an edit starts the count again. The condition reads the source's
[read receipts](../architecture/read-receipts.md), so it needs them on
(`read_receipts_enabled`, the default): while they are off, a save that stores the
condition and a preview and a run of such a rule are refused with `usage_unavailable`. A
rule stored before they were turned off can still be paused.

#### Preview a rule

`memory.copy_rule.run` evaluates a rule and, by default, writes no memory. A writer of the
destination who can read the source calls it; a caller who cannot read the source is
refused with no count. A paused rule previews like an enabled one. The answer counts the
memories the rule selects (`matched`, at most 1000, with `truncated: true` when more
match) and lists each one that is not already copied with a `status` and a `reason`:

| `status`      | `reason`           | Meaning                                                                                      |
| ------------- | ------------------ | -------------------------------------------------------------------------------------------- |
| `would_apply` |                    | A run would propose this memory to the destination.                                          |
| `noop`        | `pending`          | The destination holds this memory as a proposal nobody has decided yet.                      |
| `noop`        | `deferred`         | The rule already holds 25 undecided proposals. A run after some are decided proposes it.     |
| `noop`        | `stopped_matching` | The destination holds a copy the rule proposed, and the rule no longer selects its source.   |
| `noop`        | `diverged`         | The destination holds a copy, and the source or the copy changed since. The copy is kept.    |
| `refused`     | `collision`        | Another memory in the destination, or an earlier memory of this preview, holds the same key. |
| `refused`     | `removed`          | Someone deleted the copy from the destination, and the source has not changed since.         |
| `refused`     | `rejected`         | A reviewer rejected this text in the destination.                                            |
| `refused`     | `pending_review`   | The source memory is itself a proposal, or a rejected one.                                   |
| `refused`     | `not_served`       | The source memory is superseded, conflicted, a duplicate, expired or not active.             |
| `refused`     | `sensitive`        | The source memory is graded `high`.                                                          |
| `refused`     | `redacted`         | The source memory is redacted.                                                               |
| `refused`     | `type_not_copied`  | The source memory is a `profile` or a `definition`.                                          |
| `refused`     | `is_a_copy`        | The source memory is itself a copy from another namespace.                                   |

A memory the destination already holds an unchanged copy of is counted in `already_copied`
and not listed. A copy made with `memory.copy_to` counts as the rule's own. The answer
holds keys, ids and content hashes of source memories, and no memory text. `pending` is
the number of the rule's proposals nobody has decided yet.

A rule never reads a deleted memory, a memory filed under a user (`user_id` other than
`-`), or a memory outside the caller's read scope. None of them is counted.

```console
$ loom copy-rule run runbooks --namespace team-support
$ loom call memory.copy_rule.run --namespace team-support rule_id=runbooks limit=20
```

`loom copy-rule run` prints the counts, one line a memory and the rule's `revision`.

#### Run a rule

The rule's owner runs it with `dry_run: false` and the `revision` the preview answered.
Each `would_apply` memory is written to the destination as a proposal, and the answer
reports it as `applied` with the copy's id in `target_memory_id`.

```console
$ loom copy-rule run runbooks --namespace team-support --apply --revision 1
```

In Python:

```python
preview = await agent.client.memory.copy_rule_run({"rule_id": "runbooks"})
ran = await agent.client.memory.copy_rule_run(
    {"rule_id": "runbooks", "dry_run": False, "revision": preview["revision"]}
)
print(ran["applied"], ran["pending"])
```

A run is refused before any memory is read when:

- The caller is not signed in, or is a person who is not the rule's owner (403). Another
  administrator previews the rule and decides what it proposed.
- The caller is a service account and the rule has no live schedule (403): its owner
  consented to none, paused the rule or changed it since. Or the rule is not due yet
  (409, with `next_due`). A service account that writes the destination runs a scheduled
  rule on the owner's authority and sends no `revision`:
  [runs with nobody present](../architecture/copy-rules.md#runs-with-nobody-present).
- The owner sends no `revision` (422), or the `revision` sent is not the rule's (409).
  The owner previews the changed rule and runs that revision.
- The owner runs a paused rule (409). Save it with `enabled: true` first.
- The owner runs a rule that selects more than 1000 memories (422, `reason: rule_too_wide`).
  Narrow the conditions: a run never covers a part of what a rule selects. A service
  account's run of such a rule answers 200 with `outcome: refused`.

A rule holds at most 25 undecided proposals. A run writes up to that bound in key order
and reports the rest as `noop` with `deferred`; run the rule again after a reviewer has
decided some. One run of a rule writes at a time: a run sent while another is writing
answers 503 `OVERLOADED` and writes nothing, so send it again once the first has answered.

One memory's refusal does not fail the run. A memory whose source changed between the
evaluation and the write is `refused` with `changed`, a text on the destination's
blacklist is `refused` with `blacklisted`, a locked key is `refused` with `held`, and a
write that failed for another reason is `failed` with the error code. A later run tries a
`failed` memory again.

#### Schedule a rule

The rule's owner can let it run with nobody present. In the dashboard the owner turns on
**Run on a schedule** in the rule's row, reads the preview that opens, sets the interval
there and confirms with **Save schedule** ([Copy rules](dashboard.md#copy-rules)). From
a terminal:

```console
$ loom copy-rule schedule runbooks --namespace team-support --every 1d --revision 1
$ loom copy-rule schedule runbooks --namespace team-support --off
```

- A schedule is the owner's consent to the revision they previewed. A save that changes
  the conditions ends it: the owner previews the changed rule and schedules that revision.
  A paused rule keeps its schedule and makes no run until it is enabled.
- A scheduled run only proposes, as the owner's own run does. An administrator of the
  destination other than the owner accepts or rejects each proposal.
- `--every` and `schedule_hours` take 1 to 720 hours, and the dashboard takes the same
  range, 1 hour to 30 days.
- `memory.copy_rule.list`, `loom copy-rule list` and the rule's row in the dashboard show
  the schedule, what the last run did (`last_run`) and when the next is due (`next_due`).
  Every viewer of the destination reads the outcome and the counts. Why a run stopped is
  shown to the rule's owner and to readers of the source.

[Runs with nobody present](../architecture/copy-rules.md#runs-with-nobody-present)
describes the consent, the worker and the checks each run makes.

#### Decide what a rule proposed

A proposal a rule wrote names the rule's owner as its writer, so the owner cannot accept
it, and neither can a service account. Another administrator of the destination reads the
proposals and decides each one with `memory.proposal_decide`, by the content hash they
read (see [proposals](memory/writing.md#proposals)). Until then search and recall do not
serve the copy. A viewer of the destination can read an undecided proposal by its key or
in the proposals listing, so a rule's owner chooses a source whose text the destination's
viewers may see.

A run does not propose a memory again when its copy was removed or rejected and the source
has not changed since. An edited source is proposed again, unless the new text is one that
was deleted from the destination. When the rule stops selecting a source, the accepted
copy stays and the next evaluation reports it as `stopped_matching`: a rule proposes
copies and never deletes one.

#### Remove what a rule copied

Every copy a rule proposed carries the origin `copy_rule:<rule_id>@<revision>` in
`source_trace`, which only the server writes: a request whose `source_trace` starts with
`copy_rule:` is refused. A copy keeps the origin until a member writes at its key:
`memory.set` stores its caller's trace in its place, and `memory.update` drops it when it
stores other text. Such a copy, and a row restored from a snapshot, are the destination's
own and carry no origin. To remove the copies one revision made, an administrator previews
a delete by that origin and then applies the previewed rows. The first command is a dry
run that saves the rows it lists as a plan file; the second deletes the rows of that file,
each at the version the preview showed
([the plan file](../guides/without-the-dashboard.md#preview-to-a-plan-file-and-apply-it)):

```console
$ loom memory apply --namespace team-support --agent - --action delete \
    --reason "remove what revision 1 of the runbooks rule copied" \
    --source-trace copy_rule:runbooks@1 --out copies.jsonl
$ loom memory apply --namespace team-support --from copies.jsonl --apply
```

A copy a member changed between the two commands is refused, not deleted.

Removing a copy does not undo what an agent read while it was served. An erasure of the
source namespace deletes the rule and leaves the copies: a copy is the destination's
memory, and the destination's own deletion or erasure removes it.

Agents read the rules with `memory.copy_rule.list` and preview one with
`memory.copy_rule.run` through `loom_op`. `set` and `delete` are not on MCP.

In the dashboard, the **Copy rules** tab of Memories lists the namespace's rules with what
each selects, in words, its owner and its revision. A writer signed in as a person adds a
rule there, its owner revises, enables and pauses it, and its owner or an administrator of
the namespace deletes it ([Copy rules](dashboard.md#copy-rules)). A writer previews a rule
from its row: the dialog shows the counts, each listed memory's outcome in words, and who
reads a proposal before it is decided, which is everyone who can read the destination,
with a way to see who that is. The rule's owner runs the previewed revision from the same
dialog, or schedules it with the row's **Run on a schedule** switch. Each row shows the rule's
schedule, what its last scheduled run did and when the next is due, and **Past runs** lists
the namespace's previews and runs of the last 90 days. A proposal is decided in the Review
queue, not on this page.

[Copy rules](../architecture/copy-rules.md) describes the checks, the evaluation, the table
and erasure.

#### Every action on every surface

One row an action, one column a surface. A cell that names no way to take the action says why.

| Action                                                                            | Op and fields                                                                   | MCP                                                                                             | Python SDK                               | TypeScript SDK                   | CLI                                                                                    | Dashboard (Copy rules tab)                                                            |
| --------------------------------------------------------------------------------- | ------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------- | ---------------------------------------- | -------------------------------- | -------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| Save a rule (add or revise)                                                       | `memory.copy_rule.set`                                                          | None: answers `OP_NOT_ON_MCP`. A person saves a rule.                                           | `agent.client.memory.copy_rule_set(...)` | `client.memory.copyRuleSet(...)` | `loom call memory.copy_rule.set`                                                       | **Add copy rule**, **Revise**                                                         |
| List rules, with schedule, last run and next due time                             | `memory.copy_rule.list`                                                         | `loom_op` with `op="memory.copy_rule.list"`                                                     | `.copy_rule_list(...)`                   | `.copyRuleList(...)`             | `loom copy-rule list --namespace <ns> [--json]`                                        | The list, and the state lines of each rule                                            |
| Preview                                                                           | `memory.copy_rule.run` (`dry_run` true, the default)                            | `loom_op` with `op="memory.copy_rule.run"`                                                      | `.copy_rule_run(...)`                    | `.copyRuleRun(...)`              | `loom copy-rule run <rule_id> --namespace <ns>`                                        | **Preview**                                                                           |
| Run the previewed revision (the owner)                                            | `memory.copy_rule.run` with `dry_run: false` and `revision`                     | `loom_op`, on the owner's own connection                                                        | `.copy_rule_run(...)`                    | `.copyRuleRun(...)`              | `loom copy-rule run <rule_id> --namespace <ns> --apply --revision <n>`                 | The **Propose** button of the preview                                                 |
| Schedule                                                                          | `memory.copy_rule.set` with `schedule_hours` (1 to 720) and `schedule_revision` | None: a consent is a save.                                                                      | `.copy_rule_set(...)`                    | `.copyRuleSet(...)`              | `loom copy-rule schedule <rule_id> --namespace <ns> --every <n>h\|<n>d --revision <n>` | **Run on a schedule**, then the interval and **Save schedule**                        |
| Turn a schedule off                                                               | `memory.copy_rule.set` with `schedule_hours: 0`                                 | None, as a save.                                                                                | `.copy_rule_set(...)`                    | `.copyRuleSet(...)`              | `loom copy-rule schedule <rule_id> --namespace <ns> --off`                             | **Run on a schedule**, off                                                            |
| Request a run of a scheduled rule (a service account that writes the destination) | `memory.copy_rule.run` with `dry_run: false`; `revision` optional               | `loom_op` with `op="memory.copy_rule.run"`                                                      | `.copy_rule_run(...)`                    | `.copyRuleRun(...)`              | `loom copy-rule run <rule_id> --namespace <ns> --apply`                                | None: a service account does not sign in. **Past runs** lists the run as "Requested". |
| Pause, resume                                                                     | `memory.copy_rule.set` with `enabled`                                           | None, as a save.                                                                                | `.copy_rule_set(...)`                    | `.copyRuleSet(...)`              | `loom call memory.copy_rule.set` with the stored rule and `enabled`                    | The **Enabled** switch                                                                |
| Delete                                                                            | `memory.copy_rule.delete`                                                       | None: answers `OP_NOT_ON_MCP`. A person deletes a rule.                                         | `.copy_rule_delete(...)`                 | `.copyRuleDelete(...)`           | `loom call memory.copy_rule.delete`                                                    | **Delete**                                                                            |
| Decide a proposal a run wrote                                                     | `memory.proposal_decide`                                                        | `loom_op` with `op="memory.proposal_decide"`; only a person who did not propose the row accepts | `.proposal_decide(...)`                  | `.proposalDecide(...)`           | `loom proposals accept\|reject <key> --namespace <ns> --sha256 <hash> --apply`         | The Review queue's proposals                                                          |

The scheduled run itself has no caller: a worker makes it when the rule is due, and the
list shows it as the rule's last run. The Go, Ruby and Rust clients carry the same four
`memory.copy_rule.*` methods under their own naming (`Memory.CopyRuleRun`,
`copy_rule_run`, `memory_copy_rule_run`); the Java and .NET clients carry no copy-rule
operation. The `served_to` condition is a key of `conditions` on a save, on every surface
that saves.

[Copy rules from a terminal](../guides/without-the-dashboard.md#copy-rules-from-a-terminal)
shows the JSON a preview and a run print, and a typed TypeScript example.

## A namespace a team shares

A team that keeps its conventions, decisions and runbooks in one namespace registers it
once, picks the conflict policy that fits several writers, and adds each member with a role:

```python
from loom import Agent

async with Agent(org="acme", namespace="platform-team", agent="setup") as agent:
    await agent.namespaces.register(
        owner_email="platform@acme.example",
        description="Conventions, decisions and runbooks of the platform team",
        default_conflict_policy="newest_wins",
    )
    for person in ("dev-one@acme.example", "dev-two@acme.example"):
        added = await agent.client.grants.invite({"to": person, "role": "writer"})
        if added["outcome"] == "invited" and not added["emailed"]:
            # A link to pass on: the dashboard is served at the server's own address.
            print(person, added["url"] or agent.transport.base_url + added["link_path"])
```

What its members can then count on:

- **Whose row a write is.** Over MCP a row's `agent` defaults to the slug of the client's
  name (`Claude Code` writes as `claude-code`, `Cursor` as `cursor`), and its `user_id`
  and `session_id` to `-`. The person is the row's `actor`: `human:<subject>`, or
  `process:<subject>` for a service account. Two people on one client who save one key
  therefore write one row, the later save a new version of it, and one key saved from two
  clients is a row for each.
- **`newest_wins` serves the latest write of a key.** A write for a key retires every
  older live row of that key, whoever wrote it, so the two clients above leave one served
  row. Under the default `auto_reinforce` both rows stay and are served as peers
  ([namespace conflict policy](memory/conflicts-and-refusal.md#namespace-conflict-policy)).
- **A kind is a tag.** A row's kind is its `kind:<name>` tag, such as `kind:decision` or
  `kind:runbook`. A search's `tags` filter serves only the named kinds, and `kinds_first`
  puts them ahead of the rest ([kinds](memory/search-and-ask.md#kinds)).
- **A later settings change is another `namespace.register`.** It needs admin and
  `owner_email` again, and it replaces the namespace's `tags` whole: send back the tags
  `namespace.get` returns, with the change
  ([registering a namespace](#registering-a-namespace)).
- **A member's sessions start with its guide and its pinned rows,** in whichever of the
  member's namespaces the session runs, once the member has taken the namespace up
  ([below](#what-a-session-is-given-from-other-namespaces)). Pinning a row
  (`memory.set` with `pinned: true`) is what puts it in front of every member.
- **A file rule reaches a member before the edit.** A rule for the files it covers is a
  `memory.set` with `files` and the `constraint` tag: `files=["src/payments/charge.py"]`,
  `tags=["constraint"]`. A member who took the namespace up is given it by
  `memory.for_file` with `include_taken_up`, which the coding plugins send before an edit
  and after a read of a file the rule names. A rule that belongs to one repository also
  carries that repository's `repo:<id>` tag, so it is not printed for a file of the same
  path in another repository; a rule with no `repo:` tag holds for the path wherever it is.

Two figures say whether the team uses it, and both need `viewer`. The writers and new
memories of each week come from [`insights.query`](../reference/operations/insights.md#insightsquery)
over the `memory` table:

```python
from loom import Agent

WRITERS_BY_WEEK = """
SELECT toStartOfWeek(created_at, 1) AS week, uniqExact(actor) AS writers, count() AS memories
FROM memory
WHERE status IN ('active', 'conflicted')
GROUP BY week
ORDER BY week DESC
"""

async with Agent(org="acme", namespace="platform-team", agent="report") as agent:
    result = await agent.call("insights.query", sql=WRITERS_BY_WEEK)
    for week, writers, memories in result["rows"]:
        print(week, writers, memories)
```

A row counts in the week of its first write (`created_at`), under the `actor` of its
current version, and an accepted proposal keeps its proposer as `actor`.

The share of proposals the team accepts comes from the audit trail. An administrator's
`memory.proposal_decide` leaves one `memory.proposal_accept` or `memory.proposal_reject`
row for each proposal it decides, and the owner's automatic policy, which only rejects,
one `memory.proposal_reject` row for each proposal it rejects
([reading the trail](observability/audit.md#reading-the-trail)):

```python
from datetime import UTC, datetime, timedelta

from loom import Agent


async def decided(agent: Agent, event_type: str, since: datetime) -> int:
    count, cursor = 0, None
    while True:
        page = await agent.audit.list(event_type=event_type, since=since, limit=500, cursor=cursor)
        count += len(page["rows"])
        cursor = page.get("next_cursor")
        if not cursor:
            return count


async with Agent(org="acme", namespace="platform-team", agent="report") as agent:
    since = datetime.now(UTC) - timedelta(days=30)
    accepted = await decided(agent, "memory.proposal_accept", since)
    rejected = await decided(agent, "memory.proposal_reject", since)
    if accepted + rejected:
        print(f"{accepted} of {accepted + rejected} proposals accepted")
```

### What a session is given from other namespaces

`context.pack`, in every mode, carries an `other_namespaces` section ahead of the pack's
own sections, after the [skills it lists](skills.md#what-a-session-is-listed): the guide and
the pinned rows of the caller's other memory namespaces, so a session that runs in a
member's own namespace starts with the team's standing rules without asking for them.

- **Which namespaces.** The ones an `all_mine` memory search of the caller reads, other
  than the pack's own, that the caller has taken up. A namespace is taken up when the
  caller's token names it, when the caller holds a live grant they made themselves
  (they registered or joined it), or when they hold a grant someone else made and have
  opened the namespace since: in the dashboard, or with `namespace.mark_seen`. A client
  token that reads through its creator takes up what its creator did, restricted
  namespaces excepted. A grant alone is its sender's act and puts nothing in a session;
  it still lets the member read the namespace by naming it.
- **Whether one is in your sessions.** Each row of `namespace.list_mine` carries
  `in_sessions`: `true` when the caller took the namespace up, `false` when the caller
  reaches it and did not, and `null` where nothing is stated: nothing reads the row's
  take-up (a repository, a tracker, or a collection of a kind the knowledge search does
  not span, `LOOM_KNOWLEDGE_SEARCH_FANOUT_KINDS`), its grant is a request that is not
  approved yet, or the state could not be read, and `degraded` then names
  `in_sessions_unread`. A memory namespace taken up gives a session its guide and pinned
  memories; a collection taken up gives the coding plugins' file hook its documents that
  [cover the file](living-documents.md#where-a-document-must-live-to-reach-the-hook).
  `collection.list` answers `in_sessions` for each collection the same way. `true` means
  the namespace is among those a session may be given, since the pack serves the first
  three that have a guide or a pinned row. The dashboard's namespace picker badges a
  `false` row **Not in your sessions**, the Flow page says it on the namespace's row,
  and `loom namespace list` prints it as a column. To take a namespace up, pick it in
  the picker, choose **Take it up** on its Flow row, or call `namespace.mark_seen`
  (`loom call namespace.mark_seen namespace=<name>`; over MCP, `loom_op` with that
  operation's name). A namespace a client token reads through its creator is taken up by
  the creator, so its row offers no action. A session that runs in the namespace itself
  reads all of it, taken up or not. A visit also takes up a collection the caller
  reaches with no grant of their own (through an ancestor collection's grant, a group's
  or the org's): **Take it up** on the collection in the Library records one. A grant
  someone sent counts only once the caller visited after it.
- **How many.** The first three, in the search's order (a scoped token's namespace
  order, otherwise by name), that have a guide or a pinned row. One the pack read and
  found with neither takes none of the three places and is not named. The pack reads
  the namespaces three at a time and stops at three found or nine read, so the section
  serves none after the ninth. The rest, which are the ones after the third that have a
  guide or a pinned row and the ones not read, are named on a last line, the first five
  by name: `(2 more: team-data, team-web; ask with namespace=team-data)`.
- **What of each.** Its guide as one item,
  `- [guide:<namespace>/<revision> by=<writer>] <summary>` with the text indented under
  it, then its pinned rows, newest first, at most five:
  `- [memory:<namespace>/<key> by=<writer> date=<day>] <text>`.
- **What is never served.** A row that is not pinned, a duplicate, superseded or proposed
  row, a row past its `expires_at` or its `valid_to`, the placeholder an `anonymize`
  expiry leaves, a high-sensitivity row, a transcript row, a row of a type an unfiltered
  search leaves out (session replays, profiles, reflections), and a row outside the
  request's read scope. A pack that names a `user_id` is served each guide and, of the
  pinned rows, only the ones filed under that user: none a teammate pinned under another
  user or under no user. A token narrowed to one user or session gets no section at all.
  When one of the section's reads fails the section is left out, the rest of the pack is
  served, and `degraded` names `other_namespaces_dropped`.
- **Its size.** 400 tokens (1,600 characters) in every mode, split evenly between the
  namespaces served. A guide takes at most half of its namespace's share; a cut one ends
  with `(full text: namespace.guide_get namespace=<namespace>)`. A pinned row that does
  not fit in what is left of the share is not served, nor are the rows after it, and
  `section_meta.other_namespaces.pins_cut` names the namespace. One namespace's share
  holds five rows of a line each beside its guide; with three namespaces that each have
  a guide, a share holds about two. `section_token_budgets` changes the size:
  `{"other_namespaces": 800}`.
- **It costs the session's own context nothing.** The section is served on top of the
  pack's `token_budget`, so every other section is the same bytes with and without it
  ([`context.pack`](unified-search.md#contextpack) has the arithmetic and its two
  exceptions).
- **It changes only when its sources do.** Its bytes move when someone pins, unpins or
  rewrites a pinned row, a pinned row expires or passes its `valid_to`, someone saves a
  guide, or the reader takes up another namespace, so it sits in the pack's stable prefix.
- **A served row is recorded under its own namespace** in the served counters and the
  read receipts. A guide is no memory row and has neither.
- **What a search adds when asked.** A `memory.search` with `namespace_scope: "taken_up"`
  also answers up to three accepted rows of the taken-up namespaces that match its
  query, pinned or not, in `taken_up_results`, apart from the addressed namespace's own
  results, which stay as they are
  ([filters and scope](memory/search-and-ask.md#filters-and-scope)). A proposal nobody
  accepted is never answered there, whatever the request's `include_proposed`.
- **What a file lookup adds when asked.** A `memory.for_file` with
  `include_taken_up: true` also answers the accepted rows of the first three taken-up
  namespaces whose `files` name the path, at most two of each, after its other rows and
  on top of `top_k`. Each prints on one line that names its namespace and author,
  outside the block's `token_budget`
  ([how the block reads](../concepts/memory.md#tags-entities-and-files)); the namespaces
  after the third are named in `namespaces_skipped`. Never answered: a proposal nobody
  accepted, a duplicate or superseded row, a high-sensitivity row, and a row tagged for
  a repository (`repo:<id>`) the request does not name. A token narrowed to one user or
  session gets none. A printed row is recorded under its own namespace in the served
  counters and the read receipts. Take-up is resolved for each request, so the rows of a
  namespace stop once the caller's grant on it is revoked.
- **What a pack adds when asked.** A `context.pack` with a `query` and
  `namespace_scope: "taken_up"` prints those hits in a `taken_up_memories` section after
  `memories`, one line each: `- [memory:<namespace>/<key> by=<writer> date=<day>] <text>`.
  The namespaces are the first three the caller took up, in the search's order, whether
  or not they have a guide or a pinned row, so they can differ from the three
  `other_namespaces` serves; the ones after the third, and for a pack that names no
  `user_id` those of the first three past the scope ceiling
  (`LOOM_SEARCH_SCOPE_CEILING_ROWS`), are named in
  `section_meta.taken_up_memories.namespaces_skipped`. Never printed: a proposal nobody
  accepted, a duplicate or superseded row, a high-sensitivity row, a transcript row, a
  row whose current revision is not the one the search read, a copy of a row the pack's
  own namespace already answered, and a row of a namespace whose own search would
  abstain. A token narrowed to one user or session gets no section. The section is at
  most 300 tokens on top of `token_budget` and is never in the stable prefix
  ([`context.pack`](unified-search.md#contextpack)). A printed row is recorded under its
  own namespace in the served counters and the read receipts. When the read of what the
  caller took up fails, the pack's own memories are served and `degraded` names
  `taken_up_memories_dropped`.

## Reading a namespace's health

| Operation                                                                                      | Answers                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ---------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [`namespace.inventory`](../reference/operations/namespace.md#namespaceinventory)               | What the namespace holds and who appears in it: live counts and newest write for memories, records, documents, runs and integrations; the member count; the agents, authors and subjects observed on memory rows; whether a real model and embedder serve the process that answered.                                                                                                                                                                                                                               |
| [`namespace.worklist`](../reference/operations/namespace.md#namespaceworklist)                 | What waits for a person's decision, by kind (conflicts, disputed definitions, changed evidence, open reports, stale verifications, reviews, proposals, drafted answers, skill drafts, suite drafts, then corrections), a kind of memory rows with its most served key first, with each kind's whole count and the operation that settles it ([below](#the-worklist)).                                                                                                                                              |
| [`namespace.findings_history`](../reference/operations/namespace.md#namespacefindings_history) | The finding counts stored once a day for the last 30 days, 90 at most: each day's counts by rule, the codes that rose against the previous stored day, and the rules that did not run ([below](#stored-findings)).                                                                                                                                                                                                                                                                                                 |
| `namespace.summary`                                                                            | Counts by memory type, top entities, recent writes and recalls, memories served to agents in seven days (`served_7d`), distinct agents, last activity ([below](#memories-served-to-agents)).                                                                                                                                                                                                                                                                                                                       |
| `namespace.validate`                                                                           | An integrity report: stuck conflicts, low-confidence rows, rows still waiting for an embedding. Run it after a batch of writes or when a recall looks wrong.                                                                                                                                                                                                                                                                                                                                                       |
| `namespace.audit`                                                                              | Whether the namespace is used as a memory or as an object store: exact-key reads against searches, hash-shaped keys, double-encoded or oversized values, leases stored as memories, version churn, more vector rows than the scan ceiling. It also names the deployment's own state (kind `system_state`: missing telemetry, an indexing backlog), and skips the ledger checks rather than report them clean when the ledger recorded none of the calls behind the window's writes. Each finding carries a remedy. |
| `memory.inspect`                                                                               | One user, agent or session: its own rows apart from the rest of the namespace, its calls in a window, and the guide, categories and extraction policy that create its memories ([below](#inspecting-one-user-agent-or-session)).                                                                                                                                                                                                                                                                                   |
| `namespace.tune`                                                                               | Drafts of changes to the extraction rules, categories, guide and ontology that create the namespace's memories and to the chunking and extractor settings for its documents, each with its evidence and the write that would apply it; nothing is applied ([below](#drafting-changes-to-how-memories-are-made)).                                                                                                                                                                                                   |
| `namespace.taxonomy`                                                                           | The live vocabulary: top tags, entities, memory types and communities.                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `agents.connected`                                                                             | The agents active in a window (default 24 hours): last and first seen, ops, namespaces touched and cost per agent. Answers "is my client actually talking to Loom?"                                                                                                                                                                                                                                                                                                                                                |

`namespace.inventory` keeps each population apart. `members` counts the grant holders: the
people holding an active grant, not a pending request, a group, an agent or a service
account (`grants.list` on the namespace, and on each ancestor of a collection, lists their
grants). A token whose own claims name the namespace reads it without a grant and is never
counted; a collection counts the grant holders of its ancestors too, since a parent's
grant reaches every child. A grant to `everyone`, a group or an agent (every end user
signed in under it) anywhere on that lineage, or a code namespace readable by the whole
org, leaves the count `complete: false`, since their members are not listed. `agents`,
`authors` (the `actor` that wrote a row) and `subjects` (the `user_id` a row belongs to,
never the unset `-`) are identities observed on live memory rows, not a directory. A
personal collection's owner holds no grant, so its members are not counted (`total` is
null). A section that failed, or that the caller may not read, says so with `complete:
false` and a reason: the integrations count is for namespace admins, and under a read
scope bound to one user (`read_scope=own_user` or `own_session`, or a token pinned to a
user) the memory and run counts and the observed agents, authors and subjects are that
user's, documents and members are counted namespace-wide as `knowledge.*` and
`grants.list` read them, and records (one per key, whoever wrote it last) and integrations
are not counted.

### Memories served to agents

`namespace.summary`'s `recent_recalls` counts the `memory.search` calls addressed to the
namespace. A namespace that reaches sessions through context packs is never searched: its
guide and pinned memories are printed in the pack of each member's own namespace, so it
shows served memories and no recall. `served_7d` is that figure: one for each memory an
agent's read returned from the namespace on today and the six days before it (UTC),
context packs included. A read by the dashboard or the assistant, a lookup by key and an
evaluation read are not counted, and the figure does not follow `activity_seconds`. It
names no reader and no memory. A namespace that served nothing answers 0; `null` means
the read failed or passed its two-second limit, which the answer's `degraded` list names
as `served_7d: unread`, and the other figures still answer. Each namespace row of the
dashboard's Flow page shows the same number.

Every `namespace.audit` and `namespace.validate` finding carries the same evidence fields,
so the CLI, the dashboard and an MCP client read one shape:

| Field                              | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ---------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `kind`                             | `contract_violation` when a stored value breaks a declared invariant or attestation; `usage_heuristic` when a pattern usually costs recall or storage but a legitimate design can match it. A heuristic hit is a warning, not proof of misuse. `system_state` when the finding is about the deployment, not the writer: an indexing backlog (`index_backlog`) or writes the ledger did not record (`telemetry_unavailable`, which skips the ledger checks rather than report them clean). These are `namespace.audit` findings; `namespace.validate`'s `unembedded` check is a `contract_violation` and counts every row past its grace with no vector, held model calls included. |
| `rule_version`, `source_op`        | The rule's version (raised when its predicate or built-in threshold changes, so two reports are compared only at the same version; a setting or request input the rule reads, such as `confidence_floor` or the value size advisory, is not versioned) and the operation that computed it.                                                                                                                                                                                                                                                                                                                                                                                         |
| `window_seconds`                   | The ledger window a usage rule counted over; null for a rule that reads current state.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `population`, `count`              | The denominator of `share` (the rows or calls the finding is measured against, which may include rows the rule leaves out by design), and how many matched. `namespace.validate` checks report a count with no denominator and leave `population` null, as does an audit finding whose summary read was skipped.                                                                                                                                                                                                                                                                                                                                                                   |
| `sample_limit`, `samples_complete` | The sample cap, and whether the samples list every match: false when the cap cut them, when they cannot name every match, or when a sample was left out because the Postgres authority holds no head under its key ([storage authority](../architecture/storage-authority.md)).                                                                                                                                                                                                                                                                                                                                                                                                    |
| `evidence`                         | The live revision of each row a sample names (below). Never the value.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `exceptions`, `uncertainty`        | What the rule leaves out by design, and why a hit may still be correct.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |

Each `evidence` entry is the live revision of a row a sample names, read once the checks
have run: `memory_key`, `memory_id`, `version`, `content_sha256` (the hash `memory.get`
serves; empty for a high-sensitivity row, for a value longer than
`LOOM_NAMESPACE_REPORT_HASH_MAX_BYTES` (64 KiB;
[configuration](../reference/configuration.md)), or for a row that changed while the
report read it), the identity columns, `memory_type`, `source_class` and `updated_at`. A
sample names its row by `memory_id`, or by its identity columns when it comes from the
embedding table, and a key held under several identities cites only the one that
matched. A row revised after the checks ran is cited at its newer revision; its
`updated_at` is then at or after the report's `computed_at` or `checked_at` (whole
seconds). A write that changes only a row's status can keep its `updated_at`, so the
comparison is a hint, not proof. A sample that names no single row (an `exact_key_store`
hot key, a `version_churn` key) and a row no longer live (an orphan vector) have no
entry, nor, under the Postgres authority, a row the authority no longer serves at the
version read ([storage authority](../architecture/storage-authority.md)).

The report's `coverage` lists the rules that ran (`rules_run`) and those that could not
(`rules_skipped`, also in `skipped` with the reason). Both name the evidence read
(`evidence`) and, for `namespace.audit`, its summary reads, which most findings are
measured against, and under the Postgres authority `projection`, the wait for ClickHouse
to publish what the namespace committed
([storage authority](../architecture/storage-authority.md)). Under the Postgres
authority `rules_skipped` also names `samples` when Postgres did not answer which
sampled keys the authority holds; every sample read from the memory tables is then left
out. `complete` is false when any of them was skipped.

`loom audit-namespace` runs `namespace.audit` from the shell; the
[optimize a namespace guide](../guides/optimize-namespace.md) turns its findings into a
reviewed rework plan. Vocabulary is registered with `namespace.register_category`,
`namespace.list_categories`, `namespace.search_categories` (categories) and
`namespace.register_ontology`, `namespace.list_ontology` (entity types and relation verbs
for the [entity graph](entity-graph.md)).

Registering a name that is registered replaces its description and summary. A register
that carries `if_match_sha256` is refused with 409 `PRECONDITION_FAILED` unless what its
caller read still holds: `absent` requires that no live category has the name, and a hash
is the SHA-256 of the description the caller read from `namespace.list_categories`. The
summary is not compared. The refusal names the category and returns no hash: read the
categories again. A guarded register whose description and summary the live category
already holds writes nothing and answers `written: false` with that category's id, so
sending a guarded create again is safe. Every register takes a claim on the category's
name, so of two guarded registers of one name one writes. A register that does not get
the claim within 5 seconds answers 503 `OVERLOADED` and wrote nothing; the op is not
idempotent, so the answer carries `retryable: false`, and sending it again is safe.

Every answer of a server that checks `if_match_sha256` carries `written`: `true` when a
row was written, `false` when none was. A server that does not check the field replaces
the category, names `if_match_sha256` in `ignored_args` and answers without `written`,
so a guarded caller treats a write as checked only when `written` is present. A missing
`written` is `None` in the Rust client, an unset `Optional` in the Go client, `undefined`
in the TypeScript client, and no `written` key in the Python and Ruby results.

Category search compares only vectors from the query's embedding model with the same
dimension as the query vector. After changing models, or after a register that answered
`embedded: false`, register the category again without `if_match_sha256` to make it
searchable: a guarded register of the description and summary the category already
holds writes nothing and embeds nothing.

Snapshots and point-in-time rollback (`namespace.snapshot`, `namespace.restore`,
`namespace.rollback`) are covered in
[history and provenance](memory/history-and-provenance.md).

### Labelled cases

A labelled case is a namespace built through the API and labelled with the findings its
reports must raise; every other rule must stay quiet on it. The two cases about the
deployment's own state also write to the store directly, since no caller can cause them.
The table names the report that computes each finding:

| Case                          | The namespace holds                                                                        | `namespace.audit`             | `namespace.validate`                   |
| ----------------------------- | ------------------------------------------------------------------------------------------ | ----------------------------- | -------------------------------------- |
| `clean`                       | Four plain claims, searched twice.                                                         | none                          | none                                   |
| `double_encoded`              | The claims and six JSON objects stored as strings: six of ten rows.                        | `double_encoded_values`       | none                                   |
| `oversized_claim_blob`        | The claims and one long document stored as a single value.                                 | `oversized_values`            | none                                   |
| `hash_keys`                   | Four short values under hash-shaped keys.                                                  | `hash_keys`                   | none                                   |
| `valid_typed_records`         | The claims, four JSON objects stored as objects and one procedure.                         | none                          | none                                   |
| `intentional_exact_key_reads` | The claims and one procedure read by its key 220 times.                                    | `intentional_exact_key_reads` | none                                   |
| `stale_records`               | The claims, a verified fact revised after its verification and a fact past its `valid_to`. | none                          | `stale_verification`, `stale_valid_to` |
| `conflicting_records`         | The claims and two facts that disagree, which the second write flags as a conflict.        | none                          | `conflicted_aging`                     |
| `delayed_indexing`            | The claims and one row whose embedding call the deployment held.                           | `index_backlog`               | none                                   |
| `unavailable_telemetry`       | The claims, with none of their writes in the call ledger.                                  | `telemetry_unavailable`       | none                                   |

A `namespace.validate` check is raised when its `count` is above zero. A `namespace.audit`
finding is raised when its `count` is above zero and its severity is `warning` or worse;
`telemetry_unavailable`, `index_backlog` and `intentional_exact_key_reads` count at any
severity. Every case calls `namespace.validate` with `conflict_age_seconds: 0`, so a
conflict of any age would be reported on any case that held one.

Precision and recall are 1.0 over every rule that ran.
`tests/integration/test_findings_labeled_cases.py` builds the cases against a running
server, prints the per-rule table and fails below 1.0:

```bash
LOOM_BASE_URL=... LOOM_CH_HOST=... pytest -s tests/integration/test_findings_labeled_cases.py
```

The figures are measured on the stock test providers. They say that each rule fires on
its case and on no other, not how often a finding on a production namespace is right.

### The worklist

`namespace.worklist` (viewer) lists what waits for a person's decision in one namespace,
in sections called kinds. Four kinds are live memories: `conflict` (rows marked
`conflicted`), `evidence_changed` (served facts that cite a document that changed or is
gone, [below](#changed-evidence-in-the-worklist)), `stale_verification` (active or
conflicted rows someone verified, whose content changed after the verification or whose
stored content hash cannot confirm it) and `proposal` (rows written with `proposed`).
The `review` kind is the items under
[stewardship](../architecture/stewardship.md) whose review waits for a person
([below](#reviews-in-the-worklist)), the `definition_dispute` kind the names whose
definitions disagree ([below](#disputed-definitions-in-the-worklist)), the
`user_contradicted` kind the memories people said are wrong
([below](#memories-contradicted-by-users-in-the-worklist)), the `upstream_changed` kind
the memories resting on a memory that changed since
([below](#changed-upstreams-in-the-worklist)), the `stale_section` kind the
document sections that may be stale ([below](#stale-document-sections-in-the-worklist)),
the `report`
kind the open [problem reports](../architecture/knowledge-reports.md)
([below](#reports-in-the-worklist)), the `curator_draft` kind the answers the curator
drafted that wait for an admin ([below](#drafted-answers-in-the-worklist)), the
`skill_draft` kind the skill drafts that wait for an admin
([below](#skill-drafts-in-the-worklist)), the `document_draft` kind the agents' document
drafts that wait for a person ([below](#document-drafts-in-the-worklist)), the
`suite_draft` kind the regression suites whose draft cases wait for an admin
([below](#suite-drafts-in-the-worklist)), the `question` kind the questions agents asked
a person that wait for the answer ([below](#questions-in-the-worklist)), and the
`correction` kind the
[corrections](../architecture/corrections.md) that stopped or whose change plan waits
for review ([below](#corrections-in-the-worklist)). The order of kinds is fixed and
every answer keeps it: conflicts, disputed definitions, memories contradicted by users,
changed evidence, changed upstreams, stale document sections, reports, stale
verifications, reviews,
proposals, drafted answers, skill drafts, document drafts, suite drafts, questions,
then corrections, so
what is served wrong comes first, then what waits unserved. The
conflict and proposal totals are the two counts of the Review queue badge. A kind carries
its whole count (`total`), `truncated` when it holds more than `limit` lists (10 per kind
by default, at most 100), why its rows wait (`reason`), the operation and role that
settle one (`settle_op`, `settle_role`), the lowest role that may list it
(`listing_role`), and `capped` when its read stopped at a scan cap, so that `total` is a
floor. An item names one row by its key, id, version and identity columns, with
`source_class`, `sensitivity` and `updated_at`, and never carries its value. Under every
kind it also carries who verified the row and when (`verified_by`, `verified_at`): empty
and null when nobody did. Its `state` is empty under every kind except
`evidence_changed`. A key with several live copies lists each copy. In the
dashboard, the Ask AI panel's starter "What waits for a decision here?" shows the answer
as its [Worklist card](dashboard.md#ask-ai).

`kinds` chooses which kinds are listed: omitted, the rows of every kind; an empty list,
none; otherwise the kinds it names (at most 20 names). Without `count_only`, every kind
is counted either way, so `kinds: []` answers the totals alone. A name the server does
not know is skipped and returned in `unknown_kinds`. `count_only: true` counts only the
kinds `kinds` names and lists none, as a badge asks: the answer leaves out every other
kind, and no item, entry or served read is read (`served_total` 0). The Review queue
badge counts document drafts this way.

Memory rows are in `items`. A waiting thing that is not a memory row is in `entries`: an
entry names its kind, what it points at (`target_kind`, `target_key`, `agent`), the id
its settling operation takes (`ref`), the revision that waits when the target has
numbered revisions (`revision`), its state, a short `label` and `waiting_since`. It
carries no count and no text of the thing it names. `items` and `entries` follow the
order of `kinds`.

`kinds` holds only the kinds read for the caller. A kind whose `listing_role` is above
the caller's role on the namespace is absent from it, has no item and no entry, and is
named in `not_listed` with `cause: role`, whether or not the call named it. A kind whose
read failed is named there with `cause: unavailable` and the error's `code`, the
response's `degraded` list names it too, and the other kinds answer. A kind in
`not_listed` has no total: nothing in the answer says
whether anything of it waits. Every kind above is listed to every viewer, except
`skill_draft`, `document_draft` and `correction`, which are listed to a writer, and
`report`, `curator_draft` and `suite_draft`, which are listed to an admin.

A server process runs one read of a kind of entries at a time for one namespace, limit
and read scope (two under the Postgres memory authority, where a call that waited for
ClickHouse to catch up
[shares a read only with calls that waited too](../architecture/storage-authority.md)).
A call that asks while that read runs is answered by the read after it,
together with every other call that asked meanwhile, whoever made it: forty such calls
at once, from one member of the namespace or from forty, cost two reads of each kind.
The `correction` kind is the exception: its answer depends on the caller, so its read is
shared only by the calls of one caller under one principal.
That read starts after the call asked, so the answer holds what the caller wrote before
the call. Its statements run under the request of the call that asked first, which is
the caller whose ClickHouse quota they count against. A read that fails is `unavailable`
in each call it answers, and a read is cancelled once every call it answers was
cancelled. Nothing is kept once the calls are answered.

#### Who looks after an item

Every item, and every entry whose target is a memory or a document, names its steward
in three fields, copied from the [stewardship](../architecture/stewardship.md) read the
call makes for the `review` kind: `steward` (an account's subject or `group:<id>`),
`responsible` (the account that should act: the steward, or the namespace's fallback
steward when the steward cannot) and `steward_problem` (`unassigned`, `steward_revoked`,
`steward_no_grant` or `group_inactive`). The answer carries the namespace's
`fallback_steward` and `fallback_problem`. One convention holds for the five fields: `""`
is "none" and `null` is "not known". A row that is a user's or a session's, a target with
no assignment, a target whose stewardship was ended and an entry of another target kind
name nobody: all three fields are `""`. An item of a memory is matched by its key and its
agent, a document by its address alone. A report names a memory by its key alone: its
entry names the steward of that key's rows, and `null` when rows of the key under
different agents have different stewards. When the `review` kind is in `not_listed`, the
stewards were not read: the fields are `null` on every item that is not a user's or a
session's row and on every entry whose target is a memory or a document, and the two
fallback fields are `null`. A user's or a session's row keeps `""`: stewardship never
addresses it.

#### What each number on an item proves

An item carries numbers from three records, each with its own denominator, and none of
them is derived from another:

| Number                                            | What it proves                                                                                                     | What it does not                                                               | A share of                                                        |
| ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------ | ----------------------------------------------------------------- |
| `served_count`, `served_agents`, `last_served_at` | A retrieval read returned a live copy of the key in the window (the daily served rows).                            | That any reader relied on it.                                                  | `served_total`: every served read of the namespace in the window. |
| `runs`                                            | That many distinct runs were served the key in the window (the [read receipts](../architecture/read-receipts.md)). | That a run used the key.                                                       | The runs that read the key under a run label; `runs` is exact.    |
| `grades` (`pass`, `fail`, `ungraded`)             | The grade of each readable run, as stored when the call is made.                                                   | That the key caused a pass or a failure: a grade is its run's, not the item's. | `runs_readable`, which the three grades sum to.                   |
| `used_count`                                      | A client reported relying on this row.                                                                             | That the row was right.                                                        | The row's own reports over all time, not the window, not the key. |
| `harm_count`                                      | A client reported harm from this row.                                                                              | That the report was reviewed.                                                  | The row's own reports over all time, not the window, not the key. |

A run counts when a read receipt of the key carries its label. A read under no run, a
read under an MCP session's own run and a read by an inspecting client (the dashboard,
the assistant, the inspecting command line) are no run. `runs_examined` is the newest of
the key's runs whose run rows were looked for, at most 50 a key, and `runs_sampled` is
true when it is less than `runs`. `runs_readable` is the examined runs that have a run
row in this namespace: a run stored in another namespace is examined, is not readable and
takes no grade, and the answer names no run. The live copies of a key share the five run
numbers, as they share `served_count`. An entry carries none.

`runs_evidence` says whether the run numbers could be read: `recorded` (the deployment
records read receipts, `read_receipts_enabled`, and the read answered: a key no run was
served has `runs: 0` and three grades of 0),
`not_recorded` (the deployment records none, and no read is made) or `unavailable` (the
read failed or took more than 2 seconds; the rest of the answer is whole and the
response's `degraded` list says so).
Unless it is `recorded`, the five run numbers of every item are `null`, never 0 or
`false`. `graded_covers` repeats on every answer what a grade covers, as `served_covers`
does for the served count. `served_recorded` is true exactly when `served_total` is above 0. Nothing but the served reads orders the list.

#### Reviews in the worklist

The `review` kind lists a memory or a document under stewardship while its
[state](../architecture/stewardship.md#how-a-state-is-derived) is one that needs a
person: `missing` (the item is unavailable), `never_reviewed`, `out_of_date`,
`correction_requested`, `needs_evidence` or `overdue`. An item whose review is `due` or
`current` is not listed: a review that is due is still coming up, and the namespace's
[weekly reminder](../architecture/stewardship.md#reminders) counts it. Each one is an
entry, not an item: `target_kind`, `target_key` and `agent` are the address
`stewardship.review` takes, `state` is the state, `label` is the key, and `ref` is empty
and `revision` null. `waiting_since` is the time the confirmed review ran out for an
`overdue` item, the time the item was put under stewardship for a `missing` or a
`never_reviewed` one, and the time of the newest review for the rest. The entries keep
the order of `stewardship.list`: an item whose steward cannot act first, then by state in
the order above, then the earliest next review, then the key. `total` is every waiting
review of the namespace and is exact.

A signed-in person who can write the namespace records the review
(`settle_op: stewardship.review`, `settle_role: writer`); an agent's token cannot. A
`missing` item leaves the kind when it is live again or an admin ends its stewardship.

The kind is read as `stewardship.list` reads the namespace and fails
where that read fails: a namespace that holds more items under stewardship than one read
derives (`INTERNAL_ERROR`), or a memory that changed while its state was read
(`OVERLOADED`). The kind is then in `not_listed` with `cause: unavailable` and that code,
and the other kinds answer.

#### Disputed definitions in the worklist

The `definition_dispute` kind lists the names that two or more of the namespace's
definitions hold while their texts differ, as
[`memory.definitions.disputes`](../concepts/identities-and-namespaces.md#definitions-that-differ)
derives them, and in its order. A dispute is listed in every state except the two that
record that its definitions both stand: `alternatives` (each declares another team,
product or period) and `allowed` (an admin recorded that both apply). A `suspected` dispute is
listed, as is a `confirmed` one (an admin recorded that its definitions disagree) and
one in a state a later server answers.

Each one is an entry: `target_kind` is `definition`, `target_key` the dispute's first
name (folded, and what `memory.definitions.disputes` takes as `term`), `state` the
dispute's state, and `label` its names joined by ", ", cut to 120 characters with "…" as
the last. `agent` is `-`, `revision` null and `ref` empty: no definition of a dispute is
preferred, so the entry names no memory. `waiting_since` is when the newest of its
definitions was written. An entry carries nothing of a definition: no key, id, hash,
term as written, alias, body or declared scope.

`total` is the disputes listed. The kind is `capped`, and its total a floor, when the
dispute read compared fewer definitions than the namespace holds (more than
`LOOM_MEMORY_SHARED_DEFINITIONS_MAX`, or names past the read's text bound). The read runs
for every call, also when the kind is only counted. A read that fails puts the kind in
`not_listed` with `cause: unavailable`, and the other kinds answer.

A name leaves the kind when a writer revises one of its definitions so that their texts
agree or each declares another team, product or period (`settle_op: memory.update_by_id`,
`settle_role: writer`), when an admin records that both apply, or when a definition is
deleted or expires. An edit to either definition of a pair recorded as both applying
lists the name again. A name held only by a definition labelled `high` is never compared,
so it is never listed.

#### Memories contradicted by users in the worklist

The `user_contradicted` kind lists each memory that two or more people said is wrong in
coding sessions that were served it ([user corrections](memory/user-corrections.md)),
while its live row still holds the revision they contradicted and none of their
corrections was dismissed. A row written before content hashes were stored counts as
holding that revision when no served row stores the revision's hash and two of those
people corrected the memory after the row was written. The newest correction comes first.

Each one is an entry: `target_kind` is `memory`, `target_key` and `label` the memory's
key, `ref` its id, `agent` its agent, `state` `open`, `revision` null and
`waiting_since` the first of the corrections. An entry carries no text of the memory or of
the corrections, and no author.

`total` is the memories listed. The kind is `capped`, and its total a floor, when the read
reached its 2,000 rows (one per memory, revision and author). A memory leaves the kind
when a writer revises it (`settle_op: memory.update_by_id`, `settle_role: writer`), when
it is deleted, or when an admin dismisses the corrections with
`memory.user_corrections.dismiss`.

#### Changed evidence in the worklist

The `evidence_changed` kind lists the served facts of the namespace whose source document
changed or is gone. The rule that finds them is the one
[the curator](../architecture/curator.md) lists its stale facts with: the worklist reads
that rule's answer and compares nothing itself. The rule judges three kinds of fact. A
fact graded `cited` is listed when a shared document it cites holds another title or text
than the fact cited, or was deleted. A definition taken from a shared document (its
`source_resource_id` is the document's address) is listed when the document was written
or deleted after the definition was. A decision mined from a document is listed when its
[lineage edge](../architecture/decision-lineage.md) is `kept`: the document was gone and
the decision stays, frozen. A fact filed under one user or one session is not
judged by the rule, so it is never listed, and neither is a fact that cites the revision
its document still serves.

Each one is an item, as under every kind of memory rows, ordered by its key's served
reads. Its `state` says what happened to the document: `source_changed` (the document
holds another title or text than the fact cited or, for a definition, was written after
it) or `source_gone` (the namespace holds no live document at that address or, for a
mined decision, its document is gone). An item
names no document: no address, title, revision or hash. A fact that is also conflicted is
one item under each of the two kinds, and `state` is on this kind's item alone.

The rule reads the namespace's newest 2,000 citing rows. Past that the kind lists what
those rows gave and is `capped`, so `total` is a floor. A read of the rule that fails
puts the kind in `not_listed` with `cause: unavailable`, and the other kinds answer: a
failed read is never answered as no changed evidence.

A fact leaves the kind when a writer reads the document and saves the fact's text
(`settle_op: memory.update_by_id`, `settle_role: writer`), changed or not: the save
stands behind the text as it is. A deleted fact is not listed.

#### Changed upstreams in the worklist

The `upstream_changed` kind lists the memories that rest on another memory that changed
after they were written or last confirmed. A memory rests on another through a
`depends_on` or `derived_from` link (`memory.link`) from its key to the other's, the
upstream; a run's reflection links do not count. The upstream changed when one of its
rows was revised, superseded, retired or expired after the resting row last stood behind
it: when the link was written, when the row's current text was first written, or when the
row was verified, whichever is latest.

Each note is an entry: one resting row on one link. Its `target_key` and `ref` are the
row's key and id, `agent`, `user_id` and `session_id` its writer identity, `state` the
newest change (`revised`, `superseded`, `retired` or `expired`), `waiting_since` when it
happened, and `upstream` that change as `memory.get` lists it in `upstream_changes`: the
upstream row, the link's relation, who changed it, the row that replaced it, and
`also_settles_other_writers`, the live rows at the resting key that someone other than
the caller wrote with an open note on the same link. `upstream_changed_rows` counts the
upstream rows that changed on the link, and `upstream_dependents_flagged` the notes the
upstream key raised in the read. A row resting on two changed upstreams, or on one by two
relations, is two entries, and two users' copies at one key are an entry each.

Entries come grouped by upstream key: the keys by their newest change, newest first, and
a page takes one entry of every key before a second of any, so a page of 100 over 120
changed keys lists one entry of each of the 100 newest. Within a key, entries follow the
upstream version their row stood behind, then the memory key. The kind's `groups_total`
counts the changed upstream keys. `upstream_key` lists the memories resting on one key;
it is taken only with `kinds: ["upstream_changed"]` and refused with any other `kinds`
(422 `VALIDATION_FAILED`, reason `field_not_allowed`).

The read walks the namespace's links in key order, in windows of 100,000 link rows of
any relation. Of each window's counted links it keeps the upstream keys whose rows
changed after the first link into them (at most 2,000 a window), and judges the rows
resting on those, inside the reader's scope on both sides. A namespace with no counted
link answers after one statement. The read stops at the namespace's end, after 2.5
seconds, or what is left of the call's 3-second budget less 0.3 seconds if that is
shorter, which it keeps for the kinds read after it, and, when it only counts the kind
(the all-kinds page, or a listing of another kind), at 1,000 notes. One that stopped
early, or whose 2,000 filled, is `capped`, and its `total` and `groups_total` are
floors, so a count can be lower than a listing's. A row whose history cannot be read
whole is neither listed nor counted, and `degraded` names `upstream_unavailable`. Under
the Postgres memory authority the read finds a change once ClickHouse's copy of the
history holds it: a change the projection has not delivered yet is neither listed nor
counted until a later read. A call that lists the kind reads with sequential
consistency, so a list read after a settle answered shows it settled on any replica;
one that only counts it reads plainly. Since `also_settles_other_writers` is the
caller's own count, the read is shared only by the calls of one caller.

A writer settles a note by writing the link again (`memory.link` with the same
`from_key`, `to_key` and `relation`), which settles it for every row at the resting key;
when the upstream was replaced at another key, the link should point at the replacement
instead. Each entry's `upstream.keep_call` is that call, ready to send: it names the
resting row's namespace, re-affirms the link (`reaffirm: true`) and, when the upstream was
replaced at another key, names the replacement in `successor_key`, where `memory.link`
moves the link. Revising the resting memory (`memory.update_by_id`) or verifying it
(`memory.verify`) settles it too. Nothing done to the upstream settles a note.

`memory.health` counts the notes in `staleness.upstream_flagged`. It first reads whether
the namespace holds a counted link (`staleness.upstream_edges`); with none the count is 0
after that one statement. Otherwise it counts plainly for what is left of the op's
budget less 20 milliseconds, at most 120 milliseconds, and a count cut short is a floor
(`upstream_flagged_lower_bound`): out of time, at 1,000 notes, or at 2,000 changed
upstream keys in one window. A count that failed is null, and so is `upstream_edges`
when its read failed. `memory.backlinks` answers `dependents_total`: the counted links
into its key whose source key holds a live memory the reader can see, one per resting
key and relation.

#### Stale document sections in the worklist

The `stale_section` kind lists the namespace's document sections with an open mark that
alarms: code the section is anchored to changed, moved or went, or a document it was
built from changed ([living documents](./living-documents.md#the-stale-list)). A mark
whose open parts are all back to the text the section was written against is not listed.
Every viewer is answered the same, the oldest mark first. Each one is an entry: its
`target_key` is the document's address, `ref` the mark's id, `state` the mark's worst
state (`changed`, `moved`, `unresolved` or `missing`), `label` the section as
`knowledge.get`'s `stale_sections` names it (at most 120 characters), or
`(whole document)`, and `waiting_since` when the mark first alarmed. An entry
names no commit, author, path or name of the code; `knowledge.get` serves those to a
caller who reads the repository. A copy of a source that is withheld is neither listed
nor counted. The count stops at 1,000 and is then `capped`. A writer settles a section
by fixing the text where it is owned, or by confirming the mark with
`knowledge.update_metadata` after reading the change. To a writer of the namespace, an
entry also carries `open_drafts`: the document's drafts that wait for review, each with
the sections publishing it clears, which the writer leaves to the draft
([reviewing drafts](./living-documents.md#reviewing-drafts)). It is null to a viewer and
when the drafts could not be read, which the answer's `degraded` names as
`open_drafts_unread`.

#### Reports in the worklist

The `report` kind lists the namespace's
[problem reports](../architecture/knowledge-reports.md) that still wait for an answer:
those in the state `open`, `taken` or `needs_evidence`. It is listed to an admin of the
namespace (`listing_role: admin`), the role that lists the report queue. A writer or a
viewer gets the kind in `not_listed` with `cause: role`, and learns neither a report nor
a count; a reporter still reads their own report with `knowledge.reports.get`.

Each one is an entry: `ref` is the report's id, which `knowledge.reports.update` takes,
`label` the report's kind (`missing`, `incorrect` or `outdated`), `state` the report's
state, `agent` `-` and `revision` null. `waiting_since` is when the report was filed.
The entries are ordered by that time, oldest first, so a report taken long ago does not
fall behind one filed today. `total` is the namespace's open-report count and is exact.
An entry carries no problem text, no suggested correction, no reporter and no assignee.

What an entry names as its target depends on the report:

- a report about a memory: `target_kind` `memory` and the memory's key;
- a report about a document of the namespace itself that the namespace still holds and
  serves, a deleted one included: `target_kind` `document` and the document's address;
- a report about any other document, which is a mirrored copy, a document the
  namespace no longer holds, or a copy of a source assigned to a worker subject whose
  connection nobody verified
  [within the bound](knowledge.md#how-long-an-unverified-sources-copies-are-served):
  `target_kind` `document` and an empty `target_key`. A mirrored copy's address belongs
  to the readers its source admits, and the worklist never names one, to an admin its
  source admits included: the report's own page shows it;
- a report that names no target (missing knowledge): `target_kind` `report` and an empty
  `target_key`.

A report leaves the kind when an admin resolves or dismisses it (`settle_op:
knowledge.reports.update`, `settle_role: admin`), and is listed again when it is
reopened. The dashboard's review dialog files a report with a stewardship review that
asks for a correction, so such an item is an entry of the `review` kind and of this one.

#### Drafted answers in the worklist

The `curator_draft` kind lists the answers the
[curator drafted](../architecture/curator.md#drafted-answers) to a repeated question or
to a missing-knowledge report that still wait for review: a candidate that is pending
and holds its text. A decided draft is not listed, and neither is one whose text an
erasure blanked. It is listed to an admin of the namespace (`listing_role: admin`), the
role that reads a draft. A writer or a viewer gets the kind in `not_listed` with
`cause: role`, and learns neither a draft nor a count.

Each one is an entry: `target_kind` is `memory`, `target_key` and `label` the key the
answer would be written under, `ref` the candidate's id, which `learnings.review` takes,
`agent` the candidate's agent (`-` when it stores none), `state` `pending` and
`revision` null. `waiting_since` is when the draft was proposed, and the entries are
ordered by it, oldest first. An entry carries no question, answer, rationale or
evidence: the statement that lists the drafts reads no text column. `total` counts the
open drafts up to 1,000; past that the kind is `capped` and its total a floor.

A draft leaves the kind when an admin accepts or rejects it (`settle_op:
learnings.review`, `settle_role: admin`). An admin reads its text with `curator.status`
or `learnings.list`.

#### Skill drafts in the worklist

The `skill_draft` kind lists the namespace's [skills](../architecture/skills.md) whose
latest revision is a draft: a saved revision that no reader is served until an admin
publishes it or sends it back. It is listed to a writer of the namespace
(`listing_role: writer`), the role `skill.list` shows a draft to. A viewer gets the kind
in `not_listed` with `cause: role`, and learns neither a draft nor a count.

Each one is an entry: `target_kind` is `skill`, `target_key`, `ref` and `label` the
skill's name, `revision` the draft's revision number, `state` `draft` and `agent` `-`.
`waiting_since` is when the draft was saved. An entry carries no description, author,
hash or file text. The entries are ordered by the draft's save time, oldest first, then
by name. `total` is exact: the read is every act of the addressed namespace's skills and
has no cap. Skills of other namespaces the caller reaches and built-in skills are not
listed.

A draft leaves the kind when an admin publishes or rejects it (`settle_op: skill.decide`,
`settle_role: admin`) or the skill is deleted. A save over a published or a rejected
revision is a new draft, listed with its own save time. The draft of an archived skill is
listed like any other.

#### Document drafts in the worklist

The `document_draft` kind lists the agents' drafts of the namespace's documents that wait
for a person ([agent drafts](./living-documents.md#reviewing-drafts)): open drafts that
no later publish outdated. It is listed to a writer of the namespace
(`listing_role: writer`), the role that publishes a draft; a viewer gets the kind in
`not_listed` with `cause: role`. Each one is an entry: `target_kind` is `document`,
`target_key` and `label` the document's address, `ref` the draft's id, which
`knowledge.draft_decide` takes, `revision` the revision the draft builds on, `state`
`open`, `agent` `-` and `waiting_since` when the draft was made. The entries are ordered
by that time, oldest first. An entry carries no author, change note or text, which
`knowledge.get` with `draft_id` serves. A draft of a copy of a source that is withheld
is neither listed nor counted. `total` is exact.

A draft leaves the kind when a person publishes or rejects it (`settle_op:
knowledge.draft_decide`, `settle_role: writer`), or when a publish of the document
outdates it.

#### Suite drafts in the worklist

The `suite_draft` kind lists the namespace's [regression suites](regression-suites.md)
that hold a pending draft case: a case an agent filed that no revision of the suite holds
and that nobody dismissed
([take or dismiss a draft](regression-suites.md#take-or-dismiss-a-draft)). A retired
suite with pending drafts is listed like any other. The kind is listed to an admin of the
namespace (`listing_role: admin`), the role that reads a suite. A writer or a viewer gets
the kind in `not_listed` with `cause: role`, and learns neither a suite's name nor a
count.

Each suite is one entry: `target_kind` is `suite`, `target_key` and `ref` the suite's
name, `agent` `-`, `revision` null and `state` `pending`. `label` is how many of the
suite's drafts are pending ("1 draft case", "3 draft cases"), and `waiting_since` is when
the oldest of them was filed. An entry carries no case id, prompt, expectation, origin or
drafter: the statement that lists the suites reads no draft text. The entries are ordered
by `waiting_since`, oldest first, then by name. `total` counts the suites, not their
drafts, and is exact: the read has no scan cap, so `capped` is never set. The count the
curator's scheduled pass [stores each day](#stored-findings) is that number of suites,
and `namespace.findings_history` shows it to an admin only.

A suite leaves the kind when none of its drafts is pending: an admin publishes a case
under each draft's id (`settle_op: knowledge.suites.publish`, `settle_role: admin`) or
dismisses it. The admin's next read no longer lists it.

#### Questions in the worklist

The `question` kind lists the namespace's open
[questions](tasks-and-decisions.md#questions): the ones asked into one of the
namespace's inboxes that nobody answered, dismissed or settled, past their deadline too.
It is listed to every viewer (`listing_role: viewer`), but a caller sees only the
questions addressed to that caller and the ones addressed to anyone, never one addressed
to another person; a call whose read is narrowed below the whole namespace gets a total
of 0.

Each one is an entry: `target_kind` is `task`, `target_key` and `ref` the question's task
id, `agent` the asking agent, `revision` null, `state` `for_you` or `for_anyone`, `label`
the question's inbox and `waiting_since` when it was asked. An entry carries no question,
option or run. The entries are ordered by when they were asked, oldest first, then by id.
`total` counts up to 1,000 and sets `capped` past that. The count the curator's scheduled
pass [stores each day](#stored-findings) is read by the pass, not by a person, so it holds
only the questions open to anyone, never one addressed to a person, and
`namespace.findings_history` shows it to an admin only.

A question leaves the kind when a writer of the namespace answers it
(`settle_op: question.answer`, `settle_role: writer`), or when it is dismissed with
`task.cancel`.

#### Corrections in the worklist

The `correction` kind lists the namespace's
[corrections](../architecture/corrections.md) that wait for a person. A correction waits
when it is interrupted (it is open and its last write is older than its own idle limit),
or when its change plan is `awaiting_review` or `partly_applied`. Nothing else is listed:
not an open correction still inside its idle limit, a closed one without a plan, a
cancelled one, or a plan that is `applied`, `rejected` or `stale`.

The kind is listed to a writer of the namespace (`listing_role: writer`), by the rule of
`knowledge.corrections.list`: an admin of the namespace gets the namespace's waiting
corrections, and a writer the ones that writer's own principal opened. A writer whose
call names no principal, or whose principal is spelled as a pipeline's actor, gets a
total of 0. A viewer gets the kind in `not_listed` with `cause: role`, and learns neither
a correction nor a count.

Each one is an entry: `target_kind` is `correction`, `target_key` and `ref` the
correction's id, `agent` `-` and `revision` null. `state` is `interrupted` for a
correction that stopped, else the plan's state. `label` is "N of M plan items applied"
for a plan applied in part and empty otherwise, and `waiting_since` is the correction's
last change. An entry carries no input, reason, plan text or opener. The entries are
ordered by the last change, oldest first, then by id. `total` is exact: the read has no
scan cap, so `capped` is never set. The count the curator's scheduled pass
[stores each day](#stored-findings) is the namespace's, as an admin lists it, and
`namespace.findings_history` shows it to an admin only.

A correction leaves the kind when its plan is accepted whole
(`settle_op: knowledge.corrections.apply`, `settle_role: admin`; the accepter is a
signed-in admin who did not prepare the plan), when its opener or an admin rejects the
plan or cancels a correction that stopped, or when its host writes to it again.

An admin settles a conflict or a proposal; an agent of a workload trust also settles the
conflicts of its own namespace
([resolving conflicts](memory/conflicts-and-refusal.md#resolving-conflicts)). The
conflict kind's `reason` says so, and its `settle_role` is the role the settling
operation declares, which the owning agent's token does not carry. A writer
settles a stale verification with
[`memory.verify`](memory/history-and-provenance.md#attestation-memoryverify): verifying
again stands behind the content as it is, `revoke=true` withdraws the verification, and
either way the row leaves the kind. A conflicted row with a stale verification is one
item under each of the two kinds. A proposal is never listed as a stale verification,
and neither is a row whose verification was revoked.

Inside a kind of memory rows the order is `served_count`, most first, then the oldest
write.
`served_count` is the number of retrieval reads that returned any live copy of the row's
key in the namespace over `window_days` UTC days, today included (30 by default, 1 to
90); the copies of a key share it. `served_agents` is the distinct agents among those
reads and `last_served_at` the newest. The count holds reads by a named agent or
consumer. It leaves out key lookups (`memory.get`, `memory.bulk_get`, `memory.list`),
dashboard and assistant reads, evaluation reads (`memory.search` with `auto_touch:
false`, `memory.ask` with `reinforce: false`), benchmark runs and reads that name neither
an agent nor a consumer; the answer says so in `served_covers`. A read returns a proposal
only when it asks for proposals (`include_proposed`), so a proposal's count is 0 until
such a read returns it, or a read returns a fact another identity wrote under its key.
`served_recorded: false` says the namespace recorded no served read in the window: every
count is 0 and the order is by last write. `used_count` and `harm_count` are the row's
own all-time totals.

```bash
loom worklist --namespace <ns>                             # each kind's total, reason and settling role
loom worklist --namespace <ns> --kind conflict --limit 20  # and that kind's rows
loom call namespace.worklist namespace=<ns> kinds:='[]'    # the same totals, as JSON
loom call namespace.worklist namespace=<ns> kinds:='["review"]'  # the reviews that wait, as entries
loom call namespace.worklist namespace=<ns> kinds:='["definition_dispute"]'  # the disputed names
loom worklist --namespace <ns> --kind evidence_changed     # the facts whose cited document changed or is gone
loom worklist --namespace <ns> --kind upstream_changed     # the memories resting on a changed upstream, by upstream
loom worklist --namespace <ns> --upstream <key>            # the memories resting on one changed upstream
loom worklist --namespace <ns> --kind stale_section        # the document sections that may be stale
loom call namespace.worklist namespace=<ns> kinds:='["curator_draft"]'  # the curator's drafted answers, for an admin
loom call namespace.worklist namespace=<ns> kinds:='["skill_draft"]'  # the skill drafts, for a writer
loom worklist --namespace <ns> --kind suite_draft          # the suites whose draft cases wait, for an admin
loom call namespace.worklist namespace=<ns> kinds:='["report"]'  # the open reports, for an admin
loom call namespace.worklist namespace=<ns> kinds:='["correction"]'  # the corrections that wait, for a writer
```

`loom worklist` prints the kinds that were not listed with their cause and no number,
and `--json` prints the operation's answer. A row of `evidence_changed` prints its
`state` after its key. Under `upstream_changed` each upstream key is a header with its
change, its date, who made it and how many memories rest on it; each memory under it
prints its key, its link's relation and its writer, and the user and session when the
row names them. Under each memory a `settle:` line is its entry's `keep_call` as a
ready `loom call memory.link ... reaffirm:=true`, and under a memory whose upstream was
retired or expired a `remove:` line is a ready `loom call memory.link ...
tombstone:=true` that removes the link; both name the namespace and each `--org`,
`--server` and `--profile` given.

The call writes nothing. A token whose read scope is narrower than the namespace is
refused (403 `AUTH_INSUFFICIENT`): the served counts have no user or session to narrow
by. Under the Postgres authority it reads at the published barrier, as the inventory does
([storage authority](../architecture/storage-authority.md)).

### Stored findings

`namespace.audit`, `namespace.validate`, `namespace.worklist` and the [document
check](./living-documents.md#the-document-check) answer for the moment they are called.
To see whether a namespace is getting better, read what the curator's scheduled pass
stored: once a day it runs the four and keeps how many each rule counted ([the finding counts](../architecture/curator.md#the-finding-counts)). A count
is stored while the curator worker runs (`LOOM_CURATOR_ENABLED`) and the namespace's
curator mode is not `off`.

`namespace.findings_history` (viewer) answers the stored days of the last `days` UTC
days, ending today (30 by default, 90 at most), newest first:

```bash
loom call namespace.findings_history namespace=<ns> days:=30
```

| Field            | Holds                                                                                                                                                                                                            |
| ---------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `codes`          | Every code an answered day counted, once: its `key` (`<source>.<code>`, the source `audit`, `validate`, `worklist` or `knowledge`), its severity, its rule version and what the code means.                      |
| `days[].counts`  | Each key counted above zero. A key of `codes` that is in neither `counts` nor `not_run` counted zero that day.                                                                                                   |
| `days[].not_run` | The keys of `codes` whose rule did not run that day: not counted, which is not zero. `complete` is false on a day a rule or a whole report was skipped, named in `rules_skipped`.                                |
| `days[].rose`    | The keys counted higher than on the previous stored day, whatever the gap between the two, under the same rule version. The oldest answered day is compared only with a row stored on the day before the window. |
| `rule_changed`   | Per day, the keys whose rule version differs from the previous stored day's: the two counts do not compare, and the key is never in `rose`.                                                                      |
| `not_shown`      | The worklist kinds the caller is not shown, by key: those above the caller's role, and `correction` below admin. Their counts are in no other field, and a day that skipped only such kinds is `complete`.       |
| `scheduled`      | Whether a count is stored from now on. The days already stored are answered either way; `cadence_seconds` is the time between two passes.                                                                        |

The dashboard's audit card shows the stored days of the last 30 days as a table,
**Over time**, or of the last 90 when its **Over time** select says so
([Ask AI](dashboard.md#ask-ai)).

A day with no stored row is absent from `days`: a gap, never a zero. Each count was
computed at its report's default inputs, so it equals what the report answers a caller
who sets none; a call with another window or scope answers other numbers. A token whose
read scope is narrower than the namespace is refused (403 `AUTH_INSUFFICIENT`): a stored
count has no user or session to narrow by.

A namespace that named a reminder inbox is also told once a week: the
[weekly reminder](../architecture/stewardship.md#reminders) carries the critical audit
findings and the validation errors of the newest stored day, and says so when the
counts stopped being stored. One critical finding or one validation error causes the
week's post. A warning, an info finding, a worklist kind and a count that rose cause
none. The alert is weekly, and it needs the reminder inbox, the curator worker and the
namespace's curator mode.

## Inspecting one user, agent or session

`memory.inspect` (viewer) takes `subject` (`user`, `agent` or `session`) and `id`, the
`user_id`, agent name or `session_id` to look at; the unset `-` and `*` name no one and
are refused. It changes nothing it reads and gives no recall credit. Like
`memory.list`, it writes one exposure-ledger row for the rows it lists.

- **`own`**: the live rows whose identity names the subject. For an agent, the rows
  written under its name; the name says which agent a row is from and is not a read
  boundary. For a user, the rows filed under that `user_id`, whoever wrote them: what a
  token pinned to the user (`read_scope: own_user`) reads. For a session, the rows
  written in that `session_id` by any user; a token pinned to one user and the session
  (`read_scope: own_session`) reads that user's part.
- **`others`**: every other live row of the namespace. A member reads these as well, so
  `own` alone never stands for everything a user, agent or session can read. Neither
  view counts the promoted rows (`memory.promote`), which a search serves to every
  agent as well.
- Each view's `definition` says in plain words which rows it holds; its `refs` lists
  the exact column it means, and the read scope and op where the definition names one.
- Each view counts its rows by type, status and source class, lists its top tags and the
  registered categories its rows are filed under, and its newest rows (`sample_limit`,
  default 10) with `memory_id`, `version`, the `content_sha256` `memory.get` serves,
  `actor`, `sensitivity`, the number of versions the history holds (the entity
  tagger's re-emits included, which `memory.history` leaves out) and a 200-character
  excerpt. A high-sensitivity row has neither the excerpt nor the hash; a value
  larger than `namespace_report_hash_max_bytes` (0 cites none) and a row revised
  between the listing and the citation read have no hash. `complete` is false when
  the listing holds fewer rows than the view, the view's counts could not be read, or,
  under the Postgres authority, ClickHouse could not be shown to hold what the
  namespace committed: the wait ran out or Postgres did not answer (`skipped` names
  `projection`).
- **`activity`**: the calls the ledger files under the subject per operation in
  `window_seconds` (default 7 days), attempted and succeeded, without worker rows or the
  calls of the dashboard, the assistant and the command line's inspection commands. The ledger files a call under the `agent`,
  `user_id` and `session_id` its arguments name, or the user and session a narrowed token
  is pinned to, so a call made by anyone that names the subject is counted, and a served
  `memory.inspect`, which names none, is not. A call shows that a tool ran, not that its
  result reached a model. `gap` says when the ledger keeps fewer days than the window (the
  namespace's own `retention_days`, else the deployment's).
- **`settings`**: the guide's revision and summary, the number of registered categories,
  and the operator extraction policy only for the org's admin or an admin of the
  namespace (`extraction_policy_unavailable` says why it is missing). Extraction instructions are
  sent per request; no user, agent or session setting stores them, and
  `extraction_instructions_refs` names the op and argument that carry them.
- A section that cannot be read is listed in `skipped`; a skipped section is not an empty
  one. A token narrowed below the namespace (`read_scope`) cannot call it.

## Drafting changes to how memories are made

`namespace.tune` (viewer) reads the namespace's audit, its tags and key layout, its
registered categories, its guide, its ontology and entity graph and, for the org's admin
or an admin of the namespace, the operator extraction policy in force, and drafts changes
to the settings that create its memories. It reads the whole namespace, not one user,
agent or session (`memory.inspect` shows one), and applies nothing. It calls no model,
except for the entity types an admin asks for ([ontology drafts](#ontology-drafts)), and
`model_used` says when it did. Each proposal names:

- **`target`**: the setting it changes. `extraction_instructions.request` (the
  instructions a `memory.set_from_messages` request sends; no user, agent or session
  setting stores them), `namespace.category`, `namespace.guide`, `namespace.ontology`
  ([below](#ontology-drafts)), or for documents
  `settings.knowledge_chunking` and `settings.document_extractors_json`
  ([below](#document-drafts)). Extraction rules are
  never drafted as the operator extraction policy: a policy in force overrides every
  other instruction and turns off extraction's recovery passes, so a style rule there
  would cost facts the namespace keeps today. A rule whose exact text the policy in force
  contains is not drafted again.
- **`current`** and **`proposed`**: the setting's value now and the value it would set,
  with `current_revision` for the guide.
- **`evidence`**: the audit findings it answers (`finding_codes`), how many rows support
  it (the first `sample_limit` cited by `memory_id`, `version` and the `content_sha256`
  `memory.get` serves, one from each finding in turn), and how many it must keep working
  for (`counter_count`: at least the rows of the smallest population the checks read that
  none of them flagged, or the tagged rows another category already holds; null when that
  count could not be read, and for a guide, which changes no stored row).
- **`affected_agents`**: the writers the change shapes, at most 20, with
  `affected_agents_total`: for extraction instructions, the agents whose rows extraction
  wrote; for a category or the guide, every agent that wrote live rows;
  `affected_agents_total` is null when the namespace's writers could not be read.
- **`effect`** (`future`) and **`historical`**: a setting shapes the memories written
  after it changes; reworking stored rows (`memory.move`, `memory.assign_category`) is a
  separate action with its own approval.
- **`apply`**: the ordinary write, its arguments (`args_complete: false` when they are a
  part to merge into each request), the role it needs and its guard.
  `namespace.guide_set` refuses a guide that moved past `expected_revision`;
  a category draft sends `if_match_sha256: "absent"`, so `namespace.register_category`
  refuses it when a category of that name was registered after the drafts were read.
- **`refs`**: each exact name the draft's text says in plain words, for a caller that
  acts on it. A setting is named as it is changed: `settings.set <field>` when it changes
  live, its `LOOM_` variable when only the environment sets it. A `skipped` reason about a
  setting, a lost capability, a finding or an error code, or one that tells the reader to
  act, names the exact names in parentheses; the `projection:` line and the `audit.<check>`
  lines carry their source's text as it is.

The drafts come from fixed rules: an extraction rule per writer-side audit finding
(double-encoded values, JSON-prefix excerpts, oversized values, episodic blobs,
coordination state, hand-rolled index rows), drafted only when `memory.set_from_messages`'
extraction writes into the namespace (rows with its source trace) and at least one of the
finding's cited rows came from it, since the instructions reach nothing else; a finding
none of whose cited rows extraction wrote, a finding the audit cited no live row of, or a
namespace extraction writes nothing into, drafts nothing and is named in `skipped`. Its
affected agents are the agents whose rows extraction wrote, it cites the flagged rows
extraction wrote, and the flagged counts cover every writer. A key's layout is the
writer's (extracted keys are sanitized), so no rule is drafted for it. Then a category per
tag on at least `min_rows` live rows with no category of its name, and a guide listing the
key prefixes and tags (or the prefixes an existing guide leaves out) on at least
`min_rows` rows; none in a personal collection (`col-me-…`), which takes no guide. A tag
or prefix that is not a plain name is never drafted, so text stored in rows cannot steer a
target or an argument; neither is a `<prefix>:` tag (`source:`, `speaker:`, `agent:`),
which says where a row came from, not what it is about. A check the audit could not run is
listed in `skipped` as `audit.<check>`. A token narrowed below the namespace
(`read_scope`) cannot call it.

A guide draft's text lists at most 12 key prefixes, the most used of those it adds, and
for a namespace with no guide at most 12 tags picked the same way, each by name and with
no row count; the counts are the last clause of its `rationale`. The draft's `id` therefore stays the same while the namespace
is written to, and changes when a prefix or tag enters or leaves the listed set or the
guide changes. A namespace with no guide whose tags could not be read drafts no guide,
and `skipped` names the read.

### Applying the drafts a person selected

`namespace.tune_apply` (writer) applies guide and category drafts by id. A call names 1
to 20 `proposals`, each the `target`, `id` and `current_revision` of a draft as
`namespace.tune` answered it, and the `min_rows` and `max_category_proposals` the drafts
were read with. A proposal has no field for a value or an argument: the server computes
the drafts again, once per call and before the first write, and writes only a draft it
still proposes, through the draft's own op (`namespace.guide_set`,
`namespace.register_category`) with the arguments and the guard it computed. `results`
holds one entry per proposal, in the order sent:

| `status`         | Meaning                                                                                                                                                                                                                                                                                            |
| ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `applied`        | The draft's write ran. A guide draft answers the new `revision` and its `undo`.                                                                                                                                                                                                                    |
| `noop`           | The namespace already holds what the draft sets.                                                                                                                                                                                                                                                   |
| `refused`        | `code` is `PRECONDITION_FAILED`: the guide is at another revision than the draft was read at, or a category of that name was registered after the drafts were read. Read the drafts again.                                                                                                         |
| `not_proposed`   | No draft of this target has this id now: the guide, the tags or the key layout changed, or the draft is applied already.                                                                                                                                                                           |
| `not_applicable` | The target is not applied here, and no read is made for it: extraction instructions go with each writer's own requests, an admin accepts or rejects an ontology draft with `namespace.register_ontology`, and the two deployment settings keep their own route. `detail` says where it is applied. |
| `failed`         | A read the target's drafts depend on failed (`detail` names it as `skipped` does), or the write raised (`code` and `detail` carry its error code and message, or the error's kind and the request id to look up).                                                                                  |

One proposal's status never stops the next, nothing is rolled back, and the answer counts
each status. `revision` is the guide's revision after the proposal whenever the guide's
write ran, so a refused caller knows what to read. Under the Postgres memory authority a
call made while the namespace's projection is behind, or Postgres is down, fails with
that 503 before any write. The answer and the audit row hold ids, statuses and revisions,
never the guide's text, a category's description or a drafted value. A token narrowed
below the namespace (`read_scope`) cannot call it, and no MCP toolset lists it: an agent
reaches it by name, after a person approved the drafts.

An applied guide draft answers `undo`: the `op` (`namespace.guide_set`),
`restore_revision` (the revision the guide was at) and `expected_revision` (the revision
the draft wrote). To undo, read the earlier text with `namespace.guide_get` and that
`revision`, and send it to `namespace.guide_set` with that `expected_revision`; a
`restore_revision` of 0 means there was no guide, and the undo sends an empty `content`.
A category has no undo: registering it again corrects its description, and it is not
removed.

A repeat under the same `Idempotency-Key` answers the stored answer and writes nothing. A
repeat without one finds each applied draft no longer proposed, or refused by its guard,
and writes nothing either.

### Ontology drafts

The entity types and relation verbs extraction is offered are the namespace's accepted
ontology entries ([entity types](entity-graph.md#entity-types)). `namespace.tune` drafts
them as `namespace.ontology` proposals, at most `max_ontology_proposals` of each kind
(default 5; at most 8 entity types). A drafted name is one no entry of the namespace
holds at any status, so a name an admin rejected is not drafted again. Each draft names
as affected the agents whose rows extraction wrote, the only writes an accepted entry
reaches. The graph reads behind the drafts count a row as the facts reads do: while it
holds the value that gave its triples and types, its status is live, it has not expired,
and it is not `high`; a row whose validity has ended still counts for its types, not for
its triples. Each graph read scans the namespace's live rows and its triple rows, and
stops at 5,000,000 rows read: where one row in ten states a triple, the type sample
(which scans the live rows twice) stops near 2,000,000 live rows and the verb count near
3,500,000, and where every row states two, near 700,000 and 1,000,000. Past it the
section is named in `skipped` as past a row cap. Once a namespace accepts any verb,
extraction answers its writers with an `ontology_warnings` entry for each verb it uses
that is not accepted. The built-in assistant's `namespace.tune` call drafts no ontology
entries; the tune card's own read drafts them, shows each with Accept and Reject, and asks
for entity type drafts when an admin presses its **Draft entity types**.

- **Relation verbs**, with no model: each relation the triples of at least `min_rows`
  rows state, across at least `min_rows` distinct subject and object pairs, most rows
  first. Inferred facts are not counted, and a relation that is not a plain ASCII name
  (letters, digits, `_`, `.` and `-`) is not drafted, so a verb in another script gets no
  draft. The evidence cites the rows. The name is the stemmed form triples store
  (`managed by` is stored as `manag_by`). A point write stems a verb once and extraction
  twice (`founded by` is `found_by` from a point write and `find_by` from extraction), so
  a registered name blocks the draft of each form: a registered `founded_by` keeps both
  `found_by` and `find_by` from being drafted. Extraction compares a fact's verb, stemmed
  once, with the accepted names as written, so an accepted `find_by` still draws an
  `ontology_warnings` entry for `founded by`.
- **Entity types**, only with `draft_entity_types: true` and for the org's admin or an
  admin of the namespace: one model call over the 200 entities the most rows state facts
  about (as the subject or object of a stated triple), leaving out those the facts reads
  give an accepted type and those whose name has an identifier shape (a path, a URL, a
  commit, an error code, a version), each with those of the three relations it takes
  part in most that are plain ASCII names, as a verb draft's are. A fact's topics and
  files are not entities here: extraction never types them. The call runs under the
  namespace's daily spend cap and its customer policy, and waits at most
  `namespace_tune_types_timeout_s` (default 20). The server keeps a type whose name is
  lower case (letters, digits and `_`, at most 32 characters) and that groups at least
  `min_rows` of the sampled entities; its `rationale` lists the first 12. A name that
  holds a sampled entity as whole words (`alice_team`) is dropped, and so is one a
  registered entry spells with other case or separators (`Billing Service` for
  `billing_service`). `user`, the name every first-person form is stored as, does not
  count as a sampled entity there. A definition that is not printable ASCII, or that
  names a sampled entity in any case, with any separators between its words and without
  the accents Unicode decomposition separates (`é` reads as `e`, `ø` does not), is
  dropped, and one that does not is cut to 160 characters, so accepting a type draft
  stores no memory text in the ontology; a verb draft names a relation as the
  namespace's triples store it. An accepted definition goes into extraction prompts as
  written while the type is among the first 20 accepted by name (a session capture's
  prompt has none). A dropped definition is written by registering the name again with a
  `description` through the API; the dashboard does not edit descriptions. Reads made
  LLM-free (`LOOM_READS_LLM_FREE`), a caller who is not an admin, or whose access or
  copy of the extraction policy could not be read, a `min_rows` above 12 (a type lists
  at most 12 members), fewer untyped entities than `min_rows` once identifiers (URLs,
  commits, errors, versions, file paths) are left out, an over-cap namespace or a spend
  that could not be read, a customer policy that refuses the model, a reply that stopped
  early or did not parse, a reply none of whose types is kept, and a call past the
  timeout each draft nothing and are listed in `skipped` under `ontology.entity_types`.

A draft's `apply` is `namespace.register_ontology` with `status: "accepted"` and its
`reject` the same write with `status: "tombstoned"`, both an admin's. Neither has a guard:
registering a name again replaces its entry. Accepting changes no stored row; memories
written after it are extracted with the new entry. `namespace.tune_apply` answers
`not_applicable` for these drafts.

### Document drafts

The settings that cut and extract documents are the deployment's, the only place they
live: a document draft's `scope` is every namespace of the deployment, its evidence is
this namespace's, and its `apply` names how the setting is changed (`via`).

- **Chunk size and stride** (`settings.knowledge_chunking`): up to
  `namespace_tune_document_sample` live documents (default 50, picked by a hash of their
  `source_uri`) are cut again in process at the current `knowledge_chunk_size` and
  `knowledge_chunk_stride`, each by the chunker its write path uses: a text document's
  text, an ingested document's stored artifact, until 8 MiB of text and artifact is
  loaded; a document past that, a text over 2,000,000 characters or an artifact over 8
  MiB counts as `unread`, and `load_cap` states the total. Nothing is written, no model
  is called and no text is returned. `chunking` reports the cut: chunk count, characters
  per chunk, the sections the size cuts into more chunks than their structure makes
  (`sections_cut`), the largest embedding input in tokens and how many inputs are over
  the embedder's limit (null when its provider states none Loom checks). A size is
  drafted when an input is over the limit (the largest smaller size that fits, down to
  200), or when more than a quarter of the sampled sections are cut over at least five
  documents and the limit is known (the smallest larger size, up to four times the
  current, that keeps three quarters whole within it); each candidate size is tried
  once, nearest first, and the stride keeps its ratio to the size. `preview` holds the
  sample cut at both values. `apply` is `settings.set` (`POST /v1/admin/settings.set`, a
  platform admin) with `expected`, and `apply_also` sets the stride. A sample that
  breaks neither rule drafts nothing, and stands as the evidence. So does a
  `knowledge_chunk_size` of 0 or less, which cuts no window (a text document is one
  chunk, an ingested one a chunk per block), and a `knowledge_chunk_stride` of 0 or
  less, which windows no section or block longer than the size: no size is drafted for
  either.
- **Extractor routes** (`settings.document_extractors_json`): a format whose sources'
  current job failed `format_unavailable`, or whose published extractions are
  incomplete, is routed to a configured extractor that declares it in its capabilities.
  The service a source goes to now is read as ingest reads it, from its format and media
  type; the draft adds a route for the format itself, which wins over a media-type
  route, so it takes every source of the format. Of the services that declare the format
  (for incomplete extractions, those that did not make them), the route goes to one its
  sources already work on (extracted whole, or failed sources whose service declares the
  format now), else one its media-type routes reach, else any, a service that did not
  make its incomplete extractions first within each. A route can still move sources that
  extract whole on another service, and its rationale names them; a route that does not
  answer the incomplete extractions says so in `skipped`. The draft names the service by
  the setting holding its URL, never the URL, which can carry a credential, so
  `args_complete` is false; `via` is `environment`, in force once each server and worker
  restarts. A format no configured extractor declares drafts nothing and is named in
  `skipped` (`extractor.<format>`), as are failed sources whose service declares the
  format now, which are ingested again instead.

Decision extraction (`loom decisions extract` and the source sync's mining) builds its
prompt from fixed text and takes no instructions from a request, a namespace or an org,
so no instruction is drafted for it; `skipped` says so when the namespace has documents.
Stored documents keep their chunks and extraction: cutting or extracting them again is a
separate action (`historical`).

## A namespace's guide

A namespace's guide is a Markdown README for it: what the namespace holds, its key
layout, what each tag means and which ops to call. Agents read it before their first
write and update it when they change one of those conventions; people read the same
text. It holds conventions about the data, never the facts themselves, which stay in
memory where search and erasure cover them.

| Operation                 | Role   | Does                                                                                                                          |
| ------------------------- | ------ | ----------------------------------------------------------------------------------------------------------------------------- |
| `namespace.guide_get`     | viewer | The current guide (or a past `revision`): its text, one-line summary, revision, writer and note.                              |
| `namespace.guide_set`     | writer | Writes the next revision when `expected_revision` is the current one; otherwise refuses with the current guide to merge into. |
| `namespace.guide_history` | viewer | The newest revisions with their summary, note, writer and length.                                                             |

Every save names the revision it was made from. Of two agents editing from one revision,
the first save lands and the second is answered `conflict: true` with the guide as it
now stands; the agent merges its change into that text and saves again with the returned
revision. The server never merges the text itself. A retry of a save that landed finds
its own text current and writes nothing. A save that leaves out `summary` keeps the
current one, and an empty `content` clears the guide. An end user's personal collection
(`col-me-…`) takes no guide. Every revision is kept, so `namespace.guide_get` with a
`revision` reads any of them.

Where the namespace requires independent review
([the review rule](memory/writing.md#the-review-rule)), a person saves the guide: every
session of the namespace is given its text. A service account's or a pipeline's
`namespace.guide_set` answers 403 `AUTH_INSUFFICIENT` with `reason: "review_required"`
and the message "This namespace requires independent review: a person saves the
guide.", and writes no revision.

`namespace.guide_get` with `known_as_of`, a record time, reads the guide as it stood
then: the newest revision written by that time, with `updated_at` as its record time. A
revision that cleared the guide answers `found: false` with its number. The answer adds
`since` (`current` when no later revision exists, `changed` when one does),
`superseded_at` (when the next revision was written) and a `coverage` block that says
whether the answer is complete ([past-time reads](memory/past-time-reads.md#skills-and-guides)).
A time before the first stored revision answers no guide and lists
`before_retained_history`; `known_as_of` with a `revision` is refused.
`loom history get --guide --namespace <ns> --known-as-of <time>` prints it, and the
guide dialog of the dashboard has an **As recorded at** field: with a time set it shows
the guide of then, read-only, marked **changed since** when a later revision exists.

The guide reaches agents without being asked for:

- **At session start,** `context.pack` renders a `namespace_guide` section: the guide's
  revision, writer and summary, then its text cut to the section budget. The budget is
  200 tokens in every mode, which is 800 characters with that head line counted. A guide
  that does not fit is cut there, and its head line then names `namespace.guide_get`,
  which returns the whole text. A call raises the budget with `section_token_budgets`:
  `{"namespace_guide": 600}` allows 2,400 characters. The `loom_context_pack` tool takes
  the field without listing it. The text is recalled data, escaped and indented under one
  item like any other writer's text.
- **At session start in a member's other namespaces,** the pack's `other_namespaces`
  section carries the guide of each namespace the member has taken up
  ([what a session is given from other namespaces](#what-a-session-is-given-from-other-namespaces)).
- **In the directory,** each `namespace.browse` row of a public namespace carries its
  `guide_revision` and `guide_summary`, and `query` also matches the guide's summary,
  so an agent looking through many public namespaces finds the one whose guide
  describes what it needs. A private row shows no guide to someone who is not a member,
  and a restricted row shows none at all.
- **`namespace.get`** carries `guide_revision` and `guide_summary`.

The MCP primer (the `initialize` instructions and `loom_activate`) holds no guide: an MCP
session reads it in a pack or with `namespace.guide_get`.

Reading a guide takes read access to its namespace, since a public row's visibility
widens no read: `namespace.browse` shows the org each public namespace's summary, and
the whole guide is for its members (`namespace.join`). In the dashboard, the Memories
page header has a **Guide** button beside **Add memory**, described by the guide's
revision and summary; on a namespace with no guide it opens a writer straight into the
editor. A first guide, from there or from Namespaces in your org, starts on an outline
of what a newcomer asks (what the namespace holds, its keys, its tags, how to use it)
that cannot be saved unchanged. Namespaces in your org shows a public namespace's guide
summary under its description; for a namespace you belong to, the summary opens the
guide, or the **Guide** menu item where no summary is shown. A writer edits it from
either place, saving from the revision they opened, as an agent does. A namespace
erasure deletes every revision of its guide.

## The mentor

`mentor.brief` returns advice for one agent with the evidence behind it: its calls over a window (default 7 days),
the planes the namespace offers, and each hint with the counts that fired it. The calls and the exact-key read counts
leave out a coding-agent plugin's reads of a repository's test cost row (key `repo:<id>/test-cost/pytest`),
command conventions row (key `repo:<id>/command-flags/shell`) and command cost row (key
`repo:<id>/command-cost/shell`), which its prompt hook sends under the session's agent;
the ladder below counts them, as rows the ledger records under the agent.
`context.pack` renders up to three hints at session start, and a successful response carries at most one (`hint` on
MCP, `X-Loom-Hint` on HTTP), capped by `LOOM_MENTOR_MAX_HINTS_PER_SESSION`.
`loom mentor --org … --namespace … --agent …` prints the whole brief. See the
[mentor ops](../reference/operations/mentor.md).

`planes` lists every plane the mentor knows: its name, the agent's calls to it in the window,
whether the namespace has it (`available`; `null` when the mentor could not tell: a fact it could
not read, and always for `tasks`, since the profile reads no inbox and
[`inbox.list`](../reference/operations/inbox.md#inboxlist) answers that) and one line on when to
use it. The mentor has a rule for a plane with `mentored: true`. The others (`skills`, `tasks`,
`conversations`, `profile`, `namespace` and `erasure`) are listed and counted, never reported as
unused. `skills` counts the `skill.*` calls; `tasks` counts the `task.*` and `inbox.*` calls, among
them the `task.counts` a coding-agent plugin sends at session start under the session's agent.

A response's hint never waits for a read. A call that finds no profile cached starts the
profile read in the background, and a later call carries the profile's hints. Each server
process runs at most an eighth of `LOOM_CH_POOL_MAXSIZE` of these background reads at once
(8 at the default of 64, at least 1, and 8 when the pool is unbounded), so the reads of a
burst of new namespaces do not queue ahead of requests. A call that finds that many in
flight starts none; a later call of the same agent starts it, and its profile hints arrive
later.

A brief's `usage_evidence` lists what the agent's use of Loom shows, one rung each, with
who recorded it (`server`: Loom saw it; `client`: a caller reported it, unverified). The
rungs are read at each brief, not from the cached profile, over the window the brief
reports. Those read from the call ledger
(`attempt`, `success`, `committed_write`, `returned_hit` and the `memory.outcome` labels)
count the rows it records under the agent, which is the agent a call's body names (for a
call by key, the row's writer, whoever calls): a call whose body names no agent (a read by
id, an MCP `memory.update`, the Python SDK's `memory.update` by default) or that reads
across agents and is recorded under `*` (`memory.search` and `memory.ask` from the SDKs,
MCP's cross-agent reads, a `memory.outcome` that names no agent) is not counted. The
ladder uses none of the profile's counts, so it answers when the mentor is off too; a
brief about no agent in particular has no ladder.

| Rung                  | Source   | Counts                                                                                                                                                                                                                                                                                              |
| --------------------- | -------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `attempt`             | `server` | calls made, answered or not; not the dashboard's or the assistant's, a brief, or the verdict a deferred `memory.ask` leaves                                                                                                                                                                         |
| `success`             | `server` | those that returned without an error; a read that found nothing counts                                                                                                                                                                                                                              |
| `committed_write`     | `server` | `memory.set` calls that stored a row: not a no-op, a dry run or a replay                                                                                                                                                                                                                            |
| `indexed_write`       | `server` | memories first created in the window (one per user, session and key), by any write op, with a vector from the current embedder, in a served status and not expired                                                                                                                                  |
| `returned_hit`        | `server` | a `memory.search` or `memory.ask` that did not abstain, a `search.query` with a memory, document or conversation hit, a get that found its key                                                                                                                                                      |
| `client_acknowledged` | `client` | distinct memory keys the agent reported relying on: `run.complete` `memories_used` and a `memory.outcome` by id that said `used` or `positive` and landed on a row; not a label by key (recorded under the row writer's agent), the Python SDK's `outcome` calls (no agent) or `memory.outcome_run` |
| `task_outcome`        | `client` | the agent's runs graded `pass` or `fail` (`run.grade`), as the grader reported it                                                                                                                                                                                                                   |

A returned hit does not show that the answer reached the model or changed its work.
`ledger_from` is the agent's oldest ledger row in the window, and `ledger_retention_days`
how long the configured retention keeps the namespace's ledger rows (0: until deleted); a
window longer than that leaves the rungs read from the ledger covering less than it names.

[`mentor.guide`](../reference/operations/mentor.md#mentorguide) returns how to use Loom, written for a model: the
`loom` skill in `skills/loom/`, as `part` `skill` (the loop and the rules), `reference` (every plane with its ops) or
`all`. It is the same for every caller, so any viewer token may read it, including one narrowed to a user, and an end user's over HTTP.

## Throwaway namespaces

Benchmarks and harnesses write into namespaces under the prefixes in
`LOOM_NAMESPACE_BENCH_PREFIXES`; auto-register stamps them `kind = bench`. The
`namespace_gc` worker purges bench namespaces with live memory and no write for
`LOOM_NAMESPACE_GC_IDLE_HOURS` (default 24) through one list-scoped erasure saga per
batch. A pass reads the namespace registry and the write marks and memory rows of
registered bench namespaces only; it does not read other namespaces' memory.
`loom namespaces-gc --org <org>` lists candidates, and `--erase` purges them by hand;
`loom namespaces-adopt` gives namespaces that hold memory but no registry row an owner row.

## Settings

| Setting                                                        | Effect                                                                                  |
| -------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `LOOM_NAMESPACE_AUTOREGISTER_ENABLED`                          | First write registers the namespace.                                                    |
| `LOOM_NAMESPACE_BENCH_PREFIXES`, `LOOM_NAMESPACE_GC_*`         | Which namespaces are throwaway, and when the GC erases them.                            |
| `LOOM_MENTOR_TTL_SECONDS`, `LOOM_MENTOR_MAX_HINTS_PER_SESSION` | Mentor cache and the per-session cap on per-call hints; a TTL of 0 disables the mentor. |
| `LOOM_CONFLICT_THRESHOLD`                                      | The deployment conflict threshold a namespace inherits.                                 |

See [configuration: namespace registration and GC](../reference/configuration.md#namespace-registration-and-gc)
and [configuration: context](../reference/configuration.md#context).

## Limits

- A namespace name is 1–128 characters; kebab-case is recommended.
- `namespace.delete` is a soft delete. It never removes memory; an erasure does.
- Changing `default_conflict_policy` or `retrieval_defaults` changes how later writes and
  searches behave; rows already stored are not re-judged.
- `memory.promote` shares within one namespace. Another namespace sees a fact only
  through a copy (`memory.copy_to`, `memory.cross_promote`), which does not follow later
  edits of the source.

## Related

- [Identities and namespaces](../concepts/identities-and-namespaces.md) — the model.
- [Tokens and grants](../guides/tokens-and-grants.md) — minting and scoping access.
- [The dashboard](dashboard.md) — Namespaces in your org, Settings and the admin drawer.
- [Security architecture](../architecture/security.md) — how a request is authorized.
- [Operations reference: namespace](../reference/operations.md#namespace),
  [grants](../reference/operations.md#grants), [mentor](../reference/operations.md#mentor),
  [agents](../reference/operations.md#agents).
