# Use Loom without the dashboard

Everything the `/me` dashboard does can be done from a terminal, a script or
an agent's shell. Sign in once with `loom login`, then use `loom call` or the
Python SDK. The table below has a row for every entry of the dashboard's navigation; what a
view shows that no row lists is an operation too (`loom call --list`).

## Sign in

```console
$ loom login --server https://loom.example.com   # approve on any browser: password or SSO
$ loom whoami
$ loom logout
```

`loom login` takes `--server <server-url>` (else `LOOM_BASE_URL`, else `http://localhost:7777`), `--profile <name>`,
`--org <org>`, `--wait <seconds>` and `--no-browser`; `--server` takes
[the server's address alone](tokens-and-grants.md#sign-in-from-a-terminal-or-a-notebook). It prints the address to open
with the one-time code and ends with `Signed in to <server-url> as <subject> (<org>).`; a session the profile held is
ended on its server. `loom whoami` prints the session as JSON: its `profile`, its `server` and who the server says the
token signs in as. `loom logout` ends the session on the server and forgets it here, and prints `Signed out.`, or
`Signed out here; the server did not confirm.` when the server did not confirm, or the profile held no session. All
three take `--profile`; the default profile is `LOOM_PROFILE`, else `default`.

One session signs both kinds of command: the Python SDK's (`loom call`, `loom history`, `loom reports` and the rest of
this page) and the server package's client commands (`loom knowledge source`, `loom knowledge schema-checks`,
`loom knowledge query-history`, `loom knowledge vector-search`, `loom workers status`, `loom memory-search`), which need
the server package installed and the SDK beside it to read the session. In each cell the first found wins:

|            | SDK commands                                                                                            | Server package's client commands                                                                                                                               |
| ---------- | ------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Server     | `--server`, `LOOM_BASE_URL`, the server `loom login` signed in to, `http://localhost:7777`              | `--server` (also `--server-url`), `LOOM_BASE_URL`, the server `loom login` signed in to, `url` in `~/.loom/config.json`, `http://localhost:7777`               |
| Credential | `LOOM_API_KEY`, a bot's `LOOM_CLIENT_ID`, the session when it signed in to that server, `~/.loom/token` | `--token`, `LOOM_API_KEY`, the file `LOOM_API_KEY_FILE` names, the session when it signed in to that server, `token` in `~/.loom/config.json`, `~/.loom/token` |

`--profile <name>` names the session to sign with and its server, ahead of the environment and of saved tokens. With a
server flag that names another server no request is sent: an SDK command that needs one exits 1 (`loom rename-plan` and
`loom skill status`: 2), a server package command exits 2, as it does with `--token`. A session's token is sent only
to the server it signed in to. A bot (`LOOM_CLIENT_ID`) signs as itself and never with a person's session. A command
`loom` prints for you to run next (the line under a preview, the third line of `loom worklist`) carries the `--org`,
`--server` and `--profile` its run was given ([the rule](tokens-and-grants.md#sign-in-from-a-terminal-or-a-notebook);
the server package's commands [follow it](../reference/cli.md#conventions)); the samples of this page were run with
none. Each command's flags are in the [CLI reference](../reference/cli.md#commands).

`loom login` stores a session that refreshes itself. Behind a router of [cells](../architecture/cells.md),
`loom login --org <org>` signs in at the org's own cell: it asks the router's `GET /cells/lookup`, keeps the server it
was given when there is no router or no cell yet, waits out a 429 for at most `--wait` seconds (default 120), and
otherwise refuses without starting a sign-in. The session is then the cell host's: point `--server` or `LOOM_BASE_URL`
at the host it prints. CI and services have no one to approve the code, so they sign in as a bot (below), or with a
scoped token in `LOOM_API_KEY`. See [tokens and grants](tokens-and-grants.md#sign-in-from-a-terminal-or-a-notebook).
With only the SDK installed, run the same commands as `python -m loom login` and so on.

## Bots and CI jobs

A bot needs no `loom login`: register it once (`loom bot create`, or a platform admin's
`loom call /v1/admin/bots.create`), then run it with `LOOM_CLIENT_ID` and either its
private key (`LOOM_CLIENT_KEY_FILE`, `LOOM_CLIENT_KEY`, or an AWS Secrets Manager secret in
`LOOM_CLIENT_KEY_SECRET`) or, in a CI job, `LOOM_WORKLOAD_AUDIENCE`.
The SDK gets and renews its token itself: an hour, less when the bot's maximum is shorter. See
[single sign-on](../operations/sso.md#bots-and-ci).

## `loom call`: the whole API

```console
$ loom call --list                          # every operation and the role it needs
$ loom call --list memory.                  # the operations whose name starts with memory.
$ loom call memory.search --help            # one operation's fields
$ loom call memory.search query="deploy window" top_k=5
$ loom call memory.search query="deploy window" since=2026-11-02T00:00:00Z   # rows dated from then on
$ loom call memory.set memory_key=notes/deploy value=@notes.txt tags=ops tags=deploy
$ loom call knowledge.get source_uri=docs/a.md lines.start=10 lines.end=40
$ loom call grants.approve namespace=support subject=bob@example.com decision=approve
$ loom call /v1/me/service_accounts         # a route outside the operation registry
```

Your own tokens for CI and agents have a command of their own:

```console
$ loom token create --name ci --namespace-role support=writer --namespace docs --ttl-days 0
$ loom token list
$ loom token revoke --name ci
```

- **An operation name** is POSTed to `/v1/<op>`. `org` and `namespace` come
  from your token; `--org` and `--namespace` override them.
- **A path** (it starts with `/`) is sent as given: GET without a body, POST
  with one.
- **Fields:** `name=value` is typed from the operation's fields: a number or `true`/`false`
  where the field takes only that, the text as typed where it takes text. A list field takes
  one token an element, `a.b=value` sets a key inside an object, `name:=json` sends any JSON
  value, and `name=@file` reads the text from a file (`@-` from standard input). `--data` takes
  a whole JSON object, `@file` or `-`, and a field wins over it. A name the operation lacks is
  refused before any request (exit 2) with the nearest field named
  ([the grammar](../reference/cli.md#calling-an-operation)).
- **Output:** the answer prints as JSON. An error from the server prints one
  line with its code on stderr and exits 1; when the error's detail holds a
  `reason`, a `reason:` line repeats it (a code on a refused resolve). A
  mistake in the command itself (an unknown operation, a malformed field)
  exits 2. Where the refusal names a command to run (`loom call --list`, an
  operation's route), that command carries the `--server` and `--profile` you
  gave, the address
  [as a printed command shows it](tokens-and-grants.md#sign-in-from-a-terminal-or-a-notebook),
  and no `--org`, which neither reads. A field the server served the call without is named
  on standard error as `not applied by the server: <field>, ...`.

Each named command prints text, and with `--json` the operation's answer; after its text it
prints the `not applied by the server` line on standard error as `loom call` does, and one
`degraded: <entry>` line for each part the answer is missing. A command that lists or files
through one operation also takes that operation's other fields as `name=value` tokens after
its own flags (`loom tasks list --namespace <ns> --inbox <name> kinds=namespace_reminder`;
[operation fields](../reference/cli.md#operation-fields)).

The fields of each operation are listed in the
[operations reference](../reference/operations.md).

In Python, `agent.call("<op>", {...})` reaches any operation, and every
operation is also a method on `agent.client`. The routes outside the registry
are on `agent.account` and `agent.deployment`.

## Dashboard view → command and SDK call

| Dashboard                         | Command, or operation for `loom call`                                                                                                                                                                                                            | SDK (`agent = loom.Agent(org, namespace, name)`)                                                                                                         |
| --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Memories: search, browse, edit    | `memory.search`, `memory.list`, `memory.set`, `memory.update_by_id`, `memory.delete`                                                                                                                                                             | `agent.memory.search(...)`, `.list(...)`, `.set(...)`                                                                                                    |
| Memories: the Recall tab          | `loom memory-search --query "<text>" --namespace <ns>` (`--tag`, `--type`, `--since`, `--until`, `--explain`); `memory.search`                                                                                                                   | `agent.memory.search(...)`                                                                                                                               |
| Memories: a memory's actions      | `memory.pin`, `memory.unpin`, `memory.lock`, `memory.unlock`, `memory.verify`, `memory.reject`, `memory.redact`, `memory.copy_to`, `memory.provenance`, `memory.evidence`, `memory.lineage`                                                      | `agent.memory.pin(...)`, `.lock(...)`, `.unlock(...)`, `.verify(...)`, `.lineage(...)`; `agent.client.memory.unpin(...)`, `.copy_to(...)`                |
| Memories: history and versions    | `loom history versions <key> --namespace <ns>` (`--diff`), `loom history get <key> --version <stamp>`; `memory.history` ([versions](../features/memory/history-and-provenance.md#versions-memoryhistory))                                        | `agent.memory.history(key)`, `agent.memory.get(key, version=...)`                                                                                        |
| Memories: restore a version       | `loom history restore <key> --namespace <ns> --version <stamp>` prints the change and its hash; with `--apply --if-match-sha256 <hash>` it writes ([restore](../features/memory/history-and-provenance.md#bringing-an-earlier-version-back))     | `agent.memory.update_by_id(memory_id, value, if_match_sha256=...)`                                                                                       |
| Memories: at a past time          | `loom history list --namespace <ns> --known-as-of <time>` (`--as-of <date>`), `loom history get <key> --as-of <date>`, `loom history search "<query>" --known-as-of <time>` ([past-time reads](../features/memory/past-time-reads.md))           | `agent.memory.list(known_as_of=...)`, `agent.memory.get(key, as_of=...)`                                                                                 |
| Memories: past-time coverage      | `loom history coverage --namespace <ns> --known-as-of <time>`; `namespace.history_coverage` ([coverage](../features/memory/past-time-reads.md#coverage))                                                                                         | `agent.client.namespace.history_coverage(...)`                                                                                                           |
| Memories: correct a past period   | `loom history amend <key> --namespace <ns> --from <time> --to <time> --value "<text>"`; `memory.amend` ([corrections of a past period](../features/memory/past-time-reads.md#corrections-of-a-past-period))                                      | `agent.memory.amend(...)`                                                                                                                                |
| Memories: what changed since      | `loom history changes --namespace <ns> --since <time>` (`--until`, `--kind`, `--all`); `memory.changes` ([what changed](../features/memory/history-and-provenance.md#what-changed-between-two-times-memorychanges))                              | `agent.memory.changes(since)`                                                                                                                            |
| Memories: apply everywhere        | `loom memory apply-everywhere <key or phrase> --namespace <ns>`, `--undo <key>`; `memory.apply_everywhere` ([scoped memories](../features/memory/search-and-ask.md#memories-kept-for-one-session-branch-or-person))                              | `agent.client.memory.apply_everywhere(...)`                                                                                                              |
| Library: upload, read, download   | `loom docs ls`, `loom docs cat`, `loom docs grep` ([from a terminal](../features/knowledge.md#from-a-terminal)); `knowledge.add`, `knowledge.list`, `knowledge.search`, `/v1/knowledge.download?org=…&namespace=…&source_uri=…`                  | `agent.knowledge.add(...)`, `.list()`, `.download(source_uri)`                                                                                           |
| Library: a meeting's turns        | `knowledge.get include_turns:=true`, then `turns_cursor=<next_turns_cursor>` until it is null; `loom docs cat --turns <address>` ([a recording source](../features/knowledge.md#a-recording-source))                                             | `agent.knowledge.get(uri, include_turns=True)`                                                                                                           |
| Library: search passages          | `loom docs search "<query>" --namespace <ns>` (`--folder <prefix>`, `--exact "<text>"`, `--explain`); `knowledge.search`                                                                                                                         | `agent.client.knowledge.search(...)`                                                                                                                     |
| Library: a past revision          | `loom history document <source_uri> --namespace <ns> --known-as-of <time>` (`--revision <n>`, `--revisions`); `knowledge.get` ([documents](../features/memory/past-time-reads.md#documents))                                                     | `agent.client.knowledge.get(...)`                                                                                                                        |
| Library: stale sections, checks   | `loom docs stale --namespace <ns>` (`--mine`, `--repo <repository>`), `loom docs check <document>` ([stale and confirm](../features/living-documents.md#from-a-terminal-loom-docs-stale-and-confirm))                                            | `agent.client.knowledge.inspect(...)`                                                                                                                    |
| Library: stale sections (confirm) | `loom docs confirm <document> --namespace <ns> --note "<why>"`; for a protected document, or in a namespace that reviews agents' drafts, a person at a terminal answers first; `knowledge.update_metadata`                                       | `agent.client.knowledge.update_metadata(...)`                                                                                                            |
| Library: protected documents      | `loom docs protect <uri> --namespace <ns>` (or `--prefix <prefix>`), `loom docs unprotect <uri>`: a person's acts, each asks at a terminal before it sends ([protected documents](../features/living-documents.md#protected-documents))          | `agent.client.knowledge.update_metadata(...)` with `protected`, as a signed-in person                                                                    |
| Library: hidden text              | `loom docs recheck-hidden --namespace <ns>` counts the documents not checked, and with `--apply` queues the rechecks; `loom docs cat <address> --include-hidden` ([hidden text](../features/knowledge.md#hidden-text))                           | `agent.client.knowledge.ingest(...)` with `recheck_hidden`                                                                                               |
| Library: collections              | `collection.list`, `collection.create`, `collection.move`, `collection.delete`, `collection.budget_set` ([collections](../concepts/identities-and-namespaces.md#collections))                                                                    | `agent.client.collection.create(...)`, `.move(...)`, `.delete(...)`, `.budget_set(...)`                                                                  |
| Library: index state              | `loom knowledge vector-search status --namespace <ns>`, `loom knowledge vector-search set <method>` (a dry run until `--apply`), `loom call knowledge.inspect namespace=<ns>`                                                                    | `agent.client.knowledge.vector_search_status(...)`, `.vector_search_set(...)`, `.inspect(...)`                                                           |
| A decision's confirmation         | `loom review show <memory_id> --namespace <ns>`, `--history` for its review records; `memory.get_by_id include_reviews:=true` ([check a decision](#check-a-decisions-confirmation))                                                              | `agent.client.memory.get_by_id(memory_id=memory_id, include_reviews=True)`                                                                               |
| Confirm a decision                | `loom review confirm <memory_id> --namespace <ns> --from d.json --apply`, `loom review withdraw`; `decision.review` ([confirm a decision](#confirm-a-decision-or-withdraw-your-confirmation))                                                    | `agent.decision.review(memory_id, "confirm", if_match_sha256=sha)`                                                                                       |
| Load a corpus again               | `knowledge.bulk_add --data @batch.json replace:=true` ([reloading a corpus](../features/knowledge.md#reloading-a-corpus))                                                                                                                        | `agent.knowledge.bulk_add(entries, replace=True)`                                                                                                        |
| Namespaces: create, settings      | `loom namespace list`, `loom namespace show <ns>`, `loom namespace set <ns> name=value` (a dry run until `--apply`); `namespace.register`, `namespace.get`, `namespace.list_mine`                                                                | `agent.namespaces.*`                                                                                                                                     |
| Guardrails: extraction rules      | `loom guardrails rules show --namespace <ns>`; `extraction_policy.get` ([who reads them](../features/memory/extraction.md#operator-extraction-policy))                                                                                           | `agent.client.extraction_policy.get(...)`                                                                                                                |
| Guardrails: set extraction rules  | `loom guardrails rules set --scope namespace --namespace <ns> --from <file>` (`--scope org` for the org's rules), `loom guardrails rules clear --scope namespace --namespace <ns>`, both dry runs until `--apply`, as an org admin               | `agent.client.extraction_policy.set(...)`, `.clear(...)`                                                                                                 |
| Guardrails: never save            | `loom guardrails never-save list --namespace <ns>`, `loom guardrails never-save add "<pattern>" --type substring --reason "<why>"` ([the blacklist](../features/memory/conflicts-and-refusal.md#refusal-the-blacklist))                          | `agent.blacklist.add(...)`, `.list()`                                                                                                                    |
| Guardrails: never save (remove)   | `loom guardrails never-save remove <pattern_id> --namespace <ns>`, `loom guardrails never-save sweep <pattern_id> --namespace <ns>`, both dry runs until `--apply`; `blacklist.remove`, `blacklist.sweep`                                        | `agent.blacklist.remove(...)`, `agent.client.blacklist.sweep(...)`                                                                                       |
| Guardrails: model calls of an org | `loom call org.model_calls`, `loom call org.set_model_calls enabled=false reason="<why>"`, as an org admin                                                                                                                                       | `agent.client.org.model_calls()`, `.set_model_calls(...)`                                                                                                |
| Join a namespace                  | `namespace.browse`, `namespace.join`, `namespace.leave`                                                                                                                                                                                          | `agent.client.namespace.join(...)`                                                                                                                       |
| Approve join requests             | `grants.pending_for_me`, then `grants.approve namespace=… subject=… decision=approve` (or `reject`)                                                                                                                                              | `agent.client.grants.pending_for_me()`, `agent.client.grants.approve(...)`                                                                               |
| Members and grants                | `grants.list`, `grants.invite` (a person), `grants.create` (anyone else), `grants.revoke`                                                                                                                                                        | `agent.grants.*`, `agent.client.grants.invite(...)`                                                                                                      |
| Invitations                       | `grants.list_invites`, `grants.cancel_invite`; the person opens the link and `grants.accept_invite` runs signed in                                                                                                                               | `agent.client.grants.list_invites(...)`, `.cancel_invite(...)`                                                                                           |
| SQL read access of a namespace    | `loom call insights.sql_access org=<org> namespace=<ns>` ([who can see a grant](../reference/sql-surface.md#who-can-see-a-grant)); an operator grants and revokes with `loom sql-access`                                                         | `agent.client.insights.sql_access()`                                                                                                                     |
| Legal holds                       | `loom holds list --namespace <ns>`, `loom holds show H-7 --namespace <ns>`, `loom holds release H-7 --namespace <ns>` from the SDK package, signed in with `loom login` ([legal holds](../features/memory/retention-and-erasure.md#legal-holds)) | `agent.client.knowledge.legal_hold_list(...)`, `.legal_hold_get(...)`, `.legal_hold_release(...)`                                                        |
| Who maintains what                | `loom stewardship list --namespace <ns>`, `loom stewardship show --kind memory <key> --agent <agent>`; `stewardship.list`, `stewardship.get` ([stewardship](../features/memory/history-and-provenance.md#stewardship))                           | `agent.client.stewardship.list(...)`, `.assign(...)`, `.get(...)`                                                                                        |
| Who maintains what: assign        | `loom stewardship assign --kind memory <key> --agent <agent> --steward <subject> --namespace <ns>`, a dry run until `--apply`; `--agent` names the agent that wrote a memory, and a document or the namespace takes none                         | `agent.client.stewardship.assign(...)`                                                                                                                   |
| Review what you answer for        | `loom stewardship list --namespace <ns> --mine`, then `loom stewardship review --kind memory <key> --agent <agent> --result confirmed --sha256 <hash>`, a dry run until `--apply`                                                                | `agent.client.stewardship.review(...)`, as a signed-in person                                                                                            |
| Review a document you answer for  | `loom stewardship list --namespace <ns> --mine`, `loom stewardship review --kind document <uri> --result confirmed --sha256 <hash>` (a dry run until `--apply`) ([a review](../features/memory/history-and-provenance.md#recording-a-review))    | `agent.client.stewardship.review(...)`, as a signed-in person                                                                                            |
| Ask for a correction in a review  | `loom reports file --namespace <ns> --kind <kind> --target-kind memory --target-key <key> --problem "<text>"`, then `loom stewardship review` with `--result correction-requested` (and `--agent <agent>` for a memory)                          | `agent.client.knowledge.reports_submit(...)`, then `agent.client.stewardship.review(...)`                                                                |
| Review queue (reports)            | `loom reports list --namespace <ns>` (`--mine`, `--filed-by-me`), `loom reports show <id>`, `loom reports take <id>`, `loom reports resolve <id> --revision <revision>` ([each call](#work-the-report-queue))                                    | `agent.client.knowledge.reports_list(...)`, `.reports_get(...)`, `.reports_update(...)`, `.reports_evidence(...)`                                        |
| Review queue (corrections)        | `knowledge.corrections.open --data @open.json`; `loom corrections list`, `show`, `cancel`, `accept` ([corrections](../architecture/corrections.md))                                                                                              | `agent.client.knowledge.corrections_open(...)`, `.corrections_get(...)`, `.corrections_list(...)`, `.corrections_cancel(...)`, `.corrections_apply(...)` |
| Review queue (schema checks)      | `loom knowledge schema-checks list --namespace <ns>`, `loom knowledge schema-checks run <key>` (or `--all`), `loom knowledge schema-checks show <key> --kind <kind>` ([running a check](../architecture/schema-checks.md#running-a-check))       | `agent.client.knowledge.schema_checks_list(...)`, `.schema_checks_run(...)`, `.schema_checks_get(...)`                                                   |
| Review queue (set a schema check) | `loom knowledge schema-checks set <key> --kind <kind> --from <file>`, `loom knowledge schema-checks detach <key> --kind <kind>`, both dry runs until `--apply`; `knowledge.schema_checks.set`                                                    | `agent.client.knowledge.schema_checks_set(...)`                                                                                                          |
| Review queue (curator)            | `loom curator status --namespace <ns>` (`--section <name>`), `loom curator opinions`, `loom curator mode`, `loom call namespace.findings_history namespace=<ns> days=30` ([what a namespace needs](#what-a-namespace-needs-from-a-person))       | `agent.client.curator.status(...)`, `agent.client.namespace.findings_history(...)`                                                                       |
| Review queue (learnings)          | `loom learnings list --namespace <ns>`, `loom learnings accept <id>`, `loom learnings reject <id> --reason "<why>"` (both dry runs until `--apply`) ([learnings](../features/memory/procedures-and-learnings.md#learnings-review-queue))         | `agent.learnings.list(...)`, `.review(...)`                                                                                                              |
| Review queue (duplicate pairs)    | `loom call memory.dedup_list namespace=<ns>`, `memory.dedup_resolve` ([duplicates](../features/memory/conflicts-and-refusal.md#duplicates))                                                                                                      | `agent.client.memory.dedup_list(...)`, `.dedup_resolve(...)`                                                                                             |
| Review queue (document drafts)    | `loom docs drafts --namespace <ns>` (`--mine`), `loom docs diff <draft_id>` ([reviewing drafts](../features/living-documents.md#reviewing-drafts-from-a-terminal))                                                                               | `agent.client.knowledge.list(...)` with `has_open_draft`                                                                                                 |
| Review queue (decide a draft)     | `loom docs publish <draft_id> --namespace <ns>`, `loom docs reject <draft_id> --note "<why>"`: a person's acts, each needs a terminal and asks before it sends anything; `knowledge.draft_decide`                                                | `agent.client.knowledge.draft_decide(...)`, as a signed-in person                                                                                        |
| Review queue (upstream changes)   | `loom worklist --namespace <ns> --kind upstream_changed`, `loom worklist --upstream <key>` for the rows that rest on one changed memory ([changed upstreams](../features/namespaces-and-sharing.md#changed-upstreams-in-the-worklist))           | `agent.client.namespace.worklist(...)`, `agent.client.memory.link(...)`                                                                                  |
| Ask AI: the Worklist card         | `loom worklist --namespace <ns>` (`--kind <kind>` also lists that kind's rows, `--window-days <n>` sets the days its counts cover); `namespace.worklist` ([what waits for a decision](#what-waits-for-a-decision))                               | `agent.client.namespace.worklist(...)`                                                                                                                   |
| Ask AI: the draft cards           | `loom namespace tune <ns> --out drafts.json`, then `loom namespace tune <ns> --from drafts.json --only <index> --apply`; `namespace.tune`, `namespace.tune_apply` ([reviewed drafts](#apply-reviewed-tune-drafts))                               | `agent.client.namespace.tune(...)`, `.tune_apply(...)`                                                                                                   |
| Ask AI: the brief                 | `mentor.brief`                                                                                                                                                                                                                                   | `agent.client.mentor.brief(...)`                                                                                                                         |
| Review queue (conflicts)          | `conflicts.list`, `conflicts.resolve`                                                                                                                                                                                                            | `agent.conflicts.list()`, `.resolve(...)`                                                                                                                |
| Review queue (merge duplicates)   | `loom memory consolidate --out`, then `--apply` ([chosen clusters](#merge-chosen-near-duplicates)); `memory.consolidate`, `memory.consolidate_apply`                                                                                             | `agent.client.memory.consolidate(...)`, `.consolidate_apply(...)`                                                                                        |
| Review queue (proposals)          | `loom proposals list` (`--all` every page, `--mine` the session memories waiting for your review), `show <key>` with citations, `accept`, `reject` ([proposals](../features/memory/writing.md#deciding-proposals-from-a-script))                 | `agent.client.memory.proposals(...)` (`mine=True` for yours), `.proposal_decide(...)`                                                                    |
| Review queue (proposals, more)    | `loom proposals list --namespace <ns> --ready` (enough graded passes to review), `loom proposals list --count` (how many wait), `loom proposals reopen <key> --sha256 <hash>` puts a rejection back in the queue, a dry run until `--apply`      | `agent.client.memory.proposals(...)`, `.proposal_decide(...)`                                                                                            |
| Review queue (definitions)        | `loom history list --namespace <ns> --definitions`, `loom definitions disputes --namespace <ns>`; a definition's scope: `memory.get`, then `memory.set` with its `applies_to`; a correction: `loom reports file` with the claim's key            | `agent.client.memory.definitions_list()`, `.definitions_disputes()`                                                                                      |
| Review queue (allow both)         | `loom definitions allow <name> --namespace <ns> --reason "<why>"` prints the pair and both hashes; with `--sha256 <hash> --peer-sha256 <hash> --apply` it records it; `conflicts.resolve` with `decision=allow`                                  | `agent.conflicts.resolve(...)`                                                                                                                           |
| Review queue (confirm a dispute)  | `loom definitions confirm <name> --namespace <ns> --reason "<why>"` (the same two steps), `loom definitions withdraw <name> --reason "<why>"` takes it back (a dry run until `--apply`); `conflicts.allowlist_list` lists the recorded pairs     | `agent.conflicts.resolve(...)`, `agent.conflicts.allowlist_list()`, `.allowlist_remove(...)`                                                             |
| Review queue (drafted answers)    | `loom learnings list --namespace <ns> --source-kind curator_draft`, `loom learnings accept <id> --sha256 <hash>` (a dry run until `--apply`), then `loom reports resolve <report>` ([each call](#accept-a-drafted-answer-to-a-report))           | `agent.learnings.list(...)`, `.review(..., approved_sha256=..., value=...)`, as a signed-in person; `agent.client.knowledge.reports_update(...)`         |
| Review queue (rewrite an answer)  | `loom learnings rewrite <id> --namespace <ns> --from <file> --sha256 <hash>`, a dry run until `--apply` ([rewrite](#rewrite-a-drafted-answer))                                                                                                   | `agent.learnings.review(..., approved_sha256=..., value=...)`, as a signed-in person                                                                     |
| Bulk change, protected rows       | `loom memory apply ... --out <file>`, then `loom memory apply --from <file> --apply` ([a reviewed bulk change](#apply-a-reviewed-bulk-change))                                                                                                   | `agent.memory.apply(...)` as a preview, then with `rows=MemoryClient.rows_of(preview)` ([apply a reviewed bulk change](#apply-a-reviewed-bulk-change))   |
| Copy rules                        | `loom copy-rule save --namespace <ns> --from <file>` (a dry run until `--apply`), `loom copy-rule list`; `memory.copy_rule.set`, `memory.copy_rule.list` ([every action](../features/namespaces-and-sharing.md#every-action-on-every-surface))   | `agent.client.memory.copy_rule_set(...)`, `.copy_rule_list(...)`, `.copy_rule_delete(...)`; TypeScript `client.memory.copyRuleSet(...)`                  |
| Copy rules: pause, resume, delete | `loom copy-rule pause <rule_id> --namespace <ns>`, `loom copy-rule resume <rule_id>` (each writes at once), `loom copy-rule delete <rule_id>` (a dry run until `--apply`); `memory.copy_rule.set`, `memory.copy_rule.delete`                     | `agent.client.memory.copy_rule_set(...)` with `enabled`, `.copy_rule_delete(...)`                                                                        |
| Copy rule preview                 | `loom copy-rule run <id>`, or `memory.copy_rule.run` ([preview a rule](../features/namespaces-and-sharing.md#preview-a-rule), [every action](../features/namespaces-and-sharing.md#every-action-on-every-surface))                               | `agent.client.memory.copy_rule_run(...)`; TypeScript `client.memory.copyRuleRun(...)`; `loom call memory.copy_rule.run rule_id=<id>`                     |
| Copy rule run                     | `loom copy-rule run <id> --apply --revision <n>` ([run a rule](../features/namespaces-and-sharing.md#run-a-rule), [every action](../features/namespaces-and-sharing.md#every-action-on-every-surface))                                           | `agent.client.memory.copy_rule_run({"rule_id": ..., "dry_run": False, "revision": ...})`                                                                 |
| Copy rule schedule                | `loom copy-rule schedule <id> --every <n>h --revision <n>`, or `--off`; `loom copy-rule list` ([schedule](../architecture/copy-rules.md#schedule))                                                                                               | `agent.client.memory.copy_rule_set({..., "schedule_hours": ..., "schedule_revision": ...})`, with the rule as stored; `.copy_rule_list(...)` reads it    |
| Copy rule run from a scheduler    | `loom copy-rule run <id> --namespace <ns> --apply`, as a service account ([each call](#run-a-scheduled-copy-rule-from-a-scheduler))                                                                                                              | `agent.client.memory.copy_rule_run({"rule_id": ..., "dry_run": False})`, with a service account's token                                                  |
| Copy rule last run                | `loom copy-rule list` prints each rule's last unattended run and when it is next due, `loom copy-rule runs --namespace <ns> --rule <rule_id>` its past runs ([run record](../architecture/copy-rules.md#run-record))                             | `agent.client.memory.copy_rule_list(...)`: `last_run` and `next_due` on each rule                                                                        |
| Audit log                         | `audit.list`, `memory.exposure_summary`, `memory.owner_report`                                                                                                                                                                                   | `agent.audit.list(...)`                                                                                                                                  |
| Usage: cost and budgets           | `cost.summary`, `cost.budget_status`, `cost.agent_summary`                                                                                                                                                                                       | `agent.cost.summary(...)`, `agent.client.cost.budget_status()`, `.agent_summary(...)`                                                                    |
| Runs                              | `loom runs list --namespace <ns>`, `loom call run.reliance run_id=<id> namespaces:='["<other>"]'`, `loom call run.revision_runs key=<key> run_namespaces:='["<other>"]'`                                                                         | `agent.run.*`                                                                                                                                            |
| Runs: active, of a PR             | `loom runs`, `loom runs --watch`, `loom runs --pr <n> --repo <repo>` ([active runs](../features/runs.md#active-runs))                                                                                                                            | `agent.run.active(...)`                                                                                                                                  |
| Runs: one run's detail            | `loom runs show <id>` (or `.` for this worktree); `loom call run.get namespace=<ns> run_id=<id>` answers its state, summary, checks, code, intents, decisions and questions ([a link to a run](../features/runs.md#a-link-to-a-run))             | `agent.run.get(run_id)`                                                                                                                                  |
| Runs: grade, take back credit     | `loom runs grade <run_id> pass --namespace <ns>` (or `fail`; it writes at once), `loom runs retract-credit <run_id>` (a dry run until `--apply`); `run.grade`, `run.retract_credit` ([graded runs](../features/runs.md#graded-runs))             | `agent.run.grade(...)`, `.retract_credit(...)`                                                                                                           |
| Runs: where a revision was served | `loom history revisions <key> --namespace <ns>` (`--kind document`, `--kind skill`), `loom history compare <key> <baseline> <compared> --namespace <ns>`                                                                                         | `agent.run.revision_runs(key)`, `agent.run.compare_revisions(...)`                                                                                       |
| Runs: from a problem report       | `loom history revisions --report <report> --namespace <ns>`; `loom call run.revision_runs namespace=<ns> report_id=<report>` ([problem reports on a revision](../features/runs.md#problem-reports-on-a-revision))                                | `agent.run.revision_runs(report_id=...)`                                                                                                                 |
| Runs: compare two revisions       | `loom call run.compare_revisions namespace=<ns> key=<key> baseline=<baseline> compared=<compared> task_set:='{"model":["<model>"]}'` ([comparing two revisions](../features/runs.md#comparing-two-revisions))                                    | `agent.run.compare_revisions(key, baseline, compared, task_set={"model": [...]})`, each version copied from `run.revision_runs`                          |
| Runs: active board                | `loom call run.active namespace=<ns> namespaces:='["<other>"]' my_repos:=true with_intents:=true closed_within_seconds:=3600` lists the runs of the namespaces you read, yours first ([on the dashboard](../features/runs.md#on-the-dashboard))  | `agent.run.active(namespaces=[...], my_repos=True, with_intents=True)`                                                                                   |
| Runs: the ones that need you      | `loom call run.active namespace=<ns> namespaces:='["<other>"]' mine:=true states:='["waiting_on_person","stuck"]'`, leaving out the runs whose `reason` is `turn_ended`                                                                          | `agent.run.active(mine=True, states=["waiting_on_person", "stuck"])`                                                                                     |
| Runs: compare                     | `loom call run.get namespace=<ns> run_id=<id>` once a run; the answers' `intents`, `checks`, `code` and `state` are what Compare lays side by side                                                                                               | `agent.run.get(run_id)` once a run                                                                                                                       |
| Skills: list, read, check         | `loom skill list`, `loom skill show <name> --builtin`, `loom skill check <dir>` ([skills](../features/skills.md))                                                                                                                                | `agent.client.skill.list(...)`, `.get(...)`, `.check(...)`                                                                                               |
| Skills: save a draft, delete      | `loom skill save <dir>`, `loom skill delete <namespace>/<name>` ([skills](../features/skills.md))                                                                                                                                                | `agent.client.skill.save(...)`, `.delete(...)`                                                                                                           |
| Skills: a draft from memories     | `loom call memory.list namespace=<ns> pinned_only=true`, then `loom skill save --from-memory <ns>/<key> --name <name> --description "<text>"`, one flag a memory ([from memories](../features/skills.md#start-a-draft-from-memories))            | `agent.client.skill.save(...)`                                                                                                                           |
| Skills: fork another namespace's  | `loom skill fork <namespace>/<name> --namespace <ns>` ([skills](../features/skills.md#fork-a-skill-to-another-namespace))                                                                                                                        | `agent.client.skill.fork(...)`                                                                                                                           |
| Skills: review a draft, archive   | `loom skill diff`, `loom skill publish`, `reject`, `archive` ([skills](../features/skills.md#review-a-draft))                                                                                                                                    | `agent.client.skill.decide(...)`                                                                                                                         |
| Skills: pull to a folder, compare | `loom skill pull <namespace>/<name> --to <dir>`, `loom skill status <dir>` ([skills](../features/skills.md#pull-a-skill-to-a-folder))                                                                                                            | `loom.skills.write_skill(...)`, `.read_lock(...)`, `.served_state(...)`                                                                                  |
| Skills: fetches of a revision     | `loom skill usage <namespace>[/<name>]`, `--by-subject` for an administrator ([skills](../features/skills.md#see-which-revisions-were-fetched))                                                                                                  | `agent.client.skill.usage(...)`                                                                                                                          |
| Repositories: add, index, share   | `code.repos`, `code.index_status`, `code.repo.add`, `code.repo.remove`, `code.repo.set_access`, `code.refresh`                                                                                                                                   | `agent.code.repos()`, `.index_status()`, `agent.client.code.repo_add(...)`, `.repo_remove(...)`, `.repo_set_access(...)`                                 |
| Repositories: Markdown documents  | `loom docs enable --repo <repository>` (`--paths <glob>`), as an admin of the repository: a person at a terminal answers before anything changes ([Markdown files](../features/code-index/repositories.md#markdown-files-as-documents))          | `agent.client.code.repo_set_documents(...)`                                                                                                              |
| Repositories: groups              | `loom repo-group list`, `loom repo-group set <name>`, `loom repo-group delete <name>` (it asks at a terminal; `--yes` deletes without asking) ([repository groups](../features/code-index/repository-groups.md))                                 | `agent.client.code.repo_group_list()`, `.repo_group_set(...)`, `.repo_group_delete(...)`                                                                 |
| Repositories: how agents use it   | `loom agent-use`; `code.agent_use` ([agent use](../features/code-index/agent-use.md))                                                                                                                                                            | `agent.client.code.agent_use(...)`                                                                                                                       |
| Repositories: Catch up            | `loom catch-up server/tasks/ --repo <owner/name>` lists what merged there since your last catch-up; `--remember` marks it as caught up; `code.catch_up` ([catch up on an area](../features/code-index/history-and-prs.md#catch-up-on-an-area))   | `agent.code.catch_up(prefix=...)`, with `remember=True` to mark it                                                                                       |
| Repositories: a PR's review brief | `loom call code.review_brief pr_number:=<n> order=reading --namespace <code-ns>`, with `open:=true` for an open pull request ([reading order](../features/code-index/history-and-prs.md#reading-order))                                          | `agent.code.review_brief(pr_number, order="reading")`, with `open=True` for an open pull request                                                         |
| Repositories: Why on a step       | `loom why <path>:<start>-<end> --repo <owner/name>`; `code.why` ([why a line exists](../features/code-index/history-and-prs.md#why-a-line-exists))                                                                                               | `agent.code.why(path, start_line, end_line)`                                                                                                             |
| Erasure, forgetting               | `erasure.request`, `erasure.status`, `erasure.list`, `erasure.export`, `memory.clear`                                                                                                                                                            | `agent.erasure.*`                                                                                                                                        |
| Tasks: read and settle            | `loom tasks list --namespace <ns> --inbox <name>`, `loom tasks show <id>`, `loom tasks accept <id>`, `loom tasks complete <id>`, `loom tasks dismiss <id> --reason "<why>"` ([task inbox](../features/tasks-and-decisions.md#task-inbox))        | `agent.tasks.*`                                                                                                                                          |
| Tasks: post one, add an inbox     | `loom call task.create --namespace <ns> inbox=<name> kind=<kind> title="<title>"`, `loom call inbox.register --namespace <ns> inbox=<name> owner_agent=<agent>`, `inbox.policy_set`; `loom tasks inboxes` lists the inboxes                      | `agent.tasks.create(...)`, `.register_inbox(...)`, `.set_policy(...)`                                                                                    |
| Tasks: questions                  | `loom questions list` (`--all` also lists the questions for other people), `loom questions show <id>`, `loom questions answer <id> <choice>`, `loom questions dismiss <id>` ([answering](../features/tasks-and-decisions.md#answering))          | `agent.questions.answer(...)`                                                                                                                            |
| Tasks: questions (operations)     | `task.counts` (`question_namespaces`), `task.list` (`for_me`), `question.answer`, `task.cancel`                                                                                                                                                  | `agent.questions.list(...)`, `.answer(...)`, `.dismiss(...)`                                                                                             |
| Independent review of a namespace | `loom proposals review-policy --namespace <ns> independent --apply`, which sends `namespace.register` with `review_policy` ([who changes it](../features/namespaces-and-sharing.md#registering-a-namespace))                                     | `agent.client.namespace.register(...)` (`review_policy`)                                                                                                 |
| Weekly reminder of reviews due    | `loom curator reminders --namespace <ns> --inbox <name> --apply`, then `loom tasks list --namespace <ns> --inbox <name> kinds=namespace_reminder`                                                                                                | `agent.client.namespace.register(...)` (`reminder_inbox`), `agent.tasks.*`                                                                               |
| Who can read a source's copies    | `loom knowledge source inspect --namespace <ns> --name <source>` (the `access_rule`), `loom knowledge source list`; `knowledge.source.list`, `knowledge.source.inspect`                                                                          | `agent.client.knowledge.source_list()`, `.source_inspect(...)`                                                                                           |
| Whether permissions are current   | `loom knowledge source inspect --namespace <ns> --name <source> --json` on a connected source, as its owner (the answer's `permission_evidence`)                                                                                                 | `agent.client.knowledge.source_inspect(...)`                                                                                                             |
| Add a source to a collection      | `collection.list` (pick one you write), then `knowledge.source.add namespace=<it>` with `dry_run:=true`, then without                                                                                                                            | `agent.client.collection.list()`, `agent.client.knowledge.source_add(...)`                                                                               |
| Add a Slack source                | `loom knowledge source add --kind slack --link <channel> --credential-file <token> --dry-run` prints the notice and the command ending in `--members-notified` ([Slack channels](slack-channels.md))                                             | `agent.client.knowledge.source_add(...)` with `dry_run`, then `members_notified`                                                                         |
| Add a Slack channel               | `loom knowledge source update --name <source> --link <channel>` prints the notice; then the same with `--members-notified`                                                                                                                       | `agent.client.knowledge.source_update(...)`                                                                                                              |
| Sync a source now                 | `loom knowledge source sync-now --namespace <ns> --name <source>` (`--full`; `--accept-absent` after a held retirement you have checked) ([syncing a source](../features/knowledge.md#syncing-a-source))                                         | `agent.client.knowledge.source_sync_now(...)` (the answer's `starts_after`)                                                                              |
| Check a source's connection       | `loom knowledge source check --namespace <ns> --name <source>` (exit 0 only when the source was reached); `knowledge.source.check`                                                                                                               | `agent.client.knowledge.source_check(...)`                                                                                                               |
| A source's excluded documents     | `loom knowledge source exclude --namespace <ns> --name <source> --id <source_uri>`, `--remove` lets it back in; `knowledge.source.exclude` ([exclusion list](../architecture/document-sources.md#a-sources-exclusion-list))                      | `agent.client.knowledge.source_exclude(...)`                                                                                                             |
| A source's change notifications   | `loom knowledge source push status --namespace <ns> --name <source>`, `loom knowledge source push enable`, `loom knowledge source push disable` (both write at once) ([change notifications](../features/knowledge.md#change-notifications))     | `agent.client.knowledge.source_push_status(...)`, `.source_push_configure(...)`                                                                          |
| Confirm a source's notifications  | `loom knowledge source push confirm --namespace <ns> --name <source> --generation <n>` with `--challenge-fingerprint <value>` or `--signing-secret-file <file>` writes at once; the secret itself is never an argument                           | `agent.client.knowledge.source_push_confirm(...)`                                                                                                        |
| Query history sources             | `loom knowledge query-history list --namespace <ns>`, `loom knowledge query-history add <name> --host <host> --user <user> --database <name>`, `loom knowledge query-history remove <name>` (a dry run until `--apply`)                          | `agent.client.knowledge.query_history_add(...)`, `.query_history_list()`, `.query_history_remove(...)`                                                   |
| Query history sources: password   | `loom knowledge query-history add` reads the password from standard input, a prompt that does not echo, or the variable `--password-env` names; no flag takes it ([definition drafts](../architecture/definition-drafts.md))                     | `agent.client.knowledge.query_history_add(...)`                                                                                                          |
| Who can see a collection          | `grants.list namespace=<collection>`, then for each `parent` above it that `collection.list` names                                                                                                                                               | `agent.client.grants.list(...)`                                                                                                                          |
| What sharing a collection opens   | `knowledge.source.list` on the collection (each source's `access_rule`), then `grants.list` on it                                                                                                                                                | `agent.client.knowledge.source_list()`, `agent.grants.list()`                                                                                            |
| Tracker sources                   | `tracker.source.add`, `tracker.source.list`, `tracker.item`, …                                                                                                                                                                                   | `agent.client.tracker.source_add(...)`, `.source_list()`; `agent.tracker.*` reads items                                                                  |
| Graph (entities and facts)        | `facts.traverse`, `facts.*`                                                                                                                                                                                                                      | `agent.facts.*`                                                                                                                                          |
| Conversations: threads and briefs | `conversation.*`, `session.brief_*`                                                                                                                                                                                                              | `agent.conversations.*`, `agent.client.conversation.threads(...)`, `.set_logging(...)`, `.compact(...)`, `.save_message(...)`, `agent.briefs.*`          |
| Profile                           | `profile.set`, `profile.append`, `profile.replace`, `profile.render`, `profile.activity`                                                                                                                                                         | `agent.profile.*`                                                                                                                                        |
| Settings: tokens                  | `/v1/me/service_accounts`, `/v1/me/service_accounts.create`, `/v1/me/service_accounts.revoke`, `loom token create`                                                                                                                               | `agent.account.tokens()`, `.create_token(...)`, `.revoke_token(name)`                                                                                    |
| Settings: webhooks                | `webhook.register`, `webhook.list`, `webhook.remove`, `webhook.deliveries`                                                                                                                                                                       | `agent.client.webhook.register(...)`, `.list()`, `.remove(...)`, `.deliveries(...)`                                                                      |
| Default namespace                 | `/v1/me/set-default-namespace namespace=…`                                                                                                                                                                                                       | `agent.account.set_default_namespace(...)`                                                                                                               |
| Flow                              | `/v1/me/sharing-summary`; `loom namespace list`, `loom namespace take-up <ns>` (it sends `namespace.mark_seen`); `loom call namespace.summary namespace=<ns>` for `served_7d`, the seven-day served count                                        | `agent.account.sharing_summary()`, `agent.client.namespace.mark_seen(...)`, `.summary(...)`                                                              |
| Health: the deployment            | `/v1/health`, `ops.health`, `ops.incidents`; `loom doctor --client` prints each warning of the server's health as a `client:server:<code>` line ([`loom doctor`](../operations/monitoring.md#loom-doctor))                                       | `agent.deployment.health()`, `agent.deployment.health(include=[...])`                                                                                    |
| Health: background workers        | `loom workers status` (`--failing`, `--worker <name>`, `--json`), `/v1/admin/workers.status`                                                                                                                                                     | `agent.deployment.workers_status()`                                                                                                                      |
| Health: a namespace               | `loom memory health --namespace <ns>` (`--out-of-date`, `--window-days <n>`), `loom call calibration.get namespace=<ns>`; `memory.health`                                                                                                        | `agent.client.memory.health(...)`, `agent.calibration.get()`                                                                                             |
| Health: consolidation, extraction | `loom memory consolidations --namespace <ns>`, `loom memory extractions --namespace <ns>` (`--status <status>`); `consolidations.list`, `memory.extraction_status`, `learnings.quality`                                                          | `agent.client.consolidations.list(...)`, `agent.memory.extraction_status(...)`, `agent.client.learnings.quality(...)`                                    |
| Health: repairs                   | `memory.sweep_expired` (`dry_run=true` counts first), `memory.reindex`, `facts.expire_by_adapter`, `namespace.rollback`, `namespace.snapshot`, `namespace.restore`                                                                               | `agent.client.memory.sweep_expired(...)`, `.reindex(...)`, `agent.client.namespace.rollback(...)`, `.snapshot()`, `.restore(...)`                        |
| Health: projection failures       | `ops.projection_failures.list`, `ops.projection_failures.retry`, `ops.projection_failures.resolve`                                                                                                                                               | `agent.client.ops.projection_failures_list(...)`, `.projection_failures_retry(...)`, `.projection_failures_resolve(...)`                                 |
| Settings: models and providers    | `/v1/admin/models`, `/v1/admin/models/validate`, `/v1/admin/models` (POST), `/v1/admin/models/reset`, `/v1/admin/models/retry`, `/v1/admin/models/discard`                                                                                       | `agent.deployment.models()`, `.validate_models(...)`, `.save_models(...)`, `.reset_models(...)`, `.retry_models(...)`, `.discard_models(...)`            |
| Users: list, release a claim      | `admin.users`, `/v1/admin/claim_release`                                                                                                                                                                                                         | `agent.client.admin.users()`, `agent.deployment.release_claim(...)`                                                                                      |
| Agents                            | `agents.connected`                                                                                                                                                                                                                               | `agent.client.agents.connected()`                                                                                                                        |
| Policies                          | `policy.list`, `policy.set`, `policy.delete`, `policy.check`, `policy.decisions` ([policies](../features/tasks-and-decisions.md#history-policies))                                                                                               | `agent.policy.*`                                                                                                                                         |
| Regression suites                 | `loom suites list --namespace <ns>`, `loom suites show <suite>`, `loom suites publish <file>` and `loom suites submit <file>` (dry runs until `--apply`), `loom suites results` ([regression suites](#regression-suites))                        | `agent.client.knowledge.suites_list()`, `.suites_get(...)`, `.suites_publish(...)`                                                                       |
| Orgs                              | `org.list`, `org.get`, `org.create`, `org.update`, `org.delete`; `loom call org.retention`, `loom call org.set_retention retention_days=<days>` ([org operations](../reference/operations/org.md))                                               | `agent.client.org.list()`, `.create(...)`, `.update(...)`, `.delete(...)`, `.retention()`, `.set_retention(...)`                                         |
| Deployment settings               | `/v1/admin/settings.list`, `/v1/admin/settings.set`, `/v1/admin/settings.history`, each a POST: `loom call /v1/admin/settings.list --data '{}'` ([runtime settings](../operations/runtime-settings.md))                                          | `agent.deployment.settings()`, `.set_setting(...)`, `.reset_setting(...)`, `.setting_history()`                                                          |
| Deployment settings (server host) | `loom settings list`, `loom settings set <name> <value>`, `loom settings reset <name>`, `loom settings history`, run on a server host                                                                                                            | `agent.deployment.*`                                                                                                                                     |
| Instance transfers                | `instance.export`, `instance.import`, `instance.transfer.list`; on a server host `loom instance export`, `loom instance import` ([consolidation](../operations/consolidation.md#from-the-dashboard-the-api-or-the-sdk))                          | `agent.instance.upload(...)`, `.download(...)`, `.wait(...)`                                                                                             |

The same roles apply as in the dashboard. Approving a join needs admin on
that namespace. Users, an org's model calls and retention, setting or clearing extraction
rules, `ops.health` and the projection failures need an org admin; Orgs, Deployment settings,
Instance transfers, the background workers and the models and providers need a platform
admin; `loom settings` and `loom instance` run on a server host.

Give a shared credential only what the collection's least-privileged reader may read:
everyone who can see the collection reads the copies it imports.

An agent on MCP can check a Slack source but cannot say that a channel's members were
told: MCP refuses `members_notified: true` with `OP_NOT_ON_MCP`, so a person confirms
over the CLI, HTTP, an SDK or the dashboard.

## Apply a reviewed bulk change

`memory.apply` writes only the rows a preview showed, at the versions it showed. Preview by
keys, a filter or a search, read the rows, then send back the ones to change:

```python
from loom.memory import MemoryClient

expire = {"ttl_seconds": 86400}
preview = await agent.memory.apply(
    "expire",
    reason="old notes",
    filter={"tags_all": ["old"], "pinned": False, "verified": False},
    limit=100,
    expire=expire,
)
rows = MemoryClient.rows_of(preview)  # the rows that would apply, each {memory_key, version}
if rows:
    done = await agent.memory.apply(
        "expire", reason="old notes", rows=rows, dry_run=False, expire=expire
    )
```

`rows_of` takes each row's `version_text`, the version as exact decimal text, and raises
`ValueError` when a row carries none: that server cannot apply a reviewed preview. Drop a
row from `rows` to leave it as it is. In `done`, a row written since the preview is
`refused` and is not written over
([what each row answers](../features/memory/writing.md#changing-and-retiring-facts)).

The write is idempotent: a retry with the same idempotency key returns the stored answer,
and the SDKs draw a new key for each call. A client that sets its own key sends none with
a preview, or a new one each time: a preview repeated under one key returns the stored
preview, not the rows as they are now.

### Preview to a plan file and apply it

`loom memory apply` makes the two calls as two commands, with the preview saved between
them as a plan file to read, trim and hand to someone else:

```bash
loom memory apply --namespace team --agent bot --tag old --pinned no --verified no \
  --action expire --expire-ttl-seconds 86400 --reason "old notes" --out plan.jsonl
loom memory apply --namespace team --from plan.jsonl --apply
```

The first command is always a dry run. It takes one target: the selecting flags (`--tag`,
`--any-tag`, `--type`, `--key-prefix`, `--created-before`, `--created-after`,
`--confidence-lte`, `--source-trace`, narrowed by `--pinned`, `--verified` and
`--has-files`), `--key` once for each memory (at most 500), or `--query` with an optional
`--min-score`. It prints the totals and a line a row, and `--out` writes the rows that
would apply to the plan file, replacing a file of that name. A row the preview refused is
printed and is not in the file. Without `--out` nothing is saved.

The plan file is JSON lines in UTF-8 and holds no memory's text:

```jsonl
{"plan": "memory.apply", "preview_id": "3f2a9c1e5b7d4a60b8e2c4d6f1a39b57", "org": "acme", "namespace": "team", "agent": "bot", "user_id": "-", "session_id": "-", "action": "expire", "reason": "old notes", "expire": {"ttl_seconds": 86400}}
{"memory_key": "note/a", "version": "1765000000000000001", "pinned": false, "verified": false, "has_files": false}
{"memory_key": "note/b", "version": "1765000000000000002", "pinned": false, "verified": false, "has_files": false}
```

- The first line is the head: an id drawn for this preview, the org, the namespace, the
  identity the preview read under, the action with its block (`expire`, `lock`, `label` or
  `demote`; `delete` has none) and the reason.
- Each line after it is one row: its key and its version as decimal text. The three marks
  are for the reader and are not sent back. Delete a line to leave that memory as it is.

The second command takes the action, the identity, the reason and the rows from the file.
Without `--apply` it prints what it would send and sends nothing. With `--apply` it sends
one `memory.apply` with `target.rows` and `dry_run: false`, prints a line a row and the
counts, and exits 1 when a row was refused or failed. `--from -` reads the plan from
standard input. `--apply` without `--from` is refused: the command writes only what it
read from a plan file.

It refuses each of these before it sends anything, and names the file and the line of a
fault in the file:

- a flag beside `--from` that the file carries: a target, an action, an identity,
  `--reason`, `--limit` or `--out`;
- a line that is not a JSON object, a head without `"plan": "memory.apply"`, an org, a
  namespace, an agent, an action or a reason, or without the block its action needs;
- a row without a key, with a version that is not decimal digits, or with a key an earlier
  line names;
- more than 1,000 rows;
- a plan of another namespace than `--namespace`, or of another org than `--org` (the
  token's org when `--org` is not given).

A plan with no row sends nothing and exits 0.

The idempotency key is the hash of the file's bytes, so the same file is the same request
and an edited file is another. A new preview is a new file and a new request, even over
rows that did not change. A second run of the same file inside the server's idempotency
window prints the first answer and writes nothing. After the window, or after a call that
was cut off, it applies the rows not yet changed and reports the others as refused
(`PRECONDITION_FAILED` or `NOT_FOUND`) or unchanged. When the call does not answer, the
command says to run it again and exits 1.

## Merge chosen near-duplicates

`memory.consolidate` with `dry_run` previews each cluster of near-duplicates: the text
the model merged it into, its `members` and a `cluster_hash`.
`memory.consolidate_apply` writes the clusters chosen from that answer, each as previewed
and with no model call.

`loom memory consolidate` makes the two calls as two commands, with the preview saved
between them:

```bash
loom memory consolidate --namespace team --agent bot --out clusters.json
loom memory consolidate --namespace team --agent bot --apply clusters.json
loom memory consolidate --namespace team --agent bot --apply clusters.json --only <hash>
```

`--out` writes the preview's answer to the file unchanged and prints one line for each
cluster: its hash, how many memories it merges and the key the merged memory takes. The
file holds memory text, so only its owner can read it. `--apply` alone prints the file's
clusters and sends nothing. With `--only`, repeated for each cluster and at most 50, it
merges the clusters named and prints each one's status. The command has no form that
merges every cluster. A hash binds the namespace, the agent and the user id of its
preview, so both commands take the same `--agent` and `--user-id`. The command sends a
cluster answered `not_reached` again, until none is left or a call reaches none of the
clusters it was sent. It exits 0 when every cluster named is `applied` or
`already_applied`, and 1 otherwise.

The same two calls with `loom call`:

```console
$ loom call memory.consolidate agent=<agent> dry_run:=true > preview.json
$ jq '{agent: "<agent>", clusters: [.consolidated[0]]}' preview.json > chosen.json
$ loom call memory.consolidate_apply --data @chosen.json | jq '.clusters[] | {status, reason, canonical_key}'
```

Send a chosen entry as it was answered. A cluster whose text, key or members differ from
the preview, or whose memories changed since, is answered `skipped` with `changed` and
nothing of it is written; preview again. A cluster answered `not_reached` is sent again
([what each answer means](../features/memory/conflicts-and-refusal.md#duplicates)).

## Apply reviewed tune drafts

`namespace.tune` drafts changes to a namespace's guide and categories.
`namespace.tune_apply` applies the drafts a person chose from that answer, each named by
its `target`, `id` and `current_revision`, never by a value:

```console
$ loom call namespace.tune namespace=<ns> > drafts.json
$ jq '.proposals[] | select(.target == "namespace.guide") | {id, current_revision, proposed}' drafts.json
$ loom call namespace.tune_apply namespace=<ns> \
    proposals:='[{"target":"namespace.guide","id":"<id>","current_revision":<n>}]' \
    | jq '.results[] | {target, status, code, detail, revision, undo}'
```

Pass the `min_rows` and `max_category_proposals` the first call was made with when they
were not the defaults. A draft that changed since it was read is answered `refused` or
`not_proposed` and nothing of it is written; read the drafts again
([what each status means](../features/namespaces-and-sharing.md#applying-the-drafts-a-person-selected)).

An applied guide draft answers `undo` with a `restore_revision` and an
`expected_revision`. To put the guide back, read the earlier text and save it over the
draft's revision; with a `restore_revision` of 0 there was no guide, and `content=""`
clears it:

```console
$ loom call namespace.guide_get namespace=<ns> revision:=<restore_revision> | jq '{content}' > earlier.json
$ jq '. + {namespace: "<ns>", expected_revision: <expected_revision>}' earlier.json > undo.json
$ loom call namespace.guide_set --data @undo.json
```

## Work the report queue

An admin of the namespace lists every report and acts on it. Anyone else lists and reads
the reports they filed and adds evidence to them. A list answers at most `limit` reports,
200 at the most, newest change first, and says `truncated` when more match.

```console
$ loom call knowledge.reports.list states:='["open","taken","needs_evidence"]'
$ loom call knowledge.reports.list assigned_to_me:=true
$ loom call knowledge.reports.list filed_by_me:=true
$ loom call knowledge.reports.list group_by:='["target"]'
$ loom call knowledge.reports.list target_kind=memory target_key=<key> target_version=<revision>
$ loom call knowledge.reports.get report_id=<id>
$ loom call knowledge.reports.update report_id=<id> action=take
$ loom call knowledge.reports.update report_id=<id> action=release
$ loom call knowledge.reports.update report_id=<id> action=dismiss reason="The page already says so."
$ loom call knowledge.reports.update report_id=<id> action=request_evidence reason="Which run showed it?"
$ loom call knowledge.reports.update report_id=<id> action=reopen reason="The page changed back."
$ loom call knowledge.reports.update report_id=<id> related:='["<other id>"]'
$ loom call knowledge.reports.evidence report_id=<id> evidence:='["run:<run id>"]'
$ loom call knowledge.reports.update report_id=<id> action=resolve resolution_revision=<revision>
$ loom call knowledge.reports.update report_id=<id> action=resolve resolution_kind=memory resolution_key=<key> resolution_agent=<agent>
$ loom call memory.search query='…' --show-request-id
$ loom call knowledge.reports.submit kind=missing problem='…' search:='{"request_id":"<id>","op":"memory.search","abstain_code":"<code>"}'
```

In order: the open reports, the reports you took, the reports you filed, the revisions
that reports are about with the reports, reporters and runs counted for each (at most
`limit` rows, the one reported last first), the reports about one revision (the
`target_version_text` of such a row, always beside its `target_key`), one report with
its words, take it, release it, dismiss it, ask its reporter for evidence, reopen it, link
a related report, add evidence as its reporter, resolve it with the published revision
that corrected the target, and resolve a report with no target by naming the memory that
now holds the knowledge (`resolution_kind=shared` with the key alone names the shared
copy, `resolution_kind=document` with the source URI a document). The last two file a
report after a search that found nothing usable: `--show-request-id` prints the
search's request id on stderr as `request-id: <id>`, and the report names that id and
the `abstain_code` the answer carried
([the search a report names](../architecture/knowledge-reports.md#the-search-a-report-names)).
The states, the actions and who reads what are in
[knowledge reports](../architecture/knowledge-reports.md).

## Accept a drafted answer to a report

A person who administers the namespace accepts a [drafted answer](../architecture/curator.md#drafted-answers)
by the hash `learnings.list` served for it. Accepting a draft that answers a
missing-knowledge report leaves the report open; a second call resolves it with the
accepted fact:

```console
$ loom call learnings.review candidate_id=<id> decision=promote approved_sha256=<hash>
$ loom call knowledge.reports.update report_id=<report_id> action=resolve resolution_kind=memory resolution_key=<memory_key> resolution_agent=<agent>
```

`report_id` is in the first call's answer, and `memory_key` and `agent` are the ones
`learnings.list` serves for the draft. The server reads the fact's revision, so the
second call names none. After a rewrite the same second call resolves the report with
the reviewer's fact. It is refused with a `reason` when the fact is not served to the
whole namespace as accepted, and the report then stays as it was
([resolving a report with no target](../architecture/knowledge-reports.md#resolving-a-report-with-no-target)).

## Rewrite a drafted answer

The same person stores their own text in place of a draft's with `decision` `rewrite`,
the text as `value` and the hash `learnings.list` served for the draft:

```console
$ cat rewrite.json
{"candidate_id": "<id>", "decision": "rewrite", "approved_sha256": "<hash>", "value": "Annual plans are refunded in full for thirty days."}
$ loom call learnings.review --namespace <ns> --data @rewrite.json
```

The answer's `decision` is `rewritten` and its `memory_id` is the fact, which cites the
draft's document with the reviewer as its `actor`. The draft is closed and reads
`rewritten` in `learnings.list` with `status=rejected`; its own text is never served
([one decision](../architecture/curator.md#one-decision)).

## What a namespace needs from a person

`loom curator status` reports, for a namespace you administer, whether the curator's
scheduled pass runs there, its proposal queue, the facts that need a second look, the
startup budget its guide and pinned facts spend, and the facts to pin or unpin. The
dashboard shows the same report on the **Review queue**'s **Curator** tab.

```console
$ loom curator status --namespace support
curator: ok, mode findings; the next pass is due 2027-01-16T07:59:00.000Z
last pass: cur-1799999940, started 2027-01-15T07:59:00.000Z, completed (ok), 1500 ms; counted proposals 3, flagged 2, stale 1, pin 1, primer 1, unpin 1
proposals: 3 pending, oldest 12 days; 5 filed and 2 decided in the last 7 days
  decided: 1 accepted, 1 rejected in the last 7 days; 8 accepted, 30 rejected in the last 30 days; 1 against the model's opinion since 2027-01-02T07:59:00.000Z
flagged: 2
  Reported incorrect or outdated (2): returns-policy (report 7f3c2a9e5b1d4c60)  fix with memory.update_by_id  correction cor-5d0e8a41c7b29f36a1c4-01 (awaiting_review)
  Reported harmful (4): refund-window  fix with memory.update_by_id
  Reported document (1): handbook/returns.md (report 2b8e6d1f0a4c7359)
reports: 2 incorrect, 1 outdated, 4 missing knowledge; oldest 12 days
stale: 1
  Linked code changed: upload-backoff (src/uploads/retry.py::retry_upload)  fix with memory.update_by_id
primer: guide 120 of 200 tokens; 3 pinned, 620 of 500 tokens; over budget
pin: 1
  Served on 3 or more of the last 7 days, or to 3 or more readers in them; a pin stamps the fact with the person who pins it (served on 5 of 7 days to 4 readers in 9 sessions): deploy-checklist  fix with memory.pin
unpin: 1
  Pinned, with no use labelled in 30 days: spring-sale-banner  fix with memory.unpin
stewardship: 3 overdue, 1 due, 2 with nobody to act
reminders: inbox curation
  last reminder: 2027-W02, blocked, posted 2027-01-11T00:05:07.123Z, task 5f0c8a52-3d0e-4d0a-9a55-7f3c4d6f0b11
  read it with `loom tasks show 5f0c8a52-3d0e-4d0a-9a55-7f3c4d6f0b11 --namespace support`
  close it with `loom tasks dismiss 5f0c8a52-3d0e-4d0a-9a55-7f3c4d6f0b11 --namespace support --reason TEXT`
`loom curator status --namespace support --json` prints each write's arguments.
```

The first line is the [state](../architecture/curator.md#whether-the-pass-runs): `off`,
`deployment_off` (an operator has not turned the curator on for the deployment),
`waiting` for the first pass, `overdue`, `failed` or `ok`, with the time the next pass
is due. The next is the namespace's newest pass, when it has one: its run id, its
start, how it ended and what it counted. Against a server on a build without the state,
neither line is printed.

A fact with an open report that it is incorrect or outdated leads the flagged facts,
with the id of its newest report. Under them the command prints a line for each reported
document the namespace holds, then the namespace's open reports of each kind with the
age of the oldest, and a line `reports: 3 reported items are not listed` when some are
not. Reports the server could not read print `reports: not computed (unreadable)` and no
count ([the `flagged` section](../architecture/curator.md#flagged)).

A reported fact's line ends with the newest correction on its report, when one names
it: the correction's id, the one `knowledge.corrections.get` reads, and in brackets
where it stands, its plan's state, else how it ended, else its state
([where a correction shows](../architecture/curator.md#where-a-correction-shows)). When
the corrections could not be read, the line `prepared corrections: not read` follows the
`flagged` line and no fact names one. In `assist` mode a `corrections:` line under the
last pass counts how the pass's correction step ended each reported fact it took up,
such as `corrections: 1 A correction was prepared`.

Between the state and the newest pass the command prints one line for each thing the namespace's mode needs
that is not met, with who can change it
([what the curator needs](../architecture/curator.md#what-the-curator-needs)). A
namespace whose mode is `off` prints none, and what model opinions and a draftable
question need is listed only in `assist` mode. There a questions line follows the last
pass, with how many of its questions (the questions people keep asking and the open
missing-knowledge reports) a shared document could answer,
how many the pass drafted an answer to and why not the others, and then a budget line:

```console
$ loom curator status --namespace support
curator: ok, mode assist; the next pass is due 2027-01-16T07:59:00.000Z
not met: The deployment has a model provider (needed for model opinions; an operator can change it)
not met: The namespace has a guide (needed for model opinions; a namespace admin can change it)
last pass: cur-1799999940, started 2027-01-15T07:59:00.000Z, completed (ok), 1500 ms; counted proposals 2
model: no_provider; the deployment has no model provider; 0 calls, $0.0000
questions: 1 draftable (A shared document could answer it), 2 no_evidence (No shared document answers it)
budget: the curator spent $0.0000 of its $1.2500 share over the current hour and the 24 before it; the namespace $0.4000 of its $5.0000 daily cost cap
```

In a namespace with a mirrored document source, a line after the questions line says
which searches the curator counts there. When the newest pass counted questions that
wait for searches recorded without that rule to leave the count, a second line says
how many
([questions in a mirrored namespace](../architecture/curator.md#questions-in-a-mirrored-namespace)):

```console
Questions asked through the MCP search tool, a document search or the assistant read the mirrored source and are not counted. Drafts come from memory searches made over HTTP, an SDK or the CLI.
Waiting for 2 questions recorded before this rule to expire.
```

`--json` prints every entry, met or not, under `setup`.

Under the proposals line, the `decided` line says how many proposals were accepted and
rejected in the last 7 and the last 30 days. Its last clause counts the decisions of the
last 30 days that a person made against the model's stored opinion: an acceptance of a
proposal the model said does not fit the guide, or a rejection of one it said fits. The
clause ends with a time when the stored opinions reach back less than 30 days, and the
count starts there. A namespace with no stored opinion prints no such clause
([decisions against an opinion](../architecture/curator.md#decisions-against-an-opinion)).

Then it prints one line per section and one per finding: why the fact is listed, its key and
the operation that fixes it. No fact's value is printed. `--json` prints the
`curator.status` answer, where each finding's `apply.args` holds the arguments of its
write. For a `flagged` or `stale` fact they are its `memory_id` and the content hash the
report read. Pass them to the operation with the new value:

```console
$ loom call memory.update_by_id memory_id=<memory_id> if_match_sha256=<hash> value="Refunds are accepted for 14 days."
```

The write is refused with 409 `PRECONDITION_FAILED` when the fact changed after the
report. An `unpin` finding's arguments are complete: pass them to `memory.unpin` as they
are.

A pin candidate's line says the days of the last 7 it was served on, then the readers and
sessions it was served to, as counts; it says the days alone when its readers were not
counted. When the namespace's read record could not be counted, the section line says so
after its count, `pin: 2 (Facts read by many readers are not listed: the read record
could not be counted)`, and the list holds only the facts served on 3 days or more.

The last lines are about [stewardship](../architecture/stewardship.md#reminders): how
many items wait for a person, by state, and how many name nobody who can act, or
`nothing waits`. The `reminders` line names the task inbox that receives the namespace's
weekly reminder. It reads `off` when the namespace named none, and
`not posted, the inbox is not this namespace's` when the named inbox is no longer one
the namespace owns. Under it is the newest reminder, with its week, its status, when it
was posted and its task's id, then the command that reads the task, `loom tasks show`,
and, while the reminder waits, the one that closes it, `loom tasks dismiss`. Neither
command is printed for an inbox the namespace no longer owns.

A namespace in `assist` mode with drafted answers waiting for review also prints a
`drafts` line and one line per draft: its id, its key, whether its question is still
kept, or the id of the missing-knowledge report it answers, and the quote check's
verdict, with the reason of one that is not `found`. A `decided` line under the `drafts` line says
how many drafts were accepted, rejected and rewritten by their reviewer in the last 30
days. After the drafts come the commands that read one draft by its id and list them
all. A namespace where no draft waits prints the first two lines when a draft was
decided in that time, in every curator mode:

```console
drafts: 3 of 20 waiting for review
  decided: 1 accepted, 1 rejected, 1 rewritten in the last 30 days
  0b7c6a1e-6c1f-4a55-9f0e-2f4f3a1d9c10  curator/gap/3f9a1c0b7d2e: question current, evidence found
  5d2e8f44-1b7a-4c0d-8a3e-7e6b9c2d1f08  curator/gap/a81b22c94f10: question expired, evidence unchecked (superseded)
  9a4f1c7e-2d3b-4e6f-8a1c-0b5d7e9f2a34  curator/report/7c1d0a9e44b2: report 0d4c6f0e5b7a4c1e9a3f2b8d6e1c7a90, evidence found
  read one with `loom learnings show ID --namespace support --source-kind curator_draft`
  list them with `loom learnings list --namespace support --source-kind curator_draft`
```

No question, report text, drafted answer or passage is printed. `knowledge.reports.get`
reads the report a draft answers. `--json` prints the
[`drafts` section](../architecture/curator.md#drafts), with each draft's question and
the passage around its quotes, and `learnings.list` serves the drafted answer and its
hash. To decide a draft, pass that hash to `learnings.review` as `approved_sha256`,
signed in as a person ([drafted answers](../architecture/curator.md#the-review)).

In Python the report is `await agent.client.curator.status()`.
[Curator status](../architecture/curator.md) describes what each section reads.

In `assist` mode a namespace admin asks for the model's opinion on chosen proposals
without waiting for the next pass. `loom curator opinions` names at most 20 proposals by
key, as `loom proposals list` prints them, and prints the plan: the proposals that would
be asked about, the ones passed over with why, and the estimated cost. It sends nothing
to a model:

```console
$ loom curator opinions --namespace support deploy-window refund-window payroll-note
would ask the model about 2 proposals:
  deploy-window  019a0000-0000-7000-8000-000000000001
  refund-window  019a0000-0000-7000-8000-000000000002
passed over 1:
  payroll-note: Marked or read as sensitive
estimated cost: $0.0028 for 2 calls
starts at the curator's next check, within 5 minutes; a sent request cannot be withdrawn
dry run: nothing was sent; re-run with --apply to send it
```

The cost reads "unknown (the model has no listed price)" for a model the price table
does not hold. A key that several pending proposals hold stops the command, which lists
their ids: name one with `--id <memory_id>`. `--id` alone names a proposal without its
key. With `--apply` the command files the request, which cannot be withdrawn, and names
the command that shows its state:

```console
$ loom curator opinions --namespace support deploy-window refund-window --apply
asks the model about 2 proposals:
  deploy-window  019a0000-0000-7000-8000-000000000001
  refund-window  019a0000-0000-7000-8000-000000000002
estimated cost: $0.0028 for 2 calls
starts at the curator's next check, within 5 minutes; a sent request cannot be withdrawn
sent: request curq-1799999940 is queued
`loom curator status --namespace support` shows its state and the opinions
```

A request that cannot be filed says why before it ends with the server's refusal: the
prerequisite that is not met and who can change it, or the request that is already
queued or running in the namespace. For a namespace outside `assist` mode the server's
refusal says so itself. `--json` prints the answer of
`curator.opinions_request` ([filing a request](../architecture/curator.md#filing-a-request)).

The curator's worker serves the request at its next check, within 5 minutes.
`loom curator status` prints the namespace's newest request after the opinions: its id,
its [state](../features/memory/writing.md#a-models-opinion-on-a-proposal), how many of
the proposals it names were answered and what its calls cost, with why when the model
work stopped early. `--json` holds it under `opinions.request`.

```console
request curq-1799999940: done, 2 of 2 answered, $0.0026
```

`loom curator mode` sets whether the curator's scheduled pass reads a namespace you
administer: `off`, `findings`, under which the pass reports what `loom curator status`
reports and calls no model, or `assist`, under which it also asks a model whether each
pending proposal fits the namespace's guide and drafts an answer to a question people
keep asking, or to an open missing-knowledge report, from a shared document, and
prepares a correction plan for a reported fact that a shared document contradicts,
which changes nothing until a person accepts it. In `assist`
mode the curator sends content of this namespace to the deployment's model provider:
the guide, the text of each pending proposal of its shared scope that is not marked
`high`, the questions people keep asking, the text of open missing-knowledge reports,
cut to 600 characters, the passages of its shared documents that answer them, and each
reported fact of its shared scope that is not marked `high`, with the words of the
report about it and the passages of its shared documents on the subject
([a model's opinion on a proposal](../features/memory/writing.md#a-models-opinion-on-a-proposal)).
The command reads the namespace, prints the row it would send and sends nothing until
you add `--apply`:

```console
$ loom curator mode --namespace support findings
{
  "org": "acme",
  "namespace": "support",
  "owner_email": "owner@example.com",
  "tags": [
    "billing"
  ],
  "curator_mode": "findings"
}
dry run: nothing was sent; re-run with --apply to send it
```

The row is the namespace's stored owner and tags with the new mode, so every other
setting keeps its stored value. A person's own namespace takes only `off`, and a pass
also needs the deployment's own switch
([the namespace's mode](../architecture/curator.md#the-namespaces-mode)).

The finding counts the scheduled pass stored once a day, with the codes that rose
against the previous stored day
([stored findings](../features/namespaces-and-sharing.md#stored-findings)):

```bash
loom call namespace.findings_history namespace=<ns> days:=30
```

## What waits for a decision

`loom worklist` prints what waits for a person's decision in a namespace, by kind, as
[`namespace.worklist`](../features/namespaces-and-sharing.md#the-worklist) answers it:
each kind's total, the role and the operation that settle it, and why its rows wait. It
lists nothing until `--kind` names a kind, which adds that kind's rows (10 by default,
`--limit` up to 100). A row prints its key, its writer and how often its key was served
to agents, never its value.

```console
$ loom worklist --namespace support
conflict: 12 waiting, settled by admin (conflicts.resolve)
  The row contradicts another live row of the namespace; both stay marked as conflicted until the pair is settled. An admin of the namespace settles it; in an agent's own namespace that agent settles it too.
definition_dispute: 1 waiting, settled by writer (memory.update_by_id)
  Two or more current definitions of one name in the namespace disagree and none is preferred, so a reader is served one of them or told to ask. A writer revises the definition that is wrong; an admin can instead record that both apply.
evidence_changed: 1 waiting, settled by writer (memory.update_by_id)
  The fact cites a document whose title or text has changed since it was cited, or that was deleted. Read the document and save the fact's text, changed or not: the save stands behind the text as it is now.
stale_section: 4 waiting, settled by writer (knowledge.update_metadata)
  A document section may no longer match what it describes: code it is anchored to changed, moved or went, or a document it was built from changed. A writer fixes the text where it is owned (knowledge.upsert; a repository document's file, which the mirror copies) or, after reading the change, confirms it with knowledge.update_metadata.
report: 2 waiting, settled by admin (knowledge.reports.update)
  Someone reported that knowledge is missing, incorrect or outdated, and the report is open, taken or waits for evidence. A namespace admin takes it, then resolves it with the revision that corrected the target or dismisses it with a reason.
stale_verification: 0 waiting, settled by writer (memory.verify)
  The row's verification went stale: its content changed after someone verified it, or its stored content hash cannot confirm the verification. Verifying it again stands behind the content as it is, and revoking withdraws the verification.
review: 2 waiting, settled by writer (stewardship.review)
  The item is under stewardship and its review needs a person: no review is recorded, the content changed since the last one, the last one asked for a correction or for evidence, the review ran out, or the item is unavailable. A signed-in person who can write the namespace records a review; an agent's token cannot. An unavailable item leaves the list when it is live again or an admin ends its stewardship.
proposal: 3 waiting, settled by writer (memory.proposal_decide)
  The row was written as a proposal and waits for a person to accept or reject it. An admin of the namespace decides it; in a namespace that is its writer's own, the writer keeps or drops a session memory it wrote. Its served count holds the reads of every live copy of its key; 0 means no read returned the key, and a read returns a proposal only when it asks for proposals.
curator_draft: 2 waiting, settled by admin (learnings.review)
  The curator drafted an answer to a repeated question or to a missing-knowledge report from a shared document. It is a candidate, not a fact, and no reader is served it until an admin accepts or rejects it.
skill_draft: 1 waiting, settled by admin (skill.decide)
  A saved revision of one of the namespace's skills is a draft: no reader is served it until an admin publishes it or sends it back.
document_draft: 1 waiting, settled by writer (knowledge.draft_decide)
  An agent's edit to a published document, or its new document that replaces one, is held as a draft: readers get the published revision until a person with writer role publishes the draft, or rejects it with a note.
correction: 1 waiting, settled by admin (knowledge.corrections.apply)
  The correction stopped before it ended, or ended with a change plan that waits for review. A signed-in admin of the namespace who did not prepare the plan accepts it; the correction's opener or an admin rejects it, or cancels a correction that stopped.
$ loom worklist --namespace support --kind conflict --limit 2
...
conflict: 2 of 12 listed
  deploy/window  by sre-agent  served 9 times to 2 agents  written 3d ago
  oncall/rota  by sre-agent, user ada  served 0 times to 0 agents  written 3d ago
```

A kind that was not read for you is printed under `not listed` with its cause, `not
shown to your role` or `could not be read`, and never with a number. `--json` prints the
operation's answer, and so do the two calls the command makes:

```bash
loom call namespace.worklist namespace=<ns> kinds:='[]'                      # the totals by kind
loom call namespace.worklist namespace=<ns> kinds:='["conflict"]' limit:=20  # one kind's rows
```

## Check a decision's confirmation

`loom review show` prints a decision mined from a meeting, a chat or a document with the
quote it was mined from, the words to check against the recording, who confirmed it and
its full `content_sha256`, from `memory.get_by_id`. `--save FILE` writes the decision's
`memory_id`, `namespace` and `content_sha256`, the hash a later review names.

```console
$ loom review show 6b47c9b7-1f0e-4c51-9d2a-0d3c2f6e8a11 --namespace eng --save d.json
Decided Drop the Redis session cache.
From a meeting transcript · confirmed by ana@acme.com (participant)
Quote, Ben · 12:34 into the recording · 2026-11-03 14:12 UTC:
  so let's drop the Redis session cache and keep the in-process one at 18 MB
Check the number 18 at 12:34 into the recording
content_sha256 c97ace4c8fef2cee8fa0f3c9f52aab18dbd4f42438afe362ffb8f75ce4c04b84
Saved d.json. Confirm with: loom review confirm 6b47c9b7-1f0e-4c51-9d2a-0d3c2f6e8a11 --namespace eng --from d.json --apply
```

When a review is closed to you, the lines under the confirmation say why, in the
server's words: a person who is not on the meeting's attendee list reads which of their
verified emails Loom looked for.

`--history` adds the decision's review records, oldest first: who confirmed, corrected,
marked it wrong or withdrew, and when; for a correction, the changed fields and the text
before and after it, or `(text no longer kept)`. A reject's reason and a reviewer's note
print for writers of the namespace only. When the server could not read the review
records, the confirmation reads `reviews could not be read` and the history `The review
history could not be read.`, never `unconfirmed` or an empty list. `--json` prints the
server's answer
([review records](../features/memory/history-and-provenance.md#a-decisions-review-records)).

### Confirm a decision, or withdraw your confirmation

`loom review confirm` sends `decision.review` with the hash of the text you read, from
`--sha256` or the file `--save` wrote (`--from`). Without `--apply` nothing is sent: the
command prints the operation's arguments. At a terminal you may leave the hash out: the
command reads the decision, prints it with its full `content_sha256`, and asks before it
sends that hash; anything but `y` sends nothing. Off a terminal a hash is required (exit
2). A confirm of a meeting or Slack decision says the conversation decided it, as
written, not that you agree. `loom review withdraw` takes back your own confirmation;
the decision's text stays as it is.

```console
$ loom review confirm 6b47c9b7-1f0e-4c51-9d2a-0d3c2f6e8a11 --namespace eng --from d.json --apply
Confirmed by ana@acme.com (participant). 1 check flag marked as checked.
$ loom review withdraw 6b47c9b7-1f0e-4c51-9d2a-0d3c2f6e8a11 --namespace eng --apply
Confirmation withdrawn. The decision's text stays as it is.
```

A service account's confirm prints `Checked by ci-bot (process).`. A refusal prints the
server's message and its reason, and exits 1. Who may confirm is on
[the op's page](../features/memory/history-and-provenance.md#confirming-a-decision-decisionreview).

## Remind a team of reviews that are due

A namespace that names a reminder inbox gets one
[task](../features/tasks-and-decisions.md#task-inbox) a week while a
[review](../features/memory/history-and-provenance.md#stewardship) waits: an item whose
state is not `current`, or one nobody can act on. Loom posts it; no job is scheduled.

An admin of the namespace registers an inbox the namespace owns and names it.
`loom curator reminders` prints the row it would send, and sends it with `--apply`;
`--off` clears the inbox:

```console
$ loom call inbox.register --namespace support inbox=support-reviews owner_agent=stewards
$ loom curator reminders --namespace support --inbox support-reviews --apply
```

Everyone who reads the inbox reads the namespace's tasks, so the reminder goes to no
reader of another namespace. A writer on the namespace reads it on the dashboard's
**Tasks** page, or from a terminal:

```console
$ loom call task.list --namespace support inbox=support-reviews kinds:='["namespace_reminder"]' statuses:='["blocked"]'
```

- **What the task holds.** A title, an objective such as "Waiting in support: 3 overdue,
  1 due soon.", the counts by state, the accounts that should act with their number of
  items, and the address of the namespace's Stewardship tab. It holds no memory key, no
  document address and no content.
- **One a week, one open.** The reminder of a new week replaces the earlier one when
  nobody took that up, and a reminder is cancelled once nothing waits. A posted task is
  not rewritten: its counts are those of the moment it was posted.
- **No agent takes it.** The task is `blocked` on a human, which `task.pull` does not
  claim. An inbox with a webhook delivers it as it delivers any task.

A writer on the namespace closes a reminder with `task.wont_do` or `task.cancel` once
the reviews are recorded; it is not posted again in its week
([reminders](../architecture/stewardship.md#reminders)).

## Copy rules from a terminal

[Every action on every surface](../features/namespaces-and-sharing.md#every-action-on-every-surface)
lists each copy rule action with its operation, command and SDK method. `loom call`
prints the operation's answer as JSON, which is what a script reads. The three answers
below are of one rule, `runbooks`, that copies from `alice-notes` into `team-support`.

A preview, `loom call memory.copy_rule.run --namespace team-support rule_id=runbooks`,
by a writer who reads the source:

```json
{
  "rule_id": "runbooks",
  "revision": 1,
  "from_namespace": "alice-notes",
  "conditions_sha256": "0e45c714cc46af90cfde7c9ad78fb0d9ae9805fb5e5b764cc0f0186d7d104de6",
  "source_counts": "served",
  "matched": 3,
  "would_apply": 2,
  "noop": 0,
  "refused": 1,
  "already_copied": 0,
  "truncated": false,
  "reasons": {
    "collision": 1
  },
  "rows": [
    {
      "memory_key": "runbook/deploy",
      "agent": "notes",
      "session_id": "-",
      "memory_id": "5b27c51a-3eca-41bf-84d6-4e6bb6915ddb",
      "content_sha256": "9face9f22a8f64e28836fe050da543565c56f79af8c93f997d156135c47dfd61",
      "status": "would_apply",
      "reason": "",
      "target_memory_id": ""
    },
    {
      "memory_key": "runbook/oncall",
      "agent": "notes",
      "session_id": "-",
      "memory_id": "733ce78f-0434-4518-9ea5-413a14b206f6",
      "content_sha256": "1e1154a4fadd2b25e1bb343ab503a1cef1e432b2fac976c646664acaf26cdde1",
      "status": "refused",
      "reason": "collision",
      "target_memory_id": ""
    },
    {
      "memory_key": "runbook/rollback",
      "agent": "notes",
      "session_id": "-",
      "memory_id": "7777818a-986a-4bd5-858f-78cf0147067d",
      "content_sha256": "5dc4113bdf12ddf2f98881cd96f0e66e90bca3ec16121c31fecb02068a71008c",
      "status": "would_apply",
      "reason": "",
      "target_memory_id": ""
    }
  ],
  "dry_run": true,
  "applied": 0,
  "failed": 0,
  "pending": 0,
  "outcome": null,
  "reason": null
}
```

The owner's run of the previewed revision, the same call with
`dry_run:=false revision:=1`:

```json
{
  "rule_id": "runbooks",
  "revision": 1,
  "from_namespace": "alice-notes",
  "conditions_sha256": "0e45c714cc46af90cfde7c9ad78fb0d9ae9805fb5e5b764cc0f0186d7d104de6",
  "source_counts": "served",
  "matched": 3,
  "would_apply": 0,
  "noop": 0,
  "refused": 1,
  "already_copied": 0,
  "truncated": false,
  "reasons": {
    "collision": 1
  },
  "rows": [
    {
      "memory_key": "runbook/deploy",
      "agent": "notes",
      "session_id": "-",
      "memory_id": "5b27c51a-3eca-41bf-84d6-4e6bb6915ddb",
      "content_sha256": "9face9f22a8f64e28836fe050da543565c56f79af8c93f997d156135c47dfd61",
      "status": "applied",
      "reason": "",
      "target_memory_id": "7d93efb9-096e-44d3-a4fd-55a978624f26"
    },
    {
      "memory_key": "runbook/oncall",
      "agent": "notes",
      "session_id": "-",
      "memory_id": "733ce78f-0434-4518-9ea5-413a14b206f6",
      "content_sha256": "1e1154a4fadd2b25e1bb343ab503a1cef1e432b2fac976c646664acaf26cdde1",
      "status": "refused",
      "reason": "collision",
      "target_memory_id": ""
    },
    {
      "memory_key": "runbook/rollback",
      "agent": "notes",
      "session_id": "-",
      "memory_id": "7777818a-986a-4bd5-858f-78cf0147067d",
      "content_sha256": "5dc4113bdf12ddf2f98881cd96f0e66e90bca3ec16121c31fecb02068a71008c",
      "status": "applied",
      "reason": "",
      "target_memory_id": "d6c9ef03-e6ab-40c3-98e7-ea6bcf697eeb"
    }
  ],
  "dry_run": false,
  "applied": 2,
  "failed": 0,
  "pending": 0,
  "outcome": null,
  "reason": null
}
```

A run of the scheduled rule by a service account that writes `team-support` and does not
read `alice-notes`, the same call with `dry_run:=false`, after one more memory was saved
tagged `runbook` in the source:

```json
{
  "rule_id": "runbooks",
  "revision": 1,
  "from_namespace": "alice-notes",
  "conditions_sha256": "0e45c714cc46af90cfde7c9ad78fb0d9ae9805fb5e5b764cc0f0186d7d104de6",
  "source_counts": "withheld",
  "matched": null,
  "would_apply": null,
  "noop": null,
  "refused": null,
  "already_copied": null,
  "truncated": null,
  "reasons": null,
  "rows": [
    {
      "memory_key": "runbook/restore",
      "agent": "",
      "session_id": "",
      "memory_id": "18d31c89-020a-40b3-91b9-be9889411486",
      "content_sha256": "fdc5e762887afc97131309d797e4a1c077d971442cc4a45809b1ace56021c9cb",
      "status": "applied",
      "reason": "",
      "target_memory_id": "9d76c149-b26c-4ae3-8177-ef8c2928ea6c"
    }
  ],
  "dry_run": false,
  "applied": 1,
  "failed": 0,
  "pending": 2,
  "outcome": "ran",
  "reason": null
}
```

A `null` count is a count the caller may not read, never zero: a script tests
`source_counts` before it reads `matched`, `would_apply`, `noop`, `refused`,
`already_copied`, `truncated` or `reasons`. `rows` then holds the proposals the run wrote
and no other row.

The same preview and run through the TypeScript SDK, with the request and the answer
typed (`sdk/typescript/examples/copy-rule-preview-and-run/index.ts`):

```ts
// Preview a copy rule and, with --apply, run the revision the preview answered.
// LOOM_BASE_URL=… LOOM_API_KEY=… LOOM_ORG=… npx tsx index.ts <namespace> <rule_id> [--apply]
import type { MemoryCopyRuleRunInput, MemoryCopyRuleRunOutput } from "@clickhouse/loom";
import { LoomClient, LoomError } from "@clickhouse/loom";

const [namespace, ruleId] = process.argv.slice(2).filter((arg) => !arg.startsWith("--"));
const apply = process.argv.includes("--apply");
if (!namespace || !ruleId) {
  console.error("usage: npx tsx index.ts <namespace> <rule_id> [--apply]");
  process.exit(2);
}
const org = process.env.LOOM_ORG ?? "dev";
const client = new LoomClient(); // LOOM_BASE_URL and LOOM_API_KEY from the environment

function printCounts(answer: MemoryCopyRuleRunOutput): void {
  console.log(`rule ${answer.rule_id} revision ${answer.revision}, from ${answer.from_namespace}`);
  if (answer.source_counts === "withheld") {
    // A null count is one this caller may not read, never zero.
    console.log("source counts withheld");
    return;
  }
  const { matched, would_apply, noop, refused, already_copied } = answer;
  console.log(`matched ${matched}: would_apply ${would_apply}, noop ${noop}, refused ${refused}`);
  console.log(`already copied ${already_copied}${answer.truncated ? " (first 1000 matches)" : ""}`);
  for (const row of answer.rows ?? []) {
    console.log(`  ${row.status}${row.reason ? ` (${row.reason})` : ""}: ${row.memory_key}`);
  }
}

// The preview: `dry_run` is true unless the request says otherwise.
const request: MemoryCopyRuleRunInput = { org, namespace, rule_id: ruleId };
try {
  const preview: MemoryCopyRuleRunOutput = await client.memory.copyRuleRun(request);
  printCounts(preview);
  const proposes = preview.would_apply !== null && preview.would_apply > 0;
  if (apply && proposes) {
    // The owner runs the conditions the preview showed: the same request, at its revision.
    const ran: MemoryCopyRuleRunOutput = await client.memory.copyRuleRun({
      ...request,
      dry_run: false,
      revision: preview.revision,
    });
    console.log(
      `applied ${ran.applied}, failed ${ran.failed}; ${ran.pending} undecided before this call`,
    );
  } else if (apply) {
    console.log("nothing new to propose");
  }
} catch (e) {
  if (!(e instanceof LoomError)) throw e;
  // A refusal: not the rule's owner, a revision that moved, a paused rule, a source you cannot read.
  console.error(`${e.code} (${e.status}): ${e.message}`);
  process.exitCode = 1;
}
```

## Run a scheduled copy rule from a scheduler

The server runs a copy rule whose owner consented to a
[schedule](../architecture/copy-rules.md#schedule) when it is due, with no job
([the worker](../architecture/copy-rules.md#the-worker)). A job that runs a due rule
at a time of its own uses a service account's token
([bots and CI jobs](#bots-and-ci-jobs)) that holds writer on the namespace that keeps
the rule. The job needs no revision and no person signed in:

```console
$ loom copy-rule run runbooks --namespace team --apply
copy rule runbooks revision 3, from alice-notes: run, source counts withheld
applied 1, failed 0; 2 undecided before this call
outcome: ran
  applied: runbook/deploy
```

The run is made on the owner's authority: each new match becomes a proposal under the
owner's name, for another administrator of the namespace to decide, and the account is
named on the audit rows. The account cannot run a rule nobody scheduled, run one early,
or change what it copies
([runs with nobody present](../architecture/copy-rules.md#runs-with-nobody-present)).

The server refuses a call that makes no run, and the command prints the refusal and
exits 1:

| Refusal                                    | What to do                                                                                                    |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------------------- |
| 403, the rule has no live schedule         | The owner enables the rule and consents to the revision it is at: `loom copy-rule schedule`.                  |
| 409, the rule is not due before a time     | Call again at `next_due`, which the refusal's detail and `loom copy-rule list` both give.                     |
| 409, runs are turned off on the deployment | An operator sets `LOOM_COPY_RULE_RUNS_ENABLED`; `unattended_runs_enabled` on `memory.copy_rule.list` says so. |

A 503 is a retry: another run of the rule is writing, or a rolling upgrade is under way
(`retry_after_s`).

A run that was made answers 200 and is recorded, and the job reads its `outcome`:

- `ran`: the rule was evaluated and `applied` proposals were written; exit 0.
- `waiting`: the rule holds 25 undecided proposals and nothing was proposed; exit 0.
  The reviewers of the namespace decide some.
- `refused`: the owner lost a grant or was revoked, the source or the destination became
  restricted, the rule became too wide, or this server cannot evaluate its conditions;
  exit 1. The owner or an administrator changes that state.
- `failed`: the server could not make the run; exit 1. The rule is due again in an hour.

An account that also reads the rule's source is printed every count and the `reason`.
One that does not is printed `source counts withheld`, the proposals written and no
reason: the counts over a namespace are that namespace's data
([what a requester reads](../architecture/copy-rules.md#what-a-requester-reads)).

## Regression suites

An administrator of a namespace keeps each of its
[regression suites](../features/regression-suites.md) in a JSON file. Fetch the current
revision into a file, edit it, and publish it:

```console
$ loom call knowledge.suites.list
$ loom call knowledge.suites.get suite=finance | jq '{suite: "finance", expected_revision: .revision, memory_keys, memory_key_prefixes, cases}' > suite.json
$ loom call knowledge.suites.publish --data @suite.json | jq -e '.conflict | not'
```

A publish that lost to a newer revision answers 200 with `conflict: true` and writes
nothing, so a job checks the answer, as the last command does. In Python the calls are
`await agent.client.knowledge.suites_list()`, `.suites_get({"suite": "finance"})` and
`.suites_publish({...})`.

To make the suite's checks a condition of accepting a proposal on its keys
([require passing results](../features/regression-suites.md#require-passing-results)),
publish it with `required`, and check that the answer says so:

```console
$ loom call knowledge.suites.publish --data @suite.json required:=true | jq -e '.required'
```

`required:=false` turns it off, and a publish without the field keeps the suite's value.

An evaluation job records how the suite's cases went for one proposed content, and a
reviewer reads the state of that content
([record results](../features/regression-suites.md#record-results-from-a-runner)):

```console
$ loom call knowledge.suites.submit_results --data @results.json | jq -e '.state == "satisfied"'
$ loom call knowledge.suites.results memory_key=billing/refund-window content_sha256=<hash>
```

An answered submit exits 0 whatever the state, so a job checks `.state`, as the first
command does. In Python the calls are `.suites_submit_results({...})` and
`.suites_results({...})`.

For a document the suite covers, the job reads the revision's hash with `knowledge.get`
and names the document by its address, `source_uri`, in place of `memory_key`
([read the results of a document](../features/regression-suites.md#read-the-results-of-a-document)):

```console
$ loom call knowledge.get source_uri=https://docs.example.com/policies/refunds | jq -r .content_sha256
$ loom call knowledge.suites.submit_results --data @document-results.json | jq -e '.state == "satisfied"'
$ loom call knowledge.suites.results source_uri=https://docs.example.com/policies/refunds content_sha256=<hash>
```

A writer files a draft case for the suite that covers a memory key, and an administrator
dismisses the drafts not worth keeping
([draft cases](../features/regression-suites.md#file-a-draft-case-from-an-agent)):

```console
$ loom call knowledge.suites.add_draft --data @case.json
$ loom call knowledge.suites.dismiss_drafts suite=finance case_ids:='["draft-3f9a1c0b7e42"]'
```

The first answers the draft's id alone. `knowledge.suites.get` lists a suite's pending
drafts in `drafts`, and a publish that holds a case under a draft's id takes the draft.
In Python the calls are `.suites_add_draft({...})` and `.suites_dismiss_drafts({...})`.
