# Python SDK reference

The Python SDK (`clickhouse-loom`, source in `sdk/python/loom/`) is an async client over the
[HTTP API](./http-api.md). It binds an identity once and calls any operation by its dotted
name. It sends an `Idempotency-Key` on every request (the server deduplicates it for
idempotent ops), paces on the rate-limit headers, retries transient failures and stamps a
`consumer` tag. Errors are typed and carry the server's `code`, the HTTP `status` and the
`request_id`. The op table is generated from the server's registry, so every served op has a
name and a typed shape.

## Install

Python 3.11 or later. The only runtime dependency is `httpx[http2]`.

```bash
pip install clickhouse-loom
```

The SDK's version is the server release's
([supported versions](../operations/supported-versions.md)). A release not yet on PyPI
installs from its assets
([installing from a GitHub Release](../development/release-process.md#installing-from-a-github-release)).
From the root of a clone, `pip install ./sdk/python`.

The package ships `py.typed` and passes `mypy --strict`.

## Credentials

The constructor's `profile` names a `loom login` session and its server.
Otherwise its `base_url` and `api_key` win, and the SDK reads `LOOM_BASE_URL`
(default `http://localhost:7777`), then `LOOM_API_KEY`, then a bot's
`LOOM_CLIENT_ID` with its key or workload token (`loom.machine`, tokens of an
hour, or the bot's shorter maximum, that it renews itself), then the session
`loom.login()` / `loom login` stored in `~/.loom/credentials` for that server
(profile `LOOM_PROFILE`, default `default`; it refreshes itself), and finally
the first line of `~/.loom/token`, the file `loom mint-token --save` writes. A
stored session is used only for the server it signed in to. `loom.login(org=…)`
signs in at that org's [cell](../architecture/cells.md), as the router's lookup names
it, waiting out its 429s for at most `wait_s` seconds; the session is then the cell
host's, so point `base_url` (or `LOOM_BASE_URL`) at the host it prints.
Routes outside the operation registry are on `agent.account` (service
accounts, MCP client setup, the default namespace, the sharing summary) and
`agent.deployment` (health, workers, model settings, claim release); see
[use Loom without the dashboard](../guides/without-the-dashboard.md). A blank `LOOM_API_KEY` counts as unset. The key never appears in a
`repr` or a log line: credential headers are redacted to their scheme and last
four characters.

## Quick example

```python
import asyncio

from loom import Agent


async def main() -> None:
    async with Agent("acme", "support", "assistant", consumer="support-bot") as bot:
        await bot.memory.set("deploy_window", "Deploys run Tue and Thu only; never Friday.")
        hits = await bot.memory.search("when can we deploy?", top_k=5)
        for hit in hits:
            print(hit.memory_key, hit.similarity, hit.content_excerpt)
        if hits.abstain:
            print("nothing strong enough to answer from")
        answer = await bot.memory.ask("When is the deploy window?")


asyncio.run(main())
```

`memory.search` returns a `MemorySearchResult`: a list of `MemorySearchHit`
plus the response envelope (`abstain`, `abstain_code`, `abstain_reason`,
`retrieval_risk`, `reinforcement`, `pending_extraction`, `degraded`, `next`,
`namespaces_searched`, `namespaces_skipped`, `next_page`). `namespaces_skipped` names the
caller's namespaces the search did not read (address one by name to search it), and
`next_page` holds the handle a search sent with `paging=True` asked for: send it back as
`page=` for the next slice. Under
`namespace_scope="taken_up"` the hits of the taken-up namespaces are in the result's
`taken_up_results`, apart from the list, each with its `namespace` and `author`. With the
stock stack's fake providers this runs end to end; `memory.ask` synthesizes an answer only
with a real LLM provider configured.

## Construction

```python
Agent(org="", namespace="", agent=None, *, base_url=None, api_key=None, timeout_s=None,
      pacing=True, coalesce_sets=True, ratelimit_max_wait_s=None, auto_run=None,
      retry=None, consumer="", mentor_brief=None, profile=None, session_protection=None,
      declare_session_protection=False)
```

| Argument                    | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `org`, `namespace`, `agent` | The identity stamped on every call; see [Identity defaults](#identity-defaults) for what may be left empty. `user_id`, `session_id` and `run_id` are per call (the wire's `"-"` when omitted).                                                                                                                                                                                                                                                                                                                                                                                             |
| `timeout_s`                 | Per-attempt timeout. Unset, it is 60 s, and an op the server declares a longer client timeout for (`OpSpec.client_timeout_s` in `loom.ops`) waits that long for its answer: 300 s for `memory.redact`, `erasure.request`, `collection.delete`, `knowledge.move`, `knowledge.restore`, `knowledge.source.worker_preview` and `erasure.export`. A set `timeout_s` applies to every op, these included, except in a method that sets its own (`agent.tasks.pull`, `agent.tasks.stream`, `agent.tasks.updates`, `agent.mentor`, `agent.guide`); a per-call `timeout_s` changes one call alone. |
| `profile`                   | The `loom login` session to use, on the server it signed in to; not combined with `api_key` or another `base_url` ([Credentials](#credentials)).                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `consumer`                  | The product this process speaks for; stamped on every body that does not name its own and stored on the ledgers. `""` stamps nothing.                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `pacing`                    | Read `X-RateLimit-*`, sleep a refill tick when the budget is at the floor, and wait out a 429 after `Retry-After` (each sleep capped at 5 s) for up to `ratelimit_max_wait_s` (15 s by default) per call. `False` raises `RateLimited` at once.                                                                                                                                                                                                                                                                                                                                            |
| `retry`                     | A `RetryPolicy` (or a dict of its fields); see [Retries](#retries-and-logging).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `coalesce_sets`             | From the third `memory.set` inside one 200 ms window, gather sets with the same identity into one `memory.bulk_set`. A coalesced result carries `coalesced: true` and no `memory_id` / `content_sha256`; a set with `if_match_sha256` or an expiry policy is never coalesced. `memory.flush_sets()` sends a batch now; `close()` flushes.                                                                                                                                                                                                                                                  |
| `auto_run`                  | Bind an ambient run to the Agent's lifetime (or `LOOM_AUTO_RUN=1`): writes carry its `run_id`, and every call made once the run is open is labelled with `X-Loom-Run-Id`. Off by default, because a write under a run is scoped to it: a restatement of another scope's row is stored as a duplicate, not merged.                                                                                                                                                                                                                                                                          |
| `mentor_brief`              | Fetch `mentor.brief` in the background on the first call (or `LOOM_MENTOR_BRIEF=on`); `await bot.mentor()` does it explicitly.                                                                                                                                                                                                                                                                                                                                                                                                                                                             |

### Session protection

`session_protection` accepts an application-owned `SessionProtection` from
`loom.session_protection`. Share the same capsule across clients, servers and tokens
that serve one logical conversation. Create it explicitly for an independent family
before receiving content; reopen its saved pointer on restore. Missing, damaged or
inaccessible state suppresses automatic capture. The capsule stores control state,
not conversation text, and requires private POSIX files. Native Windows refuses until
a durable ACL-backed adapter is available.

JSON responses are observed before typed conversion, error handling or retry. Bound
SSE responses retain every opening producer and observe each complete frame before
releasing its original bytes, including through raw buffered requests. Pending frames
are limited to 4 MiB; malformed or interrupted observations protect the family and
withhold unconfirmed bytes. A body or frame that is not UTF-8, a body that starts with
a byte order mark and one whose arrays and objects nest more than 512 deep are
malformed. The depth is counted in the decoded answer, where a key written twice holds
its last value. An escape for half of a surrogate pair is read as that half, and a
number of any length is read: an integer past the interpreter's digit limit is returned
as a float infinity. Bound assistant streams request identity encoding and refuse
compressed responses before output. Unbound streams keep their existing behavior.

A marked response durably protects every known family before returning. A failed durable mark
withholds the response. `with family.automatic():` classifies an application's callback;
the final request hook checks protection after authentication and on every replay.
Explicit actions outside automatic callbacks remain available after protection and still
observe responses. The serving build, other consumers, launchers and framework callbacks
require their separate qualification before mirrored reads are enabled.

`declare_session_protection=True` sends `X-Loom-Session-Protection: v1` with every
request of the client: operation calls, raw requests, uploads and streams. The
declaration is the promise that text of a private source reaches nothing the client
sends later on its own, and the capsule is what keeps it: the option without
`session_protection` raises a `LoomError` of category `input` when the client is built
(`Transport: declare_session_protection needs a session_protection capsule`). A capsule
without the option sends no declaration. A declared client observes, marks and
suppresses as any client with a capsule does. `Transport`, `Agent`, `Datapack` and
`SyncAgent` take the option.

A deployment with mirrored sources on answers a client that sends no declaration with
409 `SESSION_PROTECTION_REQUIRED` (`PreconditionFailed`) on a session-content operation
such as `memory.set`, and with `status: "denied"` on `knowledge.source.live` and the
`knowledge.source.worker_*` operations.

The SDK's `loom` commands that call the server (`loom call`, `loom token`,
`loom skill` and the rest) declare when standard output is a terminal and the command
does not run as a workload agent (`LOOM_CLIENT_ID` with a workload token). The command
holds its capsule in a private temporary directory and removes it when it ends. A host
that sets `LOOM_SESSION_PROTECTION` decides instead: `v1` declares, with output piped
too, and any other non-empty value does not. A machine that cannot keep a capsule sends
no declaration. `loom call --list` sends no declaration, because it reads the public
operation list. A command that did not declare and is refused for it says so on standard
error. A command that declares withholds an answer it cannot check (a body that is not a
JSON object, such as a proxy's error page): it ends with
`Session protection state could not be confirmed` and exit code 1, and does not retry.
`loom call <op> --help` prints the installed SDK's fields for the op instead, with that
reason on standard error, and exits 0.

`Session.resume()` and `history()` are automatic reads. The first marked recall can
return after durable observation; a marked pack skips the optional history request.
Subsequent automatic reads and writes stop. `append()` and `flush()` retain their
producer families across buffering and carry-over, discard protected text rather than
retrying it, and stop a multi-turn append after a response marks the family. Explicit
`offload()`, `fetch()` and `note()` remain available and observe replies for the retained
families. Deferred coalesced writes keep their producer's automatic status and run context,
including when another caller flushes them.

### Identity defaults

`org` may be left empty: a `code.*` or `tracker.*` op then runs in its plane's org, and
any other op in the token's org, or, on a single-user server with no token, the install's.
The server fills an empty `namespace` in only for a single-user server and a call with no
token, on the everyday memory and search ops ([which ops](http-api.md#request)); a
`code.*` or `tracker.*` op whose namespace is optional takes its plane's. An empty
`namespace` is left out of the body: any other server, or any other op, that requires one
answers `VALIDATION_FAILED` naming it rather than reading `""` as a namespace, and an op
where it is optional runs without it. The SDK sends any credential it finds
([Credentials](#credentials)): `api_key=`, `LOOM_API_KEY`, a bot's `LOOM_CLIENT_ID`, a
`loom login` session for that server, or `~/.loom/token`; a call with one gets no
namespace filled in. An op not on [that list](http-api.md#request) that requires a
namespace needs it named, and so does any SDK feature that calls one: `auto_run`,
`run_scope()`, `session()` and `mentor()`, the context and working-memory tools in
`bot.tools()`, and the LangGraph store's `search()` (its `memory.bulk_get`), among others
(an ambient run that cannot begin is skipped). The SDK refuses `knowledge.upload` and
`knowledge.download` without both org and namespace. An `agent` not given is
`sdk-python:<script>`.

An `agent` of `""`, `"-"` or `"*"` is replaced with `sdk-python:<script>` and a
warning: an anonymous agent is indistinguishable from every other anonymous
caller to the ledger, the mentor and the cost views.

`Datapack(org, namespace, **options)` takes every `Agent` option as a default,
and `.agent(name, **overrides)` spawns an `Agent`; each spawned agent has its
own connection pool. `SyncAgent` takes the same arguments plus
`call_timeout_s` and exposes every method as a blocking call. It runs one event
loop on a background thread, is thread-safe, and should be constructed once per
process.

## Calling operations

- **Group clients.** The `Agent` exposes one client module per op group:
  `memory`, `working_memory`, `knowledge`, `conversations`, `profile`,
  `context`, `facts`, `learnings`, `conflicts`, `blacklist`, `grants`,
  `erasure`, `cost`, `audit`, `namespaces`, `procedure`, `run`, `tasks`,
  `policy`, `decision`, `calibration`, `briefs`, `code`, `tracker`, `instance`.
  Methods map to ops with Python argument names. `memory.search` and `knowledge.search`
  also accept `**extra`, so a field newer than the SDK still rides the body.
  `knowledge.search` returns the hits; `knowledge.search_page` returns a `SearchPage`
  with `next_cursor`, `live`, `coverage`, `vector_methods`, `lexical_methods`, `degraded`
  and `raw`, the answer as the server sent it. A group client takes the fields its
  signature names, and `agent.client.<group>.<method>(body)` takes every field of its op.
  `context.pack(query, reviewed_only=True)` builds the pack from the memory rows a person
  other than their writer verified; the last line of its `rendered` and its `section_meta`
  name the sections left out
  ([a pack of reviewed rows only](../features/unified-search.md#a-pack-of-reviewed-rows-only)).
  It raises `LoomError` when the server did not apply the filter.
- **Any op by name.** `await bot.call("memory.move", {"from_key": "a", "to_key": "b"})`
  fills the identity (`user_id=`, `session_id=`, `run_id=` override it per
  call), adds a fresh `Idempotency-Key` unless you pass `idempotency_key=`
  (the server honours it only for registry-idempotent ops), and returns the response dict. This is the path for an op or a field the group
  clients do not cover.
- **Response metadata.** `call_with_meta(...)` returns a `CallResult` with
  `data`, `status`, `request_id` (finds the call in the server's ledger),
  `schema_version`, `server_timing_ms`, `rate_limit`, `attempts`, `hint`
  (the server's `X-Loom-Hint`) and `hint_code` (`X-Loom-Hint-Code`).
- **What the deployment serves.**
  `await bot.probe(ops=[...], fields={op: [field, ...]})` compares your needs
  with `ops.capabilities` and returns `ok`, `missing_ops`, `missing_fields` and
  `unknown_to_sdk` (ops the server serves that this SDK version does not know).
  `await bot.capabilities()` pairs the catalogue with the token's own claims
  (decoded, not verified) and is cached 60 s: `caps.can_call(op)` is `True`,
  `False`, or `None` when the SDK cannot tell; `caps.callable()` lists every
  served op the token may call; `await bot.can_call(op)` answers for the
  Agent's namespace.
- **Another time.** `memory.get`, `memory.get_by_id`, `memory.bulk_get` and
  `memory.list` take `known_as_of=` (record time), `as_of=` (world time) and
  `stated_dates_only=`; `memory.get` also takes `version=`, and `memory.list` pages by
  `cursor=`. With a time field `get` and `get_by_id`
  return the whole answer, never `None`: read `verdict` and `coverage`
  ([past-time reads](../features/memory/past-time-reads.md)). An answer to such a
  request that carries no `coverage` raises `PastTimeNotAnswered` (`.fields` names
  the time fields sent): the server that answered did not read the time field and
  served today's state, as an older build does during a rolling upgrade. The error
  is retryable; `Agent.call` and `Transport.post` raise it too. `knowledge.get` takes
  `known_as_of=` or `revision=` and then returns the whole answer, never `None`
  ([reading a document at a past time](../features/knowledge.md#reading-a-document-at-a-past-time)).
- **Writing over the revision you read.** `knowledge.add`, `knowledge.upsert` and
  `knowledge.delete` take `expected_revision=`, sent only when given; a
  `knowledge.bulk_add` entry carries it as a key. A write stores only over that live
  revision and answers `outcome`: `conflict` stored nothing
  ([concurrent edits](../features/knowledge.md#concurrent-edits)). An answer that shows a
  field the call sent was not applied raises `NotAppliedError`, and `OlderReplicaError`
  for `expected_revision`: an older build stored the write without the check. `Agent.call`
  and `Transport.post` raise them too. `knowledge.ingest` and `knowledge.ingest_file` take
  `source_link=`, `source_modified_at=` and `source_class=`; `knowledge.list` takes
  `tags_none=`; `audit.list` takes `fields=`; `deployment.health(include=[...])` adds the
  blocks named.
- **Pages built from other documents.** `knowledge.add` and `knowledge.upsert` take
  `derived_from=`, sent only when given (`[]` ends every link); a `knowledge.bulk_add`
  entry carries it as a key, and an answer without `sources_linked` raises
  `NotAppliedError`. A `SearchHit` carries the page's changed sources in
  `derived_from_changes` ([built from](../features/living-documents.md#built-from)).
- **Proposals and review.** `memory.set` and `memory.pin` take `proposed=True` and
  `citations=[...]`: a citation's `ref` takes a knowledge hit's `source_uri` as `key` and
  its `revision` as `version`, read from `page.raw["results"][i]["revision"]` of
  `knowledge.search_page` or from `knowledge.get`
  ([citing a document on a proposal](../features/memory/writing.md#citing-a-document-on-a-proposal)).
  `conflicts.resolve` takes `"confirm"` and, for it and for an allow of two definitions,
  `peer_id=`, `reason=`, `approved_sha256=` and `peer_approved_sha256=`.
  `namespaces.register` takes `review_policy=`, `curator_mode=`, `reminder_inbox=`,
  `proposal_policy=`, `user_corrections=` and `coverage_sweep=`.
- **Agent drafts.** `namespaces.register` takes `document_review=` (`"agent_drafts"` or
  `"off"`), and `knowledge.get` takes `draft="mine"` and `draft_id=`, each sent only when
  given: the answer's `draft` holds the draft with its text, and a deleted document's
  draft comes in an answer with `found: False`
  ([reading drafts](../features/living-documents.md#reading-drafts)). An answer that
  shows one of the three was not applied raises `NotAppliedError`.

### Typed shapes

`loom.ops` is generated from the server's registry: `OPS` (per op: idempotency,
role, maturity, latency budget, audit, read-only, client timeout), `OpName` (a
`Literal` of every op) and a `TypedDict` per input, body and output model
(`MemorySearchInput`, `MemorySearchBody`, `MemorySearchOutput`, …) with
`Required[...]` on the fields the server requires. A `…Body` type is the input
with the identity keys optional, which is what you write when `call` stamps the
identity. The SDK stays dict-in, dict-out; the types are for editors and type
checkers:

```python
from loom.ops import OPS, MemorySearchBody

body: MemorySearchBody = {"query": "deploy window", "top_k": 5}
out = await bot.call("memory.search", body, user_id="u-42")
print(OPS["memory.search"].idempotent, OPS["memory.search"].role)
```

### The assistant

`agent.assistant.stream(question, history=..., namespace=...)` asks the Loom assistant
through `POST /v1/assistant/chat/completions` as the Agent's token, about the Agent's
namespace unless `namespace` names another. It yields an `AssistantText` for each piece of
the answer, then one `AssistantAnswer` (`text`, `run_id`, `model`, token usage, and the
`citations` the server checked, each an `AssistantCitation` with `verified`, `reason` and
`ref`; `.verified` holds the verified ones), and its `support`
([support](../architecture/assistant.md#support): `supported`, `unsupported`, `unchecked`
or `none`; a value the SDK does not know, or none from an older server, reads as
`unchecked`), and `steps`: what it read, one `AssistantStep` (`op`, `text`, `ok`) per tool
call ([steps](../architecture/assistant.md#steps); empty from an older server, and when
the server could not read the run (a run that made no call has none either)), with
`steps_cut` when the run held more than 200 ledger rows, so `steps` lists its first ones.
The live `loom.step` events and `loom.text_done` are skipped. `ask` returns the
`AssistantAnswer` whole. The generated `client.assistant_ask` op method returns the
server's output as it is. A refusal raises its typed error before any text, and an `error`
event after the answer began raises the same way. An answer that began is never resent,
nor one refused with a 429; a stored login's 401, which comes before the answer starts, is
sent once more with a fresh token. `read_timeout_s` (300 s) bounds each read, as an answer
is silent while a tool call runs. `SyncAgent` iterates `stream` blocking.

## Sessions and tools

What an agent framework holds between turns:

- `bot.session(session_id, user_id=..., flush_every=8)` binds one (user,
  session) scope: `resume()` returns the context pack as `system` plus the
  transcript tail as `messages`; `append(*turns)` writes the transcript now and
  runs `memory.set_from_messages` every `flush_every` turns; `offload()` /
  `fetch()` park a large tool result behind a pointer and read it back;
  `note()` appends to working memory; `flush()` and `close()` flush. It is an
  async context manager.
- `bot.tools(user_id=..., session_id=...)` hands a model six Loom verbs as tool
  definitions, `.definitions("openai" | "anthropic" | "generic")`, with one
  `await execute(name, arguments)` that returns the string the model reads:
  `loom_remember`, `loom_recall`, `loom_ask`, `loom_offload`, `loom_fetch`,
  `loom_note`. The schemas match the TypeScript SDK's.
  An explicit `code_namespace` offers `loom_code_lookup` first; `only=["loom_code_lookup"]`
  selects just that read-only tool. The application fixes the code scope separately
  from memory. See [code tools](../guides/code-tools.md) for arguments, evidence limits
  and valid JSON result budgeting.
  `loom_remember` also accepts `files`, `tags` and `source_resource_id`. These
  preserve a finding's supporting references; inspect the server receipt before
  claiming a code link was resolved. `only=["loom_recall", "loom_update"]`
  opts into correction of an existing key. This optional tool requires an explicit
  named `user_id`; `None`, an empty name and `"-"` refuse before a request because
  they mean all users to the key-update operation. Names with surrounding whitespace
  also refuse rather than resolve under a different identity. A correction keeps
  the configured namespace and user scope, resolves the key across writing agents
  and sessions, and preserves ambiguity and hash-precondition refusals. The default six tools
  do not include `loom_update`.
- `await bot.code.pointer_block(prompt, namespace="code-repo")` returns the code
  pointer block to put above a coding agent's task prompt, or `""`, built by the
  coding-agent plugins' rule: the same query, and the same gate and text for the same
  answer. `top_k` (1 to 5, default 3) caps the pointers, `checkout_prefix` is written
  before each path and `org` names the namespace's org when it is not the Agent's. It
  sends one `code.search` with no reranker and no model-backed leg
  (`server_defaults=True` leaves both to the deployment's settings), and of the prompt at most
  2,000 characters of the request inside it, with credentials replaced;
  `loom.pointers.search_request(prompt)` returns that body. `python -m loom pointers`
  prints the block for a prompt on standard input. See
  [code pointers for a task prompt](../guides/issue-code-pointers.md).
- `await bot.code.why(path, start_line, end_line, repo=..., at_commit=...)` asks
  [`code.why`](operations/code.md#codewhy) why those lines exist: the merged pull requests
  that last changed them, the runs you can read linked to each, and the decisions linked to
  the file. `end_line` defaults to `start_line` and `limit_prs` to 3; `repo`, `at_commit`
  and `namespace` are sent only when given, so the server reads the deployment's code
  namespace by default. Read `verdict` and `causes`
  ([why a line exists](../features/code-index/history-and-prs.md#why-a-line-exists)).
- `bot.run_scope(goal=...)` is an `async with` block that begins a run, stamps
  its `run_id` on the writes inside and labels every call inside with it (the
  `X-Loom-Run-Id` header, not a filter, so a call to an op whose input has no `run_id`
  is recorded under the run too), and on exit credits the keys a
  non-abstained `memory.ask` cited as the run's `memories_used`. The scope keeps the
  version of each key where it knows one: the one the answer named for a cited key
  (`memory_key_versions`), or the `version` of a hit passed to `used()`, which takes a
  key or a hit (a mapping with `memory_key` and `version`). The first version recorded
  for a key stays, and an absent, zero or non-numeric version is unknown. On exit it
  sends `used_versions` as decimal text beside the keys it sends, `"0"` for a key with
  no version, and leaves the field out when no key has one. On entry the scope also
  sends a `run.progress` that opens the run's turn, beside the block, so the run reads
  `working` until it goes idle; the scope's `progress(...)` reports more and, while
  that entry report is in flight, waits for it. The scope's
  `check(name, result, command=..., summary=..., requirement=..., duration_ms=...)`
  reports one check the run ran, which counts as the run's activity; `loom.run.check(...)`
  builds the same dict for the `checks` of `bot.run.progress(...)` and
  `bot.run.complete(...)`, with a new `check_id` unless given, so a resent dict is stored
  once ([checks](../features/runs.md#checks)). The scope's
  `intent(paths=..., symbols=..., diff=...)` records what the run is changing and answers
  the other active runs on the same code (`RunClient.intent`, with `source="declared"` by
  default, where you pass a one-sentence `summary`, or `source="edited"`); unlike
  `progress`, a failure raises
  ([intents and overlaps](../features/runs.md#intents-and-overlaps)). In a `SyncAgent`
  scope, the scope's `progress`, `check`, `intent`, `note`, `append_note` and `trace`
  block.
  `bot.run.complete(run_id, memories_used=[...], used_versions=[...])` sends the same
  list for a run closed by hand: one entry for each key, 0 for unknown
  ([the version a report names](../features/runs.md#the-version-a-report-names)). A run id that is not a
  header value (a character outside printable ASCII) is not sent as the header, and a
  call whose body carries no `run_id` goes out unlabelled. Once the scope's
  `delivered(*keys)` names the keys the client put in front of the model, only the used
  keys among them and the cited ones earn credit. `await bot.run.retract_credit(run_id)`
  (or `since=`, `until=` for the caller's own labels in a window, `dry_run=True` to only
  count) cancels credit already posted. See [Runs](../features/runs.md) and
  [taking back a run's credit](../features/runs.md#taking-back-a-runs-credit).
- `await bot.run.active(states=["waiting_on_person", "stuck"])` lists the active runs
  of the agent's namespace and of the `namespaces` named, each with its `state`,
  `reason` and checks, the caller's own first; `mine`, `repos`, `actors`, `clients`,
  `task_id` and `closed_within_seconds` narrow it, and each is sent only when set
  ([active runs](../features/runs.md#active-runs)). `my_repos=True` adds the presence of
  other namespaces' runs in the repositories of the caller's own runs, which `repos`
  adds for the ones it names ([who sees a run](../features/runs.md#who-sees-a-run)), and
  `with_intents=True` each run's files and overlaps.
- `q = await scope.ask(question, options, recommended=...)` asks a person on the scope's
  run (`question.ask`) and returns a `Question`; `await q.wait(timeout_s=None)` polls,
  each poll sending the question's `inbox`, until the question is answered, settled by a
  precedent, dismissed or past its deadline, and `q.label` reads the chosen option's
  label. `q.refresh()` reads it again and `q.dismiss()` cancels it. Outside a scope,
  `bot.questions.ask(..., run_id=...)` asks the same way,
  `bot.questions.wait(question_id, inbox=...)` and `bot.questions.get(...)` read one,
  and `bot.questions.answer(question_id, choice, text=..., note=...)` answers one as a
  writer of its namespace.
  `bot.questions.list(namespaces=[...])` lists the open questions for you or for anyone
  (`all=True`: every one) as rows of `view_of`, after one `task.counts` call names the
  inboxes that hold one; for other `statuses` it reads `inboxes` when given, else each
  namespace's default inbox. Its answer names the `inboxes_read`, the `unreadable`
  ones, and `for_me_applied`, false when a server a release behind listed other
  people's questions too ([questions](../features/tasks-and-decisions.md#questions)).
  In a `SyncAgent` scope, `ask` blocks and the caller waits with
  `sa.questions.wait(q.question_id, inbox=q.inbox)`.

```python
async with bot.session("thread-42", user_id="u1") as s:
    resumed = await s.resume(query="resume the billing migration")
    system_prompt, history = resumed.system, resumed.messages
    await s.append({"role": "user", "content": text}, {"role": "assistant", "content": reply})
    blob = await s.offload(build_log, summary="pytest run 812")
    await s.note(blob["pointer"])
```

`await bot.mentor()` asks the store what the agent's calls are missing (planes
it never uses, with the counts behind each hint) and logs up to three hints.
`await bot.guide()` returns how to use Loom as Markdown (`mentor.guide`), for the
system prompt of an agent with no plugin; `part="reference"` lists every plane.

## Framework adapters

- `loom.integrations.langchain.LoomKnowledgeRetriever(agent=...)` and
  `LoomMemoryRetriever(agent=...)` are LangChain `BaseRetriever`s over
  `knowledge.search` and `memory.search`; install the `[langchain]` extra.
  `invoke` needs a `SyncAgent`, `ainvoke` takes either agent.
- `loom.integrations.llamaindex.LoomRetriever(agent)` is a LlamaIndex
  `BaseRetriever` over `knowledge.search`, and `LoomMemoryBlock(agent=...)` a
  `Memory` block that extracts flushed messages with
  `memory.set_from_messages` and reads them back with `memory.search`; install
  the `[llamaindex]` extra. `retrieve` needs a `SyncAgent`, and so does the
  block when `Memory` is used through `get` / `put` or with `flush`;
  `aflush(memory)` hands what is left in the window to the `Memory`'s blocks
  and archives it.
- `loom.integrations.haystack.LoomDocumentStore(org, namespace, ...)` stores native
  Haystack documents in Loom knowledge; `LoomRetriever(store)` is a retrieval
  component. Install with `pip install "clickhouse-loom[haystack]"`. Needs a running
  Loom server with indexing and search providers configured; those providers may
  cost money. The range, and the fact that `count_documents` and `filter_documents`
  read the whole store while retrieval is capped at 100 chunk candidates, are in
  [Haystack](../features/integrations/frameworks.md#haystack).
- `loom.integrations.dspy.LoomKnowledgeRetriever(agent)` and
  `LoomMemoryRetriever(agent, user_id=...)` are DSPy retrievers over
  `knowledge.search` and `memory.search`: calling one returns a `dspy.Prediction`
  with `passages`, `sources`, `scores` and `metadata`, and `as_tool()` hands the
  search to `dspy.ReAct`; install the `[dspy]` extra. A call needs a `SyncAgent`,
  `acall` takes either agent.
- `loom.integrations.openai_agents.loom_tools(agent, user_id=...)` returns
  `AgentTools` as OpenAI Agents SDK `FunctionTool`s, and
  `LoomSession(agent, session_id, user_id=...)` is its `Session`, the history kept as
  episodic memories; install the `[openai-agents]` extra.
- `loom.integrations.crewai.LoomCrewMemory(agent=...)` is a CrewAI `Memory`
  over a `SyncAgent`: `recall` is `memory.search`, a task's output goes to
  `memory.set_from_messages`; install the `[crewai]` extra.
- `loom.integrations.autogen.LoomMemory(agent, user_id=...)` implements
  AutoGen's `Memory` protocol over `memory.set` and `memory.search`; install
  the `[autogen]` extra.
- `loom.integrations.ag2.LoomRecallPolicy(agent, user_id=...)` is an AG2
  assembly policy that adds the memories `memory.search` finds for the latest
  user message to the prompt, and `loom_tools(agent, user_id=...)` returns
  `AgentTools` as AG2 tools; install the `[ag2]` extra.
- `loom.integrations.agent_framework.LoomContextProvider(agent, user_id=...)` is a
  Microsoft Agent Framework `ContextProvider`: before each run it adds the
  `memory.search` matches of the user's input to the instructions, and after the run
  it sends the turn to `memory.set_from_messages`; install the `[agent-framework]`
  extra.
- `loom.integrations.claude_memory.AsyncLoomMemoryTool(agent, store=...)` and
  `LoomMemoryTool(sync_agent, store=...)` run the Claude API memory tool's commands
  against Loom documents (`knowledge.get`, `knowledge.upsert`, `knowledge.list`,
  `knowledge.bulk_delete`); install the `[claude-memory]` extra.
- `loom.integrations.google_adk.LoomMemoryService(agent, app_name=...)` is a
  Google ADK `BaseMemoryService` for one ADK app: a saved session or turn goes
  to `memory.set_from_messages`, `add_memory` is `memory.set`, `search_memory`
  uses `memory.search` scoped to the ADK user, then fills remaining slots with
  up to 100 shared namespace documents from `knowledge.search`; `delete_memory`
  calls `memory.delete_version` for the exact writer and version carried in the
  search entry id. Install the
  `[google-adk]` extra.
- `loom.integrations.agno.LoomMemoryDb(sync_agent, user_id=...)` implements Agno
  `BaseDb` user-memory methods over episodic Loom rows; install the `[agno]` extra.
- `loom.integrations.pydantic_ai.loom_toolset(agent, user_id=...)` returns
  `AgentTools` as a Pydantic AI `FunctionToolset`; install the `[pydantic-ai]`
  extra.
- `loom.integrations.langgraph.LoomStore(agent, tags=...)` is a LangGraph
  `BaseStore`: `put` is `memory.set`, `search(query=...)` ranks with
  `memory.search` and reads values with `memory.bulk_get`, and namespace tuples
  become key prefixes and tags. Async graphs use `aput` / `aget` / `asearch` /
  `abatch`; the sync methods run on a loop the store owns, which `store.close()`
  shuts down with the agent.
- `loom.integrations.strands.LoomMemoryStore(agent, tags=...)` implements the
  Strands Agents memory-store protocol (`add` / `search`); `search` returns
  nothing when Loom abstains, and leaves out memories below the floor, unless
  `honour_abstain=False`.
- `loom.integrations.pipecat.LoomMemoryService(agent, user_id=...)` is a Pipecat
  memory service: its recall processor adds the `memory.search` matches of the
  turn's user text to the shared `LLMContext`, and its capture processor sends
  the completed turn to `memory.set_from_messages`; install the `[pipecat]`
  extra.

The LangGraph and Strands adapters import without their framework installed. See
[Frameworks](../features/integrations/frameworks.md).

## Errors

Every error subclasses `loom.errors.LoomError` and carries `.code` (the
server's `detail.code`), `.status`, `.request_id` and `.detail` (the server's
whole `detail` object: a 422's `errors`, a `SCHEMA_PENDING`'s `table` and
`migration`). The class follows `detail.code`, else the HTTP status when the
body has no code (`loom.errors.from_response`); a 429 is always `RateLimited`
and a 5xx always a `BackendUnavailable`.

`.category` (an `ErrorCategory`, one of six names) and `.retryable` read the server's
`detail` ([the error envelope](./errors.md#the-error-envelope-over-http)). For an error
whose body has neither, or one the SDK raised itself:

- a connection the server never saw (code `NETWORK`) is `dependency` and retryable;
- a call that may have run (a response that was cut off, a write that broke off, or one
  that did not arrive in time) is `dependency` and retryable only on an idempotent op;
- a request that could not be sent (code `NETWORK`) is not retryable on any op: `input`
  for one httpx will not send (an invalid header), `dependency` for a proxy refusal;
- a 2xx whose body is not a JSON object (`INVALID_RESPONSE`) is `internal`;
- a 2xx answer that did not apply a field the call sent (`NotAppliedError`) is
  `dependency`, retryable only when the call stored nothing: another replica may know the
  field, but a write was already made without it;
- a `base_url` that is not an http(s) URL with a host is refused when the transport is
  built, with an `input` `LoomError`, not retryable;
- an error raised before sending is `dependency` and retryable when a service the SDK
  needed first was down (an identity provider, a secret store; a sign-in answered 429 is
  `capacity`), `auth` when the caller is not signed in, else `input`;
- a code the SDK never retries is `configuration` (a 503 an operator must fix, as the
  [errors reference](./errors.md) classes it), `internal` (`MODEL_CALL_UNATTRIBUTED`) or
  `dependency` (`PUBLICATION_PENDING`: the write is committed and its rows follow), not
  retryable;
- a 5xx on an op that is not idempotent is not retryable, since the call may have written,
  unless its code proves the handler never ran (`AUTH_UNAVAILABLE`). This is stricter than
  the server, which also keeps a refusal it makes before dispatch retryable
  (`CONFIG_DRIFT`, `MODEL_CHANGE_IN_PROGRESS`, an `OVERLOADED` from the auth gate): a body
  without the fields does not say where it came from;
- any other code is classed by its HTTP status alone, so one the server lists with its own
  class (the [error codes](./errors.md#error-codes) say which) can read differently there.

`knowledge.wait_for_ingest` running out raises the built-in `TimeoutError`, not a
`LoomError`, so it has neither field.

| Class                  | Code(s)                                                       | Notes                                                                                                                                        |
| ---------------------- | ------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| `ValidationError`      | `VALIDATION_FAILED`; status 400, 422                          |                                                                                                                                              |
| `AuthInvalid`          | `AUTH_INVALID`; status 401                                    |                                                                                                                                              |
| `AuthInsufficient`     | `AUTH_INSUFFICIENT`; status 403                               |                                                                                                                                              |
| `NotFound`             | `RESOURCE_NOT_FOUND`; status 404                              |                                                                                                                                              |
| `PreconditionFailed`   | `PRECONDITION_FAILED`; status 409, 412 without a known code   | `.current_sha256`: a write retries with it; empty for a `high` row, read by key; `memory.verify` and a definition approval read again first  |
| `IdempotentConflict`   | `IDEMPOTENT_CONFLICT`                                         |                                                                                                                                              |
| `WrongCell`            | `WRONG_CELL`                                                  | subclass of `PreconditionFailed`; `.org` and `.cell` (the org's cell, or ''): look its host up with the router's `GET /cells/lookup`         |
| `Locked`               | `LOCKED`; status 423                                          | nothing stored; `.reason`, `.repo`, `.repo_path` name a mirrored document's file to edit and commit, `.refused_action` a locked memory's act |
| `BackendUnavailable`   | `BACKEND_UNAVAILABLE`, any 5xx, and `NETWORK` (no response)   | `cannot reach <base_url>: …`, `no response from <base_url>: …` (a write that broke off, a timeout), or `response from <base_url> cut off: …` |
| `RateLimited`          | `RATE_LIMITED`; status 429                                    | subclass of `BackendUnavailable`; `.retry_after_s`                                                                                           |
| `Overloaded`           | `OVERLOADED`                                                  | subclass of `BackendUnavailable`; `.retry_after_s`                                                                                           |
| `BackendTimeout`       | `BACKEND_TIMEOUT`                                             | subclass of `BackendUnavailable`                                                                                                             |
| `SchemaPending`        | `SCHEMA_PENDING`                                              | subclass of `BackendUnavailable`                                                                                                             |
| `IdempotentInProgress` | `IDEMPOTENT_IN_PROGRESS`                                      | subclass of `BackendUnavailable`; `.retry_after_s`; retried by the transport                                                                 |
| `LoomError`            | any other code on any other status, and `OVERRIDE_NOT_STORED` | match on `.code`; a 409 `PINNED_CONFLICT` is a `PreconditionFailed`                                                                          |
| `LoomError`            | `INVALID_RESPONSE`                                            | a 2xx body that is not a JSON object                                                                                                         |
| `NotAppliedError`      | `NOT_APPLIED`                                                 | a 2xx answer that shows a field the call sent was not applied; `.fields` (`.field` the first), `.stored`; retryable only when nothing stored |
| `OlderReplicaError`    | `GUARD_NOT_APPLIED`                                           | subclass of `NotAppliedError`; a write sent `expected_revision` and was stored without the check: read the document back                     |

A model call the inference gateway refused for its identity raises `AuthInsufficient`
with code `MODEL_CALL_REFUSED` (403, never retried). One it asked to wait raises
`BackendUnavailable` with code `MODEL_CALL_DEFERRED`, which has no `.retry_after_s`: the
wait is in `.detail["retry_after_s"]` and the `Retry-After` header, which the transport's
retries of an idempotent op honour.

Only `PRECONDITION_FAILED` carries `.current_sha256`. The other 409s that land in
`PreconditionFailed` (`PINNED_CONFLICT`, `GRANT_WOULD_DOWNGRADE`, `READS_LLM_FREE`)
are not fixed by resending; match on `.code`.

`loom` re-exports `LoomError`, `ValidationError`, `AuthInvalid`,
`AuthInsufficient`, `NotFound`, `PreconditionFailed`, `IdempotentConflict`, `WrongCell`,
`Locked`, `BackendUnavailable`, `RateLimited`, `PastTimeNotAnswered`, `NotAppliedError` and
`OlderReplicaError`, with the two codes
`NETWORK_ERROR_CODE` and `INVALID_RESPONSE_CODE`; `Overloaded`,
`BackendTimeout`, `SchemaPending` and `IdempotentInProgress` import from `loom.errors`. What each server
code means and what to do about it is in the [errors reference](./errors.md).

```python
from loom import PreconditionFailed, RateLimited

try:
    await bot.memory.set("deploy_window", new_value, if_match_sha256=seen_sha)
except PreconditionFailed as e:
    print("changed under us; live hash", e.current_sha256)
except RateLimited as e:
    print("retry in", e.retry_after_s)
```

## Retries and logging

The retry policy is one frozen dataclass, `RetryPolicy`, set on the Agent and
overridable per call with a `RetryPolicy` or a dict of its fields; every field
is validated and named when wrong. Defaults: 3 attempts; 0.1 s backoff doubling
to 5 s with jitter; 408 and 5xx retried for registry-idempotent ops (any other
op only on a 408 or a 503 `AUTH_UNAVAILABLE`, which the server answers before
running it), except an answer the server classes `configuration`, which only an
operator's fix ends; connection errors retried; a call that may have run (timed
out, cut off or broken off) retried only for idempotent ops that are not
read-only (`retry_timeouts="idempotent"`), since the server deduplicates their
`Idempotency-Key` (a timed-out `memory.ask` is not run twice); a `Retry-After`
on a retried status honoured up to 60 s. A 429 is paced, not retried.

```python
from loom import Agent, RetryPolicy

bot = Agent("acme", "support", "bot", retry=RetryPolicy(max_attempts=5, total_backoff_budget_s=30))
await bot.call("memory.get", memory_key="k", retry={"max_attempts": 1})  # this call: no retries
```

The SDK logs through the stdlib logger `loom` (a `NullHandler` by default): one
line per completed call at INFO, retries and rate-limit waits at WARNING, the
final failure at ERROR, request headers at DEBUG. `LOOM_LOG_LEVEL` (a stdlib
level name, or `off`) sets the logger's level when your application has not.
Every request carries `X-Request-Id` (the server echoes it; a `request_id` that is not
1 to 64 letters, digits, `.`, `_` or `-` is replaced by a generated one before sending,
with a WARNING; every error
carries it as `.request_id`), `Idempotency-Key`, `User-Agent` and `X-Loom-SDK`
(`loom-py/<version>`), `X-Loom-Runtime` and `X-Loom-Retry-Count`.

## The generated op table

`sdk/python/loom/ops.py` is generated from `server.operations.registry.ALL_OPERATIONS` by
`python scripts/codegen/sdk_py_gen.py`; CI runs it with `--check`, so a server
change that alters an op cannot merge without regenerating it. A new op is then
callable by name and as `agent.client.<group>.<method>(body)` (generated by
`python scripts/codegen/sdk_py_client_gen.py` into `sdk/python/loom/client.py`,
the same ops at the same names as the TypeScript `LoomClient`) with no other
SDK change; a method on the hand-written group clients is added only when an
idiomatic signature earns it. The package README,
[`sdk/python/README.md`](../../sdk/python/README.md), is what ships to the
package index. See [Code generation](../development/code-generation.md).

## Versioning

The SDK's version is the product release version; the server does not gate on
it. An older SDK keeps working against a newer server, and a newer SDK works for
every op and field the older server serves: guard newer ones with `probe` or
`capabilities()` rather than on version numbers. See
[Client and server versions](./http-api.md#client-and-server-versions). Each release's changes are in
its [GitHub Release](https://github.com/ClickHouse/loom/releases) notes.

## Examples

- [`sdk/python/examples/agent_memory.py`](../../sdk/python/examples/agent_memory.py):
  probe → remember → recall → ask with citations → outcome → typed errors.
- [`sdk/python/examples/document_search.py`](../../sdk/python/examples/document_search.py):
  add two documents → search with citations → abstain on an off-topic question → delete.
- [`sdk/python/examples/support_agent_memory.py`](../../sdk/python/examples/support_agent_memory.py):
  two customers kept apart → revise a fact → erase one customer and check it is gone.
- [`sdk/python/examples/audience_scoped_retrieval.py`](../../sdk/python/examples/audience_scoped_retrieval.py):
  one person asks in private and in a shared conversation → the shared reply reads only
  what its readers may see → scope expansion refused → nothing after a revoke.
- [`examples/`](../../examples/): `claude_agent_loop.py` (needs an Anthropic
  key), `ledger_run.py`, `log_conversation.py`, `onboarding_walkthrough.py`.

## Related

- [TypeScript SDK](./typescript-sdk.md): the same surface in TypeScript.
- [HTTP API](./http-api.md) and [Operations reference](./operations.md).
- [Agent integration](../guides/agent-integration.md): wiring an agent loop end to end.
- [Headless bots](../guides/headless-bots.md).
