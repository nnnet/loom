# Agent-use telemetry

A code read op writes a row per call to `loom.code_search_trace`, and `code.outcome` writes
one to `loom.code_search_outcome`. `code.hook_events` takes what a coding agent's code
hook decided about each local read or search it checked, and writes a row per event to
`loom.code_hook_events`. Each row records who made the call: the session, the client,
the principal of the token and, on a trace row, whether an agent's tool or a hook called.
This page explains how the server derives each value, what the three tables hold, how
query text is stored, how the adoption report (`code.agent_use`) reads outcomes from the
rows, how a session's timeline (`code.session_timeline`) orders them, whom each read shows
them to, how an erasure reaches the rows, and what a rolling upgrade changes.

## Identity on a code call

`code_call_identity` (`server/code/app/call_identity.py`) reads the identity of the current
call from the request: the invocation values the transport bound from the request's
headers or its MCP `_meta.loom` (`server/observability/invocation.py`), the token, and the
consumer. It reads context variables only, so the trace writer calls it on the request path
and builds the row before its deferred insert. Each field takes the first rule that holds.

| Field        | Rule, first match wins                                                                                                                                                                                                                                                                                                                                                |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `session_id` | the conversation id the request declared (`X-Loom-Conversation-Id`, or `conversation_id` in `_meta.loom`); else `-`, which means unattributed                                                                                                                                                                                                                         |
| `client`     | the declared client (`X-Loom-Client`, or `client` in `_meta.loom`) when it is one of `CLIENT_IDS` in any letter case (`server/code/domain/clients.py`), stored lower-case; else `unknown` for a call a hook made (`X-Loom-Call-Origin: hook`) that names no client; else `mcp` for an MCP call; else `dashboard` for the dashboard's consumer (`loom-ui`); else `sdk` |
| `actor`      | the token's principal as `kind:subject`, case-folded (`label_actor` in `server/memory/app/provenance.py`); `-` with no token. Never read from the body                                                                                                                                                                                                                |
| `origin`     | the declared origin, `tool` or `hook`; `worker` for the server's own worker passes, which no caller can declare; else `unknown`                                                                                                                                                                                                                                       |

The client ids are `claude-code`, `codex`, `cursor`, `copilot`, `gemini`, `opencode`,
`mcp` (another MCP client), `sdk` (an SDK or a plain HTTP caller), `dashboard` and
`unknown` (a hook too old to name its client). A declared value outside the ids does not
name a client, and the rules after it decide. A declared id that does not match the
identifier rule (at most 128 ASCII letters, digits, `_`, `.`, `:` or `-`) is dropped by
the transport before it binds, so `session_id` is that rule's value or `-`.

The declared values are the caller's word. They grant no permission and choose no tenant:
a caller can label its own calls with any conversation or client, but not with another
principal, because `actor` comes from the token. The call's span carries the declared
conversation id as `gen_ai.conversation.id` and the declared client, as sent, as
`loom.call.client`; the client the rules above derive is on the row only
([monitoring](../operations/monitoring.md)).

A client that sends no conversation id leaves its calls unattributed: they keep their
client and actor and have `session_id = '-'`. Loom never guesses a session.

## Tables

The identity columns of `loom.code_search_trace`, after the columns that describe the
answer:

| Column       | Type                     | Default |
| ------------ | ------------------------ | ------- |
| `session_id` | `String`                 | `'-'`   |
| `client`     | `LowCardinality(String)` | `''`    |
| `actor`      | `LowCardinality(String)` | `''`    |
| `origin`     | `LowCardinality(String)` | `''`    |

`session_bloom_idx` and `actor_bloom_idx` are bloom-filter skip indexes on `session_id`
and `actor`, for a read of one session's calls and a read of a caller's own calls by
`actor`. They cover the parts written after the migration; older parts age out under the
table's 180-day TTL. The user erasure's predicate, `(user_id OR actor)`, reads the org's
rows whole: `user_id` has no index, and a skip index drops a granule from a disjunction
only when every arm is false in it.

`loom.code_search_outcome` holds the identity tuple the request named, `agent` (default
`'-'`) and `user_id` (default `'-'`), and the session, client and actor of the call, with
the same types and defaults as on a trace row. An outcome row has no `origin`.

A build that predates these columns names the columns it inserts, so its rows take the
defaults: no session, no client, no actor
([rolling upgrades](rolling-upgrades.md#the-rules), rule 229).

`loom.code_hook_events` holds one row per local read or search a code hook checked: the
identity tuple, the session, client and actor, the event's id and time (`ts`, in
milliseconds), the tool, a repository-relative path and line span, the search pattern,
the decision and its reason, token estimates, the answering op, the commits the answer
was read at, and the follow-up. No column holds file content. It is a
ReplacingMergeTree ordered by `(org, namespace, ts, session_id, event_id)`, partitioned
by the month of `ts` and kept 180 days. Its `session_bloom_idx` and `actor_bloom_idx`
serve the same reads as on the trace table, and the user erasure reads the org's rows
whole there too.

## Hook events

`code.hook_events` (`server/code/app/hook_events.py`) takes a batch of up to 200 events
of one session. A body of the wrong shape (more than 200 events, an event that is not an
object, a session id outside the identifier rule) is refused with a 422. Each event is
then checked on its own (`validate_batch` in `server/code/domain/hook_events.py`) and
dropped with a reason the reply counts: `invalid` (a field outside its rule, a path that
is not repository-relative, a repeated id, a follow-up that names no target or two),
`unknown_reason` (a reason outside the decision's closed set), `stale_ts` (older than 30
days) or `future_ts` (more than 10 minutes ahead). With
`LOOM_CODE_TRACE_LOG_ENABLED=false` every event is dropped as `log_off`.

The identity comes from `code_call_identity` as on a trace row, with two differences: the
body's `session_id` is the session, and the body's `client`, when it names a hook client
in any letter case, is the client. A row's client is a hook client or `unknown`, never
`sdk`, `mcp` or `dashboard`. `actor` is the token's principal, never a body field.

The kept events go in one insert that waits for the write (`insert_hook_events` in
`server/code/store/index/agent_use.py`), so a reply means the rows are stored, and a
failed insert answers 5xx and the hook keeps its events. The insert carries an
`insert_deduplication_token` computed from the org, namespace, session and the events'
ids and times (`batch_token`), so a batch posted again after a lost reply is dropped
while it is among the table's last 1,000 inserts; past that, the copies share their key
and merge into one row, and a read with `FINAL` sees one. The copies differ only in
`ingested_at`. The counter `loom.code.hook_events` counts stored events by decision and
dropped ones by reason ([telemetry](../features/observability/telemetry.md)).

## Query text and redaction

A trace row stores the first 2,000 characters of the query the op was sent and the
answer-changing arguments (`args_json`), as given, on every namespace that is not
restricted. A restricted namespace's row stores the query's digest (`digest_text` in
`server/identity/app/restricted_access.py`), no returned path and no path prefix, reduces
path-shaped arguments to their count, and sets `redacted = 1`. No capture-consent setting
changes what is stored: the retrieval-pair export (`loom code export-pairs`) reads the
stored query text, and `code.outcome` the stored arguments of the answer it names
(`server/code/app/outcome.py`).

The identity columns hold no content: an id, a client id, a principal and an origin. A
restricted row keeps them, so the ledger still says who asked.

The hook removes secrets from a pattern before it posts. On a restricted namespace the
server stores the digests of the path and the pattern and sets `redacted = 1`; elsewhere
it stores the digest of a pattern that still reads as a secret (`reads_high` in
`server/memory/domain/sensitivity.py`).

## Outcomes

`code.agent_use` (`server/code/app/agent_use.py`) decides the outcome of each hook answer
when it reads, from the events and traces of its window
(`server/code/store/index/agent_use.py`). No outcome is stored, so a change to a rule
needs no backfill. An answer's outcome is the strongest follow-up it has, in the order of
the `follow` enum's values: `re_ran` over `worked_around` over `followed` over `none`.

- **Hook-followed.** The hook stamps a later event of the same session with the answer's
  id (`follows_event`) and the follow-up's kind, and only within 10 minutes of the
  answer.
- **Server-followed.** An answer that names the op the agent should call instead
  (`answer_tool`, one of `ANSWER_OPS` in `server/code/domain/hook_events.py`) is
  `followed` when the same session calls that op, not through a hook or a worker, within
  600 seconds (`OUTCOME_WINDOW_S` in `server/code/domain/agent_use.py`), the hook's own
  window. A trace's time is whole seconds, so the answer's time is cut to its second
  first. `followed` is the lowest level, so the server never hides a follow-up the hook
  stamped.
- **MCP answers.** A local read that follows up an MCP answer names the answer's trace
  (`follows_trace`): `followed` when the agent read a path it returned, `fell_back` when
  it ran a grep after the index abstained. The report counts them under `mcp`, at the
  namespace, client and week of the first follow-up; the answer's trace row is not read.
  A hook answer's follow-up is never read as `fell_back`.

`code.session_timeline` applies the same rules to one session's rows in Python
(`server/code/domain/session_timeline.py`), on the steps it shows: a hook answer takes its
strongest follow-up event, at least `followed` when the agent itself called the named op
from the answer's second to 600 seconds after it, and a code call that is not a hook's
lookup takes the strongest follow-up naming its trace, `followed` or `fell_back`.

**Net tokens saved.** Per answer: the local result it replaced (`tokens`), less the
answer's size (`answer_tokens`) and the tokens of the reads that followed it up
(`followed` and `worked_around`), floored at 0. An answer the agent re-ran or worked
around brought the whole local result in anyway, so it costs its own size. A grep
answer counts 0, since the size of a grep's local output is unknown. The floor applies
per answer in the statement, and `net_saved_group` adds the groups of answers that share
a tool and an outcome. A client whose refusals are not verified to reach the model
(`refusal_verified` false in `HOOK_CLIENTS`, and `unknown`) gets no figure, "not
measured": its agent may have read the file anyway. Token counts are the server's
character-rate estimates (`TOKENIZER_NOTE`), which the answer's `method` states.

**Checked calls.** `checked` counts every decision but `observed` with reason
`tool_follow`, a call of the op an answer named: it feeds outcomes and is no read the
hook checked (`is_checked`).

**Direct calls.** The agent's own code calls are the trace rows that are not a hook's
lookup or a worker's pass (`origin`), not a refused call (`route = 'validation_failed'`)
and not a benchmark (a `consumer` holding `bench`). A row from before calls named their
client (`client = ''`) is not counted. The `shunt_hit` and `shunt_pass` outcome rows of
older plugins name no client: they are counted apart, as `client_unknown_events`, and
only in a report that counts the `unknown` client.

**Cost.** The statements run at once, each on at most 4 threads, inside what is left of
the op's latency budget, 3 seconds unless an operator changes it (`report_reads`), and
one that fails stops the others before its error is answered. A statement past the budget
answers 422 `SCOPE_TOO_LARGE` (`ScopeTooLargeError`) that names how to narrow the report,
never a partial one. It is a 4xx, not a retryable 503, because the same scope runs out of
time again: a client that resent it would run every statement again before the caller saw
the advice. The reads that count hook events use `FINAL`, so a batch stored twice counts
once, with the settings that keep the skip indexes and PREWHERE under it. A report is
cached for 60 seconds per caller, scope and minute, unless a read degraded.

## Visibility

- Every statement is scoped to the caller's readable code namespaces of the org
  (`code_reach` in `server/code/app/reach.py`), the ones `code.repos` lists as readable.
  A namespace the caller cannot read, or that is no code namespace, gives an empty report
  (`no_readable_repositories`), never a 403, so the answer does not confirm it exists. A
  repository group passes `groups.authorize`, which refuses a group with a member the
  caller cannot read.
- Aggregates (rows, totals, notes) are visible to every reader of the scope's
  namespaces. The answer holds no session id and no actor. `top_paths` lists answered
  paths, never a restricted namespace's: its rows hold digests and `redacted = 1`.
- `sessions_visible` says whose sessions the scope shows the caller: `all` when the
  caller holds admin on every namespace `code.agent_sessions` lists for it, past the
  report's 50 repositories too, so the two ops never disagree; else `own`, the rows whose
  `actor` is one of the caller's folded spellings (`own_actor_spellings` in
  `server/code/app/call_identity.py`). When those spellings cannot be read, the report
  keeps its aggregates and notes the degradation `identity/own_actor_spellings_unread`;
  it never widens to `all`. The report reads the caller's own rows, and notes
  `no_own_sessions` when it finds none, only when the caller is not admin on every
  namespace it shows: past the 50 repositories, `own` can go to a maintainer of all 50.
- The org-wide form ranks the caller's repositories by events, then calls, and reports
  the 50 most active, within 10 million rows scanned and 1,000 namespaces; the
  `repositories_truncated` note counts the rest. The ceiling is what the report reads
  inside its budget: with the statements running at once, a scope of 10 million hook
  events and traces reports in about 2 seconds, and one of 15 million reaches 3.
- `code.agent_sessions` names sessions and actors, so its statement carries the
  visibility predicate `(namespace IN admin_ns OR actor IN own)`: every row on a
  namespace of the scope the caller is admin on, and elsewhere only rows whose actor is
  one of the caller's spellings. The predicate is SQL, never a filter applied to a wider
  read in Python. With no admin namespace and no spelling it runs no statement and
  answers `no_own_sessions`, decided by the caller's roles, never by the rows. A failed
  spelling read is not caught here: `subject_aliases` (`server/auth/aliases.py`) already
  narrows it to the subject, so a raise is a fault and answers 5xx. The list keeps every
  active repository of the scope (no 50-repository bound), within the same scan and
  namespace bounds, and an answer they cut notes `code_index/agent_use_rows_capped`.
- Its cursor holds a position, the end of page 1's window and a SHA-256 of the filters,
  never a scope (`server/code/domain/agent_use_cursor.py`, in the envelope
  `server/core/cursor_envelope.py` that `knowledge.search` also uses): visibility is
  worked out from the token on every page, so a forged position reads nothing the caller
  could not. A cursor of other filters, of another version or that cannot be read is
  refused with its own 422 code.
- A hook event or code call with no session (`session_id = '-'`) is in no listed session
  and in no session count of the report.
- `code.session_timeline` (`server/code/app/session_timeline.py`) reads one session
  across the caller's readable code namespaces. It first finds the namespaces the session
  has rows on, among the readable ones (org-wide past 1,000 of them, then intersected),
  and every statement that returns rows carries the same predicate as the session list.
  A session the caller sees no row of answers `no_such_session`, as does a run whose
  rows name no session on a namespace the caller reads (`authz.row_in_scope`): the
  answer is the same whether the run is missing or not the caller's, and names no
  session. Query text is chosen in SQL by the same predicate (`_CALL_COLUMNS`), so the
  text of a call the caller may not read never leaves ClickHouse.
- The timeline's lane holds the calls of the session's person that named no session
  (`session_id = '-'`) in the session's time span: for the caller's own session, the
  caller's calls on any namespace it reads; for another person's, that person's calls on
  the namespaces the caller maintains. The lane is never merged into the steps: an
  unattributed call may belong to another session of the same person.
- The timeline merges the two tables at the second, code calls first, then events by
  their id, whose first 12 hex digits are the event's milliseconds, and keeps the first
  5,000 steps. The whole answer is cached for 30 seconds per caller, reach, session and
  window, unless a read degraded, and its cursor is an offset into it bound to the
  filters and to page 1's window. The order is the same for the same rows, so a timeline
  rebuilt over the same rows pages at the same steps. The window bounds rows by `ts`,
  though, and a code hook posts its events in batches, so a timeline rebuilt after the
  cache entry expired can hold events stored since page 1 and repeat or skip a step at a
  page edge. Bounding by `ingested_at` would not fix it: copies of a re-posted event
  differ in `ingested_at`, and `FINAL` keeps the last one.

## Erasure

The three tables are covered by the census (`server/erasure/store/census.py`) and by one
saga step in the `namespace` and `user_id` scopes, `code_search_trace.delete`
(`server/erasure/store/steps_ledgers.py`). A `session` erasure leaves them.

- A `namespace` erasure deletes every trace, outcome and hook-event row of the namespace.
- A `user_id` erasure deletes the rows filed under the user id and the rows made with a
  token of the user: `CODE_CALLER` in `server/erasure/store/predicates.py`,
  `(user_id = {uid} OR actor IN {label_actors})`. `label_actors` spells each of the user's
  spellings (`folded_spellings`, every spelling the directory ties to the user) as a
  person, as an end user and as a service account, case-folded as `label_actor` stamps
  them. Most code calls name no user id, so the `actor` match is what reaches the calls a
  person made through a coding agent.
- The step deletes every matching row it finds. The census counts the matching rows up to
  the second the erasure was recorded in, so a call the user makes while the saga runs
  does not fail it, as for [read receipts](read-receipts.md#erasure): trace and outcome
  rows by their `ts` (`CODE_CALLER_UP_TO`), hook events by when the server stored them,
  `ingested_at` (`HOOK_CALLER_UP_TO`), since an event's `ts` is the hook's clock and a
  hook can post an event it judged before the erasure after it.
- The trace and outcome tables are plain MergeTree tables with no projection, deleted
  with `ALTER TABLE … DELETE`.
- `loom.code_hook_events` is deleted with a lightweight `DELETE FROM`
  (`LIGHTWEIGHT_PURGE_TABLES` in `server/erasure/store/mutations.py`). One user's events sit
  in every monthly part, so a mutation would rewrite most of the table; the lightweight
  delete writes a row mask, the rows leave every read at once, and the bytes leave at the
  part's next merge or when the compaction pass applies the mask. The table has no
  projection, which a lightweight delete would refuse.

A row an older build wrote has `actor = ''` and is reached by its `user_id` or by its
namespace only. An erasure the older build runs deletes trace rows by `user_id` alone
and leaves outcome rows; [rolling upgrades](rolling-upgrades.md#the-rules) rule 229 says
when to file such an erasure again.

## Rolling upgrade

- A build that predates the identity columns inserts trace and outcome rows with their
  defaults, which read as unattributed calls with no client and no actor (rule 229).
- A build that predates `code.hook_events` answers it with the unknown-op error and
  stores nothing; a batch it refused is stored only when its caller posts it again to
  a newer replica.
- Its `code_index.purge` step finds `loom.code_hook_events` in `system.columns` and
  deletes a namespace's rows with `ALTER TABLE … DELETE`, so a namespace erasure or
  retire it runs covers the table. Its `user_id` erasure leaves the user's hook events
  and still records `completed`; rule 235 says when to file such an erasure again.
- A replica that runs the new code before its boot migration answers `code.hook_events`
  with a 5xx, as for any failed insert.

## Invariants

- `actor` comes from the token, never from a request body.
- A trace or outcome write never fails the op it describes: the insert is fire-and-forget
  and a failure is logged at debug.
- A hook-event write is the op: the reply comes after the insert, and a failed insert
  fails the call.
- No row of the three tables holds file content.
- Query text is stored as described above whatever the capture settings say; a restricted
  namespace stores its digest.

## Source entry points

- `server/code/app/call_identity.py` (`code_call_identity`, `CallIdentity`)
- `server/code/domain/clients.py` (`CLIENT_IDS`, `ID_RE`)
- `server/code/app/common.py` (`schedule_code_trace`, `TRACE_COLUMNS`,
  `schedule_code_trace_validation_failure`)
- `server/code/app/outcome.py` (`handle_code_outcome`)
- `server/code/app/hook_events.py` (`handle_code_hook_events`, `batch_token`),
  `server/code/domain/hook_events.py` (`validate_batch`, `DECISIONS`, `DROPPED_REASONS`),
  `server/code/store/index/agent_use.py` (`hook_event_row`, `insert_hook_events`)
- `server/code/app/agent_use.py` (`handle_code_agent_use`, `handle_code_agent_sessions`,
  `resolve_scope`, `report_reads`), `server/code/domain/agent_use.py` (`fold`,
  `net_saved_group`, `build_notes`), `server/code/domain/agent_use_cursor.py`
  (`encode_keyset`, `decode_keyset`), `server/code/store/index/agent_use.py`
  (`AgentUseMixin`: the report's statements and `session_list`)
- `server/code/app/session_timeline.py` (`handle_code_session_timeline`),
  `server/code/domain/session_timeline.py` (`merge`, `compare`, `run_window`),
  `server/code/domain/agent_use_cursor.py` (`encode_offset`, `decode_offset`),
  `server/tasks/store/runs.py` (`run_sessions`)
- `server/erasure/store/steps_ledgers.py` (`delete_code_search_trace_by_user`),
  `server/erasure/app/saga_steps.py` (`_step_delete_code_search_trace_by_user`)

## Related

- [Agent use and session timelines](../features/code-index/agent-use.md)
- [Code index architecture](code-index-architecture.md#storage)
- [Retention and erasure](../features/memory/retention-and-erasure.md)
- [Rolling upgrades](rolling-upgrades.md)
- [Monitoring](../operations/monitoring.md)
