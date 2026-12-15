# Runs

A run is one execution of a task, such as "triage issue 1234". `run.begin` opens it and returns a `run_id`; the
agent passes that id on its writes (`memory.set`, `memory.update`, `observe.record`); `run.complete` closes it with
a status, the memories the agent relied on, and optionally a reflection. A body `run_id` on a read (`memory.search`,
`memory.ask`) filters to the run's own rows, so reads are labelled instead: by the `X-Loom-Run-Id` header over HTTP
(`run_scope` in the Python SDK), and by the session's run over MCP, which a run opened there records
([MCP sessions](#mcp-sessions)). A memory that a successful run relied on
ranks higher next time; one that a failed run relied on loses the boost it earned.

While it is active, a run also carries a live state its client reports: the repository
and branch it works on, whether a turn is open, what waits on the person and what it is
doing ([live state](#live-state)). It keeps the checks it ran, such as a test or lint
command and its result, which its client or a CI job reports ([checks](#checks)).

## What a run records

A run row lives in `loom.agent_runs`. Most of what `run.get` shows is derived at read time from the other planes:

| Field                              | Stored or derived | Source                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ---------------------------------- | ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `goal`, `user_request`, `model`, … | stored            | `run.begin`                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `status`, `final_response`         | stored            | `run.complete` (`active` until then, or until [the server closes the run](#a-run-its-client-never-completes))                                                                                                                                                                                                                                                                                                                                                                |
| `memories_used`                    | stored            | `run.complete`: the agent's own statement of what it relied on                                                                                                                                                                                                                                                                                                                                                                                                               |
| `used_versions`                    | stored            | `run.complete`: the version the client named beside each key of `memories_used`, as decimal text; empty when it named none                                                                                                                                                                                                                                                                                                                                                   |
| `grade`, `grade_source`, …         | stored            | `run.grade`, after the run closed                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `memories_written`                 | derived           | rows in `loom.memory` carrying the run's `run_id`                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `recalled`, `recalled_keys`        | derived           | the search trace log under the `run_id`, unioned with `run.complete(recalled_keys)`                                                                                                                                                                                                                                                                                                                                                                                          |
| `observations`                     | derived           | episodic rows from `observe.record` tagged with the `run_id`                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `turns`, `cost_usd`                | derived           | the session's turns in `loom.agent_turn_usage` made while the run was open (written by the Claude Code plugin, or by an agent with `cost.record_turns`)                                                                                                                                                                                                                                                                                                                      |
| `budget_usd`, `budget_seconds`     | stored            | `run.begin` (0 = no budget)                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `requirements`                     | stored            | `run.begin`: what the run must achieve ([change summary and requirements](#change-summary-and-requirements))                                                                                                                                                                                                                                                                                                                                                                 |
| `summary`                          | stored            | `run.complete`, or a session brief saved under the run: what the run did and dropped                                                                                                                                                                                                                                                                                                                                                                                         |
| `decisions`                        | derived           | decision records that carry the run's `run_id` (`decision.record`)                                                                                                                                                                                                                                                                                                                                                                                                           |
| `elapsed_seconds`, `over_budget`   | derived           | from the run's start to its close (or now), on the server's clock, and `cost_usd`, against the budget                                                                                                                                                                                                                                                                                                                                                                        |
| `state`                            | derived           | the run's live state in `loom.run_state`, written by `run.begin` and `run.progress` ([live state](#live-state)), and the state computed from it                                                                                                                                                                                                                                                                                                                              |
| `checks`, `check_runs`             | stored            | `run.progress` and `run.complete`: the checks the run ran, in `loom.run_checks`, read as one summary a check name and the newest 200 ([checks](#checks))                                                                                                                                                                                                                                                                                                                     |
| `intents`, `intents_expired`       | stored            | `run.intent`: the files and symbols the run reported changing, each with its `repo_id`, in the repository of its live state, or in any repository when it has no live state naming one, the most recently reported first ([intents and overlaps](#intents-and-overlaps)), with the rows the code index placed only when you read that repository's code index; `intents_expired` is true for a run begun more than 30 days ago that lists none: any it reported have expired |
| `code`                             | stored            | `run.progress` and `run.complete`: the commits the run made and the pull requests they resolved to, in `loom.code_run_links` ([commits and pull requests](#commits-and-pull-requests))                                                                                                                                                                                                                                                                                       |
| `questions`                        | stored            | `question.ask`: the questions the run asked a person, newest first, the 50 newest, each with its status and, once answered, the answer ([questions](tasks-and-decisions.md#questions)); a question in another namespace's inbox only when you read that namespace; when your grant there cannot be read, it is left out and `degraded` names `identity: question_reads_unverified`                                                                                           |

`recalled` is `-1` when `LOOM_SEARCH_TRACE_LOG_ENABLED` is off and no `recalled_keys` were sent.

Which revision of a memory row or document a read of the run carried is kept apart, in
`loom.read_receipts` under the run's `run_id`, so it can still be told after the item
changes. Not every read writes a receipt
([what gets none](../architecture/read-receipts.md#what-gets-none)): a missing one means
"not recorded", not "not served". `run.reliance` lists a run's receipts beside what its
client reported ([what a run read](#what-a-run-read)), and `run.revision_runs` lists the
revisions of one item that were served, with the reads of each
([what an item's revisions were served to](#what-an-items-revisions-were-served-to));
any other question of the table is answered with SQL
([reading the table](../architecture/read-receipts.md#reading-the-table)). For a run
opened over MCP, its session's reads made while it was open are there under the run's
own id and under its session's run, except those filed under `-` or under another run
the read names ([MCP sessions](#mcp-sessions)); `run.reliance` lists both
([a run opened in an MCP session](#a-run-opened-in-an-mcp-session)).

`metadata` holds the client's key/values beside keys the server writes. One key has a
fixed meaning and is the server's alone: `session_run`, the id of the MCP session's run,
recorded on a `run.begin` over MCP ([MCP sessions](#mcp-sessions)). One a client sends
is dropped. A stored value is read by its form (`mcp-` and 40 hexadecimal digits), which
does not prove that the server wrote it: a build that does not reserve the key stores a
client's value there ([the receipt row](../architecture/read-receipts.md#the-receipt-row)).
The server also writes `role` (from `run.begin`), `recalled_keys` (from `run.complete`),
`retain` (on every close: the mode that close applied, which
[rows written later take](#what-happens-to-the-rows-a-run-wrote))
and `closed_by` (on a close the server makes itself; every close drops the stored one),
and on a session's own run `implicit`, `transport` and `subject`, so a client's value
under one of those names can be replaced.

A coding-agent plugin's close sends `store_writes`, which store the session saved to:
`client` (`claude-code` or `codex`), `loom` (the agent's saves to Loom), `native` (its
edits to Claude Code auto memory or Codex memories) and `harness` (native files new or
changed during the session that no edit of its own agent names), each count an integer
from 0 to 10,000 or `null` where the plugin could not know it
([what Loom counts](../guides/use-loom-with-native-memory.md#what-loom-counts)).
The close keeps that shape, stores an out-of-shape count as `null`, drops counts of
another client, and sets `owner` to the caller's person tag over any the client sent. A
`run.begin` that sends the key stores none, and a close that sends none keeps the stored
counts. `run.get` and `run.list` return them to their owner and to the namespace's
admins; for anyone else, and for counts with no owner, the key is dropped from the
answer. The Runs page adds the native saves to a run's **Wrote** count
(`3 · auto memory 1`) and lists the counts under **Where this run saved** in its replay.
`memory.health`'s `store_writes` sums them over the namespace's runs closed in its
window, with the share of agent saves that went to native memory over the sessions that
counted both.

Metadata is kept to 8,000 characters in two steps. The last `recalled_keys` are dropped
first. If the text is still over, a marker (`_truncated`, `_bytes`) replaces it, which
keeps `implicit` and `subject`, `retain` when it holds a mode, `session_run` when it
has the session-run form, and a coding-agent plugin's off-the-record mark:
`off_record` when it is `true` and `off_record_spans` when it is an integer from 0 to
1,000.

## Budgets

`run.begin` takes an optional `budget_usd` (model spend) and `budget_seconds` (how long the run may take). `run.get`
compares them with `cost_usd` and `elapsed_seconds` and lists the ones the run has gone past in `over_budget`
(`cost`, `time`, or both). Loom does not run the agent, so a budget is a signal for whoever does, never a stop.

A run's spend is its session's turns made while the run was open, by each turn's own time (`turn_at`, from the
transcript), so `budget_usd` needs a `session_id` (a 422 otherwise). It is kept to 6 places, like cost, so the
smallest is $0.000001. Time runs from the run's start to its close on the server's clock, whatever `duration_ms` the
client reported. Set the budget in the run's first `run.begin`.

The first `run.get` in a session that finds an active run over budget also carries the mentor hint
`run_over_budget`, which the plugins hand to the model as advice. A closed run still reports `over_budget` but gets
no hint. Like every mentor hint it is said once per session, and a caller that sends no session (the SDK, plain
HTTP) shares one per namespace and web process, so decide on `over_budget`, not the hint.

Limits:

- **Between prompts only.** The Claude Code plugin posts a prompt's turns when it ends (an agent can post its own
  with `cost.record_turns`), so a cost budget is checked between prompts, and a single headless prompt
  (`claude -p`) shows its spend only after it finishes. Those turns still count when they arrive after the agent's own
  `run.complete`. A call's cost is known only after it returns, so a run can go past `budget_usd` by its last
  turn's cost before anything sees it.
- **The client's clock.** The window compares the client's turn times with the server's run times; a clock minutes
  off misplaces the turns at a run's edges. A turn keeps the time it was sent with, so a re-sent turn stays with
  the run it first fell in. One sent without a time (or with one that does not parse) takes the time its
  `message_id` is recorded with, or now if it is new; a re-send within a fraction of a second of the first may
  still be dated now. `cost.record_turns` answers with `turns_dated_ahead`, the turns it received dated more than
  5 s after the server's clock, so a caller that posts turns itself can see a fast clock; the Claude Code plugin
  posts them without reading the answer.
- **One session, many runs.** Runs open at once in one session see the same turns: a nested run counts toward both,
  and concurrent workers that each want a cost budget need their own sessions.
- **Unpriced models.** A turn whose model the price table does not know costs 0; `run.get` counts those in
  `unpriced_turns`, and they do not count toward `budget_usd`.
- **MCP.** The MCP tools offer only `budget_seconds`, since the model does not know the session id its turns are
  recorded under.
- **Retries.** A re-sent `run.begin` replaces the run's row like any retry: it keeps the session and budget it does
  not restate, a new non-zero budget replaces the old one, and 0 keeps it.
  A new `budget_usd` must be sent with its `session_id` (a 422 otherwise); a new `budget_seconds` needs nothing else.
  A re-sent begin that moves the run to another session drops its cost budget, which was set for the old
  session's turns, keeps its time budget, and says so in its `next`. That is the only way a budget is removed.
  When `run.begin` answered with a different `run_id` than the one sent, re-send that `run_id`, or the same
  `session_id`; otherwise the retry opens a new run.

## Change summary and requirements

A run keeps two short texts beside its goal: what it did and set out to do but dropped
(its change summary), and what its caller asked of it (its requirements). Both are stored
on the run's row as JSON and read back by `run.get`.

**Summary.** `run.complete` takes `summary` as `{"done": "…", "dropped": ["…"]}`: `done`
up to 800 characters, `dropped` up to 5 items of up to 200 characters each. A close that
sends no `summary` keeps the stored one, and a close that sends an empty one clears it.

**A summary from a session brief.** `session.brief_save` takes `run_id`, a field not
listed over MCP, which the MCP session's own run is never stamped into. The save adds
what it added to the brief to that run's summary, in the brief's namespace: its new done
items joined with "; " after those of earlier saves, and its new dead ends after theirs,
until `done` reaches 800 characters and `dropped` 5 items of 200 characters. Only the
save's own additions count, because a brief keyed by project and branch also holds the
work of earlier sessions on that line. As each save adds its own, a session that
compacts and saves once a window gets every window's items. A summary `run.complete`
sent is never changed by a save; a close that sends none keeps the briefs' summary,
which later saves still add to. The fill writes one version above the row it read, and
a close writes above every fill made since it read the row (`run.complete` at the
clock's version, the idle close one second of the nanosecond clock above the row it
read), so a close that lands at the same moment stands with the summary it sent or
kept, and of two saves that land together only one's additions are kept. A run the
caller's token does not reach, a curator pass or request
([ids the server reserves](#ids-the-server-reserves)) and a save that adds no done item
or dead end are left alone. With conversation recording off, an automatic save
(`precompact`, `session_end`, `stop`) stores nothing and fills nothing; a `manual` or
`model` save stores the brief and fills the summary. A fill that fails never fails the
save: the answer lists `session.brief_save: run_summary_failed` in `degraded`.

**Requirements.** `run.begin` takes up to 20 `requirements`, each `{"id": "…", "text": "…"}`:
an `id` of 1 to 40 characters from letters, digits and `._:-`, unique in the run (a
repeated id is refused with 422), and a `text` of up to 300 characters. A `run.begin`
sent again without `requirements` keeps the stored ones, and one with others replaces
them; no call clears them. The field is not listed over MCP: a run's caller sets them,
not the agent it runs.

**Text.** The summary's `done` and `dropped` texts, each requirement's `text` and the
items a brief save adds lose their control characters, and every credential-shaped span
is replaced with `[redacted]`. A text a blacklist pattern of the namespace matches is
stored empty, and a `dropped` item so emptied is left out.

**Reading.** `run.get` answers `summary` (null when the run has none), `requirements` in
the order given, each with `covered`: true when a check naming it passed and no later
check of the same name failed or errored ([checks](#checks)), and `decisions`: the
decisions recorded with the run's `run_id`, newest first, at most 50. A run's decisions
are found through the run-id field of their records, without reading the text of the
namespace's other decision records; a decision read that fails leaves `decisions` empty
and lists `run_get: decisions_failed` in `degraded`.

**Erasure.** The summary and requirements live on the run's row and leave with it. A
`user_id` erasure deletes the runs filed under that user id; a run filed under no user,
as a coding plugin's are, stays with its goal, summary and requirements, and a `session`
erasure deletes no run row. A summary filled from a brief filed under a user, for a run
filed under none, therefore outlives the brief: a `user_id` erasure deletes the brief and
leaves the run. A `namespace` erasure deletes both
([retention and erasure](memory/retention-and-erasure.md#erasure)).

## Before you start

| Capability                                                                   | Needs                                                                                                                                                                                                                                                 | Without it                                                                                                                                                                                                                                                                                                  |
| ---------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Live state of a run                                                          | A Loom token and a client that calls `run.progress`: the Claude Code and Codex plugins, the Python SDK's `run.scope`, or your own calls                                                                                                               | A run that reports none reads `unknown` (`no_live_signal`) whatever its age                                                                                                                                                                                                                                 |
| Radius overlaps and `changed_on_trunk`                                       | The repository in the code index, and a token that reads its code namespace                                                                                                                                                                           | `run.intent` answers same-path and same-symbol overlaps in namespaces you read, none placed by the code index, with `cause: repo_not_indexed`; `run.get` lists no intent the code index placed                                                                                                              |
| Commits and PRs linked to merged pull requests                               | A client that reports `commits` or `pr_number` (the Claude Code and Codex plugins, the Python SDK, a CI job or your own calls) for a run with a repository, and the `code_pr_history` worker (`LOOM_CODE_PR_HISTORY_ENABLED`) syncing that repository | The commits stay `pending` in `run.get`'s `code`, with the cause                                                                                                                                                                                                                                            |
| Runs of a PR by number                                                       | A run that reported the pull request itself, or links the `code_pr_history` worker resolved in a repository whose code index you read                                                                                                                 | `run.active` with `pr_number` does not list the run                                                                                                                                                                                                                                                         |
| Across people: overlaps with a teammate's run in a namespace you do not read | The other run begun with `presence: on`, its repository in the code index, a token that reads the repository's code namespace (admin on it to see who), and `LOOM_RUN_PRESENCE_SCOPE` not `off`                                                       | Only the runs of namespaces you read are answered; any other run is left out and not counted                                                                                                                                                                                                                |
| Across people: a teammate's run in full (goal, summary, decisions, commands) | Read on the namespace the run was recorded in: a shared team namespace (the plugin's namespace setting) or a grant                                                                                                                                    | A maintainer of the repository sees a run linked to its pull requests as presence: its person, client, checks and requirement coverage, with "Details hidden" ([linked-run presence](#linked-run-presence)). Anyone else reads "No run you can read is linked.", the same sentence as when no run is linked |

## Live state

A run begun with `run.begin` has one live-state row in `loom.run_state`. `run.begin`
stores where the run works, `run.progress` reports what it does, and `run.get` answers
both under `state`, with the state computed from them ([states](#states)):

| Field                               | Set by                                              | Holds                                                                                                                                                                                                                                                                                                                                                                                                        |
| ----------------------------------- | --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `repo`                              | `run.begin`, `run.progress`, while the run has none | the repository: `host/owner/name`, a remote URL, `repo:<id>`, the 10-hex id, `owner/name` or a code namespace. Loom stores the 10-hex id a remote names, in the code index or not, and `owner/name`, which `state` answers as `repo`                                                                                                                                                                         |
| `branch`, `head_sha`, `base_commit` | `run.begin`, `run.progress`                         | the branch, the commit the checkout is at and the commit the work started from (hex)                                                                                                                                                                                                                                                                                                                         |
| `task_id`                           | `run.begin`, `run.progress`                         | the task the run works on: a Loom task id or the team's own                                                                                                                                                                                                                                                                                                                                                  |
| `presence`                          | `run.begin`                                         | `on` or `off`, the run's choice of whether people outside its namespace may see that it runs: the stored choice when a begin sends none, and `off` when no begin of the run sent one or the run's metadata says `off_record`. The Python SDK sends `on` unless told otherwise. `on` shows the run's presence, never its goal or replies, to its repository's maintainers ([who sees a run](#who-sees-a-run)) |
| `turn_open`                         | `run.progress`                                      | `true` between a person's prompt and the agent's reply, `false` after it; null for a client that cannot tell when a turn ends                                                                                                                                                                                                                                                                                |
| `waiting`                           | `run.progress`                                      | a prompt waiting on the person: `permission` or `asked_in_session`                                                                                                                                                                                                                                                                                                                                           |
| `doing`, `last_action`              | `run.progress`                                      | what the run is doing now, one sentence, and its last action in a few words                                                                                                                                                                                                                                                                                                                                  |

`state` also carries `client` (the begin's `environment`, else its `consumer`), `actor`
(the principal of its first `run.begin`), when each wait started, when the run first
reported and when it last did anything. `own` beside it is true when the run is the
caller's own: its principal is one of the caller's spellings.

- **Omitted keeps.** A field a `run.progress` call leaves out (or sends as null) keeps its
  stored value, and `""` clears a text or a wait. A `run.begin` that sends a field empty
  keeps the stored one.
- **Whose report counts.** A report is applied on an active run, from the run's own
  person in any of their spellings, or from any writer of the namespace for a service
  run (`process:`). Each field not applied is named in the answer's `skipped` as
  `"<field>: <reason>"`: `run is completed`, `not the run's person`, `older signal`,
  `blacklisted`, `run already has a repository`. `state_recorded` says whether the row
  was written.
- **Order of turns and waits.** A client stamps each `turn_open` or `waiting` value with
  `signal_seq`, a number that grows within the run (milliseconds since the epoch). A
  value older than the stored one is not applied, and the call's other fields still are,
  so a tool report that arrives after the reply's report does not open the turn again.
  Without `signal_seq` the values apply in the order they arrive, and so do two reports
  sent at once before the run's first `signal_seq` is stored: a client sends its first
  turn or wait report alone and waits for its answer, as the Python SDK's run scope does.
- **Text.** `doing` and `last_action` lose their control characters, every
  credential-shaped span is replaced with `[redacted]`, and the text is cut to its limit.
  A text a blacklist pattern of the namespace matches is stored empty. `branch`, `task_id`
  and the repository's `owner/name` are cleaned the same way and never emptied.
- **Repository.** An `owner/name` or a code namespace gets the repository's id, and an
  id gets the code index's `owner/name`, only when the caller may read the repository:
  any other reference is stored as it reads, as one the code index does not hold. Once
  the run has a repository id, a later `run.begin` or `run.progress` keeps it.
- **Retries and closes.** A `run.begin` sent again keeps what the run reported (its turn,
  wait, `doing` and when it first reported) and opens a closed run again. One from a
  writer other than the run's person opens it again and changes none of its live state,
  its `presence` choice included. `run.complete`, and the server's own close of an idle
  run, close the live state with the run: no turn open and nothing waiting.
- **A run begun elsewhere.** A run row with no live state (written by a server that
  predates it) gets one from its first `run.progress`, with `presence` `off` and the
  caller as its person.
- **Rate.** `run.progress` draws its own rate-limit bucket, `run.progress`: 50 reports
  a second for a namespace and 150 for an org by default
  ([rate limits](../reference/http-api.md#rate-limits)).

The `run.begin` fields above are not listed over MCP: a run's caller sets them from its
checkout and its person's choice, not the agent it runs.

A run addressed by `run_id` that the namespace does not hold, that the caller's token
cannot read, or that the server opened itself (an `mcp-` or curator id) answers 404,
"No run you can read has this id".

### How a call names its run

`run.progress` and `run.get` act on the run their `run_id` names. An agent inside a
coding client does not know its run's id, so `run.intent` and
[`question.ask`](tasks-and-decisions.md#questions) take `run_id` as optional and find the
run in this order:

1. The `run_id` the call names, in the call's namespace.
2. Else the run the `X-Loom-Run-Id` header names, when that run is active in the call's
   namespace. The Python SDK's run scope sends the header over HTTP, and an orchestrator
   can send it on the MCP connection of an agent it started under its run. Over MCP the
   header names the run of `run.intent` and `question.ask`, and by its own rule that of a
   `decision.record` that names no run ([MCP sessions](#mcp-sessions)); every other MCP
   call files its reads under the session's run, and a connection to the `assistant`
   toolset names no run with it.
3. Else the call is refused with 422 `RUN_REQUIRED`: pass `run_id`.

The header is a claim, not an address: a header that names a run that is absent, closed
or out of the caller's reach answers `RUN_REQUIRED`, never 404. A `run_id` the call names
answers 404 as above.

### States

`run.get` and [`run.active`](#active-runs) compute the state at read time; it is never
stored. The first row that holds wins:

| State                              | Reason             | When                                                                                        | Since                                           |
| ---------------------------------- | ------------------ | ------------------------------------------------------------------------------------------- | ----------------------------------------------- |
| `completed`, `failed`, `cancelled` | the same word      | the run row is closed                                                                       | the close                                       |
| `waiting_on_person`                | `question`         | the run has an open question ([questions](tasks-and-decisions.md#questions))                | its oldest open question                        |
| `waiting_on_person`                | `task_blocked`     | the Loom task the run's `task_id` names is blocked on a person                              | that task's last change                         |
| `waiting_on_person`                | `permission`       | `waiting` is `permission`                                                                   | when the wait started                           |
| `waiting_on_person`                | `asked_in_session` | `waiting` is `asked_in_session`                                                             | when the wait started                           |
| `unknown`                          | `no_live_signal`   | the run's client has reported no live state                                                 | the run's start                                 |
| `stuck`                            | `repeated_failure` | the last `LOOM_RUN_STUCK_FAIL_STREAK` results (3) of one check name failed or errored       | that streak's first failure                     |
| `waiting_on_person`                | `turn_ended`       | `turn_open` is false: the agent replied                                                     | the reply                                       |
| `stuck`                            | `idle`             | `turn_open` is true and nothing was reported for `LOOM_RUN_STUCK_IDLE_SECONDS` (30 minutes) | when that window passed                         |
| `working`                          | `""`               | otherwise                                                                                   | the last turn change, or the run's first report |

The status comes from the run row, never from the live state. A question counts
wherever it waits, one asked with `to` into another namespace's inbox included, and only
while the run is active. A task counts only when the caller that named it, with
`run.begin` or `run.progress`, could read it, and then for every reader of the run,
whether or not they read the task's namespace. A run whose client reports no turns
(`turn_open` null) never reads `turn_ended` or `idle`, only `repeated_failure`, and a
run that never reported reads `unknown` however old it is.
A check name's results are counted over its 50 newest, with `skipped` ones left out
([checks](#checks)). `LOOM_RUN_STUCK_IDLE_SECONDS=0` turns the idle rule off and
`LOOM_RUN_STUCK_FAIL_STREAK=0` the failure rule. A `run.active` call's
`stuck_idle_seconds` (60 to 86,400) replaces the idle window for that call. Loom
reports a state; it never stops, reassigns or messages a run.

### Client coverage

- A client that sends no `run.progress` reads `unknown`.
- The Claude Code plugin begins the session's run (`cc-<session_id>`) with the checkout's
  repository, branch, `HEAD` and merge base, and reports its turn, its waits
  (`permission`, `asked_in_session`), its last action and, at the turn's end, its branch,
  `HEAD` and merge base; `doing`, the first sentence of the reply that ended the turn,
  only where the namespace records conversations; the checks its shell calls ran
  ([checks](#checks)); and the commits and pull request they made
  ([commits and pull requests](#commits-and-pull-requests)). A session off the record
  reports only its turn and wait. The person's answer to a question the agent asked in
  the session is also recorded as the run's decision
  ([client coverage of questions](tasks-and-decisions.md#client-coverage)).
- The Codex plugin does the same for its `cx-<session_id>` run, but reports no wait on a
  question asked in the session: Codex has no event for it. An interrupted turn needs
  Codex 0.150 or later. Codex tells its hooks no exit status, so its checks come from
  summary lines alone, and it reads HEAD back after every `git commit`.
- Cline's hooks begin no run.
- GitHub Copilot, Cursor and the other clients that reach Loom only through MCP tools or
  the code hook begin no run of their own, and `run.active` does not list their MCP
  sessions' `mcp-` runs. An agent in one that begins a run with `run.begin` reads
  `unknown` until it reports `run.progress`.
- The Python SDK's `run.scope` reports an open turn as it enters, so its run reads
  `working` until it goes idle; `RunScope.progress(...)` reports more and
  `RunScope.check(...)` one check, and both block in a `SyncAgent` scope.
- `mcp-`, `cur-` and `curq-` runs have no live state: `run.get` answers `state` null.

## Checks

A check is one test or lint command a run ran and its result. `run.progress` and
`run.complete` take up to 50 in `checks`, and `loom.run_checks` stores one row a check
id under the run's identity:

| Field         | Holds                                                                                                                                                                |
| ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `check_id`    | the client's id for the check, at most 64 characters from letters, digits and `._:/-`; `""` derives one from the run, `name`, `command` and `ran_at`                 |
| `name`        | what ran, a tool or a suite such as `pytest` or `ruff`, 1 to 80 characters: the run's checks are summed up by it                                                     |
| `result`      | `pass`, `fail`, `error` or `skipped`                                                                                                                                 |
| `command`     | the command line, at most 300 characters                                                                                                                             |
| `summary`     | what it found in one line, such as `3 failed, 120 passed`, at most 300 characters                                                                                    |
| `requirement` | the id of the run requirement it checks ([change summary and requirements](#change-summary-and-requirements)), at most 40 characters from letters, digits and `._:-` |
| `source`      | who saw it run: `hook` (a coding plugin's hook), `agent` (the default) or `ci`                                                                                       |
| `ran_at`      | when it ran; omitted, or more than 30 days before or 5 minutes after the server receives it, it takes the receive time                                               |
| `duration_ms` | how long it ran, 0 to 86,400,000                                                                                                                                     |
| `subagent`    | the subagent that ran it, at most 128 characters; `""` for the run's own agent                                                                                       |

- **One row a check id.** A report sent again with the same `check_id` stores one
  check, hours later too, and so does an id repeated in one call (its last copy
  counts). A check sent without a `check_id` is stored once when it is sent again with
  the same `ran_at`, inside the 30-day window; sent without `ran_at`, or with one the
  server replaced, it derives a new id and is stored again. `checks_recorded` in the
  answer counts the distinct ids stored. The Python SDK draws a new id for each check it
  builds.
- **Any writer, any status.** Checks are stored whatever the run's status, after its
  close too, and from any writer of the namespace: a CI job reports its checks on a
  run it did not open, with `source` `ci`. The run's identity tuple goes on each row,
  and `actor` names the principal that reported it. A call that carries only checks
  counts as the run's activity when it comes from the run's own person on an active
  run; from any other writer it changes nothing of the live state.
- **The limit.** A run holds at most 2,000 distinct check ids. A call whose new ids
  would take it past refuses with 409 `RUN_CHECKS_LIMIT`, naming how many the run holds
  (`held`), and stores nothing: on `run.complete` the run is not closed either. A call
  that resends only ids the run holds is stored. Calls on one run that land at the same
  moment are each judged without the others' checks, so together they can pass 2,000 by
  their own checks, at most 50 a call.
- **Text.** `command` and `summary` lose their control characters, every
  credential-shaped span is replaced with `[redacted]`, and a text a blacklist pattern
  of the namespace matches is stored empty. `run.progress` names such a text in
  `skipped` by its place in `checks`, as `checks[2].summary: blacklisted`;
  `run.complete`, whose answer has no `skipped`, stores it empty as it does its
  summary's texts. `name` and `subagent` are cleaned the same way and never emptied.
- **Provenance.** A check reported by a plugin's hook is stored as observed, by the
  agent as asserted, and by CI as external.

The Claude Code and Codex plugins report the checks a session's shell calls ran, with
`source` `hook`, as each call ends, and again with `run.complete` at the session's end
under the same ids, so the close adds no row. A check is either a summary line printed
at the end of the call's output by pytest (`1 failed, 12 passed in 0.52s`), unittest,
vitest, ruff or mypy, named after that tool, or a command whose exit status is its
result: `go test`, `cargo test`, `npm test`, `pnpm test`, `yarn test`, `bun test`,
`vitest`, `jest`, `tsc`, `eslint`, `biome check`, `biome ci`, `biome lint`, `make test`,
`make lint`, `make check`, or a prefix the client's `LOOM_CHECK_COMMANDS` names. ruff's
lines are read only where the command runs ruff: Biome ends a failing check with the same
`Found 2 errors.`. A test run's line that counts no test that ran
(`3 deselected in 0.01s`) is `skipped`. A
leading `npx`, `uv run`, `time` or `VAR=value` is skipped in the command and in the
prefix alike, and so is a redirect (`2>&1`, `> lint.log`) anywhere in the command.
`tsc --version` or `jest --help` is no check, and neither is `make` given a second
target (`make lint typecheck`), whose status is both targets'; an option, its value or a
variable (`-j 4`, `V=1`) is no target. The exit status is read only from the last part
of the shell command, and only where no pipe or `&` follows it: in
`go test ./... | tee log` the status is `tee`'s. A failure after `&&` is recorded only
where the parts `&&` joins before it only set up (`cd`, `export`, `source`): when
`npm ci && npm test` fails, `npm ci` may be what failed. A pass after `||` is not
recorded: `git diff --quiet || make lint` passes without running `make lint` when the
tree is clean. A call that did not end in the foreground (sent to the background, moved
there or ended at its timeout, or interrupted) has no exit status, and a command that
only reads, such as `tail` of a saved log, adds no check whatever it prints. A check's
name is the tool or the command without its arguments, so one name sums up every run of
it. Codex tells its hooks no exit status, so a Codex session reports summary-line checks
only. A client wired through `hooks/hooks.generic.json`
([other clients](integrations/claude-code.md#other-clients)) reports a command's exit
status only where the call's result carries it. A report or close that the run's limit
of check ids refuses is sent again without its checks, so the run's state and its close
still land. What the plugins send of a check is listed in
[data handling](integrations/claude-code.md#data-handling).

`run.get` answers the run's checks twice. `checks` holds one entry a check name, by
name: `latest` (its newest result other than `skipped`, or `skipped` when every result
was), `streak` (how many results in a row, from the newest, equal `latest`),
`failures` (every `fail` and `error` of the name), `last_ran_at` and `requirements`
(the ids its checks named). `latest` and `streak` count the name's 50 newest results
with `skipped` ones left out, so ten failures and then a pass read `latest` `pass`,
`streak` 1 and `failures` 10. `check_runs` lists the newest 200 checks, newest first,
with every field above and `actor`. A check read that fails leaves both empty and lists
`run_get: checks_failed` in `degraded`.

A requirement is **covered** when a check naming it passed and no later check of the
same name failed or errored; a failure under another name leaves it covered. A run with
no requirements answers `requirements: []`. A name whose last
`LOOM_RUN_STUCK_FAIL_STREAK` results failed or errored makes an active run read `stuck`
([states](#states)).

## Active runs

`run.active` lists the runs of the caller's namespace and of the other namespaces it
names, each with its [state](#states) and its [checks](#checks). It reads the
live-state rows, the run rows and the check summaries, never the request ledger, so an
orchestrator or a board can poll it. Every filter it is sent keeps the runs that match:

| Field                   | Keeps                                                                                                                                                                                                                                                                                                   |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `namespaces`            | the runs of up to 20 more namespaces. One the caller cannot read is left out and missing from `namespaces_read`, never refused                                                                                                                                                                          |
| `repos`                 | the runs in up to 10 repositories, each any reference `run.begin` takes. A reference that names no repository id (an `owner/name` or code namespace the code index does not hold for you) matches no run. Also lists the presence of other namespaces' runs in them ([who sees a run](#who-sees-a-run)) |
| `states`                | the runs in these states                                                                                                                                                                                                                                                                                |
| `mine`                  | the caller's own runs: those whose `actor` is one of the caller's spellings. A call without a token has none                                                                                                                                                                                            |
| `actors`                | the runs of up to 20 principals, compared in any case                                                                                                                                                                                                                                                   |
| `clients`               | the runs of up to 10 clients (`claude-code`, `codex`, `sdk-python`, ...)                                                                                                                                                                                                                                |
| `task_id`               | the runs working on this task                                                                                                                                                                                                                                                                           |
| `closed_within_seconds` | also the runs closed in that many seconds (0, the default, lists none). Above 86,400 it needs `task_id` or `pr_number`, up to 30 days; without one it answers 422                                                                                                                                       |

`stuck_idle_seconds` (60 to 86,400) replaces `LOOM_RUN_STUCK_IDLE_SECONDS` for the
call, and `limit` (1 to 500, 100 by default) caps the runs listed. Two switches add to
the answer:

- `my_repos` also asks for the presence of other namespaces' runs in the repositories of
  your own active runs, at most 100, those of the most recently active first, as `repos`
  does for the ones it names.
- `with_intents` adds each run's `intents`: `paths`, how many files it reported changing
  in its repository, `sample`, ten of them, and `overlaps`, its overlaps with the other
  live runs of the listed runs' repositories, at most 20, built and shown as `run.intent`
  answers them but without the other run's `summary`
  ([intents and overlaps](#intents-and-overlaps)). A live run is an active run of a
  namespace the call reads, or of another namespace that shows its presence and was
  active in the last hour. Without it no intent is read and `intents` is absent.

Each run carries `run_id`, `namespace`, `agent`, `client`, `actor`, `user_id`,
`session_id`, `repo`, `repo_id`, `branch`, `head_sha`, `task_id`, the first 200
characters of its `goal`, `doing`, `last_action`, `state`, `reason`, `state_since`,
`last_activity_at`, `started_at`, `closed_at` (`""` while open), `checks` (one summary
a check name, as `run.get` answers them), `open_questions`, `presence_only` and `own`;
the caller's own runs also carry `cwd`, the working directory the run's metadata names,
and `visible_to`, who sees the run. A run of another namespace listed as presence
carries only its presence fields, with `presence_only` true
([who sees a run](#who-sees-a-run)).

- **Open questions.** `open_questions` counts every open question of an active run,
  one asked with `to` into the inbox of a namespace you do not read included: the run
  waits on a person either way, so its state and `state_since` count it too.
  `oldest_question` (`question_id`, `inbox`, `namespace`) names the run's oldest open
  question in a namespace you read, to answer with `question.answer`; it is absent when
  every open question of the run waits in a namespace you do not read, and nothing in
  the answer names such a question. A run listed as presence carries `open_questions`
  and never `oldest_question`.
- **Order.** The caller's own runs come first, then the runs waiting on a person,
  stuck, working, unknown and closed, each group newest activity first.
- **Open or closed.** The run row decides, as for `run.get`: a run that a server
  predating live state closed lists as closed. An erased run is not listed.
- **Truncated.** One call reads the newest 5,000 runs by activity that its filters
  other than `states` keep, and the newest 2,000 runs of other namespaces it reads by
  repository. `truncated` is true when more matched, when `limit` cut the list, or when
  a `with_intents` read of contested files or symbols reached its 5,000 keys (named in
  `degraded` as `run_active: contested_paths_cut` or `contested_symbols_cut`).
- **Left out.** Runs the server opens itself (`mcp-`, `cur-` and `curq-` ids) have no
  live state and are not listed. An active run that has reported no live state reads
  `unknown` and lists no checks.

The answer also carries `namespaces_read` (the namespace and each named one read),
`repos_read`, `presence_scope` (`LOOM_RUN_PRESENCE_SCOPE` as the call read it) and
`generated_at`. `repos_read` lists each repository presence was asked for, with your
`audience` on it (`maintainer`, `reader` or `none`) and the `cause` when no presence was
read. A cause that holds for the whole call (`scope_off`, `task_filter`, `pr_filter`)
reports no audience, so its `audience` is `none`:

| `cause`           | When                                                                                                      |
| ----------------- | --------------------------------------------------------------------------------------------------------- |
| `""`              | presence was read: the runs of other namespaces in the repository that the call's filters keep are listed |
| `scope_off`       | `LOOM_RUN_PRESENCE_SCOPE` is `off`                                                                        |
| `not_maintainer`  | you read the repository's code index, and the scope shows presence to its maintainers alone               |
| `no_access`       | you cannot read the repository's code index, or the code index does not hold it                           |
| `registry_unread` | the code registry could not be read, so no repository's presence was read                                 |
| `task_filter`     | the call filters by `task_id`, which presence does not show, so no run of another namespace is listed     |
| `pr_filter`       | the call names `pr_number`: no other run's presence is read, and the pull request's runs are tiered alone |

The Python SDK calls it as `agent.run.active(...)`; a server that predates the op
answers 404, and the SDK raises `NotAppliedError` when a server that predates presence
ignored `my_repos`.

From a terminal, `loom runs` lists your active runs in the namespaces you read
([which namespaces a person's view reads](#which-namespaces-a-persons-view-reads)),
grouped by repository, one row a run, then how many runs of others each repository
holds:

```text
acme/api
RUN          WORKTREE    STATE                                              CLIENT       BRANCH     CHECKS
cc-1a2b3c4d  ~/wt/api    Waiting on you: permission prompt shown 5 min ago  claude-code  fix/retry  pytest failing, 3 in a row; ruff passing
cx-99887766  ~/wt/api-2  Working: last activity just now                    codex        main       -
1 run by others on acme/api: --all shows them
```

- **Rows.** `RUN` is the start of the run's id that `loom runs show` takes, longer when
  two listed runs share it. `WORKTREE` is the directory your run works in, with your home
  directory as `~`. `STATE` is the [state](#states) in the dashboard's words, with the
  time it names; `CHECKS` is each check name's newest result, a skipped one left out. At a
  terminal the rows are cut to its width and `CLIENT` is left out below 100 columns;
  piped, nothing is cut.
- **Others' runs.** `--all` lists them too, each with its person. A run of a namespace you
  do not read whose presence you see ([who sees a run](#who-sees-a-run)) reads "Details
  hidden" in place of its worktree.
- **Filters.** `--state waiting|stuck|working|unknown|closed` keeps the runs in a state
  and repeats; `closed` lists the runs closed in the last hour. `--repo` keeps one
  repository's runs, and `--namespace`, which repeats, names the namespaces to read; one
  you cannot read is left out and named on standard error.
- **Watch.** `--watch` lists again every 10 seconds, or every `--interval` seconds (5 to
  3,600), until Ctrl-C. A poll that fails, its read of your namespaces included, keeps
  the last list under a "Could not reach Loom" line, prints the error on standard error,
  and retries, waiting twice as long after each failure in a row, up to a minute or
  `--interval` when it is longer. After the first list, a poll answered by a server that
  does not serve `run.active` or a field the list sends, as an older server can during a
  [rolling upgrade](../architecture/rolling-upgrades.md), fails the same way. A refusal a
  retry cannot fix, such as a refused token, or an operation not served at the first
  poll, ends it with exit 2.
- **JSON.** `--json` prints `run.active`'s answer; with `--watch`, one line a poll, and
  `{"error", "at", "retry_in_s"}` for a poll that failed.

`loom runs show <run>` prints one run: its goal, its state with whose run it is, its
client, branch and worktree and, on your own run, who sees it; then its summary, checks,
requirements, commits and pull requests, intents, decisions and questions, its grade and
its figures. `<run>` is a run id; the start of one, four characters or more, matched
against the runs active or closed in the last day, which exits 2 listing the runs when
it matches several and names the run it opened on standard error when its id is longer;
or `.` or a directory, for your active run whose worktree holds it, the deepest of
several. An id no run of the fleet starts with is read in `--namespace`, else in your
token's namespace first, then in the rest of the fleet.

### Runs of a pull request

`run.active` with `pr_number` and exactly one entry in `repos` lists the runs linked to
that pull request, open or merged ([commits and pull requests](#commits-and-pull-requests)):

```python
runs = await agent.run.active(
    repos=["github.com/acme/api"], pr_number=851, closed_within_seconds=2_592_000
)
```

- **One repository.** `pr_number` with no entry in `repos`, or with several, answers 422
  `ONE_REPO_REQUIRED`. A reference that names no repository id lists no run.
- **Every namespace you read.** The runs come from every namespace the caller reads,
  whichever `namespaces` names; `namespaces_read` still lists the namespace and the named
  ones read. `repos_read` names the repository with the cause `pr_filter` and the
  audience `none`: no other run of the repository is read as presence.
- **Presence of the others.** An active run in a namespace the caller cannot read is
  listed with `presence_only` true when the caller may see its presence on the pull
  request ([linked-run presence](#linked-run-presence)), with the presence fields of
  [who sees a run](#who-sees-a-run). A closed one is not listed: its presence is in the
  code answers, which show no branch, state or intents of it. Nor is one begun again
  since with `presence: off` or off the record, which the repository's presence does not
  show either. Any other is left out and not counted, so an empty list says nothing
  about it. A call with `task_id` lists no
  presence row: presence does not show a run's task.
- **Closed runs.** The runs are filtered as any `run.active` call is: active runs only by
  default, and with `closed_within_seconds` also the runs you read that closed in up to
  30 days, which needs no `task_id` here. `states`, `mine`, `actors`, `clients` and
  `task_id` keep the runs that match.
- **Links you may see.** In a repository whose code index the caller reads, every link
  counts, those the `code_pr_history` worker resolved included. In any other, only a run
  that reported the pull request itself (`pr_number` on `run.progress` or
  `run.complete`) is listed, as `run.get` shows it: the worker's links come from that
  repository's PR history.
- **No live state left.** A run with no live-state row, which expires 30 days after the
  run's last report, takes its person and client from its links and its identity and
  status from its run row, with no branch.

`loom runs --pr <n>` lists the runs of a pull request of the repository `--repo` names,
or of the checkout's origin, active or closed in the last 30 days, every person's, as
`--all` lists them. With no run it says "No run you can read is linked. Runs are shared
through a team namespace or a grant."

Each run carries `pr_numbers`, the pull request asked for; a call without `pr_number`
answers runs without it. A server that does not filter by pull request answers every run
of the namespaces read and names `pr_number` in `ignored_args`: a client checks
`ignored_args` before it shows the list as the pull request's, and the Python and
TypeScript SDKs raise `NotAppliedError`.

### Which namespaces a person's view reads

A view of a person's runs and questions across their namespaces (a board, a badge, a
count of open questions, a command-line listing) reads the namespaces this rule picks
from the person's memberships (`namespace.list_mine`):

1. Keep a namespace whose name is a valid namespace name (never `*` or empty), that does
   not start with `col-`, whose membership is active, and whose kind is not `code`,
   `tracker`, `qa`, `collection` or `personal`. A row with no kind reads as a memory
   namespace.
2. Count a namespace listed twice once.
3. Put the selected namespace (the dashboard's) or the configured one (the command line's,
   a plugin's) first when it is kept, then the rest by name in code-point order, never in
   a locale's order.
4. Read the first 20. With more, the view says "Showing 20 of N namespaces" and offers a
   namespace filter.

Until the membership list is known, and when the rule keeps no namespace, the view reads
nothing. When the membership read fails, it reads the selected namespace alone, when that
is a memory namespace; a view that polls, such as `loom runs --watch`, fails that poll
instead when the failure can pass, and reads the list again at the next. A namespace the person no longer reads does not break the view:
`run.active` (`namespaces`) and `task.counts` (`question_namespaces`) leave one the
caller cannot read out of `namespaces_read` and `question_namespaces_read` instead of
refusing the call. The cases every implementation of the rule is tested against are in
`tests/fixtures/fleet_namespaces.json`.

### On the dashboard

The Runs page opens on its **Active** tab, a board of the runs in the namespaces you read
([which namespaces](#which-namespaces-a-persons-view-reads)), read with one `run.active`
call: `my_repos`, `with_intents`, the runs closed in the last hour, at most 200. The
**History** tab (`/runs?runs_tab=history`) lists the selected namespace's runs; an address that
names an agent, a served item or a request opens it.

- **Groups.** Your runs come first, under one heading a repository. Other people's runs
  in each repository sit in a closed "Other people" group, open when you have no active
  run. The runs closed in the last hour are in a closed "Completed" group.
- **A row** shows the run's state, the working directory on your runs or the person on
  others', and the goal, which opens the run's detail over the board. Under it: what the
  run is doing, its client, branch, namespace (when the board reads more than one),
  checks, overlaps, open questions, pull requests and, on your runs, who sees them. A
  presence row ([who sees a run](#who-sees-a-run)) names the person, client and branch
  and opens no detail; it says whom to ask for read.
- **Open questions.** On your run, "Answer 2 open questions" opens the oldest one you can
  read (`oldest_question`); on another person's run the count opens it without asking you
  to answer. When every open question waits in an inbox you do not read, the count opens
  nothing and says so.
- **Overlaps.** One overlap is a warning badge naming the file or symbol and the other
  run; several are a button, "3 overlaps", that lists them. The count is of overlaps, one a
  file or symbol, not of runs: one other run can overlap on several files.
- **Filters.** Person, client, state and repository are fields of the read (`mine`,
  `actors`, `clients`, `states`, `repos`), so they cover every run the server holds. A
  pull request number lists the [runs of that pull request](#runs-of-a-pull-request) in
  the repository chosen, or the only one in view, closed ones up to 30 days old included;
  a server that does not filter by pull request lists none and says it needs a newer
  server. With more than 20 namespaces, a namespace filter reaches the rest.
- **Compare.** Select 2 to 4 runs you can read and choose **Compare**: the dialog reads
  each with `run.get` and lays out the files each edited or declared side by side,
  marking those only one run has, then each run's checks, commits and pull requests, and
  outcome. **Compare runs of this task** on a row compares the 4 most recently active
  runs of its task and says how many it left out.
- **Refresh.** The board reads again every 15 seconds while the tab is visible. The
  Refresh control sets 60 seconds or pauses it, and the browser keeps the choice.
- **The rail badge.** The sidebar's Runs entry, and the Runs tab on a phone, count your
  runs, in the namespaces you read, that need you: a question (in an inbox or in the
  session), a permission prompt or a task blocked on a person, and stuck runs. A run whose
  turn ended, waiting for your next prompt, is not counted. The count is read after the
  page paints and every minute while the tab is visible (`run.active` with `mine` and
  `states`); a server without `run.active` shows no badge.

## Intents and overlaps

`run.intent` records what an active run is changing in its repository and answers the
other active runs working on the same code. An overlap is advisory: Loom never locks a
file, and never stops or messages either run.

| Field            | Holds                                                                                                                |
| ---------------- | -------------------------------------------------------------------------------------------------------------------- |
| `paths`          | the files being changed, repository-relative                                                                         |
| `symbols`        | qualified names the run plans to change, such as `billing.models.Invoice`                                            |
| `diff`           | a unified diff of the change, as `code.impact` takes it                                                              |
| `source`         | `edited` (the default) for what the run has changed, `declared` for what it plans                                    |
| `summary`        | on a `declared` call, what the run plans to change in one sentence, masked as a run's other text is                  |
| `repo`, `branch` | the repository and the branch; each defaults to the run's live state                                                 |
| `run_id`         | the run; with none, the run the `X-Loom-Run-Id` header names ([how a call names its run](#how-a-call-names-its-run)) |

One row is written to `loom.run_intents` for each key:

- each file the call names (`path`);
- each symbol it names and each definition its diff's hunks touch (`symbol`), at the file
  that defines it when the code index places it, else with no file;
- each file that calls one of those symbols directly (`radius`), from the code index, in
  the repository and in the other repositories of its group that the caller reads.

A key reported again keeps when it was first and last reported. Lockfiles, by name
(`package-lock.json`, `npm-shrinkwrap.json`, `pnpm-lock.yaml`, `yarn.lock`, `bun.lock`,
`bun.lockb`, `poetry.lock`, `uv.lock`, `Pipfile.lock`, `Cargo.lock`, `go.sum`,
`Gemfile.lock`, `composer.lock`, `mix.lock`, `pubspec.lock`, `flake.lock`), generated
files and vendored files are never recorded, wherever they appear, nor is a symbol one
of them defines, or a call of it: two runs that both change dependencies share no code.
Nor is a path outside the repository (absolute with a drive letter, or with a `..`
segment), or a path or symbol that holds a control character.

`overlaps` lists the other runs whose rows meet the call's, at most 20: each run's
closest overlap, then each run's next one, and so on, so a run with many overlaps never
pushes another out. Within each round, the order is that of the kinds below, then the
most recently reported first:

| `kind`        | `direction` | When                                                                                 |
| ------------- | ----------- | ------------------------------------------------------------------------------------ |
| `same_symbol` | `""`        | the other run changes a symbol this call changes, in any file of the same repository |
| `radius`      | `calls`     | your file calls a symbol the other run changes                                       |
| `radius`      | `called_by` | the other run's file calls a symbol you change                                       |
| `same_path`   | `""`        | both runs change the same file                                                       |

Each overlap is listed once: the other run's file that you change is one `same_path`,
however many of its symbols the other run changes there, and a symbol you both change is
one `same_symbol`, at its file when the other run recorded it at one. A file and a symbol
are matched with their repository: the same path in two repositories of a group is two
files, and the same name two symbols. A group member's callers are
found by name, though: the files of another repository of the group that call its own
definition of a qualified name you change are your radius, so two repositories that each
define the same name can meet as `radius`. Two runs whose files only call the same
symbol do not overlap. Each overlap names the other run (`run_id`, `namespace`,
`agent`, `client`, `actor`, `branch`, `last_activity_at`), up to five of its files that
meet yours (`their_paths`), the `summary` it declared, and `own`, true when the run is
yours under any of your spellings. An overlap with a run of a namespace you do not read
is shown in part, or left out ([overlaps you cannot see in full](#overlaps-you-cannot-see-in-full)).

- **Which runs count.** Another run counts while it is active and its live state shows
  activity within the last 60 minutes; its rows count whatever their age.
- **Whose.** The runs of namespaces you read are answered in full. A run of another
  namespace is answered only when it shows its presence, as the next section says; any
  other is left out and not counted. A token narrowed to one user or session is refused
  the op (403): its overlaps name the runs of every user.
- **A symbol with no file.** A symbol the code index does not place (your token cannot
  read the repository's index, or the read missed its deadline) is recorded with no file,
  and is matched only with the other runs' rows of the same name that have no file. A run
  that recorded the name at its file still finds yours, so the `same_symbol` overlap is
  answered to that run, and to you only when you also name the file.
- **Your own runs.** Your other runs are answered like anyone's, with `own: true`. A run
  of yours on the same branch that has reported nothing since this run began is the same
  work picked up again, and is left out.
- **On trunk.** A `declared` call also answers `changed_on_trunk`: the files it names,
  and those defining the symbols it changes, that changed on trunk since the run's
  `base_commit`. With PR history on and the base a merge commit the PR history holds,
  each is a PR merged after it that touches the file (`pr_number`, `merged_at`), the
  newest PR first; otherwise the repository's mirror names the files changed between the
  base and the indexed head, by path, with `pr_number` 0. It is answered only when the
  run's live state has a `base_commit` and you read the repository's code index.
- **Who writes.** Only the run's own person, in any of their spellings, writes its
  intents, or any writer of the namespace for a service run (`process:`); anyone else is
  refused with 409 `RUN_NOT_YOURS`. A run with no live state takes any writer's.

### Overlaps you cannot see in full

A run of a namespace you do not read is answered only when its person chose presence
(`presence: on`), `LOOM_RUN_PRESENCE_SCOPE` is not `off`, the namespace is not
restricted, and you read the code index of its repository:

- **As presence**, when you are admin on the repository's code namespace (a
  maintainer), or read its code index under scope `readers`: `presence_only` is true and
  the overlap names the run as above, without its `summary`.
- **Hidden**, when you read the repository's code index under scope `maintainers`:
  `hidden` is true, and the overlap names only your own side and nothing of the other
  run. On `same_path` it names your file; on `same_symbol` the symbol; on `radius` with
  `calls` your file and the symbol it calls; on `radius` with `called_by` your symbol
  alone, never the other run's file. Two hidden runs on one key are one overlap, and
  hidden overlaps are ordered by your own files and symbols alone, so neither their
  number nor their order tells how many runs make them.

Every other run is left out, and not counted.

`cause` says why less was done:

| `cause`            | When                                                                         | Then                                                                                                                                                                                |
| ------------------ | ---------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `off_record`       | the run is off the record                                                    | nothing is recorded or answered                                                                                                                                                     |
| `run_not_active`   | the run is closed                                                            | nothing is recorded or answered                                                                                                                                                     |
| `no_repository`    | neither the call nor the run's live state names a repository                 | nothing is recorded or answered                                                                                                                                                     |
| `repo_not_indexed` | the repository is not in the code index, or your token cannot read its index | files and named symbols are recorded and answered; no diff, caller or trunk read is made, and no other run's row the code index placed (a caller, a symbol at its file) is answered |

The code index's reads have deadlines of their own, 250 ms for the symbols and their
callers and 150 ms for trunk, within 380 ms for both. A read that misses its deadline or
fails leaves its part out of the answer and names it in `degraded` (`run_intent:
callers_timeout`, `trunk_timeout`, `callers_failed`, `trunk_failed`); a read that stops
at its 500 callers names `callers_capped`, and the callers it read are a floor. It reads
only the callers of the symbols the call records, so the definitions of a regenerated file
take none of the 500.
`truncated` is true when a read of other runs' rows reached its 5,000 rows: the keys
reported least recently are left out. A call whose files or symbols outgrow one bound
parameter (64 KiB) reads them in slices, each with its own 5,000 rows and its own least
recently reported keys left out. The 5,000 count every live run on the call's keys,
including runs in namespaces you do not read, which are never answered. A key expires 30
days after it was last reported, and `run.get` lists the run's own under `intents`: to a
caller who cannot read the repository's code index, without the rows the code index placed
(a caller, a symbol at its file), as `repo_not_indexed` answers no other run's.

### Before an edit

The Claude Code and Codex plugins record the files a session's run changes and tell the
agent of other active runs on the same code. While `GET /v1/health` answers
`run_intent_hook: true` (`LOOM_RUN_INTENT_HOOK_ENABLED`), the hook before an edit sends
`run.intent` with the checkout-relative path of each file the edit changes that the run
has not recorded yet, and waits at most 800 ms for the answer. A timeout, an error or a
404 adds nothing and never stops the edit; after two timeouts with no answer between them
the hook stops asking for the rest of the session. The step after each tool call records
a file no answer recorded: every file while the server answers `run_intent_hook: false`,
and a file whose call before the edit timed out. A server whose health answer does not
name `run_intent_hook` (a release without run intents) gets no `run.intent` from the
plugins at all. After an edit in an indexed checkout the plugin also sends the edit's
diff outline, which records the symbols it touches, and tells the agent of the
`same_symbol` and `radius` overlaps it answers, which a call that names only the file
cannot find. A session that went off the record once sends no diff outline for the rest
of its life, since the file's diff can hold a change made while it was off: the step
after the edit records the file's path alone. A `git mv` or `git rm` records each file
it moved or removed, a directory's files included.

Each overlap reaches the agent once per run, at most three a call, as one line:

```text
Loom: alice's claude-code run on branch feat/invoice-rename (active 4 min ago) is changing `billing.Invoice.total`, which this file calls. Keep going unless your edit changes `total`'s signature or how this file calls it. If it does, tell your person first and name that run.
```

An overlap with a hidden run names nothing of that run:

```text
Loom: Another active run on this repository is changing `billing.Invoice.total`, which this file calls (details hidden). Keep going unless your edit changes `total`'s signature or how this file calls it. If it does, tell your person first that another run is changing `total`. Maintainers of acme/billing can see which run.
```

A run of the session's own namespace that declared a `summary` adds it, quoted, with its
double quotes made single, and cut to 200 characters, as `Its declared intent: "…"`; a
run of another namespace never does.
The warning is advice: the agent keeps going unless its change touches the other run's
work, and then tells its person first. A `same_symbol` line comes after the edit that
changed the symbol, so it asks the agent to tell its person. `LOOM_RUN_LEDGER=off` stops
the calls and the lines; a session off the record sends none.

## Who sees a run

The readers of a run's namespace see the whole run. People outside it see a run only
when its person chose presence (`run.begin` with `presence: on`, which the Python SDK
sends by default), and only as `LOOM_RUN_PRESENCE_SCOPE` allows:

| Scope                   | A maintainer of the run's repository (admin on its code namespace) | Another reader of its code index | Anyone else |
| ----------------------- | ------------------------------------------------------------------ | -------------------------------- | ----------- |
| `maintainers` (default) | presence                                                           | hidden overlaps                  | nothing     |
| `readers`               | presence                                                           | presence                         | nothing     |
| `off`                   | nothing                                                            | nothing                          | nothing     |

- **Presence** is the person, agent, client, namespace, repository, branch, files and
  symbols, state and check results (each check's name, latest result and streak) of an
  active run: `run.active` lists it with `presence_only` true, and an overlap names it
  without its summary. Never its goal, `doing`, last action, replies, summaries, task or
  commands.
- **A hidden overlap** names only your own file or symbol
  ([overlaps you cannot see in full](#overlaps-you-cannot-see-in-full)).
- **Nothing** means the run is not listed, not counted and not named in any answer.

A run of a restricted namespace is shown to no one outside it, whatever its presence and
the scope: a restricted namespace answers anyone who cannot read it as a name that does
not exist. The scope applies when an answer is read, to every run begun with presence
on, so a change applies to the next call. A maintainer is decided per repository from
the grant on its trunk code namespace, once per request. A check that cannot be
verified, or a code registry that cannot be read, shows nothing: the answer names the
check under `degraded` (`identity: run_visibility_unverified`), and `run.active` names
the registry there (`run_presence: registry_unread`) and in `repos_read`.

Your own runs carry `visible_to` in `run.active` and `run.get`: `you`, the readers of
the namespace (`namespace_readers`), and, while the run shows its presence, the scope is
not `off` and the namespace is not restricted, the repository's maintainers
(`repo_maintainers`) or every reader of its code index (`repo_readers`). The repository
is named as the run reported it, by its id when the run gave no name, whether or not you
read its code index. A repository the code index does not hold has no such audience, so
for its runs `visible_to` names more people than see them, never fewer.

A run shows nothing outside its namespace when its person begins it with
`presence: off` (`presence="off"` in the Python SDK) or off the record, which forces
`off`.

The Claude Code and Codex plugins begin a run with `presence: on` only after a session
start told the person, once per server, namespace and repository, who sees their active
runs on it: "Maintainers of _owner/name_ see your active Loom runs on it: …", or under
`readers` "Everyone who reads _owner/name_'s code index sees …", with what they see, what
they never see and how to turn it off. The notice is shown only where the server shows
presence and its code index holds the repository; a server that widens the scope to
`readers` shows it again, and until then the runs begin with `presence: off`. The plugin
option `run_presence=false`, or `LOOM_RUN_PRESENCE=off`, makes every run that starts from
then on begin with `presence: off`. Teammates who want each other's whole runs, goals and summaries included, share
a team namespace: its readers see every run in it in full.

### Linked-run presence

A run linked to a pull request ([commits and pull requests](#commits-and-pull-requests))
shows its presence to the same people as an active run, under the same scope: a
maintainer of the pull request's repository, and under `readers` every reader of its code
index. The code answers that list a pull request's runs (`code.why`, `code.history`,
`code.review_brief` and `code.catch_up`) list such a run with `presence_only` true and
only:

- its id, namespace, client, person (`started_by`), start, outcome, pull request and how
  it was linked (`link_source`);
- its checks, each with its name, latest result and streak;
- its requirements' ids, each with whether a check naming it passed (`covered`).

Never its agent, goal, summary, requirement text, decisions or commands. `loom why`
and `loom catch-up` print its checks and "Details hidden" with whom to ask for read.
`run.active` with `pr_number` lists the run while it is active, with the presence fields
of an active run ([runs of a pull request](#runs-of-a-pull-request)).

A run shows its presence on a pull request only when its link carries it: the run was
begun with `presence: on`, and it reported the pull request itself or the
`code_pr_history` worker linked it from the run's commits or branch. A run that only a
`Loom-Run` trailer links shows nothing outside its namespace: whoever writes a pull
request's body or a commit message can name any run in a trailer. A run linked to two
pull requests takes each link's presence. A restricted namespace's runs show nothing
outside it.

Anyone else, and everyone when the scope is `off`, reads the answer as if the run were
not linked: the run is not counted, and a `code.why` answer with no other run reads
`no_readable_run`, which the surfaces print as "No run you can read is linked. Runs are
shared through a team namespace or a grant." A grant that cannot be verified counts as
no, and names `identity: run_visibility_unverified` under `degraded`: the run is never
shown in full, a maintainer sees it as presence when its link carries presence, and
anyone else sees nothing.

## Commits and pull requests

`run.progress` takes the commits a run made, up to 50 in `commits`, and the pull request
it opened, `pr_number`. `run.complete` takes both too. `loom.code_run_links` stores one
row a commit under the run's identity, and `run.get` answers them under `code`:

| Field          | Holds                                                                                                                                                                       |
| -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sha`          | the commit's full sha, 40 or 64 hex digits, stored in lower case                                                                                                            |
| `branch`       | the branch it was made on, at most 200 characters; `""` takes the run's branch                                                                                              |
| `subject`      | its subject line, at most 200 characters                                                                                                                                    |
| `committed_at` | when it was made; a time left out, more than 30 days before the call or more than 5 minutes after it is not stored, and the resolver reads the time the commit was recorded |

- **Any writer, any status.** Commits and a pull request are stored whatever the run's
  status, after its close too, and from any writer of the namespace: a CI job or a
  service token reports them on a run it did not open. Each row takes the run's person,
  client and presence from its live state, whoever reported it. A call that carries only
  commits changes nothing of the live state.
- **A repository first.** A run with no repository stores neither and names them in
  `skipped`, as `commits: run has no repository` and
  `pr_number: run has no repository`. The links take the repository of the run's live
  state, else the `repo` sent in the same call, even when the call may not set the live
  state.
- **Once a sha.** A sha the run reported before is not stored again, and
  `commits_recorded` counts the new ones. A later `pr_number` still links it, when the
  commit was made before that pull request merged.
- **Text.** `subject` loses its control characters, every credential-shaped span is
  replaced with `[redacted]`, and a subject a blacklist pattern of the namespace matches
  is stored empty and named in `skipped` by its place, as
  `commits[0].subject: blacklisted`. `branch` is cleaned the same way and never emptied.
- **A named pull request.** `pr_number` links the run to that pull request in the run's
  repository, and links each of the run's pending commits on its branch, and every
  commit it reports on that branch later, as `explicit`. A run with no branch, or a
  commit with none, matches any branch. A commit made after the pull request merged is
  not linked to it: a run that goes on committing on a branch of the same name, or with
  no branch, leaves those commits `pending` for the worker. A commit two pull requests
  the run named could take stays `pending` too. The merge time comes from the PR history
  where the deployment keeps it and the caller reads the repository's code index; for any
  other caller no merge time is known, and the commits on the pull request's branch link
  to it. While the PR history cannot be read, or the caller's access to the code index
  cannot be checked, the commits wait for the worker too and the answer lists
  `run_links: merges_unread` in `degraded`. Sending the same number again writes nothing.
- **Erasure.** Each link carries the run's identity tuple and its person. A `user_id`
  erasure deletes the links filed under the user id or whose person is one of the user's
  spellings, a `session` erasure the session's and a `namespace` erasure every one. A
  link a trailer recorded carries no person, so a user erasure reaches it only when the
  run is filed under the user id; the run's session and namespace erasures delete it.

The Claude Code and Codex plugins report the commits and the pull request a session's
shell calls made. A commit is the run's when the checkout's committer (the identity a
`git commit` there takes from git's config and the hook's environment), or an address
the command's git calls name (`git -c user.email=…`,
`GIT_COMMITTER_EMAIL=… git commit`), made it since the run began; an identity set only
in the agent's shell, such as an `export` in an earlier call, is not seen. After a
`git commit` that did not fail, they read HEAD back from the checkout it ran in and send
it, with its branch, subject and committer time, when it is the run's. After a
`git push`, and again with `run.complete` at the session's end (by the checkout's
committer alone), they send the run's commits HEAD holds that the run's start (the HEAD
its `run.begin` reported) did not, at most 50, which also catches what a rebase or a
script committed. Another person's commit, one made before the run began and one on the
remote's default branch (`origin/HEAD`) are left out, so others' work that a rebase, a
merge, a pull or a checkout brought in is not reported as the run's. After a
`gh pr create` they send the number of the pull request it printed, with the head
branch the call names (`--head`), else the checkout's, when that pull request is in the
run's repository; the plugins read no pull request's body. A head the shell works out
(`--head "$(git branch --show-current)"`, `--head "$B"`) counts as none. The branch
sent is the run's live branch, so after `gh pr create --head x` the run's branch reads
`x`, also where the same call committed on another branch, until the next Stop or
commit report sends the checkout's. The run's repository prefers an `upstream` remote,
so on a fork checkout a pull request opened on the fork is not sent. Codex tells its hooks no exit status, so a Codex session reads HEAD back after
every `git commit`, and a commit that made nothing leaves a HEAD older than the run,
which is not sent. A commit or push in a checkout of another
repository is not reported (a checkout other than the session's is the run's repository
only by its own remotes, whatever `LOOM_REPO_REMOTE` names), nor is a git call that
names its repository with `--git-dir` or `--work-tree` or runs after a `cd` the shell
expands (`cd ~/app`, `cd "$DIR"`). A session off the record sends none of them, and a
session that went off the record once sends no range of commits for the rest of its
life: only a commit read back after a `git commit` and made after the session was last
back on the record, in a later second than its return. What the plugins send is listed
in [data handling](integrations/claude-code.md#data-handling).

A commit with no named pull request stays `pending` until the `code_pr_history` worker
resolves it. Each pass reads, once a repository, up to 500 pending commits recorded in
the last 30 days, from where its previous pass stopped, and links each by the first rule
that matches:

| `source`   | Rule                                                                                                                                                                                                                                                              |
| ---------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `explicit` | the run named one pull request on the commit's branch that had not merged before the commit                                                                                                                                                                       |
| `trailer`  | one pull request merged from the commit's branch (any branch for a fork's) at or after the commit names the run in a `Loom-Run:` trailer of its body, or in the message of the commit that landed it on the trunk ([the Loom-Run trailer](#the-loom-run-trailer)) |
| `branch`   | the first pull request merged from the commit's branch at or after the commit; never for a commit on the trunk or with no branch, and none when two merged first in the same second                                                                               |
| `sha`      | the one pull request whose head is the commit                                                                                                                                                                                                                     |
| `direct`   | the commit is on the trunk's first-parent chain and is no pull request's merge commit: a push straight to the trunk, `pr_number` 0                                                                                                                                |

A rule that finds two pull requests does not match, and the next one is tried. A commit
older than 30 days stays pending unless the run names its pull request. The pass counts
`links_resolved` and `links_pending` in `/v1/admin/workers.status`, with
`trailer_markers`, the runs it linked by a pull request's trailer, and
`trailers_ambiguous`, the trailer run ids it skipped because more than one namespace
holds them.

`run.get`'s `code` holds:

- `commits`: each commit, oldest first, with its `repo_id`, `pr_number`, `state`
  (`pending`, `linked` or `direct`), `source` and, from the PR history, whether its pull
  request `merged` and when.
- `prs`: each pull request the run is linked to, by `repo_id` and `pr_number`, with its
  strongest `source`, `merged`, `merged_at` and `merge_sha`.
- `pending`: each pending commit, by `sha` and `repo_id`, with its `cause`:
  `pr_history_off` (the deployment reads no PR history), `repo_not_indexed` (the code
  index holds no repository the caller reads under that id) or `not_merged` (no merged
  pull request holds it yet).

`code` lists the links in the run's repository while its live state lasts, and in every
repository once that has expired. Of a repository whose code index the caller does not
read, it holds only what the run reported itself: a commit the worker resolved reads as
`pending` with cause `repo_not_indexed`, a pull request only a trailer names is left out,
and no pull request carries merge facts. A run can name a repository its writers cannot
read, and its links must not tell them that repository's pull requests.

A link read that fails leaves `code` empty and lists `run_get: code_failed` in
`degraded`; a PR history read that fails answers the merge facts the links recorded
and lists `run_get: code_merges_failed`.

From the pull request's side, `code.history` rows and review briefs list the runs linked
to it that the caller reads, a brief with each run's checks, requirement coverage and
decisions ([runs linked to a PR](code-index/history-and-prs.md#runs-linked-to-a-pr)).

## Recalled is not relied on

Two lists travel on `run.complete`:

- **`memories_used`** — the keys the agent actually relied on. Each gets a `used` usage
  event, plus an `evidence` event on a positive outcome or a `harm` event on a negative
  one. `outcome` defaults from `status`: `completed` is positive, `failed` is negative,
  `cancelled` is none.
- **`memories_delivered`** — optional: the keys the client put in front of the model.
  When it is set, a `memories_used` key outside it earns nothing and `undelivered` in
  the response counts those keys. A client that trims recalled memories to fit a prompt
  sends the keys it kept; `[]` credits nothing. It holds at most 500 keys, as
  `memories_used` does, so a client whose prompt showed more sends only the used keys
  among the delivered ones, as the Python SDK's `RunScope` does.
- **`recalled_keys`** — the keys Loom's tools served during the run (the Claude Code
  and Codex plugins stash them from `loom_search` and `memory.get` results and send them
  at session end). They are recorded for `run.get` and never credited.

A row that was returned but ignored earns nothing; crediting every search hit would reward whatever ranks first.
The `usage_fold` worker folds the events into the reinforcement term that
[memory search](memory/search-and-ask.md) ranks by. A `harm` event takes back earned boost, floored at the row's
write-time base, so one bad run never pushes a row below its relevance and never deletes it.

On a `memory.get` request ledger row, `out_memory_id` and `out_version` in `args`,
when present, identify the revision the server answered with. An `if_version` poll
can report that same revision without reading out the value. It records
`out_unchanged = 'true'`. A regular get records `'false'`. An older row without the
flag leaves the poll outcome unknown. A get can request only metadata, and an MCP
client can receive a trimmed response. These fields do not establish use by the agent.

A procedure key named in `memories_used` also gets a row in the procedure ledger (path
empty, `ok` from the outcome); an agent that calls `procedure.record_run` itself should
leave that key out of `memories_used` so the run is not counted twice. See
[procedures and learnings](memory/procedures-and-learnings.md).

## What a run read

`run.reliance` lists the items one run read, the revisions it was served, and what its
client reported relying on. The answer joins two sources and keeps them apart:

- An item is **served** when an answer of Loom carried it. The run's
  [read receipts](../architecture/read-receipts.md) are the record of that.
- The **report** is `memories_used`: the client's own statement, as the run's last
  `run.complete` kept it. A close keeps a key only when it names a live memory of the
  run's namespace. A key of another namespace, a key with no live row and a passage id
  are in no report. A later `run.complete` that names no memory, or a `run.begin` sent
  again, leaves the run with no report.
- The report can name **the version relied on** beside each key: `used_versions` on
  `run.complete`, one entry for each key of `memories_used` in the same order, 0 for a
  key whose version the client does not know
  ([the version a report names](#the-version-a-report-names)). A report without it
  names keys alone.

The call names the namespace that holds the run's row, and may name up to 100 other
namespaces in `namespaces` (`@me` is the end user's personal collection). The answer
then also lists what the run was served from each of them:

- **Every name is checked first.** The caller must hold the viewer role on each named
  namespace. The first one it may not read refuses the whole call with 403, before the
  run's row is read: no name is skipped, and the refusal is the same whether or not the
  run exists. `@me` from a caller that is not an end user, an empty name, a name over
  256 characters and more than 100 names are refused with 422.
- **The run's row stays in the namespace the call names.** A namespace that holds no
  run with the id answers `found: false`, whatever else was named.
- **Another namespace's reads are listed inside the run's window**: from the second the
  run opened in through its close, or to now while it is open. A read of the run's own
  namespace under the run's own id has no time bound.
- **Each item carries its `namespace`.** Two namespaces that hold one key are two items.
- **A report matches the run's own namespace alone.** `memories_used` names keys of the
  run's namespace, so an item of another namespace is `returned`, even when a reported
  key has the same name.

Each item has one state, true as of the read:

| State                 | The dashboard's label                      | Shows                                                                                                                                                          | Does not show                                                                                                                              |
| --------------------- | ------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `returned`            | Recalled                                   | Loom served the item under the run.                                                                                                                            | That the agent read or used it.                                                                                                            |
| `reported`            | Reported as relied on                      | The client named the item, and the record holds it at the revisions listed. The report named no version, or one the record does not hold (`reported_version`). | Which of those revisions the agent relied on.                                                                                              |
| `reported_and_served` | Recalled, and reported as relied on        | The report names a version (`reported_version`) that is among the versions of a revision the record holds: the run was served the revision it reports.         | That the item changed the agent's answer.                                                                                                  |
| `not_recorded`        | Reported as relied on, recall not recorded | The client named the item, and the run has no record of it.                                                                                                    | That the item was not served. It is never a mismatch: [what is not listed](#what-is-not-listed) gives the reasons a record can be missing. |

An item's `revisions` are what the record holds, highest version first, and each one's
`versions` are the stored versions under which the run was served one content. For a
memory each is the version of the stored row the read held, as decimal text: the memory
row's, its search document's or a shared copy's, by the kind of read
([the version and the hash](../architecture/read-receipts.md#the-version-and-the-hash)).
`memory.history` lists versions of the memory row alone, so a version served by a search
hit can be absent from it. The dashboard shows the time that version encodes. For a
document each is its revision number. A `not_recorded` item has no revision: the answer
never fills in the item's latest.

`run.get` answers a different question from other sources: its `recalled` and
`recalled_keys` come from the search trace log and the keys a client sent at the close,
this list from the receipts, so the two can differ.

### The version a report names

`run.complete` takes `used_versions`: the version of each `memories_used` key, in the
same order. An entry is an integer from 0 to 2^64 - 1 or its decimal text, and 0 means
the client does not know the version. An empty or absent list names no version. A
non-empty list of another length than `memories_used` is refused with 422 and nothing
is written.

- **Where a client gets the version.** `memory.ask` answers `memory_key_versions`
  beside `memory_keys`: for each cited key, the version the answer's read receipt
  records, as decimal text, `"0"` when the answer holds no row version for the key (a
  key cited from a passage of its row, or a row of another namespace). It can differ
  from the `version` the hit in `results` prints
  ([the version and the hash](../architecture/read-receipts.md#the-version-and-the-hash)).
  `memory.get`'s `version` is what its receipt records. So is a search hit's, except
  where the search served the hit a text other than its search document's (a whole
  body, a pinned or recent row): the receipt then records that row's version, and a
  report of the version the hit prints reads `reported`.
- **A version stays with its key.** A close drops a key that was not delivered, that
  names no live memory the caller may read, or that repeats an earlier key, and each
  leaves with its version. The run row stores no versions, or one for each key it keeps
  (`used_versions` on `run.get` and `run.list`, decimal text, `"0"` for a key with
  none). A `run.complete` sent again replaces keys and versions together, and a
  `run.begin` sent again clears both.
- **What `run.reliance` answers.** Each item a report names carries
  `reported_version`: the version the report named, as decimal text, empty when it
  named none. The item reads `reported_and_served` only when the run's receipts hold
  that version for the item. A version the run was never served reads `reported`, and
  a key with no read on record reads `not_recorded` whatever version was named. The
  version is the client's claim: it changes no credit, usage event or grade.
- **Send decimal text from a client that parses JSON numbers as doubles.** A memory
  version is the write time of its stored row in nanoseconds, above 2^53, so such a
  client holds a hit's numeric `version` rounded and cannot report it: it sends the
  text of `memory_key_versions`. A rounded version reads `reported`, with the rounded
  number in `reported_version`.

The dashboard prints, under the revisions of a `reported` item, the version the report
named, as the time it was written and its number, and that it is not among the versions
served. `loom history run` prints `reported version` and the number on the line of each
item whose report named one.

```bash
loom call run.complete namespace=<namespace> run_id=<id> status=completed \
  memories_used:='["<key>"]' used_versions:='["1765432100123456789"]'
loom call run.reliance run_id=<id> --namespace <namespace>   # prints reported_version
loom history run <id> --namespace <namespace>                # one line an item
```

The answer holds at most 500 recorded items, over every namespace the call names
together, and 32 recorded pairs of content hash and version of each: the pairs of the
version a report names for the item, then the highest. A cut never drops the version a
report names, so `reported` means the record does not hold it in a cut answer too. A
version read with and without its hash is two pairs, so is one read both as a current
read and about a past time, and a receipt that names no revision is one, so an item
past its 32 pairs can list fewer than 32 versions, or every version the record holds.
Past either bound `truncated` is true; every reported item of the run's namespace is
kept, then the items served most recently.

Those bounds are on the answer, not on the read. The read's cost grows with the receipts
the named namespaces keep and with the receipts that carry the run's id. An id that one
long-lived client sends on every read is the costly case: it is one list of every read
labelled with it. The read runs under the caller-shaped caps
(`LOOM_CH_CALLER_SHAPED_MAX_ROWS_TO_READ` and its time and memory peers); one that needs
more answers 422, and a run id of its own for each run avoids it. A call that names
other namespaces is one statement over all of them, so its 422 also says to name fewer.

For [a run opened in an MCP session](#a-run-opened-in-an-mcp-session) the cost also grows
with the receipts of the session's run, and a run id of its own does not avoid the 422:
such a run has one. The run's window decides which of the session's receipts are grouped
into the list, not which are read. The read takes every granule of the run's namespace
that holds a receipt of the session's run, in the window or not, so a run of five seconds
opened in a session that has read the namespace for weeks reads the granules that hold
those weeks' receipts. Closing the run bounds what is grouped. A new MCP session bounds
what is read: its run starts with no receipt, and a run opened in it names that run.

A read past the read deadline (`LOOM_CH_TIMEOUT_READ_S`, 30 s by default) fails the op.
Neither a 422 nor a failed read answers a partial list.
[The op that reads a run](../architecture/read-receipts.md#the-op-that-reads-a-run) gives
the measured cost.

```bash
loom call run.reliance run_id=<id> --namespace <namespace>
# With what the run was served from two other namespaces the caller can read:
loom call run.reliance run_id=<id> namespaces:='["<other>","<another>"]' --namespace <namespace>
```

```python
answer = await agent.run.reliance(run_id)
for item in answer["items"]:
    print(item["state"], item["kind"], item["key"])

answer = await agent.run.reliance(run_id, namespaces=["<other>", "<another>"])
for item in answer["items"]:
    print(item["namespace"], item["state"], item["kind"], item["key"])
```

The dashboard's "What this run read" names the namespaces the signed-in person can read,
at most 100 with the person's own first, and never a repository or a tracker. It shows a
Namespace column when an item was read outside the run's namespace, and says under the
list which namespaces were read and how many were not. After a refusal it offers the
run's namespace alone. A memory's key opens the memory in the namespace that holds it; a
document's opens it in the Library only when the page's namespace holds it, since the
Library reads that namespace.

Each memory and document row with a revision listed offers **Report a problem…**, which
files a [problem report](knowledge.md#knowledge-reports) about the item in the namespace
that holds it. A report of an item the run's namespace holds names the run; one filed in
another namespace names none, since a report names a run of its own namespace. The report
is about the item as it reads now, not the revision the run was served: the dialog reads
the item, sends the revision it has now, and for a document says when that revision is
not among those the run read, unless a read of it is on record without its revision. For
a memory it says only that the report is about the item as it reads now: a recorded
version can be its search document's or a shared copy's. A row with no revision listed
and a skill's row offer no report, and an item that is gone files none.

### What is listed

A read is listed when its receipt names the run and the item is held by the run's
namespace or by one the call names. Which reads carry the run depends on the caller:

| Caller             | Its reads are listed when                                                                                                                                                                                                                                                                                                                                                                                                                          |
| ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Any HTTP client    | The request's body names the run (`run_id`), or the request carries the `X-Loom-Run-Id` header. On a recall read a body `run_id` also filters to the run's own rows, so label such a read with the header.                                                                                                                                                                                                                                         |
| The Python SDK     | In a run scope, every call carries the header. With `auto_run` and no scope open, the first `memory.*`, `working_memory.*`, `observe.*` or `context.*` call opens the run, and from that call on every call carries the header.                                                                                                                                                                                                                    |
| The Rust SDK       | The client is bound to a run: it sends the header on every call.                                                                                                                                                                                                                                                                                                                                                                                   |
| The TypeScript SDK | A call given a `runId` carries the header: in the scope of an `Agent` verb, in a session's options or the tools' scope, or as the call's own `runId` option, which labels a read without filtering it.                                                                                                                                                                                                                                             |
| The Go SDK         | A client bound to a run (`client.WithRun(id)`) sends the header on every call, each attempt of a retried call included. The client calls every op: `client.Run.Begin` opens the run and `client.Run.Complete` closes it.                                                                                                                                                                                                                           |
| The Ruby SDK       | A client bound to a run (`client.with_run(id)`) sends the header on every call, each attempt of a resent call included. The client calls every op: `client.run.begin` opens the run and `client.run.complete` closes it.                                                                                                                                                                                                                           |
| The Java SDK       | A client bound to a run (`client.withRun(id)`) sends the header on every call. The client holds the memory and conversation calls: the application opens and closes the run over HTTP (`POST /v1/run.begin`, `POST /v1/run.complete`).                                                                                                                                                                                                             |
| The .NET SDK       | A client bound to a run (`client.WithRun(id)`) sends the header on every call. The client holds the memory calls: the application opens and closes the run over HTTP (`POST /v1/run.begin`, `POST /v1/run.complete`).                                                                                                                                                                                                                              |
| `loom call`        | `--run-id <id>` sends the header on an op call.                                                                                                                                                                                                                                                                                                                                                                                                    |
| An MCP session     | The read is one the session's run labels ([reading the table](../architecture/read-receipts.md#reading-the-table) names them). It is listed under the session's run, and under a run the agent opened in the session with `run.begin` when it was made while that run was open ([a run opened in an MCP session](#a-run-opened-in-an-mcp-session)). Over MCP an agent calls `run.reliance` through `loom_op`, in the namespace that holds the run. |

A document read with the header:

```bash
curl -sX POST "$LOOM_BASE_URL/v1/knowledge.search" -H "Authorization: Bearer $LOOM_API_KEY" \
  -H 'Content-Type: application/json' -H 'X-Loom-Run-Id: <id>' \
  -d '{"org":"acme","namespace":"support","query":"refund policy for annual plans"}'
```

A document a packed answer showed is listed too, once, with its revisions: a passage
that `context.pack` or `memory.stack` printed, and a passage in the block that
`memory.ask` or `memory.brief` gave the model
([documents](../architecture/read-receipts.md#documents)):

```bash
loom call context.pack namespace=support query="refund policy for annual plans" \
  include_knowledge:=true --run-id <id>
loom call memory.ask namespace=support query="what is the refund policy for annual plans?" \
  --run-id <id>
loom call run.reliance run_id=<id> --namespace support
```

A document read under a token narrowed to a user or a session whose read scope does not
resolve is listed under the run its request carries, like any read: `knowledge.search`
and `knowledge.get` take no user and no session, so the read is served and its receipt
names the token's subject and no end user
([a read scope that does not resolve](../architecture/read-receipts.md#a-read-scope-that-does-not-resolve)).
Every end user served through that token is one reader of the document. Over MCP such
a read joins no session run and is listed under none.

### A run opened in an MCP session

A run opened with `run.begin` in an MCP session names the session's run in
`metadata.session_run` ([MCP sessions](#mcp-sessions)). The session's reads carry that
run and not the id `run.begin` answered, so `run.reliance` reads both labels for such a
run:

- **The run's own id**, with no time bound, as for every run.
- **The session's run**, from the second the run opened in through its close, or to now
  while it is open. A receipt's time is a whole second, so a session read made in the
  second the run opened in, before it opened, is listed, and so is one made in the
  second it closed in, after it closed. A session read made before that window or after
  it is not the run's and is not listed.

Both are read in the namespace the call names and in the others it names, where both
labels are bounded by the run's window. A session's reads of a namespace the call did
not name are never listed, and the stored id never widens what the caller may read: it
is read by its form (`mcp-` and 40 hexadecimal digits), inside the namespaces the caller
named and may read, and a value of another form adds nothing. A key the agent reports in `memories_used` that the session read while the run
was open therefore reads `reported`, with the revisions served, where the run's own id
alone would read `not_recorded`. The dashboard says under the list that it also holds
the session's reads.

The list is the session's reads of that time, which is not always what the run read:
two runs open at once in one session each list the other's reads, and
[MCP sessions](#mcp-sessions) names the other cases. An item does not say which of the
two labels its receipts carry. A replica on a build that reads the run's own id alone
answers without the session's reads while a rolling upgrade lasts
([rolling upgrades](../architecture/read-receipts.md#rolling-upgrades)).

### What is not listed

- **A read that wrote no receipt**: a request that runs a mirror leg and the other cases
  of [what gets none](../architecture/read-receipts.md#what-gets-none).
- **An item of a namespace the call did not name.** A receipt is filed under the
  namespace that holds the item, and the call reads the run's namespace and the ones it
  names. A report keeps only keys of the run's namespace.
- **A read older than the receipts' lifetime**
  ([the receipt row](../architecture/read-receipts.md#the-receipt-row)).
- **Which passage of a document was served**, unless the call asks for the text
  ([what it was served, as it was then](#what-it-was-served-as-it-was-then)). A
  document is listed once, with its revisions.
- **A document no answer showed.** A passage a context pack or a stack left out to fit
  its budget is not listed. Neither is a document of a `memory.ask` or `memory.brief`
  in three cases: the ask ended before synthesis, so no model was given a passage; the
  knowledge block dropped the passage at its bound; or the question went to
  whole-document synthesis, which gives the model whole documents.
- **Who read.** A run id on a read is client input: any caller that can read the
  namespace can label a read with a run's id, so the list can hold another caller's
  reads of the namespace's items, and it never names a reader. The label chooses which
  receipts are listed, never whose: a caller who may read a named namespace is listed
  what the run's label read there while the run was open, whoever read it.
- **The agent's own reads over MCP, for a run a plugin's hook opens.** The hook opens
  its run over HTTP, so the run's row names no session's run, and the run lists the
  items of the context packs the hooks requested under its id. The reads the agent makes
  over MCP are filed under the session's run, a second row of the Runs list, which the
  list shows with "Show runs with no memory activity" while that run saved and reported
  nothing. A run the agent opens itself with `run.begin` over MCP lists them
  ([a run opened in an MCP session](#a-run-opened-in-an-mcp-session)).

### What it was served, as it was then

With `include_content`, each revision the run was served carries what the history holds
of it (`served`) and how the history names it (`match`), and each item carries what it
says today (`now`). An item edited, deleted or ingested again since the run still shows
the text the run read.

- **`served`** holds a memory's value or a skill's body in `value`, a document's
  passages in `passages`, each whole as stored, also where a `memory.ask` gave the model
  a cut of it, the stored version, when it was recorded, and `since`:
  `current` when the item is unchanged, `changed`, or `deleted`.
- **`match`** is `hash`, `version` or `nearest_version` when the history holds the
  revision, and `none` when it does not: the revision was not retained, was removed, or
  is withheld from this read. `served` is then absent, and nothing tells those cases
  apart. [What the run was served, as it was then](../architecture/read-receipts.md#what-the-run-was-served-as-it-was-then)
  gives each rung and every removal rule.
- **`now`** says whether today's read serves the item, at which version, and its value
  when the item changed since.
- **`past_time`** on a revision, sent on every answer, says the run read it as recorded
  at another time (a read with `known_as_of`, `as_of`, `version` or `revision`), so it
  was not necessarily the current revision when the run read it.
- **`coverage`**, sent on every answer, says what the answer covers and every reason it
  may be incomplete ([coverage](./memory/past-time-reads.md#coverage)). A run with no
  receipt, and a run that began before the namespace kept receipts, are never
  `complete`: an empty list is not "nothing was served". A namespace's first run is
  one: its own receipts are the namespace's first, so it lists
  `before_retained_history` unless a read landed in the second it began.

A redacted version returns its marker and no text. A key that held a high-sensitivity
version returns `withheld: "high"` and no text, then or now: `memory.get` with `version`
reads it under the role check and the audit of a sensitive read. A call with
`include_content` keeps 200 items and names no other namespace; `keys` (at most 200)
names the items to read, and reaches one a cut answer left out.

```bash
loom history run <run_id> --namespace <namespace> --content
loom history run <run_id> --namespace <namespace> --content --key <memory_key> --fail-incomplete
```

```python
answer = await agent.run.reliance(run_id, include_content=True)
for item in answer["items"]:
    for revision in item["revisions"]:
        served = revision["served"]
        print(item["key"], revision["match"], served and served["since"])
        print("  then:", served and served["value"])
    print("  now: ", item["now"]["value"] if item["now"]["found"] else "not served")
print(answer["coverage"]["summary"])
```

`loom history run` prints the coverage sentence last and, with `--fail-incomplete`,
exits 3 when the answer is not complete. The Python client and the command refuse an
answer with no `coverage` to a call that sent `include_content`, `keys` or `request_id`
(`PastTimeNotAnswered`): a build that does not read those fields answered it. A run id
alone that such a build answers is printed, with a note that the answer carries no
`coverage`, and exits 3 under `--fail-incomplete`.

In the dashboard, **Show as served** in a run's "What this run read" adds two columns:
the text of each revision as served, and what the item says now. A text that is the
nearest retained version carries the badge **Nearest retained version**, each text
carries **unchanged since**, **changed since** or **deleted since**, and a text a later
deletion matches reads "The text matches a deletion and is not shown." The coverage
sentence under the list carries **complete** or **incomplete**. An answer with no
`coverage` to **Show as served** draws no text and says the server did not answer.
**Search as of this run** opens the search page at the time the run completed, or
started while the run is open. The search page reads the page's namespace, so a run of
another namespace has no such button.

### What one request was served

A call that names `request_id` in place of `run_id` lists what that one request was
served in the namespace, with the same fields. It takes no `namespaces`. A request id
that left no receipt in the namespace answers `found: false`.

```bash
loom history run --request-id <request_id> --namespace <namespace> --content
```

```python
answer = await agent.run.reliance(request_id="<request_id>", include_content=True)
```

### The runs an item was served to

`run.list` with `served_key` keeps the runs that were served the item in the namespace:
a memory key, or with `served_kind` a document's source URI (`document`) or a skill's
name (`skill`). The page's other filters apply, the newest 1,000 such runs are read, and
the answer carries a `coverage` block. A run opened in an MCP session is listed by the
session's run when the reads were filed under it.

```bash
loom history run --served-key <memory_key> --namespace <namespace>
loom history run --served-key <source_uri> --kind document --namespace <namespace>
```

```python
page = await agent.run.list(served_key="<memory_key>")
```

In the dashboard, **Runs that read this** in a memory's More menu opens the Runs page on
`/runs?namespace=<namespace>&served_key=<memory_key>`. The page then lists the runs that
were served the memory, shows runs with no memory activity too, and names the key in a
chip that removes the filter. **Runs that were served this**, under a document's preview
in the Library and on a skill's **Fetches** tab, opens the page the same way, with
`served_kind=document` or `served_kind=skill` beside the key.

## What an item's revisions were served to

`run.revision_runs` lists the revisions of one item that Loom served, with the reads of
each, from the [read receipts](../architecture/read-receipts.md), and the runs that read
each, from the run rows of the namespaces the call reads. It answers how widely each
revision of a memory, a document or a skill was read, under how many runs, how those
runs were graded and whether they reported relying on the item. It is experimental,
takes the viewer role, writes nothing, and is refused to a narrowed token: an item's
receipts count reads other users made.

```bash
loom call run.revision_runs key=<key> --namespace <namespace>
loom call run.revision_runs kind=document key=<source uri> since=<ISO time> limit:=20 \
  --namespace <namespace>
loom call run.revision_runs namespace=team-metrics key=metric/active-users \
  run_namespaces:='["alice-home"]'
loom call run.revision_runs namespace=team-kb report_id=<report id>
```

```python
answer = await agent.run.revision_runs("deploy_window")
print(answer["statement"])
for revision in answer["revisions"]:
    print(revision["versions"], revision["receipts"], revision["runs"], revision["readers"])
```

The input:

| Field            | Meaning                                                                                                                                                                                                |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `namespace`      | The namespace that holds the item.                                                                                                                                                                     |
| `kind`           | `memory` (the default), `document` or `skill`.                                                                                                                                                         |
| `key`            | The memory key, the document's source URI or the skill's name: 1 to 4,096 characters.                                                                                                                  |
| `report_id`      | The id of a problem report, sent instead of `kind` and `key` ([problem reports on a revision](#problem-reports-on-a-revision)).                                                                        |
| `since`          | The start of the window, at its whole second. Unset: 30 days before `until`.                                                                                                                           |
| `until`          | The end of the window. Unset, or later than now: now. An `until` inside a second ends after that second.                                                                                               |
| `limit`          | The revisions listed, 1 to 50, 10 by default.                                                                                                                                                          |
| `run_namespaces` | Other namespaces whose run rows are read, at most 100 (`@me` is the end user's personal collection). Each needs the viewer role, else the call is refused with 403. Empty: the item's namespace alone. |

`since` must be before `until` and before now, and the window spans at most 190 days,
as long as a receipt is kept; a call outside either rule is refused with 422. The
answer's `since` and `until` are the window that was read.

A revision is one content: versions that hold the same content are one revision, by the
rule `run.reliance` groups a run's revisions with. A past revision is never rebuilt from
the item's latest value. For a document a revision is the revision number the receipt
stored. A key that several users' rows hold is one item, whose revisions are told apart
by content. Each element of `revisions` carries:

| Field                               | Meaning                                                                                                                                                                              |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `versions`                          | The stored versions of the content, ascending, as decimal text. Empty for a revision the record holds by its content alone.                                                          |
| `written_at`                        | For a memory, the time its lowest version encodes. Null when that version is no write time, and for a document and a skill, whose versions are revision numbers.                     |
| `comparable`                        | True when the revision has a version. False for one held by content alone and for the unrecorded entry: it cannot be named in a comparison.                                          |
| `revision_recorded`                 | False for the one entry that holds the reads whose revision was not recorded: a passage hit, a read whose notes disagreed, or a version that two or more revisions list.             |
| `first_served_at`, `last_served_at` | The first and the last read of the revision in the window.                                                                                                                           |
| `receipts`                          | The reads of the revision.                                                                                                                                                           |
| `unlabelled_receipts`               | The reads that named no run.                                                                                                                                                         |
| `runs`                              | The distinct run labels on the reads, an MCP session's own run apart.                                                                                                                |
| `runs_readable`                     | The runs whose row exactly one of the namespaces read holds.                                                                                                                         |
| `grades`                            | The readable runs by grade, under the keys `pass`, `fail` and `ungraded`. A run with no grade, or with a stored grade that is neither `pass` nor `fail`, is `ungraded`.              |
| `reported`, `retrieved_only`        | For a memory, the readable runs stored in the item's namespace whose report (`memories_used`) names the key, and those whose report does not. Null for a document and a skill.       |
| `reliance_unknown`                  | For a memory, the readable runs stored in another namespace: a report names keys of its run's own namespace, so such a run cannot report the item. Null for a document and a skill.  |
| `runs_elsewhere`                    | The runs with no row in the namespaces read: stored in a namespace the call did not name, erased, or never opened. The answer holds this count of them and nothing else.             |
| `runs_ambiguous`                    | The run labels that rows of two or more of the namespaces read hold. Such a label takes no grade and is not listed.                                                                  |
| `flags`                             | A list of `{code, title}`. `repeated_failures`: two or more readable runs of the revision were graded `fail`. `problem_reported`: a problem report names it (admins only).           |
| `reports`, `resolved_reports`       | For a namespace admin, the reports that name the revision and those it resolved ([problem reports](#problem-reports-on-a-revision)); else null.                                      |
| `runs_listed`                       | The 50 readable runs served the revision most recently, newest first, each with `namespace`, `run_id`, `status`, `grade`, `grade_source`, `graded_at`, `duration_ms` and `reported`. |
| `session_runs`                      | The distinct MCP sessions that read the revision under the session's own run ([MCP sessions](#mcp-sessions)). Such a run holds no grade.                                             |
| `readers`                           | How many readers the reads ran as. A reader is the user a read ran as, else the token's subject, in lower case. Reads that ran as no user under one token are one reader.            |
| `statement`                         | The same facts in sentences.                                                                                                                                                         |

The revisions are ordered by their last read, newest first, and the first `limit` are
listed. `revisions_total` counts every entry, the unrecorded one included. The answer's
own `statement` says the window, how many revisions the record holds and what was left
out.

Every run count of a revision is exact, and three sums hold:

- `runs_readable + runs_elsewhere + runs_ambiguous = runs`;
- `grades.pass + grades.fail + grades.ungraded = runs_readable`;
- for a memory, `reported + retrieved_only + reliance_unknown = runs_readable`.

A run that was served two listed revisions counts under each. A read under no run and a
read under an MCP session's own run are in none of these counts. A grade is read when
the call is made: a run graded later, or graded again, moves between the counts on the
next call. A listed run's `grade` and `graded_at` are empty while it is not graded, and
its `reported` says whether its report names the key, for a memory and a run stored in
the item's namespace, and is null otherwise. A revision's `statement` says each count
that is not zero and each flag.

### Runs stored where the call did not read

A run row is stored in the namespace its `run.begin` named, which need not be the
namespace of the items the run read: an agent that works in a personal namespace and
reads a team's definitions stores its runs at home. Such a run is counted under
`runs_elsewhere` and takes no grade, and the count is the same whether the run's row
exists or not. A coding-agent plugin's hook labels the reads of a session and grades
nothing, so the runs it opens read `ungraded` until something grades them. To see the
runs, name the namespaces that hold them in `run_namespaces`, each of which the caller
must be able to read as a viewer, and grade them with `run.grade`. A named namespace
the caller may not read refuses the whole call: a name is never skipped. A run read
from another namespace is graded like any other and counts under `reliance_unknown`.

What the counts hold and leave out:

- **Reads by an inspecting client are left out**: the dashboard, the assistant and the
  inspecting command line look at an item and are not served it
  ([the consumer](../architecture/read-receipts.md#the-consumer)). A read by an
  evaluation or a script counts, and so does a read whose request named no client.
- **A run opened inside an MCP session is not counted under the item.** The session's
  reads carry the session's own run, so they count in `session_runs`, and a run the
  agent opened with `run.begin` in that session is another row with its own grade.
- **A run label is client input.** `runs` counts distinct labels, which any caller that
  can read the namespace can set, so it is a count of labels and not of graded runs.
- **No content, no content hash and no reader's identity** is in the answer.

What the answer leaves unknown:

- **`found: false`** means the record holds no served read of the item in the window.
  An item that was never served and one that does not exist answer alike.
- **`revision_recorded: false`** means those reads cannot be assigned to a revision.
  They are one entry, which counts in `limit` and in `revisions_total`.
- **`comparable: false`** means the record has no version for the revision.
- **A null `written_at`** means the version does not encode a write time.
- **A null `revisions_total`** means the item has more than 512 served pairs of version
  and content in the window: the oldest are left out, `truncated` is true and the total
  is not known. `truncated` is also true when there are more revisions than `limit`.
- **Reads older than the receipts' lifetime** and reads that wrote no receipt
  ([what gets none](../architecture/read-receipts.md#what-gets-none)) are not counted.

The reads of the record take the item's range of the table's sort key inside the window,
so their cost grows with the item's own receipts and not with the namespace's. The read
of the run rows grows with the run rows of the namespaces read. Each runs under the
caller-shaped caps, as `run.reliance` does: an item read too often for one call answers
422 and says to send a shorter window, and run rows past a cap answer 422 and say to name
fewer run namespaces or send a shorter window. A failed read fails the call; no answer
carries a zero for a count that was not read.

### Problem reports on a revision

A [problem report](../architecture/knowledge-reports.md) stores the version and the
content hash its reporter read, so it names one revision of a memory key or of the
namespace's own document. For a namespace admin, the role that reads the reports queue,
the answer counts the reports on the item under the revision each one names:

| Field                        | Meaning                                                                                                                                                         |
| ---------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `reports` on a revision      | `open` (reports in state `open`, `taken` or `needs_evidence`), `closed` (`resolved` or `dismissed`) and `ids`, the ids of up to 20 of them, newest filed first. |
| `resolved_reports`           | The ids of up to 20 reports this revision resolved, newest filed first: the revision is the one listed revision that holds the report's `resolution_revision`.  |
| `reports_on_other_revisions` | The reports on the item that name no listed revision.                                                                                                           |
| `reports_truncated`          | True when the item has more than 500 reports: the counts cover the 500 filed most recently.                                                                     |

A report is tied to a revision by what it states, against the revisions the answer
lists:

1. the report's content hash equals a listed revision's: that revision;
2. else exactly one listed revision holds the report's version: that revision;
3. else the report counts under `reports_on_other_revisions`.

A report counts apart when it names a revision outside the window or past `limit`, a
version two listed revisions hold, or no version at all. A report's hash is the hash of
the value its reporter was served, which for some values (an object with a null member,
an empty nested object, a float with no fraction) differs from the stored hash the read
record holds; such a report is tied by its version or counts apart. A report is never
tied through the run it cites: that run may have read other items. A report on a
mirrored copy of a document at the same address is in no count, since a mirrored copy
has no read record in the namespace. `open` plus `closed` over the listed revisions,
plus `reports_on_other_revisions`, equals the reports read. A revision that a report in
any state names carries the flag `problem_reported`, and the statements say the counts.
A revision's statement counts every report it resolved among the reports read;
`resolved_reports` lists the newest 20 of them, and no field carries that count.

For a caller who is not an admin of the namespace `reports` and `resolved_reports` are
null on every revision, `reports_on_other_revisions` is null, `reports_truncated` is
false and no flag or sentence mentions a report, so the answer does not say whether a
report exists. The fields are null for every caller on a skill, which no report names,
and on the entry whose revision was not recorded. The answer holds a report's id, state
and version numbers, never its words. A harm label (`memory.outcome`) is counted
against a memory key with no version: it is in none of these counts and sets no flag.

A call can name a report in place of the item: send `report_id` with no `key` and no
`kind` (both together are refused with 422). The report is read under the rule of
`knowledge.reports.get`, so its reporter and the namespace's admins open it. The answer
is the one for the memory key or document the report is about, with `report`: its
`report_id`, its `state`, `target_version` (the version it named, empty when it named
none) and `resolution_revision` (the version that resolved it, empty while unresolved).
A reporter who is not an admin reads `report` and the revisions, with null report
counts. `found` is false when the record holds no read of the item in the window. A
report that opens no item answers `found: false` with no revision, empty `kind` and
`key`, and a `reason`:

| `reason`                       | Meaning                                                                                                                                                                                          |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `report_not_found`             | No report with this id is in the namespace, or the caller may not read it or the address of what it is about. `report` is null, and the answer is the same in each case.                         |
| `report_names_no_item`         | The report says knowledge is missing and names no item. `report` holds its id and state.                                                                                                         |
| `report_names_a_mirrored_copy` | The report is about a mirrored copy of a document, which has no read record in the namespace. The namespace's own document at the same address never stands in. `report` holds its id and state. |

The named run namespaces are checked before the report is read, so a refusal does not
depend on the report.

## Comparing two revisions

`run.compare_revisions` puts two revisions of one item side by side: for each, the runs
that were served it and not the other, by grade, with the pass share and its
uncertainty, the durations, and the agents, environments, models and consumers of those
runs. It reads the record and the run rows `run.revision_runs` reads, takes the viewer
role, writes nothing, and is refused to a narrowed token. It is experimental.

```bash
loom call run.compare_revisions namespace=team-metrics key=metric/active-users \
  baseline=<version> compared=<version>
loom call run.compare_revisions namespace=team-kb kind=document key=handbook/leave.md \
  baseline=3 compared=4 task_set:='{"model":["m-large"]}'
```

```python
answer = await agent.run.compare_revisions(
    "metric/active-users", baseline, compared, task_set={"model": ["m-large"]}
)
print(answer["statement"])
print(answer["note"])
```

**Naming a revision.** `baseline` and `compared` each hold one version of a revision, as
decimal text: copy it from the `versions` of a `run.revision_runs` answer. A memory
version is larger than a JSON number carries exactly, so a number is refused. A revision
that `run.revision_runs` marks `comparable: false` has no version and cannot be named.

**The task set.** `task_set` holds up to 20 exact values for each of `agent`,
`environment`, `model` and `consumer`, as the run rows hold them. An empty list takes
any value, and an empty string in a list takes the runs that recorded none. The filter
applies to both sides. `run_namespaces`, `since` and `until` mean what they mean on
`run.revision_runs`.

**A side.** `baseline` and `compared` each hold the runs that were served that revision,
were not served the other, have exactly one run row in the namespaces read and are
inside the task set:

| Field                                               | Meaning                                                                                                                                                                              |
| --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `versions`                                          | The revision's versions, as decimal text.                                                                                                                                            |
| `runs`                                              | The runs of the side.                                                                                                                                                                |
| `grades`                                            | Those runs under `pass`, `fail` and `ungraded`, which sum to `runs`. A grade is read when the call is made.                                                                          |
| `pass_share`                                        | `pass` over `pass` plus `fail`, rounded to 4 places. An ungraded run is counted and takes no share; with no graded run the share is null, never 0.                                   |
| `pass_share_interval`                               | `low` and `high`: the 95% Wilson interval of the share over the graded runs; null when none is graded.                                                                               |
| `reported`, `retrieved_only`, `reliance_unknown`    | For a memory, the runs by reliance as `run.revision_runs` counts them; they sum to `runs`. Null for a document and a skill.                                                          |
| `duration_ms_p50`, `duration_ms_p90`                | The 0.5 and 0.9 quantiles of the durations above 0, each a duration one of the runs holds (the one at position ⌊q × n⌋ of the n in ascending order, from 0). Null when none has one. |
| `runs_without_duration`                             | The runs that hold no duration; they take no quantile.                                                                                                                               |
| `values`                                            | For each of `agent`, `environment`, `model` and `consumer`: `top`, up to ten values with the runs of each, the most frequent first, and `other`, the runs with any other value.      |
| `runs_examined`, `runs_elsewhere`, `runs_ambiguous` | The run labels served this revision and not the other; those with no row in the namespaces read; and those that rows of two namespaces hold, which take no grade.                    |
| `session_runs`                                      | The MCP sessions that read the revision under the session's own run, which holds no grade.                                                                                           |
| `cost`                                              | What the side's runs cost in agent execution, where that was recorded: see [the cost of a side](#the-cost-of-a-side).                                                                |

Beside the sides the answer holds `served_both`, the run labels that were served both
revisions; `outside_task_set`, the runs with one readable row that the task set left
out; `differs`, the fields among `agent`, `environment`, `model` and `consumer` whose
sets of values are not equal on the two sides (empty unless both hold a run);
`cost_not_included` and `shared_preparation`, which say what a side's cost leaves out;
`suites`, the [regression suites' result sets](#suite-result-sets-of-the-two-contents)
of the two contents; a `statement` that says the same counts in sentences; and a `note`.

**The sums.** On each side `pass`, `fail` and `ungraded` sum to `runs`, and for a memory
so do the three reliance counts. Over both sides, the `runs_examined` sum to the `runs`,
plus `outside_task_set`, plus the `runs_elsewhere`, plus the `runs_ambiguous`.

**What the interval is.** The interval is the range a pass share over that few graded
runs is compatible with: 8 passes in 10 graded runs read 0.4902 to 0.9433. It describes
one side. It is not a test of the difference between the sides, and two intervals that
do not overlap do not show that one revision caused the other grades.

**An association, not a cause.** The runs of the two sides differ in more than the
revision they were served: they ran at other times, on other tasks, and often on other
models. `differs` and `values` show the differences the run rows record, and the `note`
says the limit on every answer. The answer has no field that ranks the sides.

**What is in neither side.** A run that was served both revisions is counted under
`served_both`, whatever its row holds. A run that was served neither is not seen at all.
A run stored in a namespace the call did not read, erased or never opened is counted
under `runs_elsewhere`: name its namespace in `run_namespaces` to compare it. An MCP
session's own run counts under `session_runs`. An execution is counted from the run rows
alone, so one that a procedure's ledger also records counts once.

**Not found, and refusals.** A version no revision of the record holds answers
`found: false` with null sides and `missing` naming `baseline`, `compared` or both,
whether or not the item exists. `truncated` is true when the item has more than 512
served pairs of version and content in the window: the oldest are not read, so a shorter
window may hold a version that is missing. Two versions of one content are refused with
422, and so is a version that two revisions hold: name another version of the revision.
A named namespace the caller may not read refuses the whole call. The reads run under
the caller-shaped caps: a record read past one answers 422 and says to send a shorter
window, the read of the run rows 422 and says to name fewer run namespaces or send a
shorter window, and the read of the cost 422 and says to send a shorter window or a
narrower task set. A failed read fails the call: no answer carries an unknown cost or no
suites for a read that failed.

### The cost of a side

Each side holds `cost`, what its runs cost in agent execution:

| Field                 | Meaning                                                                                           |
| --------------------- | ------------------------------------------------------------------------------------------------- |
| `runs_with_cost`      | The side's runs whose cost is known.                                                              |
| `runs_cost_unknown`   | The side's other runs. With `runs_with_cost` it sums to `runs`.                                   |
| `turns`               | The recorded turns of the runs with a known cost.                                                 |
| `agent_execution_usd` | What those turns cost in USD, rounded to 6 places. Null when no run of the side has a known cost. |

**What it covers.** A run's cost is the priced turns recorded for the run's session, in
the run's namespace, from the run's start to its end, both instants included: the turns
[`run.get`](#budgets) sums for one run. A turn is counted under one run at most.

**When a run's cost is unknown.** A missing cost is unknown and is never printed as 0. A
run's cost is unknown when the run:

1. names no session;
2. has not ended;
3. shares any part of its window, a single instant included, with another run of the
   same namespace and session among the run rows the comparison read: a run on either
   side, one served both revisions, one outside the task set, or a row of a label two
   namespaces hold. A row that has not ended lasts until the call for this check;
4. has no recorded turn in its window;
5. has a turn in its window with no price.

A run of the same session that was served neither revision is not seen by the
comparison, so a known cost can include turns such a run made inside the window.

The cost is read by a statement of its own, after the one that counts a side's runs.
Each statement also returns a digest of the labels of the side's runs. When the two
digests differ, a run entered or left the side between the two statements, and the
side's cost is unknown on that call, whatever that run cost: `agent_execution_usd` is
null and `runs_cost_unknown` equals `runs`. The other side keeps its cost. The next call
reads both statements again.

**What it leaves out.** The figure is agent execution only. `cost_not_included` names
the work it does not cover (`capture`, `extraction`, `curation`, `embedding`, `indexing`
and `serving`), and `shared_preparation` is `not attributed`: work done once for both
revisions is charged to neither. Both fields are on every answer, found or not. The
answer holds no cost for one run, no average and no difference between the sides.

### Suite result sets of the two contents

For a memory, an administrator of the item's namespace is also answered `suites`: one
entry for each [regression suite](regression-suites.md#result-sets-in-a-comparison-of-two-revisions)
revision that holds a result set recorded for the content of either revision.

| Field                  | Meaning                                                                                                                                                           |
| ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `suite`, `revision`    | The suite's name and the suite revision the sets were recorded for.                                                                                               |
| `baseline`, `compared` | For that side's content: `sets`, the result sets the suite revision holds, and `passed`, `failed` and `unavailable`, the cases of the newest set. Null when none. |

Entries are ordered by suite name, then newest suite revision first. At most 50 are
listed, and `suites_truncated` says when more exist. An empty list means no set matched.
`suites_note` says how sets are matched on every answer that carries `suites`: by the
content hash the read record stored for the revision, so a set recorded under another
hash of the same value is not shown, and a revision whose hash the record does not hold
has no sets. An administrator whose role could not be verified on a call is answered as
any other caller.

To any other caller, for a document or a skill, and on an answer that is not found,
`suites` is null, `suites_note` is empty and no sentence mentions suites: the answer
does not say whether a result set exists. The counts are all the comparison shows;
`knowledge.suites.results` names the cases.

## What each client records

What a run holds depends on the client that opened it: how the run is opened, which
reads carry it, what it reports as relied on, and who grades it. The third column is a
summary; [what is listed](#what-is-listed) is the reference for which reads carry a run.

| Client                                              | How a run is opened                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Which reads carry the run                                                                                                                                                                                                                    | What the run reports as relied on                                                                                                                                                                                                                                     | Who grades                                                                                                               |
| --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| The Python SDK's run scope (`agent.run.scope(...)`) | The scope begins the run on entry and completes it on exit.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Every call made inside the scope.                                                                                                                                                                                                            | The keys its `memory.ask` answers cited, and the keys the application names with `used(...)`.                                                                                                                                                                         | Nobody on its own: the application or a pipeline calls `run.grade`.                                                      |
| The TypeScript, Rust, Go and Ruby SDKs              | The application calls `run.begin` and `run.complete`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | The calls of a client, or a single call, bound to the run id.                                                                                                                                                                                | What the application sends as `memories_used`.                                                                                                                                                                                                                        | The application or a pipeline.                                                                                           |
| The Java and .NET SDKs                              | The application opens and closes the run over HTTP; these clients hold no run method.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | The calls of a client bound to the run id.                                                                                                                                                                                                   | What the HTTP call to `run.complete` sends as `memories_used`.                                                                                                                                                                                                        | The application or a pipeline.                                                                                           |
| A coding-agent plugin                               | A hook opens one run for a session over HTTP at the first prompt, under an id built from the session id (or the id `run.begin` answers instead), with the session id as the run's `session_id` and the prompt as its goal. A hook completes it at the session's end. A session that went [off the record](integrations/claude-code.md#off-the-record) marks its run `metadata.off_record` (with `off_record_spans`, its count of off spans), and while it is off the goal is `(off the record)`: `run.list(memory_activity="with")` keeps such a run, and the Runs page shows it with an **Off the record** badge and reads its goal as "Goal withheld: off the record". | The two `context.pack` requests of the hooks, which name the run id and the session id in their body: the primer at the session's start and the prompt recall. The reads the model makes over MCP are filed under the MCP session's own run. | Nothing: the hook completes the run with `outcome: "none"` and no `memories_used`, and sends the keys the session's Loom tools served as `recalled_keys`.                                                                                                             | Nobody: no hook grades. A pipeline that started the session can ([grade runs from CI](../guides/grade-runs-from-ci.md)). |
| A bare MCP client                                   | The session's own run opens at its first run-scoped call ([MCP sessions](#mcp-sessions)). A run the agent opens with `run.begin` is another row.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | The session's reads, under the session's run.                                                                                                                                                                                                | The session's run reports nothing. A run the agent opened reports what the agent sends to `run.complete`; `run.reliance` on it lists the session's reads inside its window, and an item's served revisions count those reads under `session_runs`, not under the run. | Whoever calls `run.grade`.                                                                                               |

Whether a key a run reports has a read record under the run's own id follows from the
row:

- **A run of the Python run scope.** Every call inside the scope carries the run, so a
  reported key the scope read is recorded under the run's id wherever the read writes a
  receipt, and reads `reported`.
- **A run opened in an MCP session.** The session's reads are recorded under the
  session's run, which the run's row names. `run.reliance` reads both ids, so a reported
  key the session read while the run was open reads `reported`
  ([a run opened in an MCP session](#a-run-opened-in-an-mcp-session)).
- **A run opened over HTTP by a client that reads over MCP**, as a coding-agent plugin
  does. The reads the model makes are recorded under the session's run, which the run's
  row does not name, so a reported key reads `not_recorded` unless a hook's
  `context.pack` served it.

`not_recorded` is therefore the ordinary state of a key the model read over MCP under a
run a hook opened. A report that compares what a run reported with what it was served
must not count that state as a mismatch.

## Taking back a run's credit

`run.retract_credit` cancels the `used`, `evidence` and `harm` events that a run's
labels wrote: `run.complete(memories_used)`, `memory.outcome` and `memory.outcome_run`
under the run. Use it when a client credited memories the model never read, or when a
run's verdict was wrong. It never deletes anything. Each label gets a compensating event
with the negated count, so the usage totals net to zero and the history keeps both events.
The next `usage_fold` pass writes the memory's reinforcement back from what is left.
Neither a compensation nor the label it cancels is activity: the memory's clock goes back
to the later of the last recall, the newest credit that still counts, and the memory's own
last write, so the decay a boost fades by does not restart.

- `run_id` addresses one run. A writer cancels the labels its own principal posted on
  it, and needs the run's row in the namespace's run ledger: a run the writer cannot see
  answers as not found. A namespace admin cancels every principal's labels, and also
  reaches labels whose run has no ledger row in the namespace, since `X-Loom-Run-Id` and
  `memory.outcome_run` can name a run that `run.begin` never opened there. With neither a
  ledger row nor a label of the run, the call answers as not found. A user erasure writes
  `<erased>` as the run of the labels it scrubs that name one, so a run named `<erased>`
  answers as not found to the run form; the window form still reaches the caller's own
  labels on a run a client named so. When the server cannot read the caller's grants to
  tell whether it is an admin, it answers `503 BACKEND_UNAVAILABLE`, writes nothing, and
  is safe to resend.
- `since` and `until`, instead of `run_id`, address a window of at most 30 days, in any
  run or none. They cancel only the caller's own labels, admin or not. `until` defaults to
  now, and `since` is no earlier than 1970-01-02. A window may run a minute past 30 days,
  so a `since` 30 days before the caller's now passes when that clock runs behind the
  server's. A label's credit time is a whole second. An `until` inside a second takes
  that whole second, so a label credited a moment ago is in the window, and a `since`
  inside a second takes that whole second too. A window's read runs under the
  caller-shaped caps (`LOOM_CH_CALLER_SHAPED_MAX_ROWS_TO_READ` and its time and memory
  peers); one that needs more answers 422, and a later `since` or a shorter window
  narrows it.
- The caller's own labels are those posted under any spelling of its principal: the
  token's subject and each spelling the directory ties to it (the login handle and the
  verified email), in any case, since a label stamps its principal case-folded. Names
  equal under Unicode case folding (`straße@example.test` and `strasse@example.test`)
  are one principal, and their labels are retracted and erased together. The principal
  keeps the token's kind: a person's own token reaches the labels it posted
  (`human:<spelling>`), and a service-account token under the person's spelling, such as
  a trusted caller acting for them (`X-Loom-On-Behalf-Of`) or a
  `loom mint-token --subject <spelling>` token, reaches every `process:<spelling>` label
  of that person, whichever such token posted it. A person's own token does not reach
  the labels a trusted caller whose token is a service account posted for them. The
  trusted caller acting for them, or a namespace admin through `run_id`, cancels those;
  the window form keeps to the caller's own labels, an admin's too. A user erasure
  reaches every kind, an end user's (`human:user:<id>`) among them. When the server
  cannot read those spellings, the call answers `503 BACKEND_UNAVAILABLE` with "the
  caller's spellings could not be read; retry", writes nothing, and is safe to resend.
- A second call over the same labels finds them at zero and writes nothing. A compensating
  event carries the cancelled label's credit time, so a window that covers a run already
  retracted finds that run at zero too.
- A namespace's retractions run one at a time across all server processes, so two over
  overlapping labels never both cancel them. A call that waits more than 10 seconds for
  another answers `503 OVERLOADED`, writes nothing, and is safe to resend. An erasure step
  that rewrites the namespace's usage events holds the same claim for as long as its
  mutation runs, up to `LOOM_ERASURE_MUTATION_WAIT_S`, so a call meanwhile answers
  `503 OVERLOADED` too. A call that finds an update or delete of the usage events still
  running, such as an erasure's in any namespace, answers `503 BACKEND_UNAVAILABLE` with
  `Retry-After: 5` and "a mutation of the usage events is still running; retry", and
  writes nothing too: while one rewrites a label's run and principal, a read could see the
  label without its cancellation. A call that cannot read ClickHouse's mutation queue
  answers the same way with "could not read the mutation queue; retry". A mutation that
  keeps failing stays in the queue, so every call that is not a dry run answers `503`
  until an operator fixes its cause or ends it, as
  [retention and erasure](memory/retention-and-erasure.md#a-mutation-that-keeps-failing)
  describes.
- `dry_run=true` reports the counts and writes nothing, without waiting for another
  retraction in the namespace. One call cancels at most 5,000 labels; `more=true` says
  some are left, and the next call continues. A dry run counts at most the first 5,000
  labels and says so with `more=true`; since it cancels none, repeating it counts the same
  ones.

```python
from datetime import UTC, datetime, timedelta

run_id = "..."  # the id agent.run.begin (run.begin) returned
await agent.run.retract_credit(run_id)  # every label of the run the caller may cancel
# The caller's own labels credited in the last week, counted but not cancelled:
week_ago = datetime.now(UTC) - timedelta(days=7)
preview = await agent.run.retract_credit(since=week_ago, dry_run=True)
print(preview["used_retracted"], preview["events_written"], preview["more"])
```

A retraction reaches only labels that carry a principal, never the server's own usage
events (recalls, an answer's citations); a label with no principal stamped on it is out of
reach. It leaves:

- the `evidence_count` and `recall_count` kept on the memory row, the counts of its last
  write. A read serves the greater of the row's evidence count and one more than the usage
  totals', so the evidence count that `memory.get` serves drops as labels are retracted,
  and the list score's at the usage fold's next pass, down to the row's. A row written
  with folded counts keeps them as that floor: a row an older server's usage fold raised,
  and under the Postgres authority each revision built from a head, which carries the
  head's folded counts into its row;
- a quarantine that negative outcomes triggered;
- the run row's `memories_used`, and the procedure runs `run.complete` recorded from it;
- a label still in another server process's write buffer, which lands within a second, and
  a label posted while the call runs, unless it lands before the call reads; a later call
  cancels either. The process that serves the retraction lands its own buffer first, so
  the call covers every label of an op that answered on that process before the call
  arrived; when a label of that buffer cannot land, or has not landed within what is left
  of the op's latency budget (never less than
  `LOOM_CH_BATCHED_INSERT_BACKGROUND_WAIT_MAX_MS` plus 0.1 seconds, what an insert already
  sending takes to answer), the call answers `503 BACKEND_UNAVAILABLE` before it reads or
  writes, and is safe to resend;
- the labels posted with a token narrowed to one user, such as an end user's token: such a
  token is refused `run.retract_credit`. A namespace admin still cancels a run's labels,
  and a token of the same principal that is not narrowed cancels them in either form. A
  user erasure takes an end user's principal and run off the labels their token posted;
- the labels a user erasure scrubbed: their principal is `<erased>`, and their run id
  too when they have one, so neither form can retract them, and their credit stays in the
  totals.

The 24-hour agent-label gauge sums the net, so it drops by what a retraction cancels, and
reads below zero when the cancelled labels were posted before its window.

## Reflections

`run.complete(reflection=...)` records `what_worked`, `what_failed`, `assumptions`, `lessons`, `improvements` (up to
20 items each), a `confidence` and the `evidence` keys the lesson rests on. It is stored as one memory of type
`reflection` under `reflection:<run_id>`:

- it is embedded, so a later run can find it with `memory.search(memory_type="reflection")`,
  but it is left out of unfiltered search and `memory.ask`;
- `what_failed` and `lessons` need at least one `evidence` key (a 422 otherwise);
- it expires after `expires_in_days` (default 90, `0` = never) unless `memory.verify`
  or a positive outcome renews it;
- a run opened with `role` (planner, executor, critic, or your own word) tags its
  reflection `role:<role>`, so a same-role agent's `memory.search(role=...)` prefers it.

## What happens to the rows a run wrote

`retain` on `run.complete` decides the fate of the memories written under the run:

| `retain`         | Effect                                                                                                                                        |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `keep` (default) | Nothing changes.                                                                                                                              |
| `demote`         | Their confidence is lowered now.                                                                                                              |
| `expire`         | An expiry `LOOM_MEMORY_RUN_COMPLETE_EXPIRE_DAYS` out (default 7) is set with `on_expire=demote`; the `memory_expiry_sweep` worker applies it. |

Pinned, verified, promoted, locked, episodic and reflection rows are kept whatever the
mode, and no mode tombstones anything. The default comes from
`LOOM_MEMORY_RUN_COMPLETE_RETAIN`; an MCP session's implicit run always keeps, since
the transport that closes it cannot judge the work.

The mode reaches the rows the run holds when `run.complete` runs, and the rows a
deferred extraction (`memory.set_from_messages` with `defer`) writes under the run after
the close, as a coding plugin's session end queues them. The close stores the mode it
applied in `metadata.retain`. A queued request whose replay starts after a close with
`demote` or `expire` applies that mode to the rows that replay inserted, once, with the
same exemptions, on the memory row and on the embeddings row that search reads. A fact
the extraction restates without a new version is a row stored before that replay ran,
and is left alone. What the mode does not reach:

- a replay that was running when the run closed keeps the rows it writes after the close;
  a run still active when the replay starts gets its mode from its own `run.complete`;
- a replay that fails or is cancelled after it inserted its rows is retried, and the
  retry restates those rows and leaves them as written;
- a row another write adds under the closed run (a `memory.set` that names its `run_id`)
  stays as written;
- a run closed by the [idle sweep](#a-run-its-client-never-completes) records `keep`,
  until a later `run.complete` replaces that close.

## Graded runs

`status` says the run ended; a grade says whether its result held up. A grade often arrives days later, when CI
passes or a reviewer rejects the pull request. `run.grade` takes `grade` (`pass` or `fail`), a `source` (`maintainer`,
`ci`, `reviewer`, … free text), a `reason` and a `ref` (a URL, a finding key, a check run
id), addressed to one `run_id` or to every closed run of a `session_id` (for example
`pr_1234`). A regrade replaces the verdict; the same verdict from the same source changes
nothing. Active runs are skipped. A pipeline that starts a session grades the session's
runs by `session_id` once its own check has run:
[grade runs from CI](../guides/grade-runs-from-ci.md).

Every memory in a graded run's `memories_used` is counted against the grade. Those
counts are what `memory.proposals` shows beside each fact on trial (a
`memory.set(proposed=true)` row), for the runs that started at or after the proposal's
current text was first written; the earlier ones are counted in `graded_set_aside`
([proposals](memory/writing.md#proposals)). Pass counts mark a proposal ready for independent human review
(`ready`); the listing's `advice` is `ready` with `accept` withheld while a recorded conflict, a
harm report, unread usage counters or a `high` value blocks it, with the
[reasons](memory/writing.md#proposals) beside it. When the namespace owner
sets `proposal_policy.mode` to `auto`, failed counts can reject a proposal. Acceptance
requires an independent human administrator using `memory.proposal_decide` with the hash
of the reviewed content. See [writing memory](memory/writing.md).

`run.list(grade="ungraded")` lists the runs that hold no grade, the open ones included.

## A run its client never completes

A run opened with `run.begin` is closed by its client's `run.complete`. A client that
stops without sending one (a closed terminal, a killed host, a crashed job) leaves the
run `active`, with no duration, where `run.grade` skips it. The `mcp_session_run_sweep`
worker closes such a run once no request has named it for
`LOOM_RUN_IDLE_CLOSE_SECONDS` (4 hours by default; `0` never closes one).

- **Which runs.** An `active` run begun, and last written, before the window, that is
  neither an [MCP session's implicit run](#mcp-sessions) nor a row a worker wrote
  (`environment = 'worker'`, such as a [curator pass](#curator-passes)). A request names
  a run when its request ledger row carries the run's id, under any token and in any
  namespace: a `run_id` in the body, or the `X-Loom-Run-Id` header over HTTP. Over MCP
  a read is labelled with the session's run, so there only a call that passes the
  run's `run_id`, or a `decision.record` that takes the run `X-Loom-Run-Id` claims,
  names it.
- **What the close records.** `status` is `completed` and `metadata.closed_by` is
  `idle`. The close judges nothing: its outcome is `none`, so no memory is credited, and
  the run's memories are kept whatever `LOOM_MEMORY_RUN_COMPLETE_RETAIN` says.
  `completed_at` is the time of the close. `duration_ms` runs from the run's start to
  the last request the request ledger still holds for it, and is 1 when it holds none.
  The dashboard shows the run as "Idle-closed". The close also closes the run's
  [live state](#live-state).
- **A later `run.complete` replaces it.** The client's own close, sent after the sweep's,
  stands as on any closed run: its status, outcome and `retain` apply, and `closed_by`
  goes. A `run.complete` or `run.begin` that lands while the sweep is closing the run
  wins too: the sweep's row is written one second of the nanosecond clock above the row
  it read, which nothing wrote within the idle window, so it stays below any write made
  since at the clock's version. A session brief's summary fill writes one version above
  the row it read, so the sweep's close stands over every fill made since its read.
- **After the close.** `run.grade` lands on the run. A request that names the run again
  does not re-open it; a `run.begin` sent again with its id does.

One pass closes at most 500 such runs, so a backlog drains over several passes. A
deployment that runs no background workers anywhere closes none.

## MCP sessions

An MCP session gets an implicit run without asking: its first run-scoped tool
call begins one, and `DELETE /mcp` or the `mcp_session_run_sweep` worker closes
it (see [MCP](../reference/mcp.md)). A call is run-scoped when its op takes a
`run_id` (`run.*` and `code.*` apart), or when it is a read that writes a
[read receipt](../architecture/read-receipts.md), so a session that only reads
documents has a run too. A write that names no run carries the session's run
(`working_memory.*` and `conversation.update` apart, where `run_id` scopes or
binds the row, and `session.brief_save`, where it names the run whose summary the save
fills), and a read is labelled with it: its receipts, its request
ledger row and its exposure row are filed under it.
[Reading the table](../architecture/read-receipts.md#reading-the-table) names
the calls that are filed otherwise, and those that begin no run.
`knowledge.reports.submit` reads its run in the report's namespace, so a report
about another namespace's item is filed without the session's run, and a report
in the default namespace waits for the run's row inside its latency budget and
is filed without the run when the row is not written by then.

A `decision.record` that names no run carries the run the `X-Loom-Run-Id` header claims
instead, when that run is an active run of the caller in the connection's default
namespace. A header naming a closed run, another principal's run or a run of another
namespace leaves the session's run. The Claude Code plugin sends its `cc-` run in the
header, with the token its hooks began that run under, so a decision recorded through
MCP in a plugin session carries the plugin's run. Recorded in the session's namespace,
it is listed by the run's `run.get` and by the views of the runs linked to the pull
request that run opens. Recorded in another namespace, such as a team decision in the
repository's trunk code namespace, it carries the run too, but those views read the
run's own namespace. A positive check is kept for 60 seconds per MCP session and token,
so a decision recorded in that window can carry a run that closed in it. A connection
without the header, such as the Codex plugin's, names its run with `run_id`; over HTTP a
`decision.record` carries only the `run_id` it names.

`run.begin` over MCP opens a second run under an id of its own, which the
agent passes on its writes. A `run_id` on a read filters to the run's own rows,
so the session's reads name none and stay under the session's run, and the row
of the run that was opened names that run in `metadata.session_run`. The
receipts under the run's own id and under its session's run, made while the run
was open, are therefore the session's reads of that time filed under either id;
a session read filed under `-` or under another run it names is not among them
([reading the table](../architecture/read-receipts.md#reading-the-table)).
`run.reliance` lists them for the namespace that holds the run and for the namespaces
the call names ([a run opened in an MCP session](#a-run-opened-in-an-mcp-session)). A
`run.begin` sent again with the same `run_id` keeps the session it was first
opened in, unless it is sent from another MCP session, which it then names.

That is the session's reads filed under either id, which is not always the run's:

- Two runs open at once in one session name the same session run, so each is
  read with the other's reads.
- A run opened again after it closed keeps its first start (a begin sent again
  after `run.complete` clears the close), so it is read with the session's
  reads made while it was closed.
- A client that reconnects under a new `Mcp-Session-Id` reads under an id the
  run's row does not name.
- A begin sent again from another MCP session replaces the stored id, so the
  first session's reads are no longer tied to the run.

Two runs record no `session_run`. One is opened in a session that has no run:
its calls send no `Mcp-Session-Id`, or its token has no default namespace. The
other is opened over HTTP while its agent reads over MCP: those reads are under
the session's run, and nothing ties them to the run. The coding-agent plugins
work this way: a hook calls `run.begin`, the model calls the MCP tools.

The sweep's first leg closes an active run with
`environment='mcp'` and `metadata.implicit` true whose id is `mcp-` plus 40 hex
characters (the shape only the transport makes); its second leg closes
[a run its client never completes](#a-run-its-client-never-completes). The first
leg closes a run once no call of
its token (of anyone, for a run that records no token) reached it within
`LOOM_MCP_SESSION_RUN_IDLE_SECONDS`. The run sits in the caller's default
namespace, so what its readers see stays there: its goal is the label
`mcp session (<agent>)`, never a call's text (a read's query may reach any
namespace the caller reads), and `memories_written` lists the writes in that
namespace only (the others still carry its `run_id`). Closing it judges nothing:
its outcome is `none` and its memories are kept whatever the server's default
retain mode, so two closes racing for it (the sweep on two hosts, a `DELETE`)
at worst write the same completion twice.

How the run spans web processes. Its id is a hash of the caller's org, the
token's subject and the `Mcp-Session-Id`, so every process of the server names
the same run for the session and no other token can name it by sending the same
session id. A process registers the run on the session's first admitted
run-scoped call and writes the begin row in the background (an awaited insert
would hold that call for seconds on ClickHouse Cloud); a call the gates refuse
writes no run row. Two processes that both find no row each write a first begin,
and the earlier start and its owner win (a first begin's row version counts down from
its start; every later write supersedes it). Each process checks a cached run with the ledger at most once
a minute and re-opens it when a `DELETE` or the sweep closed it in the meantime.
A `DELETE` closes the run whichever process it reaches, by its id; the close
counts every write under that id, whoever closes it. A `DELETE` that reaches
another process before the begin row has landed finds nothing to close, and the
begin then lands an open run that the sweep closes once it goes idle: a short
retry would not cover a begin that takes seconds, and would delay the `DELETE`
of every session that never took a run. A re-opened run keeps its original
`started_at`, so a run closed by the sweep and re-opened later reports a
`duration_ms` counted from the session's first call, gaps included. A check that
finds no row at all, because an erasure deleted it, begins a new run started then,
so no run dated before the erasure comes back.

## Ids the server reserves

Three shapes of `run_id` are the server's, and `run.begin` hands out none of them:

| Shape                         | The row under it                                                                                                              |
| ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `mcp-` and 40 hex digits      | An MCP session's run, which the transport opens and closes ([MCP sessions](#mcp-sessions)).                                   |
| `cur-` and 10 decimal digits  | A curator pass, which only the server writes. The digits are the pass's start in epoch seconds.                               |
| `curq-` and 10 decimal digits | A request for the curator's opinions, which only the server writes. The digits are the second it was filed, in epoch seconds. |

A `run.begin` that supplies an id of one of these shapes opens a run under an id the
server makes for that caller, as it does for an id another user holds. The answer carries
the id to use, and the same begin sent again lands on the same run.

The id of a curator pass or of a request is refused whether or not a row holds it.
`run.complete` and `run.grade` on one answer as for a run that does not exist, and a
grade addressed by `session_id` leaves such a row out. `run.get` and `run.list` serve a
pass's row to whoever may read the namespace's runs. Neither row is an agent's work, so
three reads leave both out: `run.list(grade="ungraded")`, the run count of
`namespace.inventory`, and the runs manifest of a context pack.

### Curator passes

The curator's worker writes one row for each [scheduled pass](../architecture/curator.md#the-scheduled-pass)
over a namespace, so the ledger shows when the curator looked and how the pass ended.
`run.list(agent="loom-curator")` lists a namespace's passes, newest first by default.

| Field                               | A pass's row                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ----------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run_id`                            | `cur-` and the pass's start in epoch seconds.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `agent`, `user_id`, `session_id`    | `loom-curator`, `-`, `-`: the row is the worker's, filed under no user and no session.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `environment`, `goal`               | `worker`, `Curator pass (scheduled)`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `status`                            | `active` while the pass runs, then `completed` or `failed`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `memories_used`, `memories_written` | Empty. `run.list(memory_activity="with")` therefore leaves a pass out.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `metadata`                          | `mode`, `outcome`, `counts` and `unavailable` by section, `duration_ms`, and `findings_stored`: whether the pass stored the namespace's [finding counts](../architecture/curator.md#the-finding-counts), none of which the row holds. It holds no key, value or question. A pass in `assist` mode adds how its model calls ended, the model's [opinions](../architecture/curator.md#the-pass-row) and the proposals it has no opinion on: proposal ids and codes, no value. It also adds `questions`: a count for each code of [the question walk](../architecture/curator.md#the-question-walk), and each question's code under a keyed hash of its gap's id, never the question. |

`agent` is a label any caller's `run.begin` can carry. A row is a pass when its
`run_id` has the reserved shape.

In the dashboard, `/runs?namespace=<namespace>&agent=loom-curator` lists a namespace's
passes: the Runs page starts its agent filter from `agent`, and then shows runs with no
memory activity as well, since a pass has none. The page's default list hides such runs,
so it leaves passes out. A pass is drawn with its run id where another run with no memory
activity says so, and its replay has no note about memory activity and no grade.

The worker also writes one row for each
[request for opinions](../architecture/curator.md#a-request-for-opinions) on chosen
proposals, under a `curq-` id. That row is the worker's own record of the request and no
run a caller reads: `run.list` leaves it out of every page and count, and `run.get` and
`run.reliance` answer `found: false` for its id. `run.retract_credit` reads the id as
one with no row, and a reference to a run under it, in a report, a suite's origin or a
skill's evidence, reads as a reference to no run. The request's state is the `request`
field of the `opinions` section of `curator.status`, which a namespace's administrators
read.

## A link to a run

In the dashboard, `/runs?namespace=<namespace>&run=<run_id>` opens that run's replay. The
address holds the namespace and the run id, and nothing the run recorded. A run of
another namespace than the page's adds `run_namespace=<namespace>`: the page reads the
run, what it read, its grade and its memories in that namespace, names that namespace
beside the run's id, and shows the page's namespace's list under it. The run's recall history and **Search as of this run**, which
read the page's namespace, are not offered for it.

The Runs page keeps the open run in its address: opening a run writes `run`, closing it
removes `run` and `run_namespace`, and neither adds a history entry. A reload reopens the
run, and so does Back from a document, the recall history or a session's code lookups
opened from it. Switching namespace removes `run` and `run_namespace`.

The replay shows what `run.get` answers of the run, under the run's id:

- **The head**, for every run but an `mcp-`, `cur-` or `curq-` one, which have no [live
  state](#live-state): its [state](#states) in words, with the time the state names
  ("Waiting on you: question, asked 12m ago"), whose run it is, its client and its branch.
  A run with no live-state row, which expires 30 days after the run's last report, takes
  its state and client from its run row and names nobody. A run waiting on a question you
  can read has **Answer in Tasks** beside its state, which opens the oldest such question.
  A run whose live state `run.get` could not read says "Couldn't read this run's live
  state." in its place.
- **Summary**: what it did and the items it dropped. The Claude Code and Codex plugins
  fill it from the session's briefs ([a summary from a session
  brief](#change-summary-and-requirements)), so with none their active run reads "Written
  when the run ends." and their closed run "Not recorded: conversation recording is off
  for this session." Any other run with none reads "No summary recorded."
- **Checks**: each check name's newest result, how many in a row ended the same and how
  many failed, then **All check results** with each check's command, summary, source and
  requirement, and the run's **Requirements**, each "covered" or "no passing check".
- **Commits and PRs**: its pull requests, merged or open, with how each is linked ("by PR
  number", "by branch", "by trailer", "by commit"), then its commits, each with its PR, or
  "pushed to trunk", or why it is pending ("Waiting for PR history: an operator turns it
  on", "Waiting for this repository to be indexed", "Not merged yet").
- **Intents**: the files and symbols it edited or declared, with when each was first and
  last reported; after 30 days, "Edited paths are kept for 30 days."
- **Decisions**: each decision recorded under the run, its alternatives and how it was
  answered ([how a decision was answered](tasks-and-decisions.md#how-a-decision-was-answered)),
  with **Open**, which opens the decision's memory.
- **Questions**: each question it asked, its status, whom it is for, and its answer;
  an open one has **Answer in Tasks**, which opens it in its inbox, in the inbox's
  namespace. A question settled by a precedent links the precedent's decision when you
  read its namespace. A run waiting on questions all asked into inboxes you do not read
  says "It waits on a question in an inbox you do not read."

A section shows only when `run.get` answers its field, so against a server without it
the replay shows the run as before rather than an empty section. A section whose part
`run.get` could not read, which it answers empty and names in `degraded`
(`run_get: checks_failed`), says so ("Couldn't read this run's checks, or which
requirements they cover.") rather than drawing it empty.

A run that names its session has **Code lookups in this session** beside its session id,
which opens [the session's timeline](code-index/agent-use.md#a-sessions-timeline) on the
Repositories page from the run's start.

An address that names an agent opens the page on that agent's runs, with the runs that
have no memory activity shown. The page does not write its agent filter to the address:
picking an agent, **Every agent** and **Clear filters** remove `agent`, and so does
switching namespace.

The page reads the run with `run.get` under the reader's own token, whether or not the
list shows it. A run id the namespace holds no run for and a run the reader may not read
show one notice, "No run you can read has this id.", and neither prints the id or the
namespace the address carried. A namespace the reader holds no role on opens the page
that says so, as for [every address](dashboard.md#a-pages-address-and-its-namespace).

## The Loom-Run trailer

A commit can name the run that made it in a `Loom-Run:` trailer. The trailer is opt-in,
per repository unless repositories share a hooks directory (below): `loom git-hook
install` adds a marked block to the repository's `prepare-commit-msg` hook, and the block
writes `Loom-Run: <run id>` into a commit message while the shell that runs `git commit`
holds the run's id in `LOOM_RUN_ID`. A script that starts an agent exports the id
`run.begin` answered. The command needs no server and no sign-in. With only the Python
SDK installed, run it as `python -m loom git-hook install`.

```bash
loom git-hook install          # the checkout in the current directory; --path DIR for another
export LOOM_RUN_ID=triage-1234
git commit -m "Retry the export on a timeout"
git log -1 --format=%B         # ends with: Loom-Run: triage-1234
loom git-hook status           # whether the block is installed and LOOM_RUN_ID is set
loom git-hook uninstall
```

In a Claude Code session the plugin sets the variable: at session start it adds
`export LOOM_RUN_ID='cc-<session id>'` to the file Claude Code names in
`CLAUDE_ENV_FILE`, whose text Claude Code runs before each shell command of the session.
With the block installed, every commit the session makes names its run. The first start
exports the id the plugin derives, before any `run.begin`; when the server answered
another id, the session's next start, at a resume or after a compaction, exports that
one. When Claude Code itself starts with `LOOM_RUN_ID` set to a run id, as a script that
begins a run and starts the agent sets it, the start exports that id instead, so the
session's commits name the script's run, also in a session the script resumes. A start
adds a line only when its id is not the last one the file sets, and the last line wins in
the shell. The plugin sets none on Windows, with `LOOM_RUN_LEDGER=off`, or for a session
that starts off the record. A session that goes off the record later keeps the id in its
shell. Codex and the other clients name no such file, so their commits carry
no trailer unless the shell that runs `git commit` sets the variable. The commits a plugin
reports still resolve by the other rules of
[commits and pull requests](#commits-and-pull-requests): the pull request the run named,
the branch, the pull request's head, or a push to the trunk.

- The run id is the only thing the block writes to git. A value longer than 128
  characters, or holding a character other than a letter, a digit or `.`, `_`, `:`, `-`,
  adds nothing, so a value cannot add a second trailer.
- A message given with `-m` or `-F`, reused with `-c`, `-C` or `--amend`, or written by a
  cherry-pick or a revert gets the trailer, including a cherry-pick or revert that
  stopped on a conflict or ran with `-n` and is committed afterwards. So does the message
  of a `git commit -m` that ends a merge or a squash. A message git prepares for a merge
  or a squash gets none, and neither does a message written in the editor.
- Of these, one that git opens in an editor gets none: a person who clears the text above
  a trailer to abort the commit would commit the trailer alone, since git's test for an
  empty message skips only `Signed-off-by:` lines. So `-e`, `-c`, `--amend` without
  `--no-edit`, and a stopped cherry-pick or revert finished in the editor add none. The
  exception is `GIT_EDITOR=true`, which a coding agent's shell may set so that git never
  waits on an editor: it saves the message as git wrote it, so those messages get the
  trailer. The block reads only `GIT_EDITOR`, which git sets to `:` for the hook when no
  editor opens, so a `true` named by `core.editor`, `VISUAL` or `EDITOR` counts as a
  person's editor.
- A message with no text gets none, so git still aborts a commit whose message is empty:
  `-m ""`, an empty `-F` file or an editor left empty. A `Signed-off-by:` line that `-s`
  adds is not text, as git counts it, so `git commit -s -m ""` still aborts. When no
  editor opens, git keeps lines that start with `#`, so they count as text:
  `-m "#123 Fix the login"` gets the trailer. With `GIT_EDITOR=true`, git drops those
  lines and the diff that `-v` writes below its cut line, so neither counts. A hook
  cannot see `--cleanup`: with `--cleanup=strip` or `commit.cleanup=strip` and no editor,
  a message of only `#` lines commits holding only the trailer. The block takes
  `GIT_EDITOR=:` to mean that no editor opens: with `GIT_EDITOR=:` exported in the shell,
  `-e` on a message of only `#` lines also commits holding only the trailer.
- A commit made while a rebase is in progress gets none, including one made at a stop of
  `git rebase -i`. A rebase replays commits that a person or another run may have made,
  so it leaves each one's trailer, or the lack of one, as it was.
- A message that already has a `Loom-Run:` trailer is kept as it is, so an amended or
  rebased commit keeps the run that made it. Other trailers, such as `Co-Authored-By:`,
  stay in place, and the new trailer goes after them whatever the `trailer.*` git
  settings say.
- The block never fails a commit. It needs git 2.20 or later; an older git commits
  without the trailer.
- The block goes into the hook git runs: the one in the directory `core.hooksPath` names
  when it is set, else in the repository's hooks directory, which its linked worktrees
  share. It goes right after the hook's first line, so a hook that ends in `exec` still
  runs it. A hook that is not a shell script, or is a symbolic link, is left as it is,
  and the command says what to change by hand. With `core.hooksPath` set, `install` warns
  that a tool that manages that directory may overwrite the block.
- When the hook is a file a commit can carry, one the repository tracks (such as a hook
  in a committed `.githooks/` directory) or one in its work tree that git does not
  ignore, `install` says that committing it adds the block for everyone who uses that
  directory.
- An absolute `core.hooksPath` set in the global or system git config names a directory
  that every repository without its own setting runs hooks from. Installing there adds
  the trailer in all of those repositories, not only the one named, and `install` says
  so. A relative value names a directory in each repository's work tree, so only the
  repository named runs the block. One set by `git -c` or a `GIT_CONFIG_*` variable
  applies wherever that variable is set, over a repository's own setting, and nowhere
  else: only a commit made with it runs the block, in any repository when the value is
  an absolute path, and `install` and `uninstall` say so. A git older than 2.26 cannot
  say where the setting comes from, so `install` and `uninstall` say what holds when an
  absolute value comes from outside.
- A `core.hooksPath` in a repository's own config can also name a directory outside the
  repository, such as `~/.githooks` set by a setup script. Every repository set to that
  directory runs the block, and `install` says so.
- Without `core.hooksPath`, a repository's `.git/hooks` can be a symbolic link to a
  directory outside the repository that other repositories link to as well. Every
  repository linked there runs the block, and `install` says so.
- A directory git cannot use, such as one in no repository, one that does not exist or a
  repository git does not trust, is refused with exit 1 and git's own message.
- git skips a hook that is not executable. `install` keeps the mode of a hook it adds the
  block to, and `install` and `status` say when git skips the hook.
- `loom git-hook uninstall` removes only the block, and deletes a hook left with nothing
  else. In a hooks directory other repositories use, it says that they no longer add the
  trailer either.

When the PR history syncs a merged pull request whose body names a run in a `Loom-Run:`
trailer, it records the run as linked to that pull request, and the run's pending
commits made on its branch before it merged resolve to it
([commits and pull requests](#commits-and-pull-requests)). So does a trailer in the
message of the commit that landed the pull request on the trunk, such as a squash
merge's. The run's later commits do not: they carry the same trailer, and resolve by
their own branch, head or push. A run id begun in more than one namespace names no
run. A reader of the history opens the run a trailer names with
`run.get` or [a link to a run](#a-link-to-a-run).

## Every action on every surface

One row an action, one column a surface. A cell that names no way to take the action says why.

| Action                                                       | Op and fields                                                                                                                                                              | MCP                                                                                                                                                          | Python SDK                                                                 | TypeScript SDK                                 | CLI                                                                                                                                                                                        | Dashboard                                                                                                                                                                                                                   | Claude Code plugin                                                                                                                                                                                                                                                                         | Codex plugin                                                                                                                                                                                         |
| ------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------- | ---------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Begin a run with repository, branch, head, task and presence | `run.begin` with `repo`, `branch`, `head_sha`, `base_commit`, `task_id`, `presence`                                                                                        | `loom_run_begin` on the `atomic` toolset; `loom_op` with `op="run.begin"`; accepted but not listed                                                           | `RunClient.begin(...)`                                                     | `client.run.begin(...)`                        | `loom call run.begin`                                                                                                                                                                      | None: a client opens its own run.                                                                                                                                                                                           | Begins the session's run at its first prompt with `repo`, `branch`, `head_sha`, `base_commit` and `presence`; no `task_id`                                                                                                                                                                 | Begins the session's run at its first prompt with `repo`, `branch`, `head_sha`, `base_commit` and `presence`; no `task_id`                                                                           |
| Report live state, waits, checks, commits and a pull request | `run.progress` with `doing`, `turn_open`, `waiting`, `signal_seq`, `last_action`, `repo`, `branch`, `head_sha`, `base_commit`, `task_id`, `checks`, `commits`, `pr_number` | `loom_op` with `op="run.progress"`                                                                                                                           | `RunClient.progress(...)`, `RunScope.progress(...)`, `RunScope.check(...)` | `client.run.progress(...)`                     | `loom call run.progress`                                                                                                                                                                   | None: a client reports its own run.                                                                                                                                                                                         | Reports the turn at each prompt and Stop, `waiting` at a permission prompt or a question the agent asks, `last_action` after tool calls, `doing` where the namespace records conversations, with `signal_seq`; the `checks` each shell call ran and the commits and pull request it made   | As Claude Code, with no wait on a question asked in the session and checks from summary lines only                                                                                                   |
| Read one run                                                 | `run.get` (`state`, `own`, `summary`, `requirements`, `checks`, `check_runs`, `code`, `intents`, `intents_expired`, `decisions`, `questions`)                              | `loom_run_get` on the `all` toolset; `loom_op` with `op="run.get"`                                                                                           | `RunClient.get(...)`                                                       | `client.run.get(...)`                          | `loom runs show <run>`, which also takes the start of a run id or `.` for your run in this worktree; `loom call run.get`                                                                   | The run's replay on the Runs page (`?run=`, with `run_namespace` for another namespace's run): its state, summary, checks and requirements, commits and PRs, intents, decisions and questions                               | None: the plugin reads no run.                                                                                                                                                                                                                                                             | None: the plugin reads no run.                                                                                                                                                                       |
| Report checks from CI                                        | `run.progress` with `run_id` and `checks` whose `source` is `ci`                                                                                                           | `loom_op` with `op="run.progress"`                                                                                                                           | `RunClient.progress(...)`                                                  | `client.run.progress(...)`                     | `loom call run.progress`                                                                                                                                                                   | None: a CI job reports its own checks.                                                                                                                                                                                      | None: a CI job reports its own checks.                                                                                                                                                                                                                                                     | None: a CI job reports its own checks.                                                                                                                                                               |
| List active runs with their state                            | `run.active` with `namespaces`, `repos`, `my_repos`, `with_intents`, `states`, `mine`, `actors`, `clients`, `task_id`, `closed_within_seconds`, `stuck_idle_seconds`       | `loom_run_active` on the `tasks` toolset; `loom_op` with `op="run.active"`                                                                                   | `RunClient.active(...)`                                                    | `client.run.active(...)`                       | `loom runs`, `loom runs --all --state waiting`, `loom runs --watch`; `loom call run.active`                                                                                                | The Runs page's Active tab: your runs and other people's in the namespaces you read, filtered by person, client, state and repository, read again every 15 seconds; the sidebar's Runs badge counts your runs that need you | None: the plugin reads no run.                                                                                                                                                                                                                                                             | None: the plugin reads no run.                                                                                                                                                                       |
| Change the deployment's run settings                         | `/v1/admin/settings.set` with `run_stuck_idle_seconds`, `run_stuck_fail_streak` or `run_presence_scope`, as a platform admin                                               | None: MCP serves no admin route.                                                                                                                             | `DeploymentClient.set_setting(...)`                                        | None: the TypeScript SDK sends no admin route. | `loom settings set run_stuck_idle_seconds <seconds>`, `loom settings set run_stuck_fail_streak <n>`, `loom settings set run_presence_scope <scope>`, run with the deployment's environment | Deployment settings (`/admin/settings`), for a platform admin                                                                                                                                                               | None: the plugin changes no setting.                                                                                                                                                                                                                                                       | None: the plugin changes no setting.                                                                                                                                                                 |
| Record what a run is changing and hear of overlaps           | `run.intent` with `paths`, `symbols`, `diff`, `source`, `summary`, `repo`, `branch`, `run_id`                                                                              | `loom_op` with `op="run.intent"`, which takes the run from the `X-Loom-Run-Id` header when the call names none                                               | `RunClient.intent(...)`, `RunScope.intent(...)`                            | `client.run.intent(...)`                       | `loom call run.intent`                                                                                                                                                                     | None: a client records its own run's intents; the run's replay shows them.                                                                                                                                                  | Sends `paths` before a file's first edit while `run_intent_hook` is on, after it while off, and `diff` after an edit in an indexed checkout, both with `source: edited`, and every file a `git mv` or `git rm` moved; prints each overlap once per run ([before an edit](#before-an-edit)) | As Claude Code                                                                                                                                                                                       |
| Find the runs of a pull request                              | `run.active` with one entry in `repos`, `pr_number`, `closed_within_seconds`                                                                                               | `loom_run_active` on the `tasks` toolset; `loom_op` with `op="run.active"`                                                                                   | `RunClient.active(...)`                                                    | `client.run.active(...)`                       | `loom runs --pr <n> --repo <repo>`; `loom call run.active`                                                                                                                                 | The PR number filter on the Runs page's Active tab, in the repository chosen                                                                                                                                                | None: the plugin reads no run.                                                                                                                                                                                                                                                             | None: the plugin reads no run.                                                                                                                                                                       |
| Close a run with a summary, checks and commits               | `run.complete` with `summary`, `checks`, `commits`, `pr_number`                                                                                                            | `loom_run_complete` on the `atomic` toolset; `loom_op` with `op="run.complete"`                                                                              | `RunClient.complete(...)`                                                  | `client.run.complete(...)`                     | `loom call run.complete`                                                                                                                                                                   | None: a client closes its own run.                                                                                                                                                                                          | Closes the session's run at its end with the session's `checks` and the `commits` made since the run began, at most 50; no `summary` or `pr_number`                                                                                                                                        | As Claude Code                                                                                                                                                                                       |
| Fill a run's summary from a saved brief                      | `session.brief_save` with `run_id`                                                                                                                                         | `loom_op` with `op="session.brief_save"`; `run_id` accepted but not listed                                                                                   | `BriefsClient.save(...)`, with `run_id` or inside a `RunScope`             | `client.session.briefSave(...)`                | `loom call session.brief_save`                                                                                                                                                             | None: the dashboard saves no brief.                                                                                                                                                                                         | Names the session's run in each brief it saves at a compaction and at the session's end                                                                                                                                                                                                    | As Claude Code                                                                                                                                                                                       |
| Choose who sees a run's presence                             | `run.begin` with `presence` (`on` or `off`); `LOOM_RUN_PRESENCE_SCOPE` decides who outside the namespace sees a run that chose `on`                                        | `loom_run_begin` on the `atomic` toolset; `loom_op` with `op="run.begin"`; `presence` is accepted but not listed: the run's person chooses it, not the agent | `RunClient.begin(...)`, which sends `on` unless told otherwise             | `client.run.begin(...)`                        | `loom call run.begin`                                                                                                                                                                      | None: a client opens its own run.                                                                                                                                                                                           | Sends `presence: on` once a session start told the person who sees it; the plugin option `run_presence` or `LOOM_RUN_PRESENCE=off` sends `off`                                                                                                                                             | As Claude Code, with `LOOM_RUN_PRESENCE=off`                                                                                                                                                         |
| Compare runs                                                 | `run.get` once a run, then the runs' `intents`, `checks`, `code` and `state` side by side                                                                                  | `loom_run_get` on the `all` toolset; `loom_op` with `op="run.get"`, once a run                                                                               | `RunClient.get(...)`, once a run                                           | `client.run.get(...)`, once a run              | `loom runs show <run>`, once a run; `loom call run.get`, once a run                                                                                                                        | Compare on the Runs page's Active tab, for 2 to 4 selected runs or a row's task: the files each run edited or declared, its checks, commits and PRs, and outcome                                                            | None: the plugin reads no run.                                                                                                                                                                                                                                                             | None: the plugin reads no run.                                                                                                                                                                       |
| Add a Loom-Run trailer to commits                            | None: git writes it, and the PR history reads it from a merged pull request ([the Loom-Run trailer](#the-loom-run-trailer))                                                | None: the trailer comes from a checkout's git hook, not a call.                                                                                              | None: no method; the SDK's `python -m loom git-hook install` installs it   | None: the TypeScript SDK installs no hook.     | `loom git-hook install`, `loom git-hook uninstall`, `loom git-hook status`; the shell that runs `git commit` exports the run's id in `LOOM_RUN_ID`                                         | None: the hook lives in a local checkout.                                                                                                                                                                                   | Exports the session's run id in `LOOM_RUN_ID` through `CLAUDE_ENV_FILE` at session start, so with the block installed each commit the session makes names its run; none on Windows, with `LOOM_RUN_LEDGER=off` or off the record ([the Loom-Run trailer](#the-loom-run-trailer))           | None: Codex names no environment file, so its commits carry no trailer unless the shell sets `LOOM_RUN_ID`; they link by the pull request the run named, the branch, its head or a push to the trunk |

## Operations

| Operation                                                              | Role   | Does                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ---------------------------------------------------------------------- | ------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run.begin`                                                            | writer | Open a run: `goal` (required), `user_request`, `expected_outcome`, `run_id` (empty or `-`: minted), `session_id`, `role`, `model`, `metadata`, `requirements`, and its [live state](#live-state)'s `repo`, `branch`, `head_sha`, `base_commit`, `task_id` and `presence`. Re-sending the same `run_id` replaces the row and keeps its `metadata.session_run`, or names the calling MCP session's run when sent from another; a supplied id [the server reserves](#ids-the-server-reserves) gets an id of its own. |
| [`run.progress`](../reference/operations/run.md#runprogress)           | writer | Report a run's [live state](#live-state): `doing`, `turn_open`, `waiting`, `signal_seq`, `last_action`, `repo`, `branch`, `head_sha`, `base_commit`, `task_id`; its [checks](#checks), `checks`; and its [commits and pull request](#commits-and-pull-requests), `commits` and `pr_number`. Omitted fields keep. Experimental.                                                                                                                                                                                    |
| [`run.intent`](../reference/operations/run.md#runintent)               | writer | Record what a run is changing (`paths`, `symbols`, `diff`, `source`, `summary`) and answer the other active runs on the same code ([intents and overlaps](#intents-and-overlaps)). Experimental.                                                                                                                                                                                                                                                                                                                  |
| `run.complete`                                                         | writer | Close it once: `status`, `memories_used`, `used_versions`, `memories_delivered`, `recalled_keys`, `outcome`, `reflection`, `retain`, `summary`, `checks`, `commits`, `pr_number`. Not idempotent: completing twice appends usage events twice.                                                                                                                                                                                                                                                                    |
| `run.get`                                                              | viewer | One run with its live derivations, its summary, its requirements with their coverage, its `checks` and `check_runs`, its `code` (commits and pull requests), the decisions recorded under it, its live `state`, whether it is the caller's `own`, its `intents` and whether they expired (`intents_expired`), the `questions` it asked, and on the caller's own run `visible_to` and `cwd`.                                                                                                                       |
| [`run.active`](../reference/operations/run.md#runactive)               | viewer | The runs of the namespace and of the `namespaces` named, each with its state, reason, checks and open questions, the caller's own first, filtered by `repos`, `states`, `mine`, `actors`, `clients` and `task_id`, with the presence of other namespaces' runs in `repos` and, with `my_repos`, the caller's repositories, and with `with_intents` each run's intents ([active runs](#active-runs)). Experimental.                                                                                                |
| `run.list`                                                             | viewer | One page of runs, filtered by `agent`, `session_id`, `status`, `grade`, `q` and `memory_activity` (`with` keeps runs that relied on or wrote a memory or went off the record, `without` the others; filters apply before `limit`).                                                                                                                                                                                                                                                                                |
| [`run.reliance`](../reference/operations/run.md#runreliance)           | viewer | What a run was served, at which revisions, and what its client reported relying on, with one state per item, in the run's namespace and in the `namespaces` the call names ([what a run read](#what-a-run-read)).                                                                                                                                                                                                                                                                                                 |
| [`run.revision_runs`](../reference/operations/run.md#runrevision_runs) | viewer | The revisions of one item that were served in a window, with the reads, MCP sessions and readers of each and the runs that read it, by grade and by reliance ([what an item's revisions were served to](#what-an-items-revisions-were-served-to)). Experimental.                                                                                                                                                                                                                                                  |
| `run.compare_revisions`                                                | viewer | Two revisions of one item compared by the runs each was served: the runs by grade, the pass share with its 95% Wilson interval, the durations and the values of the run rows ([comparing two revisions](#comparing-two-revisions)). Experimental.                                                                                                                                                                                                                                                                 |
| `run.grade`                                                            | writer | Grade a closed run or a session's runs `pass` / `fail`.                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `run.retract_credit`                                                   | writer | Cancel the `used`, `evidence` and `harm` events of a run's labels, or of the caller's labels in a window (`since`, `until`), with compensating events; `dry_run` reports only. Idempotent.                                                                                                                                                                                                                                                                                                                        |

`run.list` pages with `order_by` (start time, duration or memories relied on, each
ascending or descending; `started_desc`, newest first, by default) and `offset` (at most
100,000). `q` keeps runs whose goal, run id or agent holds the text, in any case. `total`
counts every run the filters match, and is null on a full page after the first, where the
page alone cannot tell it.

The full field lists are in the [operations reference](../reference/operations.md#run).
`memory.outcome_run` records one helped / hurt outcome for every memory recalled under a
run, for callers that grade in bulk rather than naming keys.

## Example

The Python SDK's `run.scope` opens the run on entry and closes it on exit. The keys a
`memory.ask` answer cited inside the block, plus any passed to `used()`, become
`memories_used`, each with the version the answer named for it
(`memory_key_versions`) or the `version` of a hit passed to `used()`, sent as
`used_versions`. Once `delivered()` names the keys the client put in front of the model,
only the used keys among them and the cited ones earn credit: the scope sends just those
as `memories_used`, so a server that predates `memories_delivered` credits the same
keys, and `run.completed["undelivered"]` counts the rest. An exception closes the run
as `failed` (outcome negative) and then propagates. Writes inside the block carry the
run's id.

```python
from loom import Agent

async with Agent(org="acme", namespace="support", agent="triage-bot") as agent:
    async with agent.run.scope(goal="Answer ticket 4411: refund policy for annual plans") as run:
        answer = await agent.memory.ask("what is the refund policy for annual plans?")
        run.used("policy/refunds/annual")  # relied on beyond what the answer cited
        hits = await agent.memory.search("refund exceptions for annual plans")
        run.used(hits["results"][0])  # a hit: its key, with the version it prints
        run.delivered("policy/refunds/annual", "policy/refunds/monthly")  # what the prompt showed
        run.final_response = answer["answer"]

    replay = await agent.run.get(run.run_id)
    print(replay["run"]["status"], replay["memories_written"], replay["recalled"])

    # Later, once the customer confirmed the answer was right:
    await agent.run.grade("pass", run_id=run.run_id, source="support-lead")
```

Over HTTP the lifecycle is two calls:

```bash
curl -sX POST "$LOOM_BASE_URL/v1/run.begin" -H "Authorization: Bearer $LOOM_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"support","agent":"triage-bot","goal":"Answer ticket 4411"}'
# → {"run_id":"…","status":"active","started_at":"…","next":"…"}

curl -sX POST "$LOOM_BASE_URL/v1/run.complete" -H "Authorization: Bearer $LOOM_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"support","run_id":"…","status":"completed",
       "memories_used":["policy/refunds/annual"],
       "used_versions":["1765432100123456789"]}'
```

`Agent(auto_run=True)` (or `LOOM_AUTO_RUN=on` in the client's environment) opens a run
lazily on the first memory-plane call, threads every later call through it, and
completes it when the `Agent` closes, with outcome `none`, so it never credits or charges anything. It is off by
default because a write under a run is scoped to it: a restatement of another run's row is stored as a `duplicate`
rather than merged.

## Settings

| Setting                                                       | Effect                                                                                                                                                                                                           |
| ------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_MEMORY_RUN_COMPLETE_RETAIN`                             | The `retain` mode when a call does not name one (`keep`).                                                                                                                                                        |
| `LOOM_MEMORY_RUN_COMPLETE_EXPIRE_DAYS`                        | How far out `retain=expire` sets the expiry (7 days).                                                                                                                                                            |
| `LOOM_RUN_IDLE_CLOSE_SECONDS`                                 | How long no request names an open run before the server closes it (4 hours; `0` = never).                                                                                                                        |
| `LOOM_RUN_STUCK_IDLE_SECONDS`                                 | How long a run with an open turn reports nothing before it reads `stuck` (30 minutes; `0` = never).                                                                                                              |
| `LOOM_RUN_STUCK_FAIL_STREAK`                                  | How many results in a row of one check name that failed or errored make a run read `stuck` (3; `0` = never).                                                                                                     |
| `LOOM_RUN_INTENT_HOOK_ENABLED`                                | Whether the coding plugins call `run.intent` before a file's first edit (on), advertised in `GET /v1/health` as `run_intent_hook`. Off: they record the path after the edit ([before an edit](#before-an-edit)). |
| `LOOM_RUN_PRESENCE_SCOPE`                                     | Who sees the presence of a run outside its namespace: `maintainers` (the default), `readers` or `off` ([who sees a run](#who-sees-a-run)). Advertised in `GET /v1/health` as `run_presence_scope`.               |
| `LOOM_SEARCH_TRACE_LOG_ENABLED`                               | Records every search under its `run_id`, which `recalled` is derived from. Off by default because it logs query text.                                                                                            |
| `LOOM_USAGE_FOLD_ENABLED`                                     | The `usage_fold` worker that turns used / evidence / harm events into ranking.                                                                                                                                   |
| `LOOM_MEMORY_SEARCH_REINFORCEMENT_WEIGHT`, `…_HALF_LIFE_DAYS` | How much, and for how long, reliance lifts a row in search.                                                                                                                                                      |
| `LOOM_CURATOR_ENABLED`, `LOOM_CURATOR_CADENCE_SECONDS`        | The worker that writes [curator pass](#curator-passes) rows (off), and the seconds between a namespace's passes.                                                                                                 |

See [configuration: dedup and expiry](../reference/configuration.md#dedup-and-expiry),
[run coordination](../reference/configuration.md#run-coordination),
[workers](../reference/configuration.md#workers) and
[MemorySearch](../reference/configuration.md#memorysearch).

## Limits

- `memories_used`, `used_versions` and `recalled_keys` take at most 500 entries each;
  `goal` at most 2,000 characters.
- Live state: `doing` at most 300 characters, `last_action` 200, `repo` 300, `branch`
  200, `task_id` 128; `head_sha` and `base_commit` at most 64 hex digits.
- Checks: at most 50 a call and 2,000 distinct check ids a run (calls that land
  together can pass it by their own checks); `run.get` lists the newest 200 and sums up
  each name over its 50 newest results.
- `run.active` takes at most 20 names in `namespaces`, 10 `repos`, 20 `actors` and 10
  `clients`, reads at most 5,000 runs a call and 2,000 runs of other namespaces by
  repository, and lists at most 500. `my_repos` asks for at most 100 repositories, and
  `with_intents` reads at most 5,000 contested files and 5,000 contested symbols and
  answers ten files and 20 overlaps a run. Closed runs are listed for at most a day, or
  30 days with `task_id` or `pr_number`.
- `run.intent` takes at most 200 `paths` of 512 characters, 50 `symbols` of 300, a
  `diff` of 200,000 characters and a `summary` of 200. A call writes at most 200 path
  rows, 250 symbol rows and 500 radius rows, and answers at most 20 overlaps, five
  `their_paths` an overlap and 20 `changed_on_trunk` files.
- Commits: at most 50 a call; `subject` 200 characters, `branch` 200. `run.get`'s
  `code` reads the run's oldest 500 links. The resolver reads 500 pending commits a
  repository a pass, recorded in the last 30 days.
- A key in `memories_used` that does not resolve to a live row earns nothing;
  `used_applied` in the response counts the ones that did.
- `run.complete` is not idempotent. A retried completion double-counts usage events;
  complete once. `run.retract_credit` cancels all of the run's credit, not only the copy.
- The SDK's `run.scope` writes the ledger best-effort: a failed `run.complete` never
  masks the block's own exception, so a run whose completion failed stays `active`
  until [the server closes it](#a-run-its-client-never-completes).
- `turns` and `cost_usd` are 0 when the run has no `session_id` or the client does not
  report turn usage. They count only the turns made while the run was open.
- `run.reliance` takes at most 100 names in `namespaces`, and its 500 items and 32 pairs
  an item cover every named namespace together. With `include_content` it keeps 200
  items, 32 passages a document and 512 versions a key, and takes at most 200 `keys`.
  A document with more passages, or a key with more versions, lists `cut` under its
  kind in `coverage` and leaves `truncated` false: the list holds the item, and `keys`
  reaches no more of it. A revision that names a version older than those 512 answers
  `match: "none"` unless the history holds its content hash. The 32 passages are those
  of the newest ingestions the run read, and a revision whose passages all fall past
  them answers `match: "none"`.
- `run.list` with `served_key` reads the newest 1,000 runs that were served the item,
  those served in the same second in the order of their ids.
- `run.revision_runs` lists at most 50 revisions a call, reads a window of at most 190
  days (30 by default), and reads at most 512 served pairs of version and content of
  the item, the newest first. It takes at most 100 names in `run_namespaces` and lists
  at most 50 runs a revision. Its read of the run rows grows with the run rows of the
  namespaces read; past the ceiling of a caller-shaped read it is refused with 422 and
  asks for fewer run namespaces or a shorter window.
- `run.compare_revisions` compares two revisions a call, over the same window, pairs and
  `run_namespaces` bounds. A task set takes at most 20 values of at most 256 characters
  for each field, and a side lists at most ten values of each.

## Related

- [Trace and resume long runs](../guides/trace-and-resume.md) — checkpoints in working
  memory keyed by `run_id`, and how to trace what a run did.
- [Search and ask](memory/search-and-ask.md) — how reinforcement enters ranking.
- [Tasks and decisions](tasks-and-decisions.md) — `decision.outcome` credits the memories
  a deciding run relied on.
- [Memory architecture](../architecture/memory-architecture.md) — the usage-event fold
  and the tables behind it.
- [Read receipts](../architecture/read-receipts.md) — the revision of an item a run's
  read carried.
- [Run coordination](../architecture/run-coordination.md) — the live-state table, its
  version rule, the state rules and their erasure.
