# Run coordination

A run's live state is what its client reports while the run works: the repository,
branch and head it works on, whether a turn is open, a prompt waiting on the person,
what it is doing and when it last did anything. `loom.run_state` holds it, one row a run
begun with `run.begin`. A run's checks are the test and lint commands it reported with
their results, one row a check id in `loom.run_checks`, kept as evidence. Readers of the
run's namespace read both with `run.get`, which computes a state label from them, and
with `run.active`, which lists many runs with theirs. A run's intents are what it reports
changing, the files and symbols, in `loom.run_intents`; `run.intent` writes them and
answers the other live runs on the same code. Outside its namespace a run is seen only
when its person chose presence: its repository's maintainers see its presence fields,
and other readers of the repository's code index an overlap that names only their own
side. A run's links tie the commits it made to the pull requests they landed in, one row
a commit in `loom.code_run_links`, which the PR history worker resolves; `run.active`
lists the runs of one pull request from them. This page describes the tables, the
version rule every live-state write follows, how a call names its run, how the state is
computed, how checks are summed up and cover requirements, how one read lists the runs
of several namespaces, how commits are linked to pull requests and a pull request's runs
are found, how `code.why` reads a line back to the runs behind it, how `code.catch_up`
lists what merged in an area with those runs, how a decision records the way its answer
came and whom it was for, how intents meet, who sees a run, the statements that measure
use, the erasure of the rows and how two builds serve the tables side by side. What a
caller sends and reads is in [live state](../features/runs.md#live-state),
[checks](../features/runs.md#checks), [active runs](../features/runs.md#active-runs),
[intents and overlaps](../features/runs.md#intents-and-overlaps),
[who sees a run](../features/runs.md#who-sees-a-run) and
[commits and pull requests](../features/runs.md#commits-and-pull-requests).

## Tables

| Table                 | Holds                                                                                                                                                                               | Key                                                                    | Why this key                                                                                                                                                                                                                                                                                                    |
| --------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.run_state`      | one row a run begun with `run.begin`: its repository, branch, task, turn, wait and what it is doing                                                                                 | `(org, namespace, run_id)`                                             | `run.progress` and `run.get` read one run by the whole key; a read of the active runs of a few namespaces is a key prefix                                                                                                                                                                                       |
| `loom.run_checks`     | one row a check a run reported: its name, command, result, summary, the requirement it covers and when it ran                                                                       | `(org, namespace, run_id, check_id)`                                   | every read is of one run's checks, a key prefix; the check id last, so a resent check replaces its own row                                                                                                                                                                                                      |
| `loom.run_intents`    | one row a key a run reports changing, for each principal that reports it: a file, a symbol, or a file that calls a symbol it changes, with when the key was first and last reported | `(org, repo_id, path, symbol, namespace, run_id, source, kind, actor)` | every overlap read asks for the rows on some files of a repository, or of some symbols no index placed in a file, whatever the run or namespace: the key leads with `repo_id` and `path`, and the caller's reach is applied after the read; `actor` last keeps each principal's rows its own for a user erasure |
| `loom.code_run_links` | one row a commit a run reported, and one marker a pull request the run named or a trailer named it in                                                                               | `(org, repo_id, pr_number, namespace, run_id, sha)`                    | the resolver and every PR read are of one repository's pull requests or its pending commits (`pr_number` 0), a key prefix; a run's own read goes through a bloom index on `run_id`                                                                                                                              |

`loom.run_state` is a `ReplacingMergeTree(version)`
(`schemas/migrations/233_run_state.sql`). It has no partition: a partition on a time
column would split the versions of one run, whose `updated_at` moves with every report.
Its granules hold 256 rows, not 8192: every report and every begin reads one run by its
whole key under `FINAL`, which reads one granule of each part. Over 100,000 rows in five
parts, a point read read 1,487 rows and 59 KB at 256 against 54,894 rows and 2.25 MB at
8192 (`bench/run_coordination_seed.py --point-reads`). Rows expire 30 days after their
last write, and no read relies on the expiry: a read of one run is a point read by its
key, takes the run's status from its run row, and leaves to `state_of` how recent its
reports are. A bloom index on `repo_id` lets a read across namespaces find the runs of one
repository under `FINAL`. Engine, TTL and erasure are listed with the other run tables in
[storage layout](storage-layout.md#runs-tasks-and-leases).

`loom.run_checks` is a `ReplacingMergeTree(version)` too
(`schemas/migrations/239_run_checks.sql`), partitioned by the month a check ran, with no
TTL: checks are evidence, kept until erasure. The server clamps `ran_at` to the 30 days
before it receives the check and the 5 minutes after (`check_ran_at`), so a client's
clock never creates a partition of its own and one call of 50 checks writes to at most
three, the window's months. The versions of a derived id carry one `ran_at` and share a
partition; a client's id resent with another `ran_at`, or one the clamp replaced, can
span two, which `FINAL` still collapses, since it merges across partitions.

Its granules hold 1,024 rows. A read of one run's checks (the limit's count on every
report, `run.get`'s rows) reads about one granule in each part that holds the run's key
range, and partitions never merge with each other, so what it reads grows with the
months the table keeps: about the parts times the granularity. Over 2,000,000 checks in
14 monthly partitions (`bench/run_coordination_seed.py --table run_checks --days 395`),
the count read 352,075 rows and 5.36 MB at 8,192 (36 parts), 60,039 rows and 867 KB at
1,024 (48 parts) and 12,348 rows and 93 KB at 256 (49 parts), each in 11 to 12 ms. The
summaries of 5,000 runs took 137 ms a slice at 8,192, 177 ms at 1,024 and 537 ms at
256, which is why the table stops at 1,024.

`loom.run_intents` is an `AggregatingMergeTree` (`schemas/migrations/243_run_intents.sql`):
a key reported again merges, `first_seen` keeping its `min` and `last_seen` its `max`
(`SimpleAggregateFunction` columns), the identity columns any value, which is the run's,
and `branch`, `summary` and `subagent` the last one written. `actor`, the principal that
reported the key, is the last column of the key: it is the run's person except on a
service run, whose intents any writer of the namespace reports, and two principals'
reports of one key stay two rows, so a user erasure by `actor` finds every row and
summary the person wrote. Its key leads
with `repo_id` where every other run table leads with `namespace`: an overlap is a
question about the code, asked across the runs of every namespace that work in a
repository, and an index on `namespace` first would read every namespace's rows to answer
it. Each read binds `org` and `repo_id`, and an answer drops
every run in a namespace the caller does not read (`_readable` in
`server/tasks/app/run_intent.py`). A symbol no code index placed in a file is stored with
`path` `''`, so a read of unresolved symbols is a key prefix as well. Rows are
partitioned by the day of `last_seen` and expire 30 days after it (`ttl_only_drop_parts`):
a key reported on two days sits in two partitions, which never merge, so the read joins
them and the older day's part expires on its own. A bloom index on `run_id` serves `run.get`'s read of one run's intents inside the
repository prefix. Reads group by the key without `actor`, with the columns' own
functions: the table's `FINAL` written out, every principal's rows of a key read as one,
except that the overlap read takes a key's `summary` from its row seen last (`argMax` by
`last_seen`): the rows of two days or two principals never merge, and rows not yet merged
come in no fixed order.

`repo_id` is the 10-hex id a remote names (`repo_id_of` and `repo_tag` in
`server/code/domain/index/remote.py`), the id the coding plugins compute from the
`origin` remote. It exists whether or not the repository is in the code index; a run
that names only `owner/name` or a code namespace gets the id the code registry holds for
it (`server/tasks/app/repo_ref.py`, `resolve`), and a known id gets the registry's
`owner/name`. Both come only from a repository whose trunk code namespace the writer may
read (`readable_repo_namespace` in `server/code/app/repo_scope.py`): any other answers as
one the registry does not hold, so a reference never confirms that a restricted
repository exists or names its owner.

Small enumerations (`status`, `presence`, `waiting`) are `LowCardinality(String)` checked
by the wire models, not `Enum8`: a later value needs no `ALTER`, and a reader maps a
stored value it does not know to its safe default, `''` for `waiting` and `off` for
`presence` (`known_waiting` and `known_presence` in `server/tasks/domain/run_states.py`).
`client` is `LowCardinality(String)` too, and free-form: the begin's `environment`, else
its `consumer`, cut to 64 characters.

Questions are rows of `loom.tasks`, the task inbox's table, which keeps its key
`(org, inbox, task_id)`. Migration `248_tasks_question_columns.sql` adds three columns
ClickHouse computes from a question's `brief` on every insert: `q_run_namespace` and
`q_run_id`, the asking run, and `q_addressed_to`, the person the question is for. Each is
`''` on a task of another kind. They are `MATERIALIZED`, so no build names them in an
insert (`TASK_FIELDS` leaves them out and `TASK_READ_FIELDS` adds them for reads), and a
row an older build inserts carries them too. A bloom index on `q_run_id` serves the reads
of one run's questions. A question's `kind`, `inbox`, `namespace` and brief are the same
in every version of its row, since no op edits or moves a question, so the question reads
filter them in `PREWHERE` under `FINAL` and filter `status` and `is_deleted`, which
change, after it.

## Live state

Three writers write the row, each a whole row with every column:

- `run.begin` (`write_begin_state` in `server/tasks/app/run_progress.py`), concurrently
  with the run row's insert. It carries the reported fields of the stored row, so a
  retried begin does not reset a live run, and the first begin's principal stays the
  run's `actor`. Another writer whose begin reaches the run (a run filed under no user is
  any writer's to re-open) opens it again but sets none of its state: the repository,
  branch, commits, task, client and `presence` stay as the run's person left them, as a
  report from that writer would be refused. A begin that opens a new run row reads no
  state row: none belongs to it, and its clock version stands above any row an erased
  run left behind. A failed write fails the begin: the begin is idempotent and its
  clients send it again, while a begin that answered success without the row would leave
  the run without its repository and presence choice for its whole life. A begin that
  sends no `presence` keeps the stored choice, so a retry never turns presence on, and a
  run no begin chose for stores `off`: a client that never asked its person, such as a
  coding-agent plugin without the presence notice, publishes nothing. The Python SDK's
  `RunClient.begin` and `RunScope` send `on` unless told otherwise. A begin sets the
  repository only while the run has no repository id, as a report does: a reference
  that resolves to less, such as an `owner/name` while the code registry cannot be
  read, never erases a known one.
- `run.progress` (`handle_run_progress`): the reported fields over the stored row
  (`merge_progress` in `server/tasks/domain/run_states.py`), accepted on an active run
  from the run's own person in any of their spellings, or from any writer for a service
  run (`state_writer_ok`). A report that carries checks and no state field, from the
  run's own person on an active run, writes the stored row with only `last_activity_at`
  moved, one version up (`touched`): a check is activity, not a live signal. From any
  other writer, a CI job's token among them, it writes no state row.
- The close (`write_close_state`), called by `run.complete` and by the idle close of
  `server/tasks/app/run.py` (`_complete`): the closed status, no open turn and no wait.
  The idle close leaves a row written inside the idle window it judged the run in: a
  begin or a report that landed after the sweep read the run row keeps the run's state
  open. A failed write is noted (`run_state: close_unwritten`) and the close stands: by
  then the close has credited the run's usage, which a retry would count again, and
  every reader takes the status from the run row.

An MCP session's run and a curator's (`is_reserved_run_id` in
`server/tasks/domain/session_runs.py`) get no row.

A begin or a report that names a Loom task id (a UUID) also stores the task's inbox in
`task_inbox` when the writer may read the task (`task_inbox_of`), so a later read of the
task is a read by its whole key `(org, inbox, task_id)`. A begin or a report reads the
task only when the run's `task_id` changes, never on a retry or a poll. A begin reads
it, and resolves a repository the run does not have yet, concurrently, after the stored
row and outside its sequential scope; a begin that opens a new run row reads no stored
row, so it starts them at once. Any other `task_id` stores `''`.

Free text is cleaned before it is stored: `clean` in `server/tasks/domain/run_text.py`
drops control characters, replaces every credential-shaped span with `[redacted]`
(`mask_high` in `server/memory/domain/sensitivity.py`) and then cuts to the field's
limit, so a cut never leaves half a credential. `masked` in `server/tasks/app/run_text.py`
then stores a text (`doing`, `last_action`) that a blacklist pattern of the namespace
matches as `''`, counts the hit and names the field in the answer's `skipped`. The names a
run reports (`branch`, `task_id`, and the `owner/name` a repository reference spells) go
through `clean` alone: an emptied branch or task would leave a run nobody can place. The
run row's own texts go through `masked_texts`, which stores them as `masked` does and
names nothing: each requirement's text a `run.begin` sends, the `done` and `dropped`
texts of a `run.complete` summary, and the items a session brief adds to the summary
(`_begin_texts`, `_close_summary` and `fill_summary_from_brief` in
`server/tasks/app/run.py`); a `dropped` item so emptied is left out.

### The version rule

Every write reads the row it builds on under `own_write_reads()` (`server/core/ch.py`)
and inserts with an explicit version (`insert_state` in
`server/tasks/store/run_state.py` refuses a row without one, since the column's default
is ClickHouse's own clock). A begin that opens a new run row has no row to build on and
reads none:

| Writer                              | Version                                                 |
| ----------------------------------- | ------------------------------------------------------- |
| `run.begin`                         | `max(clock_ns, stored.version + 2 + MAX_SIGNAL_GAP)`    |
| `run.complete`                      | `max(clock_ns, stored.version + 2 + MAX_SIGNAL_GAP)`    |
| the idle close                      | `stored.version + 1`, from the `run_state` row it read  |
| `run.progress`                      | `stored.version + 1 + gap`, the gap `<= MAX_SIGNAL_GAP` |
| `run.progress` on a run with no row | `1`, over a seeded row at 0 with no signal              |

A read that a write is based on must be sequentially consistent: a plain read after a
write can land on a replica that has not fetched the newest part, and a version computed
from the older row is not above the stored one, so `FINAL` would drop the write without
an error. The scope costs two Keeper transactions a point read on a replicated table
(`ProfileEvents['ZooKeeperTransactions']` of the statement in `system.query_log`), so a
report makes four.

`run.progress` draws a rate-limit bucket of its own (`run.progress` in
`server/core/ratelimit.py`): by default 50 reports a second for a namespace and 150 for
an org, so reports never spend the `default` bucket a run's begin and close draw from.
A report costs ClickHouse about 16 ms of CPU, 15 of them the two `FINAL` point reads
(8 ms the live state's, 7 the run row's). On one 32-core host running ClickHouse with every
table replicated and its own Keeper, the server and the load, 250 reports a second
answered at p99 361 ms. At 500 a second ClickHouse took about 18 of the cores, its
statements slowed from p50 17 ms to 72 ms, and the server answered 503 `OVERLOADED` as its
connection pool ran out (`bench/run_coordination_seed.py --progress-rate`): that rate needs
ClickHouse CPU beyond such a host, which a second server on it does not add.

A begin or a client's close takes one version above the most a report computed from the
row it read, or from an older one, can take (`lifecycle_version` in
`server/tasks/domain/run_states.py`), so under `FINAL` the lifecycle row stands whatever
the insert order: a late report cannot open a closed run again or close an open one. The
clock alone would not give this: a re-begin carries the run's stored `signal_seq`, so
the first report after a re-begin of a run idle for a week moves its version the week's
gap, about 0.6 seconds of the nanosecond clock, past the begin's, and a close within that
time would sit below the report. Lifecycle writes more than the cap apart, about 2.6
seconds, take the clock.

`turn_open` and `waiting` follow the client's `signal_seq`, not the arrival order. The
client stamps each turn or wait change with a number that grows within the run
(milliseconds since the epoch); a value with an older `signal_seq` than the stored one is
not applied, and the stored `signal_seq` is the larger of the two. The gap
(`signal_gap`) is the growth of the stored `signal_seq`, capped at 30 days, the table's
TTL: two reports computed from the same row then take different versions, and the newer
signal wins under `FINAL`. The last tool of a turn and the turn's end race this way: the
tool's report stamped 99 and the reply's stamped 100 leave the turn closed in either
order, also when the session resumes after a night idle. Two reports whose signals are
both 30 days or more past the stored one both take the cap and tie. The cap also bounds
how far a report reaches past the row it read, which a begin or a client's close stands
above. Two reports with the same signal, or none, tie as well: the one inserted last
stands and the other's fields are lost. A client that stamps each turn or wait value
with a new signal, as the Python SDK's run scope does, loses only a `doing` or
`last_action` that way and sends it again with the next report; a turn or wait value
sent without a signal applies in arrival order.

Before the run's first signal is stored there is no stored `signal_seq` to grow from, so
the gap is 0: two reports computed from that row take one version, and the one inserted
last stands whatever its signal, its turn and wait values with it. A client therefore
sends its first turn or wait report alone and sends the next once it has answered. The
Python SDK's run scope does: `RunScope.progress` waits for the report the scope sent on
entry while that report is in flight.

### Status comes from the run row

`run_state.status` is copied from the `agent_runs` row the writer read, and every read
takes the status of the run row, never the copy: a build that predates the table closes
runs without writing it. A run row with no live-state row (begun by such a build, or
before the migration) gets one from its first `run.progress`
(`_seed` in `server/tasks/app/run_progress.py`): `presence` `off`, since the run's client
never chose, the run's `environment` as its client, and the caller's principal as its
`actor`, since the run row holds none. The first writer of the namespace that reports
the run's state owns it from then on. The seeded row starts at version 0 with no
signal, since the run row read carries neither, so the report writes it at 1 (the gap is
0 before a run's first signal): any begin or close takes the clock and stands above it.

## How a call names its run

`run.progress` and `run.intent` act on the run `resolve_run` names
(`server/tasks/app/run_resolve.py`): the run the call's `run_id` names in the call's
namespace, else, for `run.intent`, the run the `X-Loom-Run-Id` header claims, else 422
`RUN_REQUIRED`. `run.progress` refuses a `run_id` of `-` or blank at validation (422), so
the header never names the run a report writes. The transports bind the header's value
for the request (`set_claimed_run` in `server/observability/run_context.py`): over HTTP
always, over MCP on each request except a connection to the `assistant` toolset, whose
header carries an answer's id. Only `resolve_run` reads it: every other call labels its reads
with the header or the session's run and acts on no run through it. The run row is read
with sequential consistency, so a run begun a moment ago on another replica is found, and
the live-state row is read beside it under the same scope.

A claimed run is a claim, not an address: one that is absent, out of reach, reserved or
closed answers `RUN_REQUIRED`, never 404, so a client that guessed a stale run is told to
name one and a refusal never confirms that a run exists.

A run id is an address, and every run the caller cannot reach answers 404 with one
message, never 403, so an answer never confirms that such a run exists:

- no run of that id in the call's namespace (the transport admitted the caller there as
  a writer, so a run of another namespace is one of these);
- a run outside a narrowed token's read scope (`_run_in_scope` in
  `server/tasks/app/run.py`);
- an MCP session's run or a curator's (`is_reserved_run_id`), which the server opens
  and which has no live state; their ids are refused before any read
  (`refuse_reserved`).

## States

`state_of` in `server/tasks/domain/run_states.py` computes the label, its reason and
since when, at read time; it is never stored. The first rule that holds wins:

| Rule                                                                               | State, reason                       | Since                                    |
| ---------------------------------------------------------------------------------- | ----------------------------------- | ---------------------------------------- |
| the run row is `completed`, `failed` or `cancelled`                                | that status, twice                  | the close                                |
| the run has an open question                                                       | `waiting_on_person`, `question`     | the oldest open question                 |
| the run's task is blocked on a person                                              | `waiting_on_person`, `task_blocked` | the task's last change                   |
| `waiting` is `permission` or `asked_in_session`                                    | `waiting_on_person`, that wait      | when the wait started                    |
| the run never reported (`live_signal_at` null)                                     | `unknown`, `no_live_signal`         | the run's start                          |
| one check name's latest `settings.run_stuck_fail_streak` results failed or errored | `stuck`, `repeated_failure`         | that streak's first failure              |
| `turn_open` is false                                                               | `waiting_on_person`, `turn_ended`   | the turn's end                           |
| `turn_open` is true and nothing was reported for `settings.run_stuck_idle_seconds` | `stuck`, `idle`                     | when that window passed                  |
| otherwise                                                                          | `working`, `''`                     | the last turn change or the first report |

`run.get` (`run_story`) and `run.active` pass the run's check summaries and, for a run
whose row is active, what it waits on (`Waits`, read by `run_waits` in
`server/tasks/app/run_progress.py`):

- **Open questions.** `open_counts_by_run` in `server/tasks/store/questions.py` reads one
  row per asking run and question namespace: the count, the oldest `created_at`, and that
  question's id and inbox (one tuple `argMin`, ties broken by id). A question asked with
  `to` waits in its inbox owner's namespace, so a run has a row for each namespace its
  questions wait in. `waits_of` sums the count and takes the oldest time over every row:
  waiting is a fact of the run, the same for every reader of its namespace, so a routed
  question counts whether or not the reader reads the namespace it waits in. Rows are
  matched to runs by `(q_run_namespace, q_run_id)`, never by the run id alone.
- **The run's task.** `task_waits` in `server/tasks/store/repo.py` reads the task the row
  names by the `tasks` key `(inbox, task_id)`, with the inbox `task_inbox_of` stored when
  the run named the task, and keeps it when it is blocked on `human`. A row with no
  `task_inbox` (a task id that is no Loom task, or a task the writer could not read) has
  no task wait. As for a question, the wait counts for every reader of the run's
  namespace, whether or not the reader reads the task's. Never by `task_id` alone: it
  sits past `inbox` in the key and has no skip index, so that read would scan every task
  of the org on each poll.

A null `turn_open` (a client that cannot tell when a turn ends) never reads `turn_ended`
or `idle`, and a run that never reported reads `unknown` however old it is, never
`stuck`. Either setting at 0 turns its rule off. The flag is advisory: Loom never stops,
reassigns or messages a run.

## Checks and coverage

A call's checks go through three steps in `server/tasks/app/run_progress.py`.
`check_drafts` keeps one check an id, the last copy a call sends, with its texts through
`clean` and `ran_at` clamped. A check sent without an id gets `derived_check_id`: the
first 32 hex digits of the SHA-256 of its run id, cleaned name, cleaned command and
`ran_at`. The cleaned command, so the id never hashes a credential span, and not the
blacklist's verdict, which a pattern added before a resend would change.
`admit_checks` judges the limit on those ids alone. `check_rows` then builds the rows of
an admitted call: the run's identity tuple from its `agent_runs` row, the writer's
`label_actor()` as `actor`, a `source_class` from `source_class_for` with the default
its `source` names (`observed` for `hook`, `asserted` for `agent`, `external` for
`ci`), and `command` and `summary` stored empty when a blacklist pattern of the
namespace matches them (`run_text.blacklisted`), each so emptied named in `run.progress`'s
`skipped` as `checks[<i>].<field>: blacklisted`. `run.complete` has no `skipped` and
names none, as for its summary's texts. Every row of a call takes one nanosecond
version.

`source` picks the class as a memory write's `source_trace` does: the request names the
path a check came through, and the server maps the path to a class, so `hook` stores
`observed`, a class no request may declare by name. That lifts no check above what its
writer could store already. `observe.record`, the hook endpoint, stores `observed` rows
for any writer of the namespace. `observed` and `asserted` stand alike
(`CLASS_STANDING` in `server/memory/domain/standing.py`), so `hook` gains nothing over
`agent`, and `external` is a downgrade any request may declare. No reader ranks or
admits a check by its class, and `source`, which `run.get` answers, stays the client's
claim.

The limit is read before any write, under `own_write_reads()`, so a check stored a
moment ago on another replica counts. `counts` in `server/tasks/store/run_checks.py`
reads the run's distinct ids and how many of the call's it holds in one statement over
the run's key prefix, `uniqExact(check_id)` and
`uniqExactIf(check_id, check_id IN {ids})`. It needs no `FINAL`: the count of distinct
key values is exact over unmerged versions. `run.progress` reads it beside the run row
and the state row; `run.complete` after the run row, only when the close carries
checks. When the ids the run lacks would take it past 2,000, the call refuses with 409
`RUN_CHECKS_LIMIT` (`RunChecksLimitError` in `server/core/errors.py`, which carries
`held`) and writes nothing; a call refused so checks no text against the blacklist.
Nothing orders two calls on one run, so calls that land together are each judged
without the other's ids and can pass 2,000 by their own checks, at most 50 a call: the
limit bounds how far one run grows, which needs no lock held from the read to the
insert across server processes. `run.progress` then inserts the checks and its
state row concurrently, in one task group whose first error it raises as is.
`run.complete` admits and inserts the checks before the close writes anything or counts
any usage, so a refused close or a failed insert closes nothing, and a close that fails
after them leaves checks that a retry with the same ids replaces. Both inserts use
`batched_insert_settings()` and are answered once written. `run.get` reads the checks
without sequential consistency, so one served by another replica can miss them until
that replica fetches the part.

The table is keyed by the check id, not written with an insert deduplication token,
because a coding plugin sends a session's checks again when the session ends, hours
after each was first reported and past any deduplication window: a key replaces the
resent row whenever it lands.

`summaries` is the one statement that sums up checks; every reader of several runs calls
it with their `(namespace, run_id)` pairs, which `query_all_sliced` binds a slice at a
time. It groups by run and check name, so a slice never splits a row, and answers
`max(ran_at)`, the count of every `fail` and `error`, the newest failure
(`maxIf`), the requirement ids named, and the newest pass of each requirement
(`maxMapIf`). It folds the streaks in SQL from the name's 50 newest results
(`groupArraySorted`) with `skipped` ones removed, so no result array leaves ClickHouse:
`latest_result`, `streak_n` (results equal to the latest, from the newest),
`failing_n` (results that failed or errored, from the newest) and when that failing
streak started. `check_summaries` in `server/tasks/domain/run_states.py` maps each row
to a `CheckSummary` and reads the epoch `maxIf` answers over no row as none.
`tests/unit/test_run_checks_store.py` checks the statement against a pure reference over
200 generated result sequences.

`coverage` marks a requirement covered when some check name's newest pass naming it is
later than that name's newest failure: a check naming it passed and no later check of
the same name failed or errored. `recent` reads the run's newest 200 checks for
`run.get`'s `check_runs`.

## The fleet read

`run.active` (`handle_run_active` in `server/tasks/app/run_active.py`) lists the runs of
the caller's namespace and of each named namespace that `readable_subset` admits, a name
it does not admit left out rather than refused. Five statements answer it, none of
which reads `loom.agent_events`:

1. `namespace_states` in `server/tasks/store/run_state.py` reads `loom.run_state FINAL`
   by the sort-key prefix `(org, namespace)`, newest activity first, at most
   `FLEET_ROWS` (5,000) rows and one more that sets `truncated`. It filters no run id:
   the server's own runs, an MCP session's and a curator's, have no row
   ([live state](#live-state)).
   Status, close time, task, client, actor, repository and branch are mutable, so their
   predicates sit in `WHERE`, after `FINAL`: a run closed over an older active row is
   not read as active, and one begun again is, and the read covers the closed rows the
   table keeps for 30 days as well as the active ones. Over 100,000 rows of 20
   namespaces, 5,000 of them active, each of 50 reads of every namespace read 125,888
   rows in the 392 granules the key prefix selects, with a p99 of 80 ms and 76 MB at most
   (`bench/run_coordination_seed.py --runs 100000 --active 5000 --fleet-reads 50`). Each
   optional filter is a fixed fragment over its own parameter, kept only when the call
   sends a value.
2. `run_heads` in `server/tasks/store/runs.py` reads the run rows of those pairs, a
   slice at a time, four slices at once, with `ACTIVE_HEAD_COLUMNS`: the status (the
   truth, since a build that predates live state closes the run row alone), the start,
   the first 200 characters of the goal and the working directory the metadata names,
   but not the summary and requirements, which a listed run never shows. A pair with no
   run row was erased and is not listed.
3. `run_checks.summaries` reads the check summaries, alongside the run rows, of the
   pairs whose state or row needs them: those that reported live state and those
   whose live-state row is closed. An active run that never reported reads `unknown`
   whatever its checks.
4. `open_counts_by_run` and `task_waits` read, alongside, what every candidate row waits
   on ([states](#states)), each a slice at a time, four slices at once: the run ids
   through the `q_run_id` bloom index, with `use_skip_indexes_if_final_exact_mode = 0`
   (every version of a question carries the same `q_` columns, so the bloom skips no
   granule that holds a version of a matched key), and the task pairs by the sort key. A
   run shown as presence is read by its whole live-state row's pair, kept apart
   (`WAIT_KEYS`) before its presence facts drop its task.
   The live-state status does not narrow this read: the run row decides which runs are
   active. A closed live-state row, a candidate only for a call with a closed window or a
   pull request, is active by its run row alone when a build that predates live state
   began the run again.

Python then computes each state with `state_of`, keeps the runs that are active by
their run row or closed within the call's window, applies the `states` filter, and
sorts: the caller's own runs (`own`, the run's `actor` among `own_actor_spellings`)
first, then `STATE_ORDER` (waiting on a person, stuck, working, unknown, closed), each
newest activity first. Only the runs that the cut to `limit` keeps are built into
answers. Only own rows carry `cwd` and `visible_to`. `mine` with no spelling, or
`repos` that resolve to no id, match no run and send no statement. Closed runs are listed
for at most a day (`CLOSED_WITHIN_ANY`), or 30 days for one task's or one pull request's.

With `repos`, or `my_repos` (the repositories of the caller's own active rows, the
`MY_REPOS` most recently active), and `run_presence_scope` not `off`, another
statement reads the runs of other namespaces in the repositories whose presence the
caller may see ([who sees a run](#who-sees-a-run)): `repo_states` reads
`loom.run_state FINAL` with `org` and the namespaces already read excluded in
`PREWHERE`, and `repo_id IN`, `presence = 'on'` and `status = 'active'` in `WHERE`, after
`FINAL`, through the `repo_id` bloom index, newest activity first, at most
`PRESENCE_ROWS` (2,000) and one more that sets `truncated`. It runs beside the
namespace read, except under `my_repos`, whose repositories come from that read. The
request is priced as shape `presence` (`OP_SHAPE_BUDGETS_P99_MS`). Each row is tiered as
soon as it is read, one shown as presence keeps only its `PRESENCE_STATE_COLUMNS`, and
its run row is read with `PRESENCE_HEAD_COLUMNS`, which hold no goal, summary,
requirement or directory. A call with `pr_number` reads none: it lists only the runs
linked to that pull request, tiered on their own
([runs of a pull request](#runs-of-a-pull-request)), and `repos_read` says `pr_filter`.
A call filtered by `task_id` reads none either: presence never shows a run's task, and
`repos_read` says `task_filter`. Neither, nor scope `off`, asks a grant for this read or
reports an audience: each answers `none`. `repos_read` answers each repository asked
for, with the caller's audience and why no presence was read. The scope is read once per
call, so the tiers, the causes and `presence_scope` of one answer agree.

A listed run answers `open_questions`, the count its state was computed from, and
`oldest_question` from its rows whose namespace the caller reads: the call's namespaces,
and the other question namespaces checked once, together, with `readable_subset` (a
namespace whose check cannot run is not read). A listed run's own namespace is checked
with them when it is outside the call's, as for a pull request's run. A reader of a
run's namespace therefore sees that the run waits on a question routed into a namespace
the reader does not read, and since when, and nothing that names that question: its id,
inbox and namespace stay out of the answer, as `run.get`'s `questions` leaves it out. A
run shown as presence answers `open_questions` and the state its waits give, read from
its whole live-state row before its presence facts drop its task, and never
`oldest_question`: the namespaces of its questions are not checked.

With `with_intents`, the runs the cut keeps carry their intents (`board_intents` in
`server/tasks/app/run_board.py`). `path_counts` counts each listed run's files in its
own repository and keeps ten, each run bound with its repository, a slice at a time,
from the oldest listed run's start on: its live state's start, or its run row's for a
run with no live state. While a listed run is active, two `contested` statements
(`server/tasks/store/run_intents.py`), run concurrently, return the files and the
symbols of the listed runs' repositories that two live runs or more hold
(`HAVING uniqExact(namespace, run_id) >= 2`), each with every live run's row on it, at
most `CONTESTED_ROWS` (5,000) keys each; a statement that returns that many sets
`truncated` and notes `contested_paths_cut` or `contested_symbols_cut`. A live run is
active, of a namespace the call reads or, while the scope is not `off`, of another
namespace with presence on and activity within the hour. The live set can outgrow one
bound field, so each statement holds it as a subquery of `loom.run_state FINAL` rather
than a bound list, and reads no intent row older than the oldest live run's start, so
the day partitions before it are skipped. A board that polls therefore reads the keys
that are shared, never every intent of every run. Each listed run's rows on those keys
are classified against the other runs' (`shared_pairs` in
`server/tasks/domain/intents.py`, by `run.intent`'s rules; of two rows that make one
overlap and tie, the one at the first file by name, so every replica answers the same),
ranked, and projected to the other run's tier, at most 20 a run, with no other run's
summary. The request is priced as shape `intents` whenever it reads intents, with or
without presence.

The board's cost grows with the active runs and with how far back the oldest live run
began. Over 20,000 runs of 20 namespaces in 10 repositories, each repository holding a
million intent rows of finished runs over 30 days, and each active run 20 files and 5
symbols, two of the files and one symbol drawn from 50 shared ones, a call with `repos`
and `with_intents` that lists 500 runs read (`bench/run_coordination_seed.py --table board --runs 20000 --active 5000 --namespaces 20 --repos 10 --intents-per-repo 1000000 --board-reads 20`):

| Active runs | Oldest live run                                 | Rows read a call | Each contested statement               | Handler p50 / max |
| ----------- | ----------------------------------------------- | ---------------- | -------------------------------------- | ----------------- |
| 1,000       | began today                                     | 0.48 million     | 160,000 rows, 47 ms at p99, 30 MB      | 379 / 415 ms      |
| 1,000       | began 20 days ago                               | 14.7 million     | 7.1 million rows, 174 ms at p99, 66 MB | 465 / 496 ms      |
| 1,000       | began 25 days ago, closed by the previous build | 17.8 million     | 8.8 million rows, 173 ms at p99, 77 MB | 444 / 466 ms      |
| 5,000       | began today                                     | 0.76 million     | 223,000 rows, 146 ms at p99, 57 MB     | 827 / 1,018 ms    |
| 5,000       | began 20 days ago                               | 13.4 million     | 6.5 million rows, 225 ms at p99, 99 MB | 903 / 968 ms      |
| 5,000       | began 25 days ago, closed by the previous build | 16.4 million     | 8.0 million rows, 168 ms at p99, 96 MB | 815 / 886 ms      |

The presence read scanned 15,600 rows with 1,000 active runs and up to 27,000 with
5,000, in 22 to 53 ms at p50 (one read took 283 ms), and a call with `repos` alone took
300 ms at p50 with 5,000. Most of a board call's time is Python's: with 5,000 active
runs its statements took 510 ms of an 800 ms handler, and the answer for 500 runs is
3.7 MB. Ten callers polling every 15 s read 9 to 12 million rows (500 to 670 MB) a
second once the oldest live run is weeks old, and 0.3 to 0.5 million while every one
began today.

## Links from commits to runs

```mermaid
flowchart LR
    P["run.progress, run.complete<br/>(commits, pr_number)"] -->|"record"| L["loom.code_run_links"]
    B["a merged PR's body<br/>(Loom-Run: trailer)"] -->|"record_trailers, at ingest"| L
    H["PR history, items,<br/>the repository's mirror"] --> R["resolve_pending,<br/>each code_pr_history pass"]
    L -->|"pending commits"| R
    R -->|"linked, moved, direct"| L
    L -->|"for_run"| G["run.get code"]
    L -->|"for_prs, direct_for_shas"| V["views_for_links"]
```

A link row ties one commit of one run to one pull request of one repository. A commit
row has `pr_number` 0 and state `pending` until it is resolved; then it gets a `linked`
row under its pull request and a newer version of its pending row with state `moved`,
which every reader leaves out, or becomes `direct` in place for a push straight to the
trunk. A marker row has `sha` `''` and names a pull request for the run: `explicit` when
the run named it with `pr_number`, `trailer` when a merged PR's body named the run.
`source_class` is `asserted` for the run's or the PR's own word and `derived` for what the
resolver matched (`SOURCE_CLASS` in `server/code/domain/run_links.py`), lowered as a
request's `source_trace` declares.

**The person is the run's, not the writer's.** Every other write path sets `actor` from
the token. A link row copies it from the run's live state (`run_state.actor`, the run's
person), and copies the run's client and presence choice with it. Commits and a pull
request are accepted from any writer of the run's namespace: a CI job, a service token
or the worker resolving a pending row, so the token's principal is often not the run's
person. The copy is what lets the person's user erasure reach every link of their run
through the `actor` arm of `CODE_CALLER`, and what a linked run shows as `started_by`.
It is still set by the server: from the stored run row, never from the body, on a call
authorized as a writer of the namespace. A run with no live-state row takes the writer's
`label_actor()`, and a trailer marker the worker writes carries `''`.

**The key starts with the repository.** `run_state` and `run_checks` start with the
namespace because each read is of one run. The links are read by repository: the
resolver reads one repository's pending commits (`pr_number` 0), and a pull request's
linked runs can sit in any namespace of the org. With the namespace first, either read
would scan every namespace's rows. A run's own read (`for_run`) pays instead: it filters
`org` and the run's `repo_id`, from its live state, and finds the run through a bloom
index on `run_id`; a run whose live-state row has expired reads the org's links through
the same index.

**One partition a key.** The table is partitioned by the month a link was first recorded,
and every version of a key copies the `recorded_at` of its first write: `record` reads
the run's rows of the call's shas under `own_write_reads()` and never writes a stored sha
again, and the resolver copies the pending row's time. The pending scan
(`server/code/store/run_links.py`, `pending`) filters the last 30 days of `recorded_at`
under `FINAL` with `do_not_merge_across_partitions_select_final`: under a `FINAL` that
merges across partitions ClickHouse prunes no partition by a column outside the key. Over
502,000 link rows in 13 monthly partitions, 22,949 of them at `pr_number` 0 in the last
30 days (`bench/run_coordination_seed.py --table code_run_links --runs 5000
--commits-per-run 50 --pending 2000 --days 365`), a page of 500 read 69,523 rows from 4
parts with the setting and 488,799 rows from 53 parts without. A run's own read through
the bloom index read about 24,600 rows, three granules, in 9 ms at the median.

**Writes.** `record` in `server/code/app/run_links.py` enters `own_write_reads()` itself,
since it runs in the progress task group after the handler's own scope has closed. It
reads only what it builds on: the run's rows of the call's shas, its markers and, with a
`pr_number`, its pending commits. Those come last, oldest first, so a run with more links
than the read's 1,000 rows loses only its newest pending commits from it, never a held
sha. It writes a pending row for each sha the run does not hold, or a linked row when
exactly one pull request the run named can hold the commit (`holds`): one of its branch,
or of an unknown one, that had not merged before it. The merge time comes from the PR
history (`pr_merges`, by PR number), else from the marker, and only where the deployment
keeps PR history and the writer reads the repository's code namespace: for any other
writer no merge time is known, since the links `run.get` shows would tell it when a pull
request merged. While the registry or the PR history cannot be read, or the writer's
grant on that namespace cannot be verified, which is no refusal, the commit waits for the
resolver, which reads the PR history every pass. For a `pr_number` it writes the run's
marker once. When that pull request is the only one the run named that can hold a pending
commit (`marked_pr`, the rule a new commit follows), the commit gets a linked row and then
its `moved` version, in the same insert block, so no reader sees it pending and linked at
once. An explicit marker over the run's trailer marker keeps that marker's `recorded_at`
and merge facts. `run.complete` records its links before it closes the run or counts
usage, so a failed insert closes nothing and a retry stores no sha twice.

**Trailers.** A pull request's full body is in hand only while the `code_pr_history`
worker syncs it (`_sync_repo`, `walk_window`); the ledger keeps an excerpt. There
`record_trailers` reads at most five run ids a body, finds each run's namespace
(`run_sessions`), and writes a marker for a run held by one namespace that has none on
the pull request. A run id more than one namespace holds, such as an SDK run's fixed id,
names neither run; the pass counts it as `trailers_ambiguous`, and the markers it writes
as `trailer_markers`. The marker has version 1 (`TRAILER_MARKER_VERSION`) and the merge
time as `recorded_at`, so a sync of the same pull request writes the same row, an
explicit marker (versioned by the clock) replaces it, and it never replaces one. It
carries the run's agent, user and session but no person, client or presence: the worker
has no token and reads no live state, so a run linked only by a trailer is never shown
by presence. Readers group a run's rows on a pull request (`LINK_GROUP_COLUMNS`) and take
the person, client and presence from its non-trailer rows, never with `any()`.

**Resolution.** Each pass, `resolve_pending` runs once a repository, on its trunk entry,
after the ledger and the PR heads are current. It reads a page of 500 pending commits from
a cursor (`run_links_cursor` in `loom.code_index_state`, the last row's `(recorded_at,
namespace, run_id, sha)`), the run's markers, the merged PRs of the commits' branches, the
PRs whose head is a commit, and from the mirror the pull heads, the trunk's first-parent
chain and the trailers of the commits that landed PRs; a mirror without the trunk branch
gives its pull heads alone, and the other rules still decide. Its reads start a day before
the oldest commit's time, and `record_links` keeps a reported `committed_at` only from 30
days before the call to 5 minutes after it (`commit_time`), so a client's zero time cannot
stretch them over the whole history. `decide` in `server/code/domain/run_links.py` applies
the rules in order and a rule with two candidates matches nothing. A marker, the run's own
or a trailer, counts for a commit only when its pull request is of the commit's branch
(any branch when the marker's is unknown, as a fork's) and did not merge before the
commit: a run goes on committing once its pull request merged, on a new branch or one of
the same name, and the git hook puts the run's trailer on every commit of the run, so a
pull request the run merged earlier, or from another branch, names the run but holds none
of its later commits. The run's own marker counts while its pull request's merge is
unknown, and takes the merge time from the PR history; a trailer counts only once it is
known. A trunk commit's trailer takes its pull request's branch and merge time from the PR
history, so it counts once the history holds that pull request, and, as a body's does,
names a run only when one namespace holds the run id. The branch rule takes the first PR
merged at or after the commit, not one open at the time: a commit pushed before its PR was
opened belongs to it, and a PR on a reused branch name that merged before the commit is
left out. The pass checks its lease before it writes, and two overlapping passes write the
same keys. A failure is the pass's error and leaves the commits pending.

`run.get` reads the run's links (`for_run`), each commit and pull request named with its
repository, and for a repository whose code namespace the caller reads, the merge facts
of their pull requests from the PR history (`pr_merges`, by repository and number). Of
any other repository it answers only what the run recorded itself (`_as_recorded`): the
resolver decides from that repository's PR history, items and mirror, and a trailer
marker comes from a pull request's body, so a commit the resolver decided (`resolved_at`
set) reads as `pending` with cause `repo_not_indexed`, as for a repository the registry
lacks, a trailer marker is left out, and no row keeps merge facts. A writer can begin a
run in a repository it cannot read (`repo_ref.resolve` keeps the id of one it may not
read), so otherwise its guessed branches and shas would read back that repository's
pull requests.

`for_prs` and `direct_for_shas` answer one row a run and pull request for the code reads
that list linked runs, which `views_for_links` in `server/tasks/app/linked_runs.py` turns
into `LinkedRun` entries: a run in a namespace the caller reads is listed whole, any other is
left out and counted in `hidden`.

`code.history` and `code.review_brief` read linked runs through one helper,
`linked_runs_in` in `server/code/app/run_links.py`. It checks `request_narrowed()` before
any link read: a run's goal and decisions are not filtered by user, so a narrowed token
reads no link and lists no run. It then requires the repository registry to have been
read, takes the namespace's repository id and calls `linked_runs`; a failure, an unread
registry included, is noted `<op>: runs_unread` and the answer serves without runs.
`code.history` (`server/code/app/symbol/history.py`) reads the runs of a page's pull
requests once, at most five a pull request, with no checks or decisions: beside the
review read for a path or symbol lookup, and after the number reads for `numbers`.
`code.review_brief` (`server/code/app/review_brief.py`) reads the briefed pull request's
runs with their summaries, checks and ten newest decisions, at most ten runs, beside the
rationale read and the reading order's reads. Once the token budget has served the
sections, `_run_rows` turns those decisions into the rationale section's `run_rows`,
which its verdict does not read.

### Runs of a pull request

`run.active` with `pr_number` (`_linked_rows` in `server/tasks/app/run_active.py`) takes
its candidates from the links instead of the namespaces' key prefix, and then runs the
fleet read's other steps ([the fleet read](#the-fleet-read)):

1. `run_links.for_prs` reads the key prefix `(org, repo_id, pr_number)` of the one
   repository `repos` names (`ONE_REPO_REQUIRED` otherwise, after the gate), one row a
   run. Beside it, `repo_ref.readable_code_namespace` tells whether the caller reads the
   repository's code namespace. When it does not, only the runs whose strongest source
   is `explicit` stay: the run named the pull request itself. The resolver links the
   others from the repository's PR history, items and mirror, and a run's writers can
   name a repository they cannot read, so listing those runs would tell them its pull
   requests, which `run.get` withholds from them too (`_as_recorded`).
2. `linked_runs.link_tiers`, which tiers the code answers' linked runs too, tiers each
   link in the repository `repos` names under the scope, with the presence the link
   carries ([linked-run presence](#linked-run-presence)). A run at FULL is kept, and one
   at PRESENCE unless the call filters by `task_id`, which a presence row does not show:
   the filter would tell which task the run works on. Any other is dropped and not
   counted, and a check that cannot be verified fails closed. The namespaces the call
   names do not narrow the list.
3. `states_of` reads the live-state rows of the remaining pairs by key, whatever their
   status. A run with no row (it expired 30 days after the run's last write, or the
   server opened the run and never wrote one) is built from its link group: person,
   client and presence from `link_actor`, `link_client` and `link_presence`, the
   repository from the call; the run row's status, times and identity, read with
   `LINKED_HEAD_COLUMNS`, give the rest. A run at PRESENCE whose row says `presence`
   `off` is dropped and not counted: a link keeps the presence of the run when it was
   written, and a `run.begin` since, with `presence: off` or off the record, turns the
   run's presence off, as the repository's presence read (`presence = 'on'`) sees it.
   The task, client and actor filters, which the fleet read binds in SQL, apply to
   these rows in Python. A run at PRESENCE then keeps its `PRESENCE_STATE_COLUMNS`
   alone, with its `WAIT_KEYS` kept apart for the waits read, its run row is read with
   `PRESENCE_HEAD_COLUMNS`, and `project_active` answers it as any presence row of the
   fleet read.

From there the run rows, the check summaries, the state, the `states` filter, the closed
window and the sort are the fleet read's, except that a run at PRESENCE is listed only
while its run row says it is active. Its fields are those of an active run's presence
(branch, state and its reason, last activity, intents), which the disclosure names for
active runs; a closed run's presence is the linked-run presence of the code answers,
which shows none of them. A closed window above a day needs `task_id` or `pr_number`.
Each run carries `pr_numbers: [pr_number]`. No other run of the repository is read as
presence: `repos_read` names it with the cause `pr_filter` and the audience `none`.

## Why a line exists

`code.why` (`handle_code_why` in `server/code/app/why.py`) reads a line range back to the
runs that made it. It is gated in the handler (`skip_namespace_authz`, `row_scoped`):
`readable_repository` in `server/code/app/repo_scope.py` resolves the repository and
answers None for an unknown one, an unread registry and a code namespace the caller
cannot read, verified or not, so each answers `repo_not_indexed` and the answer names no
repository. A token narrowed below the namespace is refused at admission
(`NARROW_REFUSED_OPS` in `server/identity/domain/read_scope.py`).

1. `_place` maps an `at_commit` range to the indexed head with `names_at_head`
   (`server/code/app/symbol/lines_at.py`), the placing `code.edit_context` uses.
2. `ledger_horizon` reads the PR ledger's oldest live merge
   (`PrHistoryMixin.ledger_horizon_row`), of the namespace and, for a release-branch
   namespace, of the trunk the caller reads, and takes the merge's first parent from the
   mirror as the blame window's start (the merge itself while the mirror cannot name the
   parent). It runs beside step 1. The oldest merge is kept ten minutes per org and set
   of ledgers read, each a `(namespace, branch)` (`TtlCache` `code.why_horizon`), so a
   caller who cannot read the trunk never gets a horizon a trunk reader left. Its first
   parent is asked of the mirror until the mirror names it, then kept with it; a ledger
   with no merge is not kept.
3. `handle_code_blame_range` runs in process with `stage: "last_touched"`, no reviews and
   `lines_only`, which reads no tracker facts and no release points and writes no trace
   row of its own. A blame that failed or answered `unknown` ends the answer: no pull
   request is named without its lines. Its `unmapped_commits` are the in-window commits
   no pull request claims.
4. `run_links.linked_runs` reads the runs linked to the pull requests and to those
   commits (`direct_for_shas`) through `views_for_links`, and `decisions_for_paths`
   (`server/memory/app/code_plane_reads.py`) reads the file's decisions from the trunk
   code namespace; the two reads run at once and each may fail alone.

A linked run in a namespace the caller cannot read is listed as presence when
`views_for_links` tiers it PRESENCE ([linked-run presence](#linked-run-presence)), and
the verdict is then `found`. Any other is left out before it is counted, so the answer
equals the answer for a pull request with no link; `hidden` reaches only the metric
`loom.code_why.verdict` (`record_code_why_verdict`, label `hidden_linked`). The call's
one trace row names the pull requests, never a run.

## Catch up on an area

`code.catch_up` (`handle_code_catch_up` in `server/code/app/catch_up.py`) lists the
merged pull requests that changed an area after a person's position, with the runs behind
each. It is gated in the handler as `code.why` is: `readable_repository` answers None for
an unknown repository, an unread registry and a code namespace the caller cannot read,
and the answer then names nothing, reads no position and keeps none. A token narrowed
below the namespace is refused at admission.

1. Three reads run at once: the start, the end and the files of the scope. The start is
   the caller's position (`catch_up_watermark` in `server/memory/app/read_receipts.py`),
   a date, a `next_since` token, or a commit's time on the mirror; a symbol's files come
   from `_resolve_symbols`, at most 20.
2. `prs_merged_after` (`server/code/store/index/pr_history.py`) reads the ledger after
   the pair `(merged_at, pr_number)`, inside the indexed head and the namespace's branch,
   one row more than `limit`, and returns each pull request's files inside the scope
   only (`arrayFilter`), never its whole list. The pair, not the time, decides the start,
   so a page that ends between two pull requests merged in one second loses neither
   (`server/code/domain/catch_up.py`).
3. The optional reads run at once, each bounded by what is left of the op's budget and
   each allowed to fail alone: `review_brief_heads` (`server/code/store/index/reviews.py`)
   reads the newest stored merged brief of each pull request and builds none;
   `run_links.linked_runs` reads the linked runs with their checks and the newest
   decisions of the first 40; `decisions_for_paths` reads the trunk's decisions of the 20
   files the most listed pull requests changed; `ledger_start` reads the history's first
   day: the oldest merge's day, from the read `ledger_horizon` keeps, without the mirror.
4. With `remember`, `note_catch_up` writes the newest listed pull request as the
   caller's position: one receipt row, waited on, its `actor` the token's subject and its
   run `-` ([catch-up cursors](read-receipts.md#catch-up-cursors)).

The runs are listed by goal, their checks and decisions summed up at the pull request,
at most 5 a pull request and 200 in all; `LinkedViews.left_out` counts, by pull request,
the runs at FULL or PRESENCE those bounds leave out (`runs_left_out`). A presence run
adds its checks to the pull request's and no decision. A linked run in a namespace the
caller cannot read and does not see as presence is left out before it is counted
([linked-run presence](#linked-run-presence)). The call's one trace row names the pull
requests, never a run.

## Answer provenance

A decision's record says how its answer reached Loom and whom it was for, in three
optional fields of the built-in `decision` schema (`SCHEMA_FIELDS` in
`server/memory/domain/decision_schema.py`): `answered_via`, `addressed_to` and
`question_id`. The server sets them; a request body never does. `record_provenance` in
`server/memory/app/answer_provenance.py` decides them for `decision.record`:

- The transport comes first (`transport_override`): an MCP call stores `mcp`, and a call
  whose consumer is `loom-cli-agent` stores `agent_http`, whatever the body says.
- A body may claim `in_session` only, and only for a run of the caller's own person.
  `run_person` in `server/tasks/app/run_resolve.py` reads the run's live-state `actor`
  with sequential consistency, so a run begun a moment ago on another replica is found.
  The claim holds when that actor is a person (`human:`) and equals the caller's
  `label_actor()`, both folded. The record is then addressed to that person, and its
  `decision_maker` is the token's principal (`writer_actor()`), which the check has just
  shown to be the run's person, whatever name the body gives. A run with no live-state
  row vouches for no one; a service account's run is any writer's to report on
  (`state_writer_ok`), so it vouches for no person either; and without sign-in every
  caller is `-`.
- Any other value, and `in_session` on a run that does not vouch, stores `''` and is
  named in `ignored_args`. `addressed_to` and `question_id` are not request fields.
- A handler that proved the answer itself passes its `DecisionProvenance`
  (`server/memory/domain/decision_provenance.py`) to `handle_decision_record`. The
  decision extractor passes an empty one, so a pass started over MCP stores no `mcp`.

`answered_via` is declared provenance and never authorization: no access check reads it.
`PERSON_ANSWERED` names the values that mean a person answered, and a reader maps a value
it does not know to `''` (`known_answered_via`), so a value a later build writes reads
as unknown here. `decision.outcome` rewrites the record from the stored one, so it keeps
the provenance the record holds and sets none of its own.

The fields live in the decision's record, so a namespace erasure removes them with it. A
user erasure matches records by `user_id`, and a decision recorded with the default
`user_id` `-` is a team decision: after its person's user erasure it keeps
`addressed_to` and `decision_maker` naming them, as `decision_maker` does on every team
decision.

The record plane refuses a field its schema does not declare
(`server/memory/domain/record_values.py`), and `record_fields` writes every
`SCHEMA_FIELDS` name. `_write_decision` in `server/memory/app/decision.py`, the one
record writer behind `decision.record` and `decision.outcome`, therefore calls
`ensure_schema` first. A namespace with no `decision` schema registers it whole; an
active schema gains the fields it lacks through `add_schema_fields`
(`server/memory/app/records.py`), which inserts optional field rows under the same
`schema_id` and refuses a required or identity field, since a build that predates a
field writes records without it. The schema is never registered again to add them: a
re-registration mints a new `schema_id` that replaces the old one, and until its field
rows land a record write reads a schema with no fields. Two writes that evolve one schema
at once insert the same `(org, namespace, schema_id, field_name)` keys, which the table's
merge folds into one. A schema found complete is not read again for ten minutes in that
process (`memory.decision_schema_fields`). The evolution's reads and the record write's
validation run under `own_write_reads()`, so a write validates against field rows that
another process inserted a moment before.

`decision.precedents` reads the call's namespace and each of `namespaces` that
`readable_namespaces` admits, refusing with 403 at the first it does not. It runs the
per-namespace search for each at once, merges the rows by similarity and cuts them to
`top_k` in all, and a call that reads more than one namespace is priced by the
`namespaces` budget shape. Under the Postgres authority the searches count on one scan
slot claim (`scan_slots.counting`), as one search does. Each row carries its `namespace` and the `record_id` of the
record version it reads.

## Questions

`question.ask` posts a task of kind `question`, blocked on a person, in a `questions-`
inbox; `question.answer` records the answer as a decision of the inbox's namespace and
closes the task. The handlers are in `server/tasks/app/questions.py`, the pure rules in
`server/tasks/domain/questions.py`.

- **The inbox.** A question asked without `to` waits in `default_inbox(run namespace)`,
  which the first ask registers with the run's namespace as its owner and
  `system:question_inbox` as its creator. The inbox's owner namespace decides who
  answers: its writers. `inbox.register` refuses a new name starting with `questions-`
  other than the caller namespace's own default (`reserved_for_questions`), so no
  namespace takes another's before its first question. An ask names the inbox in its
  answer, and a poll sends it back as `to`, so the poll reads the row by the whole key
  (`fetch_task` with `inbox`); a poll without it reads the body namespace's default
  inbox, then the org by id, which counts a `poll_inbox_miss`. The inbox is where to
  look, never a grant: the row found answers only to its poster or a reader of its
  namespace.
- **Text order.** The ask masks its texts (`clean`), checks them against the blacklist
  of the inbox's owner namespace and only then sends the question to the precedent
  search, so no unmasked or blacklisted text reaches the embedding provider. The default
  inbox's owner is the run's namespace, so its check and the precedent search run beside
  the reads of the idempotency key, the inbox and the run's open questions; the regex
  work of that check is charged once. A `to` inbox's owner is known only once the inbox
  is read, and its question is searched after the check.
- **Settling.** `settles` reads the precedents the search answered. The search scores a
  precedent's whole statement (scenario, outcome, reason, alternatives) against the
  question alone, so the same question never scores near 1: a precedent under the
  question's own decision key (`decision_key("question", question)`) whose outcome is
  one of the question's option labels counts, and is served, as similarity 1; one that
  chose an option the question does not offer keeps its score. A settled question is
  posted and closed in one ask: two events, no lease row, and an outcome naming the
  precedent's record version and the similarity served.
- **The answer.** `question.answer` holds a claim on the question
  (`question.answer/<task id>`), reads the row again, records the decision (with
  `DecisionProvenance`: `answered_via` from `answer_via`, `addressed_to` from the brief,
  `question_id`) and only then writes the `done` version, so an acknowledged answer is
  durable. The task's `outcome` keeps `ANSWER_OUTCOME_KEYS` alone: the choice and the
  decision's key, namespace and record id, never the answer's text, note or answerer,
  and the `done` version is written as `ANSWER_ACTOR`, so the answerer is named in the
  decision alone. A replay of an ask's key found under the create claim is waited on
  after the claim is released, so a concurrent ask of the key replays it too.
- **Serving an answer.** Every answer to one question text in one namespace writes the
  same decision key, so a later answer supersedes the key's active record. `answer_view`
  therefore reads the record version the outcome names (`decision_versions`, active or
  superseded, never tombstoned): a plain read, then one read with sequential consistency
  of the ids it missed.
- **Waiting.** A poll with `wait_seconds` waits on `task_key(org, task_id)`, which every
  task transition notifies on its process, and reads the row again every
  `RECHECK_SECONDS`, which is how it sees an answer written on another process.
- **Reads for other planes.** `open_questions_for` is the worklist's `question` kind,
  and `questions_for_run` is `run.get`'s `questions`; both read `server/tasks/store/questions.py`.
  The worklist's read and `question_counts` read the question inboxes the namespaces own
  (`loom.task_inboxes`, whose owner never changes), so they meet those inboxes' sort-key
  ranges rather than the org's whole question history, and the worklist counts and lists
  in one read of up to 1,001 rows. `questions_for_run` checks each other namespace once.

## Intents and overlaps

`handle_run_intent` (`server/tasks/app/run_intent.py`) takes a call through these steps:

1. It reads the run (`resolve_run`) and its live-state row together under
   `own_write_reads()`. A run off the record, a closed run, and a run that neither the call
   nor its live state places in a repository record nothing and answer a `cause`. A run
   whose person is not the caller is refused with `RUN_NOT_YOURS` (409) by the rule
   `run.progress` applies (`state_writer_ok`), and a run with no live state admits any
   writer of the namespace, whom the transport has checked.
2. It drops the files an intent never records (`excluded` in
   `server/tasks/domain/intents.py`): lockfiles by name, and generated and vendored files
   by the code index's own rules (`is_generated_file`, `is_vendored`). Before them it
   drops a path outside the repository or with a control character, and a symbol with a
   control character (`normal_path`, `normal_symbol`).
3. When the repository is indexed and the caller reads its code namespace
   (`readable_code_namespace` in `server/tasks/app/repo_ref.py`, through
   `readable_repo_namespace`), it reads what the change touches (`intent_radius` in
   `server/code/app/symbol/radius.py`): the definitions the diff's hunks touch
   (`diff_touch`), the declared names placed by `symbol_ids_for_names`, and their direct
   callers (`callers_depth1` in `server/code/app/symbol/edges.py`), in the repository and
   in the members of its repository groups that the caller reads. A member's callers are
   those of the member's own definitions of the same qualified names, keyed by that
   member's `repo_id`. A definition in an excluded file is left out before the caller
   read (the diff's excluded files are read as if it did not name them, `exclude_paths`),
   as is a name past the 250-name cap, so their callers never fill the read's 500 rows;
   and a caller is kept only of a symbol the call records. Any other repository answers
   `repo_not_indexed` and records its files and named symbols with no read of the index,
   the same answer for a repository that is not indexed and one the caller cannot read.
4. On a `declared` call of a run whose live state has a `base_commit`, it starts the
   trunk read (`trunk_changes`): with PR history on and the base a merge commit the ledger
   holds (`newest_merge_among`), the PRs merged after it that touch the files
   (`prs_touching_in_window`, from one second past the merge); otherwise the files the
   mirror shows changed between the base and the indexed head (`commit_coverage`).
5. It writes the rows, answered once they are readable (`batched_insert_settings`), and
   then reads the live runs' rows on the same keys under `own_write_reads()`
   (`overlap_hits` in `server/tasks/store/run_intents.py`). The write comes first, so of
   two runs that report the same file at the same moment at least one sees the other.
6. It classifies each row against the call's own (`classify`), keeps the overlaps with
   live runs, drops the caller's own quiet twin, tiers each other run
   (`run_visibility.tiers`, [who sees a run](#who-sees-a-run)) and drops those at tier
   NONE, ranks the rest with every hidden run as one (`rank_seen`) and answers the first
   20, each projected to its run's tier (`project_overlaps`). On a `repo_not_indexed`
   call it first drops the rows that only a read of the code index writes
   (`from_code_index`): another run's radius rows and its symbols placed at their files.
   Any of them would show the caller that the repository is indexed.

A token narrowed below the namespace (`read_scope`, `read_user_id`) is refused the op at
admission (403, `honours_read_scope`): `run.intent` is in neither `SCOPED_OPS` nor
`NARROW_SAFE_OPS`, since its overlaps name the runs of every user in the namespaces the
caller reads and of the runs that show their presence.

The code index's reads are optional, each with its own deadline (`RADIUS_S` 250 ms,
`TRUNK_S` 150 ms, both within `OPTIONAL_S` 380 ms) and run outside the overlap read's
consistency scope: a read that misses its deadline or fails is noted in `degraded`
(`run_intent: callers_timeout`, `trunk_timeout`, `callers_failed`, `trunk_failed`) and
the call answers without its part. A caller read that stops at its 500 callers, or binds
only the first 500 of its symbol ids (`EDGE_READ_IDS_MAX`), is noted as
`run_intent: callers_capped`: the radius rows are then a floor. The plugins call the
op before an edit, inside a hook with its own cap.

The overlap read is two statements run concurrently, one on the call's own files, each
the `(repo_id, path)` pair of one of its rows (`(repo_id, path) IN`), in the run's
repository or a member of its group, and one on the unresolved symbols the run changes in
its own repository (`repo_id =`, `path = ''` and `symbol IN`), each a key prefix bound a
slice at a time (`chunks`, 64 KiB of rendered values a slice). The file statement binds
the exact pairs, never every path in every bound repository: a member's file at one of the
run's own paths (a `README.md`, a `pyproject.toml`) never meets the run's file, and is
neither read nor counted against the row limit. A run's symbol rows are all in its
repository, and a symbol meets only there, so a group member's unresolved rows of the
same name are never read and take no part of the row limit below. Each statement keeps
only the rows of live runs: those whose `run_state` row is `active` with activity in the
last hour (`LIVE_S`), read by `run_state`'s own key from the runs that hold rows on the
bound keys, so 30 days of closed runs on a busy file never fill a live run's place. A
radius row is keyed by the calling file's repository, which can be a group member other
than the one its run works in, so the live set is read from the intent rows' runs, not
from `run_state` by repository. Each slice of a statement returns its most recently seen
5,000 keys (`OVERLAP_ROWS`); a slice that reaches it sets `truncated` and notes
`run_intent: overlap_rows_cut`, and the keys left out are that slice's seen least
recently. A call whose files fill more than one slice can therefore read more than 5,000
keys in all, without a cut. The limit applies before the caller's reach, an accepted bound: the
statement cannot bind the namespaces a caller reads, which a grant on the whole org does
not list, so `row_reach` checks each namespace the rows name after the read. Runs in
namespaces the caller does not read can therefore take part of a slice's 5,000 and set
`truncated`, which says only that the call's own keys hold that many live keys of other
runs, never which run or namespace holds them. With 70,000 rows of 1,550 runs in one
repository (50 live runs of 200 files each, one file shared by all, and 30 days of 50
closed runs a day, each with 40 radius rows on the shared file), the read of the shared
file returned the 50 live runs in 34 ms at the median and 47 ms at p99, reading 106,346
rows and 6.0 MB with 7.8 MB of memory; the same read without the live filter returned
5,000 rows of closed runs and used 35.5 MB
(`bench/run_coordination_seed.py --table run_intents --live 50 --paths 200 --finished-days 30 --overlap-reads 50`).

| Their row                                   | Your intent                           | Overlap               |
| ------------------------------------------- | ------------------------------------- | --------------------- |
| a symbol you change, in the same repository | any                                   | `same_symbol`         |
| `path` or `symbol`                          | the same file of the same repository  | `same_path`           |
| `radius`                                    | the file it is on is yours            | `radius`, `calls`     |
| `path` or `symbol`                          | a file that calls a symbol you change | `radius`, `called_by` |
| `radius`                                    | your `radius` row                     | none                  |

The classifier takes a file as `(repo_id, path)` and a symbol as `(repo_id, symbol)`,
never the path or the name alone. An overlap comes once, at the most recently seen of the
rows that make it: another run's path row and its symbol rows on one of the caller's
files are one `same_path`, with no symbol, and its rows of one symbol are one
`same_symbol`, at the symbol's file when one of them has one. A group member's radius
rows are found by name, though: `intent_radius` records the member's callers of its own
definitions of the qualified names the run changes, so two members that each define the
same name can meet as `radius`. The ranking takes each run's closest overlap, then each
run's next one, and so on, so a run with many overlaps never pushes another run out of
the 20; within each round it is `same_symbol`, then `radius`, then `same_path`, then the
most recently seen key, then by run, path and symbol, so equal overlaps come in one order.
Another run of the caller's person on the run's branch whose last activity is older than
this run's start is the same work picked up again, and is dropped (`_quiet_twin`). `own`
is true when the other run's principal is one of the caller's spellings
(`own_actor_spellings`). An overlap with a run at tier NONE is dropped before the
ranking, so it is neither answered nor counted; only the row limit above counts it. The
runs at tier HIDDEN are ranked as one run ([who sees a run](#who-sees-a-run)).

A `same_symbol` overlap can be one-way. The symbol statement reads only rows with no file,
and a call's own symbol without a file binds no file to the path statement. So when one run
stores `pkg.Foo` with no file (it cannot read the repository's code namespace, or its
radius read missed the deadline) and another stores `pkg.Foo` at its definition file, the
second run's call reads the first run's row, and the first run's call reads the second's
only when it also names that file and reads the code namespace. Without that read the
row is dropped, and only a path row of the second run on the file meets it, as
`same_path`. Reading every row of a name would need a second
statement on `symbol` alone, which is not a key prefix.

A call writes at most 200 path rows, 250 symbol rows and 500 radius rows (`PATH_ROWS`,
`SYMBOL_ROWS`, `RADIUS_ROWS`); the radius read stops at the same 500 callers. A row
carries the run's identity tuple from its `agent_runs` row, the caller's principal in
`actor`, the `source_class` its `source` gives (`observed` for `edited`, `asserted` for
`declared`), the branch the call or the run names, and on a declared call its `summary`,
cut to 200 characters and checked against the namespace's blacklist as a run's other texts
are (`masked`). `run.get` lists a run's intents in the repository of its live state
(`for_run`: the repository prefix, then the `run_id` bloom index), at most 500, each
with its `repo_id`. A run with no live state naming a repository (one an older build
began, or one whose state row expired 30 days after its last write) lists those of every
repository, through the bloom index alone; one path in two repositories is two intents.
A row only a read of the code index writes (`from_code_index`) is listed only to a
caller who reads its repository's code namespace (`readable_code_namespace`, once per
repository), by the rule step 6 applies to the overlaps: a viewer of the namespace who
cannot read the code index would otherwise learn from another person's run that the
repository is indexed. The 500 are counted before that filter. `intents_expired`, read
from the run's row, says that a run begun more than 30 days ago lists none: any intents
it reported have expired.

`settings.run_intent_hook_enabled` is advertised in `GET /v1/health` as
`run_intent_hook`. The coding plugins keep it from the session start's health answer for a
day per server (`lib/run-flags.mjs`) and call `run.intent` before a file's first edit only
while it is on, waiting at most 800 ms; off, they record each file after the edit.
Against a server whose health answer does not name the key they send no `run.intent` at
all, since a server without the op would answer every call with a 404. The op answers
either way.

In `code` mode that call is the edit hook's only work, and it adds the round trip and
about 40 ms: reading the payload, four git reads (the checkout's root and remote, which
the hook and its request's headers share through `hookCheckout` in `lib/loom-client.mjs`,
and the branch for those headers), the request's setup and the state write. With 100 ms
of simulated latency,
`integrations/claude-code-plugin/tests/bench/hook-wall-time.mjs --scenario first-edit`
measures 146 to 154 ms added at p95 over three rounds of 275 first edits: the round trip
is two thirds of it, and a farther server adds its extra latency, up to the 800 ms cap. In
`both` mode the call runs beside the memory lookup, which shares those git reads, and adds
no measurable time.

## Who sees a run

Presence shows the person, agent, client, namespace, repository, branch, files and
symbols, state and check results of an active run to its repository's maintainers; never
its goal, `doing`, last action, replies, summaries, task or commands. `run.active`,
`run.intent` and the linked runs of the code answers
([linked-run presence](#linked-run-presence)) are the reads that cross namespaces by
repository, and each answers a run outside the namespaces the caller reads at its tier
for the caller (`Tier` in `server/tasks/domain/run_visibility.py`):

| Tier       | When                                                                                                                                                              | The caller sees                                      |
| ---------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------- |
| `FULL`     | the caller reads the run's namespace                                                                                                                              | the whole run                                        |
| `PRESENCE` | the run chose presence, the scope is not `off`, its namespace is not restricted, and the caller maintains the repository, or reads its code index under `readers` | the presence fields                                  |
| `HIDDEN`   | the run chose presence, the scope is `maintainers`, its namespace is not restricted, and the caller reads the repository's code index only                        | overlaps naming only the caller's own path or symbol |
| `NONE`     | otherwise                                                                                                                                                         | nothing, not counted                                 |

```mermaid
flowchart TD
    A{Reads the run's namespace?} -->|yes| F[FULL]
    A -->|no| B{Namespace restricted, scope off, or the run's presence not on?}
    B -->|yes| N[NONE]
    B -->|no| C{Audience on the repository}
    C -->|maintainer| P[PRESENCE]
    C -->|reader| D{Scope readers?}
    D -->|yes| P
    D -->|no| H[HIDDEN]
    C -->|none| N
```

The audience is decided per repository (`audiences` in
`server/tasks/app/run_visibility.py`): the repository's trunk code namespace from one
snapshot of the code registry (`repositories_by_id`), then `row_reach` at the admin role
(`maintainer`), else at the viewer role (`reader`), else `none`, which a repository the
code index does not hold also answers. It is never `code_reach`, which checks every code
namespace the caller reads. `tiers` asks `row_reach` once per distinct namespace, and,
only for a run it does not read that chose presence while the scope is not `off`,
whether the run's namespace may be restricted (`may_be_restricted`, once per namespace)
and, when it is not, the audience. Each fan-out runs at most 32 checks at once, as
`code_reach` does. Both keep their verdicts in the request's work bag
(`request_work.current()`) and never across requests, so a grant change applies to the
next call. The scope (`settings.run_presence_scope`) is read at each call and applies to
every run begun with presence on; a run's `presence` is its own choice, stored at
`run.begin`.

The projections are pure functions of the tier, built only from allow-lists, so no free
text reaches a caller outside the namespace:

| Field                                                                 | FULL          | PRESENCE (`ACTIVE_PRESENCE_KEYS`) | HIDDEN overlap (`HIDDEN_OVERLAP_KEYS`) |
| --------------------------------------------------------------------- | ------------- | --------------------------------- | -------------------------------------- |
| run id, namespace, agent, client, person                              | yes           | yes                               | no                                     |
| repository, branch, state, reason, times                              | yes           | yes                               | no                                     |
| intent files and symbols                                              | yes           | yes                               | the caller's own path or symbol only   |
| check names, latest result, streak                                    | yes           | yes                               | no                                     |
| check commands and summaries                                          | yes           | no                                | no                                     |
| goal, `doing`, last action, task, user and session, an intent summary | yes           | no                                | no                                     |
| `cwd`, `visible_to`                                                   | own runs only | no                                | no                                     |

`ACTIVE_PRESENCE_KEYS` also names `open_questions`, the count a presence row's state was
computed from, and `pr_numbers`: the projection keeps a key only when the row has it, and
the disclosure names both. A presence row never carries `oldest_question`, which names a
question. A run read by repository is tiered as soon as it is read, and one shown as
presence keeps only its `PRESENCE_STATE_COLUMNS` (`server/tasks/store/run_state.py`)
from then on, so no handler holds its free text. An overlap with a PRESENCE run keeps
`PRESENCE_OVERLAP_KEYS`: the run's naming fields without its summary. A board's overlaps
(`run.active` with `with_intents`) read no summary at any tier. A hidden overlap
(`hidden_overlap`) names on `same_path` the caller's file, on `same_symbol` the symbol,
on `radius`/`calls` the caller's file and the symbol it calls, and on
`radius`/`called_by` the caller's own symbol, never the other run's file; never a run
id, namespace, person, client, branch, summary or any other path. Every hidden run is
ranked and cut as one run whose overlaps were all seen at one time, each key answered
once (`rank_seen`), so neither the number of hidden overlaps, their order nor which of
them the cut to 20 keeps tells how many runs make them or when each was seen.
`tests/fixtures/presence_disclosure.json` maps each presence key to the word the
disclosure uses, and a test holds its keys equal to the allow-lists, so a new presence
field fails until the disclosure names it.

It fails closed. A `row_reach` verdict that could not be verified counts as no, for the
namespace and for the audience, and is noted as `identity: run_visibility_unverified`. A run of a restricted namespace is NONE to whoever does
not read it, as a restricted namespace answers such a caller as a name that does not
exist, and one whose classification cannot be read counts as restricted. A registry that
cannot be read answers `none` for every repository, so no presence and no hidden
overlap, and notes `run_presence: registry_unread`. A stored `presence` other than `on`
reads as `off`, and an unknown scope is refused when the settings load. A run of a
repository whose code index the caller cannot read never adds a row only a read of that
index writes (`from_code_index`) to a board's overlaps.

The owner of a run reads `visible_to` on it (`visible_for`): `you`, the readers of its
namespace and, while it chose presence, the scope is not `off` and its namespace is not
restricted, the repository's maintainers or readers. The classification is the one the
request's gate read (`is_restricted_cached`), which the owner, a reader of the
namespace, may know. The repository is named from the run's own live state, by the
name it reported or else its id, and the code registry is not asked: an answer that
named it only for a registered repository would tell its owner whether the code index
holds it. For a repository the code index does not hold, `visible_to` names an audience
that sees nothing, which overstates who sees the run and never understates it.

Three answers are an accepted residual risk. A read that finds no run and one whose runs
are all at tier NONE do the same statements up to the tier step, so only their timing
can differ. The row limits are applied before the tiers: runs at tier NONE take their
share of the presence read's 2,000 rows and of each contested read's 5,000 keys, so
they can set `truncated`, which says that more matched than one call reads, never which
run or namespace. And a reader of a code index who has an active run of their own in
the repository can send arbitrary paths with `run.intent` to learn whether some run
touches them: each probed path is written as that run's intent, seen by its namespace
and its repository's maintainers, each call leaves a request ledger row, and the answer
says only that some run touches the path, never whose, which branch or since when.
`run_presence_scope=off` removes hidden overlaps entirely.

### Linked-run presence

`views_for_links` (`server/tasks/app/linked_runs.py`), the one builder of a `LinkedRun`,
tiers the runs linked to pull requests and direct pushes before it reads them, so
`code.why`, `code.history`, `code.review_brief` and `code.catch_up` follow one rule;
`run.active` with `pr_number` tiers its links with the same function
([runs of a pull request](#runs-of-a-pull-request)).

1. `link_tiers` calls `run_visibility.tiers` once for the answer's links, each run a
   `TierInput` of its namespace, its id, the repository the answer is about and the
   presence its links carry. A link's tier is its run's when that is FULL or the link's
   presence is `on`, and NONE otherwise, so a run linked to two pull requests takes each
   link's presence. `link_presence` is `on` only when every non-trailer row of the run
   on the pull request says so (`LINK_GROUP_COLUMNS` in `server/code/store/run_links.py`):
   whoever writes a commit message or a pull request's body can name any run in a
   `Loom-Run:` trailer, so a run linked by trailers alone shows nothing outside its
   namespace.
2. The links at FULL or PRESENCE are kept, in (PR, namespace, run) order, and cut to
   `per_pr` and `most`, so a presence run takes its place in the bounds and in
   `left_out`. Every other link is dropped before it is counted; their number, `hidden`,
   reaches only telemetry.
3. The run rows are read in two statements at once: the FULL runs' with
   `RUN_HEAD_COLUMNS`, the PRESENCE runs' with `LINKED_PRESENCE_HEAD_COLUMNS`
   (`server/tasks/store/runs.py`), which select no goal, working directory, summary or
   requirement text: the requirements' ids are extracted in SQL, and only they leave
   ClickHouse. The checks are read for both; the decisions only for FULL runs.
4. Each row is built as for a reader (`_view`), a PRESENCE row's requirements from their
   ids and the checks (`coverage`), and then projected by `project_linked(row, tier)`,
   which keeps `LINKED_PRESENCE_KEYS` at PRESENCE, `PRESENCE_CHECK_KEYS` of each check
   and `PRESENCE_REQUIREMENT_KEYS` of each requirement.

| Field                                                                        | FULL | PRESENCE (`LINKED_PRESENCE_KEYS`) |
| ---------------------------------------------------------------------------- | ---- | --------------------------------- |
| run id, namespace, client, person, start, outcome, pull request, link source | yes  | yes                               |
| check names, latest result, streak                                           | yes  | yes                               |
| check failures, last run, the requirement ids a check named                  | yes  | no                                |
| requirement ids and their coverage                                           | yes  | yes                               |
| requirement text                                                             | yes  | no                                |
| agent, goal, summary, decisions                                              | yes  | no                                |

`LinkedRun` leaves null keys off the wire, and each field outside the allow-list is
optional, so validating a projected row adds none back. The audience, the restricted
check and the fail-closed rules are those of the fleet read: a verdict that cannot be
verified counts as no and is noted as `identity: run_visibility_unverified`, and an
unread registry gives every repository the audience `none`. An unverified verdict on a
linked run's namespace never shows the run in full: a maintainer sees it as presence
when its link carries presence, anyone else nothing. The caller asked for these runs, so
the request then counts as the server's failure (`hides_answer`), as with
`row_in_scope`: an outage of the grant reads does not leave the service levels green.
A caller outside the audience gets the answer a pull request with no linked run gets.

## Measuring use

The statements below count how a deployment's people use runs, overlaps, questions and
catch-up. An operator runs them as a ClickHouse user that reads `loom.*`, not with a
Loom token, so each reads every namespace of the org `{org:String}` names; the third
reads one repository's code namespace, `{code_ns:String}`. Each is one `SELECT` that
filters the org first and reads a versioned table with `FINAL` where it counts a row's
newest version; whether a run reported a check holds for any version of the check. They
count the rows the tables hold now: a live-state row expires 30 days after its run last
reported, and the request ledger keeps what the deployment's retention keeps.

| Measure                                                                                                       | Source                                                                                                                                    |
| ------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| Active plugin runs that report a repository and branch, and those with no live signal                         | the first statement                                                                                                                       |
| Merged pull requests with a linked run, of all merged pull requests, per repository                           | the second statement over the third                                                                                                       |
| Pull requests linked by branch name alone, the links to check by hand                                         | `linked_by_branch` in the second statement                                                                                                |
| Merged pull requests whose runs reported a check                                                              | `with_a_check` in the second statement                                                                                                    |
| People who read the runs board or list, of the people who run a coding plugin                                 | the fourth statement over the fifth                                                                                                       |
| Questions settled by precedent, open over a day, answered over MCP to a person, and the median time to answer | the sixth statement                                                                                                                       |
| People who caught up on two days or more, of the people who caught up                                         | the seventh statement                                                                                                                     |
| `code.why` verdicts, and the overlaps `run.intent` answered                                                   | the metrics `loom.code_why.verdict` and `loom.run.intent.overlaps` ([telemetry](../features/observability/telemetry.md#run-coordination)) |
| Time from a `stuck` or `waiting_on_person` state to the run's next prompt                                     | not stored: a run keeps its latest state only                                                                                             |

The runs of the Claude Code and Codex plugins that their run row holds active
([status comes from the run row](#status-comes-from-the-run-row)), those that report a
repository and a branch, and those with no live signal, which read `unknown`:

```sql
SELECT count() AS active_plugin_runs,
       countIf(repo_id != '' AND branch != '') AS with_repo_and_branch,
       countIf(live_signal_at IS NULL) AS without_live_signal
FROM loom.run_state FINAL
PREWHERE org = {org:String}
WHERE client IN ('claude-code', 'codex')
  AND (namespace, run_id) IN (
      SELECT namespace, run_id FROM loom.agent_runs FINAL
      PREWHERE org = {org:String}
      WHERE status = 'active')
```

The pull requests merged in the last 30 days that have a linked run, per repository; of
those, the ones a link by branch name alone resolved, and the ones whose linked runs
reported a check. `repo_name` is the repository's `owner/name`, as its runs reported it:

```sql
SELECT repo_id,
       any(repo_name) AS repo_name,
       uniqExact(pr_number) AS merged_prs_with_a_run,
       uniqExactIf(pr_number, source = 'branch') AS linked_by_branch,
       uniqExactIf(pr_number, (namespace, run_id) IN (
           SELECT namespace, run_id FROM loom.run_checks PREWHERE org = {org:String})) AS with_a_check
FROM loom.code_run_links FINAL
PREWHERE org = {org:String}
WHERE state = 'linked' AND merged AND merged_at >= now64(3) - toIntervalDay(30)
GROUP BY repo_id
ORDER BY repo_id
```

The pull requests merged in the last 30 days in the PR history of one repository's code
namespace, every one whether or not a run made it:

```sql
SELECT count() AS merged_prs
FROM loom.code_pr_history FINAL
PREWHERE org = {org:String} AND namespace = {code_ns:String}
WHERE merged_at >= now() - toIntervalDay(30) AND tombstoned_at IS NULL
```

The people who read the board in the last 7 days: those who opened the dashboard's Runs
page, from the `ui.vitals` row the dashboard posts for each page view, and those whose
own token called `run.active` naming no consumer, as `loom runs` does. A person's own
script that names none is counted with them; the dashboard's other calls, such as its
Runs badge, name `loom-ui` and are not. A browser that showed text of a private source
posts no `ui.vitals` row:

```sql
SELECT uniqExactIf(subject, operation = 'ui.vitals') AS runs_page_viewers,
       uniqExactIf(subject, operation = 'run.active') AS run_list_readers,
       uniqExact(subject) AS fleet_viewers
FROM loom.agent_events
PREWHERE org = {org:String} AND ts >= now64(3) - toIntervalDay(7)
WHERE success AND subject != ''
  AND ((operation = 'ui.vitals' AND args['route'] = 'runs')
       OR (operation = 'run.active' AND consumer = 'user'))
```

The people whose Claude Code or Codex runs were active in the last 7 days. A run under a
service account's token, such as a worker an orchestrator starts, carries a `process:`
actor and is not counted:

```sql
SELECT uniqExact(actor) AS plugin_people
FROM loom.run_state FINAL
PREWHERE org = {org:String}
WHERE client IN ('claude-code', 'codex') AND startsWith(actor, 'human:')
  AND last_activity_at >= now64(3) - toIntervalDay(7)
```

The questions asked in the last 30 days: those a precedent settled, those still open
after a day, those for a person that an agent answered over MCP, and the median seconds
from the ask to a person's or an agent's answer. Who answered is in the decision the
answer recorded, not in the task:

```sql
SELECT count() AS asked,
       countIf(status = 'done' AND JSONExtractBool(outcome, 'settled_by_precedent')) AS settled_by_precedent,
       countIf(status = 'blocked' AND created_at < now() - toIntervalHour(24)) AS open_over_a_day,
       countIf(status = 'done' AND NOT JSONExtractBool(outcome, 'settled_by_precedent')
               AND JSONExtractString(outcome, 'answered_via') = 'mcp' AND q_addressed_to != '') AS mcp_answers_to_a_person,
       quantileExactIf(0.5)(dateDiff('second', created_at, updated_at),
           status = 'done' AND NOT JSONExtractBool(outcome, 'settled_by_precedent')) AS median_seconds_to_answer
FROM loom.tasks FINAL
PREWHERE org = {org:String} AND inbox LIKE 'questions-%' AND kind = 'question'
WHERE is_deleted = 0 AND created_at >= now() - toIntervalDay(30)
```

The people who caught up in the last 30 days on the dashboard or with `loom catch-up`,
and those who did on two days or more. The dashboard names `loom-ui`; `loom catch-up`
names no consumer, so its calls with a person's own token record `user`, and a person's
own script that names none is counted with them. A service account's call, and one that
names another consumer, are not. A day counts once, since one visit to the **Catch up**
tab and its **Mark as caught up** are two calls:

```sql
SELECT countIf(days >= 2) AS repeat_people, count() AS people
FROM (
    SELECT subject, uniqExact(toDate(ts)) AS days
    FROM loom.agent_events
    PREWHERE org = {org:String} AND ts >= now64(3) - toIntervalDay(30)
    WHERE operation = 'code.catch_up' AND success AND subject != ''
      AND consumer IN ('loom-ui', 'user')
    GROUP BY subject
)
```

## Erasure

The rows carry the run's identity tuple, copied from its `agent_runs` row. A live-state
row and a link carry the run's person in `actor`; a check the principal that reported
it, the run's person or a CI job's token; and an intent the principal that reported it,
which is the run's person except on a service run, each principal's report of a key in a
row of its own. The step `run_ledger.delete`
(`server/erasure/store/steps_ledgers.py`, over `_RUN_LEDGER_TABLES`) deletes the rows of
the four tables in each scope:

- **Namespace:** every row of the namespace.
- **User:** `CODE_CALLER` (`server/erasure/store/predicates.py`): the rows filed under the
  user id or whose `actor` is one of the user's spellings. A coding plugin's run carries
  `user_id` `-`, so the `actor` arm is what finds a person's runs. The census predicates
  bound it in time, so a person who keeps running agents still passes the residue
  census: `RUN_STATE_CALLER_UP_TO` by `updated_at`, `RUN_ROW_CALLER_UP_TO` by the
  `recorded_at` of a check or a link, and `RUN_INTENT_CALLER_UP_TO` by the `first_seen`
  of an intent, since an intent row first seen after the step was written after it. A
  link copies the run's person whoever reported it, so the person's user erasure reaches
  every link but a trailer marker, which carries no person and is reached only when the
  run is filed under their user id. A check a CI job reported on a person's run carries
  the job's principal, so the person's user erasure reaches it only when the run is
  filed under their user id. A coding plugin's run is filed under none: the erasure of
  its session and of its namespace find such a check.
- **Session:** the rows of the session (`SESSION_TABLES` in
  `server/erasure/domain/scopes.py`).

The deletes are lightweight (`LIGHTWEIGHT_PURGE_TABLES` in
`server/erasure/store/mutations.py`): a person's rows sit among every other run's.

A question is a task, which a namespace erasure deletes with its inbox. A user erasure's
step `tasks.person_delete` (`delete_person_tasks_by_user`) deletes the tasks
`PERSON_TASKS` matches: the reminders that name the user, and the questions addressed to
one of the user's label spellings (`q_addressed_to`) or posted by one of the user's
subjects (`from_subject`). A question's events carry no question text, and its outcome
no answer text and no answerer, so the answerer needs no task predicate. The answer
lives in the decision it recorded, a row of the namespace with `user_id` `-`: a
namespace erasure removes it, and the answerer's user erasure does not, so the decision
keeps the answer's text, its note and `decision_maker` naming the answerer. Erasing it
by answerer would need a user predicate over decision records that no step has yet.

## Rolling upgrades

- [A run's live state is written by N only](rolling-upgrades.md#the-rules)
- [Checks are recorded by N only](rolling-upgrades.md#the-rules)
- [The fleet read is served by N only](rolling-upgrades.md#the-rules)
- [Commit and PR links are written and resolved by N only](rolling-upgrades.md#the-rules)
- [Linked runs on history and briefs come from N only](rolling-upgrades.md#the-rules)
- [Decision provenance is stored by N only](rolling-upgrades.md#the-rules): an outcome
  the previous build records rewrites the record without the provenance fields.
- [Intents are recorded by N only, and the plugins call `run.intent` only when health advertises it](rolling-upgrades.md#the-rules)
- [Runs by PR are served by N only; clients check `ignored_args`](rolling-upgrades.md#the-rules)
- [`code.why` is served by N only](rolling-upgrades.md#the-rules)
- [Questions are served by N only](rolling-upgrades.md#the-rules)
- [Presence is served by N only](rolling-upgrades.md#the-rules)
- [Catch-up is served by N only](rolling-upgrades.md#the-rules)
- [Linked-run presence is served by N only](rolling-upgrades.md#the-rules)

## Invariants

- A run's free text (`doing`, `last_action`, its goal, an intent's `summary`, a check's
  command and summary) is read only by readers of the run's namespace, through
  `run.get`, `run.active` and `run.intent`.
- A run outside the namespaces a caller reads is answered only at its tier, through the
  allow-list projections of `server/tasks/domain/run_visibility.py`, and only when its
  person chose presence, the scope is not `off` and its namespace is not restricted; at
  tier NONE it is neither answered nor counted, beyond its share of the row limits of
  the presence read and the contested reads.
- A presence audience is decided per repository from the grant on its trunk code
  namespace, once per request, and any check that cannot be verified shows nothing.
- A run in a namespace the caller cannot read, outside a narrowed token's scope, or
  opened by the server itself answers as missing (404), never 403.
- A run's open-question count, its waiting state and that state's `state_since` include
  every open question the run asked, one routed with `to` into a namespace the reader
  cannot read included, and nothing in `run.active` or `run.get` names such a question:
  `oldest_question` comes only from a namespace the reader reads.
- A run whose task is blocked on a person reads `task_blocked`, with `state_since` the
  task's last change, for every reader of the run's namespace, one who cannot read the
  task's namespace included, and only for a task the run's writer could read when it
  named it (`task_inbox_of`). Waiting is a fact of the run, as for a question, and no
  answer names the task's inbox.
- Every `run_state` write reads the row it builds on under `own_write_reads()` and takes
  its version by the version rule; no write takes the column's default.
- No run coordination statement reads `loom.agent_events`.
- Every read of `loom.run_state` filters a sort-key prefix under `FINAL` and carries a
  `LIMIT`; a list of `(namespace, run_id)` pairs is bound a slice at a time
  (`query_all_sliced` in `server/core/repo_base.py`).
- Every free-text field (`doing`, `last_action`, a requirement's text, a summary's texts,
  a check's command and summary, an intent's `summary`) is bounded on the wire, masked on
  the server and checked against the namespace's blacklist; every name a run reports
  (`branch`, `task_id`, a repository's `owner/name`, a check's name and subagent) is
  bounded and masked, and an intent's paths and symbols are bounded and never recorded
  with a control character (`normal_path`, `normal_symbol`).
- A call's checks are counted against the run's limit, under `own_write_reads()`,
  before anything of the call is written.
- A repository reference resolves through the code registry only for a repository the
  writer may read.
- An intent's answer names a run outside the namespaces the caller reads only as
  presence, to a maintainer of its repository, or to every reader of its code index
  under `run_presence_scope=readers`; a hidden overlap names only the caller's own path
  or symbol, and an overlap at tier NONE is neither answered nor counted, beyond its
  share of the overlap read's row limit. A token narrowed below the namespace is refused
  `run.intent` (403), whatever run it names.
- Every read of `loom.run_intents` binds `org` and `repo_id`, groups by the key without
  `actor` and carries a `LIMIT`; the overlap read keeps only the rows of live runs.
- The code index adds to an intent only for a caller who reads the repository's code
  namespace, and a code-index read never fails `run.intent`.
- A link row copies its person, client and presence from the run's live state, never
  from the body or the writer's token; every version of a link key keeps the
  `recorded_at` of its first write, and a `moved` version follows its linked row in the
  same insert.
- No reader aggregates link rows with `any()`: a trailer row never decides a run's
  person, client or presence.
- `run.active` with `pr_number` lists a linked run in full only from a namespace the
  caller reads, as presence only at its tier in the pull request's repository by the
  presence its link carries and while its live state still says `on`, and never as
  presence under a `task_id` filter; of a
  repository whose code namespace the caller does not read, only a run that named the
  pull request itself.
- A code answer lists a linked run in full only to a reader of the run's namespace, as
  presence (`LINKED_PRESENCE_KEYS`) only at its tier in the answer's repository by the
  presence its link carries, so never for a run linked by trailers alone, and none to a
  token narrowed below the namespace; a presence run's goal, summary, requirement text
  and decisions are never read; a run's decisions never change a review brief's verdict.
- A question is posted by `question.ask` alone; its brief, poster and inbox are never
  edited and it is never moved, so every version of its row holds the brief the
  computed columns and the erasure predicate read.
- No question text reaches the precedent search before it is masked and has passed the
  inbox owner's blacklist.
- A question's row and events hold no answer text and no answerer: its outcome keeps
  `ANSWER_OUTCOME_KEYS`, and the answer's `done` event and the row's `last_actor` name
  `ANSWER_ACTOR`. A served answer reads the decision record version its answer wrote,
  never the key's active record.
- A question the caller cannot read answers as missing (404), whatever the reason.

## Source entry points

- `schemas/migrations/233_run_state.sql`, `schemas/migrations/239_run_checks.sql`,
  `schemas/migrations/243_run_intents.sql`, `schemas/migrations/246_code_run_links.sql`
  — the tables.
- `server/tasks/store/run_checks.py` — `counts`, `insert_checks`, `recent`,
  `summaries`.
- `server/tasks/store/run_state.py` — `fetch_state`, `states_of`, `namespace_states`,
  `repo_states`, `insert_state`.
- `server/tasks/domain/run_states.py` — `state_of`, `STATE_ORDER`, `merge_progress`,
  `signal_gap`, `state_writer_ok`, `touched`, `check_ran_at`, `derived_check_id`,
  `check_summaries`, `coverage`, `waits_of`, `oldest_question`.
- `server/tasks/app/run_progress.py` — `handle_run_progress`, `write_begin_state`,
  `write_close_state`, `state_facts`, `task_inbox_of`, `run_waits`, `check_drafts`,
  `admit_checks`, `check_rows`, `close_checks`, `run_story`.
- `server/tasks/app/run_active.py` — `handle_run_active`, the fleet read and its
  presence rows, and `_linked_rows`, the runs of a pull request;
  `server/tasks/app/run_board.py` — `board_intents`.
- `server/tasks/domain/run_visibility.py` — `Tier`, `tier_of`, the allow-lists,
  `project_active`, `project_linked`, `project_overlap`, `hidden_overlap`, `rank_seen`,
  `project_overlaps`, `visible_to`; `server/tasks/app/run_visibility.py` — `audiences`,
  `tiers`, `seen_overlaps`, `visible_for`.
- `server/tasks/app/run_resolve.py` — `resolve_run`, the run a call acts on, and
  `requested_run_id`; `run_person`, the person of a run;
  `server/observability/run_context.py` — `claimed_run`, `set_claimed_run`.
- `server/code/domain/run_links.py` — `RunRef`, `trailer_run_ids`, `strongest_source`,
  `branches_match`, `decide`.
- `server/code/store/run_links.py` — `link_set`, `for_run`, `for_prs`, `direct_for_shas`,
  `markers_for_runs`, `markers_for_prs`, `pending`, `insert_links`.
- `server/code/app/run_links.py` — `record`, `for_run`, `for_prs`, `direct_for_shas`,
  `linked_runs`, `linked_runs_in` (the runs a code answer lists), `prs_of_runs` (a run's
  PRs in the order it linked them), `record_trailers`, `mirror_trailers`,
  `resolve_pending`.
- `server/tasks/app/branch_runs.py` — `runs_on_branch`, the caller's own recent runs on
  one repository's branch.
- `server/tasks/app/linked_runs.py` — `views_for_links`, the one builder of a
  `LinkedRun`, and `link_tiers`, its tiers by link, which `run.active` with `pr_number`
  also calls;
  `server/tasks/store/runs.py` — `LINKED_PRESENCE_HEAD_COLUMNS`.
- `server/code/app/review_brief.py` — `_run_rows`, the rationale's `run_rows`.
- `server/code/app/why.py` — `handle_code_why`, `ledger_horizon`, `ledger_start`,
  `_place`; `server/code/app/repo_scope.py` — `readable_repository`;
  `server/code/store/index/pr_history.py` — `ledger_horizon_row`.
- `server/code/app/catch_up.py` — `handle_code_catch_up`;
  `server/code/domain/catch_up.py` — `encode_cursor`, `parse_since`, `module_of`;
  `server/code/store/index/pr_history.py` — `prs_merged_after`;
  `server/code/store/index/reviews.py` — `review_brief_heads`.
- `server/tasks/app/run_progress.py` — `record_links`, `record_close_links`.
- `server/memory/domain/decision_provenance.py` — `ANSWERED_VIA`, `PERSON_ANSWERED`,
  `DecisionProvenance`.
- `server/memory/app/answer_provenance.py` — `transport_override`, `record_provenance`.
- `server/memory/app/decision.py` — `ensure_schema`, `handle_decision_record`,
  `handle_decision_precedents`; `server/memory/app/records.py` — `add_schema_fields`.
- `server/tasks/app/run_intent.py` — `handle_run_intent`.
- `server/tasks/domain/intents.py` — `excluded`, `classify`, `rank`, `shared_pairs`,
  `their_paths`.
- `server/tasks/store/run_intents.py` — `insert`, `overlap_hits`, `for_run`,
  `contested`, `path_counts`.
- `server/code/app/symbol/radius.py` — `intent_radius`, `trunk_changes`;
  `server/code/app/symbol/edges.py` — `callers_depth1`.
- `server/tasks/domain/repo_ref.py`, `server/tasks/app/repo_ref.py` — the repository
  reference.
- `server/tasks/domain/run_text.py`, `server/tasks/app/run_text.py` — `clean`, `masked`,
  `masked_texts`.
- `server/erasure/store/steps_ledgers.py` — `delete_run_ledger_by_namespace`,
  `delete_run_ledger_by_user`, `delete_run_ledger_by_session`,
  `delete_person_tasks_by_user`; `server/erasure/store/predicates.py` — `PERSON_TASKS`.
- `schemas/migrations/248_tasks_question_columns.sql` — the question columns.
- `server/tasks/domain/questions.py` — `default_inbox`, `reserved_for_questions`,
  `derived_key`, `build_brief`, `parse_brief`, `question_status`, `resolve_choice`,
  `settles`.
- `server/tasks/app/questions.py` — `handle_question_ask`, `handle_question_answer`,
  `answer_view`, `open_questions_for`, `questions_for_run`.
- `server/tasks/store/questions.py` — `open_for_run`, `for_run`, `open_counts_by_run`,
  `open_for_namespace`, `question_counts`; `server/tasks/store/repo.py` — `task_waits`.
- `server/memory/app/decision.py` — `decision_versions`;
  `server/memory/store/records.py` — `decision_record_versions`.

## Related

- [Runs](../features/runs.md) — the run ledger from the caller's side, its
  [live state](../features/runs.md#live-state), its [checks](../features/runs.md#checks)
  and the [active runs](../features/runs.md#active-runs).
- [Tasks and decisions](../features/tasks-and-decisions.md)
- [Storage layout](storage-layout.md#runs-tasks-and-leases)
- [Rolling upgrades](rolling-upgrades.md)
- [Security](security.md)
