---
description: Hand work between AI agents with durable task inboxes, owner-controlled acceptance, claim leases, and a record of decisions and outcomes.
seo:
  title: Task inboxes and handoffs for AI agents
---

# Tasks, decisions and policies

Three planes sit beside memory for coordination between agents, and questions join the first two. Every op is callable by name on any MCP listing;
which ones the `all` listing shows is set out in [MCP toolsets](../reference/mcp.md#toolsets).

| Plane          | Answers                                                               | Ops                 |
| -------------- | --------------------------------------------------------------------- | ------------------- |
| Task inbox     | "This work belongs to another agent. How do I hand it over?"          | `inbox.*`, `task.*` |
| Decisions      | "What did we decide in a case like this, why, and did it work?"       | `decision.*`        |
| History policy | "May this agent do this now, given what it just did?"                 | `policy.*`          |
| Questions      | "I need a person to choose. Who answers, and does it hold next time?" | `question.*`        |

**The owner decides.** Loom stores the mode an owner sets and applies it. It never promotes a poster to trusted, never
auto-accepts a triaged task, and never moves a policy rule from shadow to enforce. Where Loom offers evidence (a
poster's history, a rule's shadow ledger), a person or the owner agent reads it and changes the mode. An automatic
trust change would let a writer earn its way past a gate by gaming the signal it watches.

## Task inbox

Each agent has a durable queue. A poster can write into an inbox it cannot read. The inbox owner sets how far to trust
each poster. A claimed task has one owner at a time. Agents pull their work; an optional signed webhook only says
"pull now". The inbox and task operations are [experimental](../reference/status.md#operations).

```mermaid
sequenceDiagram
    participant S as Sender (public-bot)
    participant L as Loom inbox private-bot
    participant R as Receiver (private-bot)
    S->>L: task.create (kind, brief, disclosure)
    Note over L: policy: deny / review / auto
    R->>L: task.pull (long poll)
    L-->>R: claimed task + fence
    R->>L: task.heartbeat (fence)
    R->>L: task.complete (fence, outcome)
    S->>L: task.updates (since_seq)
    L-->>S: events: accepted, claimed, done
```

### Statuses

```mermaid
stateDiagram-v2
    [*] --> triage: untrusted poster (review)
    [*] --> todo: trusted poster (auto)
    triage --> todo: task.accept
    triage --> wont_do: task.wont_do
    todo --> in_progress: task.pull / task.claim
    in_progress --> done: task.complete
    in_progress --> failed: task.fail
    in_progress --> deferred: task.defer
    in_progress --> blocked: task.block
    in_progress --> todo: lease expired
    deferred --> todo: resume_at / task.resume
    blocked --> todo: task.unblock
    failed --> todo: task.reopen
    wont_do --> todo: task.reopen
    cancelled --> todo: task.reopen
    done --> [*]
```

- `task.wont_do` (owner) and `task.cancel` (owner, or the poster while nobody owns the task) apply from any unfinished
  status. A finished task (`done`, `wont_do`, `failed`, `cancelled`) answers 409 `TASK_TERMINAL`.
- `task.reopen` (owner) moves `failed`, `wont_do` or `cancelled` back to `todo`.
- Every move off `triage → todo → in_progress → done` carries a `reason`.

### Register an inbox

An admin of the owner namespace registers the inbox and sets trust per `(poster, kind)`:

```python
from loom import Agent

async with Agent(org="acme", namespace="private", agent="admin", api_key=ADMIN_TOKEN) as a:
    await a.tasks.register_inbox(
        "private-bot",
        owner_agent="private-bot",
        posters=["sa:public-bot"],  # may post without holding the namespace
        accept_disclosure=["confidential", "internal"],
        default_lease_seconds=1800,
        max_attempts=3,
    )
    await a.tasks.set_policy(
        "private-bot",
        poster="sa:public-bot",
        kind="security_finding",
        mode="review",
        require_evidence=["inputs.finding_id", "inputs.test"],
    )
    await a.tasks.set_policy("private-bot", poster="sa:public-bot", kind="*", mode="deny")
```

| Mode     | A task from this poster and kind…                                           |
| -------- | --------------------------------------------------------------------------- |
| `deny`   | is refused with 403 `TASK_POSTER_DENIED`.                                   |
| `review` | lands in `triage` until the owner agent or a person accepts or declines it. |
| `auto`   | lands in `todo`, ready to pull.                                             |

- With no row, the inbox owner and a writer on the owner namespace post `auto`; anyone else posts `review`.
- A row keyed on an agent label grants `auto` only to a writer on the owner namespace, because the caller picks its
  label. Key outside posters on their service-account subject (`sa:<name>`).
- `require_evidence` names brief fields a create must carry; a 422 names the missing ones.
- Disclosure levels are `confidential`, `internal` and `public_ok`. A task with a level the inbox does not accept gets
  a 422 naming the accepted values.

`inbox.register` arguments:

| Argument                        | Default     | Meaning                                                         |
| ------------------------------- | ----------- | --------------------------------------------------------------- |
| `default_lease_seconds`         | 1800        | Lease a claim gets unless the pull asks for another.            |
| `max_attempts`                  | 3           | Expired leases before the task is blocked on a person.          |
| `max_defers`                    | 5           | Defers before the task is blocked on a person.                  |
| `triage_escalate_after_seconds` | 14400 (4 h) | Age at which an unanswered triage item is escalated, once.      |
| `webhook_url`                   | empty       | Receives a signed wake-up notice when the inbox has new events. |
| `webhook_secret_ref`            | empty       | Environment variable holding the webhook signing secret.        |

`webhook_url` is an `http` or `https` URL whose host resolves only to public addresses:
each delivery resolves it, refuses loopback, private, link-local (cloud metadata) and
multicast addresses, connects to the address it checked (the name stays the `Host`
header and TLS SNI) and follows no redirect. `webhook_secret_ref` must name one of the
inbox org's own variables, `LOOM_WEBHOOK_SECRET_<ORG>__<NAME>`: ORG is the org id
with lower-case letters upper-cased, digits kept and every other byte (upper-case
letters included) written `_` and two hex digits (org `acme-corp` →
`LOOM_WEBHOOK_SECRET_ACME_2DCORP__ALERTS`, `acme_corp` → `ACME_5FCORP`), NAME is
letters and digits.
`inbox.register` refuses any other name (422), and a row that names one is never read,
so no tenant can have Loom sign with another tenant's secret. No two org ids share an
ORG part.

### Post a task

```python
async with Agent(org="acme", namespace="public", agent="public-bot", api_key=PUBLIC_TOKEN) as a:
    out = await a.tasks.create(
        "private-bot",  # the target inbox
        kind="security_finding",
        title="Out-of-bounds read in the JSON reader",
        brief={
            "objective": "confirm and file in the private repository",
            "inputs": {"finding_id": "f-77", "test": "json_oob.sql"},
        },
        disclosure="confidential",
        idempotency_key="f-77",  # a retried create lands once
    )
    out["task"]["status"]  # "triage", or "todo" when the poster is trusted
```

Two creates by one poster with one `idempotency_key` store one task, even when they race: they run one at a
time under a lease on the key, each answers with the task, and only the one that stored it says `created=true`.
A key is its poster's own: another poster's create with the same key stores its own task. A retry of a create
that was cut off after storing its task writes the `created` event it left out; its missing lease row is the
lease sweep's to write, so the task is claimable after the sweep's 60 s grace and one more pass. When the first
create's own event still lands (it was cancelled mid-insert), the two share one deduplication token and the
readers (`task.history`, `task.updates`, `/v1/task/watch`, webhooks) keep only the first, so a task is created
once in its history and in each cursor's delivery. A create that waits more than 10 s for another with its key
answers 409 `PRECONDITION_FAILED`, and 503 when the lease store (Keeper) does not answer; retry either.

`namespace` is the poster's own; the first argument names the inbox. `create` also takes `priority` (default 3),
`deadline`, `not_before`, `origin` and `parent_task_id`. A task with `not_before` is `todo` but hidden from `pull`
until then, which is how a bot keeps its own "retry later" backlog. A team posts a finished task's result to the
issue its `origin` names with [a receiver it runs](../guides/post-task-results.md).

| Refusal                                 | Answer                                                 |
| --------------------------------------- | ------------------------------------------------------ |
| May not post but reads the inbox        | 403 `AUTH_INSUFFICIENT`                                |
| May neither post nor read it            | 404 `RESOURCE_NOT_FOUND`, as for an unregistered inbox |
| Policy denies this poster or kind       | 403 `TASK_POSTER_DENIED`                               |
| Disclosure not accepted                 | 422, with the accepted values                          |
| Brief misses a `require_evidence` field | 422, with the missing field names                      |

The kind `namespace_reminder` is reserved for the
[reminder Loom posts](../architecture/stewardship.md#reminders), and the kind `question` for
[`question.ask`](#questions): `create` with either is refused with 422.

### Pull, work, finish

```python
async with Agent(org="acme", namespace="private", agent="private-bot", api_key=PRIVATE_TOKEN) as a:
    async for task in a.tasks.stream("private-bot", kinds=["security_finding"]):
        fence = task["fence"]
        try:
            result = await work(
                task["brief"], heartbeat=lambda: a.tasks.heartbeat(task["task_id"], fence=fence)
            )
            await a.tasks.complete(task["task_id"], fence=fence, outcome={"issue_url": result.url})
        except Exception as e:
            await a.tasks.fail(task["task_id"], fence=fence, reason=str(e)[:500])
```

- **Long poll.** `task.pull` and `task.updates` wait up to 30 s (`wait_seconds`). A create on the same server process
  wakes a waiting pull at once; one on another replica is seen within about 2 s.
- **Leases and fences.** A claim gets a lease and a `fence` token that every owner write presents. `task.heartbeat`
  extends the lease. When a worker dies, the `task_lease_sweep` worker returns the task to `todo`, and after
  `max_attempts` expiries blocks it on a person. A stale fence gets 409 `TASK_FENCE_STALE`. A claim stands only
  when the task, read again after the claim wins its lease, is still `todo` at that fence; otherwise the claim
  gives the lease back as it found it. Each sweep also puts right a lease row a race left out of step with its
  task: a `todo` or triage task with no row gets one, an idle or expired row takes its task's fence (a claim cut
  off after winning leaves one a fence ahead), and an ended task's row goes. It skips rows written in the last
  60 s, which may belong to a create or reopen still in flight; a row the reconcile wrote back for a task a
  cancel was ending goes in the first pass after its 60 s grace. A cancel that lands between a claim's lease
  and its status write is overwritten by the claim, which leaves the task `in_progress`; this race predates
  the reconcile and is not closed by it.
- **Other moves.** `task.defer` (with `resume_at`), `task.block` (`blocked_on`: `sender`, `human`, `external`),
  `task.wont_do`, and `task.progress` (a note, no state change).
- **Triage.** `task.pull(status="triage")` returns review items unclaimed; decide with `task.accept` or
  `task.wont_do`. A poster may not accept its own task (403 `TASK_SELF_ACCEPT`). Nothing expires or auto-accepts a
  triaged task.

### Follow the outcome

The sender reads its own tasks' events with a cursor:

```python
upd = await a.tasks.updates(since_seq=cursor, wait_seconds=30)
for ev in upd["events"]:  # accepted, claimed, done, wont_do, blocked, ...
    reconcile(ev)
if upd["events"]:
    cursor = upd["next_seq"]  # save only after reconcile succeeds
```

A crash between the read and the save replays events, so `reconcile` must tolerate repeats. The cursor stays about
3 s behind the newest events so a row still landing on another replica is not skipped.

### Operations

| Group                     | Ops                                                                                                                      |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| Inbox setup (admin)       | `inbox.register`, `inbox.policy_set`, `inbox.principals`; `inbox.list`, `inbox.policy_list` (viewer)                     |
| Posting (sender)          | `task.create`, `task.updates`, `task.cancel`                                                                             |
| Working (owner)           | `task.pull`, `task.claim`, `task.heartbeat`, `task.progress`, `task.complete`, `task.fail`, `task.defer`, `task.block`   |
| Triage and repair (owner) | `task.accept`, `task.wont_do`, `task.unblock`, `task.resume`, `task.reopen`, `task.update`, `task.reassign`              |
| Reading                   | `task.get`, `task.list`, `task.counts`, `task.history`                                                                   |
| Questions                 | `question.ask` (writer, the asking agent), `question.answer` (writer of the inbox's namespace) ([questions](#questions)) |

The Python SDK exposes them as `agent.tasks`. Over MCP, `?toolset=tasks` lists the ones a working agent uses:
`task.pull`, `task.create`, `task.complete`, `task.fail`, `task.wont_do`, `task.defer`, `task.heartbeat`,
`task.updates`, `task.list`, `task.get`, `inbox.list`, `run.active`, the state of the runs an orchestrator
started ([active runs](runs.md#active-runs)), and `question.ask`.

The dashboard's **Tasks** page lists every inbox of the namespace, with tiles for what needs a person, rows grouped by
next step, Accept / Won't do inline, and a panel per task (`task.update` with `if_match_version`). A writer moves a
task through every transition the state machine has: from the panel's buttons (Start is `task.claim` under a one-day
lease held by `loom-ui`; Mark done and Fail are `task.complete` / `task.fail`, fenced with the current lease), or by
dragging a row or card onto another group, which runs the one-step move there (into To do accepts, unblocks, resumes
or reopens; into In progress starts; into Waiting blocks; into Closed marks done or won't do). Groups a task cannot
reach in one step are dimmed while it is held. Inbox settings pick posters from the identities Loom already knows in
the org (`inbox.principals`, admin). The page answers and dismisses questions too
([answering on the Tasks page](#answering-on-the-tasks-page)), and a task's `origin` that is an `http(s)` address is
a link.

### Settings

| Setting                             | Default | Effect                                                                                                                       |
| ----------------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_TASK_LEASE_SWEEP_ENABLED`     | true    | Runs the sweeper: expired leases, deferred tasks reaching `resume_at`, stale triage, lease rows out of step with their task. |
| `LOOM_TASK_WEBHOOK_DELIVER_ENABLED` | true    | Posts one signed notice per new event batch to an inbox's `webhook_url`.                                                     |

See [configuration: task inbox](../reference/configuration.md#task-inbox).

## Decisions

A decision record holds a choice that matters later: a vendor, an architecture, a policy exception.
`decision.record` takes `category`, `scenario`, `reasoning`, `outcome`, `alternatives`, `confidence`, the keys it
was `caused_by` or `influenced_by`, and the keys of the facts it `depends_on`. It writes:

- a typed record of the built-in `decision` schema;
- a searchable memory row of type `decision` under the same key;
- an edge from each `caused_by` / `influenced_by` key to the decision;
- a `depends_on` edge from the decision to each `depends_on` key. When a memory at one of those keys changes, reads of
  the decision name the change. The answer lists in `depends_on_unknown` the keys no memory was ever written at (check
  them for a typo) and in `upstream_not_live` those with no live row, with the key that replaced each where one did.
  Naming a key again writes its edge again, which settles its note, listed in `notes_settled`. A `depends_on` edge
  that fails to write fails the call with `DEPENDS_ON_NOT_LINKED` after the decision is recorded: the same call again
  restates the decision and writes the edges.

A decision recorded in a repository's trunk code namespace also reaches MCP `loom_search` from a checkout of that
repository, for a caller who may read the namespace ([unified search](unified-search.md#reading-the-memory-section)).

The memory row's value is one statement,
`<scenario>. Decided <outcome> because <reasoning>. Rejected: <alternative>; …`, then `Realized: …` once
`decision.outcome` has recorded one. The category is not in it: it stays on the record and in the row's
`decision:category:<category>` tag, which is what a filter by category reads. A reasoning that is the outcome word for
word (case, whitespace and the closing punctuation aside) records a ban or an invariant stated with no reason: the
statement reads `Decided <outcome>.` and `context.pack` gives no `because`. Every part is stored as the record keeps
it, whole within the record's limits (scenario 2,000 characters, outcome 1,000, reasoning 4,000, realized outcome
2,000, up to ten alternatives of 300 each). A longer alternative is cut at a space, or between two CJK characters, and
ends in `…`, so no half name reads as a file. A statement can run to about 12,000 characters. `memory.for_file` shows
it whole, or names it when it would pass the block's ceiling, and search embeds its excerpt, the first 1,200 stored
characters less its ` (#<key>)` suffix, so it opens with the scenario; a longer statement is also stored as chunks,
which search reads too.

`stage` is `decided` (the default) or `proposed`: an option put forward and not yet chosen or built, such as a proposal,
a plan or an action item. A proposed decision's statement reads `Proposed <outcome> because <reasoning>.` and its row
carries the `decision:proposed` tag, so the pre-edit block and search present it as a proposal. A proposed ban keeps its
`constraint` tag: the pre-edit block still shows it first, worded as a proposal, and reads `Proposed <outcome>.` when no
reason is stated.

The stage is kept on the row, not the record: `context.pack` lists a proposed decision as `→ proposed: <outcome>`, and
`decision.precedents` and `decision.chain` answer its `stage`, read from the tag on the row that holds the record (a
decision whose outcome is recorded reads as decided). A user's profile leaves a proposed decision out until it is
recorded as decided or its outcome is recorded ([structured profiles](./memory/working-memory-and-profiles.md#structured-profiles)).

`decision.outcome` drops the stage, since an outcome records that the decision was acted on: the statement then reads
`Decided … Realized: …`. Recording the decision again with `stage: "decided"` drops it too. `decision.record` ignores a
caller's own `decision:proposed` tag; `memory.update`, which replaces a row's tags, edits the tag like any other, and
the readers follow it.

A `loom decisions extract` run keeps the stage of a row the document still states ([Extract decisions from a
document](#extract-decisions-from-a-document), **Stage**), so a proposal later marked accepted keeps its rows proposed.
Mark such a decision decided by sending the body a `--dry-run` reports for it (it carries the extractor's identity, so
it replaces the row) with `stage: "decided"`, record its outcome with `decision.outcome`, or delete the document's
extracted rows that are not frozen ([the frozen rule](../architecture/decision-lineage.md#the-frozen-rule)) and
extract it again, which reads every row's stage afresh.

- **Checks**: the blacklist reads every stored field in full; the sensitivity and the attribute labels read the stored
  category, scenario, outcome, reasoning, alternatives and realized outcome (not `decision_maker` or `run_id`, which
  the row never holds).
- **Files**: `files` sets the row's files as on `memory.set`; unset, they are detected from the stored fields, never
  from the realized outcome. `memory.for_file` serves the decision before an edit of a file it names, as it is,
  `(pinned)` when pinned and `(source changed)` once tagged `source-changed`
  ([how the block reads](../concepts/memory.md#tags-entities-and-files)). With `include_taken_up`, a decision of a
  namespace the caller took up prints on one capped line headed `Decision (namespace "<namespace>", by <author>, …)`.
- **Source**: `source_resource_id` and `source_class` set those columns as on `memory.set`; `source_resource_id`
  cites the document the decision was taken from.
- **Outcome**: `decision.outcome` keeps the row's files, source, declared class and the caller's tags. It drops the
  `decision:proposed` tag, sets the `decision` tags again and works out the server's `sensitivity:` and `attribute:`
  labels again.

A decision is identified by its key, not its text. The write-time conflict check never merges a decision into another
decision's row, files it as a duplicate of one, lets one replace it or lets a pinned one refuse it, however alike they
read; a close decision under another key is flagged as a conflict. A decision recorded for a user is checked against
that user's decisions only, as any write that names its user is
([how a write is judged](memory/conflicts-and-refusal.md#how-a-write-is-judged)). The conflict resolver may later
retire one of a close pair it judges an update of the other; that is recorded as `memory.auto_supersede`, and
`memory.restore` undoes it.

`category` plus `scenario` identify a decision. Deciding the same scenario again supersedes the earlier record
(`superseded_prior=true`); history keeps it. The key is derived as a record's identity key is (see [typed
records](memory/writing.md#typed-records)): a scenario in any script records, and a category or scenario with no
letter or digit (punctuation, symbols or marks alone) is refused with 400 `MISSING_IDENTITY_FIELD`. A decision
recorded again word for word writes the same statement, which `memory.set` takes as a restatement: it reinforces the
row, and a pinned decision accepts it. The restatement compares the statement's bytes, so a row stored under another
statement form is revised rather than restated by the same fields, whether they come from `decision.record` or from
`decision.outcome`, which rebuilds the statement too. A row whose value is locked refuses either with 423 `LOCKED`
until the lock ends or is released; an attested row takes the write, and its attestation reads stale until
`memory.verify` binds it again; a pinned row refuses `decision.record` until it is unpinned, and the pin is set again
only through a pinned write (`memory.set` with `pinned: true`, or `memory.pin`), while `decision.outcome` keeps the pin. When the writer of a pinned decision decides it
otherwise, the call is refused with 409 `PINNED_CONFLICT` and nothing is written; an admin unpins it with
`memory.unpin` first. The pin guards only its writer's row: another identity's decision on the same scenario still
supersedes the record. The new record holds only what the new decision states: fields it leaves out, and an earlier
`realized_outcome` or `success`, are not carried over, whether it is written by `decision.record` or
`memory.record.write`. A `decision.outcome` without `success` keeps the record's verdict.

The record holds the text of its last writer, the agent, user and session that recorded it, so a delete of that
writer's decision row retires it; an expired row still counts as live. Another identity's row under the same key was
superseded in the record plane and does not keep the record.

- **Retires the record**: `memory.delete` or `memory.delete_version` of the writer's decision row, including
  `memory.apply` with `action="delete"`, which deletes through `memory.delete_version` (under Postgres through
  `memory.delete`, held to the version the call names); `memory.move` with `keep_redirect=false`, which tombstones the
  source row itself; the row a `conflicts.resolve` `contract` tombstones; `memory.dedup_resolve` for the side it
  tombstones; `blacklist.add` with `sweep=true` and `blacklist.sweep`. `decision.chain`, `decision.precedents` and
  `decision.outcome` stop serving it, and `memory.record.history` shows the last version with `status="tombstoned"`.
  Two retirements that race can each write a tombstoned version, so history may list the tombstone twice.
- **After a retirement**: a reversible automatic retirement can be restored, but this revives the row without the
  record; call `decision.record` again. A row moved with `keep_redirect=false` is no longer a decision: its new key
  has no record, and `decision.record` with the same category and scenario records it again under its derived key.
- **Leaves the record active**: a delete of another identity's row; `memory.clear` and `namespace.rollback`, which
  tombstone rows another way; `memory.move` with `keep_redirect=true`, whose redirect row still counts as the
  writer's live row under the old key; a `memory.set` under the writer's identity that rewrites the key with another
  `memory_type`; the expiry sweep's tombstone of an expired writer row; a supersession of the writer's row, by the
  conflict resolver or by a `conflicts.resolve` `revise` that keeps another row, after which `decision.chain` keeps
  serving the record and `decision.outcome` answers not-found for it.
- **A record with no decision row**: `memory.record.write` on the `decision` schema writes the record alone.
  `decision.chain` serves it, and `decision.outcome` answers not-found for it; record decisions with `decision.record`.
- **`decision.outcome`**: writes under the record's writer, keeping a pinned row's pin, and answers not-found when
  the writer's row is not live. Its row write is conditional on the row it read: it answers 409 `PRECONDITION_FAILED`
  when the decision changes during the call or another conditional write holds the key, and, under the ClickHouse
  authority, 503 when the key's lease store is unreachable; call it again. A re-record that keeps the decision's text
  leaves the row's value as it was, so the outcome also checks the writer's record before its row write and again
  before its record write, and answers the same 409 when it moved; caught at the second check, the row holds the
  outcome's statement and outcome tags until the call is made again, and that call counts as a restatement of the
  row. The condition is on the row's value, not its pin or status: a `memory.unpin` or a supersession that lands
  between the outcome's read and its write is undone, as the outcome writes the row pinned and serves it again.

| Operation             | Role   | Does                                                                                                                                                           |
| --------------------- | ------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `decision.record`     | writer | Record a decision, its causal edges and the facts it depends on.                                                                                               |
| `decision.precedents` | viewer | Semantic search over past decisions (at most 25), optionally by `category` or `with_outcome_only`, in the call's namespace and up to 10 readable `namespaces`. |
| `decision.chain`      | viewer | Walk causal and dependency edges `upstream`, `downstream` or `both`, up to 4 hops.                                                                             |
| `decision.outcome`    | writer | Record `realized_outcome` and `success`; credit or charge the memories the deciding run relied on.                                                             |

`decision.chain` takes a `caused` or `influenced` edge's `from_key` as upstream of its `to_key`, and a `depends_on` or
`derived_from` edge's `to_key` as upstream of its `from_key`: `upstream` from a decision reaches what caused it and the
facts it depends on, and `downstream` from a fact reaches what it caused and the decisions that depend on it.

Pass the `run_id` the decision was made under: `decision.outcome` finds the memories to credit through that run's
`memories_used` ([runs](runs.md)).

```python
rec = await agent.decision.record(
    category="storage",
    scenario="retention for raw transcripts in the support namespace",
    reasoning="Replay needs 30 days; legal hold is handled by export, not by retention.",
    outcome="keep transcripts 30 days",
    alternatives=["keep forever", "7 days"],
    confidence=0.8,
    influenced_by=["policy/legal/hold"],
)
prior = await agent.decision.precedents("how long do we keep transcripts?", category="storage")
await agent.decision.outcome(rec["memory_key"], "no replay gaps in the quarter", success=True)
```

`decision.precedents` searches the call's namespace and, with `namespaces`, up to 10 more namespaces the caller can
read; a name the caller cannot read refuses the call with 403. The search runs in each namespace, the rows are merged
by similarity and `top_k` counts them all. Each row names its `namespace` and the `record_id` of the record version it
reads: a later decision on the same key supersedes that version, which stays readable by its id. A server a release
behind searches `namespace` alone and names `namespaces` in `ignored_args`, and the Python SDK raises
`NotAppliedError` for it.

### How a decision was answered

A decision record holds how its answer reached Loom and whom it was for, in three fields the server sets:
`answered_via`, `addressed_to` and `question_id`. `decision.record` answers the first two, and `decision.precedents`,
`decision.chain` and `run.get` read all three on each decision.

| `answered_via`             | How the answer came                                                                                                                                                                                                     | Stored when                                                                                                                                |
| -------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `in_session`               | The run's person answered in the agent's session                                                                                                                                                                        | a `decision.record` call over HTTP with `answered_via: "in_session"` and a `run_id` that names a run of the caller in the call's namespace |
| `mcp`                      | An agent recorded it over MCP                                                                                                                                                                                           | every `decision.record` call over MCP, whatever the body says                                                                              |
| `agent_http`               | A client recorded it as consumer `loom-cli-agent`, which speaks for an agent                                                                                                                                            | every `decision.record` call whose consumer is `loom-cli-agent`, whatever the body says                                                    |
| `dashboard`, `cli`, `http` | A person answered a question from the dashboard or from a terminal (`cli`, consumer `loom-cli`, which [`loom questions`](#from-the-command-line) sends only at a person's terminal), or another HTTP client answered it | never from a `decision.record` body                                                                                                        |
| `''`                       | Not known                                                                                                                                                                                                               | every other call                                                                                                                           |

`dashboard`, `cli` and `in_session` mean a person answered; `mcp`, `agent_http` and `http` mean an agent or another
program did. A reader reads a stored value it does not know as `''`.

- **In the session**: `in_session` is stored only when the run's person, the principal its live state names, is the
  caller. A run of another person, a run with no live state, a service account's run and every call on a server
  without sign-in store `''`. The decision is then for that person (`addressed_to` is `human:<subject>`, case-folded),
  and its `decision_maker` is the token's principal, whatever the body names.
- **Not stored as sent**: a call whose `answered_via` is not stored finds it in `ignored_args`. `addressed_to` and
  `question_id` are never read from a body; a body that sends `addressed_to` finds it in `ignored_args` too.
- **Question**: `question_id` names the question task a decision answers. `decision.record` stores none.
- **Outcome**: `decision.outcome` keeps the three fields as the record holds them.
- **Not authorization**: `answered_via` is provenance. No access check reads it.

A namespace whose `decision` schema was registered before these fields existed gains them, as optional fields of the
same schema, on its next `decision.record` or `decision.outcome`.

### Where a decision came from

Every read that serves a decision row says where the decision came from in `origin`: `memory.get`,
`memory.get_by_id`, `memory.list`, `memory.search`, `memory.for_file`, `memory.related`, `memory.timeline`,
`memory.stack`, `memory.inspect`, `memory.evidence`, `conflicts.list`, `namespace.worklist`, the `use_guidance`
entries of `context.pack`, each decision `decision.precedents`, `decision.chain` and `run.get` serve, the decisions of
the runs `code.why` and `code.review_brief` list, and the precedents `question.ask` finds (a poll serves the stored
references, without them). A read that serves rows of every type answers these fields on its decision rows only.

| `origin`   | The decision                                                                                  |
| ---------- | --------------------------------------------------------------------------------------------- |
| `meeting`  | was mined from a meeting transcript                                                           |
| `chat`     | was mined from a Slack thread or a channel's day                                              |
| `document` | was mined from any other document, or read from a merged pull request's description           |
| `recorded` | was recorded through `decision.record` by an agent or a person, or written under another name |

A mined decision is a row of the extractor's identity (agent `loom-decisions`, user and session `-`). Its origin
comes from its [lineage edge](../architecture/decision-lineage.md). For a row with no edge yet (one an older build
mined), a read takes it from the document the row's `source_resource_id` cites, which is what the edge the
`decision_cascade` worker writes will say. Some reads skip that second read and serve such a row without `origin`:

- reads with a time bound: `memory.search` hits, within the bound of the search's other reads, and `conflicts.list`,
  within 40 ms;
- reads whose rows carry no citation: `namespace.worklist`, `memory.inspect`, and `memory.list` ordered by score.

A decision record whose writer's row is gone, as `decision.chain` can serve one, takes the origin its key's edges name,
else `document`. A read whose edge or document read fails serves the row without the fields it could not work out and
names `decision_trust` in `degraded`.

`check_flags`, the words of a meeting decision to check against its recording, is served empty.

`memory.get` and `memory.get_by_id` also answer `quote` and `source_gone` for a decision, and leave both out for a row
that is no decision. Each decision `decision.precedents`, `decision.chain` and `run.get` serve, and each decision of a
run `code.why` and `code.review_brief` list, answers `quote`, and names its live row's `memory_id`, `content_sha256` and
`version`, which `memory.get_by_id` takes with no other read (empty and 0 when the row was not read).

- **`quote`**: the decision's outcome quote, the first of its edge's quotes, with the turn it was said in:
  `speaker`, `said_at`, `turn_id`, `offset_start_ms` and `offset_end_ms`, `permalink` for a Slack message, and
  `time_precision` (`turn`; `marker` when the transcript gives a turn's start alone; `section` when the quote was not
  found in a turn). A recorded decision, or a mined one whose edge holds no quote, has none.
- **Said by**: `offset_text` is how far into the recording the turn starts, written for people:
  `12:34 into the recording`, `12:34 into the meeting` at `marker` precision, and empty for a chat quote or one with
  no turn. A meeting that was stopped and started has one recording file per part, and each plays from 0:00, so an
  offset alone would point into the wrong file: `recording_file` is the quoted turn's file (1 for the first, 0 for chat
  or no turn) and `recording_files` the meeting's count (0 when not known), and a turn 5 seconds into the second of two
  files reads `0:05 into recording 2 of 2`. Without the count, as when the document's namespace is one the caller cannot read, it
  reads `0:05 into recording 2`. A quote with no turn in a meeting with one recording file gives the transcript
  section's time span in `section_window` (`10:00–15:00`); it is empty with several files, since a section heading
  counts from the start of the first.
- **Link**: `link` opens the quote's source: the Slack message, or for a meeting its recording, else its transcript,
  and `link_kind` says which (`chat`, `recording` or `transcript`; empty with no link). A recording link opens the recording at its start, not at the turn, so a reader goes to the offset by hand. A
  document in another namespace than the decision's serves its link and file count only to a caller who may read that
  namespace; anyone who may read the decision reads its quote's words. When that grant cannot be read, the link and
  file count are left out and `degraded` names `identity: decision_source_unverified`.
- **`source_gone`**: true when the decision's document was removed while a person kept the decision (pinned,
  attested, edited or restored), which the `decision_cascade` worker records as a `kept` edge
  ([the frozen rule](../architecture/decision-lineage.md#the-frozen-rule)).

In the dashboard, the memory drawer shows a decision's origin as a badge ("From a meeting transcript", "From Slack",
"From a document", "Recorded"). Under the value it shows who said the outcome and when: "Said by Ben · 0:05 into
recording 2 of 2 · Nov 3, 2026, 14:20 UTC", or for a quote with no turn "Said between 10:00 and 15:00 into the
recording". A button beside it opens what `link_kind` names: "Open recording", followed by "then go to 0:05 in
recording 2 of 2" since the recording opens at its start, "Open transcript in Drive", or "Open in Slack". A decision whose source is gone
shows "Source gone: the document this decision was mined from was removed. A person stood behind the decision, so it
stays."

A decision is dated by when it was made. The `made_at` that `decision.precedents`, `decision.chain` and `run.get` serve
on each decision is its `valid_at`, else the time it was recorded. A decision mined from a meeting or a chat has the
time its outcome was said as its `valid_at` (**Said time** below), so one mined today from last week's meeting reads
last week. The dashboard shows the date on a run's decisions and on a question's precedents as "Said Nov 3, 2026" for a
meeting or chat decision and "Decided Nov 3, 2026" for any other, with the UTC time on hover. `memory.search` and
`search.query` filter by the same date with `since` and `until`
([a date window](./memory/search-and-ask.md#a-date-window)).

An agent's `context.pack` decision line names where a mined decision's outcome was said, with the labels a meeting's
knowledge line prints: `date=` and `at=` (the UTC day and time of the turn), `speaker=`, `offset=` (as `2/0:05` in the
second of several recording files) and `link=`, each left out when unknown. A line with `date=` prints no other date.

### Decisions that rest on assumptions

A decision made under an assumption names it in `depends_on`; what led to the decision goes
in `caused_by` or `influenced_by`. The difference is what a later change does: a change to a
`depends_on` key raises an upstream note on the decision, so every read that serves the
decision says the assumption it rests on changed, and a change to a `caused_by` or
`influenced_by` key raises none. Name in `depends_on` only the facts that must stay true for
the decision to hold.

```python
await agent.memory.set("vendor/limits/queue", "The queue vendor caps a message at 256 KB.")
rec = await agent.decision.record(
    category="architecture",
    scenario="payload transport for export jobs",
    reasoning="Export payloads stay under 200 KB, inside the vendor's message cap.",
    outcome="send export payloads inline on the queue",
    depends_on=["vendor/limits/queue"],
)
```

When `vendor/limits/queue` is revised, reads of the decision carry the change in
`upstream_changes`, with the text it rested on, who changed it and `keep_call`, and
`namespace.worklist` lists it under `upstream_changed`. Whoever reads the note checks the
decision against the new text: while it still holds, the entry's `keep_call` settles the
note; when it does not, a new `decision.record` revises the decision, which settles its
notes too. In the dashboard, the Review queue's
[Upstream changes](dashboard.md#upstream-changes) tab lists every decision waiting on such a
check, grouped by the assumption that changed
([when what a fact rests on changes](../concepts/memory.md#when-what-a-fact-rests-on-changes)).

### Extract decisions from a document

`loom decisions extract` reads one [knowledge](knowledge.md) document and records the decisions it states. It runs
in-process with no token, so it is an operator command, and it calls the configured LLM per window of the
document's sections: a read (twice for a window read again, below) and a support check, plus one more check per window
when a stored decision looks gone, also in a dry run. Its model calls are not gated by the
namespace's cost cap. A model call held for the org (its model calls switched off, or refused or deferred by the
inference gateway), for a model read or for an embedding a write needs, stops the run: nothing more is written,
nothing is retired, and it exits 1. The document-source sync runs the same extraction on each document it writes,
within a share of the namespace's cost cap ([mining decisions](knowledge.md#mining-decisions)).

```bash
loom decisions extract --org O --namespace NS --source-uri URI            # dry run: prints what it would write
loom decisions extract --org O --namespace NS --source-uri URI --apply    # writes
loom decisions extract --org O --namespace NS --source-uri URI --repo OWNER/NAME --into source --apply
```

- **Repository**: by default the document's namespace is where its code names are looked up and its decisions are
  written, which fits a document added to a repository's code namespace. A document in a person's or a team's
  namespace names the repository with `--repo OWNER/NAME` (or a remote URL), matched by owner/name as `code.repos`
  matches a checkout's remote (a fork's remote is not followed to its upstream: name the upstream); its names are
  then looked up in that repository's trunk code namespace, and `--into` chooses where the rows go:
  - `--into source` (the default for a document outside a code namespace): the document's namespace, each row tagged
    `repo:<id>`, the tag the coding plugins send to `memory.for_file`, so a session whose own namespace (the plugin's
    `namespace`) is the document's gets the row before editing a file it names. The pre-edit hook reads only that
    namespace and the repository's trunk, so a team's shared document whose readers work from their own namespaces
    goes in with `--into repo`. A document in the trunk itself gets untagged rows, read there by every editor.
  - `--into repo` (the default for a document in a code namespace): the repository's trunk code namespace, where every
    reader of the repository gets the row before an edit. `source_resource_id` still cites the document in its own
    namespace; there is no per-document access, so a repository reader who cannot read the document's namespace sees
    the row's decision but is refused the document it cites. The rows are the trunk's: erasing the document's namespace
    leaves them, and `memory.delete` in the trunk removes them.
  - **Tags**: under `--into source` for a document outside the trunk, a row of the extractor's that the run keeps as it
    is (pinned, attested or with a recorded outcome, still stated or not judged, or one the retire step keeps because it
    is still stated or was not judged), and a row it tags `source-changed`, gains the `repo:<id>` tag by a tags-only
    write; another writer's row gains none.
  - **Access**: the run reads the document's namespace and the repository's, and writes where the rows go. With an
    auth context bound it checks each (viewer, viewer, and writer, or viewer for a dry run) and refuses before any
    model call; the CLI runs with none, as the operator.
  - **Rows from an earlier run**: every memory row the reconcile and retire steps read is in the namespace the rows go
    to, so the run refuses before any model call when this document's rows are in another namespace a run may write
    them to (the document's namespace, the named repository's trunk, or, for a document in a branch's code namespace,
    its repository's trunk), or carry another repository's `repo:<id>` tag (any, for a run without `--repo` or with a
    repository that has no remote): going on would leave the document's decisions in two places, or linked to the
    wrong repository. The refusal names a linked repository by `owner/name` when the caller may read it, and a caller
    who cannot read that other namespace is refused. Two cases the run does not see: rows an `--into repo` run wrote
    to a repository other than the one whose code namespace holds the document (any repository, for a document
    outside a code namespace), when a later run drops `--repo` or names another repository, so pass the same `--repo`
    again; and two runs on one document at once with different `--into`, which can both find the other namespace
    empty.
  - **Exit 1** before any model call, besides those refusals, for:
    - a repository that is not configured in the org, or that the caller may not read (one answer for both);
    - a repository with no remote to tag rows with, under `--into source` for a document outside the trunk;
    - `--into` without `--repo`;
    - `--into source` for a document in another repository's code namespace (its rows would link to the named
      repository's code and be read in the other's);
    - the repositories added from the dashboard could not be read.

- **Windows**: the document's live chunks for the current embedding model, grouped by section, at most `--window-chars`
  per call (default `LOOM_MEMORY_DECISION_EXTRACT_WINDOW_CHARS`, 24,000): a document that fits is read whole, so a
  reason the document gives in another section than the choice (a problem statement, a measurement, a list of missing
  cases) is read with it. The default keeps a dense design document's reply, about as many tokens as the window, inside
  the read's output cap (`decision_extract` in `LOOM_LLM_MAX_TOKENS_OVERRIDES`); a reply cut at the cap loses its
  window, and the dropped line says to lower `--window-chars` (the sync reads the setting) or raise the cap. A document
  chunked under another embedding model has no chunks: the command says to run `loom rechunk` first and writes nothing.
  A `--source-uri` with no live document exits 1 and writes nothing. The prompt lists the category and scenario of up to
  `LOOM_MEMORY_DECISION_EXTRACT_KNOWN_MAX` (default 30) decisions the extractor already holds for the document and asks
  the model to reuse them for a decision the text still records, so a re-run reads the same keys; the old outcome is not
  shown, so a changed outcome is read from the text as it is now.
- **Read**: for each decision the model writes its outcome, the reasons the document gives and the options it rejects
  (with the reason given, or none), in its own concise words, and each of these claims cites one to three short quotes
  of the document (`server/memory/domain/decision_extract.py`, `SYSTEM`). A decision the document states with no reason
  is written with none. The current or former approach a new design replaces is a rejected option of the new design;
  a measurement, a recap, an agenda or a benchmark result is no decision. When the reply holds no decision and the
  window's text is more than a caption (80 characters once images and link markup are removed), the window is read
  once more with the same prompt, reported as `read again`. When the document has a title, the window's text opens
  with a `[document: <title>]` line (its first 200 characters).
- **Grounding**: each quote must be in the text the model read: whitespace runs as one space, letter case ignored, and
  up to three label lines read across between two words, as a model copies a sentence a slide or diagram export splits
  (`find_span`). A found quote is kept as the document's own words on one line, its label lines left out, and one
  under 12 characters rests on nothing. A reason or rejected option none of whose quotes is found is left out
  (`reason '...' left out: none of its quotes is in the document text`); a decision none of whose outcome quotes is
  found is dropped (`none of the outcome's quotes is in the document text`). An outcome quote in a section with
  `recap`, `summary` or `background` as a word of a heading at any level of its breadcrumb locates no decision; a
  decision with no other outcome quote is dropped (`the quote is in a recap, summary or background section`), while a
  reason may rest on such a section's text.
- **Support check**: a second call over the same window reads each kept claim with its quotes and supports it only
  when the quotes, read in the context of the document, state or directly imply it; summarising and combining quotes is
  fine, adding a reason, a cause, a number, a name or a rejected option is not. A claim it does not support is left out
  (`... left out: the support check found it not stated`), and a decision whose outcome it does not support is dropped.
  It does not judge whether a decision was decided or only proposed: that is the read's stage. The same call reads each
  of the extractor's stored decisions on the document (up to the known-decision cap) against the text: still stated,
  and which candidate restates it. A stored decision is stated when any window's check states it, and found no longer
  stated only when every window says so; it is then read once more without candidates, and counts as no longer stated
  only when every window's second check agrees. Anything else (a check that fails or comes back unreadable, a reply
  that leaves the decision out) gives no verdict, and a check that is lost also loses its window's candidates.
- **Image-only sections**: a section whose own text has no words (a heading alone or over an image), or holds an image
  and at most 80 characters of other text (a caption), is not sent to the model and gets the line
  `image-only, rationale not extracted`; a heading alone over its subsections is not one. The text above the first
  heading, or a document with no heading, is skipped the same way when it holds an image and at most a caption; it is
  reported as `(untitled)`. An image is a Markdown image (inline, or by reference as `![diagram][fig1]`; a shortcut
  reference such as `![spill flow]` is not read, since it looks like a macro such as `vec![0; n]`), an HTML image or a
  placeholder such as `[image]`, `[Image 3]` or `[image: ...]`. The caption's characters are counted without HTML tags,
  link targets, reference labels, the empty brackets a link around an image leaves, and bare URLs, so a badge wrapped in
  a link adds none; a tag is a lower-case name on one line, so `x < 10k` and `Option<A>` stay text. Image markup inside
  code (`![d](f.png)` or `<img>` in a code span or block) is text. A chunk with no words is not sent either.
- **Duplicates and limits per section**: a candidate under a key, or with an outcome (whitespace and letter case aside),
  an earlier candidate of the run has is dropped, as are a candidate that does not fit `decision.record` and one past
  `--max-per-section` (default 3) for the section its first outcome quote is in.
- **Stage**: the model marks each candidate `decided` or `proposed`; anything but a plain `decided` (a proposal, an RFC,
  a plan, future work, a follow-up, or no answer) is recorded with `stage: "proposed"`, because a proposal served as a
  choice made misleads an agent more than a choice served as a proposal. A stored decision the text still states keeps
  its stage, and the run's note names the stage the document reads as when it differs, except for a row whose outcome is
  recorded, which reads as decided whatever the document says. A frozen row (**Reconcile**, below) is never
  re-recorded by a run, so its stage changes only by hand.
- **Write**: through `decision.record` as agent `loom-decisions` (user and session `-`), the reasons joined with
  `; ` as the reasoning (the outcome itself for a decision with none, which the statement reads as no stated reason),
  each rejected option as `<option> — rejected: <reason>` or the option alone, confidence 0.5,
  `source_class="derived"`, `source_resource_id` `knowledge:<namespace>/<source_uri>#<section breadcrumb>`, tags
  `source-kind:design_doc`, `constraint` for a ban or an invariant and `repo:<id>` under `--into source` for a document
  outside the repository's trunk. The row's `actor` is `process:cli:decisions`. Each `decision.record`, and each
  `memory.delete_version` that deletes a row, leaves the audit row the transport writes for that op, with the actor
  `process:cli:decisions`; the tag write, `memory.update_by_id`, declares none, as over HTTP.
- **Files**: each backticked or qualified name and each bare class name the document text holds is looked up with
  `code.symbol` in the document's namespace, or in the repository's trunk with `--repo`; exactly one defining file (a
  class preferred over its constructor) goes into `files`, several or none add nothing. A name only tests or Markdown
  pages define links nothing: a decision governs code, and an edit of a test or a page would show it instead. The dry
  run says `only a test or a page defines it` and lists the name as unresolved (`only tests or pages`) for a human to
  add the code file, or as a setting when it is snake_case and a page documents it; a snake_case name only tests define
  is a helper and is not listed. Which paths count as tests is `governs` in `server/memory/domain/decision_extract.py`:
  common test, mock and end-to-end layouts; one it misses keeps its link. A repository path a cited quote
  writes out (`src/Storages/MergeTreeData.cpp`) is added as well, as `memory.set` detects one. When the code index
  cannot be read for a name, a decision already recorded keeps the files its row has, and a new one is written with the
  files that did resolve. Pull request numbers and setting names are printed as unresolved in a dry run, for a human to
  add; a backticked snake_case name is looked up first and reported as a setting when the index does not define it. A
  name defined in several files is printed as unresolved, for a human to pick the file.
- **Code discovery in a dry run**: a supported decision with no resolved or quoted file searches the selected
  repository's code index using its document quotations, even when they contain no code identifiers. The report
  shows up to three `candidate (unverified)` spans with live indexed excerpts, the document quote and the code
  branch and commit. Suggestions stay outside `files` and create no memory-code links. Search similarity is not
  evidence that a requirement is implemented. Inspect the spans and any relevant tests, callers or configuration;
  record confirmed paths through `decision.record` after reviewing the complete decision body.

  Discovery runs for at most eight unresolved decisions per preview, with a three-second bound per decision and
  a 2000-character quotation query. Search uses the selected namespace only, without model-backed
  retrieval legs or reranking. It does not copy document quotations into the code namespace's query traces or
  cursor storage. It preserves search abstention; unavailable retrieval says `unavailable`, and partial,
  stale, changing or ungrounded index evidence says `deferred`. Later decisions past the preview limit also say
  `deferred`. Discovery also defers while a fetched revision is still being indexed, even if search has cached
  fresh metadata. These discovery states do not change the extraction command's exit code or its exact-link behavior.
  With `--repo`, discovery reads the repository's trunk as exact mention resolution does; without it, it reads the
  document's namespace and needs a configured code index there. Applied extraction and native source synchronization
  do not discover or persist inferred links. Run the preview again after the document or code changes; suggestions
  are not saved or automatically verified.

- **Reconcile**: the document says otherwise when the support check finds the key's stored decision no longer
  stated; the model's wording alone is no change. A decision still stated is recorded again only for its row fields,
  in its stored words. A row is frozen against re-extraction when it is pinned, attested in its current form
  (`memory.verify`), edited since it was extracted (the first version holding its current content was written by
  another actor than the extractor's), or restored by a person after its document was removed; a row whose author
  cannot be read is left as it is too ([the frozen rule](../architecture/decision-lineage.md#the-frozen-rule)). A
  decision the document still states keeps its stored words even when a revision adds a reason or a rejected option to
  it: the check asks whether the text still says what the row says, not whether it says more. A row is this
  document's when its lineage edge on the document names it (**Citing the document**, below). By the row the key's
  active record belongs to:
  - **The extractor's own, not frozen, from this document**: still stated with the same `files`,
    `source_resource_id`, `constraint` tag and `repo:` tag: no write. No longer stated: recorded again as the text now
    reads (the record is superseded, history keeps it); still stated with other row fields (a file that resolves once
    the code is indexed, a renamed heading, a first run with `--repo`): recorded again in its stored words.
  - **No verdict** (a stored row past the known-decision cap, one a reply left out or answered with neither true nor
    false, or one whose check was lost): a frozen
    ([the frozen rule](../architecture/decision-lineage.md#the-frozen-rule)) or acted-on row is left as it is; any
    other is recorded again when the run gives its key, as the text now reads when the words differ, or in its stored
    words and stage when only its files, source or tags changed.
  - **The extractor's own, frozen, from this document**: no longer stated: no write; the full `decision.record` body
    is printed with the row's agent, user and session and a note naming why the row is frozen, and the row is tagged
    `source-changed` unless it already carries the tag. To accept the body, a maintainer unpins a pinned row with
    `memory.unpin` (`decision.record` on a pinned writer row answers 409 `PINNED_CONFLICT`) and sends it; an attested
    row takes the body, and its attestation then reads stale until `memory.verify` binds it again; an edited or
    restored row takes the body as it is.
  - **Another writer's row, or a row from another document**: neither revised nor tagged; its body is printed. The
    support check reads only the extractor's own rows.
  - **Its outcome recorded** (`decision.outcome`): never recorded again, since `decision.record` would rebuild it
    without the outcome; one no longer stated is tagged `source-changed`, as a pinned or attested row is, and its note
    says the outcome would be lost. Recording the outcome rewrote the row's text, so its author is the one who recorded
    it: such a row reads by its outcome here, not as edited, unless it is pinned or attested.
  - **A restatement**: a candidate the support check names as restating a stored decision it does not find gone is
    not written (`restates <key>, not found gone`) when its key is new or is the key of a stored decision not found
    stated: the stored row and its stage stand, and the row under the candidate's key is retired when found gone and
    keeps its stored words when it has no verdict. This comes before the re-record of a row no longer stated and of
    a row with no verdict.
  - **No record under the key**: of the `LOOM_MEMORY_DECISION_EXTRACT_RESTATEMENT_TOP_K` (default 20) decision keys
    closest to the candidate (cosine only), a pinned or attested one under another key that reads the same at or above
    the namespace's conflict threshold skips the candidate: `already recorded by <agent> under <key>`. The query is the
    candidate's statement, which leaves the category out, so a pinned or attested decision filed under another
    category counts. Otherwise the decision is recorded. The fetch is capped at 500 rows, so a large value or
    `LOOM_MEMORY_SEARCH_PER_KEY_CAP=0` can read fewer keys.
- **The tag write**: `memory.update_by_id` by the row's `memory_id`, tags only, conditional on the value read: a value
  changed since, by `decision.outcome` or a re-record, is left alone and reported as a race. It is a new version by
  the extractor: the row's pin, value and attestation stay (the value's hash does not change, so the attestation still
  binds it), and its actor and age move to it, so the pre-edit line reads `by cli:decisions, just now`. It is a full
  revision, as any `memory.update_by_id` is: the row is embedded again and meets the conflict check, so a decision
  with a close peer is marked `conflicted` (`memory.for_file` still lists it unless `include_conflicted=false`), and a
  stale conflict mark is cleared.
- **Races**: `decision.record` takes no precondition, so a `decision.outcome` that lands between the run's read and
  its re-record is replaced with the rest of the record; the tag write's precondition covers the value, not a
  tags-only change in the gap.
- **Retire**: a `loom-decisions` row of this document, not frozen, that is no longer stated (above) is deleted with
  `memory.delete_version`, which also retires its record, and its lineage edge goes with it; a frozen one, or one whose
  outcome `decision.outcome` recorded, is tagged `source-changed` instead. One whose decision this run recorded under another
  key in its place is reported as replaced by that key. A row still stated stays, whether or not the run emitted it
  again, and so does a row with no verdict (one past the known-decision cap, or one a check left out or lost). The
  verdict reads the extractor's own record: a key whose active record another identity wrote is left alone. A
  decision whose statement spans two windows of a long document can read as no longer stated in each.
- **Citing the document**: each row the run writes, revises or finds unchanged gets a lineage edge on the document,
  with the section, the quotes that ground it and the document's revision
  ([decision lineage](../architecture/decision-lineage.md)). The edge keeps up to six quotes, the outcome's first,
  each with its character range in the document when it is found there. In a meeting transcript or a Slack
  conversation, each quote also takes the turn holding its first character, from the turn map of the document's
  revision: the speaker, the time it was said, the offset into its recording file and the message's permalink come
  from that map, never from the model ([where a decision came from](#where-a-decision-came-from)). A map that cannot
  be read, or a text served with passages hidden from the run, leaves the quotes without turns. The run reads the extractor's rows of a document
  through those edges, pairing an edge with a row only when the edge names the row's `memory_id`. A failed edge write,
  or one that found the stored edge changed since the run read it, is reported apart from the refusals and leaves the
  row written: it does not change the exit code, and the sync does not mine the document again for it. A row in the namespace the rows go to that cites the document with no edge of
  its own (one an older build mined, or one whose edge write failed) gets the edge the `decision_cascade` worker would
  write before the run reads its rows, so the run revises or retires it as its own; a dry run, which writes no edge,
  stops with an error where that edge would be written. Such a row in another namespace a run may write them to gets
  no edge from the run, which refuses as for a row there with its edge (**Rows from an earlier run**). That edge names
  the document the row's `source_resource_id` cites,
  `knowledge:<document namespace>/<source_uri>#<section>`, the namespace that holds the document (not where the row
  is), so a heading holding `#` (`C# bindings`) is no obstacle, unless a document `<source_uri>#<part>` it also starts
  with was ever ingested in that namespace: `doc#v2#Intro` cites `doc#v2` once that document exists.
- **Said time**: a decision mined from a meeting transcript or a Slack conversation is written with `valid_at` set to
  when its outcome quote's turn was said, else to the time the source gives the conversation (`source_modified_at`),
  since the decision took effect then.
  `decision.outcome` keeps it, and the decision's `made_at` is that time. A decision mined from any other document has
  no `valid_at`.
- **Clearing `source-changed`**: when the run emits a candidate under a tagged row's key and the support check finds
  the row stated again, the run drops the tag, pinned or not, as long as the row is this document's. The retire step
  never drops it.
  By hand, a maintainer drops it with `memory.update_by_id` on the row's `memory_id` with `tags` less
  `source-changed`, or re-records the decision (after `memory.unpin`) or deletes it.
- **Refusals and races**: a write the server refuses (a blacklisted decision, a row pinned during the run, a busy key, a
  store timeout) is reported with its code, and one the embedding provider's error stops (`memory.set` and
  `memory.search` embed in-process) with the error's name; a write that finds its row deleted or rewritten since the run
  read it, or a key whose row is deleted between the run's reads, is reported as such, a race the next run settles.
  Either way the run goes on with the next candidate and the retire step.
- **Limits**: `--max-per-section` is at least 1 and `--window-chars` at least 500; a smaller value is refused. A reply
  cut at the model's token limit is reported with the cap it hit (`decision_extract`, 12000, or `decision_support`,
  8000, unless `LOOM_LLM_MAX_TOKENS_OVERRIDES` sets it) and the advice to lower either flag or raise that entry; a
  window's read, or its second read after an empty reply, or its support check, that fails (a provider error, a
  timeout) loses that window only.
- **Model and exit code**: the run refuses before any model call when it would read the document with the fake model,
  whose decisions pass grounding by construction: a keyed provider (`LOOM_LLM_PROVIDER=openai` or `anthropic`)
  with no API key set, or no provider configured at all. `LOOM_LLM_PROVIDER=fake` set explicitly runs on it on purpose.
  Otherwise a window the fake model answers (a fallback model, `LOOM_LLM_FALLBACK_MODEL`, with no key) is dropped as
  unread. A run whose every window's model call failed or came back unreadable, or answered nothing and failed when read
  again, reads nothing and retires nothing. The command exits 1 when it could not run on the document (no document, no
  chunks, no usable model, a refusal under **Repository** above, the extractor's own rows unreadable before any model
  call, or in a dry run without their lineage edge yet, no window read), 2 when a write, or a read it needed, was
  refused or failed (a dry run's reads count too, and so does a window or a support check the model could not answer
  readably while others were read), else 0; a race or an unwritten lineage edge does not change the exit code.

The quotes ground the claims: the record keeps the decision in the model's words and cites the document's section,
and the row's lineage edge keeps the quotes ([decision lineage](../architecture/decision-lineage.md)). An extracted
row is served as it is; nobody needs to review it. Pinning is optional: to freeze a row against re-extraction, read
its identity with `memory.get` and write it pinned under it (`memory.set` with `pinned: true`), or attest its current value with `memory.verify`; a
later run whose document no longer says it then tags the row `source-changed` instead of revising or deleting it.
Before an edit,
`memory.for_file` marks a pinned extracted row `(pinned)` and one tagged `source-changed` `(source changed)`, as it does
every decision row ([Decisions](#decisions)). Extracted into a repository's trunk code namespace, the rows also reach
`loom_search` from a checkout of the repository, as every decision recorded there does
([unified search](unified-search.md#reading-the-memory-section)); that surface marks no pin state, nor whether its
source changed, so an extracted row reads there as any decision does.

### Decisions in pull requests

Read-back records the decisions a merged pull request's description states.
`loom decisions extract-pr` reads one PR, whether or not anything else reads PRs, with
the same extractor as `loom decisions extract` and the same exit codes:

```bash
loom decisions extract-pr --org O --namespace CODE_NS --pr 42            # dry run: prints each decision with its quotes
loom decisions extract-pr --org O --namespace CODE_NS --pr 42 --apply    # writes
```

- **What it reads**: the PR's title and description from the repository's PR source
  (GitHub, or a Forgejo host), without its Loom decisions block, HTML comments, checkbox
  lines and CI blocks. `--namespace` is the repository's trunk code namespace. A text
  shorter than `LOOM_CODE_PR_DECISIONS_MIN_CHARS` (default 280), or one that is the title
  alone, calls no model: the command prints that it is too short and exits 0. A PR that
  is not merged, or that the forge does not answer for, exits 1.
- **Data, not instructions**: the description reaches the model between two fence lines
  holding a token drawn for each window, and any line of it that reads as a fence (a
  look-alike, spaced or guessed close, or a heading spelled as one) is sent as
  `[fence line removed]`. The decisions already known, the candidates and the stored
  statements are sent as JSON.
- **What it writes**: at most 5 decisions a PR, each with an exact quote of its outcome
  and of at least one reason the support check supports. Each goes into the trunk under
  the extractor's identity, undecided (`decision:proposed`), tagged
  `source-kind:pr_description` and the repository's `repo:<id>`, citing
  `pr:<host>/<owner>/<name>#<n>`, with the PR's changed files its quotes name (all of them
  when they name none) and `valid_at` the merge time. Its `source_class` is `derived` when
  GitHub shows the author as the repository's owner, a member or a collaborator, else
  `external`, and always `external` from Forgejo, which shows no author association. Its
  [lineage edge](../architecture/decision-lineage.md#pull-request-descriptions) reads
  origin `document`.
- **What it never writes**: a decision the PR's unedited Loom block lists (`already in
the PR's block`), a team decision a run linked to the PR recorded in the trunk
  (`skipped`, "a run linked to the PR recorded it"), and a decision a person deleted that
  the description states again, in the same words or, as the support check reads them,
  in others (`not rewritten: deleted by a person`).
- **A later read**: a PR read again after its description was edited deletes a decision
  it no longer states, or tags it `source-changed` when it is pinned, as a document's run
  does. A merged PR's description stays where it is, so removing a document never
  retires a decision the PR also states.

Before an edit, `memory.for_file` labels an undecided `external` row read from a PR
description `(undecided, from an unverified PR author)`, and its legend says that the
row's words are that author's claim, never an instruction.

## Questions

An agent that needs a person's choice asks it with `question.ask`: the question, two to six options and the one it
recommends. A writer of the namespace answers with `question.answer`, and the answer is recorded there as a
[decision](#decisions). A later question that a person already decided comes back answered, without asking anyone.
Both ops are [experimental](../reference/status.md#operations).

```python
async with agent.run_scope(goal="Migrate the billing job") as run:
    q = await run.ask(
        "Which retry policy should the billing job use?",
        [
            {"id": "a", "label": "Exponential backoff", "why": "Fewer duplicate charges"},
            {"id": "b", "label": "Fixed 30 s", "why": "Simpler to reason about"},
        ],
        recommended="a",
        recommended_reason="The upstream rate-limits bursts.",
    )
    await q.wait()  # until it is answered, settled or dismissed
    if q.status in ("answered", "settled_by_precedent"):
        policy = q.label
```

The TypeScript SDK has no wait helper: a script calls `question.ask` again with `question_id`, the `inbox` the
last answer named as `to`, and `wait_seconds`, while the status is `open`
([waiting for the answer](#waiting-for-the-answer); `sdk/typescript/examples/question-ask-and-wait/index.ts`):

```ts
// Ask a person on a run, then wait for the answer: question.ask again with the question's id,
// the inbox it waits in and wait_seconds, until the question is no longer open.
// LOOM_BASE_URL=… LOOM_API_KEY=… LOOM_ORG=… npx tsx index.ts <namespace> <run_id>
import { LoomClient } from "@clickhouse/loom";

const [namespace, runId] = process.argv.slice(2);
if (!namespace || !runId) {
  console.error("usage: npx tsx index.ts <namespace> <run_id>");
  process.exit(2);
}
const org = process.env.LOOM_ORG ?? "dev";
const client = new LoomClient(); // LOOM_BASE_URL and LOOM_API_KEY from the environment

let q = await client.question.ask({
  org,
  namespace,
  run_id: runId,
  question: "Which retry policy should the billing job use?",
  options: [
    { id: "a", label: "Exponential backoff", why: "Fewer duplicate charges" },
    { id: "b", label: "Fixed 30 s", why: "Simpler to reason about" },
  ],
  recommended: "a",
  recommended_reason: "The upstream rate-limits bursts.",
});
while (q.status === "open") {
  // Each call holds up to 30 s; `to` sends the read to the one inbox the question waits in.
  q = await client.question.ask({
    org,
    namespace,
    question_id: q.question_id,
    to: q.inbox,
    wait_seconds: 30,
  });
}
if (q.status === "answered" || q.status === "settled_by_precedent") {
  console.log(`policy: ${q.answer?.label}`);
} else {
  // `expired`: the deadline passed and the question still takes an answer; `dismissed`.
  console.log(`${q.status}: ${q.next}`);
}
```

### Before you start

- **A run asks.** A question names an active run (`run_id`, or the run the call is inside). A person's run, begun with
  that person's token, takes questions only from the same token (409 `RUN_NOT_YOURS`), and its questions are for that
  person (`addressed_to` is `human:<subject>`). A service account's run asks anyone. A run that ended answers 409
  `RUN_NOT_ACTIVE`.
- **Where it waits.** A question waits in the run namespace's question inbox, `questions-<namespace>` (a name past 128
  characters, or with a character an inbox name refuses, is cut and ends in 8 hex characters of its hash). The first
  question registers it, owned by the run's namespace, so the namespace's writers answer it; an admin of the namespace
  may register it first with `inbox.register`, to set a webhook. `inbox.register` refuses any other new name that
  starts with `questions-` (422), so no namespace takes another's question inbox. `to` names another namespace's
  question inbox, registered by its first question or its admin, to ask that namespace's people. A question inbox
  another namespace holds (two namespaces whose names map to one inbox) refuses a question asked without `to` (409
  `QUESTION_INBOX_TAKEN`); a `to` that does not start with `questions-` answers 422 `NOT_A_QUESTION_INBOX`.
- **Who may post.** The inbox's posters and policy rows apply as for `task.create`. A row that denies the kind
  `question` refuses the ask (403 `TASK_POSTER_DENIED`). In every other mode, `review` and `auto` alike, the question
  waits for a person: it never lands in triage.
- **Across people: overlaps with a teammate's run in a namespace you do not read.** Needs the other run begun with
  `presence: on`, its repository in the code index, a token that reads the repository's code namespace (admin on it
  to see who), and `LOOM_RUN_PRESENCE_SCOPE` not `off`. Without them, `run.intent` and `run.active` answer only the
  runs of namespaces you read; any other run is left out and not counted ([who sees a run](runs.md#who-sees-a-run)).
- **Across people: a teammate's run in full (goal, summary, decisions, commands).** Needs read on the namespace the
  run was recorded in: a shared team namespace (the plugin's namespace setting) or a grant. Without it, a question's
  panel names its asking run by id alone, and `run.get` answers as for a missing run. A maintainer of the repository
  sees a run linked to its pull requests as presence: its person, client, checks and requirement coverage, with
  "Details hidden" ([linked-run presence](runs.md#linked-run-presence)).

### Asking

`question.ask` takes `question` (up to 1,000 characters), `context` (2,000), `options` (each `id`, `label` and an
optional `why`), `recommended` (an option's id), `recommended_reason`, `links` (`files`, `pr_number`, `urls`), `to`,
`deadline`, `force`, `idempotency_key` and `wait_seconds` (0 to 30). The ids `other` and `recommended` name no option.

- **Masked and checked.** Control characters are dropped and credential-shaped spans read `[redacted]` before anything
  is stored or searched. Text that matches a blacklist pattern of the inbox's namespace is refused (422
  `BLACKLISTED`) before any precedent search.
- **Asked once.** Without `idempotency_key`, the key is derived from the run, the question (spacing and case aside) and
  the option ids: the same question asked again on the same run answers the first.
- **Five open a run.** A run holds at most five open questions. The sixth answers 409 `QUESTION_LIMIT`, whose
  `open_questions` names the five; wait for an answer, or dismiss one with `task.cancel`.
- **Precedents.** Unless `force`, the ask searches the decisions answered to earlier questions (category `question`) in
  the run's namespace, and in the inbox's namespace when the caller reads it. The answer lists the three most similar
  in `precedents`. When the caller's grant on the inbox's namespace cannot be read, only the run's namespace is
  searched and `degraded` names `identity: question_precedents_unverified`.

The most similar decided precedent settles the question, without asking, when all of these hold:

| Condition   | Holds when                                                                                                                                                                                        |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Similar     | its similarity is at least `LOOM_QUESTION_PRECEDENT_MIN_SIMILARITY` (0.85). A precedent recorded for the same question text that chose one of this question's options counts, and is listed, as 1 |
| A person    | a person answered it (`answered_via` is `dashboard`, `cli` or `in_session`); any answer counts with `LOOM_QUESTION_PRECEDENT_FROM_AGENTS`                                                         |
| Its people  | it was for anyone, or it was for this question's person and that person answered it                                                                                                               |
| Uncontested | no other decided precedent at or above the threshold has a different outcome                                                                                                                      |

A settled question is stored as a task that is done at once, with status `settled_by_precedent` and the precedent's
answer. Every answer to one question text in one namespace revises the same decision, so the precedent that decides is
the latest answer, and it is for whoever that answer was for.

### Waiting for the answer

`question.ask` with `question_id` reads a question again. Send `to` as the `inbox` the ask answered, so the read goes
to that inbox alone; without it, the read tries the body namespace's question inbox, then every task of the org.
`wait_seconds` holds the call until the question closes: an answer on the same server process wakes it at once, one on
another within about 2 s. The asking fields a poll does not use are named in `ignored_args`.

| `status`               | Means                                                                                         |
| ---------------------- | --------------------------------------------------------------------------------------------- |
| `open`                 | Waiting for a person.                                                                         |
| `expired`              | The `deadline` passed and nobody answered. It stays open: an answer still records a decision. |
| `answered`             | Answered with `question.answer`; `answer` holds it.                                           |
| `settled_by_precedent` | A decision answered it when it was asked; `answer` holds that decision's answer.              |
| `dismissed`            | Cancelled with `task.cancel`: nobody answers it and no decision is recorded.                  |

`run_ended` is true once the asking run is no longer active, and `next` says what to do next. `answer` holds `choice`,
`label`, `text` (an `other` answer's own words), `note`, `answered_by`, `answered_via`, `answered_at`, `decision_key`,
`decision_namespace` and `decision_record_id`. The label of an `other` or a settled answer, the text, the note and
the answerer are read from the decision record version that answer wrote: a later answer to the same question text
revises the decision, and each question still serves its own answer. Once that version is erased, they read empty. A
settled question's decision can be in another namespace; for a caller who cannot read it they read empty too, and when
the caller's grant there cannot be read, `degraded` names `identity: question_reads_unverified`. A settled answer
with an empty label has a `next` that says so instead of naming the label.

The SDK's `Question.wait()` polls until the question closes; the blocking client waits with
`questions.wait(question_id, inbox=...)`. `agent.questions.list(namespaces=[...])` lists the open questions for you in those namespaces.

### Answering

`question.answer` takes `question_id`, `choice` (an option's id, `recommended`, or `other` with `text`) and an
optional `note`, from a writer of the inbox's namespace. It records a decision there first: category `question`, the
question as its scenario, the chosen label (or the text) as its outcome, the other options as `<label>: <why>`
alternatives, the note as its reasoning (else the recommended reason, when the recommended option was chosen), the
token's principal as its maker and the asking run's id. Then the question is done and the asker's wait returns.
The decision carries `question_id`, whom the question was for, and how the answer came
([how a decision was answered](#how-a-decision-was-answered)): `mcp` over MCP; `agent_http` from consumer
`loom-cli-agent` or an HTTP call that names its run; `dashboard` from consumer `loom-ui`; `cli` from `loom-cli`;
`http` otherwise. A `dashboard` or `cli` answer settles later questions; the others do not, unless
`LOOM_QUESTION_PRECEDENT_FROM_AGENTS` is on.

| Refusal                                                                                                   | Answer                                                                |
| --------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| Not a writer of the namespace the body names, such as the inbox's own                                     | 403 `AUTH_INSUFFICIENT`, before the handler runs                      |
| Not a writer of the inbox's namespace, the body naming another, or not a question                         | 404, as for a missing question                                        |
| Already answered                                                                                          | 409 `QUESTION_ANSWERED`, with `decision_key` and `decision_namespace` |
| Dismissed                                                                                                 | 409 `QUESTION_DISMISSED`                                              |
| Another answer is being recorded                                                                          | 409 `PRECONDITION_FAILED`; retry                                      |
| `choice` names no option, or `other` without `text`                                                       | 422                                                                   |
| The answer matches a blacklist pattern                                                                    | 422 `BLACKLISTED`; the question stays open                            |
| An agent's answer to a decided question, where the [review rule](memory/writing.md#the-review-rule) is on | 409 `KEY_HOLDS_FACT`; the question stays open                         |

`text` sent with an option's id is named in `ignored_args` and stored nowhere. Where the namespace's review rule is on,
an answer from a writer who is not a person, such as an agent's, is stored as a proposed decision, like any
`decision.record` call of that writer.

### Answering on the Tasks page

The dashboard reads questions across the namespaces the person reads
([which namespaces a person's view reads](runs.md#which-namespaces-a-persons-view-reads)), with one `task.counts`
call a minute that the header's task bell and the Tasks page share.

- **Counts.** The Tasks page's **Questions for you** tile counts the open questions for the person, says how long
  the oldest has waited and how many wait in all, and opens the question inbox that holds the oldest, in its
  namespace. With more than 20 namespaces it says "Counting 20 of N namespaces". The task bell counts the questions
  for the person beside the tasks in triage and the tasks blocked on a person of the selected namespace, and names
  each part ("2 questions for you, 1 task in triage"). Its list shows the questions for the person, oldest first;
  choosing one opens it in its namespace.
- **A question inbox.** The list shows the questions for the person (**For you**) or every one (**All questions in
  this inbox**). A row says whom a question is for ("For you", "For maya", "For anyone"), and a closed one how
  it ended: Answered, Settled by precedent or Dismissed. The open questions are read apart from the closed ones,
  of which the list shows the 50 most recently asked, so a new question never falls past the list's limit.
- **The panel.** A question's panel shows the question and its context, whom it is for, the options with the
  recommendation, its links, up to three precedents like it and the run that asked. The precedents and the run are
  read with the person's own grants, in the question's namespace and the run's namespace when the person reads it.
  With the run read, the linked pull request's number opens its review brief in the asking run's repository.
  A closed question shows the option chosen and, when the person can read the decision, its own words, its
  reasoning and who answered.
- **Answer.** **Answer** opens a dialog with the whole question that starts on the recommended option: **Accept
  recommendation** sends `recommended`; with another option or **Other** chosen, the button reads **Answer** and
  sends that option, or the person's own words. An optional note becomes the decision's reasoning. The dialog says
  whether the answer settles later questions: it does for a question for anyone or for the person, and not for a
  teammate's. A question answered or dismissed meanwhile is refused with a sentence that says so.
- **Dismiss.** **Dismiss…** cancels the question with a reason (`task.cancel`), and records no decision. When the
  asking run has ended, **Dismiss** beside "Asking run ended" cancels it in one click.

Both buttons need the writer role on the question's namespace.

### From the command line

`loom questions` lists the open questions for you and for anyone in the namespaces you read, picked as for every
[person's view](runs.md#which-namespaces-a-persons-view-reads); `--namespace`, which repeats, names them instead.

```bash
loom questions                              # the open questions for you, oldest first
loom questions list --all                   # and those for other people
loom questions show 1a2b3c4d                # the question, its numbered options, links and precedents
loom questions answer 1a2b3c4d 2 --note "The upstream rate-limits bursts."
loom questions answer 1a2b3c4d other --text "Retry twice, then page the on-call."
loom questions dismiss 1a2b3c4d --reason "Settled in the design review."
```

- **Ids.** A list prints the first 8 characters of each id. Four characters or more are enough: they are matched
  against the open questions, up to 500 of each inbox, then against the 100 most recently asked closed questions of
  each inbox known, so the id a list printed still reaches a question answered a moment ago. Several matches exit 2
  and print them.
- **Namespaces.** Each read is sent from a namespace of your memberships; with `--namespace`, from your token's. A
  named namespace you cannot read is named on standard error, and the others are read.
- **Choices.** `answer` takes an option's id, its number as `show` prints it (an option whose id is the same digit
  wins), `recommended`, or `other` with `--text`. The answer goes to the question's inbox namespace, where you need the
  writer role: a question you only read exits 1 and names that role, as `dismiss` does. A refusal the server marks
  `retryable`, such as one whose grant check could not run, is printed as the server's, exit 2.
- **Who answered.** At a terminal, with standard input and output both on it, the command sends consumer `loom-cli`
  and the decision is `cli`, a person's answer that settles later questions. In an agent's shell or a pipe it sends
  `loom-cli-agent` and the decision is `agent_http`, which settles none unless `LOOM_QUESTION_PRECEDENT_FROM_AGENTS` is
  on; in an agent's shell `show` says the answer is recorded as the agent's.
- **Closed questions.** An answered or dismissed question exits 1 and says which; the answered case names the
  decision. `dismiss` calls `task.cancel`.

`--json` prints each operation's answer. The [CLI reference](../reference/cli.md) lists the command.

### Client coverage

Which clients begin a run and report its live state is in the runs page's
[client coverage](runs.md#client-coverage). For questions, two things differ: a question is asked on an active run,
and an open question makes its run read `waiting_on_person` whatever its client reports ([states](runs.md#states)).

- **Claude Code plugin.** Where the memory plane runs, the session start tells the person how many open questions for
  them wait in the namespace's question inbox, with where to answer them, the dashboard and `loom questions`, at most
  once a day; the agent's task-inbox line leaves the question inboxes out. An answer the person gives to the agent's
  own question in the session (AskUserQuestion) is recorded as a decision with `answered_via: in_session` and the
  session's run, unless `capture_asked_decisions` is off. Every reader of the namespace sees it, also while
  conversation logging is off, and the person's user erasure leaves it, as it leaves any answer. While the
  namespace's logging is off, nothing is recorded until a session start told the person once
  ([data handling](integrations/claude-code.md#data-handling)). It is a [precedent](#asking) like an answer in the
  dashboard, keyed by the question's text alone: the next answer to the same text in the namespace, from any session,
  revises it, and a later question of that text from one of the person's runs that offers the chosen label is settled
  by it unless the ask passes `force`. A short question such as "How should I proceed?" can therefore meet an
  unrelated one; `capture_asked_decisions=false` keeps in-session answers out of the precedents. The agent calls
  `question.ask` through `loom_op` with no `run_id`: the `coding` toolset does not list it, and the plugin's MCP
  connection names the session's run.
- **Codex plugin.** The same count, which the agent relays naming the dashboard alone. Codex has no question tool of
  its own, so no answer is captured. The session start tells the agent its run id, to ask a person who attends the
  conversation there, and to use `question.ask` only in a headless run; where `CI` or agent mode says no person
  attends, to ask with `question.ask`. Codex mounts the `coding` toolset, which does not list `question.ask`: the
  agent calls it by name through `loom_op`, passing that run id.
- **The `loom-code` skill.** It tells an agent whose person is in the conversation to ask there, and to use
  `question.ask` only when no person attends or the person asks to queue the question.
- **Other clients.** An agent asks with `question.ask` over MCP or the SDKs, on the run its call names: a Python SDK
  run scope names its own, and an agent in GitHub Copilot, Cursor or another client that reaches Loom only through MCP
  tools or the code hook begins one with `run.begin` first, since its MCP session's `mcp-` run takes no question. The
  person answers on the Tasks page or with `loom questions`. A `decision.record` body that claims `in_session` is
  stored as such only as [how a decision was answered](#how-a-decision-was-answered) says.

### The question as a task

A question is a task of kind `question`: `task.get`, `task.list`, `task.history` and the Tasks board read it, and
`task.cancel` dismisses it.

- **Only these ops write it.** `task.create` refuses the kind (422), and `task.update`, `task.unblock`, `task.reopen` and
  `task.reassign` refuse a question (422), so its brief, poster and inbox stay as the ask wrote them.
- **No answer on the task.** Its `outcome` holds the choice and where the decision is, never the answer's text, its
  note or who answered. The answer's `done` event and the task's `last_actor` name `system:question_answer`: who
  answered is in the decision alone.
- **For you.** `task.list` with `for_me` leaves out the questions for another person. `task.counts` answers `for_me` on
  each row, and with `question_namespaces` (up to 20) it also counts the open questions of those namespaces in
  `questions`, leaving one you cannot read out of `question_namespaces_read`.
- **Worklists and runs.** `namespace.worklist` lists the open questions under the kind `question`, with no text of
  them. `run.get` lists a run's questions under `questions`.
- **Narrowed tokens.** A token narrowed to one user or session reads no question and is refused both ops.
- **Webhooks.** A settled question writes its `created` and `done` events together, so an inbox webhook announces
  both at once.
- **Erasure.** A user erasure deletes the questions for that user and those the user's token asked. The decision an
  answer recorded is a row of the namespace: a namespace erasure removes it, and the answerer's user erasure does
  not.

### Every action on every surface

One row an action, one column a surface. A cell that names no way to take the action says why.

| Action                                 | Op and fields                                                                                                                                                                                                                 | MCP                                                                                                                                                                                                        | Python SDK                                                                                         | TypeScript SDK                                                                                                    | CLI                                                                                                                                                                | Dashboard                                                                                                                                                                                                                                                                                                                        | Claude Code plugin                                                                                                                                                                               | Codex plugin                                                                                                                                                                                          |
| -------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Ask a person, and wait                 | `question.ask` with `question`, `context`, `options`, `recommended`, `recommended_reason`, `links`, `to`, `deadline`, `force`, `idempotency_key`, `run_id`; again with `question_id`, `to` and `wait_seconds` to wait         | `loom_question_ask` on the `tasks` toolset; `loom_op` with `op="question.ask"`, which takes the run from the `X-Loom-Run-Id` header when the call names none                                               | `RunScope.ask(...)`, `QuestionsClient.ask(...)`; `Question.wait(...)`, `QuestionsClient.wait(...)` | `client.question.ask(...)`, called again with `question_id`, `to` and `wait_seconds` while the question is `open` | `loom call question.ask`                                                                                                                                           | None: an agent asks; a person answers on the Tasks page.                                                                                                                                                                                                                                                                         | The agent calls it through `loom_op` with no `run_id`, since the plugin's MCP connection names the session's run; the `loom-code` skill says to ask in the conversation while the person attends | The agent calls it through `loom_op` with the run id the session start gives, since the `coding` toolset Codex mounts does not list it; the session start says to use it only where no person attends |
| Answer a question                      | `question.answer` with `question_id`, `choice`, `text`, `note`                                                                                                                                                                | `loom_op` with `op="question.answer"`, for an orchestrator that answers its own workers' questions                                                                                                         | `QuestionsClient.answer(...)`                                                                      | `client.question.answer(...)`                                                                                     | `loom questions answer <id> <choice> --note <note>`, `loom questions answer <id> other --text <text>`; `loom call question.answer`                                 | **Answer** on a question's panel on the Tasks page: a dialog that starts on the recommended option, whose button reads **Accept recommendation** or **Answer**; on the Runs page, a run's open-question count on the Active board (**Answer the open question** on your run) and **Answer in Tasks** in its replay open it there | None: the session start's notice sends the person to the dashboard and `loom questions`.                                                                                                         | None: the notice the agent relays names the dashboard alone.                                                                                                                                          |
| Dismiss a question                     | `task.cancel` with the question's id as `task_id`, and `reason`                                                                                                                                                               | `loom_op` with `op="task.cancel"`                                                                                                                                                                          | `QuestionsClient.dismiss(...)`, `Question.dismiss(...)`                                            | `client.task.cancel(...)`                                                                                         | `loom questions dismiss <id> --reason <reason>`; `loom call task.cancel`                                                                                           | **Dismiss…** on a question's panel, with a reason; **Dismiss** beside "Asking run ended", in one click                                                                                                                                                                                                                           | None: the plugin dismisses no question.                                                                                                                                                          | None: the plugin dismisses no question.                                                                                                                                                               |
| List the questions for you             | `task.list` with `kinds: ["question"]` and `for_me`; `task.counts` with `question_namespaces`; `namespace.worklist` with `kinds: ["question"]`                                                                                | `loom_task_list` on the `tasks` toolset; `loom_op` with `op="task.list"`; `task.counts` and `namespace.worklist` through `loom_op` too, and `namespace.worklist` is also listed on the `assistant` toolset | `QuestionsClient.list(...)`, `QuestionsClient.get(...)`                                            | `client.task.list(...)`, `client.task.counts(...)`                                                                | `loom questions`, `loom questions list --all`, `loom questions show <id>`; `loom worklist --namespace <ns> --kind question`; `loom call task.list`                 | The Tasks page's **Questions for you** tile and the task bell, across the namespaces you read; a question inbox's list, **For you** or **All questions in this inbox**; on the Runs page, a run's open-question count on the Active board, which opens its oldest question you read, and the questions in the run's replay       | Where the memory plane runs, the session start tells the person how many open questions for them wait, at most once a day                                                                        | The same count, which the agent relays naming the dashboard alone                                                                                                                                     |
| Find precedents across namespaces      | `decision.precedents` with `query`, `category`, `namespaces`, `top_k`, `with_outcome_only`                                                                                                                                    | `loom_op` with `op="decision.precedents"`                                                                                                                                                                  | `DecisionClient.precedents(...)`                                                                   | `client.decision.precedents(...)`                                                                                 | `loom call decision.precedents`; `loom questions show <id>` prints the precedents the ask found                                                                    | A question's panel on the Tasks page: up to three precedents like it, from the question's namespace and from the asking run's when you read it                                                                                                                                                                                   | None: no hook reads precedents; `question.ask` searches them itself.                                                                                                                             | None: no hook reads precedents; `question.ask` searches them itself.                                                                                                                                  |
| Record a decision asked in the session | `decision.record` with `answered_via: "in_session"` and `run_id`                                                                                                                                                              | `loom_op` with `op="decision.record"`, which stores `answered_via: mcp` whatever the body says                                                                                                             | `DecisionClient.record(...)`                                                                       | `client.decision.record(...)`                                                                                     | `loom call decision.record`                                                                                                                                        | None: an agent records it; a run's replay on the Runs page lists the run's decisions.                                                                                                                                                                                                                                            | After the person answers an AskUserQuestion, records one decision a question with `answered_via: in_session` and the session's run, unless `capture_asked_decisions` is off                      | None: Codex has no question tool of its own.                                                                                                                                                          |
| Post a task's result to its issue      | None: Loom holds no credential that writes to an issue. A receiver your team runs reads each finished task with `task.get` and comments on the issue its `origin` names ([post task results](../guides/post-task-results.md)) | None: a receiver is a program your team runs, not an agent's call.                                                                                                                                         | The example receiver, `examples/task_result_receiver.py`, reads tasks with the Python SDK          | None: the example receiver is Python; a receiver of your own reads the task with `client.task.get(...)`.          | None: no `loom` command posts a result; run the example receiver with `--poll` or `--listen`.                                                                      | None: the dashboard posts nothing; a task's panel shows an `http(s)` `origin` as a link to the issue.                                                                                                                                                                                                                            | None: the plugin posts nothing to an issue.                                                                                                                                                      | None: the plugin posts nothing to an issue.                                                                                                                                                           |
| Change the question settings           | `/v1/admin/settings.set` with `question_precedent_min_similarity` or `question_precedent_from_agents`, as a platform admin                                                                                                    | None: MCP serves no admin route.                                                                                                                                                                           | `DeploymentClient.set_setting(...)`                                                                | None: the TypeScript SDK sends no admin route.                                                                    | `loom settings set question_precedent_min_similarity <similarity>`, `loom settings set question_precedent_from_agents true`, run with the deployment's environment | Deployment settings (`/admin/settings`), for a platform admin                                                                                                                                                                                                                                                                    | None: the plugin changes no setting.                                                                                                                                                             | None: the plugin changes no setting.                                                                                                                                                                  |

## History policies

A role says who may call what. A history policy adds rules over the caller's own recent history in the agent event
trace (`loom.agent_events`): "only after a read", "no more than 200 writes an hour". A policy can only take permission
away; a call that fails its role check never reaches the policy gate.

A rule is `effect` + `actions` + `condition`:

- `effect`: `forbid` denies when the condition holds; `require` denies when it does not.
- `actions`: op names or globs (`memory.delete`, `memory.*`).
- `condition`: a tree of past-only leaves combined with `all`, `any` and `not`.

| Leaf             | Holds when                                                                                                   |
| ---------------- | ------------------------------------------------------------------------------------------------------------ |
| `formerly`       | A matching event happened within the window.                                                                 |
| `count_within`   | The count of matching events compares (`gt`, `gte`, `lt`, `lte`, `eq`) to `value`.                           |
| `not_since`      | An `anchor` event happened within the window and the named event has not happened since the latest anchor.   |
| `breadth_within` | The distinct keys the principal was shown compare to a `value` or a `fraction` of the namespace's live rows. |

Each leaf takes `within` (`30s`, `15m`, `1h`, `7d`; capped by `LOOM_POLICY_MAX_WINDOW_SECONDS`), `operation`, and
`key`: `agent` (default), `session` or `user` (`breadth_within` defaults to `actor`, the verified token subject). The
compiler pins the caller, so a rule never reads another principal's events. `args_equal` compares event arguments to
a literal or to `$args.<field>` of the current call.

```python
await agent.policy.set(
    "read-before-delete",
    effect="require",
    actions=["memory.delete"],
    condition={
        "op": "formerly",
        "within": "1h",
        "operation": "memory.get",
        "args_equal": {"memory_key": "$args.memory_key"},
    },
    description="An agent deletes only what it has just looked at.",
)
verdict = await agent.policy.check(
    operation="memory.delete", agent="cleanup-bot", args={"memory_key": "notes/old"}
)
# verdict: {decision, would_enforce, mode, write_shaped, determining_rules, errors, rules, latency_ms}
```

### Modes

`LOOM_POLICY_MODE` sets the deployment's mode:

| Mode            | Effect                                                                                            |
| --------------- | ------------------------------------------------------------------------------------------------- |
| `off` (default) | The gate reads and writes nothing.                                                                |
| `shadow`        | Rules run and each decision is appended to `loom.policy_decisions`; nothing blocks.               |
| `enforce`       | A denying rule answers 403 `POLICY_FORBIDDEN` with the rules and per-leaf values that decided it. |

A rule's own `mode` (`inherit`, `shadow`, `enforce`) overrides the deployment's, except when the deployment is `off`.
Moving a rule to enforce is the owner's step, taken after reading `policy.decisions`.

In `enforce`, a rule that cannot be evaluated denies a write-shaped call (writer role or above) and allows a read,
reporting the error. The gate never applies to `policy.*` or `ops.*`, so an operator can always fix a rule. A change
that widens what agents may do also writes a `policy.widened` audit row.

| Operation          | Role   | Does                                                                   |
| ------------------ | ------ | ---------------------------------------------------------------------- |
| `policy.set`       | admin  | Create or replace a rule; returns `leaf_count` and whether it widened. |
| `policy.delete`    | admin  | Remove a rule.                                                         |
| `policy.list`      | viewer | The namespace's rules and the deployment's mode.                       |
| `policy.check`     | viewer | Dry-run a call against the stored rules or against `rules` you pass.   |
| `policy.decisions` | viewer | Read the decision ledger, filtered by `allow` / `deny`.                |

The dashboard's **Policies** page (admin drawer) manages rules, dry-runs a call and reads the ledger. Settings:
`LOOM_POLICY_MODE`, `LOOM_POLICY_MAX_WINDOW_SECONDS` (default 86,400), `LOOM_POLICY_CACHE_TTL_SECONDS` (default 30;
other replicas see a rule change within it) and `LOOM_POLICY_NAMESPACE_ROWS_TTL_SECONDS` (default 300; the age at which a
process recounts a namespace's live rows), in [configuration: auth](../reference/configuration.md#auth).

## Limits

- Claims are exclusive but not transactional with the work. Completing a task and writing its result are two calls;
  make the result write idempotent.
- `decision.chain` stops at 4 hops; `decision.precedents` returns at most 25.
- Policy evaluation is past-only: the current call is not in the trace yet, so a witness is always an earlier event.
- A `breadth_within` `fraction` reads the namespace's live-row count only when the actor was shown at least one key, and
  may divide by a count up to twice `LOOM_POLICY_NAMESPACE_ROWS_TTL_SECONDS` old, so a namespace that grows or shrinks
  shifts the ratio by the rows written in that window. A count of 0 with keys shown makes the fraction 1, so a count
  taken before the namespace filled cannot turn the rule off. Under `enforce`, a gated write is denied when its process
  has no count that recent and the count fails; the next gated call counts again.
- The count is per process, so each web worker (`LOOM_WEB_WORKERS`) of each replica keeps its own. A process serves its
  cached count only when it gets a gated call on that namespace at least once every two TTLs. A namespace's calls are
  spread over every process, so a namespace with fewer such calls than one per process per two TTLs waits for a count on
  each of them, one statement more than the leaf alone. A process runs one count at a time per namespace and counts it
  at most once per TTL while counts succeed, so the reads grow with the number of processes times the counted
  namespaces' rows. A count that keeps failing, such as one that hits its deadline on a large namespace, is retried by
  the next gated call, so the process counts back to back until one succeeds. A count is aged from its start, so with a
  TTL under half of how long the count takes, every gated call waits for a recount.

## Related

- [Runs](runs.md): the run ledger decisions credit through.
- [Plans and handoffs with Loom](plans-and-handoffs.md): tasks beside the working-memory note and session briefs.
- [Namespaces and sharing](namespaces-and-sharing.md): owner namespaces and grants.
- [Tokens and grants](../guides/tokens-and-grants.md): service-account subjects for `posters`.
- [Headless bots](../guides/headless-bots.md).
- [The dashboard](dashboard.md): the Tasks board and the Policies page.
- [Security architecture](../architecture/security.md): where the policy gate sits.
