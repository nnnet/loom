# Stewardship

Stewardship records who answers for a shared memory or a document, how often it is
reviewed and each review of it. A namespace admin names a steward with
`stewardship.assign`, a person who
can write the namespace records a review of the content they read with
`stewardship.review`, and every viewer of the namespace reads who maintains what with
`stewardship.list` and `stewardship.get`. This page covers the table, how a state is
derived, what a review writes, what erasure removes and the rolling-upgrade rule. The
caller's side is in
[history and provenance](../features/memory/history-and-provenance.md#stewardship).

A state describes attention, never truth. No read, rank, expiry, pin or authorization
path reads a stewardship row or imports the modules that derive a state
(`tests/unit/test_stewardship_is_contained.py`), so an `overdue` memory or document is
served and ranked exactly as a `current` one.

## The row

`loom.stewardship_events` is an append-only `MergeTree` sorted by
`(org, namespace, target_kind, target_key, agent, at)`. Each row is one event of one
target:

| Column                               | Holds                                                                                                 |
| ------------------------------------ | ----------------------------------------------------------------------------------------------------- |
| `target_kind`, `target_key`, `agent` | The target: a shared memory, a document, or the namespace itself.                                     |
| `at`                                 | When the row was written, to the millisecond.                                                         |
| `event`                              | `assign` or `review`.                                                                                 |
| `steward`, `review_every_days`       | An `assign` row: who answers, and the review interval in days.                                        |
| `result`, `sha256`, `target_version` | A `review` row: the verdict, and the content hash and version it read.                                |
| `target_revision`                    | A `review` row of a document: the revision of the document that held the text. -1 on every other row. |
| `actor`                              | Who wrote the row, as the server labels every writer.                                                 |

A memory target is the row `(agent, target_key)` whose `user_id` and `session_id` are
`-`: only a row the whole namespace reads takes a steward. A document target is the
document of the namespace whose `source_uri` is `target_key` and whose `user_id` is `-`,
stored under the agent `-` whatever agent a call carries: a document has no agent in its
address. A memory and a document of one name are two targets, since `target_kind` is
part of the address. The namespace target has no key and is stored under the agent `-`
too; its steward is the fallback for every item whose own steward cannot act.

The row departs from the identity tuple in two ways, both on purpose:

- **No `user_id` and no `session_id`.** A target is a shared row, which has neither, and
  an assignment is made for the namespace, not for one end user or session.
- **No `source_class`.** A row is an administrative act of its `actor`, not memory
  content that entered through a write path, so there is no provenance to downgrade.

The newest `assign` row of a target is its steward and interval, and the newest `review`
row is its last review. Nothing is updated in place outside erasure, so no read uses
`FINAL`. A write of a call that read an earlier row is stamped after it: one millisecond
past the target's newest row when the clock is not past it (`next_at` in
`server/memory/domain/stewardship.py`), so the later write wins on every replica. Two
calls at once can stamp the same millisecond; both statements order such rows by their
other columns, so rows of one millisecond read the same on every call. The insert is
synchronous, and every statement on the table runs with sequential consistency
(`own_write_reads`), so a list on one replica reads an assignment another replica just
wrote.

## How a state is derived

Nothing about a state is stored. Each read derives it from the target's newest
assignment and review, the live head of the memory or the document, the steward's direct
grant, the revocation list, the org's groups and the clock
(`state_of`, `steward_problem` in `server/memory/domain/stewardship.py`). An interval
change, a revoked grant and an edited memory or document therefore show on the next
call.

The live head comes from `live_revisions`, the read `memory.get` serves its hash from,
with the whole namespace as its scope (`stewardship_heads` in
`server/memory/app/stewardship.py`). A head is reviewable when the row is live, shared,
served by the namespace, not of high sensitivity and at most 16,384 bytes. Under the
Postgres memory authority the read waits until ClickHouse holds what was committed.
ClickHouse can still trail the authority's head of a key: a write committed after the
wait began, or one whose delivery is parked. Such a memory is live: its head is read
once more, and while ClickHouse still trails, the call answers 503 with a one-second
retry, never `missing`.

A document's head comes from `document_heads` in `server/knowledge/store/documents.py`,
one statement for every document item of the call. It reads the row's version, its
stored `content_sha256`, its `user_id` and its `revision`, and never the title or the
text. The hash is the one the write path stored for the title and the text in their
canonical form (`sha256_document_text`), the value `knowledge.get` returns and
`knowledge.dedup_list` groups by; stewardship computes no hash of a document. A head is
reviewable when the
document is live, belongs to the namespace itself and stores a hash. Under the Postgres
authority the newer of the committed head and the ClickHouse row answers, so a document
committed and not yet delivered reads as it was committed and the call has nothing to
wait for. A head keeps the whole document row, text included, in one value, and Postgres
reads all of it to answer one key. The statement is therefore sent the version
ClickHouse holds of each document and reads the hash only of a head newer than that.
The revision of such a head is the committed head's own.

The first rule that holds is the state:

| State                  | Holds when                                                            |
| ---------------------- | --------------------------------------------------------------------- |
| `missing`              | The memory or the document has no reviewable head.                    |
| `never_reviewed`       | The target has no review.                                             |
| `out_of_date`          | The newest review read other content than the live head.              |
| `correction_requested` | The newest review asked for a correction.                             |
| `needs_evidence`       | The newest review asked for evidence.                                 |
| `overdue`              | The newest review confirmed the content, and the interval has passed. |
| `due`                  | The interval passes within 14 days.                                   |
| `current`              | None of the above.                                                    |

`next_review_at` is the time of a confirming review of the live content plus the
interval in force, and null without such a review. It is never stored, so a changed
interval applies at once and no call can push a date out.

A problem says why the named steward cannot act, apart from the state:

| Problem            | Holds when                                                             |
| ------------------ | ---------------------------------------------------------------------- |
| `unassigned`       | The item has no steward.                                               |
| `steward_revoked`  | The steward's sign-in is revoked.                                      |
| `steward_no_grant` | The steward holds no direct grant of writer or above on the namespace. |
| `group_inactive`   | The steward is a group that no longer exists or has no member.         |

`responsible` is the account that should act: the steward when it is a person with no
problem, else the namespace's fallback steward when that one has none, else empty. An
item whose stewardship ended names nobody: its steward's standing is not read.

### Text stored again since the review

A document's hash is taken over its title and text with spacing collapsed, so a write
that only indents a block keeps the hash and the review stays the review of the live
content. The stored text is still not the text the reviewer read. A document's review
therefore stores the revision it read (`target_revision`), and every write of a
document's text numbers a new revision. An item carries `rewritten_since_review: true`
when it is a document under stewardship with a reviewable head, its newest review read
the live hash and stored a revision, and the live revision is later than that one
(`rewritten_since` in `server/memory/domain/stewardship.py`).

The flag changes nothing else. The state is the one the rules above give (`current`,
`due`, `overdue`, `correction_requested` or `needs_evidence`), `next_review_at` is the
same date, and the review is not reopened. It is derived on the read like a state, and
no read, rank, expiry, pin or authorization path reads it. The next review of the
document clears it: the answer of `stewardship.review` is built from the head whose
revision the review stored.

| A write whose text has the reviewed hash                                                                 | Effect                                           |
| -------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| `knowledge.upsert`, `knowledge.add`, `knowledge.bulk_add`                                                | The flag is set.                                 |
| An ingest's publish                                                                                      | The flag is set.                                 |
| A source worker's upload at another source revision whose title, text or tags are not exactly the copy's | The flag is set.                                 |
| A source worker's upload at another source revision of the copy's exact title, text and tags             | Neither: a new row version at the same revision. |
| `knowledge.update_metadata` with `reindex: true`                                                         | The flag is set: it stores the same text again.  |
| An edit of the description or the tags without a reindex                                                 | Neither: a new row version at the same revision. |
| A refresh of the permission lists, a restore                                                             | Neither: a new row version at the same revision. |

An edit of the title, or of a word of the text, changes the hash: the item reads
`out_of_date` and carries no flag. Two writes store nothing and set no flag, and each is
answered `unchanged`: a source worker's upload at the source revision the stored copy
names, with text that has the stored hash, and an entry of `knowledge.bulk_add` with
`replace: true` whose live document already holds its title, description, text, tags
and metadata and whose live chunks are that document version's alone. A source worker's
upload at another source revision of the copy's exact title, text and tags is answered
`unchanged` too, writes the document row alone at the same revision and sets no flag.
Both worker cases need a copy with live chunks: one whose chunks never landed is written
again whole, which sets the flag. Every other byte-identical write of the text sets the
flag: revisions are compared, not texts. Row versions and write times are not compared,
because a tag edit, a refresh of the permission lists and a restore write a new row
version with the text untouched.

A review of a memory never carries the flag and stores no revision: a memory's hash is
exact, and a confirming review itself writes the memory.

Three limits:

- A review stored without a revision holds -1 and never carries the flag until the item
  is reviewed again.
- Under the ClickHouse storage authority two writes of one document's text at the same
  moment can number one revision. A rewrite that loses that race is not flagged.
- A review stores the revision that is live when it is recorded. A write of the same
  words between the reviewer's read and the review is taken as read: the review stores
  the later revision and the item carries no flag.

## Assigning

`stewardship.assign` needs the admin role on the namespace, is audited, and appends a
row only when the steward or the interval differs from the stored one; a repeat answers
`changed: false`. A field the call leaves out keeps its stored value. An assignment
appends a row and updates none, so a reassignment keeps every review.

- **The steward** is a Loom account or `group:<id>`. An account must hold a direct grant
  of writer or above on the namespace and be able to sign in; a role carried only by a
  token is not a grant (`direct_roles` in `server/identity/app/direct_roles.py`). A
  group must be live and have a member. The fallback steward is a person. Only a steward
  that differs from the stored one is checked, so an admin can change the interval of an
  item whose steward has a problem.
- **The interval** is 30 to 730 days; 0 ends stewardship of the item and keeps its rows.
- **An item put under stewardship** needs a reviewable head, and a namespace holds at
  most 500 such items, memories and documents together. A document that is missing or
  belongs to one user answers 404 in the same words, so the answer does not say which;
  one stored without a hash answers 422. The ceiling is read and then written without a
  claim, so
  concurrent calls can pass it by a few; a list reads up to 1,000 rows and fails past
  that instead of serving a cut list as whole.

Two calls on one target at once each append a row, and the later one is the
assignment. When each sends a different single field, the later row carries the stored
value of the field it left out, so one of the two changes is lost.

## Reviewing

`stewardship.review` needs the writer role on the namespace, is audited, and takes a
`result` (`confirmed`, `correction_requested` or `needs_evidence`) and `if_match_sha256`,
the `content_sha256` that `memory.get` or, for a document, `knowledge.get` served with
the text the reviewer read. It appends one `review` row and changes no value. Being
named the steward grants nothing: any person who can write the namespace reviews, and
the row names who did. The namespace target takes no review.

- **The caller is a person.** A service account and a call with no principal answer 403:
  a review says somebody read the text. `actor` comes from the token; no field of the
  request names a reviewer or a date. On a single-user server only its own machine
  reaches, a call without a token over the HTTP op transport from a loopback peer is the
  one user, `human:you` ([the one user](security.md#the-one-user)).
- **The item is under stewardship and its head is reviewable**, by the read the list
  derives `missing` from (`stewardship_heads`, `document_heads`); else 422.
- **The hash names the live content.** The handler reads the head with sequential
  consistency, and other content than `if_match_sha256` answers 409
  `PRECONDITION_FAILED` with `current_sha256` in its detail, never in its message.
  Nothing is written.
- **A document's review writes the review row and nothing else.** A document has no
  attestation, so no result of its review calls the `memory.verify` handler, and
  `target_version` is the version of the row the head read returned. The hash is
  compared once, against that read: an edit that lands between the read and the insert
  leaves a review of the content the reviewer named, and the item reads `out_of_date` on
  the next call.
- **A memory's confirm attests.** It calls the `memory.verify` handler with the same
  hash, which checks it again under its own head fence, so the memory reads verified by
  the reviewer. The other two results remove a live attestation of the reviewed content
  through the same handler, so a review that asks for a correction leaves behind no
  attestation it found. Content nobody attested takes no memory write.
- **The review row is written last**, stamped one millisecond past the target's newest
  review when the clock is not past it. A failed attestation or revoke records no
  review. A failed insert after it leaves the item as it read before; the retry finds
  the attestation in place, writes the memory no second time and appends the row. The
  insert is the call's last statement: the item it answers is built from what the call
  read before its writes and the row it writes, so a review that was recorded never
  answers a failure that a retry would turn into a second row.
- **`target_version`** of a memory's review is the version the attestation or the
  revoke wrote, else the head's: the live version straight after the review.

Verifying a memory outside a review records no review, and removing a verification does
not undo one: the two acts are compared in
[history and provenance](../features/memory/history-and-provenance.md#verification-and-review).
Two reviews of one item at once each append a row, and the later one is the item's last
review. The attestation and the newest review can disagree in three cases, each until
the next review of the item:

- A confirm overlaps a correction request, and attests after the other call found
  nothing to remove. The memory reads verified by the confirmer under a newest review
  that asks for a correction.
- A confirm overlaps a correction request that removes the confirm's attestation and
  writes its row before the confirm writes its own. The newest review is the confirm, so
  the item reads `current` while the memory is not verified.
- A confirm's attestation is written and its review row is not. The memory reads
  verified by the confirmer, and the item reads as it did before, until the retry.

A review holds no text. What a correction request finds wrong is a
[knowledge report](knowledge-reports.md) on the reviewed content: a separate call, which
`stewardship.review` neither requires nor checks. The dashboard's review dialog files the
report first and records the review after it
([knowledge reports](knowledge-reports.md#dashboard)).

## Cost

A list derives every item of the namespace whatever its filters: one read of the
namespace's rows, the heads of its items, and one read of the namespace's grants for
every steward named. A steward with no grant under its own spelling also takes a cached
read of the account's other spellings. Apart from that read, the number of statements
does not grow with the number of items. `OP_BUDGETS_P99_MS` in
`server/settings/catalog.py` holds the budget of each op, and
`tests/integration/test_stewardship.py` runs a list at the ceiling against it.

## Erasure

`loom.stewardship_events` has a census row and two steps
(`server/erasure/store/census.py`, `server/erasure/store/steps_ledgers.py`):

- **A namespace erasure** deletes the namespace's rows (`stewardship.delete`).
- **A user erasure** blanks the user as steward and replaces the user as `actor` with
  `<erased>` (`stewardship.scrub`), in every spelling of the subject. An assignment made
  after the step can name the user again: the census counts that row, and a resumed saga
  runs the step again. The item stays under stewardship and reads `unassigned`.

A deleted or renamed memory keeps its stewardship rows, and so does a deleted or moved
document: the item reads `missing` until an admin ends it. Loom deletes only what its
writer asked to delete. A row holds the document's `source_uri` and the hash of the
reviewed content, never its title or text.

## Reminders

A namespace names the task inbox that receives its reminder: a task that tells the
namespace's people how much waits for them and which accounts should act. A worker
posts it, at most one a week, while something waits. The kind of that task is reserved,
so its brief stays the one place a reminder names an account.

**The setting.** `reminder_inbox` on `namespace.register` names the inbox, and
`namespace.get` and `namespace.list` serve it. Naming the inbox is the opt-in and the
empty name turns the reminder off; an omitted field keeps the stored inbox. The inbox is
a [task inbox](../features/tasks-and-decisions.md#task-inbox) the namespace itself owns:
another namespace's inbox, and a name that is no inbox, are refused with 422, so
everyone who reads the inbox can read the reminded namespace's tasks. A register whose
ownership read fails stores nothing. A collection names no inbox, since
`namespace.register` refuses a collection, and an
[instance import](../operations/consolidation.md) lands a namespace with none. From a
terminal, `loom curator reminders --namespace <ns> --inbox <name>` prints the row it
would send, and sends it with `--apply`; `--off` clears the inbox.

**The pass.** The worker `namespace_reminder` runs once an hour on every deployment:
naming the inbox is the opt-in, so the pass runs whatever the curator's switch and a
namespace's curator mode are, and it calls no model. It reads the two only to tell
whether the namespace's finding counts are meant to be stored. It reads the namespaces
that named an inbox 200 at a time in key order, each under its own lease, starts no
namespace later than 600 seconds into the pass, and continues after the cursor the
worker supervisor stores; no replica keeps state. A namespace whose items cannot be
read, whose lease another replica holds or whose post finds the task writer busy is left
for a later pass, and the other namespaces go on.

**What waits.** Something waits when an item under stewardship has a state other than
`current`, or has a state and nobody to act on it: no steward that can, and no fallback
steward that can. The counts are the ones `stewardship.list` serves (`counts.by_state`
and `counts.nobody_to_act`): the list and the pass share one derivation.

Work that waits for a decision is counted beside the items, in the brief's `waiting`
map, zeros included:

| Key                           | Counts                                                                                                                    | Posts a reminder    |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------- | ------------------- |
| `proposals_pending`           | The namespace's pending proposals, as `curator.status` counts them.                                                       | Never by itself.    |
| `proposals_oldest_days`       | The whole days the oldest pending proposal has waited, by the store's clock.                                              | At 14 days or more. |
| `reports_open`                | The open [problem reports](../features/knowledge.md) of the three kinds.                                                  | At one or more.     |
| `drafts_pending`              | The pending definition drafts and the curator's drafted answers.                                                          | At one or more.     |
| `stale_sections`              | The open marks on the namespace's document sections ([stale documents](../features/living-documents.md#the-stale-list)).  | Never by itself.    |
| `stale_sections_oldest_days`  | The whole days since the oldest of them opened a part that is not back to the text the section was written against, or 0. | At 14 days or more. |
| `document_drafts_pending`     | The agents' [document drafts](../features/living-documents.md#reviewing-drafts) that wait for a person.                   | At one or more.     |
| `document_drafts_oldest_days` | The whole days the oldest of them has waited; absent under one day.                                                       | Never by itself.    |

A queue in daily use always holds some proposal, so the number of pending proposals
is shown and causes no post; the oldest one causes a post once it has waited the 14
days a review is due in. Open marks are counted the same way: the number holds moved
code and labelled body changes too, so the objective words it as "3 document sections to
recheck (oldest 15 days)", and only the age of the oldest mark that alarms causes a post.

Three more keys come from the newest row of
[the finding counts](curator.md#the-finding-counts) the curator's scheduled pass stored
for the namespace:

| Key                   | Counts                                                                                             | Posts a reminder | Absent when                                                                     |
| --------------------- | -------------------------------------------------------------------------------------------------- | ---------------- | ------------------------------------------------------------------------------- |
| `audit_critical`      | The audit findings graded `critical` in that pass: the `criticals` of `namespace.audit`.           | At one or more.  | The audit did not run in that pass, or the row is older than two cadences.      |
| `validate_errors`     | The rows flagged by checks of severity `error` in that pass: the `errors` of `namespace.validate`. | At one or more.  | The validation did not run in that pass, or the row is older than two cadences. |
| `findings_not_stored` | 1 when the newest row is older than two cadences of the curator's pass, 0 beside a fresh one.      | At 1.            | No count is meant to be stored, or none ever was.                               |

None of the three is in the map while the curator worker is off or the namespace's
curator mode is `off` (the table is then not read), or before the namespace's first
pass stored a row: turning the mode on tells nobody that counts stopped. A count is
present with 0 when its report ran and found none, and absent when it did not run, so an
absent key never reads as zero. A warning, an info finding and a worklist kind are in
neither number. The objective words the three as "2 critical audit findings",
"1 validation error" and "daily findings are no longer stored".

One key counts the namespace's [schema checks](schema-checks.md#in-the-weekly-reminder):

| Key                     | Counts                                                                 | Posts a reminder | Absent when                                          |
| ----------------------- | ---------------------------------------------------------------------- | ---------------- | ---------------------------------------------------- |
| `schema_checks_failing` | The attached checks whose state is `drift`, `unable` or `out_of_date`. | At one or more.  | A live replica is older than the schema-check table. |

The number is the sum of those three states in the `counts.by_state` of
`knowledge.schema_checks.list`: the list and the pass share one derivation. A check in
`missing` is not counted. The key is present with 0 when no check needs a person, and
absent while a rollout of the schema-check table is unfinished or the count's read of
the fleet's heartbeats fails, so an absent key never reads as zero and the other counts
decide the post. A pass that reads no number for the key counts no failing check as
waiting: when nothing else waits it cancels an open reminder (reason `nothing waits`),
the week's key then holds that task, and the following week's reminder counts the check
again. The objective words the key as "1 schema check failed or went out of date".

Two keys count the namespace's sources assigned to a worker subject whose
[copies are withheld](document-sources.md#copies-of-a-connection-nobody-verified):

| Key                 | Holds                                                                                     | Posts a reminder | Absent when            |
| ------------------- | ----------------------------------------------------------------------------------------- | ---------------- | ---------------------- |
| `sources_withheld`  | The assigned sources whose copies are withheld now and whose deletion is still ahead.     | At one or more.  | No source is withheld. |
| `sources_delete_at` | The earliest time the copies of one of those sources are deleted, in whole epoch seconds. | Never by itself. | No source is withheld. |

The count follows the rule of `copy_counts.withheld_sources` in `knowledge.source.list`:
a source past its withhold time and not past its deletion time, paused or not. A source
past its deletion time is not counted, so a source whose copies are gone posts no task.
A present `sources_withheld` is one or more, never 0. The pass reads the stamps the
withhold check keeps, at most once in 30 s for a namespace on a process, and stamps that
cannot be read end the namespace's turn as any unread count does: they are never read as
zero or as every source. The objective words the two as one clause, "2 sources with
withheld copies (first deletion due 2026-12-14)", the time as a UTC date. A worker that
verifies after the post leaves the posted brief as it is: the next pass counts no
withheld source, and cancels the open reminder (reason `nothing waits`) when nothing
else waits.

The reads are made side by side, each for the one `(org, namespace)`. A count that
cannot be read ends the namespace's turn: nothing is posted from a partial read, and a
later pass reads the namespace again.

A draft is listed only to the namespace's admins, and the pass counts every one that
still holds its text: a draft a redaction blanked is not open for review. Only
the number reaches the task: no key, term or text of a proposal, a report or a draft,
no key, source or finding of a schema check, and no name of a source with withheld
copies or title of a copy.
Naming the inbox is the admin's choice to send these counts, drafts included, to
everyone who reads that inbox.

**One a week.** The pass posts one task for a namespace in an ISO week (UTC, starting
on Monday) in which something waits, under the create key
`reminder:<namespace>:<ISO year>-W<week>`. A task it posted is never rewritten: its
counts are those of the moment it was posted. A pass that finds something waiting
cancels each earlier reminder of the namespace that nobody took up (reason
`superseded`), before the week's post and in every pass after it, so at most one stays
open. A cancel that finds the task writer busy writes nothing and the week's post does
not wait for it: the next pass cancels that reminder. A pass that finds nothing waiting
cancels an open one (reason `nothing waits`) and posts nothing. A reminder a person
closed is not posted again in its week. A post is the task's row, its lease row and its
`created` event, written in that order: a post that fails or is cancelled before the
event takes its row back, and the next pass posts the reminder whole. A post whose
process was killed after the row leaves a reminder with no `created` event. The next
pass that finds it open and something waiting writes the lease row it lacks and logs
the event, marked `backfilled` in its patch, so the inbox's webhook and `task.history`
show it and an agent can claim it once a person unblocks it. Naming another inbox in
the middle of a week can post once more that week, in the new inbox; the earlier task
stays in the old inbox until someone closes it.

**The task.** `blocked` with `blocked_on` `human`, priority 3, disclosure `internal`,
titled "Weekly reminder for" and the namespace's name. `task.pull` claims `todo` tasks
only and the sweep escalates `triage` only, so no agent takes a reminder and nothing
escalates it; an inbox with a webhook delivers it as it delivers any task. The inbox's
poster policies, daily caps and `accept_disclosure` do not apply: they are rules for
posters, and the namespace's admin chose the inbox. The brief holds:

| Field           | Holds                                                                               |
| --------------- | ----------------------------------------------------------------------------------- |
| `objective`     | One sentence with each count above zero, the items first (see below).               |
| `namespace`     | The reminded namespace.                                                             |
| `week`          | The ISO week, such as `2027-W03`.                                                   |
| `stewardship`   | Each state but `current` with its count, and `nobody_to_act`.                       |
| `responsible`   | Up to 20 accounts that should act, each with its number of items, most items first. |
| `accounts`      | The same accounts, lower-cased: the form user erasure matches.                      |
| `more_accounts` | How many accounts were left out of the 20.                                          |
| `waiting`       | The counts of what else waits, by key.                                              |
| `url`           | The Stewardship tab of the namespace, under `public_base_url` when it is set.       |

The objective reads, for example, "Waiting in support: 3 overdue, 1 due soon, 4 pending
proposals (oldest 15 days), 1 open report, 2 drafts to review." The days of the oldest
proposal have no clause of their own, and a `waiting` key the sentence has no words for
is written as its count and its name.

It holds no memory key, no document address, no hash and no content. The events the
pass writes carry the actor `process:namespace_reminder` and `source_class` `derived`.

**What holds a pass.** A pass reads nothing until every live replica has the migration
that adds the setting, and until its process holds the revocation list: a steward whose
sign-in is revoked must not read as able to act. A namespace is read only when the
deployment's workers may read it: one whose classification cannot be read is skipped,
and so is a restricted one while `LOOM_RESTRICTED_SERVE` is false. A restricted
namespace that is served is read only after the pass has written its
`namespace.restricted_access` audit row under the actor `worker:namespace_reminder`; a
row that is not written ends the namespace's turn, and the counts of proposals, reports,
drafts and schema checks are read after that row with the items. The two reads of the
pass's own reminder tasks come before these gates, so a namespace that holds the week's
task and no open one costs a handful of statements. The inbox is checked to be the
namespace's own again at each post.

**Whether it works.** The `stewardship` section of
[`curator.status`](curator.md#stewardship) serves a namespace's admin the counts the
pass reads, the inbox, whether the namespace still owns it and the newest reminder with
its week and status. `loom curator status` prints them.

**In the dashboard.** The Review queue's **Stewardship** tab has a **Weekly reminder**
line under the fallback steward: the stored inbox or **Off**, a selector of the task
inboxes the namespace owns, **Save** and **Turn off**. A save is one
`namespace.register` that carries the registry row read just before it with the one
changed field, so it resets no other setting, and the row is read again after it: a
save that a replica one release behind dropped is said on the line. Whoever may change
the namespace's settings may save: a namespace admin, the owner of an auto-registered
namespace, and on a restricted namespace the caller its gate admits. Every other role
sees the stored inbox, and the controls name what changing it needs. The line says
when reminders are not posted because the stored inbox is no longer one the namespace
owns, which it reads from `inbox.list` unless that list is cut at 200 inboxes, and when
the inbox has no webhook, so the reminder shows on the Tasks page and the bell only. A
server that serves no `reminder_inbox` draws no line.

The **Curator** tab's **Stewardship** card shows the section above: a figure for each
state that holds an item and for the items nobody can act on, the inbox or that
reminders are off or not posted, and the newest reminder with its week, its status and,
while the namespace owns the inbox, a link to its task.

On the Tasks page a reminder's panel shows the objective, the counts above zero under
**When posted** with the time the task was posted, the accounts that should act with
their number of items, and a link to the Stewardship tab. The counts are those of the
moment the task was posted and are not refreshed. While it is blocked a reminder offers
two moves: **Dismiss**, which is `task.wont_do` with the reason `dismissed` and asks
for none, and **Cancel task**. A drag onto Closed dismisses it. The page offers no
Unblock and no Reopen, which would move the task to To do where an agent's `task.pull`
claims it, and no Edit brief or Reassign, which the server refuses. The bell and the
attention tiles count a reminder as any task blocked on a person.

**The kind.** A reminder is a task of kind `namespace_reminder` whose poster is
`process:namespace_reminder`. Its brief lists the accounts that should act in
`brief.accounts`, lower-cased.

| Call                          | Answer                                                                     |
| ----------------------------- | -------------------------------------------------------------------------- |
| `task.create` with the kind   | 422: the kind is reserved for the reminder Loom posts.                     |
| `task.update` of a reminder   | 422, after the 404 of a caller who may not see the task: it is not edited. |
| `task.reassign` of a reminder | 422: it is not moved to another inbox, whose readers would read its brief. |

`task.cancel`, `task.wont_do`, `task.unblock` and `task.reopen` work as for any task,
and none of them writes the brief.

**Who reads one.** A caller who reads the inbox's namespace reads a reminder as any
task. A token whose read scope is one user or one session reads none, whatever role it
holds on the namespace: `task.get`, `task.history` and every write that answers with
the task (`task.cancel`, `task.wont_do`, `task.unblock`, `task.reopen`, `task.claim` and
the others that take a task id) answer as for a missing task, `task.list` leaves the
kind out, and `task.pull` neither lists nor leases one.

A reminder has no poster side: a token whose subject is spelled as the process is not
its poster, so it reads and cancels nothing without a role on the namespace, and
`task.list` with `posted_by_me` never lists the kind. The poster cursor of
`task.updates` and `task.watch` refuses that subject with a 422: the cursor is keyed by
the subject alone, and would serve the events of every reminder in the org.

`task.counts` and the inbox cursor of `task.updates` and `task.watch` are not filtered:
an event holds the task's id, inbox and statuses, the actor, reason and note of the
transition, and no brief.

**Erasure.** A namespace erasure deletes a reminder with the namespace's other tasks
(`tasks.delete`). A user erasure deletes every row version of each reminder whose
`brief.accounts` lists the user under any spelling the directory ties to them
(`tasks.person_delete`, which also deletes the questions addressed to the user or
posted by their token), in every namespace of the org, as one mutation under the
lease the namespace step holds. The reminder is deleted whole, with the other accounts
it names. Its events stay: they hold no brief. An event of a transition a person made
holds that person's principal, reason and note, as any task's event does. A transition
a person makes after the step can write a row version that still holds the brief: the
census counts it, and a resumed saga runs the step again.

An erasure in flight wins over a post. The pass posts and cancels inside the lease both
task steps hold. It posts nothing while an erasure of the namespace, or of a spelling of
an account the brief names, is unfinished since the namespace's turn began or has
finished since, or while the erasure ledger cannot be read. It asks again after the
insert and deletes the task it just wrote, with its events, when the answer changed. A
cancel reads the task again inside the lease and writes nothing for one an erasure
removed.

## What fails closed

| Condition                                                   | Answer                                                                                                                                                                                                                                                                                                        |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A live replica predates the table, or the fleet is not read | `stewardship.assign` and `stewardship.review` answer 503 with a 30-second retry.                                                                                                                                                                                                                              |
| A review by a service account, or with no principal         | 403, nothing written.                                                                                                                                                                                                                                                                                         |
| A review of other content than the memory holds             | 409 with the live hash; no attestation, revoke or review.                                                                                                                                                                                                                                                     |
| A review of other content than the document holds           | 409 with the live hash; no review.                                                                                                                                                                                                                                                                            |
| A document belongs to one user, or its row stores no hash   | It takes no steward (404 for a user's document, 422 for one without a hash); an item that came to hold such a head reads `missing` and takes no review.                                                                                                                                                       |
| The memory moves under the attestation or the revoke        | 503 from the memory's write fence; no review is recorded.                                                                                                                                                                                                                                                     |
| The steward's grant is revoked or expired                   | `steward_no_grant` on the next read, never a silent pass.                                                                                                                                                                                                                                                     |
| The steward cannot sign in                                  | `steward_revoked` on the next read.                                                                                                                                                                                                                                                                           |
| A memory is revised while its head is read, twice           | 503 with a one-second retry, never a guessed state. A review reads its head before it writes, so it has recorded nothing.                                                                                                                                                                                     |
| ClickHouse does not hold a committed write within the wait  | 503, never a state from a stale head.                                                                                                                                                                                                                                                                         |
| ClickHouse trails the authority's head of a memory, twice   | 503 with a one-second retry, never `missing` or a 422 for a live memory. While the head's delivery is parked, the call answers this 503 until the delivery is retried ([delivery](storage-authority.md#delivery)).                                                                                            |
| The namespace holds more items than one list reads          | The list fails instead of serving a cut list.                                                                                                                                                                                                                                                                 |
| A reminder pass cannot read all it needs                    | Nothing is posted. An older live replica or an unloaded revocation list holds the pass. An unread classification, an unwritten audit row, an unread head or standing, an unread count, or source stamp, of the brief's `waiting` map, an unreadable erasure ledger or a busy task writer skips the namespace. |

## Rolling upgrades

A build without the table has no erasure step for it. So `stewardship.assign` and
`stewardship.review` refuse while any live replica's schema version is below the table's
migration, or no heartbeat has been read (`require_fleet`, `STEWARDSHIP_MIGRATION`); the
two reads are served. A build that has the table and not `stewardship.review` answers
404 for it, and reads the `review` rows a newer replica wrote: its state function and
both statements already read them
([rolling upgrades](rolling-upgrades.md), rule 87). A build that knows no `document`
target refuses that kind on its three addressed ops with 422 and leaves the document
rows a newer replica wrote out of its list and its counts, so it serves no document item
under a memory's name; the same rule says what an operator sees meanwhile. After a
rollback, an erasure the older build runs leaves the rows; the
[rollback note](../operations/upgrades.md#rollback) says what to run again.

A build without the `target_revision` column writes a review that stores no revision
and serves an item without `rewritten_since_review`; such a review never carries the
flag on any build (rule 196). No write is held for it: the older reader ignores the
column and the older writer's default is the value that flags nothing.

A build without the `reminder_inbox` column resets a namespace's inbox to none on a
`namespace.register` it serves, does not reserve the reminder's kind and has no
user-erasure step for it, so the reminder pass posts nothing until every live replica
has the column's migration (rule 127). A build one release behind lists and serves a
posted reminder as any task. A build without the `schema_checks_failing` key posts no
reminder for a failing check alone and cancels, as `nothing waits`, one a replica that
has the key posted for it; the following week's reminder carries the count. The same
holds for a build without the `sources_withheld` key and a source with withheld copies.

## Source entry points

- `server/memory/domain/stewardship.py` — the two vocabularies, the constants and the
  state function.
- `server/memory/app/stewardship.py` — the four handlers, `stewardship_heads`,
  `require_fleet`.
- `server/memory/app/worklist.py` — `_reviews`, the `review` kind of
  [`namespace.worklist`](../features/namespaces-and-sharing.md#reviews-in-the-worklist):
  the items in a state before `due`, from the derivation the list uses.
- `server/knowledge/store/documents.py` — `document_heads`, the head read of a document
  target, with `head_hashes` in `server/knowledge/store/pg_documents.py` under the
  Postgres authority.
- `server/memory/app/verify.py` — `handle_memory_verify`, which writes and removes the
  attestation of a review.
- `server/memory/store/stewardship.py` — every statement on the table.
- `server/identity/app/direct_roles.py` — the direct grant of each subject.
- `server/erasure/store/steps_ledgers.py` — `delete_stewardship_by_namespace`,
  `scrub_stewardship_by_user`, `delete_person_tasks_by_user`.
- `server/tasks/domain/reminders.py` — the reminder's kind, poster and migration.
- `server/memory/workers/namespace_reminder.py`, `server/memory/app/reminders.py` — the
  worker and its pass; `server/memory/domain/reminders.py` — the week, what waits and
  the brief; `server/memory/store/reminders.py` — the selection and the read of one
  namespace's inbox.
- `server/tasks/app/reminders.py` — the post, the cancel and the newest reminder;
  `server/tasks/store/reminders.py` — the removal of a task just posted.
- `server/tasks/app/common.py`, `server/tasks/app/transitions.py`,
  `server/tasks/app/reads.py` — the kind's refusals and who reads a reminder.

## Invariants

- A state is derived on read and never stored.
- No read, rank, expiry, pin or authorization path depends on a stewardship row.
- A revoked or ungranted steward reads as a problem, never as `current` without one.
- A review binds the hash its caller read; no 2xx answer carries content or a hash.
- A review changes no value, and one of a memory that asks for a correction or for
  evidence is recorded only after the attestation it found on that content is removed.
- A document's hash is the one its row stores: stewardship reads it and computes none,
  and reads no title or text of a document.
- A document that belongs to one user is never a target, and answers as a missing one.
- Every statement on the table binds its scope and runs with sequential consistency.

## Related

- [History and provenance](../features/memory/history-and-provenance.md#stewardship)
- [Storage layout](storage-layout.md#the-clickhouse-tables)
- [Operations reference](../reference/operations.md)
