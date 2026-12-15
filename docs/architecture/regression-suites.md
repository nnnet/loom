# Regression suites

A regression suite is a record of one namespace: a name, the memory keys, key prefixes
and document addresses it covers, and a set of cases that a change to those must not
break. Each publish
writes one frozen revision. Loom stores suites and serves them to the namespace's
administrators; the job that runs the cases and grades the answers is outside Loom. The
job records how each case went for one content of a covered key or document, and Loom
derives the state of that content from what was recorded.
[Regression suites](../features/regression-suites.md) in the features section is the
maintainer's guide.

```mermaid
flowchart LR
    F["suite file"] -->|"knowledge.suites.publish<br/>(admin)"| T["loom.knowledge_suites<br/>one row per revision"]
    T -->|"knowledge.suites.get<br/>(admin)"| J["evaluation job"]
    T -->|"knowledge.suites.list<br/>(admin)"| L["names, coverage, counts"]
    J -->|"knowledge.suites.submit_results<br/>(admin)"| R["loom.knowledge_suite_results<br/>one row per result set"]
    R -->|"knowledge.suites.results<br/>(admin)"| V["state and comparison"]
    A["agent"] -->|"knowledge.suites.add_draft<br/>(writer)"| D["loom.knowledge_suite_drafts<br/>one row per draft"]
    D -->|"knowledge.suites.get<br/>(admin)"| F
```

A suite is a record about memory, not a memory: it changes no served fact and takes no
part in belief revision. It has no agent, user or session axis. Its identity is
`(org, namespace, suite)`, taken from the gated request, and `written_by` is the actor of
the token (`writer_actor`).

## Storage

`loom.knowledge_suites` is a plain `MergeTree` ordered by
`(org, namespace, suite, revision)`, insert only, with no partition and no TTL.

| Column                               | Holds                                                                            |
| ------------------------------------ | -------------------------------------------------------------------------------- |
| `org`, `namespace`, `suite`          | The suite.                                                                       |
| `revision`                           | Counts from 1.                                                                   |
| `memory_keys`, `memory_key_prefixes` | What the revision covers, sorted and without duplicates.                         |
| `case_ids`, `case_kinds`             | The cases' ids and kinds, in id order.                                           |
| `cases`                              | The cases, text included, as canonical JSON: sorted by id, sorted keys, compact. |
| `written_by`, `written_at`           | The publishing actor and the time.                                               |
| `required`                           | 1 or 0 when the revision states the requirement, -1 when it states none.         |
| `source_uris`, `source_uri_prefixes` | The document selection a revision states, sorted and without duplicates.         |
| `documents_stated`                   | 1 when the revision states a document selection, -1 when it states none.         |

A revision is one row and is never rewritten, so a merge has nothing to collapse and a
read needs no `FINAL`. The current revisions of a namespace are one aggregate: per suite,
`max(revision)` and `argMax` of a tuple of the other columns. Taking the columns as one
tuple means two rows can never contribute different columns to one answer. That read
selects no case text and no case id; only `knowledge.suites.get` and the publish's read
of its own suite add `cases` to the tuple.

The requirement is read beside the tuple, as
`argMaxIf(required, revision, required >= 0)`: the newest value a revision stated. A
build without the column inserts a revision that states none (the column's default, -1),
so the revision it publishes keeps the requirement of the one before it. A suite no
revision stated a requirement for is not required.

The document selection is read the same way, as
`argMaxIf((source_uris, source_uri_prefixes), revision, documents_stated >= 0)`: the two
arrays of the newest revision that states a selection, taken as one tuple. No read
serves a revision's own arrays. A revision that states no selection holds two empty
arrays and `documents_stated = -1`, which is the row a build without the columns
inserts, so the selection in force is kept through it. A suite no revision stated a
selection for selects no document. A read of a named revision reads the revisions at or
below it, so it answers the selection in force at that revision.

The selection is read from the newest stating revision, and not from the head row,
because a publish through a build without the columns, and a publish by a client that
does not send the fields, would otherwise drop the suite's documents with no audit row
that says so.

`loom.knowledge_suite_results` holds `target_kind`, `'memory'` by default and
`'document'` for a result about a document, whose address is then stored in
`memory_key` ([results](#results)).

The table sets `index_granularity = 64`: it is small and every read names one namespace,
so a small granule keeps a read from loading other namespaces' rows. The value is set
when the table is created, because a self-hosted server refuses to change it on a table
that holds parts.

### Under the Postgres authority

Under the Postgres authority the suites live in Postgres alone, in
`loom.suite_revisions`, `loom.suite_result_sets` and `loom.suite_drafts`
(`server/knowledge/store/pg_suites.py`): no read or write sends a ClickHouse statement
([rolling upgrades](rolling-upgrades.md), "The regression suites in Postgres").

- A write (publish, `submit_results`, `add_draft`, `dismiss_drafts`) runs one Postgres
  transaction on a short dedicated session that holds the namespace's suite lock, waited
  for 2 s, then 503. A publish holds it exclusive and takes no claim; the other writes
  hold it shared, so they do not wait for each other. A cancelled request still runs the
  transaction to its end.
- A read is one Postgres statement: a suite's head is its highest revision, and the
  requirement and the document selection each come from the highest revision at or
  below it that states one. A draft is pending while no dismissal and no revision of its
  suite names it.
- A process that boots under the Postgres authority first copies the rows a
  ClickHouse-only deployment left in the three ClickHouse tables, once
  (`server/knowledge/app/suites_boot.py`). It walks the namespaces in key order and
  copies each a page at a time, each page under the namespace's lock held shared, and
  records the last namespace it copied, so a boot cut short goes on from there and
  processes booting together share the walk. A copy's id is derived from the row, so a
  second copy inserts nothing. Once the walk ends, `loom.suites_backfill` records it and
  no later boot copies.

## Publishing

`knowledge.suites.publish` takes the whole document and the revision it was made from.
In order:

1. A personal collection is refused: it has no suite.
2. The cases are checked without a read (`server/knowledge/domain/suites.py`): one case
   per id and the field each kind needs. A refusal names the case id and the field,
   never text.
3. The fleet gate: 503 unless every live replica can erase a suite, for a body with
   `required: true` unless every live replica checks a required suite before an accept,
   and for a body whose `source_uris` or `source_uri_prefixes` holds an entry unless
   every live replica stores a document selection
   ([rolling upgrades](#rolling-upgrades)). The highest of the three is the one checked.
4. A claim on the namespace's suites, held for the rest of the call. A publish that
   cannot take it within 5 seconds answers 503. Under the Postgres authority, the
   namespace's suite lock held exclusive instead, waited for 2 seconds.
5. Under the claim or the lock, two reads: the current revision of every suite of the
   namespace (coverage only) and this suite's current row with its cases.
6. The coverage rules, on the selections in force after the publish: a first revision
   covers a key, a key prefix, a document address or an address prefix, and a suite
   that covers something holds a case. Then the origin rule (below), which needs the
   stored cases.
7. The document equal to the current revision answers `written=false`. A document made
   from an older revision answers `conflict=true` with the current revision. Neither
   writes.
8. A selection that overlaps another suite's, or a new suite in a namespace that holds
   200, is refused with 409.
9. When the publish turns the requirement on or lowers it, the audit row
   `knowledge.suites.requirement` ([a required suite](#a-required-suite)). A row that
   cannot be written fails the publish with 503.
10. One insert at `revision + 1`.

The requirement is part of the document that step 7 compares: `required` omitted takes
the current revision's value, so a body that only changes it writes a revision.

The document selection is part of it too. A body that omits `source_uris` and
`source_uri_prefixes` keeps the selection in force, and its revision states none. A
body that sends either states the selection: a list, an empty one included, replaces
its part, and the part left out is kept. The revision then stores both parts as they
are in force after it. Step 7 compares the selections in force, so a file published as
`knowledge.suites.get` served it, with the two lists it carries, writes nothing.

The claim is what makes the revision a compare-and-set. The table keeps every row it is
given, so two publishes that both read revision 3 would both insert revision 4. The
claim is per namespace, not per suite, because the overlap check reads every suite of
the namespace. It is taken with settled writes: an insert sent under the claim ends
before the claim can pass to another publish, so the insert of a cancelled or timed-out
call cannot land after the next publish has read the head.

Keys and prefixes are stored sorted and without duplicates and cases sorted by id, so a
reordered file is the same document and writes nothing.

### One suite per key

A key is covered by at most one suite of its namespace. The check and the lookup share
one structure (`Coverage`): exact keys in a dictionary, prefixes in a dictionary, and the
distinct prefix lengths. `suite_for(key)` looks the key up, then each `key[:n]` for the
distinct lengths. A publish is refused when one of its keys is covered by another suite,
or when one of its prefixes is covered by, or covers, another suite's key or prefix.

A document address is covered by at most one suite of its namespace as well. An address
is a document's `source_uri` exactly as it is stored, with no normalization, and an
address prefix covers every address that starts with it. The same structure and the
same check run over the suites' document selections in force. Keys and addresses are
two spaces: a memory key equal to an address overlaps nothing. A selection may name an
address no document has yet, as it may a key.

A suite whose four selections in force are all empty covers nothing and frees its keys
and addresses. It still counts toward the 200 suites, since its revisions stay stored.

### The origin rule

A case may name the runs and the reports it was written from (`origin`). An entry names
a namespace and exactly one of a run (`run_id`) and a report (`report_id`, the id
`knowledge.reports.submit` answered). An entry with neither or with both is refused with
422, and so is a `run_id` that starts with `report:`. Neither a publish nor a draft
checks that the run or the report exists: an origin is stored as sent, and the read
decides what is served.

A case stores the id of a report and none of its text. A report may quote what it is
about and is read only by its reporter and the administrators of its namespace
([knowledge reports](knowledge-reports.md)), while a case is read by the administrators
of the suite's namespace.

An entry is stored as `{"namespace": ..., "run_id": ...}`. A report is stored in the run
id's place, as `{"namespace": ..., "run_id": "report:<id>"}`, and no `report_id` key is
stored. A build that knows only runs rebuilds each stored entry from its namespace and
run id when it publishes: it keeps an entry stored this way, and would drop a second
key ([rolling upgrades](#rolling-upgrades)).

The server sets a case's origin, and the body only proposes it:

- A case id the current revision does not hold takes the body's entries. An id that
  starts with `draft-` is accepted there only when it is the id of a pending draft of
  the suite, and the case then takes the entries stored with the draft
  ([draft cases](#draft-cases)).
- A case id the current revision holds keeps its stored entries. The body may leave
  entries out, and may not add one.

So an origin is never dropped by an edit, and never added to a case after the fact.

## Draft cases

A writer files a draft case with `knowledge.suites.add_draft`: a memory key and one case
without an id. In order:

1. The case is checked as a publish checks one, without a read.
2. The fleet gate: 503 unless every live replica can erase a draft
   ([rolling upgrades](#rolling-upgrades)).
3. The current revision of every suite of the namespace (coverage only). A key no suite
   covers answers 404.
4. The number of pending drafts of the covering suite. At 200 the call answers 409.
5. One insert under an id the server issues: `draft-` and twelve hexadecimal digits.

The answer is the id alone. The writer is an agent the suite grades, so neither the
answer nor a refusal carries the suite's name, a case or a count. The call takes no
claim: the limit is read before the insert, so drafts in flight together may pass it by
their number, which bounds the tray without making writers wait on each other.

`loom.knowledge_suite_drafts` is a plain `MergeTree` ordered by
`(org, namespace, suite, case_id, drafted_at)`, insert only, with no partition and no
TTL, at `index_granularity = 256`.

| Column                      | Holds                                                               |
| --------------------------- | ------------------------------------------------------------------- |
| `org`, `namespace`, `suite` | The suite that covered the key when the draft was filed.            |
| `case_id`                   | The id the server issued.                                           |
| `content`                   | The case as canonical JSON, origin included. Empty for a dismissal. |
| `drafted_by`, `drafted_at`  | The actor of the token and the time, of the draft or the dismissal. |

A draft's state is not stored. A draft is pending when no row of its id is a dismissal
and no revision of the suite holds the id, and each read derives that in one statement:
the ids whose `max(empty(content))` is 0, less the ids in `arrayJoin(case_ids)` of the
suite's revisions. A publish that takes a draft therefore writes nothing to this table,
and a dismissal is one more row. The rule reads no `drafted_at`: a draft and its
dismissal may be written through replicas whose clocks differ, and a dismissal stamped
earlier than its draft still dismisses it. The statements that count pending drafts, or
test ids, read `empty(content)`, which reads the column's sizes and not its text; only
`knowledge.suites.get` and a publish that names a new `draft-` id select `content`.

`knowledge.suites.dismiss_drafts` writes a dismissal for each named id that is pending
and skips the others, so a repeat dismisses nothing. `knowledge.suites.get` serves the
pending drafts with a read of the current revision, their origins filtered with the
cases' in one pass, and `knowledge.suites.list` adds each suite's count.

## Reading

`knowledge.suites.get` reads one revision, the current one by default. It filters each
case's origin before it answers, in this order:

1. An entry of a namespace the caller holds no `viewer` grant on is dropped.
2. A run entry is served when the run still exists: one statement over
   `loom.agent_runs` for all the run entries. A report entry is never asked of the run
   ledger.
3. A report entry is served when `knowledge.reports.get` would answer the caller for
   that report: the caller filed it, or administers the report's namespace. The
   caller's person is resolved once, and the reports are read in one statement over
   `loom.knowledge_reports` for all the report entries that passed step 1. A caller
   whose person the directory cannot name matches no reporter and is served as an
   administrator only.

So a reporter whose grant on the report's namespace was removed is served nothing, and
neither is an administrator of the suite's namespace who did not file the report and
does not administer its namespace. An entry that fails a test is left out with no
marker, and the case loads: the answer does not confirm a run or a report the caller
cannot read, or one that was erased. A report read that fails fails the call. A served
entry carries both `run_id` and `report_id`, one of them empty. With the origin rule, a
caller who is served fewer entries than are stored can publish what it read without
losing them.

`knowledge.suites.list` reads the current revision of every suite: names, coverage,
counts by kind, who published and when.

Both run inside `own_write_reads()`, so a read that follows a publish on another replica
sees the publish.

## Results

A result set records, for one memory key or one document a suite covers and one exact
content of it (`content_sha256`), how every case of one suite revision went with that
content as the candidate and, when the runner sent it, on the published state in the
same run (`baseline`). A result set is evidence about a proposal or about a revision of
a document. It changes no fact and takes no part in belief revision, a pass grants
nothing, and no decision reads it.

A request names its target as `memory_key` or as `source_uri`, exactly one: a document
is named by its address, the `source_uri` exactly as it is stored, with no
normalization. For a document `content_sha256` is the hash `knowledge.get` serves for a
stored revision. The server reads no document for a result, so the hash need not name a
stored revision: a runner records results for a candidate text before it is written.

`loom.knowledge_suite_results` is a plain `MergeTree` ordered by
`(org, namespace, memory_key, suite, recorded_at)`, insert only, with no partition and
no TTL, at `index_granularity = 256`.

| Column                              | Holds                                                                                                                                                                  |
| ----------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `org`, `namespace`, `suite`         | The suite.                                                                                                                                                             |
| `memory_key`, `content_sha256`      | What was run: the key or the document's address, and the hash of the candidate content.                                                                                |
| `target_kind`                       | `memory` when `memory_key` holds a memory key, the value of a row that names none, and `document` when it holds a document's address.                                  |
| `suite_revision`                    | The revision whose cases were run.                                                                                                                                     |
| `case_ids`, `candidate`, `baseline` | Parallel arrays in case id order: each case's outcome with the candidate (`pass`, `fail`, `unavailable`) and on the published state (the same, or `''` when not sent). |
| `config`                            | What the runner said produced the outcomes; `model` is always present.                                                                                                 |
| `runner`, `recorded_at`             | The actor of the token (`writer_actor`), and the serving replica's clock.                                                                                              |

The table holds no case text. A set has no agent, user or session axis: like the suite,
it is a record of the namespace.

Memory keys and document addresses are two spaces in one column, so the sort key serves
both. Every insert names `target_kind`, and both reads of the table
(`server/knowledge/store/suite_results.py`) take the kind as a required argument and
filter on it beside `memory_key`. A memory key whose text equals a document's address
reads only its own sets, and the address only its own. Coverage is separate in the same
way: a key is matched against the suites' key selections and an address against their
document selections, so a suite that covers the key `a` does not cover the address `a`.

### Recording a set

`knowledge.suites.submit_results`, in order:

1. Checks without a read (`server/knowledge/domain/suite_state.py`): each case named
   once, and a `config` with a non-empty `model` and pairs in shape.
2. The fleet gate: 503 unless every live replica can erase a result set and, for a
   document, stores a set's kind ([rolling upgrades](#rolling-upgrades)).
3. One read of the suite's current revision: what it covers and its case ids, no case
   text. It runs inside `own_write_reads()`.
4. The refusals: 404 when the suite has no revision, 409 when `revision` is not the
   current one, 422 when the suite does not cover the key or the address, or the
   outcomes do not name every case of the revision exactly once.
5. One insert, with the address in `memory_key` and `target_kind = 'document'` for a
   document. The answer is the state and counts of the set as sent.

A request that names both targets, or neither, is refused with 422 before any of this.
A namespace whose suites select no document covers no address, so every submit for one
is refused there, as is a submit for an address under a suite that covers only keys.
The audit row of a submit names the address as `source_uri` where a memory key's row
names `memory_key`, with the same counts and `config` keys and no case id.

The submit reads no memory row, so a set for a hash that no proposal holds is stored. A
set is complete by construction: a case that could not run is sent as `unavailable`,
and a revision is frozen, so a stored set names every case of its revision. That is why
the state needs only counts. No claim is taken: a publish that lands between the read
and the insert leaves a set for the revision before it, which reads `outdated`.

### The state

The state is derived on every read by one pure function and is never stored. For a key
covered by suite S at current revision N and a content hash H, with C the newest set
for `(key, S, H, N)`:

| State       | When                                                                                 | Counts served  |
| ----------- | ------------------------------------------------------------------------------------ | -------------- |
| `satisfied` | C exists, no case failed and none was unavailable                                    | of C           |
| `failed`    | C exists and a case failed                                                           | of C           |
| `missing`   | C exists with no failed case and an unavailable one, or no set names the key under S | of C, or zeros |
| `outdated`  | No C, and a set names the key under S with another hash or another revision          | zeros          |

No evidence is no verdict: an unavailable case and an absent set read `missing`, never
`satisfied`.

The function is the same for a document: the key is its address, S the suite whose
document selection covers the address, and H the hash of one revision's text. A
rewritten document has another hash, so it reads `outdated` until a set is recorded for
the new hash, and each earlier revision keeps the state of its own sets.
`knowledge.suites.results` answers `covered: false` for an address no suite of the
namespace covers, as for a key.

`server/knowledge/app/suite_checks.py` reads the state of many documents at once
(`for_documents`), for `(source_uri, content_sha256)` pairs: one read of what the
suites select, then one aggregate over the sets recorded for the covered addresses. It
shares its body with the read behind a proposal listing (`for_keys`), so both call the
one state function.

`knowledge.suites.results` reads the namespace's suite heads (coverage and case ids),
then one aggregate over the sets of the key under S, grouped by content hash and
revision (`server/knowledge/store/suite_results.py`). The group of `(H, N)` is ordered
first and the read takes two rows, so the answer holds two rows at most: the group of
`(H, N)` when it has a set, and another group when one exists. The scan is not bounded:
the statement reads every set stored for the key under S and builds every group before
it orders them. Only a namespace erasure removes a set, so the scan grows with the
key's history. Inside a group the deciding set is
`argMax(columns, (recorded_at, has a failed case, has an unavailable case))`: the
newest set, and of sets with one `recorded_at` the worse one. `recorded_at` is the
serving replica's clock, and the skew between replicas is below the length of a run.
`earlier` is the group's size less one, and `earlier_failed` its sets with a failed
case, less the deciding set when it has one.

Each case of C carries a `change`, derived inside the set: `fixed` (baseline `fail`,
candidate `pass`), `regressed` (the reverse), `same`, `unavailable` (either side, so an
outage is never a fix or a regression) and `no_baseline`. Loom computes no rate,
threshold or statistic; the runner states its trial rule in `config`.

### The state on a proposal listing

`memory.proposals` serves the same state on each row it returns, as `checks`: the
covering suite, its current revision, the state and the counts of C for the row's stored
content hash. A `high` row lists it too: the server reads with the stored hash, which the
row does not serve. The listing and `knowledge.suites.results` call the one state
function over the same deciding set (`server/knowledge/app/suite_checks.py`), so they
agree for one key and hash.

The listing reads no whole value, so it has only the stored hash. A full read hashes the
value it serves, and the two hashes differ for some values, such as an object with a
null field, which the served value drops. A runner records under the hash of the full
read, and [an acceptance](#a-required-suite) reads the state of that hash. For such a
row the listing's state, and the advice made from it, are therefore for the stored hash:
with results recorded the row lists `outdated`, and under a required suite the blocker
`checks_required`, whatever the acceptance answers. Serving one state for both needs the
listing to read each row's whole value.

The checks are read after `only` and `limit`, for the page alone, in two statements:
what each suite's current revision covers (no case kind, id or text), then, only when a
listed key is covered, one aggregate over the sets of the covered keys, grouped by key,
suite, content hash and revision, that selects each group's deciding outcomes and no
case id, baseline or `config`. The keys are bound a slice at a time, so a page of long
keys takes one statement a slice. A slice that holds more than 20,000 groups is not cut,
since a cut read could drop the group that decides: it is read again in two halves, and
the read fails only when one key alone holds more. `count_only` reads neither table. The
reads are plain: a set recorded on another replica shows on the next listing.

The listing never fails on the checks. When either read fails it answers with `checks`
null on every row and `checks_unread` in `degraded`: an unread state is never served as
`satisfied`, and the listing decides nothing.

## A required suite

A suite published with `required: true` makes its checks a condition of an acceptance.
`memory.proposal_decide` with `accept` reads, for the rows it picked, the same two
statements as the listing: what each suite's current revision covers, then the deciding
sets of the covered keys, each for the hash of the value the row serves, which is the
hash a full read answers and an acceptance sends. A key a
required suite covers is accepted only when that state is `satisfied` at the current
revision. Otherwise it answers the code `checks_required` with a sentence that names the
suite, the revision and what the results say, and stays pending; the other keys of the
call are decided.

- The check is the last refusal of an acceptance, after the proposer, the independence
  and the hash checks, so it never hides one of them and a key it refuses is otherwise
  acceptable.
- The two reads run one after the other inside the call's sequential reads, so both see
  the writes the call's replica has taken. No broad `except` surrounds them: a read that
  fails ends the call with a 5xx before any write. An unread state must not pass as
  satisfied, and the listing's degraded answer has no place on a decision.
- A rejection, and the rejection an owner's policy writes, read no checks.
- The acceptance's audit row records what it read for a covered key: `checks`, with the
  suite, the revision and the state.

This narrows Expand: where an owner required a suite, a proposal becomes a served fact
only with a record that its exact text did not break the suite's cases. It adds no
revision operator and changes no stored fact. A reviewer's read of the text and the
runner's results are different evidence: without the check an acceptance can be sent
with the results failed, outdated or absent.

### Every write of a memory row

The same condition holds for every write, at the commit boundary of both storage
authorities. Each commit function (`checked_write` under ClickHouse, `commit_versions`
under the Postgres memory authority) admits its rows through one function,
`server/memory/domain/admission.py::admit`, which runs the checks in a fixed order: the
pending-content permit first, the namespace's review rule next, the required suite last.
A row more than one of them refuses answers the earliest one's refusal.

- **What is held.** New served content under a covered key. For each identity key of a
  batch the check looks at the batch's newest row. The row is a candidate when it would
  be served (`active` or `conflicted`, not tombstoned, not redacted) and the hash of the
  value it serves differs from the hash its key serves now; a head that is not served
  serves nothing, so a restored row and a duplicate made active are candidates. A
  candidate passes when no required suite covers its key, or when the state of its hash
  under the covering suite is `satisfied` at the suite's current revision. The identity
  of the row does not matter: a covered key is held under every agent, user and session.
- **What never is.** A pin, a tag, a lock, an expiry, a change between `active` and
  `conflicted`, a deletion, a rejection and a proposal write no new served content.
- **The read.** The commit function reads the suites before it takes its fences or
  opens its transaction, once for each namespace of the batch, through the client it
  writes with (the process's own under Postgres, whose commit takes none), and hands the
  answer to the admission: the selections of the namespace's suites, then the counts of
  the deciding sets only when a required suite covers an asked key. Both statements are
  sequentially consistent. Nothing is cached: a process that remembered that a
  namespace has no required suite would write unchecked after another replica served the
  publish. A batch with no row that would be served makes no read. A requirement
  published while a write is between its read and its commit holds the next write.
  The cost is one statement on a write of an uncovered key and two on a covered one.
  Against the same writes of an uncovered key with a reader that reads nothing
  (`pytest tests/integration/test_required_suite_write_gate.py -m slow -s`), on a machine
  that ran other work, the median write took 13 ms more under the ClickHouse authority
  and 29 ms more under the Postgres memory authority, which is above the 20 ms the
  stress test allows before it applies the latency budget multiplier. The write of a
  covered key, with its second statement, is not timed.
- **Total.** An answer names every pair it was asked about. A candidate the answer does
  not name refuses with 503 `BACKEND_UNAVAILABLE`: a read that failed, a process that
  wired no reader and a commit path that made no read all refuse new served content and
  still write a row that holds none.
- **The refusal.** 409 `CHECKS_REQUIRED`, raised before any insert under both
  authorities. `detail.held` lists up to 50 held keys with the suite, its revision, the
  state, the counts and the content hash that results are recorded under, and
  `detail.held_total` counts them all. A token narrowed below the namespace is served no
  state and no counts, and the hash of a row graded `high` is served only to a request
  that carried the row's value. Any other request reads it: a copy or a move from the
  row it named, a restore from the key's newest version in `memory.history`, since the
  key holds no live row. No audit row is written for a pass or a refusal: the write's
  own audit row and the result sets reconstruct both.
- **An acceptance.** `memory.proposal_decide` keeps its own read, so its answer is the
  per-key `checks_required` above. A requirement published during the call is met at the
  commit: the keys it holds are answered `checks_required`, and the others are written.

One admission at the commit boundary, and not a check in each write operation, because
the write funnel has more than sixty callers: a check per operation would leave the next
operation unchecked. A held direct write is refused and never stored as a proposal: a
writer that asked to revise a fact would otherwise be answered as if it had. Expand and
Revise of a covered key gain one precondition; Contract, Reinforce and Refuse are not
held.

### A shared row

A promotion copies a served row's text into the shared layer under a target key, which
may be another key than the source's, and writes no memory row, so it does not pass the
commit boundary. Every live row of `loom.shared` and every shared vector is written
under the permit of one admission, `server/memory/store/refusals.py::source_publication`:
`memory.promote`, the promotion a review of a definition draft ends in, the promotion of
a review candidate with supporters, and the repair of a shared row's vector. The check
is made there, once for all four:

- **What is asked.** The pair of the target key and the hash of the source's value, the
  hash the publication permit binds and a runner records results under, read from the
  suites of the namespace that will serve the row through the reader the commit asks
  (`suite_gate.read_pairs`). The rule for one pair is the pure
  `server/memory/domain/suite_gate.py::verdict`, which `held` also decides a memory row
  by, so the two routes cannot differ.
- **Before the fence.** The check runs before the admission takes the fence of the
  source key. A refusal therefore leaves no fence, no uncertain mark and no insert:
  another write of the source key is not delayed, and the same promotion can be sent
  again at once. A check inside the two functions that write the shared row would run
  with the fence already marked uncertain, at two call sites.
- **The same content passes.** Only when the check would refuse, the live shared row of
  the target key is read with sequential consistency. A row that is not tombstoned and
  holds the same content publishes no new content and passes, under any state of the
  suite and under a failed read: a vector repair republishes what the shared row holds
  and never stops for a suite.
- **The refusal.** 409 `CHECKS_REQUIRED` with one entry, the target key and the hash,
  so `held_total` is 1; 503 when the suites did not answer and the content is not
  already shared. A source graded `high` is refused before the check, so the hash is
  always served. A review of a definition draft clears its writer fence's uncertain
  mark on the refusal, writes no decision and leaves the draft pending. The fence is the
  org's under ClickHouse-only and the namespace's under the Postgres authority, held with
  the draft's review claim, both `loom.leases` rows there.
  `memory.promote` refuses a token narrowed below the namespace before the suites are
  read.
- **What is not held.** A demotion writes a tombstone through another admission. A
  demotion of an ordinary shared key takes no fence the promotion waits on, so the two
  are unordered, with or without a required suite: a demotion that lands while a
  promotion of the text the shared row holds is being admitted leaves that text
  shared, where the same two calls one after the other are refused. The key then
  serves the text it served before, never text that was not shared under it. A
  definition is not affected: its promotion and its demotion run under one claim.
- **The cost.** One selections statement a promotion, one counts statement only when a
  required suite covers the target key, and one point read of `loom.shared` only when
  the check would refuse.
  `pytest tests/integration/test_required_suite_shared_rows.py -k budgets -s` promotes
  five rows in each of four cases. On a machine that ran other work the median
  promotion took 234 ms with a reader that reads nothing, 230 ms with no suite, 278 ms
  under a required suite that does not cover the target key and 285 ms under one that
  covers it with passing results, under the ClickHouse authority.

### A batch write

The commit refuses a batch whole, so one held entry would stop every other entry of a
bulk write. A batch route therefore asks before it builds anything, leaves the held
entries out, writes the rest and reports each entry it left out:

| Operation or command                    | Where a refused entry is reported                                                                                                                              |
| --------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory.bulk_set`                       | The entry's result has `version: 0` and `conflict_verdict: checks_required`; `skipped_checks_required` lists it with its suite, revision, state and hash.      |
| `memory.import`                         | `outcome: refused`, `reason: checks_required`, the hash in `content_sha256`, counted in `totals.refused`. A dry run answers the same.                          |
| `memory.set_from_messages`              | A `refused[]` entry with `verdict: checks_required` and no hash: the text is the model's and is not kept. Deferred extraction reports it the same way.         |
| `memory.import_curated`                 | The section's row has `verdict: rejected_checks_required` and the refusal's message as `rejection_reason`, counted in `rejected`. The other sections are kept. |
| `memory.consolidate`                    | `clusters_checks_required` counts the clusters left alone.                                                                                                     |
| `loom import-okf`                       | A refused concept prints its path, the suite and the hash, and is counted in `failed` and in the summary's "refused by a required suite". Exit code 1.         |
| `loom import-recall`                    | Prints the refusal's message for each refused write. Exit code 1.                                                                                              |
| `loom import-clickgap`                  | Asks once for every lesson before its first write. With a held lesson it prints the count, writes nothing and exits 1.                                         |
| `loom instance import` into a namespace | The receipt counts the entries as `memories_checks_required`, apart from `memories_not_admitted`.                                                              |

- **The read.** `server/memory/app/suite_holds.py::held_now` asks the reader the commit
  asks, for every entry that would be served, and applies the commit's check
  (`suite_gate.held`). It judges each entry against the head its key serves, not only
  the newest entry of a key: a batch that names a key twice gets an answer for each
  entry: were only the last one judged and left out, the earlier one would be the key's
  newest row and the commit would refuse the batch for it. A bulk write passes the live
  rows it already read, so the read is one selections statement a call and one counts
  statement only when an entry's key is covered, with no read of memory rows. A caller
  that holds no heads has the heads read for the entries the suites would hold, so an
  entry that restates what its key serves is not held. A read that fails ends the call
  with 503 before anything is written.
- **The order.** In `memory.bulk_set` the suite's check is the last of the skip gate,
  after an unchanged restatement, an identity duplicate, a lock and a pin, so an entry
  is reported under the first refusal a point write would give it. The blacklist runs
  after the skip gate and is not consulted for an entry the suite left out.
- **The commit stays the backstop.** A requirement published between that read and the
  commit refuses the batch whole with 409 `CHECKS_REQUIRED` naming every held key.
  `memory.append_batch` is all or nothing and makes no such read: the commit refuses
  the whole call when one of its keys is held. A batch a namespace's
  [review rule](../features/memory/writing.md#the-review-rule) stores as proposals
  makes no such read either: a proposal is not served, and its acceptance meets the
  suite.
- **What it serves.** An entry follows the refusal's rules: a token narrowed below the
  namespace reads `state` as `''` and no counts. A bulk entry and an import item carry
  their value, so their hash is served.
- **The cost.** `pytest tests/integration/test_required_suite_batches.py -s` writes 500
  entries in one call, three times with no suite and three times with a required suite
  that holds 10 of them. On a machine that ran other work the median call took 2,268 ms
  with no suite and 2,228 ms with the required suite, under the ClickHouse authority.

An automatic writer does not revise a key a required suite covers. `memory.consolidate`
reads which keys the required suites cover (`suite_holds.required_cover`, one
sequentially consistent selections statement, only when it found a cluster to merge) and
leaves a cluster with a covered key as it is before it asks the model, in a dry run too.
A summary key the model made up under a covered prefix is refused at the commit; the
cluster's sources stay as they were and the pass goes on. A person's or a pipeline's
batch Expand or Revise of a covered key waits for results, entry by entry. A restatement
inside a batch, which reinforces, is not held.

### A rollback and a snapshot restore

`namespace.rollback` and `namespace.restore` write thousands of rows in batches, each
batch through the commit. With the commit's check alone, a held key in the last batch
would leave every earlier batch written and the namespace in neither its state before
nor the state asked for. Both read everything they would write before their first write
to check it against the blacklist, and the suite's check is made in that pass, so each
writes everything or nothing as far as the suites stand at that read.

- **A rollback** (`server/memory/app/namespace_rollback.py::held_by_suite`) reads which
  keys the required suites cover once. With no required suite, or a plan that reinstates
  nothing, it reads nothing more. Otherwise it reads the historical rows and the heads
  of the covered keys only, 500 at a time, builds for each the row the apply writes
  (`_reinstate_row`, which both passes call, so the check hashes what the apply would
  write) and asks `held_now` with those heads. The answer is in the plan's order. The
  dry run serves it as `held` (at most 50) and `held_total`; an apply with any held key
  raises the 409 before the first write and writes no audit row, since that row records
  what was written. The request carried no value, so the hash of a row graded `high` is
  not served. Suites that cannot be read answer 503 on the dry run too: a plan that
  cannot say what is held is not answered.
- **A restore** (`server/memory/app/snapshot_rows.py::refuse_held`) asks `held_now` for
  the payload's rows as the last step of the payload's validation, after the erased
  memories were left out and the blacklist was checked, and before the target's
  namespace row, its reactivation and its grants. A refused restore changes nothing and
  records no `snapshot_id`, so the same payload restores once results exist. The payload
  carried every value, so the hash of a `high` row is served. There is no branch for a
  namespace the restore creates: one read finds no suite there, and a soft-deleted
  target, which keeps its suites, is checked like a live one.
- **The commit stays the backstop.** A requirement published after that read refuses the
  batch that holds the covered key with the same 409. The batches before it stay and
  the operation is safe to send again. A rollback's audit row then records what was
  written with `completed: false`; its next plan lists the held key and, since a plan
  compares versions, names the keys already rolled back again, which serve the text
  asked for and are not held. A restore sent again reads the requirement in its own
  check and is refused whole, with nothing more written, until results exist; it then
  writes every row, those of the earlier batches as new versions of the same text.
- **The cost.** A namespace with no required suite pays one statement more on each
  operation. With one, a rollback adds the version and head reads of the covered keys
  and one selections and one counts statement a slice of 500; a restore adds one
  selections statement, the counts of its covered keys and the heads of the rows it
  would hold.

A rollback is a Revise of each reinstated key and a Contract of each removed one; a
restore is an Expand or a Revise of each row. Only the Expand and the Revise of new
served text are held.

A requirement is lowered by turning it off, or by removing a key, a prefix, a document
address, an address prefix or a case from a required suite. Each of those, and turning
it on, writes `knowledge.suites.requirement` with `audit.emit_strict` under the
publish's claim and before the insert: the suite, the revision before and after, the
requirement before and after, the keys, prefixes, addresses and address prefixes
removed and the number of cases removed. The row is not fail-open, since a requirement
that can be lowered without a record holds nothing.

### Every write of a document

A required suite that selects documents holds new text under an address it covers, on
every route that stores a document row. A document's hash is the `content_sha256` its
row stores: the hash of its title and text. A write passes when no required suite
covers its address, when the suite's state for that hash is `satisfied` at its current
revision, or when the address's live head already holds that hash. The last case is a
write that stores no new text: a permission, tag or description change, a re-chunk, a
re-embedding. A deletion, a retirement and a tombstone store no text and are never
held.

- **One admission, read before anything is stored.** `document_gate.admit`
  (`server/knowledge/app/document_gate.py`) reads the suites once for the texts a
  request would store and answers a `DocumentAdmission`: the `(address, hash)` pairs
  that may be written and the held ones. Each route calls it where it checks that its
  row is storable: before the original's bytes are stored, before the embedding call
  and before any chunk row.
- **The store demands it.** `documents.insert_one` and `documents.insert_many` take
  the admission as a required argument and refuse, with 503, a live row whose
  `(org, namespace, source_uri, content_sha256)` the admission does not name. A row
  with `superseded_at` set needs none. A route that asked the suites about another
  text, another namespace or nothing therefore stores no row, and
  `tests/unit/test_document_suite_gate.py` fails when a call of either function passes
  no admission.
- **The read is sequential and never cached.** It runs inside sequential reads, so it
  sees the publishes its replica has taken. A per-process copy of "this namespace has
  no required suite" would let a replica that did not serve the publish write
  unchecked. A read that fails refuses the write with 503.
- **The cost.** A write adds one statement, the selections read. An address a required
  suite covers adds the counts of its result sets and, unless they are satisfied, the
  read of its live head.
- **The refusal.** 409 `CHECKS_REQUIRED`, whose `detail.held` lists each held document
  with its address, the suite, the revision, the state, the cases by outcome and
  `content_sha256`: the hash results are recorded under with
  `knowledge.suites.submit_results` and `source_uri`. A token narrowed below the
  namespace is served no state and no counts. The sentence an ingest job stores names
  no state either: `knowledge.ingest_status` serves it to every reader of the job. A
  refused revision stores nothing: no original, no artifact, no chunk and no document
  row.

| Route                                      | Where it reads the suites                                          | A held text                                                                   |
| ------------------------------------------ | ------------------------------------------------------------------ | ----------------------------------------------------------------------------- |
| `knowledge.upsert`, `knowledge.add`        | After the check that the row is storable                           | 409                                                                           |
| `knowledge.update_metadata`                | When a field changes, on the hash of the new title and stored text | 409; a description or tag edit keeps the hash and passes                      |
| `knowledge.restore`                        | After the storable check, before the source's claim                | 409; the document stays deleted                                               |
| `knowledge.bulk_add`                       | Once, for the entries it would write                               | The entry is left out and listed in `skipped_checks_required`; the rest lands |
| `knowledge.move`                           | Once, against the namespace the documents go to, before any claim  | 409 for the whole request; no document moves                                  |
| `knowledge.ingest`                         | In the job, once the text is extracted and before it is chunked    | The job fails with `checks_required` and the refusal's sentence               |
| A source's sync turn                       | In the write of each file                                          | The file is recorded as held ([below](#a-held-file-of-a-synced-source))       |
| A source's repository retag                | In the rewrite of each document, on the hash of the row it stores  | The document is left as it is; the next turn reads it again                   |
| `knowledge.source.worker.put`              | In the upload's write                                              | 409; counted `failed` and listed ([below](#a-held-put-of-an-assigned-source)) |
| `loom instance import`                     | In each document's write                                           | Counted `documents_checks_required`; the import goes on                       |
| A learning candidate promoted to knowledge | In the write                                                       | 409 from `learnings.review`; the candidate stays pending                      |

Why one admission that the store demands: many writers in several modules reach the two
insert functions, and a check placed in each writer would be missing from the next
writer added. A required argument turns a missing check into a refusal instead of an
unchecked row.

#### A held file of a synced source

A sync turn that gets the refusal for a file records it in the source's sync state: the
file's revision, the address and hash of the text, the suite and what it said. The file
is counted unconverted under `write_refused:CHECKS_REQUIRED`. It is neither a failure
nor given up, so the turn does not fail and the stamp moves.

- A later turn that lists the file at the recorded revision skips it with no download,
  no conversion and no embedding call.
- Each turn of a source that holds a record reads the suites once for the recorded
  texts. A text that reads `satisfied`, or that no required suite covers any more, is
  released, and a turn with a release lists every file, since an incremental listing
  names only the files changed since the stamp. A read that fails releases nothing.
- A turn that reaches a released file drops its record, written or not, unless the
  file is held again, waits on a failed fetch, or its format's extractor cannot be
  read: a file the turn cannot write does not make every later turn a full listing.
- A file that changes upstream drops its record and is fetched as any changed file.
- The record holds 500 files. One past that is counted, and a listing that names it
  fetches it again.
- `knowledge.source.list` and `knowledge.source.inspect` serve the first 20 as
  `sync.checks_held`, each with its hash, and the number of all of them as
  `sync.checks_held_total`. A token narrowed below the namespace reads no state and no
  counts. A mirrored source serves neither field.

Why a record and not the given-up list: a given-up file is tried again only when it
changes upstream, and a held file must be written once results exist for the text it
already has.

#### A held put of an assigned source

A source assigned to a worker subject lists its held documents in the same two fields.
The worker's `knowledge.source.worker.put` is answered the refusal, the worker counts
the document `failed` and its turn goes on, and the put handler records the refusal in
the source's sync state: the copy's address, the hash of the text, the suite and what
it said ([a put a required suite holds](document-sources.md#a-worker-subjects-turn)).

- The record is a report and the refusal is the gate: a record that cannot be written
  changes no answer, and the next put of the document writes it.
- An entry's suite, revision, state and counts are those of the document's last held
  put. Nothing reads the suites again between puts, so recorded results do not change
  a listed entry.
- Once results exist the document is written by the next listing that names it: the
  source's next full listing, or at once after `knowledge.source.sync_now` with
  `full: true`. The admitted put removes the entry.
- An entry also leaves when a commit reports the document gone, denied or absent, when
  a full listing completes without a held put of it, and when access is revoked.
- The record holds 500 entries; a held put past that is counted by a full listing and
  not recorded.

## Who reads a suite

A case states the answer an agent is expected to give, so the agents under test must not
read it, and must not record how they did on it:

- Six of the seven ops need `admin` on the namespace. `knowledge.suites.add_draft` needs
  `writer` and answers the draft's id alone.
- `memory.proposals`, at its `viewer` floor, serves for a pending proposal the name of
  the suite that covers its key, the suite's revision, the state and the number of cases
  by outcome. A proposer learns why its proposal waits, and no case id or text. A token
  narrowed below the namespace gets no `checks`: a set carries no user or session, so
  the state of the caller's row would show that a set exists for another user's content
  of the key.
- A token narrowed below the namespace (to a user or a session) is refused at the gate:
  a suite row carries no user to filter by.
- The six ops are hidden from MCP, under every toolset. `knowledge.suites.add_draft` is
  on no toolset's listing and is called by name.
- Case text is stored in `loom.knowledge_suites` and `loom.knowledge_suite_drafts` and
  reaches no memory row, record, embedding or text index. Search, recall, context packs and exports cannot return it.
- An answer of `knowledge.suites.get` sent with an `Idempotency-Key` is kept for 24
  hours in the replay cache (`loom.idempotency`). It is served to the same caller only
  and removed by the namespace's erasure.
- The audit row of a publish holds the suite's name, the revisions, the outcome, the
  number of keys, prefixes and cases by kind, the length of the canonical cases and a
  keyed hash prefix of them. For each document list the request stated it holds the
  number of distinct entries (`source_uris`, `source_uri_prefixes`), and nothing for a
  list the request left out. It holds no case id, no text and no address. The hash is keyed with
  the deployment's signing secret because the audit log is read by every reader of the
  namespace and outlives the suite: a plain hash would let a reader confirm a guessed
  case.
- The audit row of a requirement change names what a publish removed from a required
  suite: the keys and key prefixes, and the document addresses and address prefixes. It
  is the one suite row that names an address, so that a reader of the audit log sees
  which documents stopped being held.
- The audit row of a submit holds the suite's name, the revision, the memory key or the
  document's address (`source_uri`), the content hash, the number of cases by outcome and
  the names of the `config` pairs. It holds no case id and no `config` value.
- The audit row of a draft holds the memory key, the id the server issued, the case's
  kind, the length and a keyed hash prefix of the stored case and the number of origin
  entries. The audit row of a dismissal holds the suite's name, the ids named and how
  many were dismissed; a named id has the shape the server issues, so it is no text a
  person wrote. Neither holds case text.

## Erasure

The three tables are in the erasure census at namespace scope. A namespace erasure
deletes the namespace's rows of each in the `knowledge_suites.delete` step, one mutation
a table. A user's erasure has no step for any of them: a case, a result set and a draft
belong to the namespace and name no user, so a draft, or a case written from a user's
run, outlives that user's erasure. Nothing short of erasing the namespace removes a
revision, a result set or a draft, a dismissed draft's text included.

A result set about a document holds the document's address and the unkeyed SHA-256 of
one revision's title and text, and no title or text. It names no user, so a person's
erasure leaves it, and so does the deletion of the document: the address and the hash
stay stored until the namespace is erased.

Under the Postgres authority that step deletes the ClickHouse rows a ClickHouse-only
deployment left, and a later one, `pg_suites.delete`, deletes the Postgres rows, which the
census counts as `pg:loom.suite_revisions`, `pg:loom.suite_result_sets` and
`pg:loom.suite_drafts`. `pg_suites.delete` runs on the saga's long session, in one
transaction that takes the namespaces' suite locks exclusive, so no write and no page of the
boot's copy commits beside it, and records itself in the erasure's ledger row. A copy page
that read a ClickHouse row before the first step deleted it has committed by then, and the
second deletes its copy. As a Postgres step it runs again after a Postgres restore and not
after a ClickHouse one ([backup and recovery](../operations/backup-and-recovery.md)).

A user's erasure deletes the reports the user filed. A case written from one keeps that
report's id, a digest of 32 hexadecimal characters with no text, in a table with no
user column. No read serves the id once the report is gone, and it leaves with the
namespace, as the id of a deleted run does.

## Rolling upgrades

A build without the table serves none of the ops, and its namespace erasure has no step
for the table. `knowledge.suites.publish` therefore answers 503 `OVERLOADED` until every
live replica of every deployment on the store runs the migration that adds the table,
and while the fleet cannot be read. The reads are not held. A rollback leaves the rows
stored and unserved; a namespace erasure the older build runs leaves them, and is run
again once the newer build serves
([rule 86](rolling-upgrades.md#the-rules), the
[rollback note](../operations/upgrades.md#rollback)).

The results table follows the same rule at the migration that adds it. A build without
it serves neither results op, and its `knowledge_suites.delete` step deletes the suites
and leaves the result sets. `knowledge.suites.submit_results` therefore answers 503
`OVERLOADED` until every live replica runs the migration that adds the results table;
`knowledge.suites.results` is not held ([rule 91](rolling-upgrades.md#the-rules)).

The drafts table follows it too. A build without it leaves the drafts in a namespace
erasure, so `knowledge.suites.add_draft` and `knowledge.suites.dismiss_drafts` answer 503
`OVERLOADED` until every live replica runs the migration that adds the drafts table.
That build refuses to publish a draft's id that the current revision does not hold, and
publishes a suite that already holds one, so a draft is taken through a replica of the
newer build ([rule 86](rolling-upgrades.md#the-rules)).

A build without the `required` column accepts a proposal without reading a suite, so a
requirement stated while such a build serves would hold on some replicas only.
`knowledge.suites.publish` with `required: true` therefore answers 503 `OVERLOADED`
until every live replica runs the migration that adds the column; a publish without the
field, or with `false`, is held only by the suites gate. After a rollback the older
build accepts unchecked, and the stored requirement applies again once the newer build
serves ([rule 102](rolling-upgrades.md#the-rules)).

A report in a case's origin needs no migration and no gate. A build that knows only runs
keeps a stored report entry through its own publish, finds no run of that id and serves
nothing of it; it answers 422 to a publish or a draft whose entry names only a report.
A stored run id that starts with `report:` is read as a report entry: no report has
that id, so it is served to nobody
([rule 147](rolling-upgrades.md#the-rules)).

A build without the document columns names its own columns when it inserts a revision,
so its revision states no selection and the reads keep the one in force. It ignores
`source_uris` and `source_uri_prefixes` in a request and names them in `ignored_args`.
`knowledge.suites.publish` with an entry in either list therefore answers 503
`OVERLOADED` until every live replica runs the migration that adds the columns, and
while the fleet cannot be read. A publish that omits the fields, or sends both empty, is
not held by this gate: a suite with no document stays publishable during a rollout from
the file `get` served. After a rollback the older build serves no document selection and
reads a suite of documents only as covering nothing, and the stored selection applies
again once the newer build serves ([rule 192](rolling-upgrades.md#the-rules)).

A result set about a document follows the same rule and waits on the same migration. A
build without the `target_kind` column names its own columns when it inserts a set, so
every set it stores is a memory key's. It requires `memory_key`, so it answers 422 to a
request that names `source_uri` alone.
`knowledge.suites.submit_results` with `source_uri` therefore answers 503 `OVERLOADED`
until every live replica runs the migration that adds the column, and while the fleet
cannot be read; a set about a memory key is held only by the results gate, and
`knowledge.suites.results` is not held. After a rollback the older build reads a
document's sets only when asked for a memory key whose text equals the address
([rule 192](rolling-upgrades.md#the-rules)).

A build without the document admission answers 422 to a publish of a required suite
that selects documents, and writes a covered document unchecked while a replica with it
refuses the same write. The selection's gate above keeps every document selection
unpublished while a replica without the document columns serves, so the two builds
differ only where the selection was already served. The requirement over documents is
whole once every replica runs the admission. A source worker built without it ends its
turn with `internal` at the first held document, so the workers are upgraded before a
suite is required over a source's documents
([rule 202](rolling-upgrades.md#the-rules)).

## Limits

| Limit                                 | Value |
| ------------------------------------- | ----- |
| Suites in a namespace                 | 200   |
| Cases in a revision                   | 200   |
| Exact keys in a revision              | 200   |
| Key prefixes in a revision            | 50    |
| Document addresses in a revision      | 200   |
| Address prefixes in a revision        | 50    |
| Origin entries in a case              | 8     |
| Origin namespaces named in a revision | 16    |
| Characters in a result set's address  | 1,024 |
| Outcomes in a result set              | 200   |
| Pairs in a result set's `config`      | 16    |
| Pending drafts of a suite             | 200   |
| Draft ids in one dismissal            | 200   |
| Held writes recorded for one source   | 500   |

The limits are fixed, not settings: they bound the size of one row and of the coverage
read a publish makes under its claim.
