# Read receipts

A read receipt records which revision of an item a read's answer carried: the memory
row's version and content hash, the document's revision, or the revision and content hash
of a namespace's skill, with the request, the run and the reader. It answers "which revision of this did that run see" after the item has
changed, which a record of keys alone cannot: once a second revision of a key is written,
a run that read the first looks the same as one that read the second.

A receipt holds identifiers and a hash. It never holds content, a prompt or query text.
Every caller of a receipted op leaves one: an agent, an evaluation, a person in the
dashboard. The one exception is a fetch of a skill by an inspector
([what gets none](#what-gets-none)). It records that the server built the answer, not
that the client received it.

One other receipt describes a read and is not a row of this table: the `receipt` field
of a `knowledge.query` answer, which names the snapshots the query read.

```mermaid
flowchart LR
    R["the read's legs<br/>(hold the rows)"] -->|"note the revision held"| N["notes of the request"]
    A["the op's answer"] -->|"its items"| W["the op's wrapper"]
    N --> W
    W -->|"after the answer"| Q["the process's read batch"]
    Q -->|"one sender, one insert each half second"| T["loom.read_receipts"]
```

## What gets a receipt

Two things meet when a receipted op returns (`records_receipts` in
`server/memory/app/read_receipts.py`, applied where the op is declared):

- **A note.** The code that holds a row while the op runs notes the revision it holds
  (`note_row`, `note_selected`, `note_memory`, `note_document`, `note_skill`). Nothing is
  read again to
  fill a revision in, so a receipt never names a revision written after the read.
- **An item.** The op's answer names the items it carries. A hit the op trimmed, a row
  past a section budget and a candidate that did not rank are not items. The rows of a
  search that abstains are items: `memory.search` returns them and a context pack prints
  them, so each has its receipt, although the pack does not count them as served.

| Op                                                  | Items of the answer                                                                               | Where the revision is noted                                                              |
| --------------------------------------------------- | ------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `memory.search`                                     | the hits returned                                                                                 | the fact leg, the term leg, a whole-body read                                            |
| `memory.ask`                                        | the hits returned, and the document passages of the block the model was given                     | the same search; the document search                                                     |
| `memory.brief`                                      | the hits its evidence is made from, and the passages of its ask                                   | the same searches                                                                        |
| `search.query`                                      | the memory hits and document hits it keeps                                                        | the memory search; the document search                                                   |
| `memory.get`, `memory.get_by_id`, `memory.bulk_get` | the rows served                                                                                   | the handler                                                                              |
| `context.pack`                                      | the stored rows its text prints, and the document passages its knowledge and stack sections print | its searches, its pinned and recent row reads; the document search, the stack's render   |
| `memory.stack`                                      | its pinned, recent and procedure entries, and the passage of each knowledge entry                 | its row reads; its render, for a knowledge entry                                         |
| `memory.for_file`                                   | the rows its block prints                                                                         | the handler, over the rows its reads return                                              |
| `procedure.match`                                   | the procedures matched                                                                            | its row read                                                                             |
| `knowledge.search`                                  | the chunks returned                                                                               | where the search builds its hits                                                         |
| `knowledge.get`                                     | the document                                                                                      | the handler, for an ordinary document                                                    |
| `skill.get`                                         | the revision of a namespace's skill whose text it answers                                         | the handler: the served text, or with `known_as_of` the text of the revision served then |

A search hit that is a disputed definition carries the other definitions of its name
([using retrieved guidance](../features/memory/history-and-provenance.md#using-retrieved-guidance)).
Each one is an item of the answer too, at the version the hit names for it, noted where
the search reads the dispute. `memory.brief` serves an evidence entry for each hit and no
other definition, so its items are the hits alone. `context.pack` lists the guidance of
each hit it printed beside its text, so its items include the other definitions that
guidance carries, in the namespace of the row they were listed with.

The op the caller invoked writes the receipts. A handler another op runs (the search
inside `memory.ask`, the stack inside `context.pack`) notes into the outer op's notes and
writes nothing itself, so one answer has one set of receipts.

An answer that names a row and leaves its value out (`fields` on `memory.get`,
`omit_high_value` on `memory.get_by_id`) still gets the row's receipt: the read held
that revision.

### Which revision an item takes

Notes are kept per item and version, because one key can hold a row for each writer and
session, and one op can read a row through more than one table.

- **An item that carries its version records that version**: a search hit, a served row,
  a document hit's revision, a line a context pack prints from a search hit. The note of
  that version adds the hash, or a document's stored version. With no such note the
  version is recorded alone. `search.query` serves its memory hits dumped and a context
  pack prints text, so both build their items from the search's own hits: where two rows
  share a key, the receipt names the one whose text the answer carries.
- **An item named without a version takes what the notes of its key agree on**: a stack
  entry (in `memory.stack` and in a context pack), a pack's startup recall, a matched
  procedure, a row a file block prints.
  - One row noted: that row's version and hash.
  - Several versions noted with one content hash: the hash, with version 0. This is one
    revision read through the row and through its search document, which sit at
    different versions (see [the version and the hash](#the-version-and-the-hash)).
  - Anything else, such as two writers' rows under one key: not recorded (version 0, no
    hash).
  - No note under the key: no receipt.
- **A chunk hit** is filed under its parent row's key. The read held a
  passage, not the row, so its receipt has version 0 and no hash, and it is left out when
  the answer also carries the row itself.
- **A hit whose text another stored row gave** records that row's revision: a hit
  expanded to its whole body (`bodies`) records the body row read for it, which for a
  shared row is its copy in `loom.shared`, and a governed definition records the
  namespace's shared copy that the term leg served, never another row under the same key.
- **A hit served its source passage** (`bodies="source"`) is still its fact row: the
  receipt names that row's revision as the search held it. The passage is a row of
  `loom.memory_evidence`, which has no revision and gets no receipt.

### The version and the hash

The hash identifies the content. Two receipts with the same non-empty hash name one
revision of the content, whichever op and table read it. It is the row's content hash as
stored (`row_content_sha256` in `server/memory/domain/trust.py`), the hash an attestation
binds to. A shared copy stores no hash, so the receipt of a governed definition, and of a
shared row served its whole body, carries the hash of the copy's stored text, which
equals its source row's unless the value is one of those listed below.

The version names the stored row the read held. Which table that is depends on the read:

| The read                                                  | `version` is                      |
| --------------------------------------------------------- | --------------------------------- |
| A key lookup, a pinned or recent row, a whole body        | the `loom.memory` row's           |
| A search hit                                              | the row's search document's       |
| A shared-scope hit, its whole body, a governed definition | the shared copy's (`loom.shared`) |
| An item named without a version                           | the one row noted, else 0         |

A search document is written at its row's version. A change of expiry and a
verification write it again at the row's new version when the row stores a content hash,
so a hit of that row still names a version the history holds. Any other write that copies
the row and leaves its content alone (a lock, tags, extracted entities, a re-embedding)
moves the row and its search document to different versions, and the version history
(`loom.memory_versions`) holds only the row's. So:

- match two receipts on the hash where both have one;
- use the version to tell reads of one stored row apart, or to fetch the row from the
  table the read used;
- match a hash a client holds from `memory.get` by version against that op's receipt.
  `memory.get` computes its hash from the decoded value, which differs from the stored
  one for a value whose stored form differs from the written one: an object with a null
  member or an empty nested object, a float with no fraction, a dotted key, an ISO
  timestamp string.

`memory.ask` answers the version its receipt records for each key it cites
(`memory_key_versions`, parallel to `memory_keys`, as decimal text): the value a client
sends beside the key in `run.complete`'s `used_versions`. It is read from the same hit
the receipt is built from (`cited_versions` beside `hit_item` in
`server/memory/app/read_receipts.py`), so it is the stored row's version where the
answer's text came from a row other than the hit's own, and `"0"` for a key cited from a
passage of its row or from a hit of another namespace.

The hash is left empty, and the version still recorded, for:

- a high-sensitivity row, and a version that a read at another time serves of a key
  labelled high-sensitivity in any version: the hash of a short secret names it as well
  as the value does;
- a redacted row: its stored hash is the removed text's;
- a search hit ranked by a leg that reads no hash (the main fact leg and the
  `anchor_first` and `recent_first` tiers read it; the other legs record the version
  only);
- a hit of a later page of a paged search: the page was kept with each hit's version and
  without its hash (a governed definition is read again for that page and keeps its
  hash);
- a row whose stored hash is unset, where the read selected the row's columns and not
  the row: a search leg, the stack's reads and a file lookup record the stored column
  only. A read that holds the row whole (a key lookup, a whole body, a tier row, a
  pack's recall, a matched procedure) hashes the value it holds, unless that value was
  cut.

A hash that one read of an op left out for the first two reasons stays out when another
read of the same version held it. A row redacted between a search's legs and its body
read keeps its version: the leg read the removed text's hash, and the answer carries the
redacted row.

Under the Postgres authority a key lookup, a whole body, a matched procedure and
`knowledge.get` serve the head Postgres holds, and the receipt names that head without
reading it again durably. ClickHouse holds a row at that version once its delivery
lands. A head a failover loses
([only durable revisions are published](storage-authority.md#only-durable-revisions-are-published))
leaves a receipt that names a revision no store holds.

### Documents

A document receipt names the source URI, the revision and the chunk, with the stored
version of that revision (`doc_version`): two writes that race can number one revision,
and the stored version tells them apart. When one answer holds two stored versions of one
revision, `doc_version` is 0: not recorded. A document receipt has no hash.

A packed answer receipts the passages it shows, each under the namespace that holds its
document:

- **`context.pack`** names the chunk each line of its knowledge section was printed
  from, and the passage of each knowledge entry its stack section prints. Two chunks
  that share a citation print one line, and the receipt names the chunk printed. A
  passage both sections print has one receipt: an answer's receipts are distinct by
  item, chunk and revision.
- **`memory.stack`** names the passage of each knowledge entry. Its hits come from its
  own search, so the revision and the stored version are noted where the stack builds
  the entry (`_render` in `server/memory/app/stack.py`).
- **`memory.ask`** names the passages of the knowledge block that the generation of
  the served answer was called with, whatever the answer says of them, and whether the
  model ran or its response cache answered. A passage cut to
  `memory_ask_knowledge_passage_max_chars` is one of them.
- **`memory.brief`** names the passages of its ask, once, under its own request and
  operation.

A passage row carries the request, run, reader and consumer of the answer's memory rows
and is sent in the same insert. A passage is never a served memory: the served-reads log
holds no row for a document's address, also when a memory's key equals that address.

## What gets none

- **A request that runs a mirror leg**, for any item of its answer, a memory row or an
  ordinary document included
  ([access follows the source](document-sources.md#the-mirror): a marked request writes
  nothing that could depend on what a mirror holds). With auth on, that is every request
  of `knowledge.search`, `knowledge.get`, `search.query`, `memory.ask` (which reads
  documents unless told not to), `memory.brief` (which runs `memory.ask`), and
  `context.pack` and `memory.stack` with `include_knowledge`, while a namespace in the
  request's scope has an active mirrored source. The notes of code running under private
  work are dropped (`public_diagnostics()`), and a row under a mirror's or a code
  store's name is left out before the rows are queued. The table refuses such a row too
  (`ordinary_namespaces_only`), and with it every row of the insert it arrived in, so
  the check before the queue is the one that decides. A source copy served by
  `knowledge.get` is never noted.
- **A document passage the answer did not show.** A passage past a section's budget of
  a context pack, or in a section the pack's own budget cut, and a hit that did not fit
  a stack. A hit the knowledge block of `memory.ask` dropped at
  `memory_ask_knowledge_block_max_chars`. Every passage of a `memory.ask` or
  `memory.brief` that ended before synthesis: the memory search abstained, synthesis
  was off or capped by the cost limit, or a record or an earlier answer answered, so no
  model was given a passage and `knowledge_hits` is 0. The memory rows of such an
  answer get their receipts.
- **The documents of the whole-document route.** A question `memory.ask` hands to
  whole-document synthesis gives the model whole documents, not the block, and writes
  no document receipt.
- **A hit that is no stored memory row**: a summary, a record, an observation, a derived
  or a computed row. It names no row of `loom.memory` at a version; the stored rows of
  the same answer get their receipts.
- **A `memory.ask` answer reused from an earlier one** (`memory_ask_precedents`, off by
  default). It returns the keys the earlier answer cited and no hits, and reads no row,
  so nothing is noted.
- **A `memory.get` of a `chunk:` key**, which serves a passage and its neighbours.
- **Reads that list or inspect rather than recall**: `memory.list`, `memory.keys`,
  `memory.inspect`, exports, version history, `memory.related`, `memory.recall`,
  `memory.timeline`, `facts.*`, `memory.record.query`, `procedure.list`,
  `knowledge.synthesize`, `knowledge.query`, and code answers that print memories.
- **A `skill.get` that answers no served text and names no time**: a built-in skill,
  and a draft or any other revision answered as unserved text. A read with
  `known_as_of` leaves a receipt of the revision it answers, stamped with its record
  time. A fetch of the served revision by an
  inspector gets none either: a request whose named consumer is the dashboard's
  (`loom-ui`), the assistant toolset's (`loom-assistant`) or the command line's
  inspection commands' (`loom-cli-inspect`). A look at a skill is not a use of it
  ([skill packages](skills.md#reading-team-skills)).
- **A check of a quote** (`knowledge.citations.check`). It compares the quote with the
  cited document's text and answers a verdict: the answer carries no part of the
  document.
- **A read made while receipts are not written**: `read_receipts_enabled` is off, a
  live replica is older than the table's migration or the process has no recent read of
  the replica list (see [rolling upgrades](#rolling-upgrades)), the process's queue is
  full, or the insert failed.

A missing receipt means "not recorded". It is never an error for the read, and someone
who reads the table must not take it to mean the item was not served.

## The receipt row

`loom.read_receipts` is a plain MergeTree sorted by `(org, namespace, kind, item_key,
ts)`, so an item's reads are one range of the primary key, filtered by revision inside
it. A bloom filter on `run_id` serves "what did this run read", and one on
`request_id` "what did this request read". A row is filed under the
namespace that holds the item, so one read over several namespaces writes under each.

| Column                              | Meaning                                                                                                                                                                                                       |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ts`                                | When the receipt was built, to the second.                                                                                                                                                                    |
| `org`, `namespace`                  | The namespace that holds the item.                                                                                                                                                                            |
| `kind`, `item_key`                  | `memory` and the memory key, `document` and the source URI, `skill` and the skill's name, or `code_catch_up` and a catch-up scope ([catch-up cursors](#catch-up-cursors)).                                    |
| `version`                           | Memory: the version of the stored row the read held. Document: its revision, `revision` in `loom.documents`, not that table's `version`. Skill: the revision served. Catch-up: the position. 0: not recorded. |
| `content_sha256`                    | Memory: the stored content hash. Skill: the content hash of the revision's files. Empty: not recorded.                                                                                                        |
| `doc_version`, `chunk_idx`          | Document: the version of the stored document the read held, which its chunks carry as `doc_version` in `loom.chunks` (0: not recorded), and the chunk; `-1` is the whole.                                     |
| `operation`, `request_id`, `run_id` | The op the caller invoked, its request, and the run the request is filed under (`-`: none).                                                                                                                   |
| `actor`, `token_id`                 | The token's subject and id.                                                                                                                                                                                   |
| `agent`, `user_id`, `session_id`    | The identity the read ran as: the input's, else the token's read scope, else the request's.                                                                                                                   |
| `as_of_ns`                          | The record time the read answered for, in epoch nanoseconds, when the request carried a time field (`known_as_of`, `as_of`, `version` or `revision`). 0: a read of the current state.                         |
| `consumer`                          | The client the request named ([the consumer](#the-consumer)). Empty: it named none.                                                                                                                           |

The reader comes from the request: `actor` and `token_id` from the token, `agent` as the
served-reads log names it (`reader` in `server/memory/app/served_reads.py`). A read that
names no agent has `agent` `-`.

Six ops have no user or session field in their input, and all but `search.query` no
agent field: `knowledge.search`, `knowledge.get`, `search.query`, `memory.get_by_id`,
`memory.for_file` and `skill.get`. A read through one of them is filed under the agent, user and session
the request names: in its body over HTTP, and in the op's arguments over MCP (under
`loom_op`, the inner `arguments`; `_span_identity` in `server/transport/mcp_outcome.py`).
A token pinned to a user is filed as that user, whatever the request names, where its
read scope resolves ([a read scope that does not resolve](#a-read-scope-that-does-not-resolve)
says how a read is filed where it does not). A request with a named consumer
(the token's `consumer` claim, else the request's `consumer`, which the assistant toolset
sets to `loom-assistant`) is filed under that consumer as its `agent` on the five ops
with no agent field, whatever agent it names, and on `search.query` when its input names
no agent; the op ledger row of the same request names the agent the request names.

A read that names no user has `user_id` `-`: the token's subject is in `actor`, so reads
made as an end user stay apart from reads a token of the same name made. A request that
names the token's subject itself as the user, through one of the six ops, is filed
under `-` too: the transport traces an unnamed user as the subject, and the two are one
string when the receipt is built. To find one person's reads, match `user_id` or
`actor`.

Over MCP, a read that names no session carries the id of its connection, which groups
one client's reads; the exposure row of the same request has `-`.

The run is the one every ledger files the request under (`ledger_run_for` in
`server/observability/run_context.py`): the `run_id` of the op's input when the request
names one there, else the run bound to the request: the `X-Loom-Run-Id` header, or over
MCP the session's run, which labels every receipted op
([reading the table](#reading-the-table) names the calls it does not reach). A receipt,
the op ledger row and the exposure row of one request therefore name one run. A `run_id`
named on an op whose input has no such field names no run on any of the three, over
either transport: the request is filed under the run bound to it. A read's `run_id` also
filters the rows it reads, so a read that filters on another run's rows is filed under
that run.

A run opened over MCP with `run.begin` has an id of its own. A read of the session is
filed under that id only when it names it in `run_id`; its other reads are filed under
the session's run, except those filed under `-` or under another run the read names.
The run's row therefore names the session's run in `metadata.session_run`
(`_begin_metadata` in `server/tasks/app/run.py`). The receipts under either id made
while the run was open are the session's reads of that time filed under either id.
That is more than the run's own reads when the session did other work meanwhile, and
it leaves out a session read filed under `-` or under another run it names
([reading the table](#reading-the-table) names the cases). The label is set when the
request runs: a receipt filed without it joins no run later.

`metadata.session_run` is read by its form, `mcp-` and 40 hexadecimal digits
(`session_run_of` in `server/tasks/domain/session_runs.py`). The form is not proof that
this server wrote the value: a build that does not reserve the key stores what a client
sends there, lets `run.complete` overwrite it, and drops the server's value on a begin
sent again ([rolling upgrades](#rolling-upgrades)). The value may therefore choose which
receipts a run is read by and never whose ([invariants](#invariants)).

A request that names its `run_id`, `agent`, `user_id` or `session_id` with a lone
surrogate is refused with 422 `VALIDATION_FAILED`
([security invariants](security.md#invariants)). A reader string from a token's claim
that UTF-8 cannot hold is stored with `?` in place of the surrogate.

### Catch-up cursors

`code.catch_up` with `remember: true` keeps a person's position in an area of a repository
as one receipt row
([catch up on an area](../features/code-index/history-and-prs.md#catch-up-on-an-area)).
The row records no read of an item: no answer's receipts name its kind, and it is
written only when the call asks.

| Column      | Value                                                                                                                                   |
| ----------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `namespace` | the code namespace read                                                                                                                 |
| `kind`      | `code_catch_up`                                                                                                                         |
| `item_key`  | the scope: `path:<file>`, `prefix:<folder>/` (`prefix:/` for the whole repository) or `symbol:<name>`                                   |
| `version`   | the position: the newest listed pull request's `(merged_at, pr_number)` as `(unix seconds << 32) \| pr_number`, which sorts as the pair |
| `run_id`    | `-`, inside a run too: no run's reads list a position                                                                                   |
| `actor`     | the token's subject, whose position it is                                                                                               |

The other columns are filled as for a read, with `operation` `code.catch_up`, so
`run.reliance` with the request's `request_id` lists the row as a `code_catch_up` item of
that request. The
position read takes the highest `version` among the caller's rows of the scope
(`actor` the token's subject) inside the table's 190-day TTL, so a position never moves
back and one older than the TTL reads as none. A list from a date or a commit can end
before the caller's position: its newest pull request is then not written, and the
answer says `already_past`. It reads with sequential consistency: the call after a
"mark as caught up" may land on another replica. The row is a waited insert
(`batched_insert_settings`), never queued with the read batch, which can drop rows under
load: an answer says `remembered: true` only once the row is written. The setting and
the replica gate below apply as to every receipt, and a user erasure deletes the rows by
their `actor`, a namespace erasure with the namespace.

### A read scope that does not resolve

`knowledge.search` and `knowledge.get` take no `user_id` or `session_id`, so a call
cannot complete the scope of an `own_session` token, or of an `own_user` token with no
`read_user_id`. The read is served: documents are the namespace's under any scope. They
are the only receipted ops such a token reaches with a scope that does not resolve; the
read scope gate refuses every other one before it reads.

The receipt of such a read names who the token is and no end user:

- `actor` and `token_id` are the token's subject and id.
- `user_id` and `session_id` are `-`. The user and session the request names, in its
  body or in its arguments over MCP, are not recorded: nothing checked them against the
  token.
- `org`, `operation`, `request_id`, `agent` and `consumer` are those of any receipt.
- `run_id` is the run the request is filed under: over HTTP the run of the
  `X-Loom-Run-Id` header, or `-`. Over MCP such a read begins and joins no session run,
  whatever user or session its arguments name, so its receipt and its op ledger row
  name no run.

Every end user served through one such token is therefore one reader of a document:
the token's subject. Only the two refusals of a scope that does not resolve
(`AuthInsufficientError`, `IdentityIncompleteError`) file a read this way. A scope that
could not be read for any other reason leaves the answer without a receipt, and the
loss is counted and logged
([checking that receipts are written](#checking-that-receipts-are-written)).

### The consumer

Every caller of a receipted op leaves a receipt, so an item's receipts hold the reads
that served it to an agent and the looks of a person who opened it in the dashboard.
`consumer` tells the two apart. It is the request's named consumer
(`current_named_consumer` in `server/memory/app/recall_credit.py`), read in the request's
own context before the row is queued:

| Source                                                                     | Who vouches for it                                                                                                                                       |
| -------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The token's `consumer` claim (`loom mint-token --consumer`)                | The server: the claim is bound when the token is minted, and a request under that token cannot name another.                                             |
| `loom-assistant`, on a call through the assistant toolset                  | The server: the transport sets it over what the model sent, unless the token's claim names another consumer.                                             |
| The request's `consumer` field (stripped, at most 64 characters) otherwise | Nobody: it is the client's own word. The dashboard (`loom-ui`) and the command line's inspection commands (`loom-cli-inspect`) name themselves this way. |

A name keeps its printable characters only. A request that names no consumer stores an
empty string. The subject class the other
ledgers fall back to (`user`, `service-account`, `anonymous`) is never stored, so "named
none" is one value.

The column is a label, not an identity. A client whose token carries no claim can name
itself an inspecting consumer, and its reads then leave a
[count of served reads](#reading-the-table); a token minted with a `consumer` claim
cannot. The column decides no access and no erasure, and it holds a client's name and no
content. It is stored beside the identity columns and replaces none of them; on the six
ops above, the named consumer also stands in for an agent the input cannot name.

**Lifetime.** A receipt is a trace, not memory. Rows expire 190 days after `ts`: six
calendar months are at most 184 days, so every receipt is kept for at least six months.
Whole monthly parts are dropped, so a row can outlive the 190 days by the rest of its
month.

## Reading the table

`run.reliance` serves one run's items in the namespaces its caller names
([the op that reads a run](#the-op-that-reads-a-run)), and `run.revision_runs` serves
one item's revisions with the reads of each
([the op that reads an item's revisions](#the-op-that-reads-an-items-revisions)); every
other question is answered with SQL. Bound every statement by time: an item that is read often has many rows, and a
run's rows sit in every namespace it read.

Which revision of an item a run saw:

```sql
SELECT ts, operation, version, content_sha256
FROM loom.read_receipts
WHERE org = {org:String} AND namespace = {namespace:String}
  AND kind = 'memory' AND item_key = {key:String}
  AND run_id = {run:String} AND ts >= {since:DateTime}
ORDER BY ts
```

For a document, filter `kind = 'document'` with the source URI as `item_key`, and select
`version AS revision, doc_version, chunk_idx`.

A session capture that counts [user corrections](../features/memory/user-corrections.md)
reads the memory keys its run was served, newest first (`keys_served_to_run`): the start
pack, prompt recall and file context the session's reads were labelled with. The plugin's
file-context lookups (`memory.for_file`) send the session's run in `X-Loom-Run-Id`, so
the rows they print are filed under that run. The statement
filters on `run_id` alone, which `run_id_bloom_idx` serves; an `OR session_id` would read
the namespace's receipts of the whole month. For a correction of a memory the corrections
call was shown but the session was not served, one more statement asks whether the session
or its run read that key (`keys_read_in_session`). Both return key names only, which never leave the
server.

A [copy rule](copy-rules.md#candidates) whose conditions hold `served_to` reads the table
when it is evaluated: the receipts of kind `memory` in the rule's source namespace, by
key and content hash, inside the rule's window. It counts distinct readers, where a
reader is `lowerUTF8(if(user_id = '-', actor, user_id))`, the expression every count of
readers uses. A receipt with no content hash is not counted. While
`read_receipts_enabled` is off such a rule is refused when its conditions are saved and
when it is previewed or run, and its unattended run is recorded `refused`,
`usage_unavailable`: stored receipts alone would undercount.

A [knowledge report](knowledge-reports.md#the-search-a-report-names) that names a search
and its hits reads the table once, as it is filed (`recorded` in
`server/memory/app/read_receipts.py`, `request_items` in
`server/memory/store/read_receipts.py`). One statement asks which of the hits, at most
20 `(kind, item_key)` pairs, have a receipt of the last day in the report's namespace
under the reference's `request_id` and, as `actor`, the subject of the token that files
the report. Each pair with the day is a range of the sort key, so the statement reads
the receipts of those items in that day and no others; `LIMIT 1 BY kind, item_key`
answers one row a pair. The report marks the pairs found. The match has limits the
report states by serving the mark as a hint:

- It compares no version: a receipt holds the version of the row the answer's text came
  from ([the version and the hash](#the-version-and-the-hash)), which can differ from the
  one the search served.
- A receipt is written after the answer, so a report filed before the receipt lands
  finds none, and the report is not matched again.
- A request id is the caller's to choose, so the match also holds the token's subject:
  another caller's receipts under the same id match nothing. Two reads one caller made
  under one request id are not told apart.
- A hit of another namespace has its receipt in that namespace, which the statement does
  not read.
- A passage hit is recorded under its parent row's key, so a passage sent by its own key
  is not marked.
- A search that read a mirrored source writes no receipt, so none of its hits is marked.
- With authentication off every caller has the empty subject, so a receipt any caller
  left under the request id marks the hit.
- With `read_receipts_enabled` off the statement does not run and nothing is marked.

Which runs were served a revision, by its hash:

```sql
SELECT run_id, min(ts) AS first_read, uniqExact(request_id) AS requests
FROM loom.read_receipts
WHERE org = {org:String} AND namespace = {namespace:String}
  AND kind = 'memory' AND item_key = {key:String}
  AND (content_sha256 = {sha256:String}
       OR (content_sha256 = '' AND version IN {versions:Array(UInt64)}))
  AND ts >= {since:DateTime}
  AND run_id != '-'
GROUP BY run_id
ORDER BY first_read
```

The hash finds only the receipts that carry it. A read of the same stored row whose
receipt has no hash (see [the version and the hash](#the-version-and-the-hash)) is found
by its version: pass the versions, other than 0, that the item's receipts with this hash
name. A row labelled high-sensitivity at every read has no hash in any receipt, so keep
only the version branch for it (an empty `sha256` would match every receipt without a
hash). A redacted row keeps its version, so a receipt without a hash stamped after the
redaction names the row with its text removed. The answer is a lower bound: a read that
left no receipt is not in it.

How many requests an item was served to, and to how many readers:

```sql
SELECT uniqExact(request_id) AS requests,
       uniqExact(lowerUTF8(if(user_id = '-', actor, user_id))) AS readers
FROM loom.read_receipts
WHERE org = {org:String} AND namespace = {namespace:String}
  AND kind = 'memory' AND item_key = {key:String}
  AND ts >= {since:DateTime}
  AND consumer NOT IN ('loom-ui', 'loom-assistant', 'loom-cli-inspect')
```

A count of served reads leaves out the three inspecting consumers: a person who opens an
item looks at it and is not served it. A row with no consumer counts: its request named
none, or a build without the column wrote it ([rolling upgrades](#rolling-upgrades)).
The filter is as reliable as the name it reads ([the consumer](#the-consumer)). The
server's own counts take both fragments from `server/memory/store/receipt_reads.py`:
`READER`, who read as one value (the user the read ran as, else the token's subject, in
lower case), and `SERVED`, which binds the inspecting consumers from their one list
(`INSPECTOR_CONSUMERS` in `server/observability/consumer.py`). `run.revision_runs`
counts with both, and so does the `pin` section of `curator.status`, which counts the
readers and sessions of each memory key's recall reads of the last 7 days
([curator status](curator.md#pin)). `run.reliance` does not filter on the consumer: it lists what was read
under a run's label, whichever client read.

`namespace.worklist` reads the table once a call, for the keys of the memory rows it
lists and for nothing else
([what each number on an item proves](../features/namespaces-and-sharing.md#what-each-number-on-an-item-proves)).
For each key it counts the distinct run labels of the key's served receipts over the
answer's window, exactly, and joins the newest 50 of them to the run rows of the same
namespace for their grades (`runs_behind_keys`). It leaves out what `run.revision_runs`
leaves out of its `runs`: a receipt under no run, a receipt under an MCP session's own
run, and a receipt of an inspecting consumer (`SERVED`). The bound of 50 keeps the run
rows one call reads to 50 a listed key, where an uncapped join would read most of a
namespace's run rows on every call; the answer says when a key has more runs than were
examined. A run label whose row is in another namespace is counted and never looked up
there. Each key is one range of the table's sort key in the window's monthly parts, so
the rows read grow with the receipts of the listed keys and not with the table. A
statement of the read is refused past 2 seconds (`RUNS_MAX_SECONDS`), inside the
operation's latency budget: the list then answers with `runs_evidence: unavailable`
and no run number. While `read_receipts_enabled` is off the read is not made and the
answer says the run numbers were not recorded.

What a run read:

```sql
SELECT namespace, kind, item_key, content_sha256,
       arraySort(groupUniqArray(version)) AS versions, min(ts) AS first_read
FROM loom.read_receipts
WHERE org = {org:String} AND run_id = {run:String}
  AND ts >= {since:DateTime} AND ts < {until:DateTime}
GROUP BY namespace, kind, item_key, content_sha256,
         if(content_sha256 = '', version, 0)
ORDER BY first_read
```

The session's reads filed under either id while a run opened over MCP was open: the
receipts under the run's own id and under its session's run, from the run's start to
its close. `ts` is a whole second, so the window is whole seconds at both ends: a
session read made in the second the run opened in, before it opened, or in the second
it closed in, after it closed, is in the answer.

```sql
WITH run AS (
    SELECT extract(JSONExtractString(metadata, 'session_run'),
                   '^mcp-[0-9a-f]{40}$') AS session_run,
           toStartOfSecond(started_at) AS opened,
           ifNull(completed_at, now64(3)) AS closed
    FROM loom.agent_runs FINAL
    WHERE org = {org:String} AND namespace = {namespace:String} AND run_id = {run:String}
)
SELECT namespace, kind, item_key, content_sha256,
       arraySort(groupUniqArray(version)) AS versions, min(ts) AS first_read
FROM loom.read_receipts
WHERE org = {org:String}
  AND run_id IN ({run:String}, (SELECT session_run FROM run))
  AND ts >= (SELECT opened FROM run) AND ts <= (SELECT closed FROM run)
GROUP BY namespace, kind, item_key, content_sha256,
         if(content_sha256 = '', version, 0)
ORDER BY first_read
```

`extract` applies the form rule, so a row that holds another value under `session_run`
adds nothing. For a run whose row names no session run, the statement returns the reads
filed under the run's own id: those that named it in `run_id` and, over HTTP, those sent
with it in `X-Loom-Run-Id`.

`run.reliance` reads the session's run by the same form rule and the same window, in
the namespaces its caller names ([the op that reads a run](#the-op-that-reads-a-run)).
The two differ on the run's own id: this statement bounds it by the window too, which
keeps it to the parts of the run's months, and the op reads it with no time bound. For
a run whose reads under its own id fall inside its window, the op lists the items this
statement returns for the namespace.

The answer is the session's reads filed under either id, which is not always what the
run read. A session read filed under neither is not in it: one filed under `-`, or
under another run it names (the rule on MCP reads below lists the calls). Five cases
have no statement:

- **Two runs open at once in one session** name the same session run, so each answer
  holds the other's reads.
- **A run opened again after it closed** keeps its first start: a begin sent again
  after `run.complete` clears the close and leaves `started_at` as it was, so the answer
  also holds the session's reads made while the run was closed.
- **A client that reconnects under a new `Mcp-Session-Id`** reads under an id the run's
  row does not name, so its reads after the reconnect are not in the answer.
- **A begin sent again from another MCP session** replaces the stored id with that
  session's, so the first session's reads leave the answer.
- **A run opened over HTTP whose agent reads over MCP** has those reads under the
  session's run, and its row names no session run, so nothing ties them to the run. The
  coding-agent plugins work this way: a hook calls `run.begin`, the model calls the MCP
  tools.

When writing a statement over the table:

- **Count revisions, not rows.** `request_id` is the caller's when the caller sends one,
  so it is not unique, and a request sent again writes its rows again. One content can
  be recorded under several versions (the row's, its search document's, 0), so group on
  the hash where there is one and on the version where there is none, as the two
  statements above do.
- **Never ask for `run_id = '-'` alone.** It is every read made outside a run. A
  statement that filters on a run prunes by month and org and then tests the bloom
  filter on what is left.
- **Over MCP, a receipted read has the session's run, with exceptions.** The
  session's run labels an op whose input has a `run_id` field (`run.*` and `code.*`
  apart) and, by name, each receipted op whose input has none: `search.query`,
  `knowledge.search`, `knowledge.get`, `memory.get_by_id`, `memory.for_file`,
  `procedure.match` and `skill.get` (`_LABELLED_READS` in
  `server/transport/mcp_runs.py`). The op ledger row of
  a call names the run its receipts name, and no run where they name `-`: both read
  the run from the op's input, so a `run_id` named on an op whose input has no such
  field, as on the reads listed by name, names no run on either. Three kinds of call
  are filed otherwise: a read that names a `run_id` its input has a field for, under
  that run; a call of the assistant toolset, under the answer it serves; and a call
  in a session that has no run, under `-`. A session has no run when its calls send
  no `Mcp-Session-Id` and when its token has no default namespace (`session_label`);
  a `run.begin` in such a session records no `session_run`. In a session that has a
  run, a call of a labelled op joins it exactly when the read scope gate resolves the
  call's read scope: the run's caller (`Caller.of_call`) and the gate read the same
  keys, those the op's input declares, so a `user_id`, `session_id` or `read_scope`
  named on an op whose input has no such field changes neither. A read the gate
  serves under a scope it cannot complete joins no run, and its receipt names none
  ([a read scope that does not resolve](#a-read-scope-that-does-not-resolve)). For up to
  a minute after a web process failed
  to begin the session's run, the session's reads that reach that process are filed
  under `-` too (`run_id_for`). A `run.begin` in that minute still records the
  session's run: the id is the same on every process, and the reads after the minute,
  or on another process, carry it. A run opened with `run.begin` is read through its
  own id and the session's run its row names, as the statement above and `run.reliance`
  do.
- **The query behind a read** is not in a receipt. The exposure row of the same
  `request_id` in `loom.memory_exposures` carries the query's digest and the keys
  returned.

### The op that reads a run

`run.reliance` reads the receipts of one run in the namespace its caller names, after
the run's row in `loom.agent_runs`: a namespace that holds no run with the id answers
`found: false` and reads no receipt. The call may name other namespaces, whose receipts
of the run the same statement reads. [What a run read](../features/runs.md#what-a-run-read)
gives the answer's states and limits.

```sql
SELECT namespace, kind, item_key, max(ts) AS last_served,
       arraySlice(arrayReverseSort(
                      p -> (p.2 != 0 AND kind = 'memory' AND namespace = {ns:String}
                                AND p.2 = transform(item_key, {reported:Array(String)},
                                                    {named:Array(UInt64)}, toUInt64(0)),
                            p.2, NOT p.3, p.1),
                      groupUniqArray((content_sha256, version, as_of_ns != 0))),
                  1, {pairs:UInt32}) AS seen
FROM loom.read_receipts
WHERE org = {org:String} AND namespace IN {nss:Array(String)}
  AND (namespace = {ns:String}
       OR (ts >= toStartOfSecond({opened:DateTime64(3)}) AND ts <= {closed:DateTime64(3)}))
  AND run_id = {rid:String}
GROUP BY namespace, kind, item_key
ORDER BY (kind = 'memory' AND namespace = {ns:String}
          AND has({reported:Array(String)}, item_key)) DESC,
         last_served DESC, namespace, kind, item_key
LIMIT {lim:UInt32}
```

`{ns}` is the run's namespace and `{nss}` holds it and the others the call named.
`{reported}` holds the report's keys and `{named}` the version each one names, 0 for a
key that names none.

The report is read from the run's row: `memories_used` with `used_versions`, the version
the client named beside each key (`reported_entries` in
`server/tasks/domain/reliance.py`). The row stores no versions or one for each key; a
row whose two lists have different lengths is read as one that names no version. A
reported key reads `reported_and_served` only when the version it names is among the
versions of a revision this statement returned for the item, so the state is derived
from the record and never from the report alone. The answer carries the named version
as `reported_version`, and no content hash.

- **The named namespaces are checked before anything is read.** The handler passes the
  run's namespace and every name to `readable_namespaces`, the check a document search
  that names namespaces runs: each name is gated as a viewer's read of its own, a
  restricted namespace included, and the first the caller may not read refuses the call.
  The check runs before the run's row is read, so a refusal does not depend on whether
  the run exists, and the statement binds only the names that passed.
- **Another namespace is read inside the run's window.** A receipt of the run's own
  namespace under the run's own id has no time bound (below). A receipt of any other
  namespace counts only when stamped from `toStartOfSecond(started_at)` to the run's
  close, or to now while the run is open. A run label is a client's value, so in a
  namespace that does not hold the run's row the same label can be another client's
  run: the window keeps the list to what the label read there while this run was open.
- **One row an item.** The statement groups by `namespace`, `kind` and `item_key` and
  collects the item's distinct `(content_sha256, version)` pairs, each with whether
  the read carried a time field, so its bound counts
  items and never cuts inside one, and two namespaces that hold one key are two items.
  The revisions are then grouped as the rule above says: on the hash where there is
  one, on the version where there is none.
- **The reported keys sort first**, then the items served most recently. A report names
  memories of the run's own namespace, so only an item of that namespace sorts as
  reported: another namespace's item with a reported key takes no reported place. A
  report holds at most 500 keys and the answer 500 recorded items over every named
  namespace together, so a cut answer still holds every reported item's receipts: a
  report reads as not recorded only when the run has no receipt of the item.
- **The pairs are sorted before they are cut.** An item keeps its 32 highest pairs by
  version. A reported item of the run's namespace keeps the pairs of the version its
  report names first, then the highest: a run served one key at more than 32 pairs
  whose report names an older one still reads `reported_and_served`, where a cut by
  version alone would answer that the run was not served it. An aggregate that stops
  at the first pairs it meets can keep a different set from one run of the statement
  to the next, and can drop the newest revision. A version read both as a current read
  and about a past time is two entries or more, and its current reads sort first
  whatever hash each entry recorded: a cut between them keeps a current read, so a
  version the run read as it stood is never listed as `past_time`.
- **No time bound on the run's own id**, although a statement written by hand should
  carry one. A run's labels can be older than its row: a header names any id, and
  `run.begin` can take that id later. A lower bound from the run's start would answer
  "not recorded" for a record that exists, and an upper bound at its close would drop
  the reads a resumed session labels after the close. The read takes the
  `(org, namespace)` prefix of the key and then tests the bloom filter on every granule
  of the namespace, so its cost grows with the receipts the namespace keeps, not with
  the deployment's. Each other namespace the call names is one more range of the key.
  The window is on the key's last column, so it skips a granule only where the key
  shows that every receipt in it is outside the window; the filter is tested on the
  rest, and the window is applied to the rows the filter keeps. The statement reads and groups every receipt under the label before
  its `LIMIT`, so its cost also grows with the receipts that carry the run's id.
- **The session's run, inside the run's window.** For a run whose row names a session's
  run (`session_run_of`), the same statement also reads the receipts under that id
  stamped from `toStartOfSecond(started_at)` to the run's close, or to now while the run
  is open: the window of the statement in [reading the table](#reading-the-table). The
  session's run is on every read of the session, so without the window a run would list
  the session's whole history. The condition replaces `run_id = {rid}` with
  `run_id IN (<the run>, <the session's run>)` and the window on the second id alone:
  one statement, so an item read under both ids is one row that holds the pairs of
  both, and the `IN` is what the bloom filter prunes by. The window bounds what is
  grouped, not what is read: it is under `OR` with the run's own id, which has no bound,
  so neither the month partition nor the sort key can use `ts`. The statement reads
  every granule of the namespace that holds a receipt of the session's run, whenever it
  was stamped. A run whose row names no session run is read by the one-id statement.
- **The session's run never widens the read.** A stored `session_run` can be a client's
  ([the receipt row](#the-receipt-row)), so it is read under the organization and the
  namespaces the caller named and was authorized on, as the run's own id is. At most it
  lists another session's reads of those namespaces' items, which a run id on a read
  already allows.
- **What the read costs.** Measured on a local ClickHouse, warm, for one run of 20 items
  with two threads: in a namespace of 4 million receipts the filter test takes 3 to 7 ms
  and the statement 36 to 55 ms; in one of 16 million, 14 to 38 ms and 49 to 111 ms. At
  that rate, 0.9 to 2.4 ms a million receipts, the filter test alone takes the op's
  300 ms budget at 125 to 340 million receipts in the namespaces one call reads. A
  `budget.violated` event for `run.reliance` is the sign that the run's namespace, alone
  or with the others a call names, holds that many receipts. A run id
  on 2 million receipts of distinct revisions makes one call use about 600 MB and take
  over a second. With the session's run the filter keeps the granules of both ids: in a
  namespace of 4 million receipts in 493 granules, 12 where the one-id statement keeps 7.
  The granules kept for the session's run are those of any time, not of the window. In a
  second namespace of that size, in three monthly parts, the two-id statement keeps 24
  of 492 granules and reads 0.19 million rows. With the session's run on 2,000 more
  receipts of distinct items, stamped in the 40 days before the run opened, it keeps 242
  of 494, in all three parts, and reads 1.96 million rows for the same 20 items. A call
  that names 100 other namespaces is still one statement: where they hold 100,000 of an
  organization's 500,000 receipts, it reads those 100,000 rows and none of a namespace
  the call did not name
  (`test_reliance_over_a_hundred_namespaces_reads_only_the_runs_receipts` in
  `tests/integration/test_run_reliance.py`).
- **No hash in the answer.** A receipt written before a row was redacted or labelled
  high-sensitivity keeps that read's hash for the receipt's lifetime, and the hash of a
  short secret names it as well as the value does. The op groups and matches on the hash
  and answers a revision by its versions; a revision the record holds by hash alone is
  answered with no version.
- **No reader in the answer.** The statement selects no reader column.
- **A failed read fails the op.** A partial list would print "not recorded" for a
  receipt that was not read. A run id on a read is client input, so the receipt read is
  the caller's to shape and runs under the caller-shaped ceilings
  (`LOOM_CH_CALLER_SHAPED_*`): one that needs more rows, time or memory answers 422. The
  refusal names what narrows the read: one run id for each run, or, for a run that names
  a session's run, the run's close and a new MCP session; and fewer namespaces first,
  when the call named others. A read past the read deadline
  (`LOOM_CH_TIMEOUT_READ_S`,
  [statement classes](clickhouse.md#statement-classes-deadlines-and-traffic-classes))
  fails the op.

### What the run was served, as it was then

Every answer of `run.reliance` carries a `coverage` block
([coverage](../features/memory/past-time-reads.md#coverage)) and marks each revision
`past_time` when every receipt of it has a non-zero `as_of_ns`: the run read it as
recorded at another time, so it was not necessarily the current revision when the run
read it. One more keyed statement decides whether receipts were being kept when the run
began:

```sql
SELECT 1 AS kept FROM loom.read_receipts
WHERE org = {org:String} AND namespace = {ns:String} AND ts <= {start:DateTime}
LIMIT 1
```

The table's order ends in `ts` after the item, so the stamp prunes nothing there. The
minmax index `ts_minmax_idx` skips every granule whose receipts are all newer than the
run's start, and the read stops at its first row: without the index it takes the stamp
of every receipt the namespace holds in the run's month when none is old enough. The
index is added without a mutation, so a part written before it is read without it until
a merge rewrites the part.

With no receipt stamped at or before the run's start, the coverage lists
`before_retained_history` for the receipts. An answer with no served item, or with an
item in state `not_recorded`, lists `not_recorded`, and a cut answer lists `cut`.
`complete` is true only with no gap, so a run with no receipt never reads as a run that
was served nothing.

- **One request in place of a run.** A call that names `request_id` and no `run_id`
  reads the receipts of that request in the namespace: the same statement with
  `request_id = {req:String}` for the label, no run row, no window and no other
  namespace. The bloom filter `request_id_bloom_idx` prunes it. The index is added
  without a mutation, so a part written before it is read without it until a merge
  rewrites the part.
- **`keys` reaches any item.** A call that names up to 200 item keys adds
  `item_key IN {keys:Array(String)}` to the statement, so an item a cut answer left out
  is read by its name.
- **The text is read only when asked.** With `include_content` the op keeps the first
  200 items and reads, for each revision, what the history holds of it: a memory from
  `loom.memory_versions`, a document's passages from `loom.chunks` at the ingestion the
  receipt names (`doc_version`, `chunk_idx`), a skill's body from the skill's rows at
  the revision the receipt names. A call with `include_content` names no other
  namespace.
- **A memory's versions are found by its key.** A receipt names the key and no
  identity, and `loom.memory_versions` is sorted by the identity before the key. The
  table carries a ClickHouse projection, `by_key`, that holds the key columns of each
  part sorted by `(org, namespace, memory_key, agent, user_id, session_id)`. One
  statement names the identities that hold each key from the projection, a range a
  key, and reads their versions from the table's own order, a range an identity and
  key. One more statement reads the versions at or below the ones the receipts name,
  the named ones with their text and the others without, and today's text of the items
  that changed since is one more statement by identity and key. Each statement reads
  the ranges of the run's items, whatever the namespace holds:
  `tests/integration/test_run_as_served_scale.py` holds each statement to twice the
  rows of the index granules that hold the run's items, a bound below the namespace's
  rows when the run's keys lie beside each other in key order, and checks in the query
  log that the read by key is then answered from the projection. The projection names
  identities and serves no version, so an identity it still lists for a key whose rows
  a delete removed adds nothing to the answer. ClickHouse checks the row ceiling of a
  read of a table that carries a projection as the read starts, not while it plans the
  statement: a caller-shaped read of `loom.memory_versions` past its ceiling is refused
  with the same error, on the same count of the rows it would read, after the
  statement read its first block (`tests/integration/test_past_time_sql_twin.py`).
  ClickHouse answers no read of a table from a projection while the table holds a
  patch part, in any partition. No statement leaves one on `loom.memory_versions`: the
  retention restamp writes lightweight updates only to tables whose clause reads the
  stamps, and a namespace's retention does not reach the version history under the
  Postgres authority (`retention_overrides.stamp_targets`); a ClickHouse-only
  deployment runs no restamp.
- **`match` says how the history names a memory revision**, by the first that holds:
  `hash`, a version with the content hash the read held; `version`, the version the
  receipt names, or, when the memory history holds no version there, the namespace's
  shared copy at that version (`loom.shared_versions`), since the receipt of a read of a
  shared copy carries the copy's version; `nearest_version`, the newest version at or
  below it, only when every version of the key at or below it lies under one identity
  tuple and the history never held the version named; `none` otherwise. A receipt names
  the namespace and the key and not the writer, so two writers' rows under one key are
  not told apart by a version the history does not hold, and no text is returned for
  them. The ladder lists the newest 512 versions of a key under each writer, and of its
  shared copy. Below the lowest version of a list that holds more, only `hash` answers:
  a version named there may be one the list left out, so it answers `none` and the
  coverage lists `cut` under memory, never the text of a lower version another list
  holds. A shared copy is read under the guards of a read of shared copies at a past
  time ([search and ask](../features/memory/past-time-reads.md#search-and-ask)): a copy
  demoted since is returned, marked `since: "deleted"`, and `now` gives its current
  version with no text. While an erasure that may reach the shared copies is unfinished,
  a version the history of shared copies holds answers `match: "none"` with an empty
  `now`, never the nearest version of a writer's own row under the key.
- **A served item whose receipts name no revision** (a chunk hit, or an entry whose
  notes disagree, stored with version 0 and no hash) answers one revision with
  `match: "none"` and no `versions`, counted as `not_recorded` under its kind,
  beside its `now`: an answer that returns no text of an item it lists is never
  complete.
- **The removal rules of a read by key at a past time apply**
  ([what a past-time read never returns](../features/memory/past-time-reads.md#what-a-past-time-read-never-returns)).
  A key with no head row now, a head an erasure stamped in place, a row a pending
  erasure may cover and a key past the memory retention window answer `match: "none"`
  with no `served`, as a revision the history never held does; the window alone is
  listed as a gap, `retention_window`. Their `now` is empty too, whatever a read of
  today still returns until the erasure or the window removes the row: `found: true`
  would tell such a key from one that never existed. An item none of whose revisions the
  history holds, under a key one writer holds, is judged the same way: over the key's
  versions, as a read by key of its newest version judges them, with no text read. A
  redacted version is its marker (`redacted_at`, `redaction_reason`, no `value`). A
  value that matches a refusal has `withheld: "refused"`. A key that ever held a `high`
  version has `withheld: "high"` on `served` and on `now`: `memory.get` with `version`
  reads it, checks the role and writes the sensitive-read audit row. The text of a key
  its writer deleted since is returned, marked `since: "deleted"`. A failed fence read
  refuses the call with 503.
- **A document's passages are those of the ingestion the run read.** A passage is
  returned while its ingestion is stored: a chunk an erasure stamped, a document an
  unfinished erasure may cover and a copy withheld from reads are not returned. A
  passage is returned whole, as its ingestion stores it, also when the answer showed a
  cut of it: a `memory.ask` gives the model at most
  `memory_ask_knowledge_passage_max_chars` characters of a passage. A
  document deleted since still returns the passages the run read, marked
  `since: "deleted"`; a read of the whole document is marked `whole_document`, and
  `knowledge.get` with `revision` returns its text. The title and tags are today's.
  An answer keeps 32 passages a document, those of the newest ingestions the run read:
  a revision whose passages all fall past them answers `match: "none"`, and `cut` is
  listed under documents.
- **A skill's body is the revision's**, when the revision is still readable: one a
  `delete` act removed since, or whose files no longer hash to the receipt's hash,
  returns nothing.
- **`now` stands beside it**: whether today's read serves the item, its version, and
  its value when the item changed since.
- **The read writes nothing**: no receipt, no credit and no audit row of its own.

`run.list` with `served_key` (and `served_kind`, `memory` by default) keeps the runs
that hold a receipt of the item in the namespace, at most 1,000 run ids, and carries a
`coverage` block:

```sql
SELECT run_id, max(ts) AS last_served
FROM loom.read_receipts
WHERE org = {org:String} AND namespace = {ns:String} AND kind = {kind:String}
  AND item_key = {key:String} AND run_id != '-'
GROUP BY run_id
ORDER BY last_served DESC, run_id
LIMIT {lim:UInt32}
```

It reads one range of the primary key. A receipt's stamp is a whole second, so the
runs served in one second are ordered by id, and a cut keeps the same runs on every
read.

### The op that reads an item's revisions

`run.revision_runs` reads the served receipts of one item in a window and answers its
revisions with the reads of each
([what an item's revisions were served to](../features/runs.md#what-an-items-revisions-were-served-to)).
It runs two statements over the item's range of the sort key, both with `READER` and
`SERVED` from `server/memory/store/receipt_reads.py`, and, when a listed revision was
read under a run, a third that joins the item's run labels to the run rows.

The pairs the record holds, most recently served first (`revision_pairs`):

```sql
SELECT version, content_sha256, count() AS receipts, max(ts) AS last_served
FROM loom.read_receipts
WHERE org = {org:String} AND namespace = {ns:String} AND kind = {kind:String}
  AND item_key = {key:String}
  AND ts >= {since:DateTime} AND ts < {until:DateTime}
  AND consumer NOT IN {inspectors:Array(String)}
GROUP BY version, content_sha256
ORDER BY last_served DESC, version DESC, content_sha256
LIMIT {lim:UInt32}
```

The exact counts of the revisions listed (`revision_counts`), where `{pairs}` holds the
pairs of those revisions and `{revs}` the number of the revision each pair belongs to:

```sql
SELECT rev, count() AS receipts, countIf(run_id = '-') AS unlabelled,
       uniqExactIf(run_id, run_id != '-'
                   AND NOT match(run_id, '^mcp-[0-9a-f]{40}$')) AS runs,
       uniqExactIf(run_id, match(run_id, '^mcp-[0-9a-f]{40}$')) AS session_runs,
       uniqExact(lowerUTF8(if(user_id = '-', actor, user_id))) AS readers,
       min(ts) AS first_served, max(ts) AS last_served
FROM (
    SELECT ts, run_id, user_id, actor,
           {revs:Array(UInt16)}[indexOf({pairs:Array(Tuple(UInt64, String))},
                                        (version, content_sha256))] AS rev
    FROM loom.read_receipts
    WHERE org = {org:String} AND namespace = {ns:String} AND kind = {kind:String}
      AND item_key = {key:String}
      AND ts >= {since:DateTime} AND ts < {until:DateTime}
      AND consumer NOT IN {inspectors:Array(String)}
      AND (version, content_sha256) IN {pairs:Array(Tuple(UInt64, String))}
)
GROUP BY rev
```

- **Pairs become revisions in the process.** The first statement returns at most 513
  pairs, and `entries_of` (`server/tasks/domain/revision_outcomes.py`) groups them with
  `revisions_of`, the rule `run.reliance` uses: a pair with a hash is the revision of
  that hash; a pair with a version and no hash joins the one revision that lists the
  version, is a revision of its own when none does, and is unrecorded when two or more
  do; a pair with neither is unrecorded. Past 512 pairs the oldest served are left out
  and the total is answered as unknown.
- **The counts are exact and come from the second statement.** A distinct count cannot
  be summed from the first statement's rows: one run or one reader can hold several
  pairs of one revision. The second statement maps each pair to its revision and counts
  distinct labels and readers a revision.
- **Two reads, no snapshot.** A receipt written between the two is counted by the
  second alone, so a revision's `receipts` can exceed the sum the first statement held,
  and a revision whose receipts expired or were erased between the two is left out of
  the answer. Every count of a revision's reads comes from the second statement and
  agrees with the others; `runs` and the counts that sum to it come from the third.
- **Both statements take the item's range of the key.** `(org, namespace, kind,
item_key)` is the key's prefix and `ts` its last column, so the window is a range of the
  key and the month partition prunes by it. The cost grows with the item's receipts in
  the window, not with the namespace's. For an item with 200,000 receipts in the
  window among 2.3 million of its namespace, each statement reads 200,576 rows: the
  granules that hold the item's range
  (`test_an_item_with_200k_receipts_among_two_million_reads_only_its_range` in
  `tests/integration/test_run_revision_runs.py`).
- **The session's own run is told by its form.** A label of the form `mcp-` and 40
  hexadecimal digits (`SESSION_RUN_ID_SQL` in `server/tasks/domain/session_runs.py`) is
  an MCP session's run and counts under `session_runs`; every other label that is not
  `-` counts under `runs`.

The runs of the revisions listed (`run_tally`), where `{nss}` holds the item's namespace
and the namespaces the call named and may read, and `<labelled>` is the inner condition
of the second statement with `run_id != '-' AND NOT match(run_id, '^mcp-[0-9a-f]{40}$')`:

```sql
SELECT rev, count() AS runs,
       countIf(held = 1) AS readable, countIf(held = 0) AS elsewhere,
       countIf(held > 1) AS ambiguous,
       countIf(held = 1 AND grade = 'pass') AS passed,
       countIf(held = 1 AND grade = 'fail') AS failed,
       countIf(held = 1 AND grade NOT IN ('pass', 'fail')) AS ungraded,
       countIf(held = 1 AND run_ns = {ns:String} AND names_key) AS reported,
       countIf(held = 1 AND run_ns = {ns:String} AND NOT names_key) AS retrieved_only,
       countIf(held = 1 AND run_ns != {ns:String}) AS reliance_unknown,
       arrayMap(run -> run.2, groupArraySortedIf({listed:UInt32})(
           (-toInt64(toUnixTimestamp(last_served)), run_id), held = 1)) AS listed
FROM (
    SELECT rev, run_id, max(ts) AS last_served
    FROM (
        SELECT ts, run_id,
               {revs:Array(UInt16)}[indexOf({pairs:Array(Tuple(UInt64, String))},
                                            (version, content_sha256))] AS rev
        FROM loom.read_receipts
        WHERE <labelled>
    )
    GROUP BY rev, run_id
) AS served
LEFT JOIN (
    SELECT run_id, count() AS held, any(namespace) AS run_ns, any(grade) AS grade,
           any(has(memories_used, {key:String})) AS names_key
    FROM loom.agent_runs FINAL
    WHERE org = {org:String} AND namespace IN {nss:Array(String)}
      AND run_id IN (SELECT run_id FROM loom.read_receipts WHERE <labelled>)
    GROUP BY run_id
) AS stored USING (run_id)
GROUP BY rev
```

- **One statement counts every run.** Each label of a revision joins to the run rows
  that hold it: one row is a readable run, none is a run stored elsewhere, erased or
  never opened, and rows of two or more namespaces make the label ambiguous. The counts
  that sum to `runs` come from this statement, `runs` included, so they agree with each
  other; `run_outcomes` (`server/tasks/domain/revision_outcomes.py`) reads the flags and
  the sentences from its row.
- **Run rows are read in the named namespaces only.** The handler checks each name of
  `run_namespaces` as a viewer's read (`readable_namespaces`) before any statement, and
  `{nss}` holds what the check returned. The statement names no other namespace, so a
  run stored elsewhere is one count, the same whether or not its row exists.
- **The named namespaces bound the run rows read.** `(org, namespace, run_id)` is the
  run ledger's key and the statement names no other namespace, so the read takes the
  granules that hold the named namespaces' run rows. A granule is read whole, so in
  each part the granules a range of the key starts and ends in can hold rows of other
  namespaces; named namespaces whose names sort together are one range, and each other
  one is a range of its own. For an item with 2,000 run labels and 100 named namespaces
  whose names sort together, of 2,000 run rows each, beside 2,000,000 run rows of other
  namespaces under the same labels, the statement reads 204,000 rows, the named
  namespaces' run rows and the item's receipts twice, and at most two granules more for
  each part it reads, where a read of the labels across the organization reads more
  than 2,200,000
  (`test_run_rows_over_a_hundred_namespaces_stay_in_the_stated_rows`). The read grows
  with the run rows of the namespaces named, so it runs under the caller-shaped
  ceilings and a refusal asks for fewer run namespaces or a shorter window.
- **The listed runs are read by id.** The statement returns the 50 readable labels of
  each revision that were served most recently, and `runs_by_id`
  (`server/tasks/store/runs.py`) reads their rows in the same namespaces, the ids bound
  a slice at a time. A label whose row is gone, or that a second namespace holds, by
  the time of that read is left out of the list.
- **No hash and no reader in the answer.** The statements group on the hash and count
  readers; the answer carries versions and counts.
- **A failed read fails the op**, and every statement runs under the caller-shaped
  ceilings: an item read more often than they allow in the window answers 422, which
  says to send a shorter window, and run rows past them answer 422, which says to name
  fewer run namespaces or send a shorter window. The op is refused to a narrowed token,
  since its counts cover reads other users made.

### The op that compares two revisions

`run.compare_revisions` compares two revisions of one item by the runs each was served
([comparing two revisions](../features/runs.md#comparing-two-revisions)). It runs the
first two statements above for the two revisions the call names, then one statement
(`run_comparison`) that joins their run labels to the run rows as `run_tally` does and
groups by the set of the two revisions each label was served.

- **A label is in one set.** `groupBitOr` over a label's receipts gives 1 for the
  baseline alone, 2 for the compared revision alone and 3 for both. Set 3 is
  `served_both` and reaches no side.
- **The task set is a condition of the statement.** For each of `agent`, `environment`,
  `model` and `consumer` an empty list takes every row and a listed value is compared
  exactly, so a run that recorded none matches the empty string. A label with one row
  the task set leaves out counts under `outside_task_set`.
- **Every count of a side but its cost comes from the one statement**: the grades, the
  reliance, the runs without a duration, the two `quantilesExact` of the durations
  above 0, and for each field the runs of every value (`sumMap`), of which the answer
  lists the ten most frequent. The values are counted whole, so the listed counts are
  exact and `differs` compares the two sides' sets of values.
- **Python adds what a count needs to be read.** `comparison`
  (`server/tasks/domain/revision_comparison.py`) computes the pass share, its 95% Wilson
  interval (`wilson_interval` in `server/tracker/domain/test_signal.py`, the computation
  behind the tracker's lower bound) and the sentences. The answer has no field that
  ranks the sides.
- **The cost is the tally's.** The statement reads the item's receipts in the window
  twice and the run rows of the namespaces read. For two revisions of 2,000 runs each,
  with 200,000 receipts of the item among 2.3 million of its namespace, 40,000 run rows
  in the namespace read and 200,000 in one the call did not name, it reads about
  441,000 rows and each of the two reads of the record about 201,000
  (`test_two_revisions_of_two_thousand_runs_each_are_all_counted_in_the_stated_rows` in
  `tests/integration/test_run_compare_revisions.py`).
- **A run the caller cannot read is one count.** The run rows are read in the item's
  namespace and the named ones the caller may read, so the answer is the same whether
  or not a row exists elsewhere, and it names no run.
- **A side's cost is one more statement**, made when a side holds a run (`runs_cost`).
  It reads the same run rows, keeps a side's runs that name a session, have ended and
  share no part of their window with another run row read of their namespace and
  session (two window functions over the rows of a session, in start order), and joins
  them to `loom.agent_turn_usage FINAL` on the namespace and the session, a prefix of
  that ledger's key. The runs kept never share a window, so an `ASOF` join gives each
  turn the last run that started at or before it, and the turn counts when it is at or
  before that run's end: no turn is counted under two runs. A run with no turn or with
  an unpriced turn has no row, so its cost is unknown and never 0. The statement names
  the run rows twice, once for the sessions and once for the windows. For 2,000 runs,
  each in its own session of 256 characters, with 100,000 turns of those sessions among
  1.1 million in the ledger, it reads about 112,000 rows
  (`test_cost_over_two_thousand_sessions_of_256_characters_is_read`). The read takes
  those sessions' turns of every month the ledger holds: `turn_at` is not in the
  ledger's key, so ClickHouse applies a bound on it after `FINAL`
  (`defer_partition_pruning_after_final`, on by default) and skips no part for it.
  Past the caller-shaped ceilings it answers 422, which says to send a shorter window
  or a narrower task set. This statement and the one that counts the sides each return
  `groupBitXor` of `sipHash64` of the labels of a side's runs, a value of fixed size
  that is the same in any order. `_cost` (`server/tasks/domain/revision_comparison.py`)
  takes the cost row only when the two values are equal, so a side whose runs differ
  between the two statements has an unknown cost on that call, and no turn of a run that
  entered the side between them reaches its figures.
- **Suite result sets are another plane's read.** For a memory, `sets_for_contents`
  (`server/knowledge/app/suite_results.py`) answers the result-set groups of the key
  under the two stored content hashes to an administrator of the namespace, the role
  `knowledge.suites.results` takes, and nothing to any other caller. The hashes never
  reach the answer.

## Cost

- **On the request's path**, a note is a dictionary write (a row whose stored hash is
  unset is first hashed from the value the read holds), and the reads that note a
  revision select its columns from the rows they already read: `content_sha256` in the
  main fact leg; `version`, `content_sha256` and `redacted_at` in the stack's pinned and
  recent reads; `version` and `redacted_at` in the file read; `version` in the
  governed-definition read. No read is added. While `read_receipts_enabled` is off,
  nothing is noted either.
- **After the answer**, the op queues its rows in the process's read batch
  (`server/memory/app/read_batch.py`), which the exposure ledger's rows join. One sender
  per process waits half a second and sends what each table has queued in one insert (a
  waited async insert, [batched inserts](clickhouse.md#batched-inserts)), one table after
  the other. Receipts therefore share one pooled connection with the exposure rows and send
  at most two inserts a second whatever the read rate; the batch grows with the rate
  instead. A receipt can be read about a second after its answer.
- **CPU.** An insert costs the process about two milliseconds whatever it carries, which
  is why the answers of half a second share one. Measured in one process against a local
  ClickHouse with two items an answer, receipts cost 0.5 ms of process CPU a read at 18
  reads a second and 0.2 ms at 200 reads a second.
- **A slow or failing store loses receipts, not reads.** The queue holds at most 10,000
  receipts; past that an answer's rows are dropped. The client sends an insert again once
  when its connection drops; an insert that fails after that, or times out, loses its
  batch, which is not queued again: a store that is down gets no backlog, and a batch
  that landed late is not written twice. Dropped rows and failed inserts are counted
  apart, and each is logged at most once a minute with its total since the process
  started ([checking that receipts are written](#checking-that-receipts-are-written)).
- **Storage** is about 40 to 60 bytes a row after merges with the server's default
  compression, up to about 90 where every part is LZ4-compressed. Rows a day are the
  receipted reads a day times the items an answer carries: 100 reads a second with 5
  items each write 43 million rows a day and hold about 8.2 billion rows, 330 to 490 GB
  at 40 to 60 bytes a row, over the 190 days. Whole monthly parts drop, so the table
  peaks a sixth higher, at about 221 days of rows (9.5 billion rows, 380 to 570 GB),
  just before a month's parts drop.

| Setting                 | Default | Effect                                                                                                                                                     |
| ----------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `read_receipts_enabled` | on      | Off stops new rows: at once in the process that took the change, within one refresh of the overrides in the others. Stored rows expire by the table's TTL. |

## Checking that receipts are written

```sql
SELECT operation, count() AS receipts, max(ts) AS latest
FROM loom.read_receipts
WHERE org = {org:String} AND ts >= now() - INTERVAL 10 MINUTE
GROUP BY operation
```

When reads answer and this returns nothing, the server log says why:

| Log line                                                              | Meaning                                                                                                                                                                                                                                             |
| --------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `read receipts not written: a live replica is older than migration …` | A replica of an older build still serves. The line carries the answers not recorded since the process started.                                                                                                                                      |
| `read receipts not written: no recent read of the replica list`       | The process's heartbeat has no recent read of the list of live replicas. The line carries the answers not recorded since the process started.                                                                                                       |
| `loom.read_receipts rows dropped past the queue bound`                | The store is slower than the reads. The line carries the rows dropped since the process started.                                                                                                                                                    |
| `loom.read_receipts insert failed`                                    | An insert failed. The line carries the inserts failed since the process started, the rows this insert lost and the error.                                                                                                                           |
| `read-receipt note failed`                                            | A note raised. The read answered, and that revision was not noted.                                                                                                                                                                                  |
| `read receipts of <handler> not recorded`                             | Building or queueing one answer's receipts raised. The read answered, and that answer has none. The line names the handler function of the answer it is written for, and carries the answers lost this way since the process started and the error. |

While its cause lasts, each of these is written at most once a minute in each server
process: a `not written` line (the two share the minute), the queue-bound line, the
failed-insert line and the `not recorded` line, whose minute every handler shares. Each
carries its total since the process started, so two lines of one kind subtract to the
loss between them. The `note failed` line alone is written each time. No line says that
receipts are written again: rows from the statement above are the sign.

The heartbeat's statements take a connection slot of their own beside the request pool
([the client's gates](clickhouse.md#statement-classes-deadlines-and-traffic-classes)), so
read load that fills the pool does not stop receipts. The `no recent read` line means
that no beat of the process has read the list of live replicas for three heartbeat
intervals (30 s by default). A beat writes the process's row before it reads the list,
so a failed write leaves the list unread. When the line repeats while reads answer, the
`instance heartbeat failed` log line names the error.

No line in the last few minutes and no rows: `read_receipts_enabled` is off, or the
requests run a mirror leg.

## Erasure

`loom.read_receipts` has a namespace step and a user step, both `read_receipts.delete`,
and a census row in each scope. A user erasure:

```mermaid
flowchart LR
    A["erasure recorded"] --> B["step: delete every<br/>receipt of the reader"]
    B --> C["census: count the reader's receipts stamped up to<br/>the second the erasure was recorded in"]
    R["the user's reads<br/>after that second"] -.->|"new receipts,<br/>not counted"| C
```

- A namespace erasure deletes the receipts filed under the namespace: the receipts of
  its items, whoever read them. Receipts of reads its agents made of other namespaces'
  items are filed under those namespaces and stay.
- A user erasure deletes the receipts of reads the user made: as the end user the read
  ran as (`user_id`), or as the token's subject (`actor`), under any spelling the
  directory ties to the user, all compared lower-cased (`RECEIPT_READER` in
  `server/erasure/store/predicates.py`). It fails closed when the directory cannot be
  read.
- A receipt filed under a token's subject with user `-`
  ([a read scope that does not resolve](#a-read-scope-that-does-not-resolve)) names no
  end user and holds none of a user's content, so the erasure of an end user served
  through that token neither deletes nor counts it. It leaves with the erasure of its
  namespace, with a user erasure of the token's subject, or when it expires with the
  table. A receipt that names the user is deleted.
- The user step deletes every receipt of the reader it finds. The census counts the
  reader's receipts stamped up to the second the erasure was recorded in
  (`RECEIPT_READER_UP_TO`, `recorded_scope` in `server/erasure/store/mutations.py`). A
  user who keeps reading after asking to be erased writes new receipts; those stamped
  after that second are later activity, not what the erasure was asked to delete, so
  they do not fail it. They expire with the table, or leave with the user's next
  erasure. A read the user makes later in that second is counted only when its receipt
  lands after the step; the erasure then fails once and completes when run again.
- A receipt's stamp is the clock of the replica that answered the read, and the recorded
  second is the clock of the replica that recorded the erasure; the census compares the
  two with no margin. A read answered before the erasure by a replica whose clock runs
  ahead of the recorder's can be stamped after that second, and is then treated as later
  activity: the step deletes its receipt when it has landed, and the census does not
  count one that lands after the step.
- A receipt of another reader that names a row the user wrote keeps the key, version and
  hash until the table's TTL, as the exposure ledger keeps the key. The hash still
  matches the erased text, so someone who reads the table and guesses the text can
  confirm the guess. No hash is stored for a row that was labelled high-sensitivity when
  it was read. A row labelled after a read keeps that read's hash until the TTL.
- Both steps delete with a lightweight `DELETE FROM` in every mode
  (`LIGHTWEIGHT_PURGE_TABLES` in `server/erasure/store/mutations.py`). A namespace's or a
  reader's rows sit in every monthly part, so an `ALTER TABLE … DELETE` would rewrite the
  whole table for one erasure. The rows leave every read at once; their bytes leave at
  the part's next merge, when the compaction pass applies the mask, or with the part.
- A user erasure reads `user_id` and `actor` of every receipt of the org, which no key
  or index narrows to one reader: for the step's count, for its delete when the count is
  not zero, and for the census count. The step's count and a user census's counts run
  under the DDL deadline
  ([statement deadlines](clickhouse.md#statement-classes-deadlines-and-traffic-classes)):
  `LOOM_CH_TIMEOUT_DDL_S`, 300 s by default, and the read deadline when that is 0. The
  two counts of this table cost about one to three core-minutes per billion receipts of
  the org; the delete waits up to `LOOM_ERASURE_MUTATION_WAIT_S`. When a user erasure
  fails with `BACKEND_TIMEOUT` at `read_receipts.delete` or at `verify.residue`, raise
  `LOOM_CH_TIMEOUT_DDL_S` (a restart; a deployment that set it to 0 sets a positive
  value, since the counts otherwise stop at the read deadline, `LOOM_CH_TIMEOUT_READ_S`)
  and resume the erasure
  ([abandoned sagas](../features/memory/retention-and-erasure.md#abandoned-sagas)).

A receipt is written within about half a second of its answer, and later when its
process stalls or the store is slow. One stamped up to the second a user's erasure was
recorded in that lands between the step and the census is counted: the erasure fails
with `loom.read_receipts` in its `residue` and completes when run again. One that lands
after an erasure's census is neither deleted nor counted by the erasure, in either scope
and whenever its read answered: the erasure reports `completed` with no residue. That
row holds identifiers and a hash, and stays until a re-verify run deletes it, the next
erasure of the same scope, or the table's TTL.

`loom erasure-re-verify --completed-since <ISO timestamp>` counts such rows for each
completed erasure whose census ran at or after that time, and exits 1 while any are
left. With `--resume` it deletes them through `read_receipts.delete`, the erasure's own
step, run with the bound its count has
([maintenance](../operations/maintenance.md#erasure)):

- A user erasure: the reader's receipts stamped up to the second the erasure was
  recorded in, the census's predicate (`RECEIPT_READER_UP_TO`). The spellings are those
  the directory ties to the user when the command runs: a spelling it has dropped since
  the erasure is not matched, and an account it has tied to the user since has its
  receipts stamped up to that second deleted as the user's. When the directory cannot
  be read, the command counts and deletes nothing for that erasure and exits 1. The
  count reads `user_id` and `actor` of every receipt of the org under the DDL deadline,
  once for each erasure re-verified; with `--resume`, when the count is not zero, the
  step's delete and a recount read them again. `--org` and `--id` narrow a run.
- A namespace erasure: the receipts filed under the erased namespaces and stamped before
  the second the census finished in (`RECEIPT_NS_BEFORE`). A receipt stamped in that
  second or later stays: the namespace may hold other items by then. A read answered
  while the census ran is stamped before that second; it served an item written to the
  namespace after the erasure's steps, and its receipt is deleted too.

What a run does not reach:

- Nothing schedules the command. A receipt that lands after a run is found by the next
  one.
- The ledger lists an erasure for 89 days after its request; the table keeps a row 190
  days. An erasure that a restore replayed (`loom reconcile`) records no census time and
  is not listed.
- A read that began before the erasure and answered after the bound is stamped after it,
  and its receipt stays.
- Each bound compares a receipt's stamp, the clock of the replica that answered the
  read, with the clock of the process that recorded the erasure or ran its census, with
  no margin. A receipt stamped by a clock that runs ahead can fall after the bound and
  stay; one stamped by a clock that runs behind can fall before it and be deleted.

## Rolling upgrades

An older build's erasure saga has no step for `loom.read_receipts`, so no receipt enters
the process's receipt queue while such a replica serves: an answer's receipt enters it
only when every live replica's schema is at the table's migration or later
(`every_live_replica_at` in `server/core/instances.py`). A receipt already in the
process's receipt queue stays there until the process's sender writes it. The gate also
closes while the process has no recent read of the list of live replicas: with none, it
cannot tell that no older replica serves. The process's heartbeat reads the list on a
connection slot of its own beside the request pool
([the client's gates](clickhouse.md#statement-classes-deadlines-and-traffic-classes)), so
read load that fills the pool does not close the gate. It closes when no beat has read
the list for three heartbeat intervals (30 s by default): a beat writes the process's
row before it reads the list, so a failed write leaves the list unread. Answers given
while the gate is closed get no receipt. The process logs which of the two causes closed
the gate, at most once a minute, with the answers not recorded since it started. That
line and its total are the sign
([checking that receipts are written](#checking-that-receipts-are-written)).

Before a rollback to an older build, the operator turns `read_receipts_enabled` off for
the deployment (`loom settings set read_receipts_enabled false`) and runs
`TRUNCATE TABLE loom.read_receipts SETTINGS max_table_size_to_drop = 0`, and runs it
again for what this build wrote in between: a process leaves the list of live replicas
before its shutdown drain sends the receipts still in its receipt queue. The second
truncate waits until every process of this build has exited and the send bound has
passed since the last one exited (`send_bound_s` in `server/core/rmt_carry.py`, 80 s by
default). A receipt insert is not guarded and is a waited async insert, whose rows stay
in ClickHouse's async insert queue when its query ends early, so elapsed time alone does
not settle it: the operator also confirms that on every ClickHouse replica neither
`system.processes` nor `system.asynchronous_inserts` shows an insert into the table.
Without the setting, ClickHouse refuses to truncate a table above its
`max_table_size_to_drop`, 50 GB by default. Once this build serves alone again,
`loom settings reset read_receipts_enabled` turns receipts back on
([upgrades](../operations/upgrades.md#rollback)).

The run a row names differs by build too
([rolling upgrades](rolling-upgrades.md#the-rules), rule 76). Over MCP, an older build
labels no `knowledge.get`, `memory.get_by_id`, `memory.for_file` or `procedure.match`
with the session's run, and a run opened through it names no session run. It stores a
`metadata.session_run` a client sends, lets `run.complete` overwrite the stored one,
drops the server's on a begin sent again, and its truncation marker drops the key. No
gate holds the rollout for this: a run opened through an older replica is read by its
own id alone. A build without the published reads of a skill writes no receipt for a
`skill.get` (rule 93).

An older build writes its receipts without `consumer` (rule 120). The column's default
fills the row, so it reads as naming no consumer, and a look the older build served
counts as a served read until the receipt expires or is erased. The older build never
reads the column, no gate holds the rollout, and a rollback leaves the column in place
with nothing to undo. A process of this build that writes before the column's migration
ran keeps its receipts: the insert leaves out a column the table did not have when the
process first wrote to it, and those rows read as naming no consumer too. The process
reads the table's columns once, so after the migration it still stores no consumer until
it restarts or a failed insert makes it read them again.

An older build writes no receipt for a document read under a read scope that does not
resolve, and logs each such answer (rule 159). While both builds serve, such a
read has a receipt or none by the replica that answered it, and a missing receipt means
"not recorded". The older build reads and erases the rows this build wrote as any
receipt, no gate holds the rollout, and a rollback has nothing to undo.

An older build inserts a receipt without `as_of_ns` (rule 180), so a read about a past
time it serves leaves an unmarked receipt and `past_time` reads false for it. Through an
older replica `run.reliance` ignores `include_content` and `keys`, names them in
`ignored_args` and answers with no `coverage`; it refuses `request_id` without `run_id`
with 422; and `run.list` ignores `served_key` and answers the unfiltered page.
The Python client, `loom history run` and the dashboard treat an answer without
`coverage` as not answered when they sent one of those fields; a caller of another
client checks `coverage` itself. No gate holds the rollout, and after a rollback the column stays and
reads as 0.

An older build writes no receipt for a document passage that a `context.pack`, a
`memory.stack`, a `memory.ask` or a `memory.brief` shows (rule 181). It writes the
answer's memory rows, so a run it served lists no document from those four reads, and
nothing is written for them later. Both builds read and erase the rows this build
writes: a passage row has the columns of any receipt, and the older build names none it
does not know (rule 180). No gate holds the rollout, and a rollback has
nothing to undo.

An older build's `run.reliance` reads the run's own id alone (rule 89). While both
builds serve, the answer for a run that names a session's run holds the session's reads
when this build serves the call and lacks them when an older replica does, and a
reported key the session read then reads `not_recorded`. The dashboard's line under the
list comes from the run's row, not from the answer, so it shows on either. Nothing is
stored, and no gate holds the rollout.

An older build's `run.reliance` has no `namespaces` (rule 134). Through an older
replica a call that names other namespaces is answered for the run's namespace alone,
with `namespaces` in `ignored_args` and no `namespace` on an item, and the dashboard
then says that other namespaces were not read. An older build has no
`run.revision_runs`: the call answers 404 there until every replica runs this build.

An older build also takes the caller of the session's run from every argument a call
names, where this build reads the keys the op's input declares (rule 78). Through an
older replica, a read that names a `user_id`, `session_id` or `read_scope` its op has no
field for is filed under `-` when that key resolves no read scope, a `knowledge.get`
that names the session of an `own_session` token begins a run, and the op ledger row of
a request that names a `run_id` its op has no field for names that run while its
receipts name the run bound to the request. No gate holds the rollout for this either,
and the rows an older build wrote stay as they are.

## Invariants

- A receipt's revision is one a read of that request held. It is never looked up
  afterwards and never inferred from the item's latest value or from another row under
  the same key.
- A receipt holds no content, no prompt and no query text.
- A request that runs a mirror leg writes no receipt.
- Over MCP the session's run labels every receipted op, not every call of one: an op
  whose input takes no `run_id` is in `_LABELLED_READS`, and
  [reading the table](#reading-the-table) lists the calls that are filed otherwise. A
  call has a caller for the session's run exactly when the read scope gate resolves its
  read scope from the op's input: an argument the input does not declare changes
  neither.
- An op that serves a run's receipts by `metadata.session_run` must scope them to what
  its caller may read itself: the value chooses which receipts, never whose.
  `run.reliance` is the one op that serves receipts by it: under the organization and
  the namespaces its caller named and may read, inside the run's window, for a value of
  the session-run form.
- An op that serves a run's receipts of a namespace other than the run's checks the
  caller's read of that namespace before it reads anything, and bounds those receipts
  by the run's window: a run label chooses which receipts are listed, never whose.
- A count of what an item was served to names no reader and carries no content hash,
  and is refused to a token narrowed to a user or a session.
- A receipt never fails the read it describes, and receipts hold one connection of the
  process and send at most two inserts a second, so they do not take connections from
  reads. A catch-up position is the one row a request inserts itself, and only when the
  call asks.

## Source entry points

- `server/memory/app/read_receipts.py` (`records_receipts`, the `note_*` helpers, the
  per-op item extractors, `document_item`) and `server/memory/app/read_batch.py` (the
  queue and the sender)
- `server/memory/app/context_pack.py` (`_put_knowledge`, `_put_memory_stack`),
  `server/memory/app/stack.py` (`_render`) and `server/memory/app/ask/context_blocks.py`
  (`knowledge_block`, `AskBlock`): where a packed answer names the passages it shows
- `server/memory/domain/read_receipts.py` (`Item`, `Noted`, `revision_of`, `receipts`)
- `server/memory/store/read_receipts.py` (`insert_cursor` and `cursor_watermark`, with
  `catch_up_watermark` and `note_catch_up` in `server/memory/app/read_receipts.py`: the
  catch-up positions)
- `server/memory/store/receipt_reads.py` (`READER`, `SERVED`, `served_params`: what
  every count of served reads shares; `revision_pairs`, `revision_counts`, `run_tally`: the
  statements `run.revision_runs` runs over the record; `run_comparison` and `runs_cost`:
  the runs of two revisions and what they cost, for `run.compare_revisions`; `broad_readers`: the readers of every memory key
  of a namespace, for the `pin` section of `curator.status`) and
  `server/memory/app/receipt_reads.py`, which serves them to another handler
- `server/knowledge/app/read_receipts.py` (the document ops' wrapped handlers)
- `server/transport/mcp_runs.py` (`_LABELLED_READS`, `session_label`) and
  `server/tasks/domain/session_runs.py` (`session_run_of`): the run an MCP read is filed
  under
- `server/tasks/store/runs.py` (`receipted_items`, the statement `run.reliance` runs;
  `runs_by_id`, the rows of the runs `run.revision_runs` lists)
- `server/tasks/domain/reliance.py` (`revisions_of`, `reliance`: the states)
- `server/tasks/app/revision_runs.py` (`handle_run_revision_runs`) and
  `server/tasks/domain/revision_outcomes.py` (`entries_of`, `window_of`, `run_outcomes`,
  `listed_runs`, the statements' sentences)
- `server/tasks/app/revision_compare.py` (`handle_run_compare_revisions`) and
  `server/tasks/domain/revision_comparison.py` (`named_revisions`, `comparison`,
  `suite_sets`)

## Related

- [Memory architecture: erasure saga](memory-architecture.md#erasure-saga)
- [Rolling upgrades](rolling-upgrades.md)
- [Storage layout](storage-layout.md)
- [Runs](../features/runs.md)
