# Memory architecture

The memory plane stores facts in `loom.memory`, makes them searchable through
`loom.memory_embeddings`, and derives evidence, chunks, graph rows and statistics from
them. It retires a fact only when a writer or an owner asks. This page is the inside
view. Caller behaviour is in [writing memories](../features/memory/writing.md),
[search and ask](../features/memory/search-and-ask.md) and
[extraction](../features/memory/extraction.md); the model is in
[memory](../concepts/memory.md). Table families and the ClickHouse rules every write
obeys are in [ClickHouse](clickhouse.md).

## Goals and non-goals

| Goals                                                                                          | Non-goals                                                                                                |
| ---------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| A writer reads its own point write on the next call, search included.                          | Atomic multi-row writes. `memory.bulk_set` and promotion are not transactional.                          |
| Every write is judged against its peers (merge, duplicate, conflict, refines, rejected).       | Loom deciding truth. Verdicts flag and link rows; the owner or caller resolves.                          |
| Derived work (entities, chunks, summaries, statistics) never fails or slows the primary write. | Derived rows current at every instant. They converge within a worker interval.                           |
| Every version is recoverable (`memory_versions`); every write leaves a hash receipt.           | A complete reconstruction of every overwritten value at an arbitrary transaction time.                   |
| Search explains itself: per-component scores, an abstain code, a retrieval risk.               | One ranking formula for all corpora. Modes, recipes and namespace defaults exist because corpora differ. |

## Components

```mermaid
flowchart TB
  subgraph req ["Request path"]
    H["memory/app/write.py<br/>memory.set"] --> BL[blacklist_guard.enforce_on_insert]
    H --> CF["memory/app/conflicts.py<br/>peer verdict"]
    H --> RB["memory/store/rows.py<br/>version-row builders"]
    X["memory/app/extract/handler.py, bulk_set.py<br/>set_from_messages / bulk_set"] --> P["memory/app/pipeline.py<br/>DEFAULT_PIPELINE"]
    P --> X
    S["memory/app/search/<br/>handle_memory_search"] --> L["memory/app/retrieval/<br/>fact leg + side legs"]
  end
  RB --> M[(memory)]
  RB --> E[(memory_embeddings)]
  M --> MV[(memory_versions)]
  X --> EVD[(memory_evidence<br/>memory_chunks)]
  L --> E
  subgraph wk ["Workers"]
    EW[embedding_worker]
    XQ[extraction_queue]
    EX[entity_extractor]
    UF[usage_fold]
    PR[projection_repair]
    EXP[memory_expiry_sweep]
  end
  EW --> E
  XQ --> X
  EX --> M
  UF --> M
  PR --> EVD
  EXP --> M
```

| Layer                        | Owns                                                                                                          |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `server/memory/api/`         | The wire: `memory.*` models and `Operation` declarations.                                                     |
| `server/memory/app/`         | Validation, verdicts, response shape; retrieval, extraction, the conflict resolver.                           |
| `server/memory/domain/`      | Pure rules: provenance, sensitivity, search SQL shapes, synthesis policy.                                     |
| `server/memory/store/`       | Row shapes and the SQL over `loom.memory` and `loom.memory_embeddings`.                                       |
| `server/workers/registry.py` | One `_WORKERS` row per worker; switches and cadences are in the [workers reference](../reference/workers.md). |

## `memory.set`

`_handle_memory_set` in `server/memory/app/write.py` runs the write as named
phases over one request state (`_SetWrite`); the phases from embedding on live in
`server/memory/app/set_commit.py`. `handle_memory_set` wraps it to count each
outcome (refusal, 4xx `rejected`, or `error`) and to attach value-shape advisories.

1. **Resolve the type** (`_set_resolve_type`). The namespace's type configuration may
   retype the row; the response names `retyped_from`.
2. **Fetch the live row** (`_set_fetch_existing`) and the namespace's write
   configuration.
3. **Guard the existing row** (`_guard_existing_row`). A byte-identical value is a
   restatement: the new version carries `reinforcement_count + 1`. A changed value meets
   the lock (423), then the pin (409 `PINNED_CONFLICT` unless the write pins too).
4. **Expiry** (`_set_expiry`). `ttl_seconds`, `valid_to` and type or namespace retention
   become `expires_at`.
5. **Prepare the value** (`_set_prepare_value`): canonical JSON, `content_sha256`, the
   `char_limit` check (422 `CHAR_LIMIT_EXCEEDED`), the blacklist (422 `BLACKLISTED`,
   `server/memory/app/blacklist_guard.py`), the sensitivity tier (`memory/domain/sensitivity.py`) and its
   retention. A retention window that would move a `read_only` row's expiry is refused
   (423, `refused_action` `expire`), as in `memory.bulk_set`.
6. **Proposals and preconditions.** `proposed=true` may not overwrite an established
   fact (`_refuse_proposal_over_fact`). `if_match_sha256` must match the live hash (409
   `PRECONDITION_FAILED`). `if_match_sha256='absent'` instead requires no unexpired
   row at the exact identity and key; a concrete agent is required. It uses the strong
   head already checked by the guards under the key's write lock. An expired physical
   row stays attached to the write, so its locks and pin still hold and Postgres
   admission checks that row's exact version before replacing it. Lifecycle status and
   `valid_to` do not make an exact-key-readable row absent.
   Pending proposals carry `requires_review` through revisions, rejection, deletion and
   snapshots. The storage commit checks the locked current head before activating it or
   clearing that bit. Only `memory.proposal_decide` can grant a permit for the exact
   source and destination revisions, after an independent authenticated human
   administrator supplies the hash of the content reviewed, or, in a namespace that is
   the caller's own, after the writer of a session memory (an `extracted` proposal of
   one of its sessions) supplies the hash of its own text. Linked subjects count as
   the same reviewer. Unknown proposer identity and failed alias reads refuse approval.
   The writer's keep attests nothing (no `verified_by`): it is the writer adopting what
   its own session said, where no second person is served from the namespace, so a
   second reviewer would add no check; a read that keeps only verified memories still
   leaves the row out. A writer decides no other row, and in a namespace that is not
   its own it decides nothing; an own read that fails is not own
   ([who decides a proposal](security.md#who-decides-a-proposal)).
   A session memory over a key that already holds a live fact, at the key or at a
   sibling key of it, waits beside it under its own sibling key
   (`<key>_r<six hex of its value hash>`). The siblings count because a kept one
   leaves the key it was captured over holding nothing, and the extractor names that
   key again when a later session changes the same rule. The listing names every row of
   the writer at that key (sibling keys included) that a keep would replace
   (`replaces`, `replaces_total`), and counts the other peers it would flag
   (`flagged_total`). A keep in the own namespace supersedes those rows behind the kept
   one; a peer of another writer or another key is flagged, and the kept row lands
   `conflicted`. A pinned, locked or definition row is listed with `by_edit`: the keep
   flags it, and only an edit of it replaces it. Keys that share their first 56
   characters count as one key here, so a writer's two such keys replace each other.
   Automatic grading can reject or mark a proposal ready, but never accepts one.
   The storage commit admits its rows through one function
   (`server/memory/domain/admission.py::admit`), in a fixed order: the pending-content
   permit, then the namespace's review rule
   ([the review rule](security.md#the-review-rule)), then the
   [required regression suite](regression-suites.md#every-write-of-a-memory-row). A row
   that two of them refuse answers the earlier one's refusal.
7. **Build the version row** (`_set_build_memory_row`). Over a live row,
   `build_revision_row` carries the other columns forward and resets those that describe
   the old value (`REVISION_RESETS` in `memory/store/rows.py`). `actor` comes from the
   token; a worker that sets `pipeline_actor` writes as it (the structured profile worker
   writes `worker:structured-profile`); other workers with no auth context write an empty
   actor.
   `source_class` is set by the server (`memory/domain/provenance.py`), and the body may
   only request a downgrade.
8. **Non-embedded rows stop here.** A type in `NON_SEARCHABLE_TYPES` (`episodic`,
   `profile`) or a `high`-sensitivity row gets one insert and no embedding row
   (`server/memory/domain/memory_types.py`, `is_embedded`). No embedding row means no search leg sees
   it. A `proposed=true` row is stamped `proposed` with `requires_review` before this
   insert (`_stamp_lifecycle`), as an embedded row is before its dual write, so a proposal
   of any type or sensitivity waits for review. A successful ClickHouse insert requires
   the same acknowledged hash-only audit receipt as an embedded insert. Receipt failure
   returns `BACKEND_UNAVAILABLE` after the committed row's safety follow-ups finish; the
   memory remains written. Under Postgres, the commit already includes the revision audit
   row.
9. **Embed** (`_set_embed`) the value and, when the key carries words, the key, in one
   batched call where the embedder supports it. A write that replaces a live,
   searchable value adds that value's text to the same call
   (`restates.set_retired_text`), for the restate probe in step 13.
10. **Conflict verdict** (`_set_conflict_verdict`, `memory/app/conflicts.py`
    `check_on_commit`). Peers are active rows of the same type under other keys whose
    cosine reaches the conflict threshold: the type's `dedup_threshold`, else the
    namespace's `conflict_threshold`, else the embedder calibration, else
    `LOOM_CONFLICT_THRESHOLD`. An `append_only` policy and allowlisted pairs skip the
    check. Each fact of a bulk write takes this check and its peer read on its own,
    `LOOM_BULK_CONFLICT_CHECK_CONCURRENCY` facts at a time. In order:
    - canonical-form match: `merge`, no insert (`_set_merge`);
    - pinned peer: `rejected` (409);
    - under `newest_wins`, a templated substitution of a peer (same subject and
      predicate, different object): `refines`, which retires the peer, or `conflict`
      when the peer's `valid_at` is later than the new row's or its standing is above
      the new row's ([standing](#standing-of-a-retiring-row));
    - peer at or above `LOOM_DUPLICATE_THRESHOLD` with the same content words, unless
      each side states a value the other lacks (`values_differ`): `duplicate`;
    - any other close peer: `conflict`.

    A `decision` row (`KEY_IDENTIFIED_TYPES`) is identified by its key: a close peer in
    the writer's scope (`_writer_scope`, below) answers `conflict`, pinned or not, and no
    pinned peer refuses it. A `definition` row, also key-identified, answers `clear` with
    no peer read ([conflicts and refusal](../features/memory/conflicts-and-refusal.md)).

    Under a token bounded to one user (`read_user_id`), or for a write that names its
    `user_id` under any token, the peer read is that user's rows (`_writer_scope`): a
    service writing for many users through one namespace-wide token must not fold a
    user's fact into another user's row, which the writer's `user_id`-scoped reads cannot
    see, and other users' rows must not take the read's places. Such a write also runs
    the separate pinned read a narrowed token runs, about one more namespace-wide read
    (`tests/integration/test_conflict_read_cost.py` bounds the pair at two). A write
    without a user is judged against every user's rows. Two exceptions hold across the
    whole namespace by design: a close pinned peer still rejects the write (409
    `PINNED_CONFLICT`; a decision excepted, and a restatement of the pinned value under
    a namespace-wide token), and `proposed=true` still may not land on a key that holds
    any user's established fact (409 `KEY_HOLDS_FACT`). A pin protects the namespace's
    fact from every writer, and a proposal must not retire anyone's fact. The refusal
    names no row, id or value, so the narrowed token learns only that its write was
    refused.

    No verdict on the write calls an LLM. With the conflict resolver on, the peer read
    reaches down to `LOOM_MEMORY_CONFLICT_RESOLVER_MIN_SIMILARITY` (0.60), and a write
    that has a peer in that band, or answers `conflict`, is marked for the resolver
    (see [The conflict resolver](#the-conflict-resolver)). A peer below the conflict
    threshold never flags a write.

    An undecided row ([stage and speaker](../features/memory/extraction.md#stage-and-speaker),
    `memory/domain/memory_stage.py`) disputes nothing, and a decision disputes no idea.
    Each peer statement selects the stage with its SQL twin
    (`UNDECIDED_SQL AS undecided`; under Postgres a set reads it from each peer's head, and
    from each gap row its commit absorbs),
    and the conflict and the resolver's mark read only the decided peers
    (`_disputed_verdict`). An idea is
    no rule to contradict, whoever floated it: flagging a decision against it would put
    the decision on the review queue and settle nothing, since the idea stays labelled
    either way, and a `conflicted` row refuses a later adoption. Merge, duplicate, a
    substitution's refinement and the pinned fence still read every peer, so a
    restatement folds and a pin refuses as before; a templated idea dated after the
    write is no substitution conflict. A key that only an idea holds in another session
    owes a decided write no judgement (`keys_held_elsewhere`). An undecided write's own
    `conflict` or `refines` answers `clear` and owes no judgement
    (`memory_stage.undisputed`, at `memory.set`, `memory.bulk_set` and `memory.update`,
    where a revision that keeps a text a person attested reads decided); its key retires
    no row under `newest_wins` (`same_key_victims`), the value-update pass and a
    templated batch sibling retire no row behind it, and it owes no judgement for a key
    another session holds or an earlier batch row at the floor. No dispute changes an
    idea: it stays `active` and labelled until someone decides it, unless a decided
    write retires it under `newest_wins` (a templated substitution or the same key) or
    the value-update pass retires it behind a later-dated row. A pinned row is decided.

    A capture's adoption of an idea its writer floated
    ([adoption](../features/memory/extraction.md#a-users-decision-adopts-a-stored-idea))
    is a Revise of that row through `memory.update_by_id`'s write
    (`update.revise_as_pipeline`, from `pipeline._adopt_one`), planned on the hash and
    `files` of the head it read, with `memory_stage.adopted_tags` as the row's new tags.
    It takes one rule of its own, `owed_ok`: a `clear` verdict that owes the conflict
    resolver a judgement is written, with the resolver's mark on its vector row, where
    a pipeline's other revisions are refused. The user asked for this write by stating
    the decision, so it is judged as any decided write is. Refusing it beside every
    decided peer in the resolver band would leave most decisions as a second row next to
    an idea that stays labelled, and the resolver judges the new version as any owed row,
    by the same mark build N-1 reads. A duplicate, a merge, a refinement, a `conflict` or
    a pinned contradiction still refuses it, and the capture writes the decision as a new
    fact.

11. **Dry run** returns the verdict with version 0 and writes nothing, not even an audit
    row.
12. **Dual write** (`_set_dual_write`). The `memory` row commits before its
    `build_embedding_row` row is inserted, so a refused memory write publishes no text to
    search. The embedding row carries the columns search filters
    on (type, status, tags, entities, validity, `source_class`, `verified`), so no leg
    joins back to `memory`; its `conflict_checked_at` carries the resolver's mark.
    Conflict marks then go on the peers, or `refines` supersedes them.
13. **After the write** (`_set_after_write`, `_set_post_insert`). Same-key supersession
    under `newest_wins` (`memory/app/key_supersession.py`, which never retires a
    definition's namespace-wide row; under `auto_reinforce` and `manual_review` the
    conflict resolver judges same-key rows, see below, and under `append_only` nothing is
    marked) and the hash-only audit row are awaited in one round trip. The entity-graph
    projection is scheduled beside the response (`memory/app/after_write.py`) and repaired
    by `entity_extractor` if lost. The stated relations run after the supersession and a
    revision's entity projection, whose dropped facts they close. A long value is also split
    into `memory_chunks`, fail-open, while those steps run, since neither reads what the
    other writes; a failure of those steps is raised once the chunk write has ended.
    The restate probe's reads run beside them, since they read rows of other keys only;
    the flags it finds are written after the response.

**Restatements of a replaced value** (`server/memory/app/restates.py`). A write that
replaces a live value also probes the replaced text against the rows of other keys and
flags, one-sided, the rows that still state it
([a replaced value's restatements](../features/memory/conflicts-and-refusal.md#a-replaced-values-restatements);
modules, reads and writes in [coding-session control](coding-session-control.md#restatements-of-a-replaced-value)).

**Embedding purpose.** Stored values, key axes, conversation excerpts, summaries and
chunks use document embeddings, including single-item writes and serial recovery after
a batch failure. Queries use query embeddings. Write retries cache each purpose
separately: one text can have different query and document vectors. The shared document
helper checks batch cardinality, width and finite values before a write consumes them.
An embedding provider implements both methods in the `Embedder` protocol; writes never
substitute a query vector when a document batch is malformed or unavailable.

**Embedding stubs.** `memory.set` embeds before it inserts, so an embed failure fails the
call and writes nothing. Writers that store a memory without its vector (`memory.promote` on
an embed failure, `namespace.rollback`, `memory.copy_to`, `memory.cross_promote`, a copy
rule's run, `namespace.restore`) write a stub in the same call: `embedding_dim = 0` and a
zero vector. Under the Postgres authority a restore batch its request did not publish is
queued by the delivery worker when it publishes the batch. The orphan scan of
`embedding_worker` queues a memory whose key holds no live embedding row, such as a write
that stopped before its stub, once the memory is older than
`orphan_vector_reconcile_grace_seconds`: a younger one may be a write between its memory
insert and its embedding insert, and a stub over that writer's vector would be filled
without the write's conflict mark. Among the memories created in the last
`embedding_worker_orphan_recent_seconds` the scan also queues one whose key holds live
embedding rows, none of them the memory's text under the served model (a copy over a key
that held a vector, whose stub write failed): the statement compares the head's content hash
with the hash on the served row. The scan queues a stub and retires nothing, and a `high`
row, a type that is never embedded and an empty value get none. Its walk over every memory
([repair walks](#repair-walks)) joins on the key alone, so a vector of other text under a
memory created before that window stays until the key is written again or `memory.reindex`
runs with `force`. So does every such vector when no pass reads the window
(`embedding_worker_orphan_recent_seconds` at 0) or the window is at or below the grace.
Observation rows are `episodic` and are never embedded. `embedding_worker` fills a stub at
the stub's version plus one, so a later real write still wins. The fill stores and embeds
the texts `memory.set` builds from the type, value and key of the stub's head, which the
pass reads in one keyed statement for its batch: the clipped excerpt, its vector (a
procedure's situation, not its JSON) and the key-axis vector, embedded in the provider call
of the excerpts. A shared stub and a profile section's stub are embedded by their own text,
and so is a stub whose head a lagging read misses or returns at other content; the insert
admits such a fill only while the head holds the stub's content. A filled row that holds
other text keeps it until its key is written again or `memory.reindex` runs with `force`;
one with no key-axis vector is also given it by `loom reembed --key-only`. A row that keeps
failing accrues `embed_attempts` and is marked `embed_failed_at` so it cannot stall the
batch; `memory.reindex` re-embeds it from its stored value. A key the provider refuses (a
401 outside the bearer mode, or Gemini's 400 for a bad key, from its own API or its
OpenAI-compatible endpoint) is no row's failure: after one call, the identity's rows (the
org's, with no identity header set) are held for `LOOM_INFERENCE_REFUSAL_COOLDOWN_SECONDS`
with no attempt spent, and the pass records a failed leg naming the org, with the status and
error code, never the provider's message, which can quote part of the key. A 403 stays each
row's failure, stored the same short way. Every vector leg filters `embedding_dim > 0`.

### Repair walks

The orphan scan of `embedding_worker` and the backlog read of `entity_extractor` find the
older memories by walking `loom.memory` one org at a time, in slices of `repair_slice_rows`
rows (50,000) of its sort key, one slice a pass (`server/memory/workers/repair_walk.py`).
The next org is the first above the last one in the table's order, taken only when the org
registry admits it: on a cell an org whose row is active, off a cell every org that holds
rows. An org it does not admit is passed, and so is an org whose model calls are switched
off for the entity walk; each org passed costs one read of the next org. A slice's end is
the key `repair_slice_rows` rows on, read without `FINAL`, and the repair statements name
the slice's org and key range written out column by column, which the primary index prunes
(a tuple comparison is not pruned). `loom.memory_embeddings` sorts scope and model before
the memory key, so there the index prunes to the slice's keys under each scope and model.
The embedding worker reads the slice's orphans every pass. The entity extractor queues the
slice's unentitied keys when its backlog queue is empty and moves past the slice once the
queue drains; when a key was left for another attempt (an LLM error, an unparseable reply, a
failed read), it reads the slice again instead, up to `memory_entity_extract_parse_fail_max`
reads, so one failing key cannot hold the walk. A key held by its org or namespace (over its
cost cap, switched off, not active) waits for the next walk. A read that returns a full
batch stops at its last key, and the next step starts after it.

Each worker keeps its own cursor in `loom.worker_status`: the walk's start, its org, and its
namespace and agent with the count of the agent's distinct keys it has passed, never a user
or a memory key, so the cursor holds nothing an erasure of a user would have to remove. The
process keeps the exact key it reached and goes on from it while the stored cursor is the
one it left. A process that resumes from the stored cursor (a restart, a lease move) finds
its key again as the agent's key at that count, reading the agent's keys up to it once, so
an agent larger than a few slices is not walked from its start on every restart. Keys
written into the agent before the position since then make it read some keys twice; keys
removed before it (an erasure) move it past as many keys, which the next walk reads. A
cursor it cannot read starts a new walk with a warning. When no org follows, the walk ends,
and the next starts once `repair_walk_interval_seconds` (1800) have passed since it began: a
small table is read once an interval, and a walk longer than that starts the next at once.
The gauge `loom.repair.walk_age_seconds{worker}` reports the age of the current walk, or of
the last one while the next waits.

The usage reconcile walk (`server/memory/workers/usage_reconcile.py`, under the Postgres
authority only) walks `loom.memory_usage_totals` in the same order, one org and one slice
of `usage_reconcile_slice_rows` rows (100,000) of its key `(namespace, memory_id)` a step,
as many steps a tick as the usage fold's pass budget allows, with the bounds written out
column by column. `memory_id` bounds compare as UUIDs, in the key's order, which is not
the ids' text order. Its cursor carries the walk's start and its window with the position:
`[started, since, upto, org, namespace, mid]` inside an org, `[started, since, upto, org]`
once the org is finished or passed over, and `[started, since, upto]` once the walk ended.
Nothing is stored before a new walk's first step lands, so a walk interrupted before it
starts again from the same ended walk. A text longer than the status row allows stays in
the process, as for the other walks. A new walk starts once
`usage_reconcile_interval_seconds` (a day) have passed since the last one began; what it
repairs is in [usage counters](storage-authority.md#usage-counters). A step reads about
three slices of narrow rows, so a walk reads each org's totals about three times. A tick
stops after the step that passes `memory_usage_fold_pass_time_budget_s` (120 s) and the
next starts 300 s after it ends, so a walk that does not fit in one tick is active about
120 s of every 420, about 205 ticks and 6.8 hours a day, one statement at a time on one
Postgres connection. A failed step ends the tick with the cursor where the last step left
it.

## The conflict resolver

A cosine hit says two rows are about the same thing, not whether one replaces the other.
Deciding that takes a strong model (`LOOM_CONFLICT_RESOLVER_MODEL`, `gpt-6.1-sol`, one
call per row with all its peers), and a call takes seconds, so it runs on the leader,
after the write (`memory/workers/conflict_resolver.py`, `memory/app/conflict_resolver.py`).

What the resolver keeps, whatever runs beside it
(`tests/integration/test_conflict_resolver_invariants_ch.py` checks each under concurrent
memory.set, memory.pin, memory.delete, Undo and erasure requests):

- No user write or pin is lost: every resolver write re-reads its row under the row's key
  lock and lands at the read version + 1, so a write that started after the read is newer.
  A pin (`memory.pin`) and an unpin hold the key's lock from their read to their insert,
  as an Undo and a conditional write do, so a pin racing a retirement lands after it,
  and its row and vector are both served. Like an Undo, a pin answers 409 while another
  write holds the key and, under the ClickHouse authority, 503 while the lease store
  (Keeper) does not answer; retry it. Under the Postgres authority the key's lock is the
  writer's process's alone, and every write that takes it commits only over the very head
  it read: a `memory.set` with `if_match_sha256`, and a pin that changes the value or adds
  the pin, that another write overtook starts over, and a pin that restates a pinned row
  commits over the same value and pin. The other writers that take it handle a head that
  moved as [the write path](storage-authority.md#the-write-path) says.
- Every retirement has a `memory.auto_supersede` record and can be undone.
- With the default thresholds, nothing is retired below 0.98, flagged below 0.95, or
  cleared below 0.90.
- No other user's or tenant's text reaches a prompt. A row's peers are its subject: the
  same org, namespace and `user_id`, whichever agent or session wrote them; for the
  anonymous user `-` (or a `user_id` sent empty, stored as sent), the same agent too.
- Nothing is written in an org under erasure, even one requested while a row's call is in
  flight: the erasure is read again right before each write.
- A row is judged once per written version: after a paid call the row is stamped judged,
  or the pass stops (a provider or lock outage) with the row owed.

**The queue** is `loom.memory_embeddings.conflict_checked_at`, which every write already
emits (`memory/store/conflict_resolver.py`):

| Value                 | Meaning                                                                                                                                                                        |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| NULL                  | Nothing owed: no peer at the resolver floor when written.                                                                                                                      |
| `1970-01-01 00:00:01` | Owed: a peer at the floor, a `conflict` verdict, or (outside `newest_wins`) a key another session of the same subject holds, or an earlier row of its bulk batch at the floor. |
| `1970-01-01 00:00:02` | Judged.                                                                                                                                                                        |
| `1970-01-01 00:00:00` | A judgement an older build deferred and lost: owed after 60 s.                                                                                                                 |
| any real time         | Stamped by an older build: owed again only while the row is `conflicted`.                                                                                                      |

A mark belongs to the write that set it: a revision emits a new vector row with its own.
A namespace rollback runs no conflict check: a reinstated text keeps the mark of the live
vector row it replaces when that row holds the same text, and has none otherwise.
Each pass reads `LOOM_MEMORY_CONFLICT_RESOLVER_BATCH` (40) owed rows and, when it is due,
`LOOM_MEMORY_CONFLICT_RESOLVER_RECHECK_BATCH` (8) rows already `conflicted` that no
resolver judged, so a flag the cosine check raised is judged once too. That second
read scans every `conflicted` row (no index prunes its predicate), so once it comes back
short of a full batch it is not due again for five minutes. Both reads find their namespaces
first without `FINAL`, where the mark's minmax index prunes, and run `FINAL` over those
namespaces alone. Both reads take rows in turns across (org, namespace), so one
namespace's bulk import does not hold back a row written elsewhere: the owed read takes
each namespace's newest rows first (a namespace busier than its share of the cost cap
never drains, and its latest writes are the ones reads need judged), the re-check its
oldest. A row still owed after `LOOM_MEMORY_CONFLICT_RESOLVER_MAX_OWED_AGE_DAYS` (30) days
is no longer judged; it stays as it was written. The age is its vector row's, the write
time of the revision owed. Neither reads a namespace that
`namespace.delete` soft-deleted; its rows are judged if it is registered again.

**The cluster.** A row is judged against up to `LOOM_MEMORY_CONFLICT_RESOLVER_MAX_PEERS`
(8) live peers of its `memory_type`, nearest first, at cosine
`LOOM_MEMORY_CONFLICT_RESOLVER_MIN_SIMILARITY` (0.60) or more, in its subject: the same
`user_id`, or for the anonymous user (`-` or a user_id sent empty) the same agent. Any
session counts, so a row of the same key written by another session is a peer; the row's
own identity is not. Peers join their rows by the full identity, never by key alone,
since keys repeat across sessions. The type, liveness and expiry are applied in the vector read itself, before
its limit, so closer rows of another type cannot take every place. The row's current
flags (by id) and the nearest rows of its key in other sessions are read whatever the
cutoff and the floor. The places go to the flags first, then to those same-key rows (at
most half the places, so a key held in many sessions leaves room), then to the nearest
peers: a row owed because another session holds its key is judged against that row. Both stay inside the subject, since a cosine flag can name
another user's row. An undecided peer joins only when the row flags it, and an undecided
row is judged against its flags alone (`only_flagged`), or, with none, stamped judged
without a call: a flag an older build set is still judged, and the resolver starts no
dispute that holds an undecided row. A `sensitivity='high'` row is never a peer, so its value never reaches the LLM. The label is outside the content hash, so the
judged row is re-read strongly and the cluster's labels checked again right before the
prompt is built: a row relabelled `high` since it was read is not sent.

**The call.** The prompt names each peer `p1`..`p8` with its key, its cosine, when its
statement holds (the order a retirement checks, `_assertion_order`; a date when the
writer gave the fact's date) and whether it comes from the judged row's session, another
session of its agent, or another agent; the judged row shows its own time. The rubric
asks for an update only when the judged row is the later statement, and reads a value tied
to one session's task (a task id, a deadline, a build) stated in another session as a
different entity. Values are cut to 700 characters, and the answer is a strict JSON schema:
per peer a reason, `same_entity`, `same_attribute`, a verdict (`update`, `contradiction`,
`elaboration`, `restatement`, `related`, `unrelated`) and a confidence; an entry with a
field missing or mistyped is dropped and its peer left unresolved. An answer may name a
peer as `p2`, `[p2]`, its id, or its key (`key <key>`) when no other peer shares it. The
model is `LOOM_CONFLICT_RESOLVER_MODEL`, asked at reasoning effort `low`, where the
thresholds below were measured, whatever `LOOM_LLM_OPENAI_REASONING_EFFORT` pins for other
calls; `LOOM_LLM_FALLBACK_MODEL` never answers for it, so rows stay owed while the model is
down.

**The fold** (`memory/domain/conflict_resolution.py`), precision first:

| Verdict                                                          | Confidence   | Action                                           |
| ---------------------------------------------------------------- | ------------ | ------------------------------------------------ |
| `update` or `contradiction` with a different entity or attribute | any          | nothing (the answer contradicts itself)          |
| `update` or `contradiction` from another session, for user `-`   | any          | nothing (an agent's sessions are separate tasks) |
| any                                                              | below 0.90   | nothing                                          |
| `update` or `contradiction`                                      | below 0.95   | nothing                                          |
| `update`, namespace `auto_reinforce` or `newest_wins`            | 0.98 or more | retire the peer if stated first                  |
| `update` (0.95 to 0.98, or `manual_review`), `contradiction`     | 0.95 or more | flag both rows `conflicted` for review           |
| `elaboration`, `restatement`, `related`, `unrelated`             | 0.90 or more | clear a flag between the pair                    |

The three thresholds are `LOOM_MEMORY_CONFLICT_RESOLVER_RETIRE_CONFIDENCE` (0.98),
`LOOM_MEMORY_CONFLICT_RESOLVER_FLAG_CONFIDENCE` (0.95) and
`LOOM_MEMORY_CONFLICT_RESOLVER_CLEAR_CONFIDENCE` (0.90), in that order (the settings
refuse any other): an update retires only at the first; a contradiction at the second or
above, and an update between the second and the first, go to review; below the second
neither changes anything; and a compatible verdict clears at the third. On a drained
chat-memory run, flags between 0.90 and 0.95 were right 11 times in 26. An update
between two rows whose writers both dated the fact (`valid_at`) on the same day goes to
review too: the prompt shows both as that day, and two facts from one conversation day
have no order. A peer the answer leaves out, or an answer that cannot be parsed, changes
nothing. The default `auto_reinforce` retires as `newest_wins` does: in agent use nobody
works the Review queue, so a flagged update would leave search serving the stale value,
while a retirement is recorded, undoable, and its history stays readable with
`include_superseded` and `as_of`. Under `manual_review` an update only flags, and an
`append_only` row is never judged.

**Acting.** An update says the judged row (NEW) makes the peer stale, so only the peer
retires, and only when it was asserted strictly first: each row is ordered by the
first `loom.memory_versions` version (wall-clock ns) holding its current content hash
since the last version that held another, so the order is finer than the second, a
metadata write (touch, pin, tags) does not move it, and a value that came back is
ordered from its return; an explicit `valid_at` earlier than that moves it back. Equal keys, or a peer
asserted later, flag the pair for review instead, and so does a judged row whose standing
is below the peer's ([standing](#standing-of-a-retiring-row)): the audit row's pair then
carries `reason: lower_standing_successor`. A row is always judged as itself:
a newer peer comes to its own turn from its own mark. A retirement goes through `apply_refines`: the older row is superseded behind the
newer (its `superseded_by`), one `memory.auto_supersede` record names it
(reason `conflict_resolver`, so `memory.restore` undoes it), and the triple plane follows
(`follow_row_supersessions`). A flag the newer row held against the retired one is removed
as a clear removes it, and the audit row's pair says `flag_cleared`, so the winner does
not stay on the review queue against a retired row. The follow and the record are owed
before the supersede commits: one waited-for `triples_follow_owed` projection-failure row
holds the pair and the record's entry, and is resolved once both land, so a failure or a
crash in between leaves them for the projection repair, which follows a pair, writes its
record when none exists and clears the winner's flag against the loser, only while its
loser is retired behind its winner. The repair leaves an intent under ten minutes old
(`OWED_GRACE_S`) to its writer, which records and follows the retirement itself, so
the two never write a record side by side. A point write's retirement (same-key, a
contradiction, a refine) owes its record and follow the same way: the intent goes before
the supersede and the record names it. Once the record and the follow beside the response
both landed, the process resolves it in a batched flush (every ten seconds and at
shutdown, one chunked mark per org), so the request path writes no mutation; an intent it
did not resolve (a lost answer, a crash, a failed follow) stays for the repair, which
follows the pairs, writes a record still missing and resolves it after the grace. A
resolved failure row leaves 30 days after its resolve (the table's TTL); an abandoned one stays for an operator. The acting of a judged row (its pairs, records,
follows and audit row) is shielded from cancellation, and a cancelled pass ends only once
it has finished. A flag is
`mark_peers_conflicted`; a clear removes the pair from each side's `conflict_with`, and a
row left with no flag is `active` again, on its vector row too. One hash-only
`memory.conflict_resolver` audit row per judged row that changed memory lists the pairs,
actions, verdicts and confidences, never the text.

**Invariants.**

- Both rows are re-read read-your-writes before any action, and acted on only while both
  are live, unexpired, with `valid_to` open, and still hold the content judged; the queued
  row is held to the same rule before its call. A row revised meanwhile is left to its new
  mark; every resolver write (supersede, flag, clear) lands at the read version + 1, so
  a write that started after the read, locked or not, stays newest, and a retirement it
  overtook records nothing.
- Only `auto_reinforce` and `newest_wins` retire; `manual_review` only flags, and
  `append_only` is never judged, nor is a `definition`, whose key is its identity.
- A row is retired only behind a row of equal or higher standing; a sure update from a
  lower-standing source is flagged.
- A pinned row is never retired, flagged or cleared, and is no peer (no call is paid for a
  pair no verdict may change); a lock that refuses retirement holds.
- The resolver dates an undone row from its first assertion: the version an Undo
  writes, named in its `memory.unsupersede` record, continues the row's statement. A
  version after a retirement that no Undo wrote is judged afresh, as a restatement.
- An Undo writes that record under the key's lock before it restores the row, and
  answers 503 with nothing restored when the record cannot be written. It leaves both
  rows unowed: the next pass does not judge the pair again.
  Should the winner be judged again anyway (still owed), the pair is left alone, neither
  retired nor flagged from either side, while the Undo's `memory.unsupersede` record names
  that retirement, the restored row still holds the value it had at the Undo, and both
  rows' values were stated before it. A later write of either row carries its own mark
  and is judged afresh; a writer restating a retired value makes a new statement, dated
  when it was restated. The Undo holds while its audit record does: past
  `LOOM_RETENTION_AUDIT_LOG_DAYS` the pair may be judged and retired again.
- A row is stamped judged only after its actions. A pass cut short judges it again, and
  acting twice changes nothing: a retired row is no longer live, an existing flag is left
  as it is, and a cleared flag has nothing left to clear.
- A pass judges `LOOM_MEMORY_CONFLICT_RESOLVER_CONCURRENCY` (8) rows at once. A pair is
  re-read and written under both rows' key write locks, taken in lock-name order, as a
  conditional revision holds its key from its read to its insert: a resolver write never
  lands over a revision, and when two rows judged at once both call the same peer stale,
  the second re-reads it retired and leaves it. A writer takes one key, so nothing
  deadlocks; a key held past the lock's wait leaves the row's remaining pairs, and the
  row stays owed: that write may change only metadata, or fail, and bring no new mark.
  The record and the follow of a retirement run after the locks are released. A pair
  whose two rows are both owed in one pass may be judged twice, once from each side.
- The queue reads leave out a namespace whose resolver spend has reached its share of the
  daily LLM cost cap (`observability.budget`), an org whose model calls are switched off,
  and an org with an erasure queued, running or failed and due a retry (an abandoned saga
  does not count), so their rows stay owed without taking places in a pass. The erasure
  is read again right before each write (under the pair's locks, and before each stamp):
  an org whose erasure was requested meanwhile gets no write, and its row stays owed. The
  cap is read again before each call, so at most the calls already in flight cross it.
  Each call names its org and bills its namespace (`worker.conflict_resolver`); a call
  the model-call switch holds sends nothing, and the row stays owed with no attempt.
- A provider that refuses the model or the key (401, 403, 404) stops the pass with no
  further call; the rows stay owed, and the worker warns once per change, not per pass.
  A transient failure (408, 409, 429, 5xx, a timeout, no connection) leaves the row owed,
  with no attempt counted; the same one three rows in a row is an outage, which stops the
  pass. Any other 4xx
  refuses this row's request, and asking again gets the same answer: the row is stamped
  judged and counted `errored`. An answer with nothing usable (cut at the output cap,
  `length` or `max_tokens`, or malformed), or with no verdict for some peer, is asked once
  more with twice the room, and the answer that covers more peers is kept; nothing usable
  again, the row is stamped judged and counted `errored`. A row flagged against a peer
  neither answer judged stays owed, so the flag is judged later, three times at most
  before it is stamped `errored`. A refused row is stamped when its pass ends. The same
  refusal (its kind and HTTP status) three rows of one namespace in a row with no answer
  between is the request's fault, not the rows': that namespace stops for the pass and waits
  five minutes, every row of it, the refused ones too, staying owed; the other namespaces
  go on. A refused request (a 4xx, not billed) counts no attempt; an answer with nothing
  usable was paid for and counts one, so such a row ends after three. The keys' write locks unavailable (Keeper down) stop
  the pass after that call; the rows stay owed. A pass stopped by the model, the locks or
  an outage pauses the whole worker for five minutes: the next passes would pay for the
  same answer.

**Cost.** About $0.005 per judged row on `gpt-6.1-sol`, judged once per written
version, and only rows with a peer at cosine 0.60 or more, or a flag, are judged. The
resolver may spend a quarter of the namespace's daily cost cap
(`LOOM_MEMORY_CONFLICT_RESOLVER_CAP_SHARE`, 0.25, of `daily_cost_cap_usd`, else
`LOOM_DEFAULT_DAILY_COST_CAP_USD`, $1), counted over its own calls, and never takes the
rest: [guarded callers](../features/observability/cost-and-usage.md#daily-spend-caps)
without a share of their own read the whole spend against the whole cap, so a backlog the
resolver drains never leaves them capped; and once they have spent the whole cap, the
resolver stops too. Document source sync and the assistant each also stop at their own
share. That is about 50 judged rows a day per namespace at the default cap: raise
`LOOM_DEFAULT_DAILY_COST_CAP_USD` (or the namespace's `daily_cost_cap_usd`) or
`LOOM_MEMORY_CONFLICT_RESOLVER_CAP_SHARE` for a busier one.
The share is read before each call, after the costs of the calls finished so far are
flushed, so a pass goes past it by at most the calls already in flight
(`LOOM_MEMORY_CONFLICT_RESOLVER_CONCURRENCY`). A full batch with no errors (at least one
row judged, the model and the locks available) is followed at once by the next, for up to
five minutes of a pass, instead of waiting the interval.
`LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED` resolves at load: off when `LOOM_LLM_PROVIDER` or
the provider of `LOOM_CONFLICT_RESOLVER_MODEL` is `fake`, else on; an explicit value wins.
Without the model's key (one boot warning), writes are still marked, and the judge never
takes the fake client that stands in for the key: the pass reads nothing, the worker
warns once (and logs once when the key is back), and the rows stay owed, so they are
judged once the key is set, in the environment or the dashboard.

## `memory.bulk_set` and `memory.set_from_messages`

`memory.bulk_set` (`handle_memory_bulk_set` in `memory/app/bulk_set.py`) is the
batch form of the point write:

- one existing-row lookup and hash-based duplicate detection;
- entity resolution, row building and one embedding batch;
- the same four verdicts plus intra-batch pairs (`_bulk_verdicts`, `apply_bulk_verdicts`);
- one insert per table, then links, projections and follow-row supersessions.

Versions are nanosecond stamps, so last-writer-wins holds per key inside a batch. A
blacklisted entry is skipped, not raised; pinned and locked keys come back in
`skipped_pinned` and `skipped_locked`. One hash-only `memory.bulk_set` audit row records
the write.

An entry that repeats a key's stored bytes writes a version only when it names a new
sensitivity, adds a pin or sets `ttl_seconds`; otherwise it counts in `skipped_unchanged`.
Other fields, status among them, are not compared: a replayed extraction batch must not
revive a superseded, rejected or proposed row over the write that retired it. An entry that
does change the level, the pin or the expiry writes the row as active, as `memory.set` does.

`memory.import` (`handle_memory_import` in `memory/app/memory_import.py`) writes through
`handle_memory_bulk_set`, so an imported item meets every check above. The bulk write's
live-row lookup reads the caller's session only and skips tombstones, so first the import
reads each key's newest version across the sessions of the identity inside the request's
read scope (`key_heads_across_sessions`; an `own_session` token reads only its own session).
A key whose newest version is a tombstone, or superseded, rejected or proposed, is left as
it is; a live one is `unchanged` when it holds the item's text (`sensitivity_kept` when the
entry names another sensitivity; the stored level stands) and `revised` when it holds other
text. Only a key with no version goes to the bulk write. That read and the write are not
atomic: a delete that lands between them is written over. A bulk result with no version that
no check refused, no merge took and no other key holds is the skip gate's or identity
dedup's answer for the key itself, so the entry is `unchanged`.

Each item's key is `import:` and 24 hex characters of the SHA-256 of its text (`import_key`
in `memory/domain/import_keys.py`), and each entry declares `source_class=imported`. A key
of exactly that shape (`is_import_key`) gets no `(#key)` suffix from `build_excerpt` and no
text from `key_axis_text`, whichever write stores it, so the row is embedded and lexically
indexed by its value alone; a row written before (an older build, or a write under such a
key) keeps its stored excerpt through `loom reembed` until its next write. The key is a
digest of the text, so a guessable text can be confirmed from its key wherever keys are
shown. The key axis's automatic probe of key reuse (`key_axis_auto`) leaves import keys out,
so a large import does not turn the axis off for the namespace's own keys.

The import passes three options to the bulk write. `detect_updates=False`: the value-update
linker never retires a live memory on its behalf. `conflict_check_cap` set to the number of
entries it writes: the conflict check reaches every entry whatever
`bulk_conflict_check_max_entries` says. `reinforce=False`: no restatement, merge or identity
duplicate records an `evidence` event, so a re-run reinforces nothing. Its dry run passes
`dry_run=True`, and the bulk write returns once the verdicts are in: every check has run,
and nothing is written but a blacklist pattern's hit count and the vectors it embedded,
which land in `loom.embedding_cache`, as on a `memory.set` dry run. Category links go
through `memory/store/categories.py`, the statements `memory.assign_category` runs. The
import reads the links of its keys before the write and adds only pairs never stored, so a
link the owner rescinded stays rescinded (a rescind that lands between that read and the
insert is written over, as a delete is), and the new links leave one `memory.import` audit
row of keys and category names. It sends its entries to the bulk write oldest first (by
`valid_at`, an undated one counting as now, then request order), because under `newest_wins`
the later of two statements of one attribute in a batch retires the earlier.

`memory.set_from_messages` runs a step pipeline over a `WorkflowState`
(`memory/app/pipeline.py`, `DEFAULT_PIPELINE`) and writes through the bulk path:

| Step                              | What it does                                                                                                                                                               |
| --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.fetch_namespace_categories` | Loads the namespace's tag taxonomy.                                                                                                                                        |
| `loom.fetch_existing_memories`    | Shows the extractor the nearest stored memories so it does not repeat them.                                                                                                |
| `loom.llm_extract`                | The extraction call; long transcripts are split and merged.                                                                                                                |
| `loom.drop_recall_echoes`         | Drops a fact whose value names another memory key of the namespace.                                                                                                        |
| `loom.drop_session_echoes`        | Drops facts that restate what the session's own Loom calls wrote or read.                                                                                                  |
| `loom.drop_activity_narration`    | Drops narration of tool activity with no durable outcome.                                                                                                                  |
| `loom.drop_non_durable`           | Coding sessions: drops status snapshots, housekeeping and plans.                                                                                                           |
| `loom.verify_durable`             | Coding sessions: a model pass drops a fact that is non-durable, that another fact of the capture restates or replaces, or that a stored memory already states. Fails open. |
| `loom.hash_dedup`                 | Drops facts whose canonical hash is already stored.                                                                                                                        |
| `loom.bulk_write`                 | Files bot rules to the learnings queue, then writes the rest through `memory.bulk_set`.                                                                                    |

A request may reorder or skip steps, or name steps an operator registered
(`register_step`); see the [extraction pipeline guide](../guides/extraction-pipeline.md).
The prompt names keys by subject and attribute, never by value
(`memory/domain/extraction_prompts.py`), so a later statement of the same attribute
supersedes the earlier row. A "forget this" request in the transcript retires the
matching rows (`_retire_forgotten`). A request that declares a `source_class` retires
only the rows its own session stored under that class (`_retire_own_session_rows`): its
turns are imported history, said after what the session's earlier windows stored but
before the rows other sessions stored since, and Loom deletes only what its writer asked
to delete. Such a request also extracts no message whose `msg_id` names a turn its
caller wrote and removed from the session's thread under its agent
(`_without_removed_turns`, on the request path and again on a replay, with the writer
list of the owner the payload carries): an importer queues a window before it writes the
window's turns, so a turn an undo removed reads to it as one not stored yet, and it sends
that turn again. Another writer's removed turn is not read, since msg ids are hashes of a
turn's text and the answer would confirm what that writer's turn said.

### Same key, another session

The storage identity includes the session, so a key that a later session states again is
a second live row, and the conflict check skips same-key peers. Under `newest_wins` the
newer write retires the older row, except a definition's namespace-wide row. Under
`auto_reinforce` a shared key alone is not evidence of one attribute: extraction reuses
generic keys (`assistant_recommended_3`, `user_attended`) for different items, and in a
labelled sample of 60 same-key pairs from chat-history namespaces 52 were different
facts, 7 were restatements and 1 was an update.

Those rows are judged by the conflict resolver like any other peers: under `auto_reinforce`
and `manual_review`, a point write (`conflicts.same_key_mark`) and a bulk write mark each
row whose key a live row of the same `user_id` from another session holds
(`key_supersession.keys_held_elsewhere`). The anonymous user (`-`, or a `user_id` sent
empty) is never marked so: its sessions are separate tasks, where a verdict could only
clear a flag. Under `append_only` nothing is marked, and the resolver never judges a
definition: its key is its identity ([conflicts and refusal](../features/memory/conflicts-and-refusal.md)).
The writer's own identity is never a peer: its stored row is the one the write revises.

### Standing of a retiring row

Every automatic retirement asks one more question before it writes: does the row that
would retire another stand at least as high as that row? The paths are same-key
supersession and a templated substitution under `newest_wins`, a templated pair inside
one bulk batch, the memory behind a repaired single-valued triple, the value-update pass
and the conflict resolver. Each but the last retires through a `RetirementTracker`
(`memory/app/auto_resolution.py`), whose `skip` leaves a row above its successor live as
it leaves a locked or pinned one; the resolver asks before it retires, and the batch
path before it stamps the earlier row. A write that names its row (`memory.update`,
`memory.delete`, `conflicts.resolve`, `memory.dedup_resolve`, `memory.consolidate`,
`memory.restore`) never asks, and neither does a keep in review of a session memory in
the writer's own namespace (`apply_refines(by_decision=True)`, recorded as
`kept_in_review`): the listing showed the caller every row the keep retires that its
read scope covers, so its decision names them. A token narrowed below the namespace
also retires the rows of the capture's writer outside that scope, which it was not
shown. A pin, a lock or a definition still refuses it.

- **The order** is the trust rank term's (`memory/domain/standing.py`, from
  `probation.TRUST_CLASS_SQL`): `asserted` and `observed`, then `extracted` and `derived`,
  then `imported`, then `external`, plus one unit for an attestation that binds the row's
  current content. A class the server does not stamp is below `external`. No column
  stores it.
- **A `derived` successor** counts no higher than the lowest class among the rows it was
  derived from (`memory/app/standing.py`): its `derived_from` links in
  `loom.memory_belief_sources` and the classes its own versions held in
  `loom.memory_versions`, since a consolidation writes its summary over the head of one
  merged row. A derived source is followed the same way, for at most eight derived rows and 64
  sources each. One with no recorded source counts as `derived`.
- **Fails closed.** A successor, a recorded source or a history that cannot be read
  counts lowest, so it retires nothing of a known class. The successor is the row the
  write holds, or a read-your-writes read by id, and its lineage is read the same way. A
  `derived` successor whose own version the history does not show yet (a commit not yet
  published) stands on the class it holds and the sources that are recorded.
- **What a refusal leaves** (`auto_resolution.refuse_outranked`). Nothing is retired. The
  pair is flagged through `mark_peers_conflicted`, so it is a conflict like any other:
  both rows are served, the pair is listed by `conflicts.list` inside the caller's read
  scope, and `conflicts.resolve` settles it. One `memory.auto_supersede_refused` audit
  row per 200 rows names the rows left live, the row each would have retired behind, the
  reason (`lower_standing_successor`) and the path. A row already flagged beside that
  row is not recorded again, and a refusal owes the projection repair nothing: no row
  changed but the flag.
- **A write's answer.** A `refines` verdict whose peer was left live answers `conflict`
  (`domain.conflicts.refused_refines`), from `memory.set`, `memory.update` and each
  `memory.bulk_set` entry; its `peers` are the rows left live, without the ones that
  retired. Every other refusal is settled after the verdict and leaves the answer as it
  was: a same-key refusal and a refusal of a pair inside one batch flag the new row
  once it is in, so the write still answers its own verdict and the status the row was
  written with. The flag shows on a read of either row, in `conflicts.list` and in the
  audit row.

Standing is computed at the retirement: no column, table or setting holds it.

**Which row is older.** Only the older statement of a pair ever retires, so two rows
judged from either side never retire both (`conflict_resolver._assertion_order`, read
under the pair's key locks). A row's place is when its value was first asserted: the first
version of the current run of history rows holding its `content_sha256`, in nanoseconds,
so a touch, a pin or a tag change, which keep the hash, do not move it. An explicit
`valid_at` earlier than that moves it back, since the fact held then; a later one (a fact
dated ahead) does not. A row the history does not hold yet counts from its current
version. When the order does not show the judged row as the newer statement, an update
verdict flags the pair for a person instead of retiring.

- **A late old session:** its rows carry their session date, so it doesn't bury a later
  value, whether that value is dated or undated.
- **An undated late row:** it counts from when it was asserted, so it is the later
  statement.

### What decides a served fact

Three statements hold for every read of the graph but a labeled `facts.path`, which reads
every open triple. The sections that follow are their detail, and
[what a graph read serves](../features/entity-graph.md#what-a-graph-read-serves) is the
same rule for a caller.

- **The read decides support, from row links.** A pair or a relation is served only
  while a row links it (`loom.entity_edge_rows`, `loom.entity_triple_rows`) at the value
  the row holds now and that row holds facts. Each read joins the links of the facts it
  reached to the rows they name in `loom.memory`. Nothing stored says that a fact is
  supported, so no write has to keep such a mark true.
- **A close records an end. It is not what hides a fact.** The follow of a
  supersession, a revision and the interval repair close a triple or an edge, so a read
  at a past time knows when the fact stopped. A fact no close reached is still not
  served once no live row holds it, and a fact a close ended stays ended while its row
  is live.
- **A delete, a rejection, an expiry and an ended validity write nothing to the
  graph.** They change the row, and the statements they already issue stop the row's
  facts: a fact another live row states stays, and a restore brings the row's facts
  back. Such a write schedules one thing beside its response, the settle of the
  single-valued relations the row links ([one value current](#one-value-current)),
  which states an older value again and ends nothing.

A read with `as_of` tests a fact's interval at that time and the rows as they are now:
a link says that a value of a row states a fact, not from when to when
([storage layout](storage-layout.md#entity-graph)).

### Following a retirement in the graph

When a write or the conflict resolver retires a stored row, the triple plane closes the loser's triples that the live
end of the winner's chain does not state (`triples_follow_rows`), following
`superseded_by` up to 8 links (a repair reads to the end, up to 1,024). A row's stated
triples are the ones `entity_triple_rows` links to its id and current `content_sha256`,
so a canonicalised subject ("I live in Paris" is `(user, lives_in, paris)`) closes too,
and a winner that names an old value under another relation ("... and the user visited
Paris") does not keep it, while one it says in a clause the update left unchanged stays
open ("work in London" of "I live in London and work in London" → "I live in Rome and
work in London"), and keeps a later end it stated ("I live in London until December" is
not ended now). A row written before those links existed is matched by the subject and
object its prose names.

Each successor the follow writes, one already open included, is linked to its winner as
`inferred`: an inferred link adds to what a row is read by, so a winner whose extractor
stated nothing is still matched by its text too. The link stays the row's after a
revision while the new value says the fact in the same words, and is kept until the row
is erased. A successor then goes through the
interval repair, as a write of it does: an older value of its single-valued relation
that another live row still states closes when the newer successor starts (see Which
value is newer). A triple the follow keeps for a winner (one the winner attests
without having stated it for its current value, or says in a clause the update left
unchanged; its own loser's or one another pair of the follow would close) is linked to
that winner the same way, at the winner's current value and in the insert that writes
the successors' links; a follow that keeps nothing and writes no successor inserts no
link. A follow of more than 64 pairs reads its open triples 64 pairs at a time, by the
links of those pairs' rows or by the subject and object appearing in their text: a
winner is linked to another read's triple only when its own read fetched that triple.

A write follows up to 1,024 pairs itself and records the rest, or all of them if the
follow fails, for `projection_repair` to follow; a replay dates an undated winner by its
last write. Other same-key retirements (a `newest_wins` policy, a point write's
supersession) are not followed: their losers' triples stay open, a known gap.

A facet edge (the agent's file, concept or topic) is no row's: the write links it to
no row, and no revision or retirement closes it. The reads that decide a close also
leave out a triple stored only as a facet, so a row linked to one closes nothing by it
([rolling upgrades](rolling-upgrades.md), rule 116).

A triple another live row's links still state stays open, unless a newer successor's
repair closes it (above). A row whose current value has no link its extractor stated
keeps open a triple its key is linked to (`entity_triple_memories`) while its value
still names it, when that key link counts: the value was first written before rows were
linked to triples (by the row-links migration's applied time, read from
`loom.memory_versions`, so a pin, a lock or an Undo of the same value keeps it one), or
since by a build that links only keys, the previous one still serving during a rolling
deploy. That build links the key just after it writes the row, so its key link is no
older than the value, and no row of the key links the triple. A value this build wrote
that stated nothing holds none, unless its key was linked in that same second (links
are stored to the second) or since by a row of the previous build: then the fact stays
open, it never closes early. An Undo of such a row opens again the
triples it holds by that rule. A successor written for such a row, or a link
of another of its values, does not make it a linked row.

A cycle or a longer chain leaves the loser's triples open and logs a warning, and a
write records the pair for `projection_repair`; a pair even the repair cannot read
abandons its row (status `abandoned`, with `unfollowable_chain: N pair(s)` in
`error_message`). An end that holds no facts states nothing, so the loser's triples
close with no successor, and a triple another pair's live end still states stays open.

A closed triple ends when its own row was replaced (the latest such date, if several
rows close it), never before it started; all of a write's closes are one mutation,
issued after its successors are in, so a replay of a follow that failed midway still
finds the loser's triples open. A row written while the follow runs may state a triple
it closes, and the close takes that write's triple too: every writer inserts a triple's
row links before the triple, so once the close is queued the follow reads which closed
triples a live row holds and undoes the close for those, with a second mutation matched
on the close's `invalid_at` and each triple's `valid_to` (mutations run in order, and no
row is copied). The links are a few rows a write, inserted synchronously as the client
inserts by default, so a write still waits on one async-insert flush, its triples'. The
re-check is one more read (two or three when a holding row was revised) on every follow
that closes anything. If that re-check fails, the closed triples and the close's time
are recorded (`triples_reopen`) for `projection_repair`.

### Revisions

A row revised in place (`memory.set` on a live key, `memory.bulk_set`,
`memory.update_by_id`) keeps its id but not its hash. What its extractor stated for the
current hash holds. A successor the follow wrote for the row, and a triple its extractor
stated for a value it was revised from, is read by its id, with the hash of the value it
was written or stated for (`carried`):

- **Written for the current value:** it holds; the follow judged it against that value.
- **Written or stated for an older value:** it holds only while the new value says
  nothing that value did not and still states it (`restates`). Its sentences are the old
  one's (read from `loom.memory_versions`), in order, each whole or cut to a statement
  of the triple, and no statement is dropped. A statement is a sentence naming the
  object that does not ask, cut after the clause naming the object or the first with the
  relation's words, whichever comes later; a sentence without the relation's words
  counts only whole, and a question states nothing. Clauses end at a comma or colon and
  at "and" or "but", and sentences at `.;?!`, never inside a name of the triple ("Marks
  and Spencer", "Austin, Texas"). So "I live in London, not Paris" is kept by "I live in
  London" and "I live in London, not Paris.", and closed by "I live in London, near the
  river", "I live in London and work at Acme", "Still, I live in London", "I live in
  London?", "I lived in London" and "I live in Rome and visited London".
- **When in doubt it closes:** words alone cannot tell detail from a retraction ("...,
  until May", "... Just kidding."). A closed triple comes back with the next write that
  states it; a wrongly open one never leaves.
- **Linked at the new value:** a triple the revision's reconcile judges carried gets a
  link at the row's current hash, with the writer and the kind (`inferred` or stated)
  of the link it carries. The reconcile writes it where it judges the carry, beside its
  read of what is open and before any close; its replay from the failure ledger writes
  the same rows. It links only the rows it revised: another row that carries the same
  triple is linked by its own revision. A revision that carries nothing inserts no
  link. A restore writes the same link for a triple it states again, and a
  consolidation for what the row its summary is written over still states.
- **What the extractor stated for the new value:** a single-valued relation (the
  namespace's declared cardinality first) holding another object gainsays the successor;
  another relation to the same object ("works in London") is another fact and does not.
  A triple it states again holds as stated.
- **Named facts:** a point write (`memory.set`, `memory.update`, `memory.update_by_id`)
  states the facts its caller names in `relations` (at most eight), written and linked
  as a bulk entry's are. A revision that adds detail keeps a fact by naming it; one
  naming none is judged by its words alone. As for a bulk entry, a named single-valued
  fact closes the older one it replaces and, under `newest_wins`, retires the rows
  behind it, only among rows inside the writer's read scope. Only the triples replay
  needs that scope: it runs under the scope the failed write recorded, and one recorded
  refused or incomplete is never replayed (abandoned as `refused_read_scope` or
  `incomplete_read_scope`). A write that merges into the writer's own row links its
  facts to that row; one merged into any other row links none and says so in `next`. A
  row that may not hold facts (below: `high`, expired, or past its `valid_to`) states
  none: a `high` row's content stays out of the shared graph.
- **Words:** pair texts and old values are read decoded (stored JSON escapes non-ASCII).
  Words are read in any script written with spaces, a vowel sign or virama staying in
  its word; a script written without spaces, such as Japanese, is one word per run. Any
  other mark (an emoji, a quote, a sign) counts as a word, and a curly apostrophe is the
  straight one. A comma or dot inside the triple's subject or object ("Austin, Texas",
  "St. Louis", "1,000") is the name's, never a clause or sentence break, so an unchanged
  value still states it. The templated-substitution rule behind `newest_wins` pairs two
  statements only when they share their beginning and differ in the span that ends them.
  Two statements about different subjects share their ending instead ("Basketball was
  created in the country of Soviet Union" / "Club Nouveau was created in …"), or differ
  in a span that carries the copula ("The capital of Soviet Union is Moscow" / "The
  capital of Italy is Rome"), and never pair: a looser rule would retire the update row
  itself and close its triple, and multi-hop questions would lose their chain. A shared
  ending of two words or more after a beginning that does not end in a preposition,
  copula or article is taken for a predicate's object in any language, and never pairs
  ("lives in London" / "works in London", "живёт в Москве" / "работает в Москве",
  "habite à Paris" / "travaille à Paris"): a missed update is safer than a wrong
  supersession. One shared word is the head of the object ("prefers dark mode" / "…
  light mode" pairs), and so are more after "a", "an" or "the" ("drives a red sports
  car" / "… a blue sports car" pairs). Otherwise a shared ending from a preposition on
  is a detail both keep ("I work at Acme in London" / "… at Globex in London" pairs Acme
  with Globex). After a bare name and a copula or "have" verb of a major language, the
  two spans are two attributes unless both are numbers ("Wang Xiaoming est âgé de 28
  ans" / "… est ingénieur logiciel" and "У меня есть собака" / "… кошка" never pair; "I
  live in Москва" / "… in Berlin" does). A possessive with a noun after it names an
  attribute ("Italy's capital is Rome" / "… Milan" pairs); as the last word before the
  copula it is a name ("User thinks Macy's is expensive" / "… crowded" never pairs).
- **Erased values:** an old value since erased or redacted holds nothing (another
  unredacted version with the same hash still counts). The links stay until the row is
  erased; each carries its row's `user_id`, so a user's erasure finds them after the row
  is gone.

### Rows that hold facts

One rule decides whether a row's value may hold graph facts (`GRAPH_HOLDER_SQL`): live,
not deleted, not expired, its `valid_to` not passed, and not `high`; a proposal is not
live, so its `relations` are never graphed. The follow's live end, the check for a live
row still stating a fact, a revision, an Undo and a replay all read it; a point write
checks the same rule on the row it just wrote.

A row link (`loom.entity_triple_rows`) says that one value of one row states one triple:
it names the org, the namespace, the row, the row's writer, the hash of the value and the
triple. A triple a live row holds has a link at the row's current value: the write that
states it, the revision that carries it, the follow that keeps it for a winner, the
restore that states it again and the consolidation that writes its summary over the row
each write one. Links are only added: one at a value the row was revised from stays, and
the row's erasure deletes them all. A value written without such a link (by a build one
release behind, which links only what a write states, or by a write whose link insert
failed) is judged by the link at the value it was revised from, as under Revisions
([rolling upgrades](rolling-upgrades.md), rule 116). A facet edge is the exception: no
row is linked to it.

`loom.derived_facts` is retracted by the read under the same rule. The search's aggregate
(`fetch_derived_aggregate`) keeps an operand only while the row at its
`(agent, user_id, session_id, memory_key)` holds facts, so a delete or any other
retirement takes the row's operands out of the count, the sum and the item list with no
write to the table, and a restore brings them back. The test reads `loom.memory` at the
keys of the operands the aggregate matched, never the namespace, and a failed read drops
the aggregate. Under the Postgres memory authority it reads the published copy of the
row. An operand row carries no hash of the value it was written for, so the operands of
a value a live row was revised from still count.

Edges fence on a weaker rule (`HOLDS_VALUE_SQL`) that counts a proposal, so a proposal's
co-occurrence edges are written when it is proposed. Its triples are not, and accepting
it (`memory.proposal_decide`) writes none: they are graphed once a later write states
them. A rejection, by `memory.proposal_decide` or `memory.reject` (of any row), only
flips the status: it ends none of the row's edges or triples.

A read decides which co-occurrence pairs a walk follows; it waits for no close. An
unlabeled `facts.traverse` and a `facts.path` over pairs keep a pair only while a row
links it (`loom.entity_edge_rows`) at the value the row holds now and that row is an
edge holder (`EDGE_HOLDER_SQL`: live, not deleted, not expired, its `valid_to` not
passed). One fragment (`server/memory/store/graph_support.py`) holds the test. A hop or
a path frontier reads its pairs from `loom.entity_edges`, then makes two reads beside
them, each once in the statement, and keeps of each parent the first `top_k_per_hop`
pairs in rank order that have a holder. The first reads the links of the pairs under
test through the link table's
`by_fact` projection. `memory_id` is no key of `loom.memory`, so a link carries the sort
key of the row it names (`agent`, `user_id`, `session_id`, `memory_key`). The second
reads the rows those links name from `loom.memory` by that whole sort key, where
`memory.get` reads them, and keeps a link whose row has the link's id and holds the
link's value. The rows read are the rows the links name: they do not grow with the
sessions, agents or users that share a key name, and the test reads neither key links
nor `loom.memory_versions`. Every write that links a pair or a triple to a row sets the
key. A link with no key names no row and supports nothing. The relink worker writes
each link stored without a key again with its row's key
(`store.graph_relink.key_links`), and the keyed copy replaces the stored one at a merge.
It leaves a link whose row is gone or is stored under another user, and a pair link of a
`high` row to a pair the row does not name. The links are not read under `FINAL`, which
reads no projection, so a link supports while any stored copy carries its row's key. A
user's erasure removes key links by key name, and a pair's edge with them when no other
key name links the pair: no walk reaches that pair until a new value names it.

The two reads are made for the pairs a parent can keep, not for every pair the hop
reached. The statement ranks each parent's pairs as the hop ranks them, takes the first
`top_k_per_hop * WINDOW` of them (`graph_support.window_sql`; `WINDOW` is 4), tests
those, and keeps the first `top_k_per_hop` with a holder (`kept_sql`). That is the
answer of the test on every pair whenever a parent has no pair past its window or has
`top_k_per_hop` holders inside it. Otherwise the statement returns a row with `short`
set, counted over the parent's window and not over the rows it keeps, and the handler
makes the read again with the statement that tests every pair before the rank
(`facts._supported_rows`). A path frontier also reports whether it trimmed a parent, so
a parent with pairs past its window is short there unless one holder more than the
frontier keeps lies inside it. The second reads are counted in
`loom.memory.graph.support_rereads` by operation. They need most of a parent's strongest
pairs to belong to rows that are gone; without one, the links and rows a hop reads are
bounded by the window and not by the pairs of the entity it starts from.

So a delete, an expiry at the second it passes, a rejection, a supersession and an ended
validity stop a row's pairs with the statements those writes already issue, a pair
another live row names stays, a restored row's pairs return, and a revision's pairs are
those of its new value. The read ends and deletes nothing: an edge row keeps its
interval and its weight. With `as_of` the interval is tested at that time and the rows
now: an observation with no recorded end needs the pair supported now, and one with a
recorded end needs a row that named the pair, at any value, that is not deleted,
rejected or an unaccepted proposal. A link at no value, which the relink worker writes
for a pair a row's key names and the row does not hold, is no value of the row: another
row of the key name would stand behind a pair it never named. So a pair that only a
value written before rows were linked named is not read at a past time when that value
was replaced before the worker linked its row. A namespace is read this way once a
sweep of the relink worker that keys links has gone past it (`graph_support.applies`,
read from the furthest of the worker's newest `loom.worker_status` rows and kept per
process); before that it follows every open pair. A read of that row that fails fails the walk or the path, and the next
one reads it again: a row that could not be read never answers as before the sweep.
A pass queues a status row with its cursor, dropped if its insert fails, and the table
keeps a row for 30 days. A pass whose loop handed it no cursor reads the stored one
before it starts a sweep at zero, and fails when that read fails: a cursor that could
not be read never starts the count of sweeps again. Where no worker ran for 30 days the
row is gone: the worker starts a first sweep again, and a new process reads a namespace
as before the sweep until that sweep has gone past it. A remembered walk is dropped by
the graph write mark: the insert observer records one for an insert into `loom.memory`
of a row that holds no edge, and a revision of the value, or a revision or a touch of a
row that held no edge (`graph_write_marks.note_revision`), a restore, a rollback page,
an expiry pass and an accepted proposal record one where they write
(`graph_write_marks.note_rows`). A write over a live row that retires nothing and
changes no value records none. Under the Postgres memory authority the test reads the
published copy of the row.

A read decides which relations are served by the same fragment
(`graph_support.RELATIONS`), and waits for no close either. `facts.list`,
`facts.related` and a hop of a labeled `facts.traverse` keep a triple only while a row
links it (`loom.entity_triple_rows`) at the value the row holds now and that row holds
facts (`GRAPH_HOLDER_SQL`: an edge holder that is not `high`). So a triple a retirement
left open is not served once its row is gone, whether the follow closed it or not, and a
triple a close ended stays ended: the triple's own interval is tested beside the row,
half-open at its end. A triple stored only as facet edges has no row link and is served
on its interval. `facts.list` and `facts.related` test before they rank
(`store/fact_relations.py`). A list reads the strongest `WINDOW` pages of candidates
first; when those are short, a list filtered by a subject, an object, an entity or a
relation is read again with every triple the filter keeps tested, and a list of the
whole namespace with the strongest `SCAN` (50) pages tested, which it answers from with
`truncated` set when they hold fewer than a page. `facts.related` ranks an entity's
neighbours by every triple in the interval and tests the triples of the strongest
`WINDOW` pages of them (`related_window_sql`). A neighbour on both sides of the entity
is one neighbour, ranked by the sum of both sides: each statement sums them before its
cut. A neighbour past the tested ones has at most the sum it is ranked by, so the
answer stands while a page of the tested neighbours have
every triple supported or more supported weight than the first neighbour past them;
otherwise the read is made again with every triple of the entity tested. A labeled hop
tests each parent's window as a hop over pairs does. The test's read of the rows also gathers the keys of
the rows behind each triple, which are the `source_keys` a list returns: the holders
now, or with `as_of` the rows that stated it. With `as_of` an observation with a
recorded end needs a row that stated the triple, at any value, that is not deleted,
rejected, an unaccepted proposal or `high`, and a link of a version
`loom.memory_versions` holds as redacted counts for nothing: the redacted versions are
read there by the links' sort keys, at a past time only. Both reads are sequential
inside the replication window after the namespace's last graph write, as a walk is. A
labeled `facts.path` reads every open triple.

The other readers of the graph place the same fragment, each in a statement of
`server/memory/store/graph_reads.py` that also holds the form a namespace is read by
until `graph_support.applies` answers for it:

- Graph-mode expansion (`expansion_hop_sql`) tests the pairs of its seeds before it
  ranks their neighbours. Its scope can hold several namespaces, so its fact
  (`graph_support.SCOPED_PAIRS`) carries the namespace in the pair, in the links' key
  and in the rows' sort key: a pair is tested in the namespace that stores it, and a
  pair of a namespace the sweep has not passed is followed on its interval. The search
  drops a hub from its seeds, so the pairs tested do not grow with the namespace. A hop
  at the query's date tests a pair as a walk with `as_of` does.
- The triple match (`triple_match_sql`) returns the keys of the rows that hold a
  matched relation at their current value, which the test's read of the rows gathers.
  A relation stored only as facet edges has no row and returns no key.
- The top entities of `namespace.summary` and the hubs of `memory.outline`
  (`server/memory/app/graph_entities.py`) list three times the entities asked for
  (`limit` here) and add them up per cluster of the namespace's identity
  (`identity.per_cluster`). They rank as before, test the first `limit * WINDOW` ranked
  entities with the hop statement of a walk that keeps one pair
  a parent, and rank once more, to `limit * SCAN`, when fewer than `limit` pass. A
  candidate that hop cannot decide (`short`) has every pair tested in a second
  statement that reads those candidates alone: a row of the first is the answer for
  its entity. Each statement binds its candidates in parts that fit one form field
  (`ch_params.chunks`), one after the other. `loom.entity_degree` ranks and names no
  fact: it is not read under the test.
- The communities pass (`community_pairs_sql`) tests the strongest pairs it reads. A
  pass with no row replaces none, so where the tested read finds no pair the pass
  counts the pairs that read held (the same statement, `counted`). A read that held
  every pair of the namespace has shown that no live row names one: the pass removes
  the namespace's rows from `loom.entity_communities` with a lightweight delete
  (`retire_passes`), and the entities of its last pass leave with it. A read that
  held every pair and left none between two clusters of the namespace's identity
  (`clustered_edges`) removes them the same way. A read that was cut tested the
  strongest pairs only, so the pass removes nothing.
- `loom entity-export` (`export_pairs_sql`, `export_relations_sql`) tests every fact of
  the namespace. With `--all` it exports the stored rows and its description says so.
- `memory.backlinks` (`sharing_memories_sql`) lists the keys of the rows that hold a
  pair naming an entity of the memory. The memory's own entities are those of the
  pairs a live row under its key holds (`held_own`, which the fragment reports for
  one key whatever the cut of a pair's keys), read in the same statement. The read
  follows no entity over the hub degree the expansion drops a seed at
  (`graph_reads.HUB_DEGREE`), so the pairs it tests do not grow with the namespace.
  Each pair it reaches has an end under that degree and so no more keys than it:
  the keys of a pair are cut there, which drops none, and every key is counted
  before the listing is cut to `limit`. A pair shares the entity it was reached
  through: its first, or its second where it is a pair of the memory whose first is
  a hub.

`tests/unit/test_graph_read_inventory.py` finds every statement under `server/` that
selects from `loom.entity_triples` or `loom.entity_edges`. It fails when one neither
places the fragment nor is on its list of statements that serve no fact, each with what
it is for: the closes and repairs of the write side, the erasure and integrity counts,
and a ranking whose names another statement tests.

A delete of row links is the mutation `ALTER TABLE … DELETE` on both link tables: the
drop of the pairs a row stopped naming (`server/memory/store/edge_row_links.py`) and an
erasure (`server/erasure/store/steps_graph.py`). The mutation writes each part that
holds a matching link again without it and builds that part's `by_fact` projection from
the links left, so a read by fact answers no deleted link on any supported ClickHouse
release. Loom sends no lightweight `DELETE FROM` to a table that carries a projection
(`tests/unit/test_clickhouse_mutation_inventory.py`). A lightweight delete keeps the
link in its part behind a mask. ClickHouse 26.4 to 26.7 build the projection of a
masked part with the masked links in it, and a later delete that matches only masked
links of a part does not write the part again; 26.8 to 26.11 leave them out. The
mutation reads what the lightweight delete reads under the table's
`lightweight_mutation_projection_mode = 'rebuild'`, every column of each part that
holds a matching link: on one part of 1,000,000 links, either statement read 1,000,000
rows to delete the 4,500 links of 100 rows. A link that a lightweight delete removed on
ClickHouse 26.4 to 26.7 stays in the projection until its part is written again: by a
merge, by a delete that matches a stored link of the part, or by
`OPTIMIZE TABLE loom.entity_edge_rows FINAL`.

A `high` row holds the edges of the entities on the row and nothing else of the graph.
Its value is never mined: `memory.set` and `memory.bulk_set` project only the edges of
the entities a `high` row's writer declared, and the edge rules (`edge_holder_sql`) count
a high row as an edge's holder only while it names every entity of the edge, while mined
edges fence on `HOLDS_VALUE_SQL`, which never counts it. A row made `high` (by
`memory.set`, `memory.bulk_set`, a by-id update or `loom sensitivity-sweep`), or a high
row re-set naming fewer entities, drops its links to any other pair (a write, after its
response, with one intent for the whole write), and those edges end, when that write
landed, unless another row names them; a failed drop is left to `projection_repair`. The
drop deletes its links with one statement per parameter batch of rows, not of links: it
names each row's values and the entities the row keeps (a row with more values than one parameter carries takes one statement per slice of them, each with its entities), because a delete is a mutation
that rewrites every part holding a matching link together with the part's `by_fact`
projection. The drop, and its replay, reads the row as it is then: a row no longer
`high` is skipped (a later plain write's links are its own), and one still `high` keeps
only the edges of the entities on it, whatever later write (a pin, a lock, a relabel)
kept it high. A write of the row that lands during the drop keeps its links and edges:
after its DELETE the drop reads the rows again, writes back the links a row still holds
and undoes the ends its own close stamped on their edges, so a stated end or a weight
stays. The DELETE reaches the values the drop read and no later value; of a write of
one of those values that lands between the drop's last read of the row and the DELETE,
it also takes a link to a pair the row named at neither of the drop's reads. The
restore writes those back with the others: a row still `high` that holds one of
those values gets the link of every pair of the entities on it that is inside neither
of the DELETE's two entity lists for the row, and such a pair's edge is open through the
write that named it. A write that lands after the DELETE was sent is not reached by it.
A write in that window that leaves the row plain with the same value gets back the links
the drop read, and no other: the entities on a plain row may be the entity worker's tags,
of which its writer linked no pair, so a link that write made to a pair the row did not
link when the drop read its links stays deleted until the row's next write. A failed restore
is recorded as `entity_edges_restore`, which `projection_repair` replays against the rows
as they are then; the record holds the DELETE's two entity lists for each row, so the
replay writes back the links the restore would have, and a record without them writes
back only links the drop read; a row
made `high` again since gets its links back and its drop runs
again. A close recorded
for a high row names no value: its repair ends each of the row's values with an open
edge that the row no longer holds, and keeps the edges between entities the row names.
It reads only values with a pair that can close (no other live row holds it), 20 pages
of 100 a pass, its own queued closes read as applied, and ends each page's pairs with
one close, each pair at the earliest end of the values linking it. Every value it reads
closes, so a pass that runs out leaves the failure active and the next pass reads what
is left. Its triples close as for a row that holds none.

A revision (`memory.set`, `memory.bulk_set`, `memory.update_by_id`) of a row that
existed before the write closes the facts its row held that no row holds any longer, and
an Undo of reversible retirement opens again those the restored row's current value
holds by the same rule (another row's claim keeps a fact from closing, but never reopens
one); either, when it fails, is recorded for `projection_repair` as `triples_reconcile`.
A tombstone closes none of its row's facts, so the only facts a reversible restore opens again
are ones another row's revision or retirement closed while the row was gone.

A dropped fact still valid later ("until Dec 1") ends now, and so does one a retired row
stated until later, or it ends when a winner dated ahead starts, as an open one closes
(a later end the follow's close gave stays).

Its edge ends with its triples, at their latest end, unless a live row still holds
another fact valid now between the same two entities, or a live row's current value
names both: `entity_edge_rows` links each pair to the row and the `content_sha256` of
the value that named it, so the revised or retired rows count too, and a revision whose
new value still names both keeps its edge. No row text is read: a row whose entities
came from extraction or resolution ("NYC" is `new york city`) keeps it as well. A row
whose current value has no edge link keeps the edge while its key is linked to the pair
(`entity_edge_memories`) and that link counts, by the same rule as triples. A row naming
the pair while the close runs lands its links before its edges, and the close checks
again after its UPDATE and opens the pair again when one is found: the UPDATE stamps the
rows it ends with the close's own id (`closed_by`), and only those open again, so an
edge row alike in every other column that ended before stays ended. The close also ends
an edge row that landed after its read when no row holds the pair, at
`greatest(end, valid_from)`. The edge keeps no `invalid_at`: a walk at an earlier time
still finds it.

A revision writes its new value's edges before that close: `memory.set` waits for its
entity projection when it revises a row (a first write projects beside the response).
Those edges come from the new value alone, not the row's stored `entities`, which
describe the value it replaced.
Either way it projects only while its row still holds that value: if a revision or
retirement lands while it runs, whose close may run before these edges exist, it ends
the edges it wrote that no live row names, at the moment the row stopped holding that
value (read from `loom.memory_versions`: a tombstone's stamp, else a retirement's
`invalid_at` when it differs from the one the value was held with, back-dated or not,
else the next write), not when the cleanup runs. When that cleanup fails, the row, value
and that moment are recorded (`entity_edges_close`) for `projection_repair`.
`memory.bulk_set` does the same for the rows it revised that wrote an edge, with one
read for all of them, and `memory.update_by_id` and `memory.update` project a changed
value's edges the same way (a failure is recorded for `projection_repair` as
`entity_edges`). The follow reads the retired rows' facts again after its plan, so a
replay of a follow whose close landed still ends the rest.

### One value current

When a revision, or a retirement the follow closes, leaves a single-valued relation of
the row with no value valid now (a value a close ended later counts only while an open
value starts by that end: Paris holds until the move to Berlin it was closed for), the
newest value a live row still holds and a close ended is stated again from the
relation's last close, as an Undo states it and through the Undo's own check of the rows
found holding it, each value's newest eight (a row revised or retired meanwhile is left
to that change), but labelled `row-fallback`: triple and edge markers, then the interval
repair, so a newer value written meanwhile wins. Its id is derived from the closes it
answers, so a replay finds the markers. When the repair of a fallback's or an Undo's
markers fails, the failure records their id and the closes it had made, as a write's
failed repair does; the replay finishes those closes and their edges first (or repairs
the markers still open, when none was made), then reconciles as before.

London undone over Paris and then revised or retired away leaves Paris current from then
on, and its earlier interval stays as history. A value that ended on its own stays
ended.

A value is current only while a live row holds it. A delete and a rejection close none
of the row's facts, so the value stays open and counts for nothing: the relation is
read as having no value, and the newest value a live row still holds is stated again as
above. The interval repair of those markers leaves out the open values no live row
holds, which are newer and would close them as they start, so it ends nothing of the
retired row's. An insert into `loom.memory` that carries a deleted, rejected or `high`
row schedules this beside the response, for the single-valued relations the row links
(read by `memory_id`, the link table's sort key: a row with no link costs that one
read). It runs in the process that writes the row to ClickHouse under either memory
authority, one at a time a namespace, each for every row retired since the one before
began. A superseded row is left to the follow. A write that makes a row `high` through
`memory.set`, `memory.update`, `memory.bulk_set` or the sensitivity sweep also closes
the facts no other live row holds and keeps one value current itself. A row that
expired by time is settled by the expiry sweep's write. The settle has no record and no
repair pass: a process that dies before it runs leaves the relation empty, never the
retired value, until the next write that touches the relation
([failure and recovery](failure-and-recovery.md#consistency-boundaries)).

A write that may make a row a holder again and states nothing (a restore, a rollback
page, an accepted proposal, an expiry pass, a touch or a write that keeps the value of a
row that was expired, ended or `high`) runs the interval repair for the open values of
the single-valued relations the row links that a live row holds: the value stated again
while the row held none is the older, and ends when the row's value starts. One value
stays current. Such a write can land while a retirement's settle runs, so each looks
after it wrote: the settle reads again, once its markers are in, which of the values it
left out a live row holds by then, and one that is held takes part in the repair and
ends the markers; the write's repair is scheduled once its row is in ClickHouse, which
under the Postgres authority is after its publication and not at its commit, and reads
the markers that landed before it. A publication its lease leaves to the delivery
worker is not waited for: both values stay current until the next write of the
relation.

### Undo

A retirement writes no operator edge: its lineage is the row's `superseded_by` and its
record, so the Undo leaves the namespace's `memory.link` edges as they are. Undo makes the restored value current in the graph: every fact the restored row holds,
open or closed, gets a new observation (a `row-restore` marker) seen from the restore's
instant on, to the microsecond (a closed interval before it stays as history, and every
later repair reads the fact as stated then), as does its edge when the graph has one, so
both planes show the restored value current. A marker starts at the restore, or, for a
closed fact whose latest row starts later, at that start ("I live in Rome. Moving to
Berlin on Dec 1." is undone with Rome current until Dec 1 and Berlin from then); a fact
still open is another row's, so its start is not taken. The markers are a microsecond
apart, in the order of their facts' latest stored rows, as one write stores its triples:
a row that said "I lived in Rome. I now live in Berlin." is undone with Berlin current.
A marker keeps the end its fact's latest row stated when that end is still to come
("London until December" is undone until December, not for ever); when that row's end
was set by a supersession close (it stamps `invalid_at`), the fact stated none, so the
marker has none, even when an older row stated one.

These observations state nothing new: one carries `co_occur` 0 only when a single
weighted row of its fact (or edge), not stamped `invalid_at`, spans the marker's whole
interval (starting by the marker's start and ending no earlier than its end, or open
when the marker is), so Undoing back and forth adds no weight; and 1 otherwise (the
usual Undo of a closed value), so the graph's readers still count it after a shorter row
ends. Rows that only together span the marker do not count: at worst one weight too
many, never a fact lost. A marker the interval repair closes as it starts is never
current, so it weighs 0 too: another marker of the same Undo (same subject, same
single-valued relation) starts no later and is newer than the value's newest row, the
marker or its fact's newest open row by start day. Rome's total stays the same however
often that row is undone.

A close is an `ALTER UPDATE`, so the retirement's closes may still be pending when the
Undo weighs its facts: it reads with `apply_mutations_on_fly`, which applies them (their
expressions are deterministic), rather than waiting on `system.mutations`. ClickHouse
refuses that read for the whole table while any pending mutation on it has a subquery.
This build's erasure, `memory.clear`, and triple and edge closes bind their values, so such
a mutation comes from elsewhere, such as an older build's erasure during an upgrade. The
Undo then writes nothing to the graph: the memory row is restored at once,
the refusal is recorded as a `triples_reconcile` failure dated at the restore, and
`projection_repair` replays it once that mutation has landed and the read works again
(until then each pass fails it again and it stays active). A follow's repair of its
successors and the repair of the values an Undo states again read the same way: the
follow's own closes are queued just before, and a value they close read as still open
would be taken for a newer one ("I live in London", undated, over Berlin from May 1),
closing the successor as it starts.

Its facts then go through the interval repair by the usual rule, as values seen at their
markers: the retirement it undoes arrived earlier, so its value closes and its row stays
live; a value asserted after the Undo, or starting on a later day, stays current. An
Undo never retires a row. A replayed Undo reuses the restore's instant from the failure,
not the replay's clock, so it keeps its place in the order: a value asserted after the
Undo, even in its second, stays current.

Each Undo has an id (`restore_id`), stored on every triple and edge marker it writes and
recorded in its failure: a marker is this Undo's when it carries that id, open or closed
since, so a replay adds none and restates each as stored, from its own start ("Berlin on
Dec 1" still closes Rome on Dec 1), while a fact held only since gets its marker after
those stored, and another Undo, even a microsecond apart, never takes them for its own.
An edge marker keeps its triple markers' end, open while any of them is, never the end
of another relation's row of the same two entities; it is written before its triple
marker, so a replay after a failed triple insert finds the edge by the id and does not
repeat it.

The failure records each restored row's `content_sha256`; a replay skips a row revised
since, whose revision reconciles its facts, so the revised value is never dated at the
Undo. A row counts as holding only while it has that hash and may still hold graph facts
(live, not deleted, not ended, not `high`): a retirement keeps the hash, and is left to
its own close too. A row revised or retired while the Undo ran may have reconciled
before the markers landed, so the Undo, and every replay of it, closes what such a row
no longer holds.

### Replay

A replay of a failed triple, edge or entity-vector write writes only for the entries
whose row still has the value the entry wrote (its id and `content_sha256`, the version
the triple links carry) and still holds it (not deleted, retired or `high`: a proposal
or a fact dated in the past still projects, as the write did), so a revision since stays
current; with none left the failure resolves with nothing to do. `memory.set` and
`memory.bulk_set` project only the edges of a `high` row's declared entities, and a
failure of that write records nothing: a failure payload never holds a `high` value, so
a high row's failed declared-edge write is not replayed.

A failed triple write records when it arrived: a replay of a failed insert inserts the
triples seen at that arrival, not at its own clock, so an older value replayed after a
newer one lands behind it instead of closing it. Some of its triples may have landed
before the insert failed, so it also records what the write resolved its names to (none
is recorded too), and the replay names them so. A failed interval repair records the
triple write for replay too; when the triples landed before the repair failed, it is
recorded as `entity_triples_repair` (a replay that inserted them and then failed to
repair records that they landed in its own failure, in the one mutation that also
records the closes it made), the replay does not insert them again, never repairs
as of the replay's own clock, and names their entities as the write resolved them (the
failure records those resolutions), not as they resolve by the replay. When the repair had issued closes before it failed, the
failure records them and the replay finishes them: it issues again a close that never
landed, closes their edges and, under `newest_wins`, retires the rows behind them.

Each recorded close names the newest value that closed its value (a write closing London
with Paris and then Madrid records Madrid). The replay first skips a closed value a
later write has stated again (open beside a row the close took, or in a row that came
after the close). Otherwise it judges every row the close took that came after it (a
restatement that landed while the close ran). When any of them is the newer, the close
is undone, as the write's own re-check would have, and the value is first repaired as of
the newest such restatement by start (an undated one starts when seen) against the
values written since, which found it closed: a newer one closes it again and, under
`newest_wins`, retires the rows behind it, as that value's own write would have. A
restatement counts, here and in the write's own re-check, only when the interval repair,
judging it as a new value against the value that closed it, finds it the newer: "back to
London" dated by its session day still beats an undated Rome written earlier that day. A
row "came after the close" when it was seen after the newest value that closed it (or
after the write's own last row of it, when that is later), so a restatement in the
write's own second counts, even one another write stored between the write's triples; or
when it is newer than that value by the key below, as one dated on a later day is. A row
seen before that value on its day cannot beat it, so it closes again.

When it had closed none, the replay repairs only the write's triples that are still open
(one a newer write closed was handled by that write's repair), dated at the write. A
replay that fails in turn records the closes it made on the same failure, for the next
one to finish.

### Which value is newer

Of two values of a single-valued relation, the newer stays current and the older closes
when the newer starts. Every triple row is placed by one key,
`(start day, seen_at, object)`: its start is its `valid_from`, or, undated, its
`seen_at`, the arrival of the write that stored it to the microsecond, plus one
microsecond per triple stated before it in that write (`last_seen`, `invalid_at`,
`valid_from` and `valid_to` stay whole seconds, the arrival's for the first two). A new
undated triple whose `valid_to` had passed when it arrived starts a second before that
end instead (`triple_start`), so a fact said to have ended never closes a value that
began on a later day than that second.

Values on different days order by day: Rome from July, imported after London was stated
undated in October, closes when London was seen, and London undated on Oct 5 closes when
Berlin from Dec 1 begins, never Berlin before it begins. On one day the later arrival is
newer, whether either is dated: a fact dated by its session's day beats an undated value
seen earlier that day, and an undated update later that day beats a dated value. Within
one write the later-stated triple is stored later, so on one start day the later-stated
value is the newer, and any other writer reads that order back; a later start day still
wins whatever the order ("I move to Berlin" next month, then an undated "I live in
Paris": Paris closes when Berlin begins).

Within one write, an undated value whose own verb is a past form of a state (`lived_in`,
`worked_at`, `was_based_in`, as the extractor copied it from the text) is older than a
dated value of its relation, whichever is stated first: it is seen a microsecond before
the earliest start of another value in the write, when that start is earlier ("user
lived_in london" and "user live_in paris" from Oct 1, written Oct 15: London closes on
Oct 1, Paris stays current). Statement order alone moves nothing, because extraction
emits facts in any order ("I live in Paris" next to "I moved to London in 2019" keeps
Paris), and only the triple's own verb counts, not its sentence ("worked at Acme before
joining Globex" leaves Globex current).

Two writers racing, even in one second, so agree on one current value: the later
arrival. A value can have several open rows, one per observation, so values compare at
their newest open row, the new value's open stored rows counted with the new one
("London from Oct 15, Paris from Oct 14, London from Oct 13" in one write leaves London
current). Every start of the older value closes, each with its own edge, when the
earliest row of the newer value that beats it starts (an edge, as a triple, never closes
before it starts). One value stays current, never neither. Only an open-ended value is
closed: one stated with its own end ("London until December") is left as it is, so it
stays current beside the newer value until that end. Two values with one start day, one
`seen_at` and two writers are left to their object text: writes whose offsets overlap
may tie.

_Why one key._ The rule it replaces compared pairs: by date, by arrival when two values
shared a start, and by arrival again when a dated and an undated value sat within two
days of each other. Pairwise rules that switch between dates and arrivals are not
transitive: A dated Oct 13 noon, B undated and C dated Oct 14, arriving C, B, A, gave A
over B, B over C and C over A, and three writers that each read all three closed all
three. A key read back from stored columns is a total order, the same for a write, an
Undo and a replay of either, so every repair closes the same values, and a replay that
reuses its write's instant sits where the write did. An Undo needs no rule of its own:
its values are seen at the restore. The price is the time of day of a dated value: two
values dated on one day order by arrival, not by the hour they state. And a session
crossing midnight UTC: London undated, seen at 00:05 on Oct 15, is newer than Paris
dated to the session's Oct 14 and arriving at 00:10, where the old two-day window
ordered them by arrival. The day decides, which keeps the order total.

The extraction also writes its inputs:

| Table                                   | Holds                                                                    |
| --------------------------------------- | ------------------------------------------------------------------------ |
| `memory_evidence`                       | The turns it read (`memory/app/evidence.py`; read by session search).    |
| `memory_chunks`, `memory_chunk_sources` | Verbatim chunks and their lineage.                                       |
| `memory_belief_sources`                 | Evidence links.                                                          |
| `session_summaries`                     | A session digest.                                                        |
| graph tables                            | Entity vectors, edges, triples and entity types (through the bulk path). |

These are projections. A failure is recorded in `loom.memory_projection_failures` and
replayed by `projection_repair`; it never reaches the caller. The entity types the reply
gave (`loom.entity_type_rows`) are the exception: a failed type write loses that write's
votes only, and an entity keeps its type while another live row gives it, so it is not
recorded or replayed; the reply names it as the `entity_types_dropped` degradation.

### Deferred and ambient extraction

| Path                                                                           | Writes first                                                            | Finished by                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| ------------------------------------------------------------------------------ | ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `set_from_messages(defer=true)`, or an agent in `LOOM_EXTRACTION_DEFER_AGENTS` | A `loom.memory_extraction_queue` row; returns `queue_id`                | `extraction_queue` claims the oldest `pending` rows and runs the inline handler: `pending → running → done`, or back to `pending` with `attempts + 1` and a backoff until `failed`; an unreachable provider spends no attempt (on a `local` provider a read timeout and a replay cut short by the pass deadline or a shutdown spend one), and a held model call makes the row `held` until the hold ends. A `running` row past `lease_until` is reclaimable. |
| `observe.record` / `observe.crystallize`                                       | Tool-trace observations as episodic rows, marked ready by `crystallize` | `observe_extract` (off by default, needs an LLM) replays each ready session through `set_from_messages`.                                                                                                                                                                                                                                                                                                                                                     |

Until a queued request is done, `memory.search` and `memory.ask` report
`pending_extraction` for the scope. `memory.extraction_status` reads the namespace's
rows, and `memory.extraction_status_mine` the caller's own by `queue_id`: the rows whose
enqueuer matches its principal, inside its read scope.
`memory.extraction_retry_mine` accepts the caller's own `failed` batches for one more
attempt, unless the org's model calls are switched off. It submits an asynchronous
in-place update of the exact versions read; status eventually becomes `pending`.
The update preserves the payload, identity and version, so a newer worker result stays
current and a delayed command cannot restore a transcript that erasure deleted.
Both operations read with sequential consistency. The canonical-hash dedup makes a
double claim harmless. With `extraction_queue` off, deferred saves stay `pending`.

## `memory.search`

Search hits expose the stored writer as `agent` when the retrieval leg read the
row identity. It remains empty when unknown. This identity survives parked pages
and lets a client conditionally delete the exact writer/version without resolving
a key across authors. Namespace and end-user admission still select readable rows
before serialization; the field grants no additional read or write access.

Graph edges, degrees and typed-triple matches are namespace aggregates without a user,
session, agent or run identity. A read bounded on one of those axes omits the aggregate
graph signals, including hub pruning and graph paths. Its fact legs retain their scoped
cosine and query-entity ranking. Namespace-wide reads use the graph aggregates.

Session digests contain whole committed source values joined by newlines. Their ordered
`derived_from` and `key_facts` reconstruct every byte of `summary_text`; raw transcript
text and model-generated additions cannot contribute. Every digest reader verifies that
proof against the authoritative heads under the digest's exact agent, user and session.
Missing, changed, unserved, expired, truncated, sensitive or unreviewed sources withhold
the digest. A pin or touch that leaves the same eligible content does not invalidate it.
Legacy digests without complete proof are withheld. Source-read failures fail closed.
A digest hit cannot open unrelated raw turns from its session. Model-generated period
lessons and contrast reflections enter proposed state for independent review.

`memory.list` excludes rejected rows from both sort orders and counts. A key lookup can
inspect a rejected row. `memory.for_file` also checks `valid_to` before adding a fact to
the edit context.

`handle_memory_search` (`server/memory/app/search/handler.py`) runs phases, one
module each. The SQL is in `server/memory/app/retrieval/` and
`server/memory/domain/search_sql.py`.

Entity-summary seeds keep the filter's order, followed by query handles and known
vocabulary tokens, deduplicated case-insensitively. Their union accepts at most 256
names; the 257th refuses with `VECTOR_INPUT_TOO_LARGE` rather than truncating the
ranking input. This typed input refusal propagates through optional re-reads, ask
widening and composed search sections. Other failures retain their documented
fallbacks. A search joins its cancelled local children before returning a refusal;
the repository decision pass also joins its sibling when either search fails.
Local coroutine completion does not prove remote query retirement.

Main namespace reads, entity-boost inputs, summary and observation namespace reads,
anchor and key-match namespace reads, and digest-descent targets run in ordered
windows of at most four child jobs per producer. A producer creates only the
current window's awaitables and joins its children before returning a failure or
cancellation. This bounds local fanout per producer, not the request's aggregate
work. Supplemental query and set-expansion phrases retain their namespace fanout
and shared duplicate selection by phrase completion.

1. **Settle the request** (`request.py`): recipe and namespace `retrieval_defaults`, read
   scope, the `top_k` ceiling. A parked `page` handle is served directly.
2. **Read-your-writes** (`consistency.py`): on ClickHouse alone, a namespace whose write key
   is within the window re-reads under sequential consistency
   ([ClickHouse](clickhouse.md#read-your-writes)). Under the Postgres authority the barrier
   before the legs decides instead ([storage authority](storage-authority.md#search)).
3. **Plan** (`plan.py`, `memory/domain/query_planner.py`): dates, recency, preference
   attribute, entities and sub-queries choose the mode, HyDE and the planes, and size
   the pool.
4. **Embed the query** (`embed.py`) within the request's `SearchBudget`.
5. **Run the legs** (`graph.py`, `vector_legs.py`). Graph mode first expands the query's
   entities one hop over `entity_edges` and `entity_triples`, where a pair or a relation
   counts only while a live row states it (`store/graph_reads.py`). The summary legs
   (`summaries.py`, over `session_summaries` and `entity_summaries`) start as side
   tasks. Each namespace then runs `vector_search` (`search.py`), which gathers its legs
   concurrently. Across several unordered namespaces, private ones are searched first
   and public ones only when no private hit clears the relevance floor.

   | Leg              | Module                       | Reads                                                                                                                                                                                                                                                                                                          |
   | ---------------- | ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
   | fact             | `fact_sql.py`                | One statement per namespace over `memory_embeddings FINAL`: identity columns in `PREWHERE`, row state in `WHERE`, a `cosineDistance` order with no vector index (exact, or [codes first, then a full-precision rescore](clickhouse.md#vector-storage) where codes-first reads apply), rank computed beside it. |
   | lexical and BM25 | `lexical.py`, `side_legs.py` | `hasAnyTokens` over the lowercase, stem and lemma columns; Okapi BM25 from `memory_term_freq` / `memory_doc_stats` plus rows newer than the refresh mark.                                                                                                                                                      |
   | verbatim chunks  | `chunks.py`                  | `memory_chunks`: a stage-1 candidate read, then one keyed stage 2 with neighbour windows.                                                                                                                                                                                                                      |
   | records          | `side_legs.py`               | `memory_records`.                                                                                                                                                                                                                                                                                              |

   Every chunk statement excludes a known parent that the read would not serve, using
   the canonical memory row's status and time predicates. The parent match includes
   agent, user, session and key within the org and namespace, so another writer's row
   cannot hide a passage. Anonymous user and session spellings compare as the same
   sentinel. Blank-session ingests retain independent generated session ids. A chunk
   with no matching canonical parent, including such a generated session, stays
   eligible. Hard tags also require a matching searchable parent. Stage 2 and the
   window reads name their chunks, so they read only those chunks' parents from `memory`,
   by key; the candidate read names none and reads the namespace's rows.

   Under the Postgres authority the chunk statements read no `memory`. The leg reads the
   candidates' parent heads after stage 1, by the same identity and in both anonymous
   spellings, and drops the chunks of a parent the read would not serve. While fewer than
   stage 1's LIMIT remain, stage 1 runs again at double its last LIMIT, reading only the new
   parents' heads, until a run comes back short or LIMIT reaches 8 times the first. The
   window rows' new parents are read once, after the last window read. The same read dates
   a chunk whose session has no digest, so stage 2 joins no parent dates: a chunk takes the
   newest `temporal_anchor` and `valid_at` over the live heads of its parent's key under
   any identity, as the ClickHouse statement takes them over the key's rows.

   A pooled chunk of a long `memory.set` value folds onto the row whose current value cuts
   it (`pool.py`, `fold_set_chunks`): one read of the writer's served rows of the key with
   the newest vectors over `memory_embeddings` (`memory_search_set_chunk_rows` of them),
   then keyed reads of their values over `memory` (the rows' heads under the Postgres
   authority), a form field at a time, only when a private-scope pool holds such a chunk. A
   chunk none of those rows' values cuts is dropped, and so is every chunk of the pool when
   the read fails. Under shared scope (`fold_shared_set_chunks`) a chunk folds onto a pooled
   fact of its key, or becomes the hit of the key's promoted row `(_shared, -, -)`. The
   match recomputes a row's chunks with the running build's chunker (`set_chunks.py`): a
   change to its geometry leaves stored chunks unmatched until their keys are re-set, and
   lowering the chunk cap leaves the chunks past the new cap unmatched.

   Additive pools follow: sub-queries, set expansion, the entity and date anchor pool
   (`anchor_pool.py`) and the key-match arm (`key_match.py`). The key-match arm's read starts
   beside the vector legs when its gate does not need the pool (an RRF pool, a reranker,
   or the arm switched on outright) and is joined at its stage; otherwise it reads after
   the legs. The assembler folds in the
   side legs and digest descent (`digest_descent.py`), which adds the best facts of the
   top digests' sessions.

   After the key-match arm, a shared definition hit whose namespace-wide source is gone or
   labelled `medium` or `high` leaves the pool before fusion and the external reranker read
   it (`shared_definitions.py`): `loom.shared` has no label of its own. Digest descent and
   the side legs, which the assembler folds in later, find no shared row. A pool with no
   shared definition reads nothing more; one whose source cannot be read loses every shared
   definition, noted on `memory.search`'s `degraded`. A parked next page applies the same
   check, and so does `memory.search_trace`, whose response carries the note in the
   `degraded` the transport adds to every response.

6. **Fuse and rank** (`fusion.py`, `ranking.py`). The per-mode rank expression
   (`fact_rank.py`, `_fact_mode_rank_score`) adds the capped prior group (confidence,
   soft tags, categories) and the correctness tail (demotions, reinforcement,
   provenance trust) from `_fact_rank_tail`. `rrf` mode fuses the lexical and semantic
   orders by reciprocal rank instead. Reinforcement is read from `memory_reinforcement`
   after the fetch. A configured reranker reorders the pool and fails open:
   identifier-pinned rows keep their slots and are not sent to it, and a changed order
   hands out the pool's own scores in the new order.
7. **Verdict** (`verdict.py`, `_finalize_abstain`): empty is `no_match`, a weak top hit
   is `below_threshold`, then the calibrator's `low_calibrated_confidence`. After a
   reranker, these gates read the served rows in fused order (`gate_order`), not the
   reranker's order. A query naming an identifier absent from every hit abstains too
   (`LOOM_MEMORY_SEARCH_IDENTIFIER_GROUNDING`).
8. **Assemble and record** (`assemble.py`, `output.py`, `telemetry.py`). The window is
   cut to budget; with `paging=true` a larger pool is parked in `loom.context_blobs`.
   When the served rows are shaped, after the tiers and the body floor, a row whose
   linked code changed, was not found again or is gone moves down within them (`output.move_stale`,
   `code_change.rank_down`); the verdict has already been read, so a move never decides
   whether the search abstains.
   Trace and query-node rows are inserted directly, fire-and-forget. The exposure row joins
   the process's read batch, sent every half second (`server/memory/app/read_batch.py`);
   one a breadth rule counts is a waited insert before the answer.

Search pages use a versioned payload. A build accepts only its own page version, so a
build that cannot enforce governed-hit freshness cannot read a page that carries one.
Page handles may therefore answer `page_expired` across an upgrade or rollback; the
caller repeats the original search. The payload version changes for all pages together.

With `LOOM_ADAPTIVE_THRESHOLDS` on, the similarity gates come from the embedder's own
cosine distribution (`memory/app/embedder_calibration.py`); the scalar settings are the
fallback. `memory.search_trace` runs the vector leg's SQL with extra columns (no fusion,
assembly or reranker). The caller's view of ranking is in [retrieval and
ranking](../concepts/retrieval-and-ranking.md).

**Why the priors are capped.** Real embedders produce a narrow cosine band. A confidence
term plus a tag boost can exceed the gap between a good and a mediocre match.
`LOOM_MEMORY_PRIOR_CAP` bounds the group, so a prior only reorders near-ties.

### Raw turns beside memories

A memory is a belief; the turns it was drawn from stay as evidence. Session search
(`server/knowledge/app/session_search.py`) reads them beside the recorded conversations:
the evidence rows of `memory.set_from_messages` are its second source, ranked by BM25 on
the same word statistics, so a namespace with recording off still answers "what did we say
about X". `memory.recall` pages that source alone (`server/knowledge/app/evidence_recall.py`),
and `context.pack`'s `conversations` section shows its turns under a header that ranks
them below a memory: a quote, not a current fact. Each source keys a turn its own way: a
recorded turn by its `msg_id` and text hash, an evidence turn by who said it and its
`content_sha256`, since each extraction window writes its turns again under new ids. The
statements collapse those copies with `LIMIT 1 BY` and number a session's turns by the
first copy written, so a later window never renumbers a ref. No statement reads the
evidence with `FINAL`: an evidence row is written once and never revised.
[Conversations and sessions](../features/conversations-and-sessions.md#searching-past-sessions)
has what a caller sees.

## Entity identity

The graph projections store each name as written; which names are one entity is decided on read.
A read that names entities (`facts.*`, `memory.timeline`, `memory.related`, search's entity filter
and seeds) gathers the names' alias-map rows and the person decisions naming them in its own time
slice, combines them into clusters and matches every name of the asked name's cluster, then reports
what it did in its `identity` block. Nothing combined is stored, so a decision or a revoke rewrites
no memory row and no graph row, and an erasure leaves no cluster to repair. An identity that cannot
be read in time leaves the read matching names as written, with `identity_unavailable` in
`degraded`, never a failed read. The layers, the gather, the decision write path and the dashboard
that drives them are in [entity identity](entity-identity.md).

## Background passes

| Worker                    | Reads                                                        | Writes                                                                                                        | LLM |
| ------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------- | --- |
| `embedding_worker`        | Stubs and memories without an embedding row                  | Embedding rows at stub version + 1                                                                            | No  |
| `usage_fold`              | `memory_usage_totals`, `memory_exposures`, `memory_versions` | `memory_reinforcement`, and under the Postgres authority `memory_usage_counters`                              | No  |
| `entity_extractor`        | Memories with empty `entities`                               | Entities on `memory` and `memory_embeddings`; missed graph rows                                               | Yes |
| `projection_repair`       | `memory_projection_failures`                                 | The failed chunk, evidence and graph projections, triple follow-up and expiry mirror left over                | No  |
| `orphan_vector_reconcile` | Live embedding rows whose memory is tombstoned or gone       | Tombstones on `memory_embeddings` and `entity_vectors` (no mutation)                                          | No  |
| `memory_expiry_sweep`     | Rows past `expires_at`                                       | The `on_expire` action, and a projection failure for a search mirror that failed                              | No  |
| `sensitivity_sweep`       | Recent rows from paths that skip detection                   | A labelled version; `high` rows' embedding rows tombstoned                                                    | No  |
| `profile_consolidation`\* | A user's preference and decision memories (namespace opt-in) | One non-searchable `profile` section, loaded by `profile.render` / `context.pack`                             | Yes |
| `structured_profile`      | Users' facts in namespaces with a profile schema             | A new version of each user's `structured_profile` row, held to the schema                                     | Yes |
| `reflection_distill`\*    | Recent sessions without an outcome                           | Outcome labels, then `reflection` memories hidden from unfiltered recall                                      | Yes |
| `entity_communities`\*    | The co-occurrence graph                                      | `entity_communities`                                                                                          | No  |
| `recalibration`           | The embedder's score distribution                            | Calibration thresholds                                                                                        | No  |
| `memory_code_links`       | Memory writes, each repository's links and its indexed head  | `memory_code_links` and `memory_event_refs` rows; a revised version of a memory whose text names renamed code | Yes |

\* Off by default (`LOOM_PROFILE_CONSOLIDATION_ENABLED`,
`LOOM_REFLECTION_DISTILL_ENABLED`, `LOOM_ENTITY_COMMUNITIES_ENABLED`).

`structured_profile` reads only namespaces with a row in `loom.profile_schemas`
(`profile_schema.set`, one ReplacingMergeTree row per namespace, holding no memory
content). A profile is a `profile` memory row, so its history, erasure and read scope are
memory's own. It carries three tags: the hash of the schema's properties, a digest of its
sources (an XOR of a hash of each one's id, content hash, confidence and `valid_at`
else `updated_at`, fixed in size), and their count. The worker finds the users
behind in one aggregate over `loom.memory FINAL` that digests every user's current facts,
so the answer is exact: an edit, a revert, a restore, a deletion, an expiry or a passed
`valid_to` changes a digest, a restatement (a new `updated_at`) costs one rebuild after
the cooldown, and a recall or a backfill does not. Its cost follows the namespace's live
rows, not their history, and it runs under `LOOM_STRUCTURED_PROFILE_SCAN_TIMEOUT_SECONDS`
and `LOOM_STRUCTURED_PROFILE_SCAN_MAX_MEMORY_BYTES`. Each scan lists up to ten times the
namespace's share of a pass, kept in the worker's process; later passes take from that
list until it is drained, the schema hash changes or it is
`LOOM_STRUCTURED_PROFILE_SCAN_MAX_AGE_SECONDS` old, and a complete list that drained is
not rescanned before then, so a namespace is read at most once per that age in the
steady state. A namespace whose scan fails backs off. A build
skips a user whose profile is already current. `profile.structured` recomputes one user's
digest to answer `stale` without a model call ([structured
profiles](../features/memory/working-memory-and-profiles.md#structured-profiles)).

`memory.consolidate` is an op, not a worker. It clusters similar active memories by
cosine and entity overlap (never a redacted one) and asks the LLM to merge each cluster
into one summary. A row joins a cluster when its cosine to the cluster's first row
reaches `similarity_threshold` and either the two share an entity, read from the rows'
vectors, or the cosine reaches the larger of `similarity_threshold + 0.05` and 0.92. The
summary carries the union of its sources' entities. A mark the entity extractor leaves on
a row (`_none_`, `_parse_failed_`) is no entity: it joins no rows and reaches no summary,
so a summary of marked rows is read by the extractor. A summary that lost a date, quantity,
identifier, name or negation one of its sources carried is refused, whichever rule formed
the cluster: nothing is written, the drop is `refused_lossy`, and the run is recorded as
`failed` with what was lost, by kind and count, in `failure_reason`. It writes `memory_belief_sources` lineage
(`support_type='derived_from'`) from the summary to its merged rows, tombstones the
merged keys and logs to `loom.consolidation_runs`. A suppression memory never merges with
a positive one. The summary is written in the namespace of its sources, in session `-`,
at the key the model chose, over its head only when that head is a merged row still as
the merge read it. When that key holds a live row the merge did not read, or another
cluster of the same pass took it, the summary takes a key of the cluster's own (the
model's key and a hash of the merged ids); when that is taken too, the cluster is
recorded as failed (`key_taken`), as it is when the summary cannot be embedded
(`embed_failed`) or repeats a value a forget or an erasure refused (`forgotten`), such as a
merged row's value when a delete removed that row after the read. A summary written over a
merged row's key tombstones that row's verbatim chunks; a `high` summary never takes a
merged row's key, so that row is tombstoned with its vectors. A failed fence on the
summary's key is recorded (`fence_failed`) with the key. A merged row at the summary's key
changed since the read fails the cluster (`held_since_read`). Any other merged row the merge
cannot retire, changed, pinned, locked, redacted or scoped since the read, is left live
beside the summary, recorded as a `merged_row_left_live` drop and a failure reason on the written run;
under Postgres a merged row deleted, rewritten, redacted or erased before the commit leaves
the cluster unmerged instead ([storage authority](storage-authority.md)). A redaction of a
merged source after the merge does not reach the summary: redact it too. The summary's
tags are the union of its sources'. A summary its writer tags `consolidated` and
`src:<key>` for each source is downgraded or retired as its sources are deleted: a `src:`
tag names a key of the row's own namespace, and a user erasure retires the row only
through a key the user wrote there. A `definition` never joins a cluster, and neither does
a session, branch or person row (`fact_scope.scoped_sql` in the candidate statement): a
summary applies everywhere.

A `dry_run` answers each cluster with its members and a `cluster_hash`: an HMAC-SHA256,
under a key derived from the deployment's root secret, over the organization, namespace,
agent and user the cluster was read under, each member's id, key and content hash, and the
summary's key and text (`server/memory/domain/consolidate_hash.py`).
`memory.consolidate_apply` (`server/memory/app/consolidate_apply.py`) writes the clusters a
request names and asks no model. It holds one claim for the namespace, agent and user,
takes the clusters in the order sent and starts none after 30 seconds. For each it
recomputes the hash from the request, reads the members again through the candidate
statement narrowed to their ids and keys, and writes only while the hash verifies and
every member is still a candidate with the key and content hash that were previewed. The
merge guard runs again on the texts as read. The summary, its lineage, its vector, the members'
tombstones and the run row are the ones a merging call writes, and the run names no model.
Nothing is stored between the preview and the apply: the request carries the cluster and
the hash binds it, so a rotated secret makes every earlier preview read as `changed`. A
cluster whose summary is stored, at the previewed key or the cluster's own, with the
previewed text and `source_trace` `memory.consolidate`, is `already_applied` once its
other members are gone; members still as previewed are retired and no second summary is
written. The members that are gone are read in one read (`memory_repo.heads_by_ids`), and
one that is live and not as previewed makes the cluster `changed`. A member that is itself
such a summary and is still as previewed, beside every other member as previewed, is taken
as a first apply: the cluster is written, as a new version of that row. A call cut off
before its tombstones leaves the same state, and its resend writes one more version of
that row.

A run that wrote a summary records, in its `loom.consolidation_runs` row, the ids of the
rows it tombstoned (`source_memory_ids`), the id of the summary (`output_memory_id`) and,
in `ran_at`, the time it stamped on those tombstones, to the second; `consolidations.list`
answers them. The row whose key the summary took keeps its id, is the output and is never
a source; a member the run left live, or one deleted before the run reached it, is not a
source; a run that wrote no summary records no id. Every row of one call carries the
call's one time. The row's insert is not waited for and never fails the merge.

A reader that holds a memory id tells a merged memory from a deleted one with
`live_or_merged` (`server/memory/app/id_liveness.py`), which reads the head of each key
that carries the id (`live_heads`) and then the ledger (`merged_into`). A memory exists
when one of its heads is not deleted, not `rejected` and not redacted; a superseded or
expired head exists. A deleted head is followed only through a `written` run that names
the id as a source at the head's tombstone second, to that run's summary, which is judged
the same way, at most three times. The two times are equal because one process wrote
both from one value, so no clocks are compared. Everything else reads as gone: an id no
key holds, a rejected or redacted head, a delete no run explains (the writer's own, a
member a run left live and its writer deleted later, a merged row restored and deleted
again, whose tombstone carries a later time), a run whose row is missing, not yet
flushed, older than the ledger's 180 days or written without ids, and a chain of more
than three merges. A failed read raises and answers no id. The reader authorizes
nothing: its caller asks only about namespaces it may read.

`memory_code_links` follows each repository's links with the code plane's follow engine
(`server/code/app/anchor_follow.py`), which decides how the linked code moved, changed or
went between two commits. Memories' links are one subject of that engine
(`code_link_recheck.MEMORY_LINKS`): the subject reads and writes `loom.memory_code_links`
and keeps the engine's cursors under `memory_code_links` and the checked head under
`memory_links_checked` in `loom.code_index_state`. The pass itself settles pending
names, re-hashes links after a rules change and runs the policies
([following code](living-documents.md#following-code)).

`memory_code_links` calls the model only under a namespace's `revise` policy. It is the
one worker that revises a memory's text unasked: when a link follows a definition
renamed or moved, with its code unchanged or edited, the pass swaps the old name or path
for the new one in the memory's text and in its `files`, where the plan of
`server/memory/domain/code_rename.py` offers the edit, the row is `active`, no person
pinned, locked or verified the memory, no principal attested its text, the row is held
in the repository's own code namespace, and the repository is indexed on one branch. A
row of any other namespace is linked by its `repo:` tag, which its writer set and which
grants nothing, so its text is never revised: the new name would be served to readers
who may hold no role on the repository, while every read of a link checks that role.
The revision goes through `memory.update_by_id`'s
write (`update.revise_as_pipeline`) on the hash of the text it was planned for. A pin,
an attestation and a status change leave that hash as it was, so the write checks them
again on the head it reads under the key's lock and refuses a row someone stands behind
or that is no longer `active`. A write that changes `files` and keeps the text leaves
the hash as it was too, so the revision is also refused over a head whose `files` are
not those it was planned for. It runs with that
write's blacklist check, conflict check, embedding, audit row and `memory.revised`
event, and it closes the facts the old value stated, as any revision does. Nobody asked
for it, so it changes that row alone: it is written only when the conflict check is
`clear` and owes the conflict resolver no judgement, and it runs no same-key
supersession. A revision that would mark the row a duplicate, or flag, supersede or
queue a peer, is refused and the text stays. A revision that fails, or whose model call
is held for the memory's writer, leaves the memory due and stamps its links as checked,
so the pass reads the other due memories first. `memory.history` keeps the text it
replaced ([memories linked to code](../concepts/memory.md#memories-linked-to-code)).
The pass makes the memory's links from the revised text before it writes, over the files
the pass has already parsed, and stores them once the text is committed. A file the
memory names that does not parse, like a failure of the index or the mirror, leaves the
memory due with its text as it was, and the pass lists the error until the file parses.
The write runs more steps once the version row is committed: the search document on
ClickHouse, the late index rows, the follow-ups of the conflict check, the edges and the
stated relations. When one of them fails, the pass reads the head back from its
authority and, where it holds the revised text and `files`, stores the links and counts
the memory as `renamed`; the failure is logged and noted on the worker's pass. Two steps
past the commit can leave the links to the queue, which makes them again so that they
read `fresh`: that read of the head, and the insert of the link rows, when either fails
or the process stops before it. The linker also reads the index's head again as it makes
the links. A `changed` definition renamed once more between the head the pass rechecked
and that one is no longer where its link says, so that link is dropped and the one made
at the new place reads `fresh`. A link
to a definition whose text changed is not made again, which would read `fresh` against
the code as it is now: it is written under the revised text with the baseline, the
`changed` state and the `changed_since` it had, so the name in the text and the state of
the code are kept apart. A `suggestion` judged for the old text is dropped and its link
left due for the revised claim. Under the Postgres authority a revision whose
publication is pending is linked all the same. The policy step drops the links of a due
memory that were made from another text than the head ClickHouse holds, and leaves those
made from the head the authority holds until ClickHouse holds it.

### Memories made stale by an event

A memory such as "auth refactor in progress in PR #4127" stops being true when that PR
merges, and nothing writes the memory then. The `memory_code_links` worker keeps
the PRs and issues each memory's text names in `loom.memory_event_refs`, one row per
(memory, code namespace, ref), and a read joins the cued refs to the PR-history mirror
(`loom.code_gh_items`, `loom.code_pr_history`) when it serves them
(`server/memory/app/event_ref_reads.py`). `memory.get` serves the refs of the memory's
current text as `events`, each with its item's state and whether it marks the memory,
and leaves the field out when there is none; `memory.health` counts a namespace's marked
memories under `staleness.event_flagged`, with samples and the coverage of the
repositories they name; `namespace.validate` lists them as `event_stale`. Where no ref
can mark (no repository indexed, PR history or the link worker off), validate names the
check in `skipped` with the coverage cause and keeps the report complete, since the
check does not apply there; a failed read of the cause is a skipped rule and makes the
report incomplete. Each read keeps only the refs of repositories the caller may read,
before any item is read.

The refs leg (`server/memory/app/event_refs.py`) runs on every memory `link_memories`
hands the linker, so it rides the link queue and its backfill. For each head it reads the
text (`extract` in `server/memory/domain/event_refs.py`): `#4127`, `PR 4127`, `issue#12`,
a full PR or issue URL, and a branch named as `branch feat/x`, `Branch: feat/x`,
`` `feat/x` branch ``, `the feat/x branch` or `on feat/x`. A branch name holds a `/`, `-`
or `_` and a letter, so a plain word, a number or a date is none, and the last two forms
take only a name with a `/`, so prose such as "on read-only" or "on user_id" names none;
a name that ends in `/` or a file extension is a path; a release line (`release*`) and
the trunk's own branch are left out, and a remote's `origin/` is dropped. A ref is cued when the wording around it says the item was open when the text
was written ("until ... lands", "in progress", "draft", "not merged"); "until" counts only
within six words of the ref with no clause break between, and a number cited as done
("fixed in #12", "#12 was merged", a URL the same way) is not cued. Wording such as
"waiting on", "blocked by", "still open" or "TODO" cues nothing: in a memory it more often
records history or names something else, such as a setting, than says that the item is
still open. Refs are stored in the repository the memory is linked in, or
the one a URL names when the org indexes it; a memory of a repository not indexed here
keeps its plain numbers (not its branches) under its `repo:` tag, which never mark and
only tell coverage that its memories name a PR or issue. Each row carries the
memory's identity and key, the cue class, the cue rules' version (`CUE_VERSION`), the hash
of the inputs the links carry (`memory_inputs`), and `written_at`: when the text was first
written, from the old refs of the same inputs, else the earliest `loom.memory_versions`
row with the text's hash, else the head's `updated_at`, a later time that can only miss a
mark. Refs that are what the text names now, made from the same inputs under the same
rules, are left alone, so a pin, a usage write or a change between served statuses costs
no write; the registry is no input, so a URL's repository the org indexed since gets its
ref the next time the leg reads the memory. A memory that is deleted, not served, a raw
tool observation, a procedure (`memory_type` `procedural`, a how-to its runs revise) or of
no repository any more loses its refs: the queue hands the leg every memory that holds
refs, as it hands the linker every memory that holds links. Refs a newer build wrote under
higher cue rules are left alone.

The event backfill (cursor `event_backfill`) reads every memory that may name code once
per `CUE_VERSION`, ten pages a pass, and an hour after it finishes reads the queue once
more from just before it started to an hour past its end, for the writes an older build's
passes consumed while both served (rolling-upgrades rule 208). The ref sweep (cursor
`event_sweep`) pages through the table as the link sweep pages through the links,
dropping the refs of memories that are gone and the tombstones older than seven days.

No item state is stored. A read asks the mirror for each cued ref's item: a number's PR
or issue, and for a branch the newest PR merged from it, matched in any case
(`code_pr_history.head_ref`, filled by the PR-history sync from the forge's `head.ref`
when the head branch is in the repository itself, `''` for a fork's PR). A branch read
that fails
leaves only the branch refs unmarked and notes `event_refs: branch_state_unknown`. It
marks the memory (`marks`) when the ref is cued with a class the build knows, of a
repository indexed here, made from the memory's current inputs; the item merged or closed
(not as a duplicate) after `written_at`, and was opened before it (a branch has no opening
time); the head is served; and no attestation of the current text is dated at or after
the event. The mirror is the one place an item's state lives, so a ref stored before its
item is mirrored needs no retry, a reopen unmarks at the next read, and a memory is never
written by the mark: a person keeps it with `memory.verify` or rewrites it. Every attestation writes a version dated
now, a repeat by the same actor too, so a keep after a reopen and a second close clears
the mark again.

Coverage says whether those checks run for a repository, and if not why and who fixes it
(`server/code/domain/event_coverage.py`). The causes are checked in a fixed order, so the
fix named cures the cause: the repository indexed here; a forge Loom reads PR history
from; PR history and the link worker on; the entry's first index done; then, for closed
issues, a GitHub token (a self-service entry has only the one given when it was added) and
issue sync. A Forgejo host gives merged PRs only. `code.index_status` carries the entry's
coverage as `event_coverage`, and each process re-reads on the code_repos refresh timer
which causes hold for the repositories whose memories name a PR or issue, for the
`out_of_date_checks_<cause>` health problems
([monitoring](../operations/monitoring.md)).

Alternatives not taken: a column on `loom.memory` would put a derived value in every
version of the row and in its history; rows in `loom.memory_code_links` would mix a
memory's refs with its definitions, whose recheck, states and erasure differ; a follower
over the mirror that writes each item's state onto memories would store what the mirror
already holds and go stale with it; webhooks reach only repositories that send them; and
an LLM judge of each memory costs a call per memory and decides nothing a merge time does
not. The table is derived: erasure deletes it by user and namespace scope
(`code_links.delete`), with the summaries of a user's memories (`consolidated.tombstone`),
and the census counts it.

A worker leg that catches its own failure calls `pass_context.note_failure`, so the
supervisor counts it. A worker that declares `owned_tables` runs its first pass at boot
when one of them is empty for a namespace in scope (`workers/first_pass.py`).

## Lifecycle

The `invalid_at` retirement stamp uses the record clock, including supersession within
one extraction batch. A successor's backdated `valid_at` does not backdate when the
service learned that its predecessor was retired.

Every lifecycle change is a new version built with `build_memory_version_row`:
tombstone, restore, lock, promote, demote, supersession (`status='superseded'`,
`superseded_by`, `invalid_at`). Prior versions stay in `memory_versions`. `memory.redact`
is the one op that edits a stored version. `memory.reject` and negative-outcome
quarantine write `status='rejected'` as a new version too (`reject_by_identity`). No
worker updates the counters on `memory`; see
[ClickHouse](clickhouse.md#deletes-and-mutations).

Under the ClickHouse authority, every memory version insert holds a Keeper fence per
identity key. `memory.lock`, `memory.unlock` and `memory.verify` check that the source
row is still the head inside the fence, and answer 503 `ADMISSION_CONTENDED` with
no version written when it moved. `memory.update` and `memory.update_by_id` make the
same check on the head they read, with or without `if_match_sha256`, and under Postgres
their commit makes it: a revision carries every column it does not set from that head,
so over another head it would sit below a later version or overwrite what that head
changed. A refused revision writes no version row and no search document, and its
caller reads the row again to decide whether the edit still applies.
`memory.verify` first compares `if_match_sha256`, when
sent, with the hash of the head it read and answers 409 `PRECONDITION_FAILED` on
another; the fence covers a head that moves after that comparison. All value inserts
take the same fences, including
unconditional writes and batches, so the check and insert cannot interleave with another
replica's version insert. A re-read outside the fence provides no such guarantee.
The check compares values and metadata as well as versions, since writers can draw
equal versions. Usage totals and JSON projection formatting do not identify a version.
The fence's failure and rollout limits are described in
[storage authority](storage-authority.md#why-two-stores).

A caller that must know whether its new version took effect (`write_versions_by_ids`
with `on_written`) re-reads each key's head under FINAL after the insert. The version is
confirmed when it is the head; a higher head (a write that raced in after the read)
means it did not take effect, and its status is not mirrored onto
`memory_embeddings`. A key the re-read cannot see or holds at an older version, or a
re-read that fails twice, leaves it unconfirmed: `on_unconfirmed` hears it and the
mirror leaves it alone, for the caller to reconcile once the head is seen; with no
`on_unconfirmed` it is mirrored, since it most likely landed. `on_written` runs before
the mirror, so a caller knows what changed even when the mirror then raises.

A version is a wall-clock nanosecond, and `memory.set` and `memory.bulk_set` draw it
before their slow work (the embed). A delete of the key that commits in that window draws
a higher version, and its tombstone would hide the write that finished after it. Right
before the insert, when every committed version of the key above the write's version is a
delete's tombstone (read from `memory_versions`, where a merge removes a version only past
the retention window), the write's rows below the newest move just above it, in their own
order and without any row moving down, and so do their embedding rows
(`memory/app/write_fence.py`). A write whose version
is above the tombstone's by more than about a microsecond stays above them, and a write
the key had moved past before the delete (a later version came and went) stays deleted.
Two writes lifted over one delete rarely share a version (each is offset by a hash of its
row). When two writes race one delete, lifted or not, which of them wins is not defined. A
`memory.delete` that commits after the fence read wins, as it does between any two writes.
A `memory.set` with `if_match_sha256` draws its version after the check, under the key
lock, so a delete above it landed after the check: it answers 409 instead. A blacklist
sweep's tombstone is not a delete: a write it caught stays under it. Only that tombstone
carries the sweep's `expire_reason` marker; every other version drops it (a
`namespace.rollback` to a time the tombstone held writes it back as it was), and no caller
may write it. `memory.update` and `memory.update_by_id` revise a row and are not lifted: a
revision that races a delete stays deleted. If the fence's read fails, the write keeps its
version; `memory.set`'s answer names the degradation. Under the Postgres authority there is
no fence: a delete since the write read the key's head refuses its commit, and the write
starts over with a version drawn after it ([storage authority](storage-authority.md#the-write-path)).

A copy of the row a write replaces is passed over the same way. `memory.apply`'s label and
demotion, and the other writes that carry a row's value forward, draw their version when
they run and check the head they copy, which a write still embedding has not replaced yet:
the copy would land above the write and keep serving the value the write replaced. A
version above the write that keeps the `content_sha256` of the live row the write read,
and differs from it only in the columns a write of a new value replaces from its input or
its insert whatever it read (`COPY_FREE_COLUMNS` in `memory/store/reads.py`: version,
`updated_at`, `tags`, `confidence`, the entity worker's `entities`, the value, and the
retention stamps `ch.insert` sets),
counts as a delete's tombstone, before the insert and, for one that landed after the fence
read, right after it. The fence reads the hash of each version above with the rest; only
when one holds the read row's hash does it read a hash of every other column of that
version and of the read row (`copy_hashes`) and compare them. A write with
`if_match_sha256` is moved over a copy as well: no delete removed the row its check read.
A version that keeps the value but changed anything else, such as a pin, a lock, a
`memory.touch` expiry or a status, refuses the write before its insert
with a retryable 503 (`ADMISSION_CONTENDED`, nothing stored), so the retry reads it; in
`memory.bulk_set` that refuses the whole batch, and a conditional write meeting a delete
answers 409 first. One that lands after the insert leaves the write under it. Under the
Postgres authority a version above the write that keeps the value refuses the commit, and
the write starts over above it. A write whose newest row restates the value it read is not
moved, since the copy holds that value. A later write that restates the value read and
changes only those columns cannot be told from a copy and is passed over too. When two
writes race one copy, which of them wins is not defined, as with one delete. A version
with another value is a concurrent write, and the later-drawn one wins.

`memory.delete_version` removes one version a caller read (`memory.get` and the list ops
return it as `version` and, exact for a JavaScript caller, as the decimal string
`version_text`) and nothing when the row has moved on; the key lock orders it against
`if_match_sha256` writes, under the Postgres authority those of its own process, while the
[commit's head recheck](storage-authority.md#the-write-path) orders another replica's. A
plain `memory.set` or `memory.bulk_set` takes no lock under either authority, so both
sides check again after their insert, and a write after the named version stays whichever
lands first. The delete stamps the version it removed in its tombstone's `source_trace`
(`memory.delete_version:<v>`). Only that tombstone carries the marker; every other version
drops it (restore, move, the cross-namespace copies), a `namespace.rollback` keeps it only
on a tombstone, and no caller may write it (`memory.set`, `memory.bulk_set` and
`profile.set` answer 422). The delete then reads the key's newest version other than its
own tombstone after writing it. A live row means the key moved on (`version_changed`); one
below the tombstone, a plain write between the check and the tombstone, is written back
above it, at a version above the tombstone whatever the writing host's clock reads.
Another remover's tombstone (a delete, a sweep, a dedup or a conflict resolution) means it
removed the key (`found=false`); one below this tombstone is written back above it,
stamped as this delete's own tombstone, unless this delete's tombstone already carries
every column of that row a copy would carry, the remover's own stamps aside (that remover
took the very row it checked), so a restore brings back the row it removed and a write
after it lifts over the copy as over this tombstone. Under the Postgres authority the delete
reads the key's history once ClickHouse holds every row of the key committed (a write that
creates the key answers at its commit, before ClickHouse has its row). The delete's own call
does not wait for its own tombstone, which the check sets aside; a retry and the background
worker do, since they look for it. Other keys' rows are neither waited for nor published by
the wait, which publishes only the key's own rows whose delivery lease ran out. A wait that
runs out answers 503 and leaves the check owed. The worker's checks of one pass share one
wait budget: once it is spent, a check whose key is still unpublished fails at once rather
than hold the key's lock through a wait of its own. A write below the head never becomes the
head there, so a row is copied back only when the head is this delete's tombstone, and only
over that very head: a write since refuses the copy. The delete's own call runs its check
again and answers 503 only after a second refusal; a retry or the worker leaves it owed.

Only when the key did not move on does the delete stand and retire the removed version's
vectors and chunks: every chunk row its value's passages can hold (`passage_identities`:
each index and content hash of its text, whether or not the excerpt rule chunks it), so
another value's chunks of the key stay. A key's chunk rows are shared by every user, agent
and session holding the key, and a value that repeats one of those passages at the same
index shares its row. After the retire, the delete reads the key's newest value under its
own identity and every other row of the key in the namespace that search serves (live, not
expired, inside its validity, of a served status, and not `sensitivity: high`). It puts
back the shared chunks any of them cuts, then reads them again to retire those chunks once
more if a delete or a write landed in between. A `memory.delete` whose insert lands after
that read can still answer `tombstoned` alongside it, as two racing `memory.delete` calls
can. Between the tombstone and a write back, the key reads as deleted, and a
`memory.delete` in that window answers `found=false`. A delete of a decision row, by
either op, also tombstones the key's decision record unless the record's writer still has
a live decision row under the key.

Before its tombstone the delete records the check it owes in `loom.delete_version_checks`,
and marks it done once the check has run; if its insert fails, the call answers the same
503 as below: nothing is deleted unless the insert committed anyway, and then a retry or
the worker finishes the delete. If the tombstone's insert or the read after it fails, the
delete answers 503 and retires nothing. The transport audits only a call that succeeds, so
a 503 writes the op's audit row itself, outcome `deferred`, after the key lock is released
on a best-effort basis; the worker that finishes the delete writes none, and
a retry is its own call with its own row.

A check whose tombstone is not in the key's history (its insert failed) runs against a
retry's tombstone of the same version when one committed, or writes one first when nothing
came after the removed version, at a new version so the namespace's watermark moves, and
then runs as after any tombstone: the delete finishes. When the key moved on, it writes
nothing and answers `version_changed` (a live row) or `found=false` (another remover's
tombstone). An insert that timed out can still commit late: every tombstone aimed at the
same version (a late or retried insert, or a copy written back) is this same delete, so
the check judges the newest version other than those, writes a live one back above all of
them, and copies another remover's tombstone on top unless the newest of them already
carries that row in the same sense. A retry of the same delete runs the owed check and
answers as the delete would have (when the tombstone's insert is what failed, the retry
finds the row live and deletes it again); otherwise the `delete_version_check` worker runs
it under the key lock (`memory/workers/delete_version_check.py`), by default within about
six minutes (a 60-second grace, then a pass at most 300 seconds later). Until the check
runs, `memory.get` and the list ops read the key as deleted (as live, when the tombstone's
insert failed), search can still return the removed value from its vectors and chunks, and
a write the tombstone hid is not served; it comes back when the check runs. A write that
lands under such a tombstone, aimed at an older version, writes itself again above it.

Expiry is the writer's choice. `ttl_seconds`, `valid_to`, a type's or namespace's
`retention_days`, or `LOOM_MEMORY_SENSITIVE_RETENTION_DAYS` set `expires_at` and
`on_expire`. Reads hide an expired row at once. `memory_expiry_sweep` (or
`memory.sweep_expired`) then applies `on_expire` (`memory/app/expiry.py`):

| `on_expire`           | Effect                                                                        |
| --------------------- | ----------------------------------------------------------------------------- |
| `tombstone` (default) | Tombstones the row.                                                           |
| `demote`              | Clears expiry and scales confidence down.                                     |
| `anonymize`           | Replaces the value with a marker, tombstones embeddings, keeps the shell row. |

Each post-action requests exact-head admission. Under the ClickHouse authority,
the source row is compared while holding the same per-key Keeper fence as every
memory version writer; under Postgres, transactional admission checks the head.
The comparison includes authored content and metadata even at the same version;
derived usage counters are excluded. Before planning, the sweep rechecks expiry on
every selected authoritative head, including equal-version replacements. Postgres can
refresh a candidate to a rewritten head that is still expired. Missing, deleted or
renewed candidates are skipped and counted in `moved_skipped`. A change after source
selection also refuses admission. The refused batch is re-read and retried once without
moved candidates, counted in `moved_skipped`; another refusal counts the entire remaining
batch there, including unchanged candidates.
Dry runs write nothing and do not acquire the fences
([storage authority](storage-authority.md#why-two-stores)). An acknowledged expiry still
announces and mirrors its action if holder cleanup is cancelled, even if cancellation
repeats during those follow-ups. The cancellation is raised after they finish.

At the memory row's version, the sweep then mirrors the action: tombstone and anonymize
retire the key's vectors in `memory_embeddings` and `entity_vectors`, and demote copies
its `memory_embeddings` rows. The next pass never selects a key it wrote, so a failed
mirror is recorded as a `memory_expiry_mirror` projection failure, which
`projection_repair` replays. A replayed retire is bare, so no late copy of the text
lands after a redaction's purge: a tombstone retires at its recorded version, and an
anonymize whose head is still the anonymized shell retires every vector through one
above that head. A replayed demote copies the live head's expiry and confidence. A pass
cut off between its insert and that record records nothing, as with any fail-open
projection.

Table-level retention and tiering are operator TTLs, off by default
([ClickHouse](clickhouse.md#partitioning-and-ttl)).

The memory window is the one TTL that removes durable memory. It is the request of the
operator (`retention_memory_days`) or of a namespace's administrator (`retention_days`)
to remove memory older than N days, and it removes a key from `loom.memory` and
the key's versions from `loom.memory_versions`. Without the second, a window would leave
every value it removed in the history, where `memory.history` and a read at another time
reach it. The history's TTL is `created_at + N days`, not the head's
`coalesce(expires_at, created_at + N days)`. A version's `expires_at` is its own, so the
head's expression would delete a short-lived version alone and split a key; `created_at`
is the key's first write on every version of one life (`preserved_created_at` in
`server/memory/app/write.py`), so the versions share one expiry and one partition. The
reads of history apply the same expression (`aged_out` in
`server/memory/app/past_time.py`): a version stops being served when the window passes,
and its row leaves at a later merge. Setting the TTL is a metadata change, and no
statement is added to a write. The history has no warm tier: a move would fail the
`ALTER` where the warm volume is absent. Under the Postgres authority no window applies
to memory, so the history gets no TTL there.

## History, snapshot, restore and rollback

| Operation              | Reads                                                                                                                                                                                 | Writes                                                                                                                                                                                                                                                                                                                                      |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory.history`       | `memory_versions` for one key                                                                                                                                                         | Nothing.                                                                                                                                                                                                                                                                                                                                    |
| `memory.redact`        | The row of org-wide `(memory_id, version)` (`loom.memory_revisions` under the Postgres authority), then the later versions of its key and the `loom.shared` versions promoted from it | Scrubs one historical version in place, the later versions of its key that copy its text (the live head left alone), every profile version whose trace names the memory, live heads included, and the shared copies promoted from the key that hold the text, with their search rows. Refuses the memory's own live head (delete it first). |
| `namespace.snapshot`   | Live `memory` rows, type configs, curated rows                                                                                                                                        | A portable payload with `version`, `content_sha256` and the attestation columns, plus a `loom.namespace_snapshots` audit row.                                                                                                                                                                                                               |
| `namespace.restore`    | A snapshot payload                                                                                                                                                                    | Rows into a target namespace (created if missing; the caller, or a delegated token's creator, becomes admin). Idempotent per `snapshot_id`. Never strips `verified_by`.                                                                                                                                                                     |
| `namespace.rollback`   | `memory` heads and `memory_versions` at `as_of`                                                                                                                                       | Each changed key's older version as a new head; keys absent at `as_of` tombstoned; embedding stubs for the worker. Dry run by default.                                                                                                                                                                                                      |
| `loom instance import` | A consolidation bundle ([consolidation](../operations/consolidation.md))                                                                                                              | A created namespace's rows as a restore writes them, its verifier and locker under the subject the import's plan maps, cleared where the map drops it; a merged namespace's through `memory.bulk_set` with `memory.import`'s settings.                                                                                                      |

Restores, rollback reinstatements and consolidated summaries run the current target
blacklist before writing. A namespace restore checks its payload before creating the
target or its grants, then rechecks the values after its own grant writes. A rollback
checks all planned live reinstatements in bounded slices before its first batch, then
reads each batch's heads afresh. Under Postgres each commit holds the
policy generations captured before the guard; a changed policy refuses the commit.
ClickHouse namespace restores write bounded batches so their Keeper holders remain
live through admission and insertion. A failed later batch leaves earlier inserts in
place; retrying the restore writes the snapshot again.
An Undo checks before recording its acceptance. Tombstone-only copies remain allowed.

Rollback restores heads, not exact state. `version` is a wall-clock stamp, so the head
at T is the largest version at or before T. The cutoff is computed with integer
epoch arithmetic, preserving each datetime microsecond without floating-point rounding.
Naive datetimes are UTC; equivalent timezone representations have the same cutoff.
With a retention window in force (`window_days` in `memory/app/past_time.py`), a T before
the window's start is refused: every version of a key leaves one window after the key's
first write, so no version from before the start is retained. The plan and the check that
T is not before the namespace's history read no version past the window, whether or not a
merge has removed its row, and test the window at the handler's one instant, bound in
both statements. The plan leaves out a live head first written longer ago than the window
when the history holds no version of its key at or before T, or when the head's own
version is at or before T: its history is gone, and its `created_at` is at or before T.
That `created_at` is the key's first write for a row a write op stored. A row that
`namespace.restore` or an import wrote carries its source's `created_at`, and a head a
rollback reinstated from an earlier life of its key carries that life's, so once that
`created_at` is past the window the plan leaves such a key when the history retains no
version of it at or before T, even if the row reached the namespace after T. With a
retained version, the plan reinstates that version over a head written after T.
Triples, records, summaries and aggregates
are rebuilt by their workers (`memory/domain/rollback.py` plans the rollback,
`memory/app/namespace_rollback.py` applies it, `identity/app/namespace_rollback.py` is the handler).

### A correction of a past period

`memory.amend` (`memory/app/amend.py`) is a Revise of a bounded past span that never
replaces the current belief. After a revision's checks (ownership, lock, expiry, hash
precondition, size, refused value) it writes two version rows of the key in one insert
over the head it read (`insert_versions_over_heads(..., exact=True)`): on ClickHouse
one committed insert under the key's write fence, under the Postgres authority one
commit. A head that moved since the read answers 503 `ADMISSION_CONTENDED` with
nothing written.

- **The correction** holds the corrected text with `valid_at` and `valid_to` set to the
  span. Its `source_trace` is the caller's trace behind the `amend:` prefix
  (`memory/domain/delete_marks.py`), its `actor` the caller and its `source_class` the
  class of the caller's trace. It keeps the head's entities that its own text names,
  as a revision does. No caller may store the prefix on a plain write, and a
  later version that carries the trace forward drops it, so only the row `memory.amend`
  wrote reads as a correction. `past_time.decide` lets such a row decide only for a
  world time inside its span.
- **The head's copy** is the head re-emitted two stamps above the correction, with the
  head's own `actor` and `source_class`. The head is re-emitted because the newest
  version of a key is its head in `loom.memory` and for every read with no time field:
  without the copy the correction would become the current text. When the span ends
  after the head's world start, or the head has none, the copy states `valid_at` at the
  span's end, and the search document, which copies `valid_at`, is re-emitted at the
  copy's version with no embedding call. A read of the past starts the version above a
  correction no earlier than the span's end, whatever start the build that wrote it gave
  it.

Both stamps are drawn in one microsecond (`rows.amend_versions`), the unit a record
time is asked in, so no `known_as_of` holds the correction without the copy; the stamp
between them stays free for a judged retirement. The head's text does not change, so
the write makes no embedding call, conflict read, supersession, graph projection or
webhook event. The transport writes the audit row from the answer: the key, the span,
the reason, both versions and the hash.

### A decision's record in a redaction

`decision.record` writes a version's memory row and a typed record of the same fields,
under one key and writer. The record is the version's derived copy, as its embedding and
chunk rows are, so `memory.redact` of a historical decision version deletes it: one
lightweight `DELETE` on each of `loom.memory_records`, `loom.memory_record_versions`,
`loom.memory_record_fields` and `loom.memory_record_conflicts`, bounded by org, namespace,
the `decision` schema and, where the sort key has it, the key. A conflict row goes when it
names a deleted record as its prior or incoming one, since it holds that record's value of
the field. The purge runs after the version rows are scrubbed and before the key's
embedding and chunk purges; a failed read or purge fails the redaction, and
`records_deleted` counts the records. The mirror `loom.memory_record_versions` is purged
last, because the purge finds a record by its version rows: a repeat reaches what a failed
run left.

A record carries no memory version. `redaction_lineage.records_of_versions` names the
records of the redacted versions (the named one and its later copies) among the decision
records the key's writer wrote under the key, by either rule:

- **written with it**: the record's first version stamp is at or after the version's and
  before the key's next version. One call stamps the row and then the record on the same
  wall clock, so a record sits between its row and the key's next write. A record that
  states the text of a version that is not redacted, and of no redacted one, is that
  version's whatever its stamp: the other call's record of two overlapping writes, or
  the head's when its row was stamped above a head from a faster clock.
- **states it**: the record's statement, built as `decision.record` builds the row's text
  from the same fields, has the version's `content_sha256`. Two overlapping writes of one
  key can land a record after the other call's row; its text still names its version.
  A record that states the redacted text is deleted whichever version of the key it
  was written with, the live head's aside.

The live head is not redacted, and its record stays. A pin, a touch or an entity pass
copies the head without a new record, so the head's record is one first written at or
after the first version of the head's unbroken run of copies. It is kept unless it states
a redacted version's text and not the head's, which makes it an overlapping write's late
record or a copy a racing write left. The version stamps come from `loom.memory_versions`
by the key; under the Postgres authority the journal's versions of the redacted and the
live memory ids are added, so a version not yet delivered to ClickHouse still bounds a
record. A version of a memory that is neither typed nor tagged as a decision reads no
record table.

The record is deleted, not blanked, because it is a derived copy and the redacted version
row already is the marker of who redacted what, when and why. The alternatives cost more
for the same result:

- blanking the record's fields behind a marker column needs a migration on the record
  tables, a change to the mirror view and a filter on every record read, for a marker the
  version row already carries;
- a memory version column on the record tables needs the same migration and view change
  and names no version for the records already stored, which would still be matched by
  stamp and text;
- deleting every record of the key that is not active removes the records of versions
  nobody asked to redact;
- a filter at read time joins every record read to the version history and leaves the
  fields stored.

Only the `decision` schema's records of the key's writer that carry no `memory_id` are
read: `decision.record` sets none. A record a caller wrote with `memory.record.write`
under its own schema, or under the `decision` schema with a `memory_id`, is the caller's
content, and a record `memory.set_from_messages` projected from a transcript is erased
with its source transcript: a redaction reaches neither. A record written under the
`decision` schema with the decision's key and writer and no `memory_id` is read as the
version's.

## Decision reviews

Several people can stand behind one decision, and every surface has to agree on whether
one does. One attestation column cannot say that: `memory.verify` keeps the last actor,
so a second confirmation hides the first and a withdraw has nothing to fall back to. So
the confirmations of a decision are append-only review records in `loom.decision_reviews`
(`MergeTree`, ordered by `(org, namespace, memory_id, at)`), and the records are the one
truth. `loom.memory.verified_by`, `verified_at` and `verified_sha256` are their
projection, written through the memory write path, so every reader that already filters on
the attestation (`reviewed_only`, copy rules, disputes, the stale-verification worklist)
keeps working unchanged. Reinforce is a record; the projection follows it.

A record names its decision by `memory_id` with the row's identity tuple, its `action`
(`confirm`, `correct`, `reject`, `withdraw`, `cleared`, `process_checked`,
`needs_evidence`), `via`, the case-folded `actor`, the content hashes before and after,
the names of the fields a correction changed (never text), a reason and a note. A
`withdraw` names the record it undoes. `server/memory/domain/review_state.py` holds every
fold, with no I/O: `live_reviews`, `derive_confirmation`, `projection`, `repeat_of`,
`adopted`. `server/memory/store/decision_reviews.py` holds every statement, and
`server/memory/app/decision_review.py` the writes.

- **Writes.** `memory.verify` and `stewardship.review` of a decision take the decision's
  review lease (`decision_review:<org>:<memory_id>`, 15 seconds), read the records and
  the head, write the record, then the projected attestation. A repeat by an actor who
  already stands at the current content writes no record: its `verified_at` moves to the
  first whole second after the newest record, so an event that made the memory stale
  reads fresh again. A revoke decides from the records, not from the column, whether
  anything stands.
- **A person's review.** `decision.review` confirms a decision or withdraws the caller's
  own confirmation. It takes the same lease, reads the head, the records, the decision's
  edge, the cited meeting's facts, the caller's verified emails and their write role on
  the namespace side by side, and decides on the head read under the lease: a confirm
  whose content moved while it waited answers 409 before any record. Who may confirm is
  one function, `review_state.allowed_actions`: a writer of the namespace, or a person
  whose verified email is on the meeting's or Slack conversation's recorded participant
  list, with read access. The participant emails are read even from a namespace the
  caller cannot read, and only to decide this; they are never served, and no refusal or
  error names any email but the caller's own (`review_copy`). Every action and repeat
  ends with `sync_projection`; a projection still behind is the leg's to finish.
- **Reads.** `decision_trust.trust_fields` reads the records of a page in one statement
  (at most 500 per decision and 20,000 per statement; a decision past the first reads
  unconfirmed and names `review_records_over_cap` in `degraded`) and folds
  `confirmation` beside `origin`. A read of one decision (`memory.get`,
  `memory.get_by_id`) also serves the review actions the caller may take, from the same
  `allowed_actions`, with the sentence of each refusal; a read that could not decide them
  offers none.
- **Attestations no record explains.** A build without records, or `namespace.restore`,
  can leave an attestation with no record behind it. Every read folds it as an `upgrade`
  record of its actor (`adopted`), whose id is a UUIDv5 of the decision, the content, the
  actor and `verified_at`, so the backfill, the next review and the reconcile leg store
  the same record. A person's erasure that began, or finished within the ledger's
  retention, stores the record as `<erased>`.
- **Repair.** The review leg of the `decision_cascade` worker reconciles every decision
  with a record written since its last pass (keyset pages, its state in
  `loom.code_index_state`), rewriting a projection that disagrees with the records, and
  stores the upgrade record of each attested decision that has none.
- **Erasure.** A namespace erasure deletes the namespace's records; a user's replaces the
  user as the actor with `<erased>` and clears their reason and note, so a decision's
  confirmation still folds. A purged decision's records go with it
  (`decision_purge.purge_decisions`).

The extractor reads the records of its own rows on a document once per run: it leaves a
row a person marked wrong, keeps the text of a row a person corrected, does not mine a
quote of a decision marked wrong again, and leaves its frozen rows as they are when the
records cannot be read.

Records and the leg are written only once every replica runs a build that reads them
(`machines.fleet_at(ch, DECISION_REVIEW_MIGRATION)`); until then `memory.verify` writes
the attestation alone, which every newer read folds as above.

The alternatives:

- several attestation columns, or an array of actors on `loom.memory`, need a version of
  the row per confirmation, lose who withdrew, and give a decision's history to every
  copy and snapshot of the row;
- reusing `loom.stewardship_events` mixes reviews of a decision with a steward's
  assignments, caps a target at 500 events per read and types its result as an `Enum8`
  each new action would migrate;
- deriving confirmation from the audit log's `memory.verify` rows reads a hash-only log,
  which holds no reason, note or changed field, on every read of a decision.

## Erasure saga

`erasure.request` (`erasure/app/handlers.py`) starts a saga (`erasure/app/saga.py`)
over a `user_id`, `namespace`, `namespace_list` or `session` (one session's raw turns,
`SESSION_STEPS`). Each step is idempotent and
checkpointed as a new version of the `erasure_requests` row (`steps_completed`), so a
restart resumes. The row keeps the request's audit actor (`actor`: the token's
principal, else the command's pipeline actor, else the body's `requester`, else `-`).
The saga's `erasure.started`, `erasure.failed` and `erasure.completed` rows name it, on
a resumed run too (a row an older build checkpointed holds no actor, and its resume
names the resuming process); the body's `requester` goes in their subject.
`erasure_recovery` replays sagas stuck `in_progress` and names itself on the
`erasure.recovered` row; after `max_attempts` it marks the request `failed` and emits
`erasure.abandoned`. A usage events step that finds a namespace's credit-retraction claim
held (`run_feedback.ClaimBusyError`) judges it by the holder its last take attempt read
(`leases.LeaseBusy.holder`), and each erasure step's holder names its erasure id. When
another erasure's step holds it, the attempt is not counted (`saga._gives_back_attempt`):
that step keeps it for at most one mutation wait, and claims are taken in namespace order,
so none waits on another in a cycle. When a credit retraction holds it, the attempt
counts, so steady retraction traffic still ends the saga abandoned. A
`worker_credentials.revoke` pass that deleted account rows and left more is not counted
either: each such pass leaves fewer accounts, so the passes end. A run that finds the
claim held by another run of the same saga writes nothing and answers `in_progress`, and
`_recover_one` does not abandon it. The exhausted sweep (`list_unabandoned_exhausted`)
still can, when that run checkpointed an earlier step at the attempts budget before it
stepped aside. Configured external backends (Langfuse traces and ClickStack rows)
are steps too and fail the saga closed. A namespace erasure deletes the namespace's
promoted rows in `loom.shared` (`shared.tombstone`) and their history in
`loom.shared_versions` (`shared_versions.delete`); a user erasure matches both by
provenance, and its census counts the history rows of the copies promoted from the user's
memories, and of those promoted from a summary of them that `loom.memory` still names when
the census runs. By then `memory.retire` has deleted those summaries, so it names none,
and a summary rebuilt without the user, which only the deleted history named, is not
counted. A namespace scope that holds a document mirror is erased in one pass over the
named namespaces and their mirrors. After the Loom steps that erase the mirrors' rows,
`knowledge_mirrors.forget` writes the mirrors `deleted`
([document sources](document-sources.md#the-mirror)).

The last step is a residue census over every table the read paths touch and, with a
document bucket configured, the bucket objects left under the erased namespaces
(`objects.document_originals`, up to one listing page of the scope's own keys per
namespace); a non-zero count re-opens `documents.tombstone`. The registry is in
`server/erasure/store/census.py`:

| List                     | Holds                                                                                                                                                                                    |
| ------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `_CENSUS`                | One `Substrate(table, live, user_pred, ns_step, user_step, final)` per table that can hold content in scope. Any row in scope fails the saga.                                            |
| `STEP_ONLY_TABLES`       | Tables a step clears that the census does not count (the shared embeddings a user erasure deletes, consolidated tombstones, term aggregates, session outcomes, the code index purge, …). |
| `CANONICAL_OWNER_TABLES` | Authentication registries keyed by canonical sign-in subject, erased by their owning lifecycle rather than a memory `user_id` or namespace saga.                                         |
| `NO_MEMORY_CONTENT`      | Every other table, each with the reason it holds no content in scope.                                                                                                                    |

The row links (`entity_triple_rows`, `entity_edge_rows`, `entity_type_rows`) carry the
row's writer as `user_id`, so a user's erasure finds them after the row itself is gone.
The copy of a triple or pair link the relink worker writes with its row's key carries the
same `user_id`: one that lands after the erasure's delete is counted by the residue
census, which runs the step again.

The `chunk_terms.erase` step follows `chunks.supersede` in both sagas. It deletes the
scope's postings from `loom.chunk_terms`, the words of each chunk's text and their
counts: those of the named namespaces, or, for a user, those of the chunks whose chunk
row carries the user's `user_id`, in every namespace of the org. It reads the chunk rows
and no row of `loom.chunks`, so it finds a user's postings after the step before deleted
the chunks. It deletes term rows before chunk rows, and the chunk rows only once a count
finds no term row of their chunks: a term row carries no `user_id`, so a chunk row stays
for as long as one is stored. The second delete names every row of those chunks, so the
term rows of a chunk written after the count leave with its chunk row. A step that
stopped part way, or whose delete of term rows did not apply, leaves chunk rows that the
census counts and its next run finds ([postings](clickhouse.md#postings)). Before it
deletes, the step waits what is left of 130 s since the newest fill statement the
postings worker started in its scope, which the namespace's `terms` row records: a
statement that read a chunk before `chunks.supersede` ended would otherwise write its
postings after the delete. With no fill that recent, it does not wait.

The `chunk_vectors.drop` step follows `chunks.supersede` in both sagas. It removes the
scope's rows of the index table `loom.chunk_vectors` by dropping partitions: those of
the named namespaces, or, for a user, those of every namespace that holds a row of the
user. A row of another user that leaves with such a partition is a copy of a vector
`loom.chunks` still holds ([Deletes and mutations](clickhouse.md#deletes-and-mutations)).
The census counts the table, so a row left in scope fails the saga and its resume runs
the step again.

The step also resets the index it empties
([the index row is written first](clickhouse.md#the-index-row-is-written-first)). For a
user it first waits out every fill statement of the org's index builds, so a namespace
whose build was copying the user's chunks holds their rows when the step reads which
namespaces to drop. It then writes a `reset` row to `loom.chunk_vector_state` for each namespace before the
drop, waits 31 s, drops the partitions and writes a second `reset`. The 31 s are for
the searches: one that read the state before the first `reset` may still read the
index, and none returns a chunk of the user, which `chunks.supersede` retired. The step
does not wait for a fill again: a fill
statement that is still running began after the erasure reached the user's chunks and
copies none of them. The first row says the drop is
pending, so a saga that stopped between the two finds the namespace again on its resume,
when no row of the user is left in the table to name it; no other writer's `reset`
replaces a pending one. For a namespace it waits what is left of 120 s since the
namespace's last fill statement started, drops the partitions, then deletes the
namespace's state rows, which the census lists
under `STEP_ONLY_TABLES`. A write that finds its document erased, whether an add, a
move or a restore, withdraws its chunks and reads the state again, since index rows the
write inserted first may remain: it writes a `reset` for the namespace when the
namespace has an index, and drops the namespace's partitions of `loom.chunk_vectors`
when it has none, as after the erasure of the namespace itself. After such a drop it
reads the state once more, and writes the `reset` when the namespace has an index by
then. A namespace whose method was turned off and whose index the build has still to
drop keeps its partitions for that drop, which waits until no search reads the index.
The write drops nothing there and writes a `reset`, so an index whose method is turned
on again before that drop is built again from an empty partition.

The user saga's `documents.tombstone` step also writes before it deletes: before the
user's rows of `loom.knowledge_ingest_cancels` go, a cancel the user asked for on another
writer's pending or processing job is copied with no identity (`agent`, `user_id` and
`session_id` `'-'`; `actor` empty, as the copy names no principal; the table has no
`source_class` column) and no content, under sequential reads, so the job a writer still
owns stays cancelled.

The terminal row carries `residue_count`, `residue` (per table, and the object count),
`verified_at` and `census` (every count, zeros included, when the census counted every
store). A resumed saga re-runs the owning step of any table the last census found rows in,
and always re-runs `verify.residue`. Every step deletes, none tombstones: lightweight
`DELETE FROM` on the tables in `LIGHTWEIGHT_PURGE_TABLES`, `ALTER TABLE … DELETE` on the
rest, each mutation tagged and polled to completion, and the census counts every row of
the scope. `tests/unit/test_every_table_is_classified.py` fails on a
table in none of the four lists.

A user-scope step reaches a table with no `user_id` column through a predicate that holds
a subquery: the user's memory keys, record ids or shared keys, or the graph keys and
entities only the user's memories link, and the same of the summaries built from them
(`server/erasure/store/predicates.py`). The census counts with that predicate as written.
A replicated table refuses a mutation with a subquery or with `now()`, so the step reads
the subquery first and mutates by what it returned, bound as an array a slice at a time
(`server/erasure/store/scope_reads.py`), and binds the time it stamps. A key that holds
stored free text (a triple, an edge, a community's entity or label, a document's
`source_uri`) is bound as its `cityHash64`, computed by ClickHouse on both sides: nothing
bounds a stored name, and one name can be longer than the form field a bound value travels
in. A slice's mutation tag hashes the step that submits it and its bound values but not
the stamp, so each slice waits for its own mutation, two steps that submit one statement
wait for their own, and a step re-run after a crash re-reads its slices and waits for any
of its own still pending.

The user-scope steps read the user's memory keys from `loom.memory`, so a user erasure
stamps those rows in `memory.tombstone`, which hides them from every read, and deletes
them in `memory.retire`, after the last step that reads them; the consolidated summaries
built from them are deleted there too, after their vectors and code links.

The steps that reach the user's chunks, entity vectors, graph rows and version history
treat those summaries as the user's rows, and the census counts them the same way:

- `consolidated.tombstone` runs right after the user's rows are tombstoned.
- `graph_links.delete` deletes the triples, edges and communities that only the user's
  and the summaries' links hold before it deletes those links, so a run the census
  reopens leaves none unlinked.
- `memory_versions.delete` runs after the cache steps, which find an answer that quoted a
  summary by its history.
- `memory_embeddings.tombstone` runs after `consolidated.tombstone`, once nothing can
  promote the user's rows or the summaries, and before `shared.tombstone`: it finds the
  shared copies' search rows through the copies, which `shared.tombstone` deletes.
  `shared.tombstone` deletes those search rows again before the copies, so a resumed saga
  whose checkpoint names `memory_embeddings.tombstone` without them still leaves none, and
  both steps run before `memory_vectors.drop`.
- `memory.retire` also takes a summary written since, its shared copies and the answers
  that quoted it: it runs the chunk, vector, graph-link and history steps again before it
  deletes the rows that name the summary.
- `memory.retire` deletes the search rows written since `memory_embeddings.tombstone`, the
  user's included, and the shared copies promoted since with theirs. Then, while the user's
  rows still name the namespaces, it rebuilds the spelling counts. The spelling roll-up
  (`loom.memory_spelling_freq`) keeps no user, so it folds each namespace that held a row of
  the user again from its live rows: no spelling only the user wrote stays counted. Every
  run of the step rebuilds, so a rerun after a failed rebuild does too. It first waits for a
  running pass of `memory_spelling_freq_refresh`: a pass reads no `FINAL`, so one that was
  running when the erasure's delete landed may have read the deleted rows, and one that
  starts later reads none of them. `term_aggregates.delete` waits the same way. The rebuild
  deletes and folds under each namespace's claim, which every rebuild holds (the
  `loom lexical-stats-rebuild` command too), so no other rebuild's fold that read the user's
  rows lands after the delete; `term_aggregates.delete` waits until no rebuild holds the
  claim of its namespaces. A rebuild folds a namespace one range of its sort key a
  statement, cut at keys sampled from the namespace so that each range holds about 200,000
  rows, each statement reading only its range's granules under a 60 s deadline. ClickHouse
  runs a statement cut off on its client on to that deadline, so a rebuild that fails, is
  cancelled or loses its lease leaves its claims to expire instead of releasing them, and a
  claim's TTL outlasts the deadline. A step that finds a claim held past its wait fails as
  one that finds a credit-retraction claim held does (`step_claims.StepClaimBusy`, judged by
  its holder). The census counts the roll-up rows of a namespace that still holds a live
  search row of the user. In the user scope `memory.retire` owns that row and those counts,
  and a shared copy with its history and search row, so these reopen only `memory.retire`;
  the other rows of a write reopen their own steps. A rerun reads the namespaces of the
  user's rows and copies before it deletes them: once the user's memory rows are gone, such
  a row may be all that names its namespace.

A `src:` tag names a key, not its writer: where two users of a namespace hold the same
key, erasing one also takes a summary built from the other's row, with its history,
chunks, entity vectors and graph links, the graph rows only those links held, and the
namespace-wide copies promoted from it, which nothing promotes again. A copy of a summary
rebuilt without the user goes too, as its history still names the user: a copy does not
record which version it took. The erasure takes every summary that may quote the user,
and consolidation rebuilds it from the rows that remain.

Under the Postgres authority the journal's revisions of a summary go with it when its
current head names the user; a summary rebuilt without the user keeps its older revisions
there. The user-scope census counts a summary's row, its `loom.memory_embeddings` rows and
its `loom.shared` copies with their search rows, not its `loom.memory_code_links` rows,
which `consolidated.tombstone` and `memory.retire` retire with it. A copy an older build
promoted with `agent="*"` names `*` for its source agent and the request's user: no user
erasure finds one of a summary, and one of a user's own row is found only by the user the
request named; a namespace erasure takes either with the namespace's other promoted rows.

An erasure in an org, at any scope, deletes the whole org's cached query vectors in
`loom.embedding_cache`, not only the erased scope's: the rows carry the org but no
namespace or user, and hold vectors, never text. It is a derived cache, so deleting more
than the scope costs only cache misses. The table is step-only (`idempotency.delete`), not
counted: any search in the org refills it before the census could run. Each replica's
process tier expires within `LOOM_EMBEDDING_CACHE_TTL_S`.

`code.ask` with a bound memory namespace (`LOOM_CODE_ASK_MEMORY_NAMESPACE`) shows its
synthesis excerpts of that namespace's memories, and a memoized answer can quote them. It
searches that namespace alone (`namespace_scope="this"`, whatever the deployment's default)
and drops a hit of any other, so every excerpt is the bound namespace's. The
`loom.code_answers` row of such an answer carries `memory_namespace` and the excerpts'
`memory_keys`: a fact's own key, a chunk's parent fact key. Its `namespace` is the code
namespace the question was asked in. The `code_answers.delete` step deletes every version
of the rows whose `namespace` or `memory_namespace` is an erased namespace (an answer asked
in an erased code namespace quotes its repository's code, whatever memory it quoted) or
whose `memory_keys` hold one of an erased user's keys, tombstones included, since a
tombstone version mirrors the text; `memory.redact` deletes the rows that hold the redacted
key.

An answer is memoized only when its memory namespace is in the asking org and every
excerpt is a fact the user's keys reach or a chunk with a parent key, so these predicates
reach every memoized answer that quoted memory. An answer that quoted a session summary,
an entity summary, a digest, a chunk with no parent, or a fact written from other
memories (tagged `consolidated` or `src:…`) is served once and not cached, as for a
non-public namespace: a redact of a source memory does not name that row's key. So is
one whose search could not read a fact's tags (`retrieval_work.tags_unread`). Nor is one
cached while an erasure of the org had not completed when the ask began, or completed
since (`ledger_reads.unfinished_since`): that saga's `code_answers.delete` step may
already have passed. A failed erasure holds this until it completes, so while one waits
for `erasure_recovery` or a re-verify, no answer of the org is cached, an abstain's
negative entry included, which holds the question;
a census that counts an answer whose own delete has not landed yet fails it that way.
Nor is one that quoted a key with a redacted version, ever, since a stamp does not say
when the redact finished scrubbing; every user's profile shares a profile key. An
erasure registers its request, and a redact stamps the version, before either deletes the
cached answers, so code.ask reads both again after storing an answer and, finding
either, tombstones it and deletes the answers quoting its keys; an answer that quoted no
memory is only checked against the erasure ledger, and is deleted by its own key. A
process killed between the two leaves the answer unchecked. A tombstone of an entry
keeps no answer text, only the question, which a namespace erasure's census counts until its delete runs again. Answers
drawn from the code index alone name no memory: a redact or a user erasure leaves them,
and a namespace erasure deletes them with the code namespace they were asked in; its
census counts every version that holds an answer, citations or a question.

An answer or tombstone written by a build before the columns existed names nothing, and so
does a tombstone that build writes of a stamped entry while both builds serve; an erasure
run before the cache is cleared can leave that text.
The [upgrade procedure](../operations/upgrades.md#upgrade-procedure) clears the cache once
the newer build serves alone.

A bot's rule (`about="agent"`) is never written as a memory: `loom.bulk_write` files it
to `loom.learnings_queue` as a candidate and adds a row with the user's quotes to
`loom.learnings_supporters`. A supporter row carries the identity tuple, its `agent` the
bot the rule was said to, so it names that bot without its candidate. A user erasure's
`learnings_queue.delete` step deletes the user's supporter rows, then each
`assistant_turn` candidate left with no supporter. A pending one is deleted. A decided
one keeps its decision on a new version with the rule blanked, so a rejected rule never
comes back as pending. Both deletes are bounded to the rows the step read, so a review
that lands meanwhile survives, and the census reopens the step for whatever still holds
the rule. A pending candidate's supporters are re-read right before its delete, so only a
supporter that lands between that read and the delete can lose its candidate. A candidate
carries no `user_id`, and once a user's supporter rows are gone nothing ties an
unsupported candidate to that user, so the census counts every unsupported candidate that
still holds its rule in the org, whichever erasure left it. The step also takes each
`curator_draft` candidate that answers a missing-knowledge report the org no longer
holds, which the `knowledge_reports.delete` step deleted before it: a pending one is
deleted, a decided one keeps its decision with its text blanked, and the census counts
one that still holds its text
([redaction and erasure](curator.md#redaction-and-erasure)).

Private definition candidates retain their original proposal time in every version.
Claim, model-completion and review writes share an org lease with the namespace queue
erasure step and historical candidate redaction. A private review holds this lease from
its evidence check through source creation, shared promotion and the status insert.
Before any publication, the writer reads the erasure ledger under that lease;
an erasure that may cover the evidence and was unfinished at the proposal time refuses
the write, including one completed since then. User erasures count conservatively because
the candidate holds no user identities. An unreadable ledger refuses the write. A send
whose completion is unknown retains the lease until its server deadline has passed, so
erasure and historical redaction cannot finish while the insert may still land. Draft
model generation runs outside the lease. Private writes in one org serialize with its
queue erasure, including erasure of a namespace list.

Query-history registration and removal share a separate org writer lease with registry
erasure. The ledger check uses the operation's start before its first await. Remote
credential probes run outside this lease. Successful inserts finish before erasure can
delete their rows; an insert with an unknown outcome retains its lease until its server
deadline has passed.

## Instruction-file refs

A repository's instruction files (`AGENTS.md`, `AGENTS.override.md` and `CLAUDE.md` in
any directory, and the files under `.claude/rules/`) can carry a memory as a line that
ends in its marker, `loom:<first 12 hex of the memory id>.<first 8 hex of the content hash>`
(`server/memory/domain/instruction_lines.py`). `loom.memory_instruction_refs` records,
per repository and namespace, which memories those files carry, which lines a reviewer
declined or kept, and which clients load each file. `memory.instructions_sync`
(`server/memory/app/instructions.py`) writes it; `memory.get`, `memory.get_by_id` and
`memory.list` show a memory's refs as `instruction_refs`; and a session in the repository
no longer receives a memory its instruction file already carries.

The refs are a fact about a repository's tree, not about a memory, so they live in their
own table and a sync writes no memory version, no revision and no webhook event: under
belief revision a sync changes no belief. Under the Postgres memory authority the table
stays in ClickHouse, like `loom.memory_code_links`, and the sync reads memory heads
through `guidance_heads`, which reads Postgres heads there.

- **One row per key.** `ReplacingMergeTree(version)` keyed by
  `(org, repo_id, namespace, memory_id)`. `state` is `present` (a loaded file holds the
  marker at the default-branch commit), `declined` (a reviewer refused the line) or
  `kept` (a reviewer kept a line Loom proposed to remove).
  `content_sha8` comes from the marker, not the memory, so a later edit of the memory
  shows as a ref that is no longer current. `declined_sha8` holds a refused rewrite of a
  line the file still holds at another hash, so the next sync that finds the old line
  does not bring the rewrite back. An undone decline is a row, not a delete: a `declined`
  row with an empty `content_sha8`, which no reader shows.
- **Versions.** A ref's `version = max(now_ms, stored + 1)` from the server's clock,
  never the commit time, so the later write wins. Every write carries `declined_sha8`,
  `loaded_by`, the path and the repository name of the row it replaces; an unchanged row
  is not written again, and an insert holds at most one row per key. A watermark row's
  version is its commit time in milliseconds, so when two syncs of one namespace at
  different commits overlap, the newer commit's watermark stays whichever lands last.
- **Watermark per namespace.** One `synced` row per namespace and repository (memory id
  all zeros, `user_id` `-`) holds the newest commit time a sync applied there. Markers
  apply only in a namespace whose watermark is older than the call's `committed_at`; a
  commit time more than a day ahead of the server's clock is refused. A marker missing
  from a commit a namespace applies turns its `present` row into `declined`. Declines,
  keeps and undone declines need no commit.
- **Resolution.** A marker, decline or keep resolves against the stored refs of every
  namespace of the repository first; only ids no ref knows are looked up in `loom.memory`:
  one statement over the namespaces the call writes, and at most one more over those it
  could not write. Each reads under a ceiling of rows
  (`LOOM_MEMORY_INSTRUCTIONS_LOCATE_MAX_ROWS_TO_READ`, 10,000,000 by default); a lookup
  past it leaves its ids unmatched and notes a partial answer. A located key is recorded
  only when its head is live, still has the same memory id, is active and carries the
  repository's tag. A ref whose marker the commit holds but that did not resolve (two refs
  of a restored namespace share its id prefix) is left as it is, never declined.
- **Reads.** The sync reads the repository's refs under `FINAL` by key prefix in
  sort-key order, at most 5,000, so a namespace that keeps any row past the cap keeps its
  watermark. No read filters `state` under `FINAL`: ClickHouse may move that predicate to
  `PREWHERE` and resurrect an older row; every read selects `state` and filters in
  Python. `memory.get` reads the newest row per repository with `argMax` by memory id,
  `namespace` in the predicate (a restored namespace keeps its memory ids); an org that
  holds no ref pays no read, from a per-process cache of whether the org has any. A
  failed read serves the memory without refs and notes a partial answer. `memory.list`
  reads the refs of a page's entries in one statement, and every entry carries them
  (`LIST_ENTRY_ALWAYS`), so the dashboard gets them without naming the field.
- **List filters.** `memory.list` `instruction_state` lists the memories whose newest
  ref is `present` or `kept` (`present`) or `declined` (`declined`, an undone decline
  left out). The list, its counts and the score path filter on `memory_id IN` an
  `argMax` subquery of the namespace's refs, so the ids stay in ClickHouse however many
  there are: a bound list of them would outgrow one form field at about 3,000 ids. A
  `LIMIT 1` probe of the same subquery, behind the cached answer of whether the org holds
  any ref, answers an empty page without reading `loom.memory` when no memory is in the
  state, and a poll whose namespace version has not moved reads no ref. `marker` lists the
  memory whose id starts with the marker's 12 hex digits and reads `loom.memory` only,
  since a marker in an open rules pull request has no ref yet. Both are refused beside a
  time field: they read today's state.
- **Authorization.** The op names a list of namespaces, so the transport only checks that
  the token reads somewhere in the org (`row_scoped`, role viewer); the handler records
  only in the namespaces where `row_reach` admits the caller at writer, failing closed,
  and answers `not_writable` with a namespace the token reads when it writes none. A token
  narrowed to one user or session is refused (`NARROW_REFUSED_OPS`): a sync writes refs
  for every user's memories in the namespace and moves the namespace's watermark.
- **Erasure.** The rows carry `memory_key` and `user_id`, so the table is a census
  substrate deleted by `code_links.delete` in namespace and user scope. A user erasure
  leaves the watermark rows, which hold no memory. In an org with an erasure not finished
  or finished in the last day, a sync deletes again the refs it just wrote whose memory
  has no row left in loom.memory, as the code-link writer does: a sync that read before
  the erasure would otherwise bring them back. The lines stay in the repository:
  Loom deletes only what its writer asked, and the repository is not Loom's.
- **Hiding what a file carries.** The coding-agent plugins send
  `X-Loom-Repo: repo:<10 hex>` (the checkout's repository tag) and `X-Loom-Client`
  (`claude-code` or `codex`); both transports publish them on per-request context variables
  (`server/memory/domain/request_repo.py`). A served memory is left out while a
  `present` or `kept` ref of that repository holds it at its current hash, in a file the
  request's client loads (`loaded_by`); a request with no `X-Loom-Client` leaves out only
  what both clients load, and one with no `X-Loom-Repo` leaves out nothing. The check
  runs on the search pool before the window is cut, after a duplicate is exchanged for
  its canonical, so a seated canonical is judged too, on the `anchor_first` and
  `recent_first` tier rows, on taken-up hits before their cut, on `context.pack`'s
  startup recall before the cut to `top_k`, on another namespace's pins, and on
  `memory.for_file`'s rows (`server/memory/app/instruction_hide.py`); a search inside
  `context.pack` or `loom_search` goes through the search pool. A search whose hits are
  not served to the agent runs as a request that names no repository
  (`without_request_repo`): `memory.apply`'s search target, which a write acts on, the
  `memory.ask` and `code.ask` pools, which Loom's model reads, and the decision
  extractor's check for a frozen restatement. A hidden memory gives
  its place to the next row, except in `memory.for_file`, which reads `top_k` rows and
  is not refilled. The count is `retrieval_work.in_instruction_file_dropped` on a
  search, the memories section's `in_instruction_file_dropped` on a startup pack, and
  `in_instruction_file_dropped` on `memory.for_file`, each absent at 0, and the
  `loom.memory.drops` counter at stage `instruction_file`. It is a serving decision, not
  a belief change: no memory is written, and a revised memory, whose hash no longer
  matches the line, is served again. The repository's present refs are read once a
  minute per replica, by key prefix under `FINAL`, and an org with no refs reads only
  the per-org probe; a sync drops its replica's cache at once, and another replica serves
  the old answer for at most a minute. A failed read serves every memory and notes a
  partial answer. The dashboard, the SDKs and a plain MCP client send no header and see
  every memory. `memory.for_file`'s documents (`include_documents`) read the same
  `X-Loom-Client`: no section of a repository file the client loads by itself is offered,
  by the table of those files in `server/memory/domain/instruction_lines.py`
  (`HOST_LOADED`), which the plugins copy in `lib/doc-context.mjs` with the same cases
  checked on both sides. A request with no `X-Loom-Client` offers none that either client
  loads, so a plugin asks for documents only as a client the table names (Claude Code,
  Codex).
- **Planning an edit.** `memory.instructions_plan` (`server/memory/app/instructions_plan.py`,
  [repository instruction files](../features/memory/repo-instructions.md)) reads the refs and
  writes nothing: it returns line edits of the instruction file the client sent, which the
  client applies and a person reviews. It locates the repository's keys in one statement with
  no `FINAL` (the `tags` bloom filter skips granules) under the request's read scope, ranks
  them in Python, and reads the current version of at most 200 of them, plus the memories
  the file's markers name, in one read by identity key (Postgres heads under that
  authority). Removals and rewrites rest only on facts about the memory, never on who asks;
  a memory filed under another user, or outside the read scope, is never located and its
  line is left alone. The text match that marks a stated rule is one way and admits only a
  few filler words around the rule's words; an embedding match lists the pair as close and
  never adds or marks, since a cosine cannot tell a paraphrase from a contradiction. A
  block `loom instructions sync` generated is read and never edited: its lines state rules
  and its markers count, and the learned section ends at its header or is added above it,
  so a plan leaves the copy current and below the lesson lines. The pure line logic
  (parse, restatement, edits, diff) is `server/memory/domain/instruction_lines.py`; file
  text is never logged or stored.
- **Rolling upgrade.** The migration is additive. N-1 answers the op with the unknown-op
  error and serves `memory.get` without `instruction_refs`. N-1 ignores `X-Loom-Repo` and
  `X-Loom-Client`, so a session it serves receives a memory beside the file's line that
  carries it. An erasure N-1 runs misses the table
  ([rule 203](rolling-upgrades.md#the-rules)).

## Scoped memories

A memory can apply to one line of work instead of everywhere, by its tags
(`server/memory/domain/fact_scope.py`): `scope:session` to one session lineage (the
row's `session_id`, or the `lineage:<id>` tag of a session that continued under another
id), `scope:branch` to one branch of one repository (with `branch:<b>` and
`repo:<10 hex>`), and `scope:person` to one person (with `person:<16 hex>`, the first 16
hex digits of the SHA-256 of the org, a zero byte and the owner's `kind:subject` case
folded, so a tag names nobody). When several are present session wins, then branch, then
person. Tags match as stored, case-sensitively.

- **The line.** A request names its line with the `X-Loom-Lineage`, `X-Loom-Branch` and
  `X-Loom-Repo` headers, which both transports bind to the request
  (`server/memory/domain/request_repo.py`), and its person is the session owner
  (`provenance.session_owner`). `serve_line.current_serve_line` reads them into a
  `ServeLine`; a branch counts only with a repository. A missing or malformed header
  names nothing, which narrows: a request that names no line is served no session or
  branch memory.
- **Automatic surfaces.** The startup primer, `context.pack`, `memory.for_file`, the
  memory stack, the procedures a pack or the stack matches, and `loom_search` serve a
  scoped memory only on its line (`fact_scope.in_line`). Where a surface reads rows
  itself the predicate is in the statement, before the limit: `in_line_sql` in
  `list_by_namespace(line=)` (a pack's startup listing and another namespace's pins), in
  `memory.for_file`'s reads of the caller's, their other and the taken-up namespaces, and
  in the stack's pinned and recent reads. Over search hits it runs in Python
  (`serve_line.drop_out_of_line`): a pack asks the search for five hits more
  (`OUT_OF_LINE_SLACK`) and cuts its ranked hits back to `top_k`, so the hits it drops
  do not leave the section short, and keeps the computed, derived and observation rows
  the search serves on top of them (`context_block.is_tier0`); the search judges a pack's
  taken-up hits on the pack's line before it cuts them to three
  (`MemorySearchInput._serve_line`), so a hit off it gives its place to the next one;
  `loom_search` drops them unless the call sets `include_scoped`. `procedure.match`,
  called by a pack or the stack with their line (`ProcedureMatchInput._serve_line`),
  leaves out a procedure off it, judged on the row read for its body. The code plane's
  lessons and the profile digest leave out every
  scoped row (`SCOPED_SQL`). `in_line` and `in_line_sql` are twins checked on the same
  rows (`tests/unit/test_fact_scope.py`).
- **Fail closed.** A search hit is judged, and its printed line labelled, on the head
  read's tags, else the ones a search leg or the `include_tags` point read stamped
  (`_row_tags`), never on its wire `tags`, which a failed point read leaves empty and a
  leg's copy can hold after the head dropped them. The point read stamps a hit only from its own writer's row, or, for a hit
  that names no writer, when every live row of the key holds the same tags
  (`search_tag_filter.tags_of_hit`): one key is often live under several writers. A hit
  whose tags were not read is left out, never served for want of them, and the answer
  notes `fact_scope_unverified` as partial.
- **Explicit reads.** `memory.search`, `memory.get`, `memory.list` and `loom_search` with
  `include_scoped` serve every row with `fact_scope`, `fact_branch` and
  `fact_scope_label` (`served_label.scope_label`, computed where the line is known:
  `serve_line.mark_hits` on search hits, judged on the stored tags `fact_scope` came
  from, `person_label` on a person row, whose owner only the server can tell). Another
  person's row is named by its recorded writer only when that writer's person tag is the
  row's: a caller's revision records the reviser as `actor`, so a row a teammate revised
  last reads `(applies to one person)`.
  The wire leaves the three fields out on a row that applies everywhere. A printed line
  carries one label: out of date wins; an undecided row's label names its scope inside
  it, `(undecided, this session only)`, so the legend still says to ask before acting on
  it; a decided row's is its scope label alone. `memory.list`
  takes `applies` (`fact_scope.applies_sql`, positive `has` terms the `tags_skip` index
  can use) in its list and count reads.
- **Apply everywhere.** `memory.apply_everywhere` (`server/memory/app/apply_everywhere.py`)
  is a Revise: it writes a new version without the scope tags through
  `update.revise_fetched_row`, the revision path `memory.update_by_id` takes (the
  `if_match_sha256` check, the lock, the expiry, the conflict check, the blacklist, the
  review rule, the audit row), conditional on the version of the head it read (a
  revision since answers 409 `PRECONDITION_FAILED`, one of the tags alone included, which
  keeps the content hash), and keeps the row's `char_limit` and its provenance tags
  (`fact_scope.kept_tags`).
  `undo` reads the two newest versions with the head's reach, not through
  `memory.history` (it serves no text), and writes the older one's tags back only while
  both are live versions of one memory that differ in scope tags alone (the history of a
  key also lists a deleted memory's versions). A row named by id is found through
  `namespace_for_id` with the writer role and by key through `row_reach`; a row the
  caller cannot write answers `not_found`, as a missing one does.
- **Ending.** A session row ends once its lineage has had no run open for
  `memory_session_scope_idle_seconds` (default a day): its runs in `loom.agent_runs`,
  those of the lineage's own id and of each session of the lineage that wrote a row
  read, exist, none is active, and the last ended that long ago. A run opened again in
  the lineage reopens them. A row written with no session (`-`) and no `lineage:` tag
  names no lineage and never ends: the runs with no session are every SDK call's. A
  branch row ends when a pull request from its branch merged at or after the row was
  written, as the code namespace's `code_pr_history` records it, the head branch matched
  in any case (`memory_links.branch_states`, the read the out-of-date marks use):
  `head_ref` holds the head branch only when it is in the repository itself, so a fork's
  pull request ends nothing (`server/clients/github.py::pr_head_ref`, which the Forgejo
  client shares; a PR an older build synced holds a fork's branch too). Only a code
  namespace the caller may read is asked (`code_link_reads.readable_namespaces`): a branch
  of any other reads as never merged, so no label, list or count tells the caller that a
  pull request merged in a repository it cannot read. Ending changes how a row is served
  and labelled, never its content or its history (`server/memory/app/scope_ended.py`,
  statements in `server/memory/store/scope_ended.py`). On the automatic surfaces the
  request's line carries when its branch merged (`ServeLine.branch_merged_at`, read once
  a minute per branch, one read for the sections of a pack that ask together), and
  `in_line` / `in_line_sql` leave out the branch's rows written by then; a session row of
  another lineage is off the line already. The explicit reads label what ended:
  `mark_ended` runs after the `memory.search` and `memory.list` ops (not
  `procedure.list`, which lists through the list handler) and `loom_search` with
  `include_scoped`, reads the request's line only when an item is kept for a session or
  a branch, sets `fact_scope_ended` and, on a search hit, the label
  `(session ended)` or `(branch <b> merged)` (the `memory.search` op renders its
  `reader_block` again when a label changed); a session that has not ended reads
  `(applies to: session of 12 Dec, "<goal>")`, the goal of its newest run, cleaned and cut
  to 40 characters, only when that run is on the record and its user is in the caller's
  read scope. `memory.list`'s `applies: "ended"` resolves the namespace's ended lineages
  and merged branches first, from the lines of its newest 1000 scoped rows inside the
  caller's read scope (a full read notes the answer as partial), binds them to its list
  and count reads, and marks every entry it lists ended. What has ended moves with time,
  not with the namespace version, so that list counts again on every read and answers a
  `known_version` it matches in full. A startup `context.pack` that names
  `scoped_ended_since` answers `scoped_ended` (how many of the caller's session and
  branch rows of the request's repository, inside its read scope, ended since then, and
  the first five distinct keys), which the plugins print as a weekly attention line
  naming the keys that fit it; the count runs beside the sections but is not one, so a
  deadline that cuts it leaves the pack whole and answers no count. Runs are read through
  `agent_runs`' `session_id` bloom index, a thousand sessions a statement, each session
  under the id its rows store and lowercased; each read is cached a minute per session
  or branch, and a read that fails ends nothing, answers no weekly count and notes
  `fact_scope_unverified` as partial. `context.pack`, prompt recall, `memory.for_file`,
  the default `loom_search` and `memory.ask` read no run and no pull request for it
  beyond the cached merge of the request's own branch.
- **Cost.** The line comes from request state and one SHA-256; the SQL surfaces add one
  array predicate over rows their key prefix already reads (a negated `hasAny` cannot use
  the skip index), and the Python surfaces scan at most `top_k` plus ten hits.
- **Scope is relevance, not authorization.** Every read keeps the token's
  `(org, namespace)` and its read scope, so a forged header only brings back rows the
  caller could already list.
- **Captures.** The coding plugins send the line on every hook request
  (`lib/line-of-work.mjs`: the repository, the branch from `git symbolic-ref`, none on
  the default branch or a detached HEAD, and the session lineage), and tag a capture with
  `branch:<b>` and, for a continued session, `lineage:<id>`. The MCP helper sends the
  repository and the client but no branch and no lineage: it runs once per connection,
  so a branch read then would go stale, and a plugin's `loom_search` needs
  `include_scoped` for this task's notes. The extractor labels each fact
  (`ExtractedFact.scope`: `session`, `branch` or `everywhere`, parsed by
  `extract/scope_parse.py`; an unclear label applies everywhere), and the write stamps
  `scope:session`, or `scope:branch` when the capture carries a `branch:` and a `repo:`
  tag (`fact_scope.scope_tags`). The extractor's context holds only the stored rows of
  the capture's line, each session or branch row marked `[this session only]` or
  `[this branch only]` outside its fence; a capture with no coding client tag gets no
  session or branch row. The durability verifier sees the same mark on each scoped
  fact, keeps one that changes how later work in that session or on that branch is
  done and drops one that is the task itself, and never folds a fact into one of
  another scope label.
- **Reserved keys.** A scoped fact never takes the key of a row of another scope its
  writer holds, since bulk_set would write it as a new version of that row
  (`line_isolation.scoped_keys`): it takes `<key>_this_session` or `<key>_this_branch`,
  then `_2` to `_4`, and is dropped (`extract.scope`, `no_free_key`) when all four are
  held by other scopes. Two scoped facts of one batch share a key only when the batch
  keeps the later alone (`newest_wins`, or both keyed from a single-valued relation);
  otherwise the second takes the next free key, since bulk_set's own `_2` checks only
  the batch. An everywhere fact loses a reserved part the model copied. A
  failed key read refuses the capture (`BACKEND_UNAVAILABLE`) rather than write a fact
  over a row of another scope.
- **One scope.** Every step that lets one row absorb, fold, deduplicate or replace
  another compares only rows of one scope key (`fact_scope.scope_key`: the session
  lineage, the repository and branch, the person, or everywhere): the conflict check's
  peers (`peers_for` on the stage-B rows before the peer limit counts them, so stage A
  widens past rows of other scopes; `peer_sql` in the pinned and joined statements, its
  twin `scope_id_sql` checked on the same rows by `tests/unit/test_fact_scope.py`),
  the Postgres gap rows (`could_be_peer`, `trim_peers`), the resolver's cluster peers,
  same-key supersession, value-update links (a scoped row neither retires nor is
  retired behind one), intra-batch pairs, identity and hash dedup, the restatement
  probe, the extraction's stored neighbours, and a keep of a capture held for review
  (`capture_review.split_peers` and `live_peers`: a waiting capture at a sibling key
  can name a row of another scope at its key, which the keep neither replaces nor
  flags). So "skip the tests this time" never
  retires "always run the tests", a close pinned rule refuses only a write of its own
  scope key, and an `apply_everywhere` revision is checked against everywhere peers. A
  peer row read without its scope tags is never a peer.
- **Rolling upgrade.** N-1 ignores the headers and serves scoped rows on every line
  ([rule 224](rolling-upgrades.md#the-rules)), N stamps no scope tag until every
  replica has the one-scope rules ([rule 232](rolling-upgrades.md#the-rules)), and a
  fork's pull request that N-1 synced can end a branch row
  ([rule 236](rolling-upgrades.md#the-rules)).

## User corrections

A session capture that declares it (`count_user_corrections`) records the turns where the
person corrected the agent in `loom.memory_user_corrections`
([user corrections](../features/memory/user-corrections.md)).
The table is not memory: no read path serves it as a fact, no belief-revision operation
changes it, and a row is replaced only by a replay of its own window (`event_id` is a hash
of the scope, the session, the turn and the row kind) or, in a later rewrite, at a higher
`version`. A replay whose corrections call was shown a turn and listed no item for it
writes the turn's earlier `correction` row again, dismissed by `process:user_corrections`
and without its text, at the capture's `version`: the latest examination of a turn stands,
and a person's dismissal, at a higher `version`, outlives it. An item that names the turn
keeps the row even when it does not hold or is past the items the recorder reads. The recorder
(`server/memory/app/user_corrections.py`, `record`) runs beside the evidence links, the
chunks and the session summary once the batch is written, and its failure never fails the
capture: it notes `user_corrections_record_failed`.

- **The write path.** Every row goes through `refusals.insert_content_rows`, the fence the
  raw evidence takes: it holds the erasure lease for the rows' scope and refuses a row
  whose claim, instruction or excerpt is a value its writer deleted. The recorder checks
  those first (`refusals.without_forgotten`) and blanks the text of such an event, so one
  deleted value does not refuse the window's other rows.
- **A call of its own.** The corrections come from one more model call,
  `user_corrections.find_corrections` (stage `extract_user_corrections`), which
  `_step_llm_extract` runs at the same time as the fact extraction (`gather_or_cancel`: a
  hold or a failure in one call stops the other). Its system prompt ends with the
  operator's extraction policy, as the fact call's does. The fact call's prompt and input
  are the same whether or not the capture declared it, so what a capture writes as memory
  does not depend on whether it counts corrections. A corrections call that fails or answers
  without its list leaves `WorkflowState.user_corrections` at None and notes
  `user_corrections_unread`; the facts are written as usual and the window records no row.
- **Served heads.** The fetch step reads the heads of up to 8 keys the session was served
  (`served_context`: the plugin's stash, then the run's read receipts) into
  `WorkflowState.served_heads`, beside `existing_memories` and never in it. Only the
  corrections call is shown them (`prompt_memories`); the fact call and every step after
  it read the nearest rows only. The heads are read across agents under the request's read
  scope, so no write step may read them: `_retire_forgotten`, for one, deletes under
  `agent="*"`.
- **The fleet.** No corrections call is made and no row is written until every live
  replica runs the table's migration (`instances.every_live_replica_at`): an older
  replica's erasure has no step for it ([rolling upgrades](rolling-upgrades.md#the-rules)).

## Audit rows

Every write that creates or changes memory leaves one hash-only row in `loom.audit_log`
(`server/observability/audit.py`): no value, only identity, actor, key, id, content
hash, source class and verdict. The row hash and the checkpoint chain are described in
[audit](../features/observability/audit.md).

A successful ClickHouse `memory.set` insert requires an acknowledged receipt. Receipt storage
failure reports that the memory was written and returns `BACKEND_UNAVAILABLE`; safety
follow-ups still finish. The separate memory and audit inserts do not form an atomic
transaction. Postgres keeps the revision receipt and delivery obligation in its commit.

## Change webhooks

After a write path's rows are in, it calls `announce` (`server/memory/app/webhooks.py`)
with the event (`memory.written`, `memory.revised`, `memory.tombstoned`,
`memory.restored`, `memory.redacted`; the erasure saga sends `memory.erased` after its
census, which does not count those rows as residue). For each webhook of the namespace
that takes the event it inserts one `loom.memory_webhook_outbox` row holding ids and the
identity tuple, never content, and nothing rewrites it. Which namespaces have webhooks is
a per-process copy of `loom.memory_webhooks`, read again every
`LOOM_MEMORY_WEBHOOK_REFRESH_SECONDS`: a namespace with no webhook pays no insert, and the
first write after each interval waits for one registry read
(`server/core/polled_copy.py`). A failed read keeps the last copy. A write on a cold copy
waits for the first read; if that read fails, writes announce nothing (noted as a
degradation) until a read lands. `memory.clear` sets its version cutoff above every
observed scoped head, including writers with faster clocks. Under sequential consistency
it pages older unlocked heads in sort-key order and writes complete tombstone versions, so
history records the clear. Each committed page
announces `memory.tombstoned` before retiring its older vectors. A scoped embeddings
mutation removes residual orphan vectors below the clear's version. Locked or newer heads
are excluded by their identity hashes; past 2,500 identities the cleanup uses hash buckets to bound each
command. A write above the cutoff keeps its memory and vectors. Counts and events include
only tombstones confirmed as the current heads.

The `memory_webhook_deliver` worker reads the registry, marks dead in one statement each
the events of webhooks removed in the last `memory_webhook_removal_window_leases` lease
lengths (an event of a removed webhook is never due, so later passes skip it), those that
waited 2.5 days for a secret, and those a receiver has not taken in 2.75 days ("not
delivered in time"), then reads the due events of the webhooks it can send to (registered,
a usable secret, not cooling down) through the outbox's sort key (`org, namespace,
webhook_id, occurred_at`): the events whose newest row in `loom.memory_webhook_attempts`
is not settled or waiting, in turns (each webhook's oldest first, `row_number()` per
webhook), at most `memory_webhook_posts_per_webhook` per webhook and
`memory_webhook_max_posts_per_pass` in all. It appends a lease (an attempt row whose
`next_attempt_at` is the lease's end), then POSTs the signed bodies
(`server/core/webhooks.py`, one `memory_webhook_ack_timeout_seconds` deadline per POST)
`memory_webhook_deliver_concurrency` at a time and one at a time per webhook, checking
before each POST the webhook's cooldown, that it was not removed since the pass began, and
the key's history in `loom.memory_versions` (the event of a removed webhook or an erased
key is marked dead), and appends every outcome in one insert: `delivered`, `pending` with
its next attempt, or `dead`. Attempt rows hold event ids and counters only, so an erasure
that deletes an event while a pass is in flight leaves nothing a later pass can send. An
outbox insert that fails never fails the write. During a rolling upgrade an N-1 replica
writes no outbox rows ([rule 22](rolling-upgrades.md#the-rules)).
[Change webhooks](../features/memory/writing.md#change-webhooks) has the caller's view.

## Invariants

- Every new `memory` or `memory_embeddings` version carries every persisted column
  (`MEMORY_PERSISTED_COLS` and `build_embedding_row` in `rows.py`).
  `insert_memory_versions` (`check_memory_rows`) refuses a partial row or an unknown
  column.
- A new `loom.memory` column goes into `memory_versions` and `memory_versions_mv` in the
  same migration.
- `actor` and `source_class` are stamped by the server on every write path
  (`server/memory/app/provenance.py` `writer_actor`, `server/memory/domain/provenance.py`
  `source_class_for`). A request may only
  downgrade to `derived`, `external` or `imported`. One write path sets an actor that is
  not the caller's: a worker subject's upload inside a proved turn on an assigned source
  ([who a copy names](document-sources.md#a-worker-subjects-turn)).
- A worker with no auth context writes as its pipeline actor (`pipeline_actor` in
  `server/memory/domain/provenance.py`). `worker:<name>` is a kind no token maps to:
  `trust.actor_for` yields only `human:` or `process:`. `profile.structured` and the
  worker's `users_behind` trust a profile row only when its `actor` is
  `worker:structured-profile`, so a caller who writes the profile key with `memory.set`
  cannot forge a served profile or mark a user current.
- The link pass's revision of a memory's text after a rename keeps the row's `actor`
  (the row stays its writer's: a code-namespace member may still revise and delete the
  rule they wrote) and never raises its `source_class`: an `asserted` row becomes
  `derived`, since the text is no longer what the writer stated, and every other class
  is kept, so an unattested `external` row stays out of `memory.ask` synthesis. Its
  audit row names `process:code_rename`.
- No automatic path retires a row behind one of lower standing: the pair is flagged for
  review ([standing](#standing-of-a-retiring-row)). A write that names its row, and a
  writer's keep in review of the rows it was shown it replaces, are not held to it.
- A `high`-sensitivity row and a non-searchable type have no embedding row.
- Every vector leg filters `embedding_dim > 0`.
- Merge, duplicate and pinned rejection are decided before the insert; only the LLM
  judge may run after it.
- The memory ops addressed by an org-wide id answer a row the caller cannot reach as a
  missing row, never a 403: `memory.get_by_id`, `memory.update_by_id` and
  `memory.verify` (by id) resolve the id's namespace through `authz.row_reach` before the
  read; `memory.redact` checks `authz.row_in_scope` after it
  ([row-scoped operations](security.md#row-scoped-operations)).
- A projection failure never fails the primary write.
- Writes are not transactional across tables; bulk writes and cross-namespace promotion
  are not atomic.
- Loom deletes only what its writer asked to delete
  ([retention](../concepts/memory.md#retention)). The memory retention window is a
  removal the operator or a namespace's administrator asks for. One path retires
  documents nobody asked it to: the copies of a source assigned to a worker subject, once nobody has
  verified its connection within the copy age bound
  ([copies of a connection nobody verified](document-sources.md#copies-of-a-connection-nobody-verified)).
- A table that can hold memory content is in `_CENSUS`, or in `STEP_ONLY_TABLES` with its
  reason.
- Canonical authentication registries are in `CANONICAL_OWNER_TABLES`; their owner
  lifecycle erases them by canonical sign-in subject, independently of memory `user_id`
  and namespace erasure.

## Source entry points

| Path                                                                                                                                                            | What                                                                                                |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `server/memory/api/models_*.py`, `server/memory/api/ops_*.py`                                                                                                   | Wire models; op declarations.                                                                       |
| `server/memory/app/write.py`, `server/memory/app/set_commit.py`                                                                                                 | `handle_memory_set` and its `_set_*` phases.                                                        |
| `server/memory/app/update.py`                                                                                                                                   | `memory.update`, `memory.update_by_id`.                                                             |
| `server/memory/app/extract/handler.py`                                                                                                                          | `set_from_messages`.                                                                                |
| `server/memory/app/bulk_set.py`, `server/memory/app/bulk_rows.py`, `server/memory/app/bulk_verdicts.py`                                                         | `bulk_set`, its rows, `apply_bulk_verdicts`.                                                        |
| `server/memory/app/memory_import.py`, `server/memory/domain/memory_import.py`, `server/memory/store/categories.py`                                              | `memory.import`, its keys and outcomes, and the category links it shares with `assign_category`.    |
| `server/memory/app/pipeline.py`                                                                                                                                 | `DEFAULT_PIPELINE`, `register_step`, `run_pipeline`; its text rules are in `server/memory/domain/`. |
| `server/memory/app/{conflicts,conflict_resolver,key_supersession}.py`, `server/memory/workers/conflict_resolver.py`                                             | Verdicts, the conflict resolver and supersession.                                                   |
| `server/memory/app/search/`, `server/memory/app/retrieval/`, `server/memory/domain/search_sql.py`                                                               | Search phases and leg SQL.                                                                          |
| `server/memory/store/`                                                                                                                                          | `rows.py`, `inserts.py`, `reads.py`, `lifecycle.py`, `history.py`.                                  |
| `server/memory/app/consolidate.py`, `server/memory/app/id_liveness.py`, `server/memory/store/consolidation_runs.py`                                             | `memory.consolidate` and its run ledger; whether a memory cited by id is live, merged or gone.      |
| `server/memory/app/{after_write,projections,projection_failures}.py`                                                                                            | Fail-open projections.                                                                              |
| `server/memory/app/{set_entities,edge_links,edge_repair,graph_holders,triple_projections,triple_follow}.py`                                                     | A point write's entities, edges and triples, the holder reads they fence on, and the triple follow. |
| `server/erasure/app/saga.py`, `server/erasure/store/`, `server/erasure/workers/recovery.py`                                                                     | Erasure.                                                                                            |
| `server/memory/domain/rollback.py`, `server/memory/app/{namespace_rollback,snapshot_rows}.py`, `server/identity/app/{namespace_rollback,namespace_snapshot}.py` | Rollback, snapshot, restore.                                                                        |
| `server/observability/audit.py`, `server/insights/domain/audit_checkpoints.py`, `server/insights/workers/audit_verifier.py`                                     | Audit.                                                                                              |

## Related

- [Memory](../concepts/memory.md), [writing memories](../features/memory/writing.md),
  [conflicts and refusal](../features/memory/conflicts-and-refusal.md),
  [retention and erasure](../features/memory/retention-and-erasure.md),
  [history and provenance](../features/memory/history-and-provenance.md).
- [ClickHouse](clickhouse.md), [LLM architecture](llm-architecture.md),
  [coding-session control](coding-session-control.md), [entity identity](entity-identity.md).
- [Operations reference](../reference/operations.md#memory).
