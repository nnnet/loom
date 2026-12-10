# Rolling upgrades: builds N-1 and N side by side

Every Loom process is a full replica behind one URL, and an upgrade replaces them one at
a time. For the length of a rollout, and again during a rollback, the previous build
(N-1) and the new one (N) serve the same clients against the same ClickHouse, on N's
schema. These rules keep that safe. The operator procedure is in
[upgrades](../operations/upgrades.md).

An insertion fence cannot coordinate a writer that does not take it. The
[memory writer fence cutover](../operations/upgrades.md#memory-writer-fence-cutover)
drains older serving and background writers and settles their bounded sends before
the source-head guarantee applies.

Retirement of an N-1 participant also requires its authority-store work to settle.
Under Postgres, a client without participant session tags is recertified only
after all generic `loom` authority backends are absent, including idle pools.
Stop and drain those legacy clients before the final retirement census; tagged
participants can remain live. ClickHouse-authority recovery uses the verified
deployment's ClickHouse checks. Neither path treats an unknown authority as empty.
See the [participant lifecycle baseline](cells.md#participant-lifecycle-baseline).

## The first release after 1.4 needs a full stop

The upgrade from 1.4 to the first release after it stops every process of the old build
before the new build boots. A patch carries no migration, so every 1.4 build ends at
migration 119, and the release after the line starts at 120. The new build's migrations run
at its first boot under the migration lock, as on every upgrade, and the upgrades after it
roll under the rules below again. This holds under the ClickHouse authority and the Postgres
authority alike, from any 1.4 build: rule 185 asks for v1.4.2 only against rows an older
process stores after its migration, and none runs then. The steps are in
[the full stop from 1.4](../operations/upgrades.md#the-full-stop-from-14).

The rules spread a change over several releases so that N-1 can serve beside N: a new
table's writers in one release, its readers in the next, the old table's drop after that.
The first release after 1.4 ships such changes whole, with no release between them to carry
their earlier halves, so a 1.4 process serving beside it would read tables the new build no
longer writes or has dropped. One short stop takes the place of those release boundaries. A
rule below that names a step for a later release stays as written: for this one upgrade the
full stop covers it.

## The rules

1. **Migrations are additive** and run at boot under the migration lock. N-1 keeps
   reading and writing every table it knew (`tests/unit/test_migrations_additive.py`).
   N-1 booting on N's schema logs one WARNING naming the migrations it does not carry
   (`server/boot.py::warn_newer_schema`) and serves.
2. **A version row keeps columns its build does not know.** `loom.memory`,
   `loom.shared`, `loom.memory_embeddings`, `loom.session_summaries`,
   `loom.entity_summaries` and `loom.documents` are `ReplacingMergeTree(version)`: the
   newest row replaces the whole previous one. Before each insert into them, `ch.insert`
   fills every stored column outside its build's row builder from the newest stored
   version of the row's key (`server/core/rmt_carry.py`), so N-1's touch, revision or
   tombstone keeps the values N wrote to N's new columns. This costs a cached lookup
   while every build agrees with the schema, and one extra keyed read per insert while a
   newer column exists.
   A moved document's row is a new key (its new namespace). A move N-1 makes after N's
   migration added a `loom.documents` column fills that column from the new key's newest row
   (a document deleted there, or the column's default), not from the source's: the copy
   lacks that value for good, and a restore of the source, whose deleted row keeps it,
   brings it back there. A move N makes builds the row with every column; its chunks and
   table rows are copied with `SELECT *` and keep every column.
   - Each process checks `loom._migrations` and the carried tables' metadata time
     in the background each time it renews its acknowledgement (every 7.5 s, below),
     and then re-reads the column lists.
   - A write that took the lists before the `ALTER` would still drop the column. So
     each process acknowledges the lists it carries by in `loom.carry_acks` (a
     fingerprint per carried table), once no write that took older lists is in flight,
     and a booting process waits, after its migrations and before it serves, until every
     other live process acknowledges the schema it now has (`await_acks`, 120 s, or
     `LOOM_CH_TIMEOUT_WRITE_S` + 60 s when that is longer, then the boot fails naming
     them). A process killed without withdrawing can leave a carried INSERT running after its acknowledgement expires, so each carried query
     id names its process, and the boot also waits while `system.processes` on any
     replica shows a carried insert of a process that no longer acknowledges (when it
     cannot read them, while such a process acknowledged within the longest an insert
     can run). A process withdraws at shutdown (acknowledges no table) only once no
     carried write of it is in flight or pinned, and the boot also waits for a
     withdrawn process whose carried insert still runs. N therefore writes a new
     column only once no writer that would drop it is left. The acknowledgement gates the writes: a carried
     write runs only while this process's last published acknowledgement is younger
     than 15 s (half the 30 s a boot counts it for). Otherwise (never enrolled, a failed
     publish, a pause past expiry) the process publishes, re-reads the lists and
     publishes again before writing, and refuses the write (503, retryable) when any
     step fails, as it does when it cannot read the lists. The watcher re-publishes
     every 7.5 s, so a write rarely renews it, and concurrent writes that find it stale
     wait for one renewal. ClickHouse fences each carried batch on arrival: it is sent
     as `INSERT … SELECT … FROM input(…)` whose `WHERE throwIf(…)` refuses it when, as the
     query starts, the table has a stored column outside the lists the rows were built
     against: a request held in transit (a proxy, a retry) past an ALTER lands no row,
     and the write answers 503 and is retried with fresh lists. A query that started
     earlier is bounded by its `max_execution_time` (60 s when the write class has no
     limit); the guard reads the receiving replica's metadata. Each batch also carries a
     start deadline on the server's clock (send time + 15 s, the clock measured from this
     process): one that starts later is refused, so a request still in transit can start
     only until then. A write that ends in an error or a cancellation after a send stays
     in flight, no newer lists acknowledged, until the server's clock passes its deadline
     plus its `max_execution_time` (when no query of it can run or start); once the
     deadline has passed, `KILL QUERY … SYNC` and a count of 0 in `system.processes` on
     every replica release it earlier. A held write whose queries cannot be counted shows
     on `/v1/health` as `carry_write_pinned`. The acknowledgements keep old writers
     from meeting that refusal during a rollout; the guard makes a late one harmless. It
     costs a carried insert about 5 ms at p50. This fails closed: while
     `loom.carry_acks` cannot be written, every carried write (`memory.set` among them)
     answers 503.
   - A new key's row leaves the column out, so ClickHouse computes its `DEFAULT`.
   - Only state columns may be added to these tables. A column derived from the value
     goes stale when N-1 revises the value, so one that must exist records what it was
     computed from (for example the `content_sha256` it describes), and N can tell it
     is stale.
   - A hand-written `INSERT … SELECT` with a column list is not carried. Only operator
     commands (`loom reembed`) write those; run them when one build serves.
3. **New enum or status values:** N ships readers that accept them, and only N+1
   writes them. N-1's Pydantic `Literal` would answer 500 on a value it does not know.
   A projection failure's name is a plain string that N-1 already tolerates: its repair
   worker leaves a name it does not know active as `unsupported_projection`. So N records
   a triples repair that failed after its insert as `entity_triples_repair`, not
   `entity_triples`, which N-1 would replay by inserting the triples again. A replay of
   an `entity_triples` failure that inserts them and then fails its repair keeps the
   failure: one mutation records that they landed and moves its `entries` and `results`
   to keys N-1 does not read, so N-1 refuses it (no entries) and leaves it active. An
   `entity_edges` failure N records for a revision that kept the row's value names the
   pairs the row already linked in `edges_linked_pairs`, and N's replay writes none of
   them. N-1's repair does not read the key: it observes every pair of the list, so each
   pair the row already linked gains one observation. N writes a failure's `abandoned`
   status because N-1 reads that status as a plain string and lists only `active` ones;
   the `status="abandoned"` list filter works only on N
   replicas. The conflict resolver's owed follow is `triples_follow_owed`, not
   `triples_follow_rows`, for the same reason: N-1's follow does not check that the
   loser is still retired. While N-1 leads, its repair re-reads every failure whose
   name it does not know on every pass (oldest first, each answered
   `unsupported_projection` and left active), so they take places in its batch
   (`LOOM_PROJECTION_REPAIR_MAX_FAILURES_PER_PASS`); past that many, N-1 replays
   nothing else until an N replica leads.
4. **Wire formats** (cursors, session and run ids, worker resume cursors, JSON stored in
   rows): N reads the old and the new format, and only N+1 writes the new one. Exception:
   a cursor for a request N-1 answers for `namespace` alone (a `knowledge.list` naming
   `namespaces`) is new in N, and each build refuses the one the other wrote (rule 12); so
   is the folder cursor of a `knowledge.list` with `delimiter`, a list N-1 answers by time.
   The `code_ingest` resume cursor names each cut as `org/namespace` in N; the other
   build finds no entry of that name and serves its entries in configured order for
   that pass. The `knowledge_source_retire` resume cursor carries the copy age scan's
   position in N, after the org hash in its second string. N-1 reads that string whole
   as the queue's position, where it sorts as the hash does, so its page is the same; it
   writes the cursor back without the scan's position, and N's scan starts over
   (rule 81). The `adoption_telemetry` resume cursor appends the last processed snapshot
   timestamp after the report window. The suffix preserves N-1's report window comparison.
   If N-1 advances the report cursor, N can send a snapshot on its next pass.
   The re-extraction's progress record (the `extractor_stamp` row's detail in
   `code_index_state`) names in N the last path healed (`through`) and the language families
   healed (`languages`). N writes both at once, an exception to this rule that is safe
   because N-1 ignores `through` and reads `languages` as the families it would compute
   itself, the families whose stamps moved. N places a file's lines during its re-extraction
   only by a record N wrote; one N-1 writes names neither field: N holds every file and
   starts the heal again at the first path, so the path it records covers no file N-1's
   index skipped. When N-1 and N run the same extractor stamp, N-1 continues N's heal at the
   index N records; when they do not, each build restarts the heal onto its own stamp, and
   until N-1 records its restart (and for up to the five minutes N keeps a state read) N
   places lines on the rows N-1 rewrote in files N's record covers, the same gap as the rows
   of the commits N-1 ingests. The edge walk N starts after a walk that re-derived symbols
   is a record of the same fields whose `stages` name `edge` and `guard`, and it moves no
   stage key until it completes. N-1 on the same stamp continues and completes it, and a
   symbol walk that N-1 completes has no edge walk; on another stamp N-1 restarts the heal
   from the recorded keys, as it does mid-walk.
5. **Signing keys:** rotate with `--activate-in` of at least twice the slowest keyring
   refresh interval (the command refuses less), so no process signs with a kid an N-1
   replica cannot verify yet.
6. **Workers:** one leader runs them, elected by a ClickHouse lease. Workers stay
   idempotent under one overlapping in-flight statement, since there are no fencing
   tokens. An older build leaves the lease to a newer one only when their schema
   versions differ (each build's last migration number): a code-only release never
   hands over, and the old leader keeps the workers until it stops. Either way the
   order replicas are replaced in does not matter. Under the Postgres authority every
   workers pod also runs the code workers that read an entry's mirror over the entries it
   owns ([entry shards](../operations/code-index-operations.md#entry-shards)), and those
   never hand over: a pod of the older build runs its entries beside the newer schema until
   it is replaced. That is safe for the same reason an older leader may keep its workers:
   each run holds its entry's or repository's lease or writes what a second run repeats
   harmlessly, as a `code.refresh` on a web pod of either build already runs one entry's
   ingest, link recheck and anchor follow, and rule 4 covers the code index rows and cursors
   two builds write.
7. **Settings:** a removed setting warns at boot rather than refusing to start. A new
   setting's default accepts what N-1 is configured with.
8. **Retiring a column or table:** stop using it in N, drop it in N+1 or later.
9. **Replica-wide state lives in the deployment's stores, never in a process.** Anything a
   replica must agree on (leases, runs, the conflict resolver's queue, the similarity
   calibration, the frontend bundle of every live build) is in a ClickHouse table, so a
   request can land on any replica of either build. Under the Postgres memory authority
   ([storage authority](storage-authority.md)) Postgres holds the memory heads, the
   revision journal, the deliveries, the scope generations and the requests'
   `Idempotency-Key` records, and N and later read and write them there (rule 33); the
   ClickHouse rule holds for everything else. The one exception is the bytes of document
   originals with `LOOM_DOCUMENT_OBJECT_STORE=s3`: they live in an S3-compatible bucket
   that every replica reads the same way, and the catalog row naming each object is in
   ClickHouse. A build that does not read that row's location answers such a download 410
   and cannot erase such an object, so the store is switched on after the rollout, and no
   rollback goes past this build while rows name objects.
10. **A `task.create` key's exclusion holds only among N's replicas.** `task.create` with an
    idempotency key holds a lease on the poster and its key (`_one_create_per_key`) and
    inserts under the key's dedup token (`insert_created_task`); the coverage watch's
    ready-event delivery holds one on the event's task id (`insert_ready_event`). One
    whose lease ran out before its insert can still race the next, so both insert under
    one dedup token (named by the same poster and key, or the event's task id) and
    storage drops the later row. An erased row's token can outlive it and drop a new row
    too: with nothing stored, the row goes in again under a fresh token. The build before
    takes the delivery's lease and writes its token too, so deliveries exclude across
    builds. Creates do not: the build before names the create's lease and token without
    the poster, so neither build's create of a key excludes the other's, and racing they
    can store two tasks. A build that looks a key up without the poster answers another
    poster's task to a create with the same key until it stops serving.
    Each task is whole (its event and its lease row) and claimable: a create of N cut
    off after its task row is finished by its retry, which under the key's lease writes
    the created event the first one left out, and by the lease sweep, which writes its
    lease row after its grace. The created event takes a fresh seq, so cursor readers
    deliver it, unless the task has events since: then it goes just before the first of
    them and is history only. A first create that was only
    stalled past its lease, or cancelled while its insert ran on, can still land its own
    event. Both inserts carry one token, the task's (`insert_event`), so storage keeps
    whichever lands first. Past the dedup window both can be stored: the backfill is
    marked `backfilled` in its patch, and N's readers drop it when the task has an
    earlier created event, so history shows one creation and a cursor delivers at most
    one. A reader that passed the first one's seq before it landed and reads the
    backfill after misses the creation, as it misses any event landing behind it. A retry
    that reads an N-1 create's task between its row and its event logs such a backfill
    too. N-1's readers do not drop it; that ends once N-1 stops serving.
11. **A link N adds is not yet complete.** N links each value to the triples and edges
    it stated (`entity_triple_rows`, `entity_edge_rows`); N-1 links only keys, just after
    it writes the row. So a value with no row link still holds by its key link when that
    link is no older than the value and no row of the key links the fact, and a close N
    runs keeps what an N-1 row states. A key that rows of both builds link to one fact
    reads as N's: there an N-1 row can lose that fact until it is stated again.
12. **A request field N adds is ignored by N-1** until N-1 stops serving: it answers the
    call as if the field were not sent, naming it in `ignored_args`. So `memory.restore`'s
    preconditions `if_superseded_by` and `only_if_superseded` (the dashboard's Undo sends
    them) do not hold on an N-1 replica, which restores a deleted row or one retired
    behind another memory, and the `relations` of `memory.set`, `memory.update` and
    `memory.update_by_id` are dropped there, so that write graphs none of the facts it
    names. The `entities` of `memory.update` and `memory.update_by_id` are dropped there
    too: that revision copies the replaced value's list, pairs the names it mines from the
    new text, and removes no link of an unchanged value. `memory.get_by_id`'s
    `omit_high_value` does not hold there either: N-1 answers a `high` row with its value
    and hash, and audits that read as a sensitive one. `memory.verify`'s `if_match_sha256`
    does not hold on an N-1 replica, which attests or revokes the row it reads.
    `namespace.register_category`'s `if_match_sha256` does not hold there either: N-1
    replaces the category unguarded and takes no claim on its name, so its write can also
    land between an N replica's check and insert. Its answer names the field in
    `ignored_args` and carries no `written`, which is how a caller tells: N answers
    `written` as `true` or `false` on every path, and each client decodes a missing
    `written` as no value, never as `true`. N's conflict
    resolver does not read the `memory.unsupersede` record of an Undo made on an N-1
    replica, or before the upgrade: it carries neither the restored hash nor the restore
    version. The restored row then reads as a statement made at the Undo, newer than the
    memory it was retired behind, so a confident update verdict can retire that memory
    although the person kept both. Pinning it prevents that.
    N-1's `knowledge.list` rows carry no `namespace`, on any list; one naming `namespaces`
    lists `namespace` alone there, and each build refuses the cursor the other wrote for
    such a list, so a client paging it starts again.
    N-1 ignores `assigned_to_me` and `filed_by_me` on `knowledge.reports.list` and
    names them in `ignored_args`, so an admin is answered the unfiltered queue there; its
    answer carries no `truncated`, and it refuses a caller below admin with 403.
    N-1 also ignores `group_by` and `target_version` there and names them in
    `ignored_args`: it answers the flat list and no `targets`, and the reports about
    every revision of the item. Neither field stores anything.
    `memory.set`'s `if_match_sha256='absent'` uses an existing, nonempty precondition
    field. A build without this meaning refuses it as a hash mismatch, including on a
    missing key, instead of storing an unconditional write. First creation may therefore
    answer 409 while such a build serves; clients must not retry without the condition.
    Ordinary content hashes still work across builds, and rollback needs no data change.
    `memory.copy_rule.run`'s `dry_run` and `revision` do not hold on an N-1 replica, which
    answers a preview and writes no memory: a run sent there proposes nothing, and its
    answer names both fields in `ignored_args`.
    `memory.search`'s `reviewed_only` does not hold on an N-1 replica, which answers
    unfiltered hits and names the field in `ignored_args`: a caller that needs the filter
    reads that list, as `loom memory-search --reviewed-only` does. A page parked by such
    a search carries the key `reviewed_only`; N-1 serves that page without reading the
    key and checks no review on it.
    `knowledge.source.worker.put`'s `tags` are not stored by an N-1 replica: a copy a
    turn uploads through it carries its source's three tags alone until the document's
    next revision is uploaded, so the server is upgraded before the worker.
    `knowledge.list`'s `tags_none` does not hold on an N-1 replica, which lists the
    documents carrying those tags too and names the field in `ignored_args`: a
    repository's list of attached documents answered there also shows the documents
    made from the repository's Markdown files. Nothing is stored, so a rollback leaves
    nothing behind.
    `knowledge.list`'s `delimiter` does not hold on an N-1 replica, which answers a list by
    time of every document under the prefix, with no `prefixes`, and names the field in
    `ignored_args`; `knowledge.get`'s `lines` does not hold there either, which answers the
    whole document with no `line_count`. The Python and TypeScript SDKs raise
    `NotAppliedError` on such an answer. N-1 refuses N's folder cursor, and N refuses with
    `CURSOR_ORDER_CHANGED` the cursor by time N-1 wrote for a call that sent `delimiter`,
    so a client paging a folder across replicas starts again. Neither field stores
    anything.
    `memory.set_from_messages`'s `proposed` and `expire_offered_before` do not hold on an
    N-1 replica, which names them in `ignored_args`, serves the capture's facts as before
    and expires nothing; an N-1 worker that replays a request N queued with them ignores
    the fields and serves its facts too. `memory.proposals`'s `mine`, `offered_before`
    and `corrected` are named there as well, and its answer lists every proposal the
    caller may list, with no `expiring_3d`, `corrected_7d` or `capture_ttl_days`. N-1
    lists and counts the session memories N holds for their writer's review to every
    caller that may list the namespace's proposals, and serves none of them. N-1 refuses a `memory.proposal_decide`
    with `decision: "reopen"` with a 422, and a writer's decide below admin with a 403.
    N stores a held capture over a key that holds a fact, at the key or at a sibling key
    of it, under its own sibling key with `conflict_with` naming the rows that hold
    them; N-1 refuses that capture as `review_required` where the key itself holds the
    fact, and stores it waiting at the key where only a sibling does. N-1's listing
    serves no `replaces` or `flagged_total`, and its keep of such a capture flags every
    peer, as it does for any accepted proposal, where N supersedes the writer's
    replaced rows (`kept_in_review`). An N-1 replica that reads
    the audit reason `kept_in_review` shows it as stored. N derives each listed
    proposal's `said_by`, `stage` and `label` and the page's `legend` per read; N-1's
    listing serves none of them, so the plugin's list prints no label or legend from it
    and its relay names no kept memory as now recorded as the user's decision.
    A row N stores in these paths is an ordinary proposal, or an `active` row with no
    attestation, so a rollback leaves nothing N-1 cannot read.
    A `demote` row of a `memory.apply` answer from an N-1 replica carries no `confidence`
    or `confidence_after`: a client reads the row as not stating them, and
    `loom memory apply` prints no confidence on it. Nothing is stored, so a rollback
    leaves nothing behind.
13. **A name N spells differently is a different node.** N keeps combining marks and
    NFKC-normalises an entity's name (`दिल्ली`, `İstanbul` as `istanbul`); N-1 split them
    into fragments (`द ल ल`, `i stanbul`). ASCII names spell the same in both, and so do
    Latin ones but for compatibility characters, which N folds and N-1 keeps (the
    ligatures `ﬁ` and `ĳ`, full-width letters, superscripts, fractions, `ª`, `º`, `ſ`).
    For the other scripts the two builds write separate nodes until N-1 stops serving,
    and a node N-1 wrote keeps its fragment name until a write states that entity again.
    N also keeps apart names that N-1 merges on spelling alone: two different identifiers
    (`decisions.py` and `decision.py`) and names whose numbers differ (`windows 10` and
    `windows 1.0`). N-1 keeps folding a new such mention into its look-alike until it stops
    serving; N splits a stored fold the next time a write names that mention.
    N keeps a final "s" that is not a plural ending (`tomas`, `kubernetes`), which N-1
    cuts (`toma`, `kubernete`), so the two builds write separate nodes for such a name
    until N-1 stops serving. N's lookups by name match both spellings. Given the bare name
    (`Tomas`), N-1's `facts.list`, `facts.related` and `memory.timeline` match both as
    well, because they also try the name in lower case. Its `facts.traverse` walks from
    the cut spelling when that one has edges, else from the name in lower case; its
    `facts.path` and its `memory.search` entity filter find only the cut one. A
    single-valued fact N writes for `tomas` leaves open the value a row holds for `toma`,
    which N-1 would have closed: both stay current until the row that states the older one
    is superseded, expires or is deleted.
14. **An erasure N-1 runs misses the tables N adds.** N-1's saga and its census do not
    know `entity_triple_rows`, `entity_edge_rows` and `entity_type_rows`, so an erasure
    it runs during the rollout leaves their rows in its scope and still records the saga
    `completed`. Once N-1 stops serving, re-verify the erasures completed since the
    rollout began:
    `loom erasure-re-verify --completed-since <rollout start> --resume` deletes, in each
    one's scope, the rows of those three tables whose memory has no live row and no row
    written since the saga's census (orphan row links). Of the saga's steps it runs two
    again: `read_receipts.delete`, bounded to the receipts that landed after the saga's
    census ([read receipts](read-receipts.md#erasure)), and `shared_versions.delete`,
    bounded to the versions stamped before that census (rule 158). It touches nothing
    else:
    data written in the scope after the erasure finished, its links included, stays,
    tombstoned by `memory.delete` or not.
15. **A marker N writes in a column N-1 reads is not one N-1 reads as its own.** The
    conflict resolver's queue lives on `memory_embeddings.conflict_checked_at`, where an
    N-1 with the per-write judge on reads the epoch itself as a judgement it owes and
    re-runs it. N writes `00:00:01` (owed) and `00:00:02` (judged), which N-1's
    statements read as settled (they match the epoch exactly); N treats N-1's epoch
    marks as owed once N-1's own settle had a minute. N-1's Python is wider: its
    `is_mark` takes any time before 2000 as its pending mark, so where N-1 runs its
    per-write judge (`LOOM_MEMORY_CONFLICT_JUDGE`, off by default) its settle of a row it
    wrote can stamp its settle time over N's mark on that row; N then reads an older
    build's verdict, owed again only while the row is `conflicted`, and that one row may
    go unjudged. While N-1 holds the worker lease (a code-only release keeps it until it
    stops) N's marks wait, and the first N leader judges them. A pin is the other way
    round: N's `memory.pin` holds the key's write lock, N-1's does not, so during the
    rollout an N-1 pin racing an N retirement can leave the pinned row's vector
    superseded until the row's next write (or `loom reconcile-status`).
16. **A triple row N-1 writes arrives at its whole second.** N-1 does not set
    `entity_triples.seen_at` (migration 067), so its rows take the column's default,
    their `last_seen` second (`.000000`). Two values of a single-valued relation
    starting the same day and arriving in the same second, one from each build, then
    order the N-1 row first, whichever arrived later; the next write of either fact
    orders them again.
17. **N-1 does not know N's retirement intents.** A user erasure N-1 runs deletes no
    projection failure (N-1 erases them by namespace only), so a point-write retirement
    intent naming that user in `retired[]` stays until N erases the user again, or the
    intent is resolved and its TTL ends it. A projection repair on N-1 leaves every projection kind N adds
    (rule 3), `triples_follow_owed`, `entity_edges_drop_undeclared`,
    `entity_edges_restore` and `sensitivity_facts_owed` among them, active
    as `unsupported_projection`; N's repair replays them once N-1 stops serving.
18. **A new revocation key** (such as SCIM's `SCIM_PREFIX`): N-1 does not read
    it, so a token it revokes still works on an N-1 replica. The feature that writes
    it is turned on only once no N-1 replica serves: SCIM provisioning
    (`LOOM_SCIM_TOKEN`) after the whole rollout.
19. **A new access rule** (such as collections, [sharing](sharing.md)): N-1 does not
    know that a `col-` namespace opens only through grants, so an org admin's wildcard
    token reads one on an N-1 replica, and a personal collection is one too. An end-user
    token is refused there (N-1 has no key for its `kid`), but on N its first `@me` write
    creates a personal collection. N-1 also rewrites a document (a metadata edit, a
    delete) without the provenance columns, so a user erasure would miss that version; it
    registers a `col-` name that N refuses (the boot warning lists the first 20); and it
    resumes a user purge without purging (it reads no `purge` column). Collections are
    created (`collection.create`, which N-1 does not serve) and end-user issuers
    registered (`LOOM_JWT_END_USER_ISSUERS_JSON`) only once no N-1 replica serves.

20. **Saved conversation messages:** older builds can compact concurrently saved
    turns and rebuild embeddings without carrying their saved state. Clients use
    `conversation.save_message` only once every serving replica runs the build that
    preserves saved messages. A rollback pauses saved-message writes and compaction
    until every replica supports that state again.
21. **An extraction policy** (`extraction_policy.set`): N-1 does not read
    `loom.extraction_policies` and extracts without it. Set a policy only once no N-1
    replica serves. A rollback leaves the rows in place but no replica applies them
    until the build that reads them is back.
22. **A new side effect of a write** (such as memory webhook events): N-1 does not
    perform it. A memory write served by an N-1 replica leaves no
    `loom.memory_webhook_outbox` row, so it sends no event, and an erasure saga run by
    N-1 has no step for the outbox and its census does not count it. Webhooks are
    registered (`webhook.register`) only once no N-1 replica serves, so no outbox row
    exists while an N-1 replica can complete an erasure. A rollback to N-1 after webhooks
    exist leaves the outbox rows written before it: N-1 never reads or erases them, and
    they leave the disk within about 4 days (the outbox is read for 3 days and drops a
    day's part once its last row is 3 days old). Rolling forward again, N's worker sends
    none of an erased user's events, because it skips an event whose key has no history
    left in `loom.memory_versions`, which every build's erasure deletes.
23. **Assistant-turn learnings** (`memory_extract_agent_learnings`): N-1 does not
    erase `loom.learnings_supporters`, where a user's quotes behind a bot's rule live,
    and on `learnings.review` it promotes an `assistant_turn` candidate as the
    approver's own memory. Turn the setting on, and review `assistant_turn` candidates,
    only once no N-1 replica serves. Before a rollback, turn it off and delete the rows
    of `loom.learnings_supporters` and the `assistant_turn` rows of
    `loom.learnings_queue`
    ([extraction](../features/memory/extraction.md#rules-the-assistant-states-about-itself)).
    N-1 has no per-agent filter on knowledge reads, so after a rollback it serves a
    promoted bot rule to every agent in the namespace. To keep a rule to its bot,
    delete the documents tagged `source-kind:assistant_turn` with `knowledge.delete`
    before the rollback; otherwise accept the wider serving.
24. **A namespace guide** (`namespace.guide_set`): N-1 does not serve the guide ops,
    shows no guide in `namespace.browse`, `namespace.get` or the session-start pack,
    and a namespace erasure it runs has no step for `loom.namespace_guides`. So
    `namespace.guide_set` answers 503 `OVERLOADED` while any live replica's schema
    version (`loom.instances`) is below 72, or no heartbeat has been read: no guide is
    written while an N-1 replica could erase its namespace. A rollback to N-1 after
    guides exist leaves them in place, and a namespace erasure N-1 runs then leaves
    them too; run that erasure again once N serves. `tests/unit/test_namespace_guide.py`
    checks the refusal; the mixed-version gate does not. The gate counts the
    deployment's processes (`loom.instances` of its kind): an older process outside it
    on the same ClickHouse, such as a branch server, is not counted.

25. **Platform-admin bots** (`loom.machine_identities.platform_admin`, migration
    `076_machine_platform_admin.sql`): the column's `UInt8 DEFAULT 0` reads 0 for every
    bot made before it. N-1 refuses an admin bot's exchange but accepts a flat admin JWT
    issued by N, and its SSO account routes lack the human-only check. Both OAuth admin
    exchanges and `loom mint-token --platform-admin` therefore refuse until a fresh,
    nonempty fleet view shows every replica at migration 76 or later, including processes
    outside the deployment on the same ClickHouse. Neither path uses the kind-filtered
    replica cache. OAuth answers 503
    `temporarily_unavailable`; the CLI refreshes the fleet before minting and prints no
    token when it is unreadable or contains an older replica. Register and use such bots
    only after the rollout. Before starting any N-1 replica for a rollback, disable admin
    bots and revoke every standalone CLI-minted admin subject or token. N-1 writes the
    column back to 0 when it disables or replaces a bot.

26. **A bot's longest token** (`loom.machine_identities.max_access_token_s`, migration
    `077_machine_access_token_ttl.sql`): the column's `UInt32 DEFAULT 3600` reads an hour
    for every bot made before it. N-1 ignores a request's `expires_in` and issues an hour,
    its `/v1/admin/bots.create` refuses the field (422), and when it saves a bot (a disable,
    a replace, a namespace release that drops one of its roles) it writes 3600 back. This
    can lengthen a token requested or capped below an hour, or shorten one allowed longer.
    So `create_bot` (the admin route and `loom bot create`) refuses a maximum other than
    3600 until a fresh fleet view shows every replica, in every deployment, at migration 77
    or later; an unread or empty view (no server registered yet) refuses too. A request's
    `expires_in` needs no gate: N-1 answers it with an hour. After a rollback, reapply each
    maximum once N serves again (`loom bot create --replace` with the bot's key or trust and
    roles as registered, which also ends its tokens). The mixed-version gate does not check
    this rule.

27. **An erasure saga's audit actor** (`loom.erasure_requests.actor`, migration
    `081_erasure_request_actor.sql`): N-1 inserts ledger rows without the column, so a
    saga it checkpoints reads `''` afterwards, and a later resume by N names the resuming
    process (`erasure-recovery-worker` or the CLI command) on its failed and completed
    rows instead of the principal that asked. N-1 also still writes the body's
    `requester` as the `actor` of the `erasure.*` rows of a request or export it serves,
    or of a saga it resumes. No gate holds the rollout: the cost is the actor named on
    those audit rows, nothing is lost or refused, and it ends once no N-1 replica serves.
    The mixed-version gate does not check this rule.
28. **A new document-source kind** (`recording` or `notion` in
    `loom.knowledge_sources.kind`): N-1 refuses to add one (`BAD_KIND`) and lists and
    inspects one like any source. Its `check` and `rotate` of one fail with a server
    error, since it has no probe for the kind. An N-1 sync worker that takes such a
    source's turn reads it as a shared folder: the credential is not a service account
    key, so the turn ends `credential_invalid` before any request and retires nothing,
    and the next turn by N writes the real status. An N-1 mining step keys a document by
    its revision alone, while N keys a `notion` document by its revision and text hash,
    so a hand-off between the builds mines a `notion` document again. No gate holds the
    rollout: the cost is that status, shown until N's turn, and those extra mining
    calls, and it ends once no N-1 replica serves.
29. **Typed datasets** (`loom.datasets`, `loom.dataset_rows`, migration
    `083_knowledge_datasets.sql`): N-1 ingests a file without its datasets and serves no
    dataset op. A dataset is served only while the source's live document row has the
    version it was published with, so a write or a delete N-1 makes of the source stops
    serving N's datasets as N's own would; N-1's delete or ingest of the source leaves
    their rows, which the source's next ingest or delete by N removes (a delete of a
    source already deleted included). A metadata edit N-1 makes of an ingested source
    carries nothing, unlike N's: its datasets stop being served, and the next ingest
    infers their types again, an earlier approval dropped; ingest the file again after
    the rollout to serve them, and approve again. An erasure N-1 runs does not know the
    two tables, so the rows N wrote in its scope stay and the saga still records
    `completed`: once N-1 stops serving, request the erasures completed since the
    rollout began again, which N's saga runs through every table. No gate holds the
    rollout.
30. **Extracted decisions in the model's words** (`loom decisions extract`, the
    document-source sync's mining step): N records a decision's reasons in the model's
    words and retires a row only when its support check finds it gone twice; N-1
    retires the extractor's row whose reasoning is not a span of the document. So an
    N-1 run on a document N mined (an operator's N-1 command, an N-1 replica's sync
    turn on a changed document, every changed document after a rollback) deletes the
    extractor's unpinned rows N wrote and tags its pinned, attested or acted-on ones
    `source-changed`, and writes its own. The rows are the extractor's own and the next
    run by N writes them again from the document; a `source-changed` tag stays until a
    run by N emits the key and finds it stated. No gate holds the rollout: the cost is
    that churn while N-1 serves, and after a rollback until the document is mined by N.
31. **A new shared-folder file kind** (`docx` in a `gdrive` source's `include`): N
    accepts the kind and writes it only when a caller names it; a config without
    `include`, and the dashboard form's default, take the four kinds N-1 knows. N-1 has
    no `docx` in its file-kind table, so it refuses to add a config that names it
    (`BAD_CONFIG`), its `check` and `rotate` of such a source answer a server error, and
    its sync worker fails such a source's turn before any request: the source's state
    shows status `failed`, error `KeyError`, nothing is retired, and the next turn by N
    syncs it. No gate holds the rollout: the cost falls only on sources whose config
    names `docx`, and it ends once no N-1 replica serves. After a rollback it stays for
    those sources, every file kind of them unsynced, until each is removed; a second
    source that names only `docx` beside one that names the other kinds (the way
    [document sources](../features/knowledge.md#document-sources) add a kind) confines
    that to the `.docx` files. N+1 may take `docx` by default. This departs from rule 3
    the way rule 28 does for a new source kind: holding `add` back a release would hold
    back every folder of `.docx` files, while the cost falls on the sources a maintainer
    opts in, ends with the rollout, and loses nothing. The mixed-version gate does not
    check this rule.
32. **A native document's pictures out of its export** (the `gdrive` sync's `docs`
    conversion): N drops each pasted picture's base64 reference definition from a native
    document's Markdown export; N-1 stores the export as it comes. A document N-1 writes
    is found by N on its next full listing, whose stored-revision read checks each
    stored text for such a definition, and converted again at the same revision. N
    writes every native document with a `text_sha256` in its metadata, so the mining
    step of either build, which keys a document carrying one by its revision and that
    hash, mines the converted text once; a document N-1 writes carries none and is keyed
    by its revision alone, which is new whenever N-1 writes; N-1 rewrites the document
    only when its file changes. No gate holds the rollout: the cost is the base64 a
    document N-1 writes holds until N's next full listing, and the check, which reads
    each document's stored text on every full listing, stays while a build that stores
    raw exports may serve. The mixed-version gate does not check this rule.
33. **The memory authority** (`loom.storage_authority`, migration
    `085_storage_authority.sql`; `schemas/pg_migrations/`): N records the deployment's
    authority at the first boot that runs its migrations (`LOOM_BOOT_MIGRATE`) and refuses
    to serve against another. A build before N does not read the record and writes
    `loom.memory` directly, so once a Postgres deployment is recorded every replica must
    run N or later, and it never rolls back past N. Postgres migrations follow rule 1:
    additive, applied at boot under an advisory lock, and a build at or after N serves on a
    later build's Postgres schema with a warning naming the files it does not carry ([Postgres
    migrations](../development/migrations.md#postgres-migrations)). The mixed-version gate
    does not check this rule.
34. **A user purge deletes the memory rows last** (`memory.retire`): N-1 has no
    `memory.retire`, and its `loom erasure-re-verify --resume` runs a user saga as a
    tombstone, so a user saga N started and N-1 resumes can keep the answers that quoted
    a summary, and a purge can end with the user's rows or the summaries built from them
    only tombstoned; resume user sagas N started from N. A saga's mutation tag names its
    step on N, so a step resumed across builds submits its mutation again; the
    statements are idempotent. No gate holds the rollout, and the mixed-version gate
    does not check this rule.
35. **One token mint** (`service_accounts.create`, `caller_home.minted_home`,
    `token_saves_to`, `me_service_accounts.dev_caller`, `admin_routes.admin_token_mint`).
    - _Where a token saves._ N sends a delegated token's unaddressed calls to the
      namespace its claim names before `*` when it may write there; N-1 sends them to the
      owner's saved pick, as for a bare `*` token. A token of that shape (one from
      `service_accounts.create` with a namespace before `*`, or an `admin/token.mint`
      token whose `namespaces` start with one) writes to either namespace while both
      builds serve, depending on the replica; both are namespaces it may write, and the
      split ends with the rollout. After a rollback such a token follows the pick for
      the rest of its life.
    - _Where a list token saves_ (`saves_to` claim and `loom.service_accounts.saves_to`,
      migration `093_service_account_saves_to.sql`). N records the list token's target in
      the token and its row, and sends its unaddressed calls there, then down its own list,
      never to the owner's saved pick. N-1 ignores the claim: on an N-1 replica the token
      follows the saved pick, as every list token did before, until the rollout ends. A
      list mint N-1 serves drops `saves_to` (both mint routes ignore an unknown field) and
      mints a token without the claim, which follows the saved pick for its life;
      `service_accounts.create` answers where it saves under that rule, and
      `admin/token.mint` answers no `saves_to`. A `*` token's home stays the name before
      `*`, and one that may no longer write there still falls back through the saved
      pick. On N a delegated token, with the claim or without, never saves to a collection
      unasked (one it may only read can still be its default for reads,
      `caller_home._pick_default`): a list token whose only writable entry is a collection
      saves there by default on N-1 and nowhere by default on N, so its calls name where
      they save. N-1 revoking a row writes `saves_to` empty: a revoked token saves nowhere.
    - _Mints refused by the other build, before anything is saved._ N-1 refuses `*` in a
      list, `namespaces: "*"` or none at all (`create_token()`, `loom token create`
      without `--namespace`) and a mint without a name (the dashboard's form with its
      Name left empty, `loom token create` without `--name`). N has no
      `/v1/me/setup/mcp_config`, which N-1's dashboard calls. N refuses `saves_to` beside
      `*` and a collection before `*`, which N-1 mints (dropping `saves_to`). A retry once
      the rollout ends works.
    - _A mint N-1 accepts._ A named list mint is saved by N-1, which answers without
      `saves_to`, `mcp_url`, `reads_everything`, `roles` and `clients`; N's dashboard
      fills those from the page (its own `/mcp`, the claim) and shows the token. A list
      token N-1 mints gets no bound tracker record. N-1's dashboard posting a list mint to
      N sends no `saves_to`, so N records the first writable memory entry, kept for the
      token's life; N's answer names it, and the created dialog shows it.
    - _The list._ N-1 matches a token's maker by the exact subject, so a person signed in
      under another spelling of theirs neither sees nor revokes there a token made under
      the first, and N-1's dashboard lists a `*` token N minted by the names in its claim
      (it reads every namespace all the same).
    - _Who owns an auth-off token._ With auth off and no bearer, N saves a token with
      the single user `you` as its owner and N-1 with `dev`. Each build's Tokens page shows
      the tokens of its own owner (and, as for any owner, those on a namespace it
      administers); every token stays valid. On N, a token N-1 saved is listed and revoked
      by naming its owner: `subject=dev` and the token's `org` (`default` for one made on
      the Tokens page) on `GET /v1/me/service_accounts` and
      `POST /v1/me/service_accounts.revoke`.
36. **The memory a cached `code.ask` answer quoted** (`loom.code_answers.memory_namespace`
    and `memory_keys`, migration `086_code_answer_memory_scope.sql`): N-1 writes an
    answer without them, and a tombstone N-1 writes of an entry N stamped (a stale entry,
    a negative `code.outcome`) drops them, so its text stays where no erasure finds it.
    N-1's saga, census and `memory.redact` do not know the table, so an erasure or redact
    N-1 runs leaves the answers N stamped in its scope and still records `completed`. A
    saga N-1 left `in_progress` runs `code_answers.delete` when N resumes it, since the
    step is not in its `steps_completed`; one N-1 completed is not run again, and
    `loom erasure-re-verify` does not reach this table. So an erasure N runs before the
    cache is cleared can leave text in the cache. N also changes the answer policy in
    the cache key, and each build reads an entry of another prompt version as dead:
    it serves it to nobody and tombstones it on sight. While both serve, a question
    asked of each in turn is synthesized again at every switch, and N-1's tombstones of
    N's entries, which carry no stamp, are the main way the stamp is lost. Where a
    memory namespace is bound, clear the cache once N serves alone
    ([upgrade procedure](../operations/upgrades.md#upgrade-procedure), step 9); after a
    rollback, clear it once N-1 serves alone and again once N serves again. No gate holds
    the rollout.
37. **What a summary of the user's memories fed** (its history, chunks, entity vectors,
    graph rows and shared copies; [erasure saga](memory-architecture.md#erasure-saga)):
    N-1's user saga and census reach only the user's own, so a user erasure N-1 runs
    leaves the summary's rows and records `completed`. Outside a purge, a saga N-1 left
    in progress that N resumes fails N's census when N-1 ran those rows' steps, and the
    recovery worker's next resume runs them again; the shared copies, which the
    user-scope census does not count, stay when N-1 passed `memory.retire`. In a purge, N's
    `memory.retire` runs them again, except for the search rows of shared copies of the
    user's own memories when N-1 ran its `shared.tombstone`, which deleted the rows they
    are found by.
    After a purge that passed `memory.retire`, including one N-1 completed, the user's
    keys are gone and nothing finds the summaries' rows.
    Every build before N leaves them, and the ledger does not name the build that ran a
    saga: once N serves alone, request again each user erasure without `purge` that was
    requested before then (the `user_id` rows of `loom.erasure_requests`), and after a
    rollback, those requested since the rollback once N serves again
    ([upgrade procedure](../operations/upgrades.md#upgrade-procedure), step 10, which
    names what the new saga also erases); no gate holds the rollout.
38. **Knowledge document heads** (`loom.knowledge_heads`, Postgres migration
    `002_knowledge_documents.sql`): under the Postgres authority N commits each document
    write as its source's head; N-1 writes `loom.documents` alone. N reads both and
    serves the newer version, and a commit over a head older than the row its writer
    read replaces it, so N serves N-1's writes and a rollback loses none. Two writes of
    one source are refused one against the other only when both run N. N-1's erasure has
    no `pg_knowledge.delete` step and leaves the scope's heads. Its tombstone stamps the
    rows at their version, and at a tie N serves ClickHouse's copy, so the document
    reads as deleted; after a purge the first N read finds no ClickHouse row at the
    head's version and nothing owed, and deletes the head instead of serving it. A
    delivery still owed or parked when N-1 erases its scope stays, and N's delivery
    worker publishes it again; an erased document's text stays in its head. Once N-1
    stops serving, run again with N every erasure that completed while an N-1 replica
    served since N first served, a rollback's included, before an operator retries a
    parked delivery ([upgrade procedure](../operations/upgrades.md#upgrade-procedure),
    step 11). N refuses to boot with `LOOM_RETENTION_DOCUMENTS_DAYS` set under this
    authority (unset it first, step 2) and puts no namespace retention TTL on
    `loom.documents` or `loom.chunks`; while an N-1 replica leads the
    `retention_reconcile` pass it applies a namespace's `retention_days` to both again
    and N's next pass removes it, so a document whose rows age out in that window is
    gone from ClickHouse, and the first N read of it drops its head as a purged one.
    N-1's originals sweep and user erasure read `loom.documents` alone, so while N-1
    runs them they may delete an original only an unpublished N commit names (any owed
    or parked one for a user erasure; for the sweep, one whose original is older than
    `LOOM_DOCUMENT_BLOB_MIN_AGE_SECONDS`): that document's download then answers 410
    once its row lands, until the file is uploaded again. N-1's restore does not wait for
    a delivery still owed, or for one the worker settled whose replaced request may still
    be sending: one that restores a source whose N tombstone landed in ClickHouse before
    its delivery finished (an insert that timed out and landed, a failed completion) has
    its chunks retired again when N's worker publishes that delivery or the replaced
    request's retirement lands, and the document serves no search hits until it is
    written again. No gate holds the rollout, and the mixed-version gate does not check
    this rule.
39. **The chunks a knowledge head serves** (`chunks_revision`, `chunks_version` on
    `loom.knowledge_heads`, Postgres migration `004_knowledge_chunk_heads.sql`): under
    the Postgres authority N's search, outline, synthesis and `memory.stack` knowledge
    reads serve only a head's chunks (a source with no head serves what ClickHouse
    holds) ([knowledge search](storage-authority.md#knowledge-search)); N-1 serves every
    chunk ClickHouse reads as live, as before, so while it serves, a search it answers
    can show an older version still being retired or a write not committed. N-1's
    commits leave both columns as they were, so after one that numbers a new revision
    `chunks_revision` is no longer the head's and N judges that source's chunks by
    revision alone, which also serves a refused writer's chunks of that revision until
    the source's next N write that inserts chunks (a delete, a metadata edit or a
    restore keeps the columns as they are). A head N-1 created holds none. N-1's
    `knowledge.add` and `bulk_add` again keep the earlier version's chunks where N's
    retire them: under the ClickHouse authority, and under the Postgres authority when
    N-1 does not record a head's chunks. Under the Postgres authority N does not serve
    the chunks N-1 kept. Under the ClickHouse authority N's search serves the newest
    version among the passages it ranked (a search ordered by date or with
    `known_as_of` excepted: [knowledge search](storage-authority.md#knowledge-search)),
    so it returns the earlier version only for a query the newer one does not match, and
    N-1's search returns both. Both versions' chunks stay stored until the source's next
    N write that inserts chunks, which retires the earlier ones. No gate holds the
    rollout, and the mixed-version gate does not check this rule.
40. **Knowledge ingestion jobs** (`loom.knowledge_jobs`, Postgres migration
    `005_knowledge_jobs.sql`): under the Postgres authority N keeps each job in Postgres
    and projects each committed version into `loom.knowledge_ingestions`, best effort,
    so N-1 may read a job a version behind until N's next save, or until N's worker next
    takes it, and may run again a job N ended whose last projection did not land (a
    published one N-1 finds published); N-1's originals sweep and user erasure read open
    jobs from ClickHouse alone, so while N-1 runs them they may delete the original of
    an N job whose projection has not landed and whose upload has expired, and that job
    then fails `original_gone`; N-1 keeps its jobs in ClickHouse alone. N's status and
    cancel read the newer version of the two stores, and its worker's queue interleaves
    its own due jobs with ClickHouse's, the two leading in turn from one pass to the
    next. A job N-1 queued runs in ClickHouse alone, as N-1 runs it; a run of one
    Postgres holds first takes the version N-1 saved when it is the newer, and waits
    while an earlier open job of its source is held in Postgres or only in ClickHouse,
    so a source's jobs still run one at a time, oldest first. N thus runs, reports and
    cancels the jobs N-1 queued or ran. A cancel N accepts is also written to
    `loom.knowledge_ingest_cancels`, which N-1 reads, and N reads the cancels N-1 writes
    there. The deployment-wide job lease alone keeps a run of each build from
    overlapping the other's: N-1 does not raise a job's `lease_token`, so the token does
    not fence an N run whose lease lapsed against an N-1 taker. N-1's erasure has no
    step for `loom.knowledge_jobs` and leaves the scope's jobs there, and N's worker
    projects an open one back into `loom.knowledge_ingestions` and runs it; once N-1
    stops serving, run such an erasure again with N, as for rule 38 ([upgrade
    procedure](../operations/upgrades.md#upgrade-procedure), step 12). N breaks a tie
    between two jobs of a source created in one millisecond by the id's text, N-1 by its
    UUID, so the two builds may each run one of such a pair at once. No gate holds the
    rollout, and the mixed-version gate does not check this rule.
41. **The erasure receipt** (`loom.erasure_requests.census`, migration
    `091_erasure_census.sql`): N writes every count of a complete census with the verify
    columns of a saga's terminal and failed rows, and the recovery worker's abandonment
    checkpoint carries it forward; a resume writes in-progress rows without it until its
    own census lands. N-1 neither writes nor reads it, so a row N-1 checkpointed reads `''`,
    which N's `erasure.status` answers as no receipt (`census: null`). N also writes the
    purge a saga applies to the `purge` column (false for a single namespace), which N-1
    reads as before, since N-1 never purged a single namespace either. No gate holds the
    rollout, and the mixed-version gate does not check this rule.
42. **The knowledge dataset catalog** (`loom.knowledge_datasets`, Postgres migration
    `007_knowledge_datasets.sql`): under the Postgres authority N commits each catalog
    row there and projects it into `loom.datasets`, best effort, so N-1 may read a
    catalog row a version behind until N's next write of it; N-1 writes `loom.datasets`
    alone. Every read of the catalog by N (`datasets_repo.at_version`:
    `knowledge.dataset_get`, `knowledge.query`, an approval's reads, a publish's and a
    metadata edit's carry, and a publish's check that no approval landed) takes
    Postgres's rows and those only ClickHouse holds, the newer version of a dataset
    winning, so N serves and queries what N-1 published or approved. N's approval
    commits in the transaction that holds the source's head, over the version of the
    catalog row it read: Postgres's, or a newer one N-1 wrote to ClickHouse, which the
    approval then commits to Postgres. N-1's approval writes ClickHouse alone, and N
    reads it as the newer version once the replica it reads has caught up: until then N
    serves Postgres's older row, whose replaced snapshot N-1 may already have deleted,
    so the dataset reads empty, and an approval by N in that window outranks N-1's. Both
    builds take the source's claim for an approval and a publish, so an approval and a
    publish of one source never overlap, whichever builds run them. N-1's deletes
    (`knowledge.delete`, a later publish's retirement) and its erasure remove
    `loom.datasets` rows alone and leave N's catalog rows in Postgres until that source
    is next published or deleted by N: ask such a delete again with N, which removes
    them; once N-1 stops serving, run such an erasure again with N ([upgrade
    procedure](../operations/upgrades.md#upgrade-procedure), step 12). No gate holds the
    rollout, and the mixed-version gate does not check this rule.
43. **A revision's delivery time** (`delivered_at` on `loom.memory_revisions`, Postgres
    migration `010_revision_delivered_at.sql`): under the Postgres authority N stamps a
    revision it delivers more than 15 minutes after its commit, and the payload clearing
    pass takes an unstamped one as delivered within 15 minutes of `committed_at`
    ([payload clearing](storage-authority.md#payload-clearing)). N-1 completes a late
    delivery without the stamp, so a revision it delivered late counts as delivered
    earlier than it was, by up to that delivery's lateness, and stays so. Turn
    `LOOM_PG_PAYLOAD_CLEAR_ENABLED` on no sooner than one clearing horizon after N
    serves alone: every revision N-1 delivered is then past the horizon from its real
    delivery. A rollback to N-1 starts that wait again: turn the switch off before it,
    and on again no sooner than one clearing horizon after N serves alone after the roll
    forward. The switch is off by default, and N-1 runs no clearing pass. N-1's delivery
    cannot send a revision whose payload was cleared. Once a clearing pass has run,
    `loom reconcile` runs only with a build that carries 010, and that build is the one
    the deployment starts on after it; a rollback waits until N owes no claimable
    delivery for a cleared revision, and while N-1 serves a retry of parked deliveries
    leaves the cleared revisions out ([rollback](../operations/upgrades.md#rollback)).
    No gate holds the rollout, and the mixed-version gate does not check this rule.

44. **Document sources on any namespace** (`knowledge.source.*` without the trunk
    check): N-1 still refuses `add`, `check`, `rotate` and `sync_now` on a namespace
    that is not a repository's trunk (`NOT_A_CODE_NAMESPACE`), so while it serves, the
    dashboard's Add (the list the Library's Sources button opens offers it on every
    shared namespace), Check, Sync now and Rotate of such a source fail on the replicas
    it answers from, and its sync worker skips such a source until N leads the workers.
    N-1's `namespace.delete`, `collection.delete` and erasure do not retire a
    namespace's sources. A source whose namespace N-1 deleted stays active with its
    credential, and the sync skips it (its namespace is inactive); one whose namespace
    N-1 erased keeps syncing, and its next full listing writes the namespace's documents
    back. An erasure N-1 started and N finished runs `knowledge_sources.retire` late,
    and its final census reopens the steps for what the source wrote back meanwhile;
    `loom erasure-re-verify --completed-since` (rule 14) runs none of those steps. N-1's
    `add` does not read the ledger, so a source it adds during an erasure N runs, after
    N's `knowledge_sources.retire`, stays active and syncs after the erasure completes.
    Once N serves alone, the [upgrade
    procedure](../operations/upgrades.md#upgrade-procedure), step 13, lists what N-1
    left, with its queries and cleanup. No gate holds the rollout: the cost is those
    refusals and that cleanup, and it ends once no N-1 replica serves. The mixed-version
    gate does not check this rule.

45. **A namespace's promoted rows** (`shared.tombstone` in the namespace saga): N-1's
    namespace erasure has no step for `loom.shared` and its census does not count the
    table, so a `namespace` or `namespace_list` erasure N-1 runs completes with the
    namespace's promoted rows live, and so did every one an older build completed. Their
    search rows are gone (`memory_embeddings.tombstone`), but `memory.lineage` and the
    shared reads still return them. Once N serves alone, the [upgrade
    procedure](../operations/upgrades.md#upgrade-procedure), step 14, lists each
    namespace an erasure in the ledger (kept 90 days) reached and runs over it what N's
    step runs: rows promoted before the erasure are tombstoned, or deleted after a
    purge. An older erasure's rows cannot be found and stay. No gate holds the rollout,
    and the mixed-version gate does not check this rule.
46. **An `/assistant` history entry** (the dashboard's expanded assistant window has no
    address): an N-1 tab pushed `/assistant` entries, and after the ReloadBar's reload
    on N, Back or Forward onto one reaches N in the same document. N answers it: the
    address becomes the landing page's (`landingTarget` for the tab's namespace; the
    view the tab shows when that is Setup), the page arrives there, and the assistant
    opens over it (expanded from 1024 px; nothing opens on Setup, on a namespace the tab
    cannot read, or at phone widths). The server keeps serving the `assistant` page
    segment for bookmarks, which N answers the same way at boot (except that on a phone
    the sheet opens over the landing page), so this answer stays as long as the segment
    is served. The mixed-version gate does not check this rule;
    `frontend/e2e/assistant-launch.spec.ts` ("an entry an earlier build pushed opens the
    assistant on Back after a reload") does.

47. **A cell's org triggers and `loom.tenancy` guard keep their names and shape**
    ([cells](cells.md)). The session marker `loom.tenancy_checked`, the functions
    `loom.tenancy_refuse_unheld()` and `loom.tenancy_refuse_unmarked()`, the trigger names
    `tenancy_insert`, `tenancy_update` and `tenancy_record`, and their shape (AFTER, row
    level, on their events) do not change, since builds N-1 and N create and read them on
    one cell. Each function's body changes only through a numbered migration
    (`CREATE OR REPLACE FUNCTION`), and `missing` accepts the body and settings any shipped
    file writes. A changed body ships in two releases: release K adds the new body to
    `missing` as an accepted value beside the shipped files', and the migration that writes
    it ships no earlier than K+1, so an N-1 `loom doctor` or attach on a migrated cell names
    no defect. The `WHEN` text lives in the code that creates the triggers
    (`server/core/cell_triggers.py`), so a changed `WHEN` ships in three releases, in the
    body's order: release K adds the new `WHEN` to `missing` (which `loom doctor` and attach
    read) as an accepted value beside the one it creates; K+1 creates the new `WHEN` and
    keeps the old one accepted, so a K pod that creates a trigger on a skipped table, and a
    K `missing` reading one K+1 created, both name no defect; and the migration that drops
    the triggers, which the same boot then creates with the new `WHEN`, ships no earlier
    than K+2, so the N-1 that could create a skipped table's trigger already carries the new
    text. The gate on processes with `LOOM_CELL` unset, the marker and the triggers ship in
    one release: a release that carried the triggers without the marker would refuse Loom's
    own writes on a cell, and one with the gate alone would leave its unchecked writers
    unguarded. It breaks side-by-side serving in one place: on a later cell already
    prepared, the release's first migrating boot creates the triggers, and an older pod
    still serving there has its inserts of a tenant org's rows refused, so such a cell is
    rolled out in one step ([upgrades](../operations/upgrades.md), step 2). The
    mixed-version gate does not check this rule.
48. **Knowledge gaps** (`loom.search_misses` and `loom.knowledge_gaps`, migration 95):
    N-1's erasure saga has no step for either table. So while any live replica's schema
    version is below 95, or no heartbeat has been read, no miss is recorded, a
    `knowledge_gaps` pass that starts meanwhile writes nothing and `knowledge.gaps.list`
    answers 503, as `namespace.guide_set` does under rule 24. The operator turns
    `LOOM_KNOWLEDGE_GAPS_ENABLED` on only once every replica runs N. Before a rollback,
    turn it off and delete both tables' rows, then delete again once every N process
    has exited, the send bound (`rmt_carry.send_bound_s`) has passed since the last one
    exited and neither `system.processes` nor `system.asynchronous_inserts` shows an
    insert into either table ([knowledge gaps](knowledge-gaps.md#rolling-upgrades)).
    `tests/unit/test_knowledge_gaps.py` checks the refusals; the mixed-version gate does
    not. A miss N-1 records carries no rule mark (`recorded_rule` reads 0): in a
    namespace with a mirrored source the curator does not count it, so drafts there wait
    until such misses leave the 7-day count
    ([the curator](curator.md#questions-in-a-mirrored-namespace)).
49. **A document source's items** (`loom.knowledge_sources.source_kind`, `items_json`,
    `secret_enc`, migration `096_knowledge_source_items.sql`): N writes a source whose
    items the id-list `config` can hold (only non-recursive folders, at most 20 of
    anything) as N-1 writes it, `kind`, `config_json` and the credential in
    `credential_enc`, with `items_json` beside them, so N-1 lists, checks, rotates and
    syncs it as before. Any other source is stored with `kind` empty, its kind in
    `source_kind`, its credential in `secret_enc` (purpose `knowledge_sources.secret`),
    `credential_enc` empty and `config_json` holding no item. N-1 lists such a source
    with kind `''`; its `check` answers `credential_invalid` (its `credential_enc` is
    empty) and asks for a rotate, and its `rotate` fails with a server error before
    writing, since it has no probe for kind `''`; and its sync turn reads it as a shared
    folder with no credential, so the turn ends `credential_invalid` before any request
    and retires nothing. N-1's `remove` of it, and its retirement when its namespace
    goes, write an inactive row whose new columns read empty. So `knowledge.source.add`
    and `knowledge.source.update` answer 503 `OVERLOADED` (`retry_after_s` 30) for a
    source they would store with `kind` empty while any live process of any deployment
    on the ClickHouse service (`loom.instances`, `read_live(all_deployments=True)`)
    reports a schema version below 96, or none has been read. N reads `source_kind`
    first and `kind` when it is empty, and `items_json` first and `config_json` when it
    holds no item, so a row N-1 rewrote reads as it wrote it. N-1's `sync_now` without
    `full` writes `full: false` over an update's waiting full request, so while it
    serves, an added item's files older than the stamp wait for the periodic full
    listing. N-1's `loom secrets reseal` does not reseal `secret_enc`, and its `--check`
    reports clean, so run the reseal from build N before dropping
    `LOOM_JWT_SECRET_PREVIOUS`: a `secret_enc` left under the old key reads as no
    credential and its source's turns end `credential_invalid` until rotated. A later
    release, once no build below 96 runs, writes `kind` for every source and keeps one
    credential column. `tests/unit/test_knowledge_sources.py` checks the refusal, and
    `tests/unit/test_knowledge_source_sync.py` that a folder turn over such a row ends
    before any request; N-1's `check` and `rotate` failing is read from its code, and
    the mixed-version gate does not check this rule.
50. **A source's document bound** (`LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS`): N reads a
    source's stored copies in pages and holds back new files past the setting, for
    every kind. N-1 reads at most 50,001 of them: its `gdrive` turn holds back new files
    past 50,000 and ends `failed` with `too_many_documents` over it, retiring nothing;
    its `linear`, `notion` and `recording` turns check no bound, so past the cut a
    stored copy reads as new and is fetched again each turn, and the cut read retires
    less. Both rewrite and retire under the same source lease. While N-1 serves, a
    setting at or below 50,000 is safe; raise it only once every replica runs N. The
    bound tests in `tests/unit/test_knowledge_source_sync.py`,
    `test_knowledge_source_sync_linear.py`, `test_notion_source_sync.py` and
    `test_knowledge_source_recordings.py` check N's side; N-1's is read from its code,
    and the mixed-version gate does not check this rule.

51. **Mirror names are reserved** (migration `097_mirror_names_reserved.sql`): N's gate
    refuses every request that names a namespace of the form `acl-` and 24 hex digits
    (only a platform admin's `erasure.request` may name one), with auth on or off.
    `namespace.register` and `namespace.restore` refuse the form, and N's org-wide
    scopes, the `sql_v1_` views and the analytics export leave it out. N-1 admits the
    form as any other name. The migration refuses to run while any namespace of the form
    is registered or holds live rows in ClickHouse (the registry, memory, documents,
    conversations, threads, sources and code repositories), naming up to ten as
    `org/namespace` with their tables and counting the rest. Since N refuses every
    request naming such a namespace, the operator clears it with N-1: an erasure of what
    it holds, `code.repo.remove` for a repository and `namespace.delete`. The build that
    writes mirrors comes after this one, so the build beside it already refuses the
    form; the one gap is a name an N-1 process registers or writes after the migration
    ran. The mirror writer draws a new name again while the one it drew is in use
    (`server/knowledge/app/mirrors.py`, rule 54), so no such namespace is ever taken
    for a mirror. `tests/unit/test_mirror_names_refused.py` checks N's side, and the
    mixed-version gate does not check this rule.
52. **The mirror registry** (migration `098_knowledge_mirrors.sql`): N adds
    `loom.knowledge_mirrors` and the `access` column of `loom.knowledge_sources`, whose
    default (`namespace`) is what every row N-1 writes means. N stores a source whose
    `access` is `mirrored` with `kind` empty, so a build without items finds no probe or
    credential for it. N serves none either: its sync pass skips one (rule 54's build
    syncs a mirrored `gdrive` one into the mirror), its retire pass leaves its delete
    request alone, and `check`, `rotate`, `update`, `sync_now` and an `add` of a removed
    one's name refuse with `SOURCE_NOT_SERVED`. So beside the build that writes mirrors,
    N never syncs a mirrored source into the named namespace or orphans its documents.

    On N, each namespace erasure step reads the registry, which keeps every mirror the
    named namespaces have had, so every run of the step, a resume's or a replay's
    included, covers them: a scope that holds a mirror is erased as a purge, in one pass
    over the named namespaces and their mirrors, and the census counts it the same way.
    After the Loom steps that erase the mirrors' rows, `knowledge_mirrors.forget` writes
    the mirrors `deleted`, and a live one keeps the name in use. N-1 runs no mirror pass
    and counts no registry row; N writes no mirror, so N-1 meets an empty registry, and
    the build that writes mirrors (rule 54) runs beside N, which reads them.
    `tests/unit/test_knowledge_mirrors.py` and the mirrored cases in
    `tests/unit/test_knowledge_sources.py` and
    `tests/unit/test_knowledge_source_sync.py` check N's side.

53. **A document's permission list** (migration `099_document_access_lists.sql`): N adds
    `loom.documents.access_json`, the permission list of a mirrored document ([document
    sources](document-sources.md#the-permission-list)); under the Postgres authority it
    rides in the head's `row`, with no Postgres migration. No writer in N passes a list,
    and the row builder carries none forward: every row N builds, a tombstone included,
    has the column empty, so it reads `unread` and admits nobody; an erasure purges a
    mirror's rows outright (rule 52). N-1 never meets a list: N writes none, and the
    first build that writes one runs beside N, never beside N-1, which matters because
    N-1 would carry a list through its rewrites (rule 2). No op's input or output has
    the field. `tests/unit/test_access_list.py` and
    `tests/unit/test_document_row_builder.py` check N's side.
54. **Mirrored folder sources sync** (migration `100_knowledge_source_listings.sql`):
    N's sync worker runs a mirrored `gdrive` source, while its ops still refuse one
    (`SOURCE_NOT_SERVED`, rule 52). Each turn lists every file with its permissions,
    reading `permissions.list` for a file the listing leaves them out of, and writes
    into the namespace's mirror (made under the namespace's sources lease when it has
    none) at `<address>#<source id>`, tagged `source-id:<id>`. Once the turn starts, it
    brings every stored copy's list to the store's (only narrowing a copy behind its
    file's revision), or to `unread` for a copy a whole listing does not have at its
    address (bounded as rule 55 says); then it fetches and writes each new or changed
    file with its list, and at the full interval retires a copy whose file is gone, with
    no audit row, since the audit log outlives an erasure. The listing's start goes to
    `loom.knowledge_source_listings` once every stored copy's list is written. No
    request can add a mirrored source yet, so N meets none it did not write, and N runs
    every mirrored `gdrive` source as one shared service account: the build that adds
    sources of another credential mode stores them in a form `mirror_synced` rejects
    while N may run. By rule 52, N-1 serves no mirrored source, and it reads no listing
    row; an N-1 namespace erasure has no listings step, so it leaves the mirror's
    listing rows (source names and times, no memory content), which the next erasure of
    the namespace on N removes, since its scope holds every mirror the namespace has
    had. N counts a document as searchable when its chunks are those of its version or
    of its revision, which a row-only rewrite (a new list, a metadata edit) keeps, so
    such a rewrite stays until the file changes; N-1 checks the version alone, so after
    a metadata edit it fetches and writes the file again, as it does today.
    `tests/unit/test_knowledge_source_sync_mirror.py` and
    `tests/unit/test_knowledge_source_revisions_sql.py` check N's side.
55. **The mirrored sources' share of a pass**: N runs the mirrored sources first, until
    a third of the time the pass starts work in has passed (a quarter of
    `knowledge_source_sync_max_pass_seconds`) and under their own document bound
    (`LOOM_KNOWLEDGE_SOURCE_MIRROR_DOCUMENTS_PER_PASS`), the one synced longest ago
    first, a sync request included; the namespace sources then have the rest of the pass
    under their own bound. A mirrored source's turn keeps its own state under its mirror
    and source id, leaving only its request, status and time in the namespace row. Its
    model calls are attributed to the mirror. It reads the lists on from a cursor in
    that state, in at most half of what is left of the mirrors' share when its turn
    reaches them, so its new and
    changed files still get time, and a turn whose list reads stop there is still
    complete, so it retires gone files and keeps the full interval; a cycle's listing
    row carries the start of the turn that began it. N-1 runs a mirrored source under
    the whole pass's bounds and keeps its whole state in the namespace row; N reads
    neither N-1's fields there nor N-1 the mirror row, so a mixed fleet reads some lists
    again and retries some waits, and the next N turn drops N-1's fields from the
    namespace row. No request can add a mirrored source yet.
    `tests/unit/test_knowledge_source_mirror_pass.py` checks N's side.

56. **Mirror erasure receipts** (migrations `101_erasure_mirror_mark.sql` and
    Postgres `013_erasure_mirror_mark.sql`): N adds a Boolean `mirror_marked`, false
    for ordinary receipts, to both erasure ledgers. Before a namespace step or its
    failure census reaches mirrors, N persists true. Request replies and namespace
    audit rows then carry codes only; status and list expose counts only to a freshly
    authorized flat platform admin. Recovery, reverify resume and restore replay
    preserve the mark; cross-store copies promote it without replacing terminal
    state. A replay promotion changes no receipt or pending fence. Marked versions
    reserve bit 63 of the UInt64 version, so even a later unmarked checkpoint cannot
    replace one; timestamps order marked writes. N-1 ignores the column and cannot
    advance a marked saga. Mirrored sources remain refused
    until every process implements this protection and the later read and session
    protections. Before N-1 may serve after enablement, the enablement and rollback
    procedure must settle outstanding marked sagas, remove mirrored content and scrub
    marked receipts and audit counts while preserving their mark and version priority;
    a schema downgrade alone provides no privacy protection.

57. **Stopped mirrored sources retain their retirement requests**: N writes a
    `knowledge_source_retire:<source id>` key under the mirror in `code_index_state`
    before inactivating the registration. Its always-on `knowledge_source_retire`
    worker deletes that source id's owned copies under its own cursor, deadline and
    document bound, even after the name is reused. N-1 ignores those queue keys and
    cannot serve the mirrored registration; its ordinary cleanup skips it. Queue rows
    remain until N finishes, and namespace erasure removes them with the mirror.
    Mirrored registration remains unavailable. `tests/unit/test_knowledge_source_retirements.py`
    checks name replacement, bounded progress and cursor persistence.

58. **Mirrored work keeps diagnostics inside its namespace**: N suppresses shared
    logs, spans, metrics and work figures while syncing or retiring mirrored content.
    Its worker summaries carry fixed codes and no elapsed time or document figures;
    billing rows stay in the mirror namespace. N-1 has no equivalent boundary, so
    mirrored source creation remains refused until every process implements the read,
    session and enablement protections. Before N-1 can serve after enablement, stop
    writers, settle outstanding inserts and sagas, scrub marked receipts and audit
    figures, and erase every mirror store, including `agent_events`,
    `agent_events_private` and `agent_cost_rollup_daily`, before clearing the enablement latch. Stopping a client
    after its timeout does not prove a sent insert has completed.

59. **Personal-agent reader claims and verified directory evidence** (migration
    `103_sso_domain_evidence.sql`): N adds empty-default `hosted_domain` and `issuer`
    String columns to `sso_links`. Direct verified sign-in writes them only for a fresh
    active passwordless account under its ownership lock, after the SCIM check. N-1
    ignores them and its ordinary link writes clear them to defaults; missing evidence
    denies domain access. No backfill infers a domain from an email. N accepts the
    optional Boolean
    `reads_as_creator` claim, absent meaning false. Only the primary first-party
    sign-in route `POST /v1/me/personal_tokens.create` and the assistant's one-answer
    bridge set it; ordinary delegation omits it. Saved personal tokens use the existing
    String `kind` column with value `personal_agent`, which N-1 lists and preserves
    during revocation. N-1 ignores the claim and has no mirrored document leg, so it
    grants no mirrored access. Mirrored sources remain unavailable until every process
    implements the document and session protections. `tests/unit/test_mirror_reader_identity.py`
    checks the claim and delegation boundaries.

60. **Checked mirror reads use source-scoped group evidence** (migration
    `104_knowledge_group_members.sql`): N reads each membership snapshot by org,
    mirror, source id and group, and admits only a nondeleted snapshot within
    `LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS`. An empty table admits no group. N-1
    ignores the table; namespace erasure removes its rows with the mirror. Mirrored
    source creation remains refused until every process implements the read, marked
    request, session and enablement protections.

61. **Coarse permission keys and private lexical statistics** (migration
    `105_mirror_access_candidates.sql`): `documents.access_keys` is materialized from
    the existing permission JSON; N-1 writers need no new field. N still checks the
    strict current list, and Postgres heads do not depend on published keys. Each
    chunk-frequency view changes its query in place, retaining the input, target and
    output columns. Both views exclude mirror namespaces for either build. Mirror creation remains
    refused until the read, request, session and deployment protections are complete.

62. **User cost caps and private budget warnings** (migration
    `107_user_cost_budgets.sql`): activate the global and namespace user caps and alert
    inboxes only after every serving build supports the migration; keep them disabled
    and do not rely on user caps while any build is older or unknown. N-1 cannot enforce
    user caps, filters no private warning events, and has no user-erasure step for those
    events. Before the first N-1 process starts, the operator stops all warning producers
    for maintenance, settles scheduled and uncertain writes and their writer leases,
    deletes only `budget.warning` task events, and verifies completed deletion and zero
    warning rows on every storage replica. There is no interval in which N-1 serves
    with private warnings stored. Save policy before rollback: N-1 namespace writes omit
    the user-cap and alert-inbox columns, so their defaults replace the saved values.
    Restore and verify the global default and namespace policies only after every
    serving build supports the migration again. The [activation and rollback
    procedure](cost-budgets.md#activation-and-rollback) defines the maintenance boundary;
    the warning fleet check alone does not make a downgrade safe.

63. **The `embed_exclude` marker** (`unembedded by design: reference (embed_exclude)` in
    `embed_last_error` on `code_chunks`) extends the reference fixtures' marker, so N-1's
    recovery, backfill embed phase and coverage counts skip it as they skip a fixture. N-1
    reads neither `LOOM_CODE_EMBED_EXCLUDE` nor an entry's `embed_exclude`: where it runs,
    its ingest embeds a matching path's new chunks, its `code_summary` pass writes their
    cards, and its `loom code reembed` and provider rebuild embed the marked rows under the
    target model. A chunk N-1 embedded keeps its vector until its content changes.

64. **A compiler tier's checkout shares its mirror's packs** by hard link, each kept by
    a `.keep` file, only with `LOOM_CODE_COMPILER_SHARE_MIRROR_PACKS`, off by default.
    N-1's git jobs mount the checkout writable and no shared pack read-only, so they
    could write the mirror's packs: turn it on only once no N-1 replica serves, and
    before a rollback turn it off and remove the tier checkouts, which N-1 recreates
    with its own objects. Off, N's checkout holds its own objects as N-1's does. In
    `tests/unit/test_code_compiler_checkout.py`, a pass of N, then N-1's fetch,
    `checkout --force` with the mirror out of sight and gc command, then N again, run
    on one repository volume with no checkout file shared, and a pass of N with the
    setting on then shares the packs.

65. **A code namespace being erased** (`server/code/app/index/erasing.py`): N's code
    writers skip a namespace an unfinished erasure may reach, and N's `code_index.purge`
    refuses, retryably, while work begun before the erasure was recorded may still write
    it. N-1's writers do neither and N-1's purge does not wait, so an erasure during the
    rollout can leave rows written after its purge, as before; `verify.residue` fails
    the saga on those in `code_chunks` and `code_summaries`, and it is repeated. No gate
    holds the rollout.

66. **A definition renamed as it moves to another file or scope**
    (`server/code/domain/successor.py::elsewhere`): the builds differ in which of these
    the link recheck follows, never in the link rows. One host rechecks a repository at
    a time, so a range is read by one build, and a link one build followed is read by
    the other as any followed link. Where N follows a definition and N-1 does not (its
    tokens in a range of more than 32 changed files or past new definitions in its own
    scope, its tokens under a name the file had for another text, a text nearly its own
    under another name, a definition under 30 tokens that went with its scope or under a
    name that holds its own), N-1 reads the link `missing` or `unresolved`. N weighs an
    `unresolved` link again from the commit its code was last read at, at its next
    recheck within 30 days or when its file changes. A `missing` link is never handed to
    a definition added since, so a link N-1 read `missing` during the rollout stays
    `missing` under N until its own name returns. Where both follow and differ (N takes
    the definition's tokens under another name before a definition of its own name with
    an edit), the link is where the build that read the range put it. `wide_ranges` is a
    number in the `memory_code_links` pass outcome, which every build serves as stored.
    No gate holds the rollout.

67. **A memory's text revised after a rename** (`server/memory/app/code_renames.py::revise`):
    N's link pass marks as due (`policy_due`, an existing column) a link that reads
    `moved`, and a link to a definition that lands at another path or name reading
    `changed`, and its policy step revises the memory's text where the swap is certain.
    A build that marks neither, or only the `moved` one, clears in its policy step a
    mark N wrote without revising what it does not revise, so a rename followed during
    the rollout can leave its memory's text as written: `namespace.validate` lists the
    edit of a `moved` link, as before. A link that read `moved` before N served is
    marked only when a recheck next rewrites it (its file changed and its lines shifted,
    for one): until then its memory's text stays as written and listed, and no backfill
    marks it. A link that read `changed` at its new place before N served is marked
    only when it moves again, and so is one whose mark an older build's recheck dropped
    as it rewrote the link outside a `revise` namespace. The revision is a
    `memory.update_by_id` write, which N-1 reads as any other version; N also writes the
    row's `files`, an existing column. N links the revised memory itself, and writes a
    `changed` link under the revised text with the baseline it had: rows of the link
    table as any other, under the inputs hash of the memory as it is, so N-1's linker
    finds the memory linked and makes no link again. Under the Postgres authority N
    writes those rows also while the revision's publication is pending, and its policy
    step leaves them until ClickHouse holds the head; an N-1 policy step that reads the
    old head in that window drops them, and the linker then makes them `fresh`.
    `renamed` is one more number in the pass outcome. No gate holds the rollout.

68. **Code store names are reserved** (migration `118_store_names_reserved.sql`): N's
    gate refuses every request that names a namespace of the form `crs-` and 24 hex digits
    (only a platform admin's `erasure.request` may name one), with auth on or off, as
    rule 51 does for mirrors, and through the same helper. `namespace.register` and
    `namespace.restore` refuse the form, and N's org-wide scopes, the `sql_v1_` views and
    the analytics export leave it out. The analyst's event views hide it too, so the
    analyst entity version is 7: a build writes the entities only when its version is at
    least the stored one, so N-1 (version 6) never puts its narrower views back over N's.
    N-1 admits the form as any other name. The
    migration refuses to run while any namespace of the form is registered or holds live
    rows in ClickHouse, naming up to ten as `org/namespace` with their tables and counting
    the rest; the operator clears it with N-1, as rule 51 says. N writes no such name:
    the build that creates code stores comes after this one, so the build beside it
    already refuses the form, and the one gap is a name an N-1 process registers or
    writes after the migration ran. `tests/unit/test_store_names_refused.py` checks N's
    side, and the mixed-version gate does not check this rule.
69. **Workspace crawl sources** (migration `119_workspace_crawl.sql`): N adds a source's
    approval, registrant, selection and credential hash columns and a listing's source
    generation. A crawl source is stored with `credential_mode` `crawl`, mirrored access
    and the legacy kind and credential columns empty. N's `add`, `update` and `rotate`
    of a crawl answer 503 `OVERLOADED` while any live process reports a schema version
    below 119, so N-1 never serves beside a crawl row N wrote during a rollout. N-1 that
    meets one anyway refuses it: its `credential_for` admits only `shared` and
    `connected` rows, so its sync turn fails as `credential_invalid` before any provider
    request, writing only its sync state, and its `check` and `rotate` answer
    `SOURCE_NOT_SERVED` for a mirrored row. An N-1 `remove` or namespace retirement
    retires the row and queues its copies' retirement; `loom.knowledge_sources` is not a
    carried table, so the row it writes holds the new columns' defaults, which clears
    the selection, approval and registrant. N-1's mirror leg admits only `shared` and
    `connected` rows, so it answers none of a crawl's copies. A rollback stops every
    mirrored source and erases every mirror before an N-1 replica starts, as the
    mirrored sources' [procedure](document-sources.md#rolling-upgrades) says.
    `tests/unit/test_crawl_fleet_migration.py` checks N's side, and the mixed-version
    gate does not check this rule.

70. **A TypeScript delta's held edges** (`ScipFile.held_edges`, written by
    `scripts/scip_harness/scip_to_delta.py`): a delta that indexed one member lists a
    reference to a term the index holds no definition of apart from the file's `edges`,
    and N's `code_scip_apply` moves it into `edges` when the stored compiler-tier row of
    its target is a function. The delta stays `delta_version` 1. N-1 does not know the
    list: Pydantic ignores it, so an N-1 apply of the same delta, in a code-only rollout
    where the workers' leader is still N-1 or after a rollback, writes the edges it wrote
    before and none of the held ones, and nothing fails. An edge N-1 left out stays out
    until N applies the file again. A held edge is never an `edges` entry, so N-1 cannot
    write one into a const or a field. `tests/unit/test_scip_ts_kind_prepass.py` checks
    the delta N-1 reads, and the mixed-version gate does not check this rule.

71. **A `/help` address** (N drops the dashboard's docs view and opens docs on the docs
    site): an N-1 tab pushed `/help?page=<page>#<anchor>` entries, and after the
    ReloadBar's reload on N, Back or Forward onto one reaches N in the same document. N
    replaces the entry with that page and section on the docs site (`helpAddressDocs` in
    `frontend/src/lib/docsLinks.ts`), which describes the latest `main` and can be ahead
    of N. The server keeps serving the `help` page segment for bookmarks, which N answers
    the same way at boot (`frontend/src/main.tsx`), so this answer stays as long as the
    segment is served. A sign-in an N-1 tab started on its docs view and finished on N
    within ten minutes (`SIGN_IN_TTL_MS` in `frontend/src/lib/linkToken.ts`) lands on the
    landing page instead: `returnToSignInStart` restores the start address after the boot
    check has run. The mixed-version gate does not check this rule;
    `frontend/e2e/help-address.spec.ts` ("an entry an earlier build pushed opens its page on
    the docs site on Back after a reload") checks the history entry, and no test checks the
    sign-in case.

72. **An agent's usage label names its run and principal** (migration
    `120_usage_label_provenance.sql`): N adds `run_id`, `actor` and `credited_at` (default
    `ts`) to `loom.memory_usage_events`, with bloom indexes on `run_id` and `actor` and a
    minmax index on `credited_at`, and stamps the run and principal on every `used`,
    `evidence` and `harm` label it writes. N-1 stamps neither, so its labels read as the
    server's own events and `run.retract_credit` never reaches them. A compensation is an
    event of an existing `event_type` with a negative `event_count`, and every reader of the
    table (the totals view, the fold, the search payload, the label gauge) sums
    `event_count`, so N-1 nets it as N does: nothing double counts and nothing new is
    parsed. Two differences while an N-1 process leads the fold: it skips a memory whose
    every total is zero after a retraction and leaves its last folded boost, and it takes a
    compensation's time as the memory's last activity, so a retracted memory's decay
    restarts. What it folded so stays after N leads: no counter N compares is behind, so the
    memory is folded again only at its next event. N counts the compensations, writes the
    base back and keeps as the last activity the later of the last recall, the newest credit
    that still counts, and the memory's own last write. N saves its watermark as the fold's
    cursor at the end of every complete pass, so an N
    leader that starts cold folds what the last one had not reached; an N-1 leader reads
    that cursor as a partial scan's and resumes from it too, and N reads the reset an N-1
    pass leaves as no saved watermark. An erasure an N-1 process runs does not know the
    columns, and its census does not count them, so it verifies clean while it leaves the
    namespace's events, or the user's principal and run on the labels N stamped; step 19 of
    the [upgrade procedure](../operations/upgrades.md#upgrade-procedure) and the rollback
    note run those erasures again once N serves alone. N-1 ignores `run.complete`'s
    `memories_delivered` and credits every `memories_used` key, so the Python SDK's
    `RunScope` sends as `memories_used` only the used keys among those it delivered (or an
    answer cited), and N-1 credits the same keys as N.
    `tests/unit/test_usage_credit_retraction_sql.py` and `tests/unit/test_usage_fold_sql.py`
    check N's side, and the mixed-version gate does not check this rule.

73. **Owner erasure covers worker sources** (`connected_accounts._erase_worker_owners`):
    N's SCIM user delete erases the user's worker source rows, which N-1 only preserves.
    N-1 still answers such a delete 409 `PRECONDITION_FAILED` for an owner with worker
    rows, after it has stopped and revoked their accounts and erased their Postgres
    worker rows, and erases none of the owner's registry rows, native or worker. The
    errors reference marks that 409 not retryable, so a provider need not send the
    delete again: once N serves every replica, the operator sends each such delete
    again, which N completes (step 20 of the [upgrade
    procedure](../operations/upgrades.md#upgrade-procedure)). Each build erases only rows
    of the deleted owner, so neither undoes the other. N-1 refuses
    `knowledge.source.remove` of a worker source with `SOURCE_WORKER_OWNED`, which N
    serves. No gate holds the rollout, and the mixed-version gate does not check this
    rule.

74. **An active worker source registration** (`knowledge.source.worker_register`, a
    `loom.knowledge_sources` row with `source_kind = 'mcp'` and
    `credential_mode = 'worker'`, no migration): N writes the first active worker rows,
    through its one store writer that accepts an active worker row
    (`sources.insert_worker_registration`); every other writer, in both builds, writes a
    worker row only inactive. N-1 keeps a worker row's raw columns in its history and never
    interprets them, and treats an active one as it treats any worker-marked row.
    `knowledge.source.list` and `inspect` show it as `mcp` with its details withheld, and
    the dashboard offers no action on it; `check`, `update`, `rotate`, `sync_now` and the
    push operations refuse it with `SOURCE_WORKER_OWNED` before they write, `remove` writes
    it inactive, and `add` answers `SOURCE_EXISTS` for its name. Its sync worker, mirror
    reads and pending retirement skip it, connected-account stop and its census match native
    rows only, and `loom secrets reseal` finds no sealed value in it. Namespace retirement
    (`code.repo.remove`, `namespace.delete`, `collection.delete` and the erasure step)
    writes it inactive with its bytes unchanged. N-1's `knowledge.source.live` decodes an
    active worker row as N does, so it serves the new source to its owner. In both builds
    owner erasure, which SCIM user deletion runs, deletes the owner's worker rows (rule 73).
    N-1's restore cleanup refuses for the whole deployment while any worker row exists; N's
    worker-source step, which runs before the connected-account cleanup, refuses only a
    worker row other than an assignment that it cannot verify
    ([document sources](document-sources.md#erasure-and-audit)). N counts
    an active worker source with connected sources, the class of sources on a person's own
    account, in the per-namespace (`knowledge_connected_sources_max_per_namespace`) and
    per-person (`knowledge_connected_sources_max_per_person`) quotas, and so does its
    connected `add`. N-1 counts it with shared sources until it drains: on an N-1 replica
    worker sources take slots of `knowledge_sources_max_per_namespace`, so an
    administrator's shared `add` there can answer `SOURCE_QUOTA` early, and its connected
    `add` does not count them. N-1 serves neither setup operation, so it answers a preview
    or a registration routed to it as an unknown operation; the evidence a preview returns
    opens on any N process. No gate holds the rollout.
    `tests/unit/test_mcp_worker_setup_register.py` checks N's writer, and the mixed-version
    gate does not check this rule.

75. **Read receipts** (`loom.read_receipts`, migration `122_read_receipts.sql`): N-1's
    erasure saga has no step for the table. So while any live replica's schema version is
    below 122, or no heartbeat has been read, N queues no receipt, as it records no miss
    under rule 48; reads answer as before. Before a rollback, turn
    `read_receipts_enabled` off with `loom settings set` and truncate the table, then
    truncate it again once every N process has exited, the send bound
    (`rmt_carry.send_bound_s`) has passed since the last one exited and neither
    `system.processes` nor `system.asynchronous_inserts` shows an insert into the table
    ([read receipts](read-receipts.md#rolling-upgrades), the
    [rollback note](../operations/upgrades.md#rollback)).
    `tests/unit/test_read_receipts.py` checks the gate; the mixed-version gate does not.

76. **The session's run on a run row** (`metadata.session_run` on `loom.agent_runs`, no
    migration): over MCP, N labels `knowledge.get`, `memory.get_by_id`, `memory.for_file`
    and `procedure.match` with the session's run, and a run that `run.begin` opens there
    stores that run's id in `metadata.session_run`, a key only N's server writes. N-1
    labels none of the four, so a call it serves is filed under no run in every ledger it
    writes. N-1 stores a `metadata.session_run` a client sends as sent, lets
    `run.complete` overwrite the stored one, and drops the server's on a begin sent again;
    its truncation marker drops the key. A run opened through an N-1 replica names no
    session run, and nothing adds one later unless its begin is sent again in an MCP
    session through N. N reads what N-1 wrote: a `session_run` of another form reads as
    absent, and one of the session-run form can be a client's, so the value chooses which
    receipts a run is read by and never whose
    ([read receipts](read-receipts.md#the-receipt-row)). Both builds make the same id for
    a session's run, so a session served by both keeps one run. No gate holds the
    rollout. `tests/unit/test_run_ledger.py` and `tests/unit/test_mcp_session_runs.py`
    check N's side, and the mixed-version gate does not check this rule.

77. **Worker copies** (`knowledge_source_worker_copies_enabled`, no migration): with the
    setting on, N registers owner-only `snapshot` and `selected_refresh` worker sources,
    syncs their copies into the collection's mirror, serves those copies to the owner
    and queues their retirement on `knowledge.source.remove`, namespace retirement and
    owner erasure. N-1 registers no such source, its sync worker and mirror reads skip
    every worker row, its `knowledge.source.live` refuses a non-live registration, and
    its removal paths queue no worker copy. So the operator turns the setting on only
    once every replica runs N; it is off by default, so the rollout itself writes no
    copy. Whatever the setting, N's `knowledge.source.remove` and namespace retirement
    queue a worker source's copies and write its inactive row with `pending_delete`,
    since a copy written while the setting was on outlives turning it off. With no copy
    the entry finds nothing to delete: N clears it, and N-1's retirement worker leaves
    it pending, since it still counts an inactive worker row as blocking. A rollback to
    N-1 leaves the copies in the mirror, unserved, and an owner erased or a source
    removed under N-1 queues none of them: before rolling back, remove every snapshot
    and selected-refresh worker source with N and let the `knowledge_source_retire`
    worker drain. A source worker build older than N's names no reason on its `403`, so
    N never retires a copy on its denial, and an N-1 Loom ignores the reason N's worker
    adds: a refused resource's copy is kept and its source's copies stop being served
    after the stale window, until a worker that names the reason answers. A copy
    answering `unsupported` follows the
    [lapsing rule](mcp-source-worker-boundary.md#stored-copies-and-refresh) with either
    worker build. No gate holds the rollout. `tests/unit/test_worker_source_copies.py`
    checks N's side, and the mixed-version gate does not check this rule.

78. **The session run's caller and the run on an op ledger row** (no migration): over
    MCP, N takes the caller of a session's run from the keys the op's input declares,
    as the read scope gate does, so a call joins the run exactly when the gate resolves
    its read scope. N-1 reads every argument. A call N-1 serves that names a `user_id`,
    `session_id` or `read_scope` on an op with no such field, where that key resolves no
    scope (a token pinned to a user names another user, a `read_scope` needs a user or
    session nobody supplies), begins no run and is filed under no run in every ledger
    N-1 writes, and a write among them carries no `run_id`; N labels or stamps it like
    the same call without the key. N-1 begins the session's run on a `knowledge.get`
    that names the session of an `own_session` token, or the user of an `own_user`
    token with no pin, and files the run's row under that session or user; N begins
    none there, since the gate binds no scope for that read. Over both transports,
    N-1's row in `loom.agent_events` names a `run_id` the request names on an op whose
    input has no such field, where N's names the run bound to the request, as the
    request's receipts do. Both builds make the same id for a session's run, so a run
    either build began is joined by the other, and the rows N-1 wrote stay as they are.
    No gate holds the rollout. `tests/unit/test_mcp_session_runs.py` and
    `tests/unit/test_ledger_invariants.py` check N's side, and the mixed-version gate
    does not check this rule.

79. **The `other_namespaces` section of a pack** (`context.pack`, no migration): N
    renders the section and takes its name in `only_sections`, `section_token_budgets`
    and `block_order`. N-1 renders no such section, refuses a request that names it in
    `only_sections` with a 422 (its list of section names does not hold the value) and
    ignores the name in the other two fields. So a pack N-1 serves lacks the section
    and is otherwise what N serves, and a session whose packs alternate between the
    builds sees the section come and go, which moves its stable prefix. No shipped
    client names the section, and none may name it in `only_sections` before the
    release that serves it is on every replica. The section reads existing tables
    through existing statements and writes only the read receipts and served counters
    a pack already writes, under each row's own namespace, so a rollback leaves nothing
    behind. No gate holds the rollout.
    `tests/unit/test_context_pack_other_namespaces.py` checks N's side, and the
    mixed-version gate does not check this rule.

80. **A namespace's curator mode** (`loom.namespaces.curator_mode`, migration
    `123_namespace_curator_mode.sql`): N stores the mode a namespace admin sets with
    `namespace.register` and writes it forward with the rest of the registry row. N-1
    builds that row without the column, so a `namespace.register` N-1 serves during the
    upgrade returns the namespace's mode to the column's default, which reads as `off`,
    and N-1 ignores a `curator_mode` it is sent (rule 12). The loss is toward `off`: the
    admin sets the mode again once every replica runs N. N-1 answers `namespace.get` and
    `namespace.list` without the field. N serves a stored word it does not accept on a
    write as it is, and keeps it through a register that omits the field, so a mode a
    later build adds outlives a write N serves. No gate holds a write of the mode
    ([the namespace's mode](curator.md#the-namespaces-mode)); the pass that reads it
    waits for the fleet (rule 83). `tests/unit/test_namespace_curator_mode.py` checks
    N's side, and the mixed-version gate does not check this rule.

81. **A source assigned to a worker subject** (`worker_subject` on
    `loom.knowledge_sources`, migration `124_knowledge_source_worker_subject.sql`): N
    writes a worker row with `access` `namespace`, no owner and the subject that syncs
    it ([assigned sources](document-sources.md#a-source-a-worker-syncs-for-an-agent)).
    N-1 does not know the column. It lists the row as a worker source with its details
    withheld, skips it in its sync, refuses its other ops with `SOURCE_WORKER_OWNED`,
    and never writes it active: its only rewrite retires the row, which leaves
    `worker_subject` at the column's default `''`, a row that is assigned to nobody. So
    `knowledge.source.worker_assign` answers 503 `OVERLOADED` (`retry_after_s` 30) while
    any live process of any deployment on the ClickHouse service reports a schema
    version below the migration, or no heartbeat has been read; the gate reads the
    number from one constant, which `tests/unit/test_assigned_source.py` holds to the
    migration's file name. The gate covers the roll forward only. N-1's
    `grants.share_agent` does not refuse a namespace that holds an assigned source, so a
    rollback below N is unsupported while one is active: remove each with
    `knowledge.source.remove` first. This statement lists them:
    `SELECT org, namespace, name FROM loom.knowledge_sources FINAL WHERE active AND credential_mode = 'worker' AND access = 'namespace' AND worker_subject != ''`.
    A removed assignment's retirement entry is filed under the namespace itself
    ([removing an assigned source](document-sources.md#removing-an-assigned-source)).
    N-1's queue scan filters on a mirror name, so it never reads an entry filed under a
    plain namespace: the entry waits for a retirement pass of N, and the name it holds
    answers `SOURCE_RETIRING` until then. No assigned row exists before the gate above
    opens, so no such entry is written while a process below the migration serves.
    N serves `knowledge.source.worker.claim` and `knowledge.source.worker.commit`
    ([a worker subject's turn](document-sources.md#a-worker-subjects-turn)) and writes
    the turn's keys into the source's sync state, a state row N-1 already stores as
    JSON and never reads for a worker row. N-1 answers both ops as unknown, so a worker
    routed to it retries; it refuses `sync_now` on the row with `SOURCE_WORKER_OWNED`.
    Only these handlers write the statuses `importing`, `needs_reconnect`, `blocked`
    and `revoked`, and N-1 shows no worker row's `sync`. A rewrite of the row by N-1
    changes its version, which ends the turn in progress: its next commit answers
    `CLAIM_LOST`.
    N also serves `knowledge.source.worker.stored` and `knowledge.source.worker.put`,
    which N-1 answers as unknown. A copy a turn uploads is a document row and chunk
    rows of the shape N-1 already reads, and a copy a turn retires is a tombstone N-1
    honours. A retirement entry with `reason` `revoked` is filed as a removal's is, so
    N-1's queue scan never reads it. A commit N-1 serves keeps the `retired` key of the
    sync state it read, so `sync.removed` can include an earlier turn's count until N
    serves the first commit of a turn.
    N's retirement worker queues an entry with `reason` `expired` for an assigned source
    nobody verified within the copy age bound
    ([copies of a connection nobody verified](document-sources.md#copies-of-a-connection-nobody-verified))
    and writes `copies_expired_at` into the source's sync state. N-1 has no such scan
    and queues no such entry. The entry is filed as a removal's is, so N-1's queue scan
    never reads it and it waits for a retirement pass of N, and `copies_expired_at` is a
    key of the state row N-1 never reads for a worker row. The scan's position in the
    worker's resume cursor is an exception to rule 4, described there.
    N assigns a source to a subject that is no agent's, in a shared namespace
    ([where an assigned source lives](document-sources.md#where-an-assigned-source-lives)),
    and offers that subject its sources across the org. The row has the shape of every
    assigned row, so N-1 lists it, retires it on `remove` and expires its copies as it
    does an agent's. N-1 refuses to make or change one with 422
    `SOURCE_WORKER_NAMESPACE` and answers that subject's claim `none`, since it reads
    only an agent's own namespace; a worker routed to N-1 polls again, and its `stored`,
    `put` and `commit` on a turn N opened are served by both builds. No gate holds the
    rollout. After a rollback below N such a source is never claimed: its copies are
    served until the copy age bound retires them, or until its registrant removes it.
    The mixed-version gate does not check this rule.

82. **The `primer`, `pin` and `unpin` sections of `curator.status`** (no migration): N
    computes them from tables both builds hold and writes nothing. N-1 refuses a
    `sections` list that names one of them with a validation error, and its answer
    holds no field for them. A client that wants every section sends the empty list,
    which both builds accept, and reads a section missing from the answer as not
    computed; `loom curator status` does both. N-1 lists in `pin` only the facts served
    on 3 of the last 7 days and sends no `readers`, `sessions` or `partial`; the command
    and the dashboard print the days alone for a finding without `readers`. No gate
    holds the rollout, and a rollback
    leaves nothing behind. `tests/unit/test_curator_status.py` and
    `tests/unit/test_cli_curator.py` check N's side, and the mixed-version gate does not
    check this rule.

83. **The curator's scheduled pass** (the worker `curator`; `loom.namespace_finding_counts`,
    migration `159_namespace_finding_counts.sql`): N's worker
    writes a row of `loom.agent_runs` for each pass, under the id `cur-` and ten digits
    ([the scheduled pass](curator.md#the-scheduled-pass)). N-1 has no such worker. A
    tick makes no pass while any live process of any deployment on the ClickHouse
    service reports a schema version below the migration that adds
    `loom.namespaces.curator_mode`, or no heartbeat has been read: a build below it
    cannot read the column, and lets a caller's `run.begin`, `run.complete` and
    `run.grade` write under a pass's id. The gate reads the number from the constant
    rule 80's test holds to the migration's file name. A build with the migration
    serves a pass's row through `run.get` and `run.list` and refuses a caller's write to
    it. A row a caller opened under such an id before the fleet reached the migration
    stays in the ledger: its `version` is the nanosecond clock, below the floor every
    read of pass rows applies, so no tick and no later reader takes it for a pass. The
    switch `LOOM_CURATOR_ENABLED` is read at start, so a replica runs the worker only
    once it runs N with the switch set. A rollback leaves the pass rows, which N-1
    serves as it serves any run; they hold counts and codes and follow the ledger's
    retention. The pass stores its finding counts in `loom.namespace_finding_counts`
    only once every live process is at the migration that adds the table, read the
    same way from a constant `tests/unit/test_finding_counts.py` holds to the file
    name; a pass of an older build stores none, so a day can have no row during an
    upgrade. N-1 neither reads nor writes the table, and a rollback leaves its rows to
    their TTL. `tests/unit/test_curator_worker.py` checks N's side, and the
    mixed-version gate does not check this rule.

84. **A namespace's skills** (`loom.skills`, migration `128_skills.sql`): N-1 serves no
    `skill.save`, lists and reads no team skill, ignores the `namespace_scope`, `state`,
    `open_draft_only`, `revision` and `history` fields of `skill.list` and `skill.get`
    (rule 12), and a namespace erasure it runs has no step for `loom.skills`. So
    `skill.save` answers 503 `OVERLOADED` with `retry_after_s: 30` until a fresh,
    nonempty fleet view shows every live replica at migration 128 or later, processes
    outside the deployment on the same ClickHouse included (`machines.fleet_at`): no
    skill is written while an N-1 replica could erase its namespace. `loom skill save`
    asks `ops.capabilities` first and exits 2 on a replica without the op. A rollback to
    N-1 after skills exist leaves them in place and unread, and a namespace erasure N-1
    runs then leaves them too; run that erasure again once N serves alone.
    `tests/unit/test_skill_save_refusals.py` checks the refusal and
    `tests/unit/test_skills_migration_constant.py` the number; the mixed-version gate
    does not check this rule.

85. **The dashboard adds a document source only after a stated access rule** (no
    migration): N's dashboard words who reads a source's copies from the `access_rule`
    of `knowledge.source.list`, `inspect` and `add`
    ([who reads a source's copies](../features/knowledge.md#who-reads-a-sources-copies)),
    and its **Add source** needs a Check whose answer carries a policy it words. N-1
    answers no `access_rule`. While both builds serve, a Check that a replica of N-1
    answers states no rule: the add dialog says the server did not say who can read the
    copies and keeps Add off until a Check is answered by N, and a source's details say
    the server does not say. No answer reads as a rule the server did not state. N-1's
    dashboard bundle ignores the field, and `knowledge.source.add` outside the dashboard
    needs no rule. No gate holds the rollout, and a rollback leaves nothing behind.
    `frontend/src/flows/KnowledgeSourceDialog.test.tsx` checks N's side, and the
    mixed-version gate does not check this rule.

86. **Regression suites** (`loom.knowledge_suites`, migration
    `130_knowledge_suites.sql`): N-1 serves none of the `knowledge.suites.*` ops, and a
    namespace erasure it runs has no step for the table. So `knowledge.suites.publish`
    answers 503 `OVERLOADED` while any live replica of any deployment on the store is
    below schema version 130, or no heartbeat has been read (`machines.fleet_at`): no
    suite is written until every replica can erase one. `knowledge.suites.get` and
    `knowledge.suites.list` are not held. A rollback after suites exist leaves the rows
    in place, unserved, and a namespace erasure N-1 runs then leaves them too; run that
    erasure again once N serves
    ([regression suites](regression-suites.md#rolling-upgrades), the
    [rollback note](../operations/upgrades.md#rollback)). Draft cases
    (`loom.knowledge_suite_drafts`, migration `135_knowledge_suite_drafts.sql`) are held
    the same way at schema version 135: the `knowledge_suites.delete` step of a build
    below it leaves the drafts, so `knowledge.suites.add_draft` and
    `knowledge.suites.dismiss_drafts` answer 503 `OVERLOADED` with `retry_after_s: 30`
    until every live replica is at it, and a rollback leaves the draft rows as it leaves
    the suites. A build without draft cases refuses to publish a draft's id that the
    suite's current revision does not hold, and publishes a suite that already holds
    one: a draft is taken through a replica of N, and the suite it is in then publishes
    on either build. N-1 answers `knowledge.suites.get` and `knowledge.suites.list`
    without drafts. The three case kinds ship
    together: a later kind is a value N-1 would refuse to read back, so it takes two
    releases under rule 3. `tests/unit/test_knowledge_suites.py` and
    `tests/unit/test_knowledge_suite_drafts.py` check the gates; the mixed-version gate
    does not.

87. **Stewardship** (`loom.stewardship_events`, migration `132_stewardship_events.sql`):
    N-1's erasure saga has no step for the table. So while any live replica's schema
    version is below 132, or no heartbeat has been read, N refuses `stewardship.assign`
    and `stewardship.review` with a 503 and a 30-second retry; `stewardship.list` and
    `stewardship.get` are served, and N-1 serves none of the four. A build with the
    table and without `stewardship.review` answers 404 for it and reads the `review`
    rows a newer replica wrote. A build that knows no `document` target (no migration:
    `target_kind` is a plain string in the table) tolerates the rows a newer replica
    writes for one. It compares the kind as a string before it builds an item, so its
    `stewardship.list` leaves document items out of its rows and its counts, and it
    answers 422 `VALIDATION_FAILED` for `target_kind=document` on `stewardship.get`,
    `stewardship.assign` and `stewardship.review`; a retry that reaches a newer
    replica is served. Its admission of a memory does not count document items, so
    while both builds serve, a namespace can pass the 500-item ceiling, and a
    namespace that reaches 1,000 items fails its list on both builds until an admin
    ends items with `review_every_days=0`. A dashboard page loaded from the older
    build draws a document item a newer replica lists as a memory row, whose actions
    address a memory of that key and write nothing to the document's item; reload the
    page once the roll ends. After a rollback the document items stay stored and
    unlisted, and both erasure steps still cover them, since neither selects by kind.
    No row exists before the fleet is on N,
    so a roll forward leaves nothing for N-1's erasure to miss. After a rollback, an
    erasure N-1 runs leaves the namespace's rows, or the user as steward and actor on
    them; request it again once N serves alone
    ([stewardship](stewardship.md#rolling-upgrades), the
    [rollback note](../operations/upgrades.md#rollback)).
    `tests/unit/test_stewardship_assign.py` checks the gate; the mixed-version gate does
    not.

88. **An unknown key inside `memory.apply`'s `target` or an action block** (no
    migration): N refuses it at validation with 422 `VALIDATION_FAILED` naming the
    key's path, and the call does not run
    ([unknown and removed fields](../reference/http-api.md#unknown-and-removed-fields)).
    N-1 drops the key and runs the call on what is left: a filter that lost a predicate
    selects more rows than the caller wrote, and a block that lost a key acts on its
    defaults. While both builds serve, the same call is refused by one replica and run
    by another, so a client sends only the documented keys of `target`,
    `target.filter`, `target.search`, an entry of `target.rows`, `expire`, `lock`,
    `label` and `demote`. Rule 12
    does not hold inside these objects: a field a later build adds to one of them is
    refused by the build before, not ignored. A field removed from one of them is
    refused from then on, not served and named in `ignored_args`. No gate holds the
    rollout, and a rollback leaves nothing behind. `tests/unit/test_memory_apply.py`
    checks N's side, and the mixed-version gate does not check this rule.

89. **The session's reads in `run.reliance`** (no migration): for a run whose row names
    a session's run in `metadata.session_run` (rule 76), N also lists the receipts under
    that run stamped while the run was open, in the namespace the call names. N-1 reads
    the run's own id alone. So an answer N-1 serves lacks the session's reads, a
    reported key the session read reads `not_recorded` there, and a client that repeats
    the call sees the items come and go until every replica runs N. N's dashboard words
    the session's reads from the run's row, so its line shows whichever build answers.
    The read writes nothing and both builds read the same rows, so a rollback leaves
    nothing behind ([read receipts](read-receipts.md#rolling-upgrades)). No gate holds
    the rollout. `tests/unit/test_run_reliance.py` checks N's side, and the
    mixed-version gate does not check this rule.

90. **A connection record's `resource_realm`** (source worker only, no migration): source
    worker build N reads a connection record with or without `resource_realm` and attests
    the realm's digest at enrollment; N-1 refuses a record that carries the field and
    answers `unavailable` for every read and enrollment of it. So the operator writes a
    realm into a record only once every worker replica runs N. Every Loom build accepts the
    digest. Loom keeps the digest an account was first enrolled with, so a connection gains,
    changes or loses a realm only under a new connection ID, and a worker source stays bound
    to the connection it was registered on: each source of the old connection is registered
    again on the new one under another name, since `knowledge.source.worker_register`
    answers `name_taken` for a name an active source holds and for one a removed worker
    source keeps, and the old source is removed, which retires its copies. A rollback of the
    worker to N-1 stops every source on a realm-bearing connection; before rolling back,
    either move each such connection to a new connection ID without a realm and register its
    sources again there under other names, or accept that they stop. No gate holds the
    rollout. `source_worker/tests/test_credential_store.py` and
    `source_worker/tests/test_enrollment_http.py` check N's side, and the mixed-version gate
    does not check this rule.

91. **Results of a regression suite's cases** (`loom.knowledge_suite_results`, migration
    `133_knowledge_suite_results.sql`): N-1 serves neither
    `knowledge.suites.submit_results` nor `knowledge.suites.results`, and the
    `knowledge_suites.delete` step of a namespace erasure it runs deletes the suites and
    leaves the result sets. So `knowledge.suites.submit_results` answers 503 `OVERLOADED`
    with `retry_after_s: 30` while any live replica of any deployment on the store is
    below schema version 133, or no heartbeat has been read (`machines.fleet_at`): no
    result set is written until every replica can erase one. `knowledge.suites.results`
    is not held. A rollback after result sets exist leaves the rows in place, unserved,
    and a namespace erasure N-1 runs then leaves them too; run that erasure again once N
    serves ([regression suites](regression-suites.md#rolling-upgrades), the
    [rollback note](../operations/upgrades.md#rollback)). The three outcomes (`pass`,
    `fail`, `unavailable`) ship together: a later outcome is a value N-1 would refuse to
    read back, so it takes two releases under rule 3. `tests/unit/test_suite_results.py`
    checks the gate; the mixed-version gate does not.

92. **Copy rules** (`loom.memory_copy_rules`, created by the migration
    `memory_copy_rules`): N serves `memory.copy_rule.set`, `memory.copy_rule.list`,
    `memory.copy_rule.delete` and `memory.copy_rule.run`; N-1 answers each as an unknown
    operation. N-1's erasure
    saga has no step for the table (rule 14), so `memory.copy_rule.set` stores nothing
    and answers 503 `OVERLOADED` with a 30-second retry until every live replica, in
    every deployment on the store, runs that migration: no rule exists while an N-1 saga
    can run. `list`, `delete` and `run` are not gated, since none stores a rule. A run
    with `dry_run: false` writes `proposed` copies to `loom.memory`, rows every build
    reads and erases, under a `source_trace` starting with `copy_rule:`, which a build
    that only previews does not refuse on a request (rule 12 covers that build's answer
    to a run). The gate covers the roll forward only: after a rollback the rules stay stored, nothing reads
    them, and a namespace erasure N-1 runs leaves the rules stored in the erased
    namespace or reading from it (names, typed conditions and the owner's subject, no
    memory value) until the erasure is run again on N. A condition a later build adds,
    such as `served_to`, makes a rule unreadable on this build, never wider: `list`
    serves it with `readable: false` and `run` answers 422 before it reads a memory
    ([copy rules](copy-rules.md#rolling-upgrades)).
    `tests/unit/test_copy_rule_ops.py` checks N's side, and the mixed-version gate does
    not check this rule.

93. **A skill's decisions and its published reads** (no migration): `skill.decide`
    writes `publish`, `reject` and `archive` rows to `loom.skills`, acts the fold of N-1
    already reads. N-1 serves no `skill.decide`, answers the decided rows to the writers
    of the namespace, and serves no team skill below `writer`. While both builds serve,
    a reader that a replica of N-1 answers gets the missing body for a published skill
    and N's answer on a retry: a publish is served by N alone, which is the closed
    direction, so no gate holds the rollout. N-1 writes no read receipt for a fetch and
    answers no `approved_by` or `published_at`. Its reports count the calls of the
    `loom skill` commands, which name the consumer `loom-cli-inspect`, as use of the
    namespace until it is replaced. `loom skill publish`, `reject` and `archive` ask
    `ops.capabilities` first and exit 2 on a replica without the op. A rollback to N-1
    leaves the rows in place, read by writers and served to no reader.
    `tests/unit/test_skill_reads_published.py` and `tests/unit/test_skill_decide.py`
    check N's side; the mixed-version gate does not check this rule.

94. **The mode a close applied** (`metadata.retain` on `loom.agent_runs`, no migration):
    N's `run.complete` stores the retain mode it applied in `metadata.retain`, over a
    value a client sent, and N's extraction worker applies a `demote` or `expire` it
    reads there to the rows a deferred extraction writes under the closed run. N-1
    stores no mode and leaves a client's `retain` key as sent; its worker reads no run.
    So a run closed through N-1 reads as `keep` to N, and the rows a replay writes under
    it keep their standing, as do the rows of a replay an N-1 worker makes, whichever
    build closed the run. One case differs: a run closed through N-1 whose client sent
    `retain` as its own metadata key with the value `demote` or `expire` reads to N as
    closed with that mode. N-1 treats N's key as any other metadata, and nothing else
    reads it, so a rollback leaves nothing behind. No gate holds the rollout.
    `tests/unit/test_run_ledger.py` and `tests/unit/test_extraction_queue.py` check
    N's side, and the mixed-version gate does not check this rule.

95. **The curator mode `assist`** (no migration): N accepts `assist` in
    `namespace.register` and stores the word in `loom.namespaces.curator_mode`; a pass
    of N over such a namespace asks a model about its pending proposals and adds
    `prompt_version`, `model`, `llm_calls`, `spend_usd`, `opinions` and `unanswered` to
    its row's metadata ([the model step](curator.md#the-model-step)). N-1 refuses the
    word on a write with 422, serves a stored one as it is, keeps it through a register
    that omits the field, and its worker runs the namespace's pass as `findings`: it
    calls no model and records `findings` as the mode it ran in. While both builds
    serve, a namespace set to `assist` therefore gets its opinions from the passes a
    replica of N runs. N's tick takes a namespace whose newest closed pass ran in
    another mode, so a pass of N-1 is followed by one of N at N's next tick: one more
    pass a cadence at the most. N-1's `curator.status`
    refuses `sections: ["opinions"]`, as it refuses any section it does not know, and
    answers no `opinions`, no `proposals.with_opinion` and no `model`, `llm_calls` or
    `spend_usd` on `last_pass`; a client reads each as not computed. No gate holds the
    rollout. A rollback leaves the stored mode and the pass rows: N-1 serves a row's
    metadata, opinions included, as it serves any run's, and sends nothing to a model.
    A pass of N in this mode also drafts answers
    ([the draft step](curator.md#the-draft-step)): it sends the model the questions
    people keep asking that no search answered and the passages of the namespace's
    shared documents that answer them, and adds `shown` and the step's codes to the
    `questions` of its row. N-1 sends neither, and its `curator.status` leaves a code
    it does not know out of `last_pass.questions`. The sending starts at the first
    pass a replica at this build runs once every live replica has migration 139,
    which is during the rollout when the previous build already has that migration;
    an operator who wants no question or passage sent sets the namespace to
    `findings`, or the org's model switch off, before the first replica is upgraded.
    The step reads the switch before every call from the process's copy of it, which
    is at most `LOOM_MODEL_CALLS_POLICY_REFRESH_SECONDS` old, so a switch turned off
    through another replica stops the calls within that time. The step makes no call
    and writes no `curator_draft` candidate until every live replica has migration 139
    (rule 104). A rollback with drafts written follows rule 104.
    `tests/unit/test_curator_drafts.py` checks that no draft step runs before the fleet
    is ready.
    A pass of N also takes the namespace's open missing-knowledge reports as questions
    ([a report as a question](curator.md#a-report-as-a-question)), with no migration:
    it sends the embedder and the model the first 600 characters of a report, from the
    first pass a replica of N runs for a namespace in `assist`, and an operator who
    wants none sent sets the namespace to `findings` before the first replica is
    upgraded. N-1 drafts from no report. Its review shows a report's draft as a draft
    whose question is no longer kept, with the same evidence and the same acceptance by
    hash, and an erasure it runs leaves a draft whose report it deleted: N's residue
    census counts that draft, and the next run of the erasure on N removes it.
    A pass of N also prepares corrections
    ([prepared corrections](curator.md#prepared-corrections)), with no migration: it
    sends the embedder and the model each reported fact of the shared scope that is
    not marked `high`, with the words of the report about it, from the first pass a
    replica of N runs for a namespace in `assist`, and an operator who wants none
    sent sets the namespace to `findings` before the first replica is upgraded. N-1
    prepares no correction, and its `curator.status` answers no `corrections` on
    `last_pass`, which a client reads as empty. N-1 serves a correction N's pass
    opened to the namespace's admins as it serves any other, and accepts its plan
    under the same rule. Until the last replica of N-1 is replaced, it also serves
    such a correction to a token whose principal is `process:curator` as its opener,
    which N refuses. The step opens nothing until every live replica stores
    corrections (migration 150).
    `tests/unit/test_curator_worker.py` and `tests/unit/test_namespace_curator_mode.py`
    check how a build treats a mode it does not know, and the mixed-version gate does
    not check this rule.

96. **A sync request's marker** (`knowledge_source_request:<name>` rows of
    `loom.code_index_state`, no migration): build N writes a marker beside a sync request
    and its `knowledge_source_requests` worker starts the source's turn from it; N-1
    writes none, reads none (its reads of the table are by exact key or by another key
    prefix) and runs no such worker. The request is `requested_at` in the source's sync
    state on both builds, so a request N-1 recorded, or one whose marker no N worker
    reads, is served by the sync worker's pass of either build, and a turn N-1 runs
    leaves the marker for N's worker, which clears it once the request is gone. N-1's
    `knowledge.source.sync_now` answers without `starts_after`, which a client reads as
    empty, and its `/v1/admin/workers.status` rows carry no `max_pass_seconds`, where the
    dashboard keeps three intervals as the bound. A verified change notification writes
    the same marker on N, and N keeps two more keys in the sync state,
    `push_delivered_at` and `request_idle_at`. N-1 reads neither and keeps both: its
    request writes merge into the state they read and its turn rewrites that state. A
    notification that lands on an N-1 replica records its request with no marker, a turn
    N-1 runs does not renew a request asked for again while it ran and does not move
    `request_idle_at`, whose older value only ages, and N-1's push status answers without
    `last_delivery_at`, which a client reads as empty. Each costs latency up to the next
    pass, never a sync. A namespace erasure of either build
    purges the markers with the table's other rows. A rollback leaves markers no build
    reads; they cost nothing and N settles them when it serves again. No gate holds the
    rollout. `tests/unit/test_knowledge_source_requests.py`,
    `tests/unit/test_knowledge_source_sync.py` and `tests/unit/test_source_push.py` check
    N's side, and the mixed-version gate does not check this rule.

97. **Team worker sources** (`knowledge_source_worker_team_reads_enabled`, no migration):
    with the setting on, N registers a `live` worker source with the
    `current_team_access` reader policy and writes team reader links
    (`knowledge.source.worker_link`) in `loom.mcp_worker_source_readers`, which every
    build since migration `017` has. N-1 refuses a registration with `team_access` as
    `unavailable`, so a preview made on N answers that on an N-1 replica and the caller
    previews again, and it answers `knowledge.source.worker_link` and
    `knowledge.source.worker_unlink` as unknown operations. N-1's `knowledge.source.live`
    serves a team read from the source and link rows N writes with every check N makes but
    two: the owner's standing and the setting. On an N-1 replica a reader keeps reading,
    through their own account only, after the owner was deactivated, revoked or lost the
    writer role, until owner erasure deletes the registration, and whether or not the
    setting is on. So the operator turns the setting on only once every replica runs N;
    it is off by default, so the rollout itself writes no team source or link. Whatever
    the setting, N's `knowledge.source.worker_unlink` unlinks a reader. With the setting
    off, N serves no team read either, so turning it off stops every team read on N
    replicas at its next check, and none on an N-1 replica. Before a rollback to N-1,
    remove every team source with N, or unlink every reader, since neither the setting nor
    the owner's standing stops a team read there; otherwise accept both gaps while N-1
    serves.
    `tests/unit/test_mcp_worker_setup_link.py`,
    `tests/unit/test_mcp_worker_setup_register.py` and
    `tests/unit/test_mcp_worker_authority.py` check N's side, and the mixed-version gate
    does not check this rule.

98. **The `skills` section of a pack and a skill's listing line** (`context.pack`,
    `skill.get`, `skill.check`, `skill.list`, no migration): N renders the section, takes
    its name in `only_sections`, `section_token_budgets` and `block_order`, answers
    `listing_line` from `skill.get` and `skill.check` and `namespaces_not_listed` from
    `skill.list`, and its session primer says to load a listed skill with `skill.get`.
    N-1 renders no such section, refuses a request that names it in `only_sections` with
    a 422 (its list of section names does not hold the value), ignores the name in the
    other two fields, and answers neither field. So a pack N-1 serves lacks the listing
    and is otherwise what N serves, and a session whose packs alternate between the
    builds sees the section come and go, which moves its stable prefix: the section is
    the pack's first. N's primer beside N-1's pack asks for nothing, since its sentence
    applies only to a skill a pack lists. The command line and the dashboard print a
    line, and the namespaces not listed, only from an answer that holds the field. No
    shipped client names the section in `only_sections`, and none may before the release
    that serves it is on every replica. The section reads `loom.skills`, which every
    build since its migration has, through one statement that selects no text, and
    writes nothing, so a rollback leaves nothing behind. No gate holds the rollout.
    `tests/unit/test_context_pack_skills.py` and `tests/unit/test_skill_listing.py`
    check N's side, and the mixed-version gate does not check this rule.

99. **An MCP worker copy's `synced_from` keys** (no migration): N's copy turn writes
    `source_document_id` and `source_link` in a copy's metadata, and N's search reads the
    id for a hit's `synced_from` and the link as the hit's `source_link`. N decides from
    the stored row whether a copy has them, so a copy N-1 writes or rewrites without them
    reads `synced_from: null` until N's next turn of its source, which reads it through the
    worker once more and writes it with the keys. A snapshot copy whose resource changed
    upstream since it was copied takes the current text on that read, and its copy time
    moves. N-1's search serves `null` for every MCP worker copy. That rewrite chunks and
    embeds each such copy again and spends the pass's document bound, so a source with more
    such copies than the bound takes several passes and its turns mark `pass bound reached`
    (shown as Incomplete) meanwhile. N also records `refused_at` on the entry of a copy
    whose rewrite the store refused, or whose read for the keys the worker answered
    `unsupported`, and `retry_at` on one whose read for the keys timed out (tried again
    half the stale window later), so the copy goes back to its access checks meanwhile. N-1
    ignores both but keeps them in the entry. N honours `refused_at` only while it is newer
    than `copied_at`, so a copy N-1 rewrote without the keys after the refusal is read
    again on N's next turn, not a full interval later; a `retry_at` holds until it passes,
    whatever N-1 does meanwhile. N-1 sets `copied_at` after every read of a stored copy, a
    refused or skipped write included, so in the mixed window N can serve a `synced_at`
    newer than the copy's text, until N's next write of that copy. A rollback leaves the
    keys, `refused_at` and `retry_at` in place, and N-1 reads none of them. No gate holds
    the rollout. `tests/unit/test_worker_source_copies.py` and
    `tests/unit/test_knowledge_search_synced_from.py` check N's side, and the mixed-version
    gate does not check this rule.

100. **A Worklist card in a saved Ask AI chat** (browser storage, no migration): the
     dashboard keeps a signed-in person's chats, with the cards read in them, in the
     browser's storage for 30 days from their last use, and every tab the browser has on
     the deployment reads them, whichever build's bundle the tab runs. N's panel reads
     `namespace.worklist` into a card and saves it with its chat. N-1's bundle knows no
     such card: a tab on it that shows the chat (chosen under **History**, or open there
     when a tab on N adds the card) looks the card's operation up in a role table that
     does not hold it. Where the dashboard has read the person's role on the namespace,
     that fails while the card is drawn and the tab shows the dashboard's error page;
     **Reload** there starts with no chat open, and every other chat opens. With a `roles`
     claim that reaches admin, or a role the dashboard cannot read, the card is drawn
     under the title "Inventory" without the rows it read, and its **Read again** reads
     nothing. This lasts for a tab on N-1's bundle during the rollout, and for every tab
     after a rollback, until the chat is deleted under **History** (**Delete** in its
     row's menu, which does not open it) or its 30 days end. N cannot change what N-1's
     bundle does with a card it does not know. No gate holds the rollout.
     `frontend/src/views/assistant/cards/WorklistCard.test.tsx` checks N's card, and the
     mixed-version gate does not check this rule.

101. **Knowledge reports** (`loom.knowledge_reports`, migration
     `137_knowledge_reports.sql`): N-1's erasure saga has no step for the table. So while
     any live replica, in every deployment sharing the database, has a schema version
     below 137, or no heartbeat has been read, `knowledge.reports.submit`, `update` and
     `evidence` answer 503, as knowledge gaps do under rule 48; N-1 serves no
     `knowledge.reports.*` op. Before a rollback, delete the table's rows, then delete
     again once every N process has exited and the send bound
     (`rmt_carry.send_bound_s`) has passed since the last one exited
     ([knowledge reports](knowledge-reports.md#rolling-upgrades)).
     `tests/unit/test_knowledge_reports.py` checks the refusal; the mixed-version gate
     does not.

102. **A required regression suite** (`knowledge.suites.publish`, `memory.proposal_decide`,
     migration 138): N stores whether a revision requires the suite's checks in
     `loom.knowledge_suites.required` and refuses an acceptance of a covered key whose
     checks are not satisfied. N-1 has no acceptance check and accepts the key. So
     `knowledge.suites.publish` with `required: true` answers 503 `OVERLOADED` until every
     live replica of every deployment on the store runs migration 138, and while the
     fleet cannot be read: a requirement is never stated while a replica would skip the
     acceptance check. A
     publish without the field or with `false` is not held by this gate. The column is
     `Int8 DEFAULT -1`, and N-1 names its columns when it inserts a revision, so a
     revision N-1 publishes states no requirement and the reads take the newest stated
     value (`argMaxIf(required, revision, required >= 0)`): the suite keeps the
     requirement it had. N-1 ignores `required` in a request and names it in
     `ignored_args`, and its answers carry no `required`, which a client reads as its
     signal that the requirement was not taken. After a rollback N-1 accepts unchecked
     and the stored requirement applies again once N serves; nothing is turned off first.
     A publish N-1 serves writes no `knowledge.suites.requirement` row: a key, a prefix
     or a case it removes from a required suite is recorded only in the counts of its
     `knowledge.suites.publish` row, and the requirement holds less once N serves.
     `tests/unit/test_proposal_requirement.py` checks the gate, the constant against the
     migration's file name and the read of a row N-1 wrote, and the mixed-version gate
     does not check this rule.

103. **A review brief's payload version** (`PAYLOAD_VERSION` in
     `server/code/app/index/review_brief.py`, no migration): N rebuilds a stored brief of a
     lower version on read and stores it under the same key; a brief of its own version
     keeps what it was built with. N-1 serves a brief of N's higher version as it is,
     answering its verdict (where N-1 has one) by its own rules, and never rewrites a row of
     its own version or higher, or one a newer build marked under `rebuilt_for`. So a bump
     that adds a cause N-1 does not know ships N-1's reading of that cause first (rule 3),
     or N-1 can settle a brief N leaves `unsettled`. N-1 serves only the stored sections
     and the payload keys it knows, and budgets only a section's `rows`, so a list N adds
     that a budget must trim is stored beside the sections and put in its section by N's
     `serve` (the symbols section's `not_read` is stored as `symbols_not_read`). A brief
     N-1's ingest writes while both serve is of N-1's version, and N rebuilds it once. N
     rebuilds nothing, and marks nothing, while `code.impact` may place no line of the files
     the brief lists, or of any file when it lists none or may list only part
     (`placement_pending`: the recorded symbol stage stamp is not N's, as while N-1 holds
     the ingest, or N re-extracts after a parser change and has not healed those files), and
     a brief N builds then whose build names `placement_pending` is not stored. On a
     rebuild, that server process then serves the old brief for five minutes without
     building it; a later read once placement runs builds it. Which files N holds during its
     re-extraction is rule 4's. A build that finds nothing and notes nothing writes the old
     brief again with `found_nothing_for` set to its version, with the replaced row's
     `version` column plus one, so any build stored later replaces it, and no build that
     reads `found_nothing_for`, of that version or lower, tries the row again; a row whose
     marker could not be written is built again by the next read. A build that raises, notes
     a failed read, or comes back unstored for a cause other than placement pending writes no
     marker, and its server process serves the old brief for 30 seconds without building it;
     while a build of the row runs, that process serves the old brief too. A build before
     `found_nothing_for` marks a failed build under `rebuilt_for`, unless the build was
     refused with `OVERLOADED`, and builds again a `rebuilt_for` marker whose notes name
     `OVERLOADED`. N does not read `rebuilt_for`, so N builds a row such a build marked.
     Such a build rebuilds a row N marked once and then marks it (or holds it, after a
     refusal), unless it had marked it before N did: N's marker keeps `rebuilt_for` and its
     notes, so that build reads the row as it marked it. The release after N deletes this
     rule's `rebuilt_for` text: no build it runs beside writes that marker. A rebuild's
     `version` is its host's clock: on a host whose clock runs behind the stale row's writer
     by more than the time since that write, the stored rebuild loses to the row, and reads
     build again until the clock passes it. Both builds read the same rows, so a rollback
     leaves rebuilt briefs as newer rows N-1 serves as they are
     ([PR history](../features/code-index/history-and-prs.md)). No gate holds the rollout.
     `tests/unit/test_code_review_brief_mirror.py` checks N's side, and the mixed-version
     gate does not check this rule.

104. **A curator's draft in the review queue** (`evidence` on `loom.learnings_queue`,
     migration `139_curator_draft_evidence.sql`): N keeps a candidate of `source_kind`
     `curator_draft` from everyone but the namespace's administrators in
     `learnings.list`, `learnings.quality` and `memory.lineage`, and stores in
     `evidence` a pointer to the document the draft cites. N-1 knows no such kind: it
     lists the candidate, with its text, to every viewer of the namespace, counts it,
     decides it on `learnings.review` as an ordinary candidate, with no person and no
     hash, and writes a status row without `evidence`, which leaves the column's
     default. So while any live replica, in every deployment sharing the database, has
     a schema version below 139, or no heartbeat has been read, `learnings.review` of a
     draft answers 503 `OVERLOADED` with `retry_after_s: 30`, and nothing writes the
     kind. The gate protects the roll forward only. A rollback below N is not supported
     while a `curator_draft` row of any status exists, and rejecting the drafts does not
     make it safe, because a rejection keeps the draft's text on its status row. The way
     back is `curator_mode` `off` in every namespace, then the statement that deletes
     the rows, then the downgrade
     ([drafted answers](curator.md#rolling-back)). A fact a draft became is an ordinary
     memory row, which N-1 serves as any other.
     `tests/unit/test_curator_draft_candidate.py` checks the gate and that its constant
     names the migration file; the mixed-version gate does not check this rule.

105. **An allowed pair of definitions** (`conflicts.resolve`,
     `memory.definitions.disputes`, migration `140_conflict_allowlist_hashes.sql`): for
     two definitions of one name that an admin allowed, N stores the content hash of each
     in `loom.conflict_allowlist.content_sha256_a` and `content_sha256_b`, and its dispute
     read serves the name as `allowed` while both hashes are the definitions' own. N-1
     reads no hash: its dispute read serves the name as `suspected`, and its
     `conflicts.resolve` answers `resolved: false` to an `allow` of two rows that no
     conflict marks. So N's `allow` of two definitions answers 503 `OVERLOADED` until
     every live replica of every deployment on the store runs migration 140, and while the
     fleet cannot be read: a decision is never recorded while a replica would serve its
     dispute as open. The columns are `String DEFAULT ''`, and both builds name their
     columns when they allow a pair while resolving a conflict, so such a pair whose keys
     both start with `definition/`, also one written over a decision about the same two
     keys, holds no hash and allows no dispute. On an `allow` that resolves a conflict, N-1 records the request's
     `resolved_by` as the pair's `allowed_by`, where N records the token's actor and
     names `resolved_by` in `ignored_args`. After a rollback N-1 serves no dispute as
     `allowed`, and the stored decisions apply again once N serves; nothing is turned off
     first. `tests/unit/test_conflicts_resolve_scope.py` checks the gate and the constant
     against the migration's file name, `tests/unit/test_definition_disputes.py` the read
     of a pair without hashes, and the mixed-version gate does not check this rule.

106. **A document's source link and source date** (`source_link` and
     `source_modified_at` on `knowledge.add`, `knowledge.upsert`, a `knowledge.bulk_add`
     entry and `knowledge.ingest`; migration `142_document_source_columns.sql`): N
     stores the two fields in the document's `metadata` under the same two names and
     refuses a link or a date it cannot store. N-1 does not know the fields and writes
     the document without them. On `knowledge.add`, `knowledge.upsert` and
     `knowledge.ingest` it names them in `ignored_args`; in a `knowledge.bulk_add`
     entry it drops them without naming them, because `ignored_args` covers top-level
     keys only. So a write holds its link and its date only once every replica runs N.
     A client that needs them during a rollout writes with `knowledge.add` or
     `knowledge.upsert` and reads `ignored_args`, or reads the document's `metadata`
     back with `knowledge.get`. A `metadata` that names the two keys is
     stored as it is by both builds. N answers both on `knowledge.get` and on each
     `knowledge.list` row; N-1 answers neither, and refuses (422) a `knowledge.list`
     whose `fields` names one. So N sends a link or a date the document has with its
     list row, named or not, and a client reading through a mixed fleet leaves them out
     of `fields`. The dashboard does: in front of N-1 it shows no link and no source
     date, and a replace it makes from such a read sends neither back.
     The migration adds three `MATERIALIZED` columns,
     `loom.chunks.dated_at`, `loom.documents.source_link` and
     `loom.documents.dated_at`, computed from the metadata and the row's write time.
     Neither build names them in an insert, so ClickHouse computes them for N-1's rows
     as for N's, the carry of rule 2 leaves them out, and a move's `SELECT *` does not
     read them. A part written before the migration computes the columns on read until
     a merge writes them. An operator of a large deployment may write them once, with
     `ALTER TABLE loom.chunks MATERIALIZE COLUMN dated_at` and
     `ALTER TABLE loom.documents MATERIALIZE COLUMN source_link, MATERIALIZE COLUMN dated_at`:
     each is a mutation that rewrites the column in every part, and nothing requires
     it. After a rollback N-1 keeps the columns and the stored keys and reads neither.
     `tests/unit/test_document_dated_at.py` runs the migration's statements over rows
     written before and after them; the mixed-version gate does not check this rule.

107. **A replacing bulk load** (`replace` on `knowledge.bulk_add`, `unchanged` on its
     answer): with the flag N replaces the document at each entry's address and skips
     an entry its live document already matches. N-1 does not know the field: it adds
     every entry as it does without the flag, which under the ClickHouse authority
     keeps the earlier version searchable beside the new one, embeds every entry again,
     answers no `unchanged` and names `replace` in `ignored_args`. So a load replaces
     only once every replica runs N. A script that reloads during a rollout reads
     `ignored_args` on each answer and sends a batch that names `replace` there again
     once every replica runs N: N writes those entries once more, because their
     addresses serve two versions, and that write retires the earlier ones. The change
     adds no column and no gate holds the rollout. After a rollback N-1 serves what N
     wrote as any other document. `tests/unit/test_bulk_add_replace.py` checks N's
     side; the mixed-version gate does not check this rule.

108. **A document's tags, source link and date in the analyst's grants** (no
     migration): N's allowlist for `insights.query` adds `tags` of `loom.documents`
     and its `source_link` and `dated_at`, the two columns of rule 106, and the
     analyst entity version is 8. A build writes the entities only when its version is at least the
     stored one, so N-1 (version 7) never puts its narrower grants back over N's. The
     grants are ClickHouse's and every replica runs a statement as the one analyst
     user: until the first N process has written the entities, a statement that names
     one of the three columns is refused on every replica (422, ClickHouse's
     `ACCESS_DENIED`), and after it both builds run it. N-1's `insights.catalog` lists
     `documents` without the three columns until that replica is upgraded. After a
     rollback the entities stay at version 8: N-1's probe checks its key canary and
     leaves the grants to the newer version, a statement that names the columns still
     runs, and `loom ch-setup` from N-1 refuses to write over them.
     `tests/unit/test_analysis_boundary.py` pins the version to the digest of the
     grants, and the mixed-version gate checks that the stored entities are at N's
     version while both builds answer `insights.query`.

109. **Memory links written during a recheck**: Migration
     `144_memory_code_link_covered.sql` adds `memory_code_links.covered` with a default
     of 0, and no setting is added. A build that takes the repository's recheck lease
     inserts its links covered. The previous build omits the column, so its links are
     not covered, and it inserts without the lease, so a link can arrive after a pass
     read the table. Guidance on a link that is neither checked at the checked head nor
     covered is unknown until the next pass covers it, whether or not a previous-build
     replica is still running. A page parked by the previous build answers
     `page_expired` on this one, and a page this build parks is served by the previous
     build without use guidance. An erasure the previous build runs does not rewrite
     the `seen/<org>/<code namespace>` cursor of the pass that covers its links, so the
     cursor can name an erased memory's id until that pass writes its next page or
     clears the cursor at its end.

110. **A shared source's mining switch** (`mine_decisions` on `knowledge.source.add`
     and `knowledge.source.update`; no migration): N stores `"mine_decisions": false`
     in the `options_json` of a shared source's row in `loom.knowledge_sources`, and
     no key while mining is on, which is the `{}` N-1 writes for such a row. N-1 does
     not know the field. On the two ops it names it in `ignored_args` and applies the
     rest of the call: an add registers a source that mines, and an update changes
     only the items or `include` it names (the field alone is refused: `BAD_CONFIG`,
     or `BAD_KIND` on a `recording` source; on a source of the `crawl` credential mode
     N-1 applies it as an update that names nothing, which registers the source again,
     where N refuses it). It lists and inspects the source without the value. Its sync pass
     mines the source's documents whatever the row holds, and a row it writes again
     (an update of the items, a rotation, a removal) loses the key, which reads as on.
     So mining stays off only once every replica runs N: an operator who turned it off
     during a rollout reads `mine_decisions` from `knowledge.source.list` after it and
     turns it off again where it reads `true`. Decisions an N-1 pass mined meanwhile
     stay, as every mined decision does. After a rollback N-1 mines every shared
     source and keeps the key on the rows it does not write.
     `tests/unit/test_source_mining_switch.py` checks that a row without the key
     mines and that N writes `{}` while mining is on; the mixed-version gate does not
     check this rule.

111. **Namespace invitations** (`loom.namespace_invites`, migration
     `141_namespace_invites.sql`): N-1 serves none of `grants.invite`,
     `grants.list_invites`, `grants.cancel_invite` and `grants.accept_invite`, and
     answers one routed to it as an unknown operation. N's dashboard sends a person's
     add to `grants.invite` and lists a namespace's open invitations through
     `grants.list_invites` in the members dialog and a repository's Access tab, so while
     N-1 serves, an add or an acceptance can fail on an N-1 replica and the list can
     show "Couldn't load the invitations" with Retry; each succeeds on a retry that
     reaches N. N-1's user erasure does not take the user off the invitations they made:
     one an N-1 replica runs leaves their `user:<id>` as an invitation's `created_by`
     until the TTL drops the row, a week after the link expires. Those links admit
     nobody, since the erasure revoked the user's grants, and the erasure's residue
     check does not count the table. After a rollback the table stays, its rows dropped
     by TTL a week after they expire. No gate holds the rollout, and the mixed-version
     gate does not check this rule.

112. **A redacted decision version's record** (`records_deleted` on `memory.redact`;
     no migration): N's `memory.redact` of a historical version of a decision deletes
     the typed records written with the redacted versions from `loom.memory_records`,
     `loom.memory_record_versions`, `loom.memory_record_fields` and
     `loom.memory_record_conflicts`. N-1 scrubs the version rows and their other
     derived rows, leaves the record, and answers without `records_deleted`. So a
     redaction an N-1 replica serves during the rollout, and every redaction made
     before the upgrade, keeps its record until the redaction is made again on N: a
     repeat of `memory.redact` on the same `(memory_id, version)` reaches the same
     versions and deletes their records (`memory.history` lists the versions that
     carry `redacted_at`). `loom reconcile` runs again the redactions recorded after
     its restore point, through the same path, so each of those deletes its records
     too; it does not run every recorded redaction again. N-1 needs nothing for a
     record N deleted: its record reads no longer find it. After a rollback N-1
     leaves the records of the redactions it serves.
     `tests/unit/test_redact_decision_records.py` checks the purge and the replay
     of a recorded redaction; the mixed-version gate does not check this rule.

113. **The copies a turn names** (`document_ids` on `knowledge.source.worker.stored`):
     the server is upgraded before the worker. N-1 ignores the field, names it in
     `ignored_args` and answers a page of every copy of the source. A worker of N reads
     such an answer by its content: at the first copy of a document it did not name it
     pages every copy once and keeps the list for the rest of the turn, which is what a
     worker of N-1 does every turn, so a turn routed to N-1 sends one `stored` call more
     than it did and decides the same uploads and removals. A worker of N-1 sends no
     `document_ids`, and N pages the source for it as N-1 does. Nothing is stored, so a
     rollback of either leaves nothing behind. No gate holds the rollout, and the
     mixed-version gate does not check this rule:
     `source_worker/tests/test_sync_engine.py` runs the worker against a server that
     ignores the field.

114. **A date range and an every-tag switch on document reads** (`since` and `until` on
     `knowledge.search` and `knowledge.list`, `tags_every` on `knowledge.search`; no
     migration): N keeps the documents dated inside the range and, with the switch, the
     chunks carrying every tag. N-1 does not know the fields: it answers as it does
     without them and names each in `ignored_args`, so a page from an N-1 replica is
     not filtered, and N-1 does not refuse `until` earlier than `since`. A client that
     filters during a rollout reads `ignored_args` on each answer and sends the call
     again, or filters the page itself by `source_modified_at`, until no answer names
     the fields. N's terms read the `dated_at` columns of rule 106, which N's schema
     holds before N serves. The change adds no column and no gate holds the rollout;
     after a rollback N-1 ignores the fields again.
     `tests/unit/test_knowledge_search_filters.py` and
     `tests/unit/test_knowledge_list_filters.py` check N's side; the mixed-version gate
     does not check this rule.

115. **A memory stored without its vector through N-1** (no migration): N's
     `memory.copy_to`, `memory.cross_promote` and `namespace.restore` queue an
     `embedding_dim = 0` stub in the same call. On N-1 these ops store the `loom.memory`
     row at a fresh version and no embedding row, so the orphan scan of
     `embedding_worker` is that row's only way to a vector. N's scan takes a head only
     once it is older than
     `orphan_vector_reconcile_grace_seconds` (600), since a younger one may be a write
     between its memory insert and its embedding insert. So while the worker runs on N,
     a row `memory.copy_to` or `memory.cross_promote` stored through an N-1 replica
     cannot be searched until it is older than the grace, where N-1's worker embeds it
     within a pass (5 to 30 seconds). A restored row keeps its snapshot's `created_at`,
     so one created more than `embedding_worker_orphan_recent_seconds` (900) ago is
     found by N-1's full scan (every 1800 seconds) or once N's walk over every memory
     reaches its slice, which takes it once it is older than the grace. N-1 leaves the
     walk's cursor in `loom.worker_status` as it found it, since it sets none of its
     own. This ends when no N-1 replica serves.
     While N-1 runs the worker (rule 6) it embeds a copied row within a pass and also
     stubs a write in flight, which can
     replace that write's vector and conflict mark. A copy rule's run is served by N
     alone (rule 92) and queues its stub. No stored shape differs, so a rollback leaves
     nothing behind. No gate holds the rollout, and the mixed-version gate does not
     check this rule: `tests/integration/test_embedding_worker.py` checks that N's scan
     embeds a head older than the grace and leaves a younger one alone.

116. **Row links at a row's current value** (`loom.entity_triple_rows`; no migration):
     N links a triple a revision carries and a triple a follow keeps for its winner to
     the row that holds it, at the row's current value. N-1 writes neither: a row it
     revises, or a winner it follows to, holds such a triple only through the link at
     the value it was revised from or through its text, which is how both builds judge
     it, so both leave the same triples open. A link to a facet edge follows rule 3:
     N's reads that decide a close leave out a triple stored only as a facet, and N
     writes no such link, because N-1 reads one as the link of a stated triple and
     would close the edge at the row's next revision. Only N+1 links a facet edge to
     the rows that name it. After a rollback the links N wrote stay, and N-1 reads
     them as it reads its own. `tests/integration/test_graph_links_at_current_value.py`
     checks the links N writes and that N closes no facet edge a row is linked to; the
     mixed-version gate does not check this rule.

117. **A search ordered by date** (`order` on `knowledge.search`; no migration): N
     answers `order: "recent"` with the documents that hold a word of the query, newest
     first, one hit per document, unscored, and refuses it with 422 in a mode with a
     vector leg, with a reranker or `narrow_spans`, or without a word to match. N-1 does
     not know the field: it ranks by relevance, as it does without it, names `order` in
     `ignored_args`, and refuses none of the three. A client that orders by date during
     a rollout reads `ignored_args` on each answer and sends the call again until no
     answer names the field; a page that names it is in relevance order with scored
     hits. N's statement reads the `dated_at` column of rule 106, which N's schema holds
     before N serves. The change adds no column and no stored shape, no gate holds the
     rollout, and after a rollback N-1 ignores the field again.
     `tests/unit/test_search_order_recent.py` checks N's side, and the mixed-version
     gate sends the request to each build: neither refuses it, and a build that answers
     no unscored hit names `order` in `ignored_args`.

118. **A report about a memory is resolved only by a revision served as accepted**
     (`knowledge.reports.update` with `action: "resolve"`; no migration): N refuses the
     resolve while the head of the reported row awaits review or is not served, or while
     the shared copy promoted from it under the same key holds other text, and each
     refusal of a resolution carries `reason` in the error's detail
     ([knowledge reports](knowledge-reports.md#maintainers-actions)). N-1 resolves the
     report with any head revision newer than the reported one and sends no `reason`.
     So a resolve an N-1 replica answers can close a report whose correction awaits
     review or promotion; a maintainer who finds one reopens it. A client reads a 422
     without `reason` as not a refusal of the resolution and shows its message. Both
     builds store the same columns with the same meaning, so no gate holds the rollout
     and a rollback leaves nothing behind. `tests/unit/test_knowledge_reports.py` checks
     N's side; the mixed-version gate does not check this rule.

119. **Reads of memory at another time** (`known_as_of`, `as_of`, `version` and
     `stated_dates_only` on `memory.get`, `memory.get_by_id` and `memory.bulk_get`; no
     migration, and one setting only N reads, `past_time_retained_from`): N answers such a request from `loom.memory_versions`,
     which both builds fill, and stores nothing, so nothing a replica keeps differs
     between the builds. N-1 does not know `known_as_of`, `version` or
     `stated_dates_only`: it serves today's row and names the field in `ignored_args`.
     It applies `as_of` on `memory.get` and `memory.get_by_id` as a date filter on
     today's row and ignores it on `memory.bulk_get`. So while N-1 replicas serve, an
     answer to a request with a time field may be today's: an answer for another time
     always carries `coverage`, and every SDK raises on one without it
     (`PastTimeNotAnswered`, retryable), so a caller sends the request again and never
     reads today's row as the answer for the time asked. N refuses a time field on an op that
     has none (`PAST_TIME_UNSUPPORTED`), where N-1 serves the call and names the field
     in `ignored_args`. N's `memory.history` lists a revision, a delete aside, only
     where N's read of that version serves it or answers with its marker
     ([what a past-time read never returns](../features/memory/past-time-reads.md#what-a-past-time-read-never-returns)),
     and omits a text that matches a deletion; N-1 lists what N leaves out, so the two
     builds can answer one key differently until every replica runs N. After a rollback N-1
     answers as before; no row needs repair.
     `tests/integration/test_past_time_get.py::test_two_servers_same_answer` checks
     that two replicas of N answer alike; `past_time_get_across` in the mixed-version
     gate checks what each build answers to a request with `known_as_of`.

120. **The consumer of a read receipt** (`loom.read_receipts.consumer`, migration
     `148_read_receipts_consumer.sql`): N stores the client each receipted read named,
     and an empty string for a request that named none
     ([read receipts](read-receipts.md#the-consumer)). N-1 inserts its receipts without
     the column. The table is a plain MergeTree that only gains rows, so the column's
     default fills each such row and it reads as naming no consumer for every reader: a
     count of served reads takes it, and a person's look that N-1 served counts as a
     served read until the receipt expires or is erased. N-1 never reads the column. No
     gate holds the rollout: the receipts' own gate (rule 75) is unchanged. A process of
     N that writes before the migration ran leaves the column out of its insert and
     keeps the receipt; it reads the table's columns once, so it goes on leaving the
     column out after the migration until it restarts or a failed insert makes it read
     them again. After a rollback the column stays, N-1 writes beside it, and
     nothing is undone.
     `tests/unit/test_read_receipts.py` checks the value N stores, and
     `tests/integration/test_read_receipts.py` inserts a row with N-1's column list and
     checks that it reads as empty and is counted; the mixed-version gate does not check
     this rule.

121. **A report with no target is resolved by a reference** (`resolution_kind`,
     `resolution_key` and `resolution_agent` on `knowledge.reports.update` and
     `knowledge.reports.get`; migration `149_knowledge_report_resolution.sql` adds the
     three columns to `loom.knowledge_reports`): a report's row is replaced whole and
     each build names the columns it writes, so an N-1 write of a report that holds a
     reference (a link, a reopen, added evidence) would store it without the three. So
     while any live replica, in every deployment sharing the database, has a schema
     version below 149, or no heartbeat has been read, N answers a resolve of a report
     with no target with 503 and `retry_after_s` 30; a resolve of a report about a target
     and every other action are not held
     ([knowledge reports](knowledge-reports.md#rolling-upgrades)). N-1 has no field for
     the three names. Sent a reference with a resolve, it serves the call without them
     and its own rule refuses the resolve for its missing `resolution_revision` (422);
     nothing is stored. Sent a reference beside another action, it applies the action
     and names the three in `ignored_args`; N refuses that call. Until the last N-1
     replica is gone a report with no target can still be resolved with words through
     it, which N refuses; that row is served as stored. After a rollback N-1's
     `knowledge.reports.get` serves a reference's revision without its kind, key and
     agent, an N-1 write of a report that holds a reference drops the three and keeps
     the revision's digits, which then read as a worded resolution, and N-1's erasure,
     whose scrub has no `resolution_kind` condition, clears the revision of a reference
     when it erases the maintainer who wrote the report's reason.
     `test_an_older_replica_blocks_a_reference` and
     `test_a_build_without_the_reference_fields_does_not_refuse_them` in
     `tests/unit/test_knowledge_reports.py` check the gate and that N-1 answers no
     `UNKNOWN_ARGUMENT` for the three names; the mixed-version gate does not check this
     rule.

     The same holds for **the search a report with no target names** (`search` on
     `knowledge.reports.submit` and `knowledge.reports.get`; migration
     `192_knowledge_report_search.sql` adds the `search` column): an N-1 write of a
     report that holds a search (a take, a link, added evidence) would store the next
     version without it. So while any live replica, in every deployment sharing the
     database, has a schema version below 192, or no heartbeat has been read, N answers
     a submit that sends `search` with 503 and `retry_after_s` 30, before it reads the
     read record; a submit with no `search` and a repeat of a filed report are not held
     ([knowledge reports](knowledge-reports.md#rolling-upgrades)). N-1 has no field for
     the search: it files the report without it and names `search` in `ignored_args`,
     and a repeat that reaches N returns that report with no search, since a search is
     stored only with the first filing. After a rollback N-1's `knowledge.reports.get`
     serves a report without its search, and an N-1 write of that report stores the
     version without the column, so the search is gone once N serves again.
     `test_an_older_replica_blocks_a_search_reference` in
     `tests/unit/test_knowledge_reports.py` checks the gate and that N-1 answers no
     `UNKNOWN_ARGUMENT` for the name; the mixed-version gate does not check this rule.

122. **Corrections** (`loom.corrections`, migration `150_corrections.sql`): N-1 has no
     op, no reader and no erasure step for the table. So while any live replica, in every
     deployment sharing the database, has a schema version below 150, or no heartbeat has
     been read, `knowledge.corrections.open`, `knowledge.corrections.checkpoint`,
     `knowledge.corrections.close`, `knowledge.corrections.cancel` and
     `knowledge.corrections.apply`, the `knowledge.corrections.*` ops that write the
     table, answer 503, as knowledge reports do under rule 101; N-1 serves no
     `knowledge.corrections.*` op. Before a rollback, delete the table's rows, then delete
     again once every N process has exited and the send bound
     (`rmt_carry.send_bound_s`) has passed since the last one exited: an erasure N-1
     completes leaves the erased user's or namespace's rows in the table
     ([corrections](corrections.md#rolling-upgrades)). `tests/unit/test_corrections.py`
     checks the refusal; the mixed-version gate does not.

123. **The cursor of a search ordered by date** (`cursor` and `next_cursor` on
     `knowledge.search`; no migration): N answers `next_cursor` on a search with
     `order: "recent"` and reads `cursor` as the position the next page continues from.
     The cursor holds a position and a digest of the request's filters, no scope, and
     nothing about it is stored, so any replica of N reads a cursor another issued and a
     restart loses none. N-1 does not know the field: it names `cursor` in
     `ignored_args`, answers the first page again and answers no `next_cursor`. A client
     that pages during a rollout reads `ignored_args` on each answer and stops, or sends
     the call again, when it names `cursor`: a page that names it is not the
     continuation. The Python client's `search_page` raises on such an answer. The
     change adds no column and no stored shape, no gate holds the rollout, and after a
     rollback N-1 ignores the field again; a cursor N issued is then ignored, not
     misread. `tests/unit/test_search_recent_cursor.py` checks N's side, and the
     mixed-version gate reads a second page from each build with a cursor N issued: a
     build that does not answer the older document alone names `cursor` in
     `ignored_args`.

124. **Row links read by fact** (`loom.entity_triple_rows`, `loom.entity_edge_rows`):
     Migration `151_graph_links_by_fact.sql` gives both link tables a ClickHouse
     projection, `by_fact`, that holds every column sorted by the fact (the triple or
     the pair), and the two table settings a projection needs on these tables:
     `deduplicate_merge_projection_mode` for the `ReplacingMergeTree` merge and
     `lightweight_mutation_projection_mode` for the lightweight delete of edge links,
     both `rebuild`. It adds no column and no statement. N-1 inserts into and deletes
     from both tables with the statements it has: ClickHouse writes the projection
     with every part, whichever build inserts, and rebuilds it in the parts a delete,
     an erasure or a merge rewrites. A lightweight delete on a table without a
     projection writes a mask beside the part; here it writes the part again with its
     projection, in a time that grows with the part's rows. N's drop of the links of
     many rows therefore sends one delete per parameter batch of rows, naming their
     values and the entities each row keeps; N-1's sends one per batch of links, which
     deletes the same links in more rewrites unless each row names many entities and
     drops few links. On ClickHouse 26.4 to 26.7 the projection a lightweight delete's
     rewrite builds keeps the masked links; a build that deletes edge links with
     `ALTER TABLE … DELETE` leaves none there, and a build that sends the lightweight
     delete beside it leaves its own until their part is written again
     ([rows that hold facts](memory-architecture.md#rows-that-hold-facts)). N-1 and N
     issue the same reads by fact, and ClickHouse answers
     both from the projection where that reads fewer marks. A read that names its
     rows as well as the fact stays on the table's order, and so does
     a read with `apply_mutations_on_fly` while the table's mutation list holds a
     delete (the value-less close repair): both read what they read without the
     projection. On a large table the settings and `ADD PROJECTION` change metadata
     only. `MATERIALIZE PROJECTION` is a mutation: ClickHouse writes the sorted copy
     into each stored part in the background, one table after the other, in a time
     that grows with the table's rows, and the table's stored bytes about double.
     Both builds read and write the tables meanwhile, and a part that does not hold
     the projection yet is read in the table's order. The migration waits for the
     mutation ([upgrades](../operations/upgrades.md#how-migrations-run)): one that
     outlasts `LOOM_MIGRATE_MUTATION_WAIT_S` stops the boot with the file unrecorded
     and goes on in ClickHouse, and the next boot runs the file again: its metadata
     statements run twice, and a `MATERIALIZE PROJECTION` whose mutation is still
     running is waited on instead of being issued again. After a rollback the
     projection and the settings stay and N-1 keeps writing through them.
     `tests/integration/test_graph_link_projection.py` checks that the reads by fact
     use the projection, that parts stored before the migration carry it afterwards,
     that a link delete and an erasure remove their links from it, and that the file
     runs twice. The mixed-version gate has N-1 insert a row link and then delete it,
     and checks that the link enters and then leaves the projection.
125. **A list ordered by date** (`order` on `knowledge.list`; no migration): N answers
     `order: "recent"` with the documents newest first by the `dated_at` column of rule
     106, which N's schema holds before N serves, and issues for that order a cursor
     whose scope names it. The default order keeps both of its cursor forms, so a list in
     the default order continues on either build. N-1 does not know the field: it lists
     by write time, as it does without it, and names `order` in `ignored_args`. Sent a
     cursor N issued for `order: "recent"`, N-1 answers 422, never a page: that cursor is
     neither of the two forms it reads. Sent `order: "recent"` with a cursor of the
     default order, from either build, N answers 422 `CURSOR_ORDER_CHANGED`. A client
     that lists by date during a rollout reads `ignored_args` on each answer and starts
     again without a cursor when an answer names `order` or a page is refused. The
     dashboard's Library does both: its sort goes back to **Latest upload**, and a
     **Load more** that is refused reads the list again from the top. The change adds no
     column and no stored shape, no gate holds the rollout, and after a rollback N-1
     ignores the field again. `tests/unit/test_knowledge_list_order.py` checks N's side
     and that the two forms N-1 reads refuse a cursor by date; the mixed-version gate
     does not check this rule.
126. **Row links for what a key link holds** (`loom.entity_triple_rows`,
     `loom.entity_edge_rows`; no migration): N runs the `graph_relink` worker, which
     N-1 does not have. A pass visits the namespaces that hold key links
     (`loom.entity_triple_memories`, `loom.entity_edge_memories`) or row links in
     order. It first gives each row link written without its row's sort key that key
     (rule 199). It then writes,
     by inserts only, a row link for each fact a row's memory key names and no link of
     the row does: at the row's current value when the row holds the fact now, by the
     judgement both builds apply to a row with no link of its own, and at the empty
     hash otherwise. For a live row that links a triple only at a value it no longer
     holds, it writes the link at the current value when the row still holds the
     triple. For a row retired behind another, it writes the link the follow of a
     retirement gives the live end of the chain for each triple that row keeps,
     which N-1's follow does not write. For a live row that links a pair only at a
     value it no longer holds, it writes the link at the current value when the row
     stores both entities and its value still names them, as N's revision keeps
     them and N-1's does not. It writes no link to a facet edge (rule 116): a triple
     stored only as facet edges is left out of every read of the pass. N-1 reads a
     link at a row's current value as it reads its own, a link written for a triple
     by its key's link or for a winner as one the
     triple plane wrote for the row (`inferred`), and a link at the empty hash as a
     link to a value the row no longer has, which holds nothing; both builds keep
     the same triples and pairs open before and after a pass. A relation N-1 carries
     across a revision while both builds serve, a triple its follow keeps for a
     winner and a pair its revision leaves at the replaced value have no link at the
     current value until the worker's next sweep: a sweep is cut into passes of at
     most 900 seconds a minute apart, and the next sweep starts
     `graph_relink_interval_s` after one ends (3600 by default). A sweep after the
     first reads the key links seen since the sweep before it began, and, for the
     links that take a row's text, the rows whose head was written since then, and
     every key link and row of an org whose registry row changed since then. The gauge
     `loom.integrity.graph_facts_unlinked` is the number of facts the last pass
     found unlinked plus the row links it keyed, and reads 0 once a pass finds
     neither. The worker's place is its
     cursor on its `loom.worker_status` row, so the process that holds the worker
     lease next resumes it. After a rollback the links stay and N-1 reads them as
     above. `tests/integration/test_graph_relink.py` checks each kind of link, that a
     second pass writes nothing and that a stopped pass resumes; the mixed-version
     gate does not check this rule.

127. **A namespace's reminder inbox and the reminder task**
     (`loom.namespaces.reminder_inbox`, migration `153_namespace_reminder_inbox.sql`;
     the task kind `namespace_reminder`): N stores the inbox a namespace admin names with
     `namespace.register` and writes it forward with the rest of the registry row. N-1
     builds that row without the column, so a `namespace.register` N-1 serves during the
     upgrade returns the namespace's inbox to the column's default, which is no inbox,
     and N-1 ignores a `reminder_inbox` it is sent (rule 12). The loss is toward off: the
     admin names the inbox again once every replica runs N. N-1 answers `namespace.get`
     and `namespace.list` without the field. N-1 does not reserve the kind: it takes a
     `task.create`, a `task.update` and a `task.reassign` of a task of the kind, serves
     one to a token narrowed to one user and to the token that posted it, and has no
     user-erasure step for it. N holds a task a caller posted with the kind through N-1
     to the kind's rules: it is not edited or moved, its poster reads it only with a
     role on the inbox's namespace, and a user erasure deletes it when its
     `brief.accounts` lists the user. `REMINDER_MIGRATION` names the migration for a
     writer that posts the kind only once every live replica holds it. The worker
     `namespace_reminder` holds each pass, reading nothing, until every live replica
     has the migration. No gate holds a
     write of the setting ([reminders](stewardship.md#reminders)).
     `tests/unit/test_namespace_register_reminder_inbox.py` and
     `tests/unit/test_task_reminder_kind.py` check N's side, and the mixed-version gate
     does not check this rule.

128. **A proposal's citations** (`citations` on `memory.set`, the grade `cited` in
     `loom.memory.grounding`, `citation_check` on `memory.proposals` and
     `memory.proposal_decide`; no migration): N-1 does not know `citations`. Its
     `memory.set` stores the proposal with no grade and no reference and names the field
     in `ignored_args` (rule 12), so a proposal written through an N-1 replica is listed
     with no `citation_check`: write it again through N to keep its citations. N-1
     serves a `cited` row as any other row. No read of N-1 looks at the grade, its
     `memory.proposals` and `memory.proposal_decide` answer without `citation_check`,
     and its acceptance copies both columns to the accepted version, as N's does. N-1's
     `memory.bulk_set` stores an entry that declares the grade, which N refuses, and its
     copy of a `cited` row carries the references where N leaves them out.
     N therefore trusts no stored text: it reads `evidence` as references only when the
     row is graded `cited` and the value has exactly the reference shape, it stores no
     count, and it answers every count from a check under the caller's token, where a
     document the caller cannot read answers `unreadable` and is not named. No gate
     holds the rollout. After a rollback the rows keep the grade and the references,
     which N-1 ignores. `tests/unit/test_citation_pointer.py` checks what N reads as a
     reference and `tests/integration/test_proposal_citations.py` checks the counts;
     the mixed-version gate does not check this rule.

129. **A list of memory at another time** (`known_as_of`, `stated_dates_only` and
     `cursor` on `memory.list`, and `as_of` there; no migration and no setting): N
     answers such a request from `loom.memory_versions`, which both builds fill, and
     stores nothing: the cursor holds the whole state of a list, so any replica of N
     serves any page. N-1 refuses `known_as_of` on `memory.list`
     (`PAST_TIME_UNSUPPORTED`), names `stated_dates_only` and `cursor` in
     `ignored_args`, and applies `as_of` as a date filter on today's rows, with no
     `coverage`. An answer for another time always carries `coverage`, and every SDK
     raises on one without it (`PastTimeNotAnswered`, retryable). A continuation
     repeats its time fields, so N-1 gives it one of those two answers and never serves
     it as the first page of today's list. A caller sends the request again and reaches
     N. After a rollback N-1 answers as before; no row needs repair.
     `tests/integration/test_past_time_list.py::test_export_is_one_instant` checks
     that every page reads the first page's record time; `past_time_list_across` in the
     mixed-version gate checks what each build answers to a list with `known_as_of`
     and with `as_of`. The same holds for a search at another time (`known_as_of` and
     `stated_dates_only` on `memory.search`, `memory.ask` and `search.query`, and
     `as_of` there): N answers from `loom.memory_versions` and today's
     `loom.memory_embeddings`, parks no page and stores nothing. N-1 refuses
     `known_as_of` on the three ops and `as_of` on `search.query`
     (`PAST_TIME_UNSUPPORTED`), and answers `as_of` on `memory.search` and
     `memory.ask` with a date filter on today's rows and no `coverage`, which every SDK
     raises on. A page N-1 parked for such a date filter is answered by N as an expired
     page. A base build older than rule 119 makes no such refusal: sent a time field it
     has no argument for, on `memory.list` as on the three search ops, it serves the
     call on today's rows, names the field in `ignored_args` and returns no `coverage`,
     which every SDK raises on as well. `past_time_search_across` in the mixed-version
     gate checks what each build answers.

130. **A correction's change plan** (`plan` on `knowledge.corrections.close` with the
     result `awaiting_review`, the plan fields of `knowledge.corrections.get`, a
     rejection through `knowledge.corrections.cancel`; no migration, the plan columns
     are in `loom.corrections` since migration 150): N-1 does not know the result. Its
     `knowledge.corrections.close` refuses `awaiting_review` with 422 and its
     `knowledge.corrections.cancel` refuses a closed correction with 409, so a plan is
     submitted and rejected only through N: send the call again through N. N-1 serves a
     correction that holds a plan with its `result` and without the plan, its hash and
     its state, lists it with `plan_state` and the two counts, and returns it to an
     open of the same inputs while the plan awaits review, as N does. Every version N-1
     writes is of an open correction, which holds no plan, so N-1 changes no plan
     column, and its erasure steps delete a correction a plan rests on by the same
     `people` column. N reads the stored references as untrusted text and answers every
     verdict from a check under the reader's token. No gate holds the rollout, and a
     rollback leaves the stored plans in place, unread.
     `tests/integration/test_corrections.py` checks the plan; the mixed-version gate
     does not check this rule.

131. **Every memory write under a required regression suite** (the commit of a memory
     row under both storage authorities; no migration, no setting and no gate): N
     checks every write of new served text under a key a required suite covers, and
     refuses it with 409 `CHECKS_REQUIRED` until the suite holds satisfied checks for
     that text; N-1 checks an acceptance only. Where a build lacks the requirement's
     migration no requirement can be published (rule 102), so there is no window.
     Where both builds hold it, a direct write of a covered key (`memory.set`, an
     update, a restore, a copy, a move) is refused on a replica of N and written
     unchecked on a replica of N-1, as N-1 documents; the acceptance check holds on
     both. The same holds for a shared row: a promotion to shared memory under a
     covered key is refused on a replica of a build that checks it and written
     unchecked on a replica of one that does not. A suite required before the upgrade
     holds direct writes and promotions after it with no act by its administrator: a
     writer that revised a covered key directly is refused
     once N serves, until results are recorded for its text. N stores nothing new and
     N-1 reads nothing of it, so a rollback needs no repair: N-1 writes a covered key
     unchecked again. `tests/unit/test_suite_write_gate.py` checks the admission at
     both commit functions; the mixed-version gate does not check this rule.

132. **Instance transfers** (`loom.instance_transfers`, `instance_transfer_parts` and
     `instance_transfer_orgs`, migration `156_instance_transfers.sql`): N-1's erasure
     saga has no step for a stored bundle, nor for an import's map and plan, which name
     subjects. So while any live replica, in every deployment sharing the database, has
     a schema version below 156, or no heartbeat has been read, `instance.export`,
     `instance.import` and an upload's first part answer 503, as knowledge reports do
     under rule 101, and N's worker runs no transfer: it waits, with no run counted, and
     one under way, or cut off, goes back to the queue, up to its last check of the
     rollout (an export's before it stores its bundle, an upload's before it names its
     orgs, an import's before it stores its plan). N-1 serves no `instance.*` op and runs
     no transfer worker, so a transfer queued before a rollback waits for N. A bundle an
     erasure of its orgs was requested for since its transfer began is dropped before N
     serves or imports any part of it, whichever build ran the erasure; before a
     rollback, delete every transfer (`instance.transfer.delete`). The `loom instance`
     commands are N's and need no server. `tests/unit/test_instance_transfers.py` checks
     the refusal; the mixed-version gate does not.

133. **A platform admin's default without platform reach** (no migration): for a token
     with no creator, N asks the gate for every candidate of the default, for every
     claim it lists when there is none, and for every claim the assistant toolset reads
     from, without platform reach (`authz.CachedGate.admits_without_platform_reach`, the
     same token with `platform_admin` lowered to `writer`), where N-1 asks the whole
     gate. Among tokens with no creator, only one that wields the platform admin role
     (`AuthorizationClaims.wielded_roles`) gets another namespace, so while both builds
     serve, the same call from such a token that names no namespace can land in different
     namespaces on N-1 and N, read from different claims on the assistant toolset, and
     with no default be told different names, for:
     - a saved pick, a claim, a ranked grant or the personal namespace that no claim or
       grant of theirs lets them write: one they hold no grant on and the token does not
       claim, one whose grant was revoked (a claim of it too, which N-1 admits by
       platform reach), and one where they hold only a viewer grant, which N-1 defaults
       their writes to and N only their reads. A `*` claim names no namespace, so no
       grant caps it, and under one both builds write there;
     - a collection where no share of theirs (direct, through a group, to everyone or on
       a collection above) reaches the role, which N-1 admits a platform admin to.

     An unaddressed `all_mine` search from such a token stays on N's default unless the
     same check admits the caller's own namespace among its fan-out, where N-1 moves it
     there (the page park and the ledger row follow it). Where its claims and grants open
     nothing in an org this cell holds, N tells it to name a namespace on each call, which
     the gate admits by name, and N-1 that it reads no namespace of its org here.

     N-1 also answers such a token's default with a 503 when the repository registry
     cannot be read for a candidate only platform reach admits; N does not read it for
     the default. N in turn asks a shared collection among the candidates through
     `sharing.roles`, which reads the collection tree, the person's groups and the grant
     maps of those groups, of everyone and of the token's agent principal if any, none
     of which N-1 reads for a platform admin (both builds read the person's own grant
     map): when one of them cannot be read, N answers with the retry the gate raises, or
     passes the collection over (any other failure), where N-1 makes it the default. A
     grant map that cannot be read is a 503, as the grant cache answers every failed
     read; the collection tree or the groups read is a 503 when shed or out and a 504
     when it times out. N runs the token's own subject and cell checks before the
     lowered check, in the gate's order, so neither build places an org for a platform
     admin, nor records one for a refused subject. Every other token lands in the
     namespace it does on N-1, but for one case: on the assistant toolset, a delegated
     token whose creator is its own subject also reads a claim of the personal namespace
     being given to the person, which N-1 passes over until the grant exists.

     For every token, a timeout or a shed query in a read the default makes as raised is
     a retry on N, where N-1 logs it and answers no default. Such reads include the
     saved pick in `loom.user_state`, the ranked grants, the collection tree, the groups
     read, the subject check's SCIM read and the owner lookup for the personal namespace
     being given to the person. The retry answers 504 or 503 to every call of an op,
     whether or not it names a namespace and `code.*` included, as the transport reads
     the defaults before it looks at the call's namespace
     (`mcp_call._bind_caller_identity`), and to `loom_activate`, the `loom` prompt and
     the `loom://primer` resource. `initialize` and `server/discover` catch it and
     answer without their instructions. An assistant answer that names no namespace
     answers 504 or 503 too. A grant map that cannot be read, and an outage, are a 503
     on both builds. A service account or personal token minted while such a read fails
     is handed over on both builds: with `saves_to: ""` on N-1, which the dashboard
     shows as each call having to name a namespace, and `saves_to: null` on N, which it
     shows as worked out on each call. An `all_mine` search whose home cannot be asked
     stays on the default filled in.

     Nothing is written differently, so a rollback leaves nothing to repair, and on N-1
     these defaults come back. `tests/unit/test_mcp_default_namespace.py`,
     `tests/unit/test_default_namespace_gate_property.py` and
     `tests/unit/test_token_mint.py` check N's side; the mixed-version gate does not
     check this rule.

134. **The other namespaces of `run.reliance` and `run.revision_runs`** (`namespaces` on
     `run.reliance`, `namespace` on each of its items, the op `run.revision_runs`; no
     migration): N-1 has no `namespaces` on `run.reliance`. It serves the call as if
     the field were not sent: it names `namespaces` in `ignored_args`, checks no named
     namespace, and answers the run's namespace alone with no `namespace` on an item.
     The field has a default on the wire, so a generated SDK of N decodes such an item
     with an empty `namespace`, which is the run's.
     So a client that names other namespaces sees their items come and go until every
     replica runs N, and reads `ignored_args` to tell which build answered; N's
     dashboard then says under the list that other namespaces were not read, and treats
     an item with no `namespace` as the run's own. A call that names no other namespace
     reads the same rows on both builds. N-1 has no `run.revision_runs` and answers 404
     for it; N's SDKs and command line surface that error, and N's dashboard draws no
     Served revisions section for a read an N-1 replica answered: a document's preview
     and a skill's Fetches tab read again the next time they are opened, and the memory
     drawer leaves the section out for the rest of the tab's session, seven days at
     most. Both ops only read `loom.read_receipts`, whose columns N-1 already writes,
     so a rollback leaves nothing behind. No gate holds the rollout.
     `tests/unit/test_run_reliance.py`, `tests/integration/test_run_reliance.py` and
     `tests/integration/test_run_revision_runs.py` check N's side, the dashboard's
     `RunReliance.test.tsx` checks the ignored field, its `ServedRevisions.test.tsx` and
     `MemoryInspector.sections.test.tsx` check the absent op, and the mixed-version gate
     does not check this rule.

135. **Schema checks** (`loom.knowledge_schema_checks`, migration
     `157_knowledge_schema_checks.sql`): N-1 answers `knowledge.schema_checks.set` as an
     unknown operation, reads and writes nothing in the table, and its erasure saga has
     no step for it. So while any live replica's schema version is below 157, or no
     heartbeat has been read, N refuses `knowledge.schema_checks.set` and
     `knowledge.schema_checks.run` with a 503 and a 30-second retry; a set reads the
     fleet before it takes the namespace's lease and again under it, and a run reads it
     before anything stored. No row exists before the fleet is on N, so a roll forward
     leaves nothing for N-1's erasure to miss. A build that has the reads and not the
     run skips the `result` rows a newer build stored and serves each check as
     `never_run`, `out_of_date` or `missing`. After a rollback the rows stay stored and nothing reads
     them; an erasure N-1 runs leaves the namespace's rows, or the user as actor on
     them: request it again once N serves alone
     ([schema checks](schema-checks.md#rolling-upgrades), the
     [rollback note](../operations/upgrades.md#rollback)).
     `tests/unit/test_schema_check_set.py`, `tests/unit/test_schema_check_run.py` and
     the mixed-version gate check the refusals while N-1 lacks the migration.

136. **A source registered for schema checks only** (`query_log` on
     `knowledge.query_history.add` and on `loom.query_history_sources`, migration
     `158_query_history_sources_query_log.sql`): N-1 ignores `query_log` on an add and
     names it in `ignored_args`. With `knowledge_query_history_enabled` off it refuses
     the add, and with it on it registers a drafting source only if the credential reads
     the query log. Its worker selects every live registration, so it would draft from
     a source registered for checks only. So while any live replica's schema version is
     below 158, or no heartbeat has been read, N refuses an add with `query_log` false
     with a 503 and a 30-second retry; an add with `query_log` true is served as before.
     N-1's `knowledge.query_history.remove` writes its tombstone without the column,
     which reads 1 on a row no reader selects. A dashboard that sent `query_log` false
     to a replica of N-1 reads `query_log` in `ignored_args`, tells the admin the source
     was registered for drafting and offers to remove it. After a rollback N-1's worker
     drafts from every stored registration: remove the sources registered for checks
     only before an older worker starts
     ([definition drafts](definition-drafts.md#erasure-audit-and-upgrades)).
     `tests/unit/test_query_history_add_refusals.py` and the mixed-version gate check
     the refusal while N-1 lacks the migration.

137. **An allowed pair bound to its two texts** (`conflicts.resolve` with `allow` on a
     marked conflict, the write-time conflict check, `conflicts.allowlist_list`; no
     migration, no setting and no gate): N records the content hash of both values in
     `loom.conflict_allowlist.content_sha256_a` and `content_sha256_b` when it allows a
     marked pair whose keys are not both under `definition/`, and its write check
     exempts a close row only while the written value and that row's value are those
     two texts. N-1 writes its pairs without hashes and reads no hash at a write, so on
     a replica of N-1 a bound pair exempts any text under its two keys, as every pair
     did before, and a pair N-1 writes is an exception by key on both builds. Nothing
     is gated: the older reading is the rule that held before. A pair recorded without
     hashes keeps exempting any text on N, so no exception an administrator granted is
     flagged again by the upgrade. `bound` is absent from N-1's `conflicts.allowlist_list`,
     which a client reads as an exception for any text. After a rollback the stored
     hashes are unread and each pair exempts by key again; nothing is turned off first.
     `tests/unit/test_conflict_allow_hashes.py` checks the pair an older build writes
     and the pair without hashes, `tests/unit/test_conflicts_resolve_scope.py` the pair
     of two `definition/` keys, and the mixed-version gate does not check this rule.

138. **A copy rule's schedule** (`schedule_hours` and `schedule_revision` on
     `memory.copy_rule.set`, `schedule` and `executed_as` on a listed rule, and
     `schedule_hours`, `schedule_revision` and `schedule_consented_at` on
     `loom.memory_copy_rules`, migration `160_copy_rule_schedule.sql`; no setting and
     no gate): N-1 reads a rule with its own column list and serves it without the two
     fields. It ignores the two request fields and names them in `ignored_args`, so a
     consent sent to it stores no schedule and the caller reads why. Its save, pause and
     delete write the rule's whole row without the three columns, which stores their
     defaults: a schedule N stored ends. Nothing is gated, because storing a schedule
     runs nothing and the most an older replica does is end one; the owner consents
     again once N serves alone. After a rollback the columns stay stored and nothing
     reads them ([copy rules](copy-rules.md#rolling-upgrades)).
     `tests/integration/test_copy_rules_stored.py` checks the row an older build
     writes over a scheduled rule, `tests/unit/test_cli_copy_rule.py` the command's
     answer to ignored fields, and the mixed-version gate does not check this rule.

139. **A copy rule's run record** (`loom.memory_copy_rule_runs`, migration
     `161_memory_copy_rule_runs.sql`, and `last_run` and `next_due` on a listed rule;
     no setting): N-1 never reads or writes the table, serves a listed rule without
     the two fields, and its erasure saga has no step for the table (rule 14). So a
     writer of the table first checks that every live replica, in every deployment on
     the store, runs that migration (`COPY_RULE_RUNS_MIGRATION`), and writes no row
     otherwise: no run row exists while N-1 can run an erasure. `memory.copy_rule.list`
     is not gated, since it writes nothing. A service account's `memory.copy_rule.run`
     with `dry_run: false` is that writer: N answers it 503 `OVERLOADED` with
     `retry_after_s: 30` until every live replica has the table, and a replica of a
     build without it refuses the call with 403 and writes nothing, so a scheduler
     retries until the rollout is done. The worker `copy_rule_runs` is the other
     writer: its pass reads no rule until every live replica has the table, and N-1
     has no such worker. The answer of `memory.copy_rule.run` gains
     `source_counts`, `outcome` and `reason`, and its seven counts over the source can
     be `null`, only for such a run by an account that does not read the source: a
     preview and the owner's run answer every count as before. After a rollback the
     rows stay, counts and codes with no memory value, unread until their namespace is
     erased on N
     ([copy rules](copy-rules.md#rolling-upgrades)). `tests/unit/test_copy_rule_ops.py`
     ties the constant to the migration file, and the mixed-version gate does not
     check this rule.

140. **The authority mover's tables** (`loom.authority_mover_scopes` and
     `loom.authority_mover_copy`, Postgres migration `018_authority_mover.sql`, and
     `loom.authority_copy`, migration `162_authority_copy.sql`): N-1's erasure saga and
     redaction do not reach a `loom authority migrate` pre-copy. So `--precopy` refuses
     while a live process of any deployment sharing the database reports a schema
     version below 162, every replica runs N with `LOOM_PG_DSN` set to the mover's
     Postgres before the first pass, and every other CLI command runs from N until the
     move ends ([authority migration](authority-migration.md)). Apart from any move,
     N-1's `loom cell` scan refuses a Postgres N migrated, whose
     `loom.authority_mover_scopes` has an `org` column its classification lacks, so
     `loom cell` runs from N from then on; the ClickHouse marker has no `org` column,
     which the scan does not list. N-1 reads neither table.
     `tests/unit/test_authority_copy.py` checks the erasure step and
     `tests/unit/test_authority_mover.py` the refusal; the mixed-version gate does not.

141. **A namespace's document vector search method** (`knowledge.vector_search_set`
     and `knowledge.vector_search_status`, the `method` rows of
     `loom.chunk_vector_state`, and the live settings
     `knowledge_vector_index_max_namespaces_per_org` and
     `knowledge_vector_index_min_chunks`; no migration): N-1 serves neither operation
     and reads no setting of the two. A `method` row that says `hnsw` is the stored
     value N-1 cannot honour: it writes chunks with no index row and erases without
     the partition drop. So `knowledge.vector_search_set` refuses `hnsw` while a
     process below the state table's migration (`VECTOR_INDEX_MIGRATION`) is live in
     any deployment on the store, and a fleet it cannot read refuses too: no index is
     chosen while N-1 serves. An index chosen before an N-1 process appears is not
     verified, and no search reads it, while that process is live; once it is gone
     the index is built again from an empty partition
     ([the index build](clickhouse.md#the-index-row-is-written-first)).
     `brute_force` is not gated: it only stops reads of an index. Before a rollback,
     set `knowledge_vector_index_max_namespaces_per_org` to `0` and wait for
     `loom.chunk_vectors` to hold no row
     ([rollback](../operations/upgrades.md#rollback)): N-1's erasure does not reach
     that table. The `method` rows stay, unread by N-1, and each index is built from
     an empty partition once N serves alone and the setting is raised.
     `tests/unit/test_vector_search_option.py` checks the refusal and that it writes
     nothing, `tests/unit/test_vector_index_worker.py` the drop under the setting,
     and the mixed-version gate does not check this rule.
142. **The usage counters are read beside the row** (`loom.memory_usage_counters`, Postgres
     migration `020_memory_usage_counters.sql`, and `server/core/usage_counters.py`): N's
     fold writes no `loom.memory` row and no Postgres head. Under the Postgres authority it
     raises a memory's `evidence_count`, `recall_count` and `last_recalled_at` in that
     table, and every ClickHouse read of the counters on N serves the greater of the row's
     and those `memory_usage_totals` sums. N-1's fold still raises the counters in the
     `loom.memory` row with a lightweight `UPDATE` and merges them into the Postgres head,
     and N-1's reads see the row alone. While an N replica leads the fold, a count it raised
     is missing from N-1's reads, from a revision N-1 builds from that head, and from
     `memory.list`'s score order and the auto-promote gate on N-1; N's reads of the same
     rows still serve it. `memory.list` and `memory.outcome` on N take the greater of the
     head's counts and the totals too, as `memory.get` and `memory.bulk_get` do under the
     ClickHouse authority; under the Postgres authority `memory.get` and `memory.bulk_get`
     serve the head with its counter row instead, and `memory.list` by score the head's
     counters, one fold pass behind the totals; the newest-first `memory.list` takes the
     greater. On N-1 the four serve the totals' sums where those are not zero, one evidence
     fewer than N for a memory with evidence events. A row N-1's fold raised keeps those
     counts as the floor N serves: a retraction on N lowers the totals but not the row, so
     `memory.get` and `memory.outcome` on N serve no less than the row's count, and under
     the Postgres authority each revision built from a head carries the head's folded counts
     into its `loom.memory` row, which sets that floor again. While an N-1 replica leads,
     its writes only raise counts N already serves, and both builds read the same cursor in
     `worker_status`. N-1's first passes after N led, or after a rollback, find rows below
     their totals and raise them again. N's fold also copies the totals it folds into the
     memory's `memory_reinforcement` row (migration `164_reinforcement_usage_counters.sql`),
     which N's `memory.list` by score and stack read for their order; a row N-1's fold
     writes there names no memory, so N orders that memory by its `loom.memory` row, which
     N-1's fold raised. The same migration stamps the totals' `bumped_at` with the time an
     event arrived: N-1's fold takes that as a memory's last activity, seconds after the
     event's own time and later for an event that lands late, where N's takes the event's
     time. The authority mover still lets N-1's counter `UPDATE` through without passing
     its scope back; the exemption and `tests/fixtures/previous_usage_fold.py` go once N-1
     has no such fold. N no longer reads `memory_usage_fold_max_pending_mutations`, and a
     settings file that still sets it is logged as an unknown key. An N-1 erasure leaves the
     scope's counter rows, which hold no content. N's sweep of their ids' deletion evidence
     removes them; once N-1 has swept that evidence, they stay until N erases the namespace,
     and a snapshot restore that brings one of those ids back serves its old counts until
     then. `tests/unit/test_usage_counter_reads.py`, `tests/unit/test_usage_fold_worker.py`
     and `tests/integration/test_pg_authority.py` check N's side, and the mixed-version gate
     does not check this rule.

143. **The roles a token wields on `/v1/whoami`** (`wielded_roles`, no migration): N's
     whoami lists, beside `roles` as minted, the flat roles the checks count, where a
     `platform_admin` the token does not wield counts as `writer`
     ([who wields platform_admin](security.md#who-wields-platform_admin)), and N's
     dashboard decides its role checks on them. N-1 answers without the field, and N's
     dashboard then decides on `roles`, as N-1's dashboard does: a tab on N's bundle
     whose whoami an N-1 replica answered offers what N-1's dashboard offers. A platform
     admin who wields the role keeps Health › Workers and every platform page through
     the rollout. A token that holds `platform_admin` without wielding it (a scoped or
     delegated token, or a third-party client's session) is offered those pages there,
     and each of their requests answers 403, as before N. The dashboard's gating only
     chooses what it offers: the server checks every call on both builds, so the window
     admits nothing more. It lasts until the tab reads whoami again from an N replica (a
     reload), and after a rollback for every tab still on N's bundle. The command line
     and the SDKs read `roles` on both builds. N-1's dashboard ignores the field. No
     gate holds the rollout. `tests/unit/test_auth_routes.py`,
     `frontend/src/lib/role.test.ts` and `frontend/src/lib/role.pages.test.tsx` check
     N's side, and the mixed-version gate does not check this rule.

144. **A confirmed disagreement between two definitions** (`decision: "confirm"` on
     `conflicts.resolve`, `confirmations` on `memory.definitions.disputes`, migration
     `163_conflict_allowlist_confirmed.sql`): N stores the content hash of each
     definition in `loom.conflict_allowlist.confirmed_sha256_a` and
     `confirmed_sha256_b` with both content hash columns `''`, serves the name as
     `confirmed` while both hashes are the definitions' own, and leaves such a row out
     of the pair read a write makes and out of `conflicts.allowlist_list`. N-1 refuses
     `decision: "confirm"` as an unknown value (422). It reads no confirmed hash: its
     dispute read serves the name as `suspected`, and its write check and its exception
     list read a confirmation as a pair without hashes, so the two keys are exempt by
     key there and the pair is listed. So N's `confirm` answers 503 `OVERLOADED` until
     every live replica of every deployment on the store runs migration 163, and while
     the fleet cannot be read. The columns are `String DEFAULT ''`, and a pair either
     build writes without naming them confirms nothing: N-1's `allow` of the same two
     definitions replaces a confirmation with a decision that both apply, as N's does,
     and an `allow` of either build that resolves a conflict between rows under the
     same two keys replaces it with an exception by key. After a rollback a confirmed
     disagreement reads `suspected`, and N-1 treats its row as a pair without hashes
     until `conflicts.allowlist_remove` withdraws it; the stored confirmations apply
     again once N serves, and nothing is turned off first.
     `tests/unit/test_definition_confirm.py` checks the gate, the constant against the
     migration's file name and the read a build one release behind makes; the
     mixed-version gate does not check this rule.

145. **A schema check's result as a report's evidence** (`schema_check:<result id>` in
     `evidence` on `knowledge.reports.submit` and `knowledge.reports.evidence`; no
     migration): the reference is a value in the `evidence` array of
     `loom.knowledge_reports`. N-1 does not know the reference kind: it refuses a
     submit that cites one with a 422, serves a report that holds one without it, and
     refuses `knowledge.reports.evidence` on such a report with a 422, since it checks
     the stored list together with the added one. The refusal lasts while that replica
     serves, and a retry that reaches a replica of N is served. N holds no write for
     the fleet: nothing N-1 stores or erases depends on the value, and its erasure of a
     report removes the reference with the row. A rollback needs nothing: N-1 serves
     such a report without the reference
     ([knowledge reports](knowledge-reports.md#rolling-upgrades)). The mixed-version
     gate checks it (`check_evidence_across`).

146. **A skill's fork** (`skill.fork`, the `forked_from` key of the `origin` of a
     `loom.skills` row, and `forked` and `forked_from` on `skill.get`; no migration):
     N-1 serves no `skill.fork` and answers an unknown operation. It serves a fork to
     the writers of its namespace as a draft, answers neither field on `skill.get`, and
     refuses to publish a fork with 409, "this revision was saved by a newer build;
     retry", because its set of known `origin` keys does not hold `forked_from`; the
     retry reaches a replica of N. A save made through N-1 over a fork keeps the
     lineage, which N reads from the fork's own row. A rollback to N-1 leaves the fork
     rows in place: a draft is read by its namespace's writers and not published until
     N serves again, and a fork N published stays served.
     `tests/unit/test_skill_fork.py` checks that the older key set reports
     `forked_from` as unknown and `tests/unit/test_skill_state_fold.py` the lineage;
     the mixed-version gate does not check this rule.

147. **A report in the origin of a suite's case** (no migration): N stores a report that
     an `origin` entry names in the run id's place, as
     `{"namespace": ..., "run_id": "report:<id>"}`, and serves it under `report_id` to a
     caller the report's own read answers. N-1 rebuilds each stored entry from its
     namespace and run id, so it keeps a report entry through its own publish; it finds
     no run of that id and serves nothing of it. N-1 answers 422 to a publish or a draft
     whose entry names only a report, and ignores `report_id` beside a `run_id`: a client
     sends a report entry through a replica of N. A stored run id that starts with
     `report:` is read as a report entry by N: no report has that id, so the entry is
     served to nobody, and N refuses a new `run_id` of that form. A served run entry
     carries an empty `report_id` on N and no such field on N-1. A rollback leaves the
     stored entries, which no read serves until N serves again.
     `tests/unit/test_knowledge_suites.py` checks the stored form and the read of an
     entry N-1 published again, and the mixed-version gate does not check this rule.

148. **A withheld copy of an assigned source** (setting
     `knowledge_source_worker_copy_withhold_seconds`, no migration): N leaves the copies
     of an assigned source nobody verified within the bound out of every served read
     ([copies of a connection nobody verified](document-sources.md#copies-of-a-connection-nobody-verified));
     N-1 does not know the setting and serves them, and ignores an override of it.
     Nothing is written by withholding, so nothing is carried and nothing is undone on a
     rollback. The bound holds once every replica runs N.
     `tests/integration/test_worker_copy_withhold.py` checks the reads of N,
     `tests/unit/test_document_store_readers.py` that every reader of the document
     tables applies the bound or is exempt, and the mixed-version gate that N answers
     `knowledge.get` and `knowledge.search` of the copy as for a missing document while
     N-1 answers without an error and stays ready under an override of the setting.

149. **A bounded correction** (`memory.amend`, and the `amend:` prefix on a
     correction's `source_trace`; no migration): N-1 answers the operation with 404,
     serves only heads and never reads the prefix. A correction and the copy of the
     head above it are ordinary version rows, so N-1 reads, revises, deletes and
     erases a key that holds them. N refuses a caller's `source_trace` that starts
     with `amend:` on every plain write; N-1 does not, and a row it stores with such
     a trace reads on N as a bounded correction of its own span. So corrections are
     written only once every replica serves `memory.amend`, and until then no client
     sends a `source_trace` that starts with `amend:`. A rollback needs no step: the
     rows stay, and N-1 serves the heads. The mixed-version gate checks that N-1
     answers the operation as an unknown one and serves the head N amended
     (`memory_amend_across`).

150. **A SCIP delta that lists skipped files** (`skipped_files`, written by
     `scripts/scip_harness/scip_to_delta.py`) is `delta_version` 2; one that lists none
     stays 1. N's `code_scip_apply` applies both and marks each skipped file stale. N-1's
     applies version 1 only and ignores `skipped_files`, so it fails a version-2 batch
     (`unsupported delta_version 2`) and leaves the tier's watermark, and a rollback past
     N does the same; `loom code scip-retry <batch_id>` applies it once N runs the
     workers, as long as no later batch for that tier has applied (a retry after one
     would move the watermark back). A compiler-tier worker applies the delta its own
     build's harness wrote. In `tests/unit/test_code_scip_skipped_documents.py`, a
     converted upload with a skipped document fails under a worker that applies version 1
     only and applies with its mark under N's.

     Only N's apply empties a mark, once every round of that apply has landed
     (`_mark_stale` in `server/code/app/index/scip_delta.py`). N-1 neither reads nor empties
     a mark, and its whole-namespace state reads (`code.index_status`'s `state`, the as-of
     block, `code.repos`) list every mark N wrote, emptied ones too, while it serves beside
     N and after a rollback; a converter bug that marks a whole tree puts one entry a file
     there. A file N marked and N-1 then applied reads stale, and constructor coverage
     incomplete, until N applies the file again: its next change, or a full run of the tier.
     The file's rows cannot end the mark instead: an apply is two inserts, and an apply that
     rewrites no row of an unchanged file leaves the same rows as one whose edge insert
     raised. A mark kept too long reads stale; one ended on a partial apply would hide the
     failure the mark exists for. A marked file that N-1 deletes is never applied by N
     again, so N's next apply of the tier empties its mark when the entry's mirror holds the
     delta's commit and the commit holds no file at that path. A path holding a line break,
     which `cat-file` cannot take, is read from the tree, whose names decode with `replace`,
     so a name there that is not UTF-8 and decodes to that path keeps its mark. A mirror
     that cannot be read, or lacks the commit, keeps the mark.
     `tests/integration/test_code_scip_stale_mark.py` applies these orders.

     A kept delta file (`scip-full --apply-delta`) is read by the CLI that applies it: N-1's
     CLI applies a retained version-2 file as version 1, so a skipped file's partial entry
     replaces its rows and no stale mark is written. Apply a kept file with the CLI of the
     build that wrote it, during a rollout or a rollback. N's reader refuses a version it
     does not apply. No gate holds the rollout.

151. **A conditional write, a pin and a `memory.delete_version` commit only over the head
     they read under the Postgres authority, and no write takes the key's lease there** (no
     migration, no setting): N holds a `memory.set` with `if_match_sha256`, and a pin that
     changes the value or adds the pin, to the very head they read, checks the hash against
     the head its guards read, and copies a row back above a delete's tombstone only over
     that tombstone; every other write that takes the key's write lock commits only over the
     heads it read (`pg_memory.heads_unchanged`). So under the Postgres authority N holds
     the key's write lock in its own process alone and sends Keeper no `memory_key/` lease:
     the commit's lock on the head orders the writes of two replicas, and the one whose head
     moved is sent back ([the write path](storage-authority.md#the-write-path)). A build
     before N orders these writes by the lease alone, and its pin, its conditional
     `memory.set` and its `memory.delete_version` could each write over a write that already
     answered success; N is the first release after 1.4, whose upgrade is a full stop, so no
     such process serves beside it. Under the ClickHouse authority every build takes the
     lease, as before. A rollback is the full stop's restore.
     `tests/integration/test_pg_authority.py` checks the orders of two writes, between two
     replicas and with this process's lock off, `tests/unit/test_memory_key_write_lock.py`
     that N takes the lease under ClickHouse alone, and the mixed-version gate does not
     check this rule.

152. **An entry indexed by another Loom instance** (`indexer` on an entry of
     `LOOM_CODE_REPOS_JSON`; no migration, no setting and no gate): N-1 ignores the key
     and treats the entry as its own. Its ingest worker clones the remote, fetches it
     each pass and indexes the entry from its indexed commit once it has one; its
     serving processes clone the mirror for history reads; its compiler tiers take the
     entry up; and its `code.refresh` runs a pass. The key is process configuration:
     name it only in the configuration of processes that run N, once every replica
     does. N-1 answers a `code.repos` call whose `fields` names `indexer` with a 422, as
     for any field it does not know. A status snapshot a process of N-1 published
     carries no `indexer` and parses as `local` on N until a process of N publishes the
     next; `code.repos` takes the field from the entry and `code.index_status` reads no
     snapshot, so neither answers from it. Nothing is written differently, so nothing
     is gated. After a rollback N-1 clones the entry's remote and indexes it as above,
     or reports its fetch tier failing where it cannot reach the remote: remove the
     entry from `LOOM_CODE_REPOS_JSON` before the rollback to avoid the clone
     ([rollback note](../operations/upgrades.md#rollback)).
     `tests/unit/test_code_indexed_elsewhere.py` checks N's side; the mixed-version gate
     does not check this rule.

153. **An erasure captures what its removed deliveries landed** (Postgres authority; no
     migration, no setting and no gate): N's saga runs a step after `pg_memory.delete`,
     `memory.refusals.delivered`, the one capture of the scope's `loom.memory_versions` and
     `loom.memory_embeddings` rows (rule 317). It reads them once that step has waited out
     the leases of the deliveries it removed, so a memory row or search document that a
     delivery of either build lands during the saga is captured before the ClickHouse steps
     remove it. A ClickHouse-authority saga does not run it. Nor does a replay after a
     restore: after a Postgres restore ClickHouse holds what was written after the erasure,
     and a replay after a ClickHouse restore runs no `pg_memory.delete`, so no wait has late
     landings to capture, and the refusals the first run recorded are in Postgres, which
     that restore leaves alone. A resumed saga that runs `pg_memory.delete` again (a census
     found its rows) runs `memory.refusals.delivered` again too. An open erasure requeued
     after a Postgres restore runs both captures again: the restore can undo refusal rows
     they recorded while ClickHouse's checkpoint still lists them, and the scope's intake is
     still blocked, so the rerun refuses no later write. The rerun reads only what
     ClickHouse still holds, so a refusal the restore undid is lost once the saga has run
     the ClickHouse steps after the captures (`memory_versions.delete` among them), and so
     is every refusal a completed erasure recorded after the restore's point, since its
     Postgres-restore replay runs no capture. That holds for both captures' refusals, with
     or without the fence. Rule 265's twin gives those back for every capture page that a
     build writing it recorded. N-1 does not know the step, so a saga N-1 resumes leaves it
     out, and one N resumes after N-1's `pg_memory.delete` runs it, past that step's wait.
     Rule 317 drops the `memory_refusal/` fence from a delivery's own send.
     `tests/unit/test_pg_authority.py` checks the step's place,
     `tests/unit/test_memory_refusals.py` that it reads only those two tables, takes no
     drain and tags its statements apart, `tests/unit/test_restore_reconcile.py` that a
     Postgres-restore replay leaves it out, that a resume rerunning `pg_memory.delete` runs
     it again and that a Postgres-restore requeue reruns both captures, and
     `tests/integration/test_pg_authority.py` a memory row and a search document that land
     after the refusal step.

154. **A session ended in its key** (`family:<id>` in `loom.oauth_signin_state`, no
     migration and no gate). `jwt_leeway_seconds` now accepts at most 300, so a
     deployment that sets `LOOM_JWT_LEEWAY_SECONDS` above that lowers it to 300 or less
     before the roll starts; otherwise N fails settings validation at boot and the roll
     stalls while N-1 serves. N ends a session by moving its key to
     `<generation>:ended:<at>:<nonce>`, never undone, and writes the session's
     revocation row for about a day instead of 30. N-1 compares the exact
     `<generation>:ended` a refusal writes, so it reads N's value as a later generation:
     its refresh of the current token raises a replay, which answers "this session has
     ended" while the row exists and otherwise ends the session again with a 30-day row
     and the replay's answer. Both refuse. N-1's code or device grant whose first save
     meets an ended key answers 503 until the code or device grant expires and mints
     nothing, as before. N reads the value an N-1 refusal writes as before. When an N-1
     replay or access-token logout left the key current with a 30-day row, N retires the
     key (`retire_refresh`, the refusal form) at the current token's next refresh or
     logout, and that row covers the session. A subject revocation on N-1 counts a
     session a logout ended more than a day earlier as ended by it, which only raises
     the count it reports. The SCIM provisioning census (`server/cli/cell_scim.py`) on N
     reads both ended forms as naming no current token. Run from N-1, it refuses while a
     refresh grant whose save met an ended key is unexpired (up to 30 days); run it from
     N. N-1 never reads the `idp_revoked:<id>` marks N writes. After a rollback the
     ended keys keep refusing until they are swept. `tests/unit/test_session_end.py`
     checks how each form of an ended key answers on N and, through a copy of N-1's
     comparisons, on N-1; the mixed-version gate does not check this rule.

155. **An enforcing `memory.apply` names the rows a preview showed** (`target.rows` on
     the request and `version_text` on each row of the answer; no migration): N accepts
     `dry_run: false` only with `target.rows`, each `{memory_key, version}`, and refuses
     an enforcing call by `keys`, a filter or a search with 422 `VALIDATION_FAILED`.
     N-1 refuses `rows` as an unknown key of `target` (rule 88), with the same 422. So
     while both builds serve, an enforcing call in either form is refused by the
     replicas of one build, and a refusal writes nothing: a client previews and applies
     against one build, or sends the call again until a replica of its own build
     answers. A preview N-1 serves carries no `version_text`; the Python SDK's
     `MemoryClient.rows_of`, `loom memory apply --out` and the dashboard's **Expire by
     filter** build no rows from it and write nothing. N stores the answer of an
     enforcing call under its idempotency key and N-1 does not read it: a repeat that
     reaches N-1 is refused there for its `rows`, so no row is written twice. No gate
     holds the rollout, nothing is stored for it, and a rollback leaves nothing behind.
     `tests/unit/test_memory_apply.py`, `tests/unit/test_sdk_memory_apply.py` and
     `tests/unit/test_cli_memory.py` check N's side, and the mixed-version gate does not
     check this rule.

156. **The ids a consolidation run records** (`source_memory_ids`, `output_memory_id` and
     a server-written `ran_at` on `loom.consolidation_runs`; no migration, the columns
     exist): N-1 writes a run row with no ids and the column's own time, and reads the
     columns only to answer `consolidations.list`, which answers the ids N wrote. N's
     reader of merged ids (`live_or_merged` in `server/memory/app/id_liveness.py`) follows
     a tombstoned memory only through a `written` row that names its id at the
     tombstone's second, so a memory N-1 merged reads as gone on N and never as
     existing. A rollback needs no step: N-1 ignores the ids N stored.
     `tests/unit/test_memory_id_liveness.py` checks that a row without ids is not
     followed, and the mixed-version gate does not check this rule.

157. **The evidence a skill revision names** (the key `evidence` of `origin` on a `save`
     row of `loom.skills`; no migration, no column): N-1 does not read the `evidence`
     field of `skill.save`. The key is no close match of a field of that save, so N-1
     serves the call, stores no evidence and names the field in `ignored_args`;
     `loom skill save` then says the evidence was not recorded and exits 1. N-1 does not
     publish a revision N saved with evidence: its `origin` holds a key N-1 does not
     know, which N-1 answers with 409 "saved by a newer build; retry", and a retry
     reaches N, which reads the rows the revision names. N-1 rejects, archives, reads and
     deletes such a revision as any other. N-1 answers files equal to the latest
     revision's as unchanged, so a save that only drops or changes evidence writes
     nothing there: during the rollout a retry reaches N, and after a rollback such a
     revision is replaced only by a save with other files. A rollback needs no step: the
     revisions stay, and N-1 publishes none of them.
     `tests/unit/test_skill_evidence.py` checks that the key is no close match and
     `tests/unit/test_skill_decide.py` that a build without the key refuses the publish;
     the mixed-version gate does not check this rule.

158. **The history of shared copies** (`loom.shared_versions`, filled by
     `shared_versions_mv`, migration `167_shared_versions.sql`): the view copies every
     row inserted into `loom.shared`, whichever build inserts it, so a promote or a
     demote by N-1 is in the history, and N reads it at a past record time. N-1's insert
     does not pin `deduplicate_blocks_in_dependent_materialized_views`; the history is
     sorted by `(org, namespace, memory_key, version)`, so a block N-1 sends twice
     leaves one row there. N-1 answers a search at a past time with no shared copy, as
     before. N-1 does not know the table: an erasure N-1 runs retires the copies in
     `loom.shared` and leaves their history rows, and a `memory.redact` N-1 serves
     scrubs `loom.shared` alone. N hides part of what is left: a copy whose current row
     an erasure retired or deleted in place is served at no time, and N's erasure fence
     hides every shared copy of the namespace while the erasure runs. N does not hide
     the rest: a version N-1 redacted keeps its text in the history and a search at a
     past record time on N returns it, and an erased version of a key that another
     source promoted again is a hit on N, its text withheld only when the erasure's
     refusal matches it. Both last until N removes the rows, so as soon as the roll ends
     run `loom erasure-re-verify --completed-since <start of the roll> --resume`, which
     counts, for each erasure completed since, the history rows of its scope stamped
     before its census and deletes them with the erasure's `shared_versions.delete`
     step, and repeat each `memory.redact` of a promoted version that N-1 served during
     the roll. After a rollback the view keeps filling the table and nothing reads it.
     `tests/integration/test_past_time_shared.py` checks that an insert with none of N's
     settings fills the history once and that the command counts and deletes the rows an
     erasure without the step left; the mixed-version gate checks that a promote by each
     build and a demote by N-1 are in the history (`shared_history_across`).
159. **The receipt of a document read under a read scope that does not resolve** (rows
     of `loom.read_receipts`, no migration, no column): `knowledge.search` and
     `knowledge.get` take no user and no session, so a token narrowed to a session, or
     to a user with no pin, is served a read whose scope did not resolve. N files its
     receipt under the token's subject with user and session `-`
     ([read receipts](read-receipts.md#a-read-scope-that-does-not-resolve)). N-1 serves
     the read, writes no receipt and logs each such answer. While both serve, such a
     read has a receipt or none by the replica that answered it, and a missing receipt
     means "not recorded". N-1 reads and erases the rows N wrote as any receipt. No gate
     holds the rollout, and a rollback needs no step. `tests/unit/test_read_receipts.py`
     checks N's side, and the mixed-version gate does not check this rule.

160. **The cost rollup resumes from `ingested_at`** (`ingested_hwm` on
     `loom.agent_cost_rollup_daily`, its per-month sentinel rows and the query of
     `agent_cost_rollup_refresh`, migration 168): N-1's `cost.summary` reads the rollup
     for one org, which never matches a sentinel's empty org, and a live tail of the
     ledger rows with `ts > max(ts_hwm)`. The new query still writes `ts_hwm` = max(ts)
     of its refresh on every data row, capped at ClickHouse's clock, so N-1 counts no
     row twice except one stamped ahead of that clock, which it counts twice until the
     clock passes its `ts`; uncapped, that row would hide every org's later events from
     N-1. It misses the rows with a `ts` at or below the max that the 70 s
     `ingested_at` margin has not yet let a refresh fold, for at most the margin plus
     one refresh. Budgets read `loom.agent_spend_hourly` and are unaffected. A rollback
     keeps N's query, so N-1's `cost.summary` keeps that lag until N serves again; nothing
     else needs a step. `tests/integration/test_cost_rollup_ingested_at.py` checks N-1's
     tail over the new rollup, and the mixed-version gate does not check this rule.

161. **A consolidation preview that is applied** (`memory.consolidate_apply`, and
     `cluster_hash` and `members` on each `consolidated` entry of a `memory.consolidate`
     dry run; no migration): N-1 does not have the op and answers it as an unknown
     operation, and its dry run carries no `cluster_hash`, so a client offers no apply
     from a preview N-1 served. A preview N served is applied only by a replica on N:
     while both builds serve, a client sends the apply again until a replica on N
     answers, and a refused call writes nothing. The chosen clusters are a new op and not
     a field of `memory.consolidate` because N-1 would ignore the field and merge every
     cluster. The hash is keyed with the deployment's root secret, which both builds hold,
     and nothing is stored for a preview: no gate holds the rollout and a rollback leaves
     nothing behind. The summaries, tombstones and run rows an apply wrote are the rows a
     merging call writes, which N-1 reads. `tests/unit/test_consolidate_apply_handler.py`
     checks N's side, and the mixed-version gate does not check this rule.

162. **A whole-namespace search past the scope ceiling** (`SCOPE_TOO_LARGE`, no
     migration): N refuses a `memory.search` or `memory.search_trace` that reads a
     whole namespace whose kept count passes `LOOM_SEARCH_SCOPE_CEILING_ROWS`
     ([search cost per tenant](failure-and-recovery.md#search-cost-per-tenant)). N-1
     serves it, so while both serve the same request is served or refused by the
     replica it reaches. The refusal is a cost bound, not an access rule, so nothing
     depends on every replica refusing. N-1 has no such setting and the default needs
     nothing configured; no gate holds the rollout, and a rollback needs no step.
     `tests/unit/test_search_scope_bounds.py` checks N's side, and the mixed-version
     gate does not check this rule.

163. **A withheld opinion in `curator.status`** (no migration): N serves a verdict only
     for a proposal's content now at the guide's revision now, lists every other pending
     proposal that has a stored opinion under `opinions.withheld` with `proposal_changed`
     or `evidence_changed`, counts them in `proposals.opinion_withheld`, and answers no
     `earlier_guide`. N-1 serves an opinion given under an earlier revision of the guide
     in `items` with `earlier_guide: true`, and answers neither `withheld` nor
     `opinion_withheld`. N's dashboard and `loom curator status` read such an item as
     withheld with `evidence_changed`, show no verdict for it, and read a missing
     `withheld` as an empty list. N-1's dashboard and command, answered by N, show the
     verdicts N serves and no line for a withheld one. The pass rows are unchanged, and
     each build reads the other's. No gate holds the rollout and a rollback needs
     nothing. `frontend/src/views/admin/Proposals.test.tsx` and
     `tests/unit/test_cli_curator.py` check how N reads N-1's answer; the mixed-version
     gate does not check this rule.

164. **A namespace's write stamp** (`loom.namespace_write_stamps`, a Postgres table N-1
     never reads, rules 1 and 9): N raises it before the commit of each clear of a searched
     target, for the publication lanes' evidence rule, and no search reads it. Under the
     Postgres authority a search of N decides read-your-writes from its barrier's one
     statement over the deliveries still owed and the unconfirmed markers: N sets and reads
     no KeeperMap write key and runs no fresh-hit re-read, and keeps the empty-pool retry. A
     build before N left neither a stamp nor a marker for a write it cleared or wrote
     directly, and covered it with the key; N is the first release after 1.4, whose upgrade
     is a full stop, so no such process serves beside it. A ClickHouse-only deployment
     raises no stamp and keeps the key, its table (`loom.namespace_write_keys`), the
     fresh-hit re-read and the empty-pool retry: they are a search's only read-your-writes
     check across replicas. A rollback is the full stop's restore.
     `tests/unit/test_write_stamps.py` checks when N raises it,
     `tests/unit/test_search_barrier.py` that a search reads none, and
     `tests/unit/test_search_read_your_writes.py` that a search under Postgres reads no key;
     the mixed-version gate does not check this rule.

165. **An upload record's location** (`loom.blob_uploads.location`, migration
     `169_blob_upload_location.sql`): N records the object an end user's upload stores
     before storing it, and a user erasure on N keeps every object another user's record
     locates and the catalog rows naming them, so that user's upload of the same bytes
     in flight keeps its original. N-1 inserts its records without the column and reads
     none of it, and its user erasure still deletes every object under an original's
     prefix and every catalog row of it. While N-1 serves, another user's upload of the
     same bytes in flight can answer `410 BLOB_GONE` once its document lands, from an
     N-1 erasure, or from an N erasure when N-1 wrote that upload: N reads a record
     without a location as one that keeps nothing. Nothing runs after the rollout, and a
     rollback needs no step. `tests/unit/test_document_object_store.py` checks that a
     record without a location keeps nothing, and the mixed-version gate does not check
     this rule.

166. **An erasure's Postgres step runs in pages** (`pg_erasure_page_rows`, a new LIVE
     setting N-1 neither reads nor needs; no migration, no wire change): N removes the
     scope in transactions of at most that many heads and revisions, each cut from what
     Postgres still holds, so no cursor or list lives in a process. N-1 resuming a saga N
     started runs its one transaction over what N's pages left. N removed every user row
     in the same page as the consolidated rows it fed, so N-1's read of the dependents
     through the keys still held misses none still present. N resumes an N-1 run the same
     way, and an N-1 run committed all of its scope or none. Only N's last page marks the
     step, so a restore between pages runs it again on either build. A rollback needs no
     step. `tests/integration/test_pg_authority.py` checks a run stopped between pages and
     resumed, and the mixed-version gate does not check this rule.

167. **A document hit's source freshness `not_syncing`** (no migration): on a hit of a
     copy a source's worker keeps, N serves `use_guidance.freshness.source` as
     `unchanged`, `not_syncing` or `unknown` from the source's sync state, and
     `not_applicable` on a writer's own document. N-1 serves `unknown` for every
     document hit. The value is derived on each read and stored in no row, blob or
     parked page, so N-1 never reads `not_syncing`; while both builds serve, the same
     hit can read `not_syncing` from N and `unknown` from N-1. A client generated with
     a closed enum reads the value once it is regenerated. Nothing runs after the
     rollout, and a rollback needs no step. `tests/unit/test_knowledge_use_guidance.py`
     checks the value, and the mixed-version gate does not check this rule.

168. **Rows carry their retention stamps** (migration 171: `retention_days`,
     `org_retention_days` and `warm_days` on the tables under namespace retention,
     `retention_changed_at` and `retention_lowered_at` on `loom.namespaces`,
     `loom.org_retention` and `loom.retention_restamps`): N-1 inserts without the stamp
     columns. Its rows read 0 there, and so does a `memory_versions_mv` copy of one,
     except on the tables whose writes keep a newer build's columns (rule 2): an N-1
     write to `loom.memory` or `loom.documents` takes the previous version's stamps.
     N-1's `namespace.register` writes a directory row without the two change times, so
     any N-1 register sets them back to 0, and an N-1 retention change sets neither. No
     TTL reads a stamp in this release: every clause still names each namespace, so a
     wrong stamp expires nothing. The release whose clauses read the stamps trusts
     neither the stamps nor the change times written while N-1 served. Before a clause
     reads a table's stamps, it sets every row's stamps to its namespace's current
     values: each nonzero value where the stamp differs, and 0 on the rows of namespaces
     whose own value is 0. It starts that only once no process older than itself is live.
     An N-1 lowering is not recalculated, as before this migration, and an N-1 register
     that resets `retention_lowered_at` drops a pending recalculation; those parts record
     the new expiry at their next merge. Only the lease holder runs the reconcile pass
     and the `retention_recalc` worker; an N-1 holder still holds a table's MODIFY TTL
     behind unfinished mutations, an N holder sends it at once. A rollback needs no step:
     N-1 ignores the columns and the two tables.
     `tests/unit/test_retention_stamp_census.py` checks that every insert outside
     `ch.insert` sets its target's stamps; the mixed-version gate does not check this
     rule.

169. **A delegated token's standing and role in the listings, and `delegated` on
     `/v1/whoami`** (no migration): for a token with a `creator` claim, N's `code.repos`
     lists the token's own grant or request as `my_status` and the role its gate admits
     as `my_role` (`authz.delegated_role`), N's `tracker.source.list` lists that role as
     `held_role` beside the token's own `member_role` and `pending_role`, and N's whoami
     says `delegated`. N-1 lists the creator's standing and uncapped role, no
     `held_role` and no `delegated`. N's dashboard reads a namespace without `held_role`
     through `member_role`, and a whoami without `delegated` as a token that is not
     delegated, as N-1's dashboard does; N-1's dashboard ignores the new fields and
     reads N's `my_status` and `member_role` as membership. So a tab whose reads a
     replica of the other build answered offers a delegated token what N-1's dashboard
     offers: a Leave that ends nothing, verbs above the token's claim, or a grant of its
     own read as access. A restricted or closed repository the token holds only by a row
     of its own is listed by N's `code.repos` and named in N's refusals, and N-1 answers
     it as a name that does not exist. The server checks every call on both builds, so
     the window admits nothing more, and it lasts until the tab reads again from one
     build. No gate holds the rollout. `tests/unit/test_code_repos_maintainer_truth.py`,
     `tests/unit/test_tracker_source_list.py`, `tests/unit/test_auth_routes.py` and
     `frontend/src/lib/trackerSources.test.ts` check N's side, and the mixed-version
     gate does not check this rule.

170. **A person-authorized worker account** (the source worker, the worker routes file
     and one Postgres migration that adds a nullable column): N serves
     `POST /v1/worker-connect/start` and
     `/v1/worker-connect/finish`, which call the worker's two authorization routes for a
     profile the routes file marks `person_authorization`. A server one release behind
     serves neither route (404), never calls the worker's authorization routes, and
     refuses to load a routes file that holds the key. A worker one release behind
     refuses to start on a configuration that holds an authorization block, and reads a
     connection record a newer worker wrote for an authorized account as `unavailable`.
     So every worker replica is upgraded first, then every server replica, and only then
     are the block and the key added. Before a rollback the key is removed from the
     routes file; accounts a person authorized stop reading on an older worker, and each
     person connects again after it. N's `knowledge.source.worker_disconnect` calls the
     worker's revoke route: a server one release behind answers the operation as
     unknown and honours a revoked account row as it always has, and a worker one
     release behind answers the route `404`, so the disconnect answers
     `credential: pending` while the row's revocation holds. N keeps a source whose
     owner's account is revoked, with its copies; a Loom process one release behind
     that runs the source sync worker ends that registration and queues its copies for
     retirement at the source's next turn. So people disconnect only once every Loom
     process runs N, and a rollback to N-1 retires every copied source whose owner
     disconnected. N's owner deletion and namespace erasure call the revoke route before
     they delete an account row, and a server one release behind deletes the rows
     without asking the worker, which leaves the tokens in the worker's mount with no
     row to name them. So the `person_authorization` key is added to the routes file
     only once every server replica and every worker replica run a build with the revoke
     route; before a server rollback the key is removed and the operator deletes the
     token records under the worker's mount path, and people connect again after it. An
     erasure ledger row an older build resumes lacks the `worker_credentials.revoke`
     step name and runs the rest as before. N's finish commits the account's row,
     inactive with the deadline of its link in the nullable column `link_until`
     (Postgres migration `032_mcp_worker_account_link.sql`), before it sends the worker
     the code, and N's `worker_account_link_sweep` worker undoes a row past its
     deadline. A build that serves the two routes without the column writes no such row
     in its finishes and runs no such worker. It reads one as a disconnected account:
     it lists it, and its disconnect or erasure asks the worker to delete the
     connection's token. It never activates one: its enrollment needs a newer
     generation, and the column's `CHECK` refuses an active row whose deadline is set.
     After a rollback to such a build the rows already written stay disconnected
     accounts: a disconnect has the worker delete the token, and an erasure deletes the
     row too.
     `tests/unit/test_mcp_worker_route_config.py`,
     `tests/unit/test_pg_mcp_worker_enrollment.py`,
     `tests/integration/test_mcp_worker_pg_fence.py`,
     `tests/integration/test_worker_authorize_routes.py`,
     `tests/integration/test_worker_disconnect.py` and
     `tests/integration/test_mcp_worker_pg_erasure.py` check the server's half,
     `source_worker/tests/test_profile_authorization.py` and
     `source_worker/tests/test_authorization.py` the worker's, and the mixed-version
     gate does not check this rule.

171. **Each org's use is metered in `loom.usage_meter`** (migration 172, a new table, fed
     by the ledger's and the cost accumulator's hooks): N-1 meters nothing, so while
     both serve, the requests and the model spend that N-1 replicas serve are in no
     meter row. A day is fully metered only when every process that served that day
     ran migration 172 or later, which billing checks by reading every row of
     `loom.instances` hourly ([billing](../operations/billing.md#rolling-upgrades)).
     N-1 never reads the table, and its rows are counts with no content. A rollback
     leaves the table and its rows; nothing writes to it until N serves again, and the
     meter's metrics and alerts go silent with N's processes. No gate holds the rollout.
     `tests/unit/test_usage_meter.py` checks N's side, and the mixed-version gate does
     not check this rule.

172. **A request for the curator's opinions** (no migration): N's curator worker serves
     a request for a model's opinion on chosen proposals from a row of `loom.agent_runs`
     under an id range of its own, `curq-` and the second it was filed, at the version
     floor of a pass row
     ([a request for opinions](curator.md#a-request-for-opinions)). A replica of N-1
     never reads the range as a pass: its pass statement ends at the `cur-` prefix, so
     the row moves no cadence and N-1 runs no pass for it. While N-1 holds the worker
     lease the request stays queued, no model is called for it, and `curator.status` on
     N reads `expired` once it is 20 minutes old. N-1's `run.list` and `run.get` serve
     the row as a run of `loom-curator`, with proposal ids, keyed hash prefixes, codes
     and counts and no key or text; N leaves it out of both. A run a caller opens under
     such an id on N-1 is written below the version floor and is never read as a
     request. N-1's `curator.status` answers no `opinions.request`, which a client of N
     reads as no request. N-1 reads no request row for opinions either: its
     `curator.status` serves none that a request stored, and a pass it runs asks about
     such a proposal again and stores its own opinion, at most 20 calls a pass under the
     namespace's cost cap. A replica of N-1 answers `curator.opinions_request`, the
     operation that files a request, as an unknown operation and queues nothing. No
     gate holds the rollout. A rollback needs no step: the rows
     stay in the ledger as runs, and no build reads them as passes.
     `tests/unit/test_curator_worker.py` and `tests/unit/test_pass_run_id.py` check N's
     side, and the mixed-version gate does not check this rule.

173. **The memory vector index** (`loom.memory_vectors` and `loom.memory_vector_state`,
     migration `174_memory_vectors.sql`, the worker `memory_vector_index` and the live
     settings `memory_vector_index_max_namespaces_per_org` and
     `memory_vector_index_min_rows`): N-1 reads and writes neither table. A `method` row
     that says `hnsw` is the stored value N-1 cannot honour: it writes search documents
     with no index row, erases without the partition drop and redacts without the purge
     request. So the selection writes no `method` row while a process below the
     migration is live in any deployment on the store, and a fleet it cannot read stops
     it too: no index is chosen while N-1 serves. An index chosen before an N-1 process
     appears is not verified while that process is live; once it is gone the index is
     built again from an empty partition
     ([the memory vector index](clickhouse.md#the-memory-vector-index)). No search
     reads the index in this build, and the cap's default, `0`, writes no row. Before a
     rollback, set `memory_vector_index_max_namespaces_per_org` to `0` and wait for
     `loom.memory_vectors` to hold no row ([rollback](../operations/upgrades.md#rollback)):
     N-1's erasure does not reach that table. `tests/unit/test_memory_vector_selection.py`
     checks the fleet gate and that it writes nothing, and the mixed-version gate does
     not check this rule.

174. **A worker source's selection is replaced, and the source is paused and refreshed**
     (no migration): N's `knowledge.source.worker_preview` and
     `knowledge.source.worker_register` take `replaces` and write the new selection as
     the next version of the held row, with its selection generation advanced. A replica
     older than N ignores `replaces` and checks the name as a new source's, so it answers
     `name_taken`. A preview and a registration answered by different builds therefore
     answer `stale` or `name_taken` and never write: the evidence binds the held source
     ID and the next generation, which an older registration compares with a new ID's
     first generation. A new registration's fingerprint is the same on both builds, since
     the registration it hashes already carried `paused: false`. An older replica that
     runs the sync worker takes turns over a replaced selection as over any registration:
     it reads the added resources and keeps the kept ones, and it does not retire a copy
     outside the selection, so that copy stays stored and served to its owner until a
     turn of N sweeps it; an older turn keeps the mirror state's `worker_selection_swept`
     as it found it. An older replica honours a registration's `paused` flag (it takes no
     turn and serves no copy) and has no operation that writes it, and its turn clears a
     refresh request without reading every selected resource once. `worker.source_id`
     and `worker.team_access` are absent from an older replica's list and inspect
     answers, which a client reads as a server that does not replace selections. Nothing
     runs after the rollout, and a rollback needs no step: an older build reads a
     replaced row as a registration of that selection.
     `tests/unit/test_mcp_worker_setup_register.py` pins a new registration's
     fingerprint, and the mixed-version gate does not check this rule.

175. **The cursor of `memory.proposals`** (no migration): N answers `next_cursor` on a
     listing that leaves proposals and reads the page after it when the value comes back
     as `cursor`. N-1 does not know the field: it names `cursor` in `ignored_args`,
     answers its first page again and carries no `next_cursor`. So while both builds
     serve, a client that pages can get a first page for a cursor. Every client that
     sent a cursor and finds it in `ignored_args` appends nothing of that answer and
     stops: `loom proposals list` prints nothing of it, says after how many proposals the
     list is cut and exits 1, and the dashboard's **Load more** leaves with a line that
     says more proposals wait. A first page is asked with no `cursor` field, so N-1 names
     nothing for it. Within one second N lists by id in the direction of `order` and N-1
     by last write, so two pages read from the two builds can order the proposals of one
     second differently; a cursor is only ever read by N. The cursor is computed for each
     answer and stored nowhere, so nothing runs after the rollout and a rollback needs no
     step; a cursor issued before a rollback is ignored by N-1 like any other.
     `tests/unit/test_cli_proposals.py`, `tests/unit/test_proposals_listing.py` and
     `frontend/src/views/admin/Proposals.test.tsx` check both sides, and the
     mixed-version gate does not check this rule.

176. **A delegated token's standing in `namespace.browse`** (no migration): for a token
     with a `creator` claim, N's browse lists the token's own grant or request as
     `my_status` and the role its gate admits as `my_role` (`authz.delegated_role`), and
     with `include_closed` also lists a closed namespace where only the token's own row
     is, as `code.repos` does under rule 169. N-1 lists the creator's standing and role
     and lists a closed namespace by the creator's rows alone. N's browse shows a guide
     summary on a private repository only where it lists a role; N-1 shows one where the
     creator is a member. N's `tracker.source.list` also lists no `held_role` for such a
     token on a restricted namespace while `LOOM_RESTRICTED_SERVE=false`, where N-1 lists
     one. A client that reads a replica of each build sees one or the other until its
     next read; the server checks every join, leave and read on both builds, and no gate
     holds the rollout. `tests/unit/test_join_policy.py` and
     `tests/unit/test_delegated_role.py` check N's side, and the mixed-version gate does
     not check this rule.

177. **A local embedder saved from the dashboard** (no migration): N saves a model
     configuration whose embedding provider is `local` (Admin › Models,
     `POST /v1/admin/models`) and reads one back. A previous build whose
     `EmbeddingSetup` does not take `local` cannot open that sealed configuration. Such
     a process refuses to start, with an error that names the signing secret although
     the secret is fine. One already running logs a refresh failure every few seconds,
     keeps its earlier model settings and stops acknowledging model changes. While a
     rebuild to the local model is pending it can take `configuration_lock` and mark the
     switch failed; with no stored vectors the save applies at once, and such a process,
     whose admission no pending change closed, keeps embedding writes with its earlier
     model beside N's local ones. This departs from rule 3: N writes the value its own release first
     reads. Only a deployment that saves a local embedder from the dashboard is exposed;
     one chosen with `LOOM_EMBEDDING_MODEL` writes no saved configuration. No code gate
     holds the save: step 8 of the [upgrade procedure](../operations/upgrades.md#upgrade-procedure)
     saves a local embedder only once every replica runs N, and the
     [rollback](../operations/upgrades.md#rollback) resets the model settings to the
     environment first. `tests/unit/test_provider_activation.py` checks N's save, and
     the mixed-version gate does not check this rule.

178. **A delegated token's first admin grant and join offer** (no migration): a namespace
     a delegated token creates (`code.repo.add`, `code.repo.add_branch`,
     `tracker.source.add`, `namespace.register`, a snapshot restore) gets its first admin
     grant for the token's creator on N and for the token's own subject on N-1; a
     collection's stays the token's on both. Both are ordinary grant rows that either build
     reads; the one N-1 writes admits the token nowhere but a restricted namespace, as
     before, and the creator joins or an admin grants them. Taking back a soft-deleted
     name follows the grant: N-1 accepts the token's own admin grant and N the gate's
     ADMIN check, which reads its creator's, so until the rollout ends one replica can
     register the name again where the other refuses it as taken. N's Repositories page
     offers a delegated token no join or request off a restricted namespace where it
     cannot read, reading `delegated` from whoami, which both builds answer. Nothing runs
     after the rollout and a rollback needs no step. `tests/unit/test_admin_grantee.py`,
     `tests/unit/test_namespace_claimable.py` and the dashboard's `repositoryCard`,
     `trackerSources` and `RepositoryCard` tests check N's side, and the mixed-version
     gate does not check this rule.

179. **Under the Postgres memory authority, TTLs read the retention stamps** (migration
     176: the restamp columns of `loom.retention_restamps`, `retention_lengthened_at` on
     `loom.namespaces` and `loom.org_retention`, `loom.retention_backfills` and
     `loom.retention_tables`): a ClickHouse-only deployment keeps TTLs that name each
     namespace, and its new workers do nothing. Under the Postgres authority N's
     `retention_backfill` and `retention_restamp` workers and N's `org.set_retention` wait
     until no live process runs a schema below migration 176 (`instances.read_below`),
     and N counts a backfill walk only if it started after the last heartbeat of every
     N-1 process (`retention_state.walks_trusted_after`), known however long ago it
     stopped (`instances._prune` keeps the newest row of each schema version): an N-1
     process that joins after a table switched (a rollback, a pod restarted on the old
     image) sends every table back to the clause that names each namespace at N's next
     reconcile pass, and the backfill walks every stamp again once it is gone,
     whichever build held the lease. So nothing reads a stamp N-1 could have written: an
     N-1 writer stamps without the send deadline the restamp's delay counts on, and N-1's
     `namespace.register` writes `retention_lengthened_at` back to 0, so no hold list
     names a lengthening it made. The backfill trusts no stamp N-1 wrote: it sets every
     row's stamps to its namespace's and org's current values. N-1 serving beside an N
     process that already waits writes the directory rows N's reads expect, since each
     new column defaults to 0. N's clause that names each namespace applies each
     namespace's current value at once and names each org default after them, so the
     rows of an org's namespaces keep the org's days while the walk runs. Only while an
     N-1 process holds the lease does its clause leave the org defaults out, and those
     rows follow the table default. Before a rollback, set `retention_days` on those
     namespaces where the table default is shorter than the org's.
     `tests/unit/test_retention_fixed_clause.py`, `tests/unit/test_retention_restamp.py`,
     `tests/integration/test_retention_restamp.py` and `tests/integration/test_instances.py`
     check N's side, and the mixed-version gate does not check this rule.

180. **The record time on a receipt, and the text a run was served** (`as_of_ns` on
     `loom.read_receipts`, `UInt64 DEFAULT 0`, and the indexes `request_id_bloom_idx`
     and `ts_minmax_idx`;
     the projection `by_key` on `loom.memory_versions`; `include_content`, `keys` and
     `request_id` on `run.reliance`; `served_key` on `run.list`). N-1 inserts a receipt
     without the column, so a read about a past time it serves leaves an unmarked
     receipt and `past_time` reads false for it. N-1 ignores `include_content` and
     `keys`, names them in `ignored_args` and answers with no `coverage`; it refuses
     `request_id` without `run_id` with 422; and it ignores `served_key`, answering the
     unfiltered page. The Python client, `loom history run` and the dashboard treat an
     answer without `coverage` as not answered when they sent one of those fields; a
     caller of another client checks `coverage` itself
     ([read receipts](read-receipts.md#what-the-run-was-served-as-it-was-then)). The
     indexes are added without a mutation, so no part of `loom.read_receipts` is
     rewritten during the roll. Migration `180_memory_versions_by_key.sql` gives
     `loom.memory_versions` a ClickHouse projection, `by_key`, that holds the key
     columns of each part sorted by the key, and the two table settings a projection
     needs there, `deduplicate_merge_projection_mode` and
     `lightweight_mutation_projection_mode`, both `rebuild`. It adds no column and no
     statement to a write. N-1 inserts into and deletes from the table with the
     statements it has: ClickHouse writes the projection with every part, whichever
     build inserts, and rebuilds it in the parts a merge or an erasure rewrites.
     `MATERIALIZE PROJECTION` is a mutation: ClickHouse writes the sorted key columns
     into each stored part in the background, in a time that grows with the table's
     rows. Both builds read and write the table meanwhile, a part that does not hold
     the projection yet is read through the key's skip index, and the migration waits
     for the mutation as rule 124 says. The projection names the identities that hold
     a key and serves no version, so what a part holds of it changes the rows a read
     of a run's text reads and never its answer. From the migration on, ClickHouse
     checks the row ceiling of a caller-shaped read of `loom.memory_versions` as the
     read starts, not while it plans the statement: both builds answer a scope past
     the ceiling with the same 422, after the statement read its first block. No gate
     holds the rollout; after a rollback the column stays and reads as 0, and the
     projection and the settings stay. `tests/integration/test_run_as_served.py`
     checks that a row inserted without the column reads as a current read, and the
     mixed-version gate does not check this rule.
181. **The receipt of a document passage a packed answer shows** (rows of
     `loom.read_receipts`, no migration, no column): N writes one receipt for each
     document passage that a `context.pack` or a `memory.stack` prints and for each
     passage of the block a `memory.ask` or a `memory.brief` gave the model
     ([read receipts](read-receipts.md#documents)). N-1 writes the memory rows of those
     four answers and no passage receipt, so a run it served lists no document from
     them, and nothing is written for those reads later. While both serve, such a
     passage has a receipt or none by the replica that answered, and a missing receipt
     means "not recorded". Both builds read and erase the rows: a passage row has the
     columns of any receipt N writes, and N-1 names none it does not know (rule 180). No
     gate holds the rollout and a rollback has nothing to undo.
     `tests/unit/test_read_receipts.py` and
     `tests/integration/test_read_receipts_passages.py` check N's side, and the
     mixed-version gate checks both (`passage_receipts_across`).

182. **Taking back a soft-deleted name asks the gate** (no migration): N decides whether
     `code.repo.add`, `code.repo.add_branch` or `tracker.source.add` may register a
     soft-deleted namespace again with the gate's ADMIN check for every signed-in
     caller, as `namespace.register` does; N-1 reads the caller's raw grant there for any
     caller but a delegated token. Until the rollout ends the two answer apart both ways:
     an N-1 replica takes a restricted name back for a token that does not name it, or a
     name for a scoped token whose own role there is below admin, which an N replica
     refuses as taken; an N replica takes a name back for a caller the gate admits
     without a grant there (an admin claim covering it, platform reach, a service
     account through its creator), which an N-1 replica refuses as taken. Nothing is
     written differently and a rollback needs no step. `tests/unit/test_namespace_claimable.py` checks N's side,
     and the mixed-version gate does not check this rule.
183. **Discarding a failed model change** (no migration): N rewrites a failed
     transition's own `provider_configuration` row as `active` or `environment`, values
     every build reads, with its parent's settings. An N-1 process holding admission for
     that transition reopens through its own matching-commit check at its next refresh,
     with no restart, and its coordinator never runs a failed row. The route
     (`POST /v1/admin/models/discard`) is not found on an N-1 replica: discard from an N
     replica. A failed transition still holds N's boot fence and `loom migrate`: discard
     it on a build that has Discard, or retry it to the end on N-1, before the upgrade.
     One that failed before publication may instead be passed by N's
     `loom migrate --discard-failed-model-change`, which applies N's files and then
     discards it under one provider configuration lock, so N's code writes the row on
     N's schema and no retry runs between the two.
     `tests/unit/test_provider_runtime.py` and `tests/unit/test_provider_discard.py`
     check N's side, and the mixed-version gate does not check this rule.

184. **A SQL user whose grant names its views** (migration `183_sql_runs_view.sql`, the
     view `loom.sql_v1_runs`; the settings profile `loom_sql_surface_views`). N's
     `loom sql-access grant` puts its user on the profile `loom_sql_surface_views` alone
     and gives it `SELECT` on exactly the views its grant names. N-1 tells a SQL user of
     the surface by the profile `loom_sql_surface` and gives every user it grants the five
     views it knows, so it must not manage a user N granted: it finds no such profile on
     that user, its `grant` refuses the name as a ClickHouse user that is not a SQL user
     of the surface, and its `revoke` takes the user's scope rows away and leaves the
     user to be dropped by hand. Manage a user N granted from N. A user N-1 created
     keeps the first profile and its five views until N grants it; N recognises both
     profiles. N's `grant` creates and alters both profiles with the same settings, and
     N-1's alters only the first, so a changed read cap reaches the second profile at
     the next `grant` run from N. The migration creates the view before either build
     serves, and N-1 never names it: no N-1 user holds `SELECT` on it. The view stores
     nothing, so a rollback leaves nothing to remove; a user N granted the runs view
     keeps reading it until N revokes it.
     `tests/integration/test_sql_surface_live_ch.py` runs N-1's recognition statement
     against a user N created and against one N-1 created that N then granted, and the
     mixed-version gate does not check this rule.

185. **Hint rows for unmarked long literals** (Postgres migration
     `031_memory_refusals_unmarked.sql`, rows of kind `unmarked` in
     `loom.memory_refusals`): the migration writes a hint beside every stored literal
     longer than eight tokens that has no `anchored` mark, before N serves, and N's
     writer adds one for each such literal it inserts. N-1 (v1.4.2) records every long
     literal with its mark and writes the table only through that path, so no row it
     stores needs a hint, and every N-1 statement on the table names the kinds it reads,
     so it never reads a hint. v1.4.1 and older store long literals without a mark, and
     the migration does not run again: an upgrade starts from v1.4.2 or later and never
     rolls back past it ([upgrades](../operations/upgrades.md), step 22). An instance
     export leaves hints out, and N's import writes them for what it stores.
     `tests/integration/test_pg_refusal_hints.py` checks N's side, and the
     mixed-version gate does not check this rule.

186. **Every word and an exact string on a search** (`match` and `contains` on
     `knowledge.search`; no migration): N keeps the chunks that hold every word of the
     query (`match: "all"`) or the string of `contains`, and refuses a `match: "all"`
     query of more than 32 words with 422 `TOO_MANY_TOKENS`. N-1 does not know the
     fields: it answers as it does without them and names each in `ignored_args`, so a
     page from an N-1 replica is not filtered and N-1 refuses no query for its length.
     Sent `order: "recent"` with `contains` and a query that holds no word, a build that
     orders by date and does not read `contains` refuses the call with 422
     `ORDER_RECENT_NEEDS_A_WORD`. A client that filters during a rollout reads
     `ignored_args` on each answer and sends the call again until no answer names the
     fields; the Python client's `search` and `search_page` raise on such an answer. A
     cursor's digest holds each of the two fields the request sets, so a build that
     reads cursors and not these fields refuses with `CURSOR_FILTERS_CHANGED` the cursor
     N issued for such a request, and N refuses that build's; a request that sets
     neither pages across both. The change adds no column, no gate holds the rollout,
     and after a rollback N-1 ignores the fields again.
     `tests/unit/test_search_match_contains.py` and
     `tests/unit/test_sdk_knowledge_date_filters.py` check N's side; the mixed-version
     gate does not check this rule.

187. **Captured provenance and the captured conflict policy** (migration 186:
     `capture_origin` and `capture_sha256` on `loom.memory` and `loom.memory_versions`,
     `captured_conflict_policy` and `captured_conflict_confidence` on `loom.namespaces`;
     `capture_origin` on `me.service_accounts.create`; the op `conflicts.bulk_accept`).
     N stamps a version with the integration a service-account token's signed
     `capture_origin` claim names and with the content hash that origin holds for, and a
     read takes the origin only while `capture_sha256` equals the row's `content_sha256`
     (`rows.CAPTURE_ORIGIN_SQL`). N-1 ignores the claim and writes as the token's roles
     allow. Its touch, status change or tombstone keeps both columns (rule 2) and the
     value they hold for; its revision carries them onto a new `content_sha256`, so N
     reads that version as caller-written. The captured policy only adds retirements:
     under `resolver_update`, N's resolver also retires the older of two captured rows of
     one agent and user that it judged an update at the configured confidence, where the
     general policy would flag it or leave it. N-1 settles every pair by the general
     policy alone, so while both serve the general policy's action is the same on each,
     and only that extra retirement depends on the replica that judged the pair. N-1's
     `namespace.register` writes the row without the two settings, which then read back
     as `manual_review` and 0.98: re-set them once the rollout ends, and after a rollback.
     N keeps a deferred `memory.set_from_messages` request's origin in its queue payload;
     an N-1 worker that replays the request ignores the key, so its rows are
     caller-written. A snapshot, a restore, an instance import and a copy into another
     namespace carry no provenance. N-1 does not serve `conflicts.bulk_accept`; a Review
     queue request that reaches it fails as an unknown op and changes nothing. No gate
     holds the rollout. `tests/unit/test_provenance.py`,
     `tests/unit/test_conflict_resolver.py` and
     `tests/integration/test_conflict_resolver_ch.py` check N's side, and the
     mixed-version gate does not check this rule.

188. **A skill draft built from memories** (`from_memories`, `name` and `description`
     on `skill.check`, and `draft` and `evidence` on its answer; no migration, nothing
     stored): N-1 reads none of the three fields. `skill.check` changes no state, so
     N-1 serves the call as a check of the files sent, which are none, names the three
     fields in `ignored_args` and answers no `draft`. `loom skill save --from-memory`
     reads `ignored_args` before anything else of the answer: it prints "this server
     does not render drafts yet", exits 2 and sends no save, so the check of an empty
     folder is never saved as a draft. A caller of the op does the same check. A draft
     N built is saved by `skill.save` as any folder is, and rule 157 covers its
     evidence. A rollback needs no step.
     `tests/unit/test_sdk_skill_from_memory.py` checks the command against an answer
     that names the field, and the mixed-version gate does not check this rule.

189. **The name-in-use lookup reads one tenant's rows** (migration
     `187_name_lookup_projections.sql`: the projections `by_namespace` on
     `loom.sso_links` and `loom.sql_access` and `by_scope` on `loom.erasure_requests`).
     Each table gets the two settings a projection needs,
     `deduplicate_merge_projection_mode` and `lightweight_mutation_projection_mode`,
     both `rebuild`, and a copy of its parts' key columns sorted by the name. It adds no
     column and no statement to a write: ClickHouse writes the projection with every
     part, whichever build inserts. N's lookup lists the name's keys from the
     projection, then reads those keys through the table's own key; N-1's reads the
     whole table. Both answer alike. `MATERIALIZE PROJECTION` is a mutation that writes
     the sorted copy into each stored part in the background, and the migration waits
     for it as rule 124 says. A part that does not hold the projection yet is read in
     the table's order, so it changes the rows a lookup reads and never its answer.
     After a rollback the projections and the settings stay and N-1 keeps writing
     through them. No gate holds the rollout. `tests/unit/test_signup_name_in_use.py`
     and `tests/integration/test_name_in_use_scale.py` check N's side.

190. **A document source's exclusion list** (no migration; a row of
     `loom.code_index_state` keyed `knowledge_source_exclusions:<source name>`): N-1
     does not read the row. An excluded document a worker uploads through an N-1
     replica is stored, and the next `knowledge.source.worker.claim` an N replica
     answers retires that copy before the turn starts. A claim an N-1 replica answers
     carries no `excluded`, so the worker skips nothing in that turn and each upload is
     answered by the replica it reaches; a worker one release behind ignores the field
     and uploads. An N-1 sync worker stores a listed document of a source it reads
     itself, and N's turns leave that copy: `knowledge.source.exclude` with the address
     in `add` retires it. An N-1 replica that removes a
     source leaves its row, which names the removed source's id and is read by no later
     source of the name. `knowledge.source.exclude` is not found on an N-1 replica: call
     it on an N replica. A `remove` made while a turn that a request started runs is
     kept in the source's sync state as `full_again`, which the turn's last commit on an
     N replica writes as a full sync request. An N-1 replica that answers that commit
     leaves the key and writes no request, so the document returns with the source's
     next full turn, and the key becomes a full request at the end of the next turn a
     request starts. `tests/unit/test_source_exclusions.py` checks N's side, and the
     mixed-version gate does not check this rule
     ([a source's exclusion list](document-sources.md#a-sources-exclusion-list)).

191. **A namespace's review rule** (migration `188_namespace_review_policy.sql`, the
     column `loom.namespaces.review_policy`). N refuses new shared memory from a writer
     who is not a person in a namespace whose rule is on. N-1 ignores the column and
     stores such a write, so `namespace.register` turns the rule on only once every live
     replica runs the migration (`machines.fleet_at`, 503 `OVERLOADED` with
     `retry_after_s: 30` until then, and when the fleet cannot be read). N-1's
     `namespace.register` rewrites the row without the column, which then reads as off.
     Before starting a replica of the previous build, list the namespaces with the rule
     on and either turn the rule off or keep that replica out of service; after a
     rollback, set the rule again. The statement that lists them:
     `SELECT namespace FROM loom.namespaces FINAL WHERE org = {org:String} AND review_policy != ''`.
     The fleet gate protects the roll forward only. `tests/integration/test_review_policy.py` writes a row without the
     column and reads it as off, and the mixed-version gate does not check this rule.

192. **A suite's document selection** (migration `189_knowledge_suite_documents.sql`,
     the columns `source_uris`, `source_uri_prefixes` and `documents_stated` of
     `loom.knowledge_suites`, and `target_kind` of `loom.knowledge_suite_results`). N
     stores the document addresses a suite covers on a revision that states them
     (`documents_stated = 1`) and reads the selection as
     `argMaxIf((source_uris, source_uri_prefixes), revision, documents_stated >= 0)`.
     N-1 neither reads nor names the columns: a revision it publishes holds their
     defaults (`documents_stated = -1`), so every read on N keeps the selection of the
     newest revision that states one, and a publish through N-1 drops no document. N-1
     ignores `source_uris` and `source_uri_prefixes` in a request and names them in
     `ignored_args`, which a client reads as its signal that the selection was not
     taken. So `knowledge.suites.publish` with an entry in either list answers 503
     `OVERLOADED` with `retry_after_s: 30` until every live replica of every deployment
     on the store runs the migration (`DOCUMENTS_MIGRATION`, `machines.fleet_at`), and
     while the fleet cannot be read. A publish that omits both fields, or sends both
     empty, is not held by this gate. After a rollback N-1 serves no document selection
     and reads a suite of documents only as covering nothing; the stored selection
     applies again once N serves. N stores a result set about a document with the
     document's address in `memory_key` and `target_kind = 'document'`, names
     `target_kind` on every insert, and filters both reads of the table on it. N-1
     names its own columns when it inserts a set, so every set it stores holds the
     default `'memory'`, and it requires `memory_key`: `knowledge.suites.submit_results`
     and `knowledge.suites.results` with `source_uri` alone answer 422 there. So
     `knowledge.suites.submit_results` with `source_uri` answers 503 `OVERLOADED` with
     `retry_after_s: 30` on the same gate (`DOCUMENTS_MIGRATION`) and while the fleet
     cannot be read; a set about a memory key waits only on rule 91's gate, and
     `knowledge.suites.results` is not held. After a rollback N-1 reads a document's
     sets only when asked for a memory key whose text equals the address, since its
     reads do not filter on the kind. `tests/unit/test_knowledge_suites.py` checks the
     publish gate, the constant against the migration's file name and the read of a row
     N-1 wrote, `tests/unit/test_suite_results.py` the gate of a document's result set
     and the kind each read names, and the mixed-version gate does not check this rule
     ([regression suites](regression-suites.md#rolling-upgrades)).

193. **A held retirement of an assigned source** (setting
     `knowledge_source_absent_share_max`, no migration; keys of the source's sync
     state): the server is upgraded before the worker. N applies none of a turn's
     `absent` observations once the turn's absent total is over the share of the
     source's copies, answers the total as `absent_held` and keeps it in the sync state.
     A commit an N-1 replica answers retires every copy it names: it ignores
     `counts.absent` and answers no `absent_held`, which a worker reads as nothing held,
     so the share holds only once every replica runs N. N-1 ignores `accept_absent` on
     `knowledge.source.sync_now`, names it in `ignored_args` and takes the request as
     one without the field: a full one only when `full` is sent with it, and none when
     a request already waits. `loom knowledge source sync-now --accept-absent` sends
     `full` too and prints that the field was not read. The acceptance is read only as
     the stamp of the request that wrote
     it, so one an N-1 replica leaves in the state row when it ends that request
     accepts nothing later. The observations a turn carried are counted under the
     turn's id, so a commit of a later turn that N-1 records leaves no count N reads
     for that turn. A worker of N-1 declares no `counts.absent` and reads no
     `absent_held`: N applies its `absent` observations until they pass the share and
     none after. N-1 keeps the added state keys and never reads them, so a rollback
     needs no data change and retires every absent copy again. No gate holds the
     rollout. `tests/unit/test_absent_share_guard.py` and
     `source_worker/tests/test_sync_engine.py` check N's side, and the mixed-version
     gate does not check this rule
     ([document sources](document-sources.md#rolling-upgrades)).

194. **A name taken back registers again** (no migration): N's `code.repo.add`,
     `code.repo.add_branch` and `tracker.source.add` write a soft-deleted namespace of
     their own kind they take back as a first directory row, before the entry or source,
     and write the soft-deleted row back when the add fails after it. The first row is
     live, built from the add, with the retention, review rule, cost caps and capture
     choice it had, and never versioned behind the soft-deleted row. A restricted name
     stays restricted with a `closed` rule it had: N writes the repository's entry
     restricted and refuses a tracker source a standard namespace there, where N-1 writes
     both as asked. N refuses a soft-deleted namespace of another kind as in use
     (`REPO_EXISTS`, `NAMESPACE_TAKEN`), which N-1 takes back, so during the rollout such
     an add succeeds on an N-1 replica and is refused on an N one. N-1 leaves the row
     soft-deleted, so a name taken back on an N-1 replica stays out of `namespace.browse`
     and `namespace.list`, and a restricted one out of every sign-in's claim but its
     admins' (rule 209), and no pass
     of either build brings it back later. After the rollout or a rollback its admin
     registers it with `namespace.register` and `active: true`. A restricted name an N-1
     replica took back as standard then keeps a standard entry or source under its
     restricted row: the gate still treats it as restricted, and the tracker source
     reads public rows only. `tests/unit/test_take_back_registers_again.py` checks N's
     side, and the mixed-version gate does not check this rule.

195. **A walk over pairs reads row links** (`loom.entity_edge_rows`, `loom.memory`; no
     migration): N's `facts.traverse` without `labeled` or `relations`, and its
     `facts.path` over pairs, follow a pair only while a live row links it at the value
     the row holds now, in a namespace a sweep of the `graph_relink` worker that keys
     links has gone past (rules 126 and 199). N-1 follows every open pair, so the two
     builds can answer one walk differently until N-1 stops serving. A pair an N-1
     revision leaves linked at the replaced value (rule 126) is not followed by N until
     the worker's next sweep links it at the current value. N finds the row of a link by
     the sort key the link carries (rule 199). The graph write marks N records for
     memory writes are rows N-1 already reads. N-1 records no mark for a memory write,
     so a walk N remembered can serve the
     pairs of a row N-1 retired with no graph insert, or leave out the pairs of an
     expired row N-1 made live again, until the walk's lifetime ends
     (`LOOM_MEMORY_FACTS_TRAVERSE_TTL_S`). After a rollback N-1 follows every open pair
     again. `tests/integration/test_graph_walk_support.py` checks N's side; the
     mixed-version gate does not check this rule.

196. **The revision a document review read** (migration
     `190_stewardship_target_revision.sql`, the column `target_revision` of
     `loom.stewardship_events`, default -1). N writes the document's revision on a
     document's `review` row, reads the column in both statements of the table and
     serves `rewritten_since_review` on an item and `target_revision` on a review. N-1
     names the column in no insert and no read: a review it records holds -1, which N
     reads as no stored revision, so that review never carries the flag and the item
     reads as it does on N-1. N-1 serves an item without the two fields, which a client
     reads as false and null. No write is held while the fleet is mixed, and a rollback
     needs no step: the reviews N recorded keep their revision and carry the flag again
     once N serves. The dashboard's Stewardship tab sends no `fields` on its list, so it
     names no field an older replica refuses. `tests/unit/test_stewardship_state.py`
     checks that a review without a stored revision is never flagged, and the
     mixed-version gate checks the read of a review stored without the column
     ([stewardship](stewardship.md#rolling-upgrades)).

197. **A definition's declared period and reason** (no migration; the `effective_from`,
     `effective_to` and `note` keys of a definition value's `applies_to`): nothing is
     gated. N-1 accepts only `team` and `product` in `applies_to`, so it reads a
     definition that declares a period or a note as declaring nothing, its team and
     product included. `memory.definitions.disputes` answered by an N-1 replica serves an
     empty `applies_to` and no `applies_to_invalid` for that claim and the dispute as
     `suspected`, and a search it answers marks the definition as disputed.
     `conflicts.resolve` with `decision: "confirm"` answered by an N-1 replica records a
     confirmation for two definitions whose periods share no day, which N refuses (422);
     N reads the pair as `alternatives` whatever was confirmed, and the record ends when
     either definition is edited or `conflicts.allowlist_remove` withdraws it. The
     dashboard dialog of N-1 saves `team` and `product` only, so a save made there drops
     the period and the note. A dialog of N fed by an N-1 replica's answer shows no scope
     for such a claim, and a save replaces the stored one. The keys are part of the
     stored value: a rollback changes no data, and N's reading applies again once N
     serves. `tests/unit/test_definition_disputes.py` checks N's reading, and the
     mixed-version gate does not check this rule
     ([definitions that differ](../concepts/identities-and-namespaces.md#definitions-that-differ)).
198. **An empty user or session is the default one** (no migration): N reads `user_id: ""`
     or `session_id: ""` as `'-'` on every op that writes or addresses a memory by the
     identity its request names: the ops built on the shared identity model (`memory.set`,
     `memory.get`, `memory.list`, `memory.delete`, `memory.restore`, `memory.touch` and
     `memory.history` among them), `memory.promote`, `memory.copy_to` for `from_user_id`
     and `from_session_id`, the `procedure.*` ops, `observe.record`,
     `observe.crystallize`, `memory.record.write`, `knowledge.reports.submit`,
     `knowledge.corrections.open` and the target of each plan item of
     `knowledge.corrections.close`. N-1 stores and addresses the empty string as sent on
     each of them; `decision.record`, `memory.verify` and `memory.outcome` read it as
     `'-'` on both builds. Until the rollout ends the two answer apart for a caller that
     sends `""`: a write through N-1 is stored under the empty string and a write through
     N under `'-'`, and each build looks under its own spelling. A row stored under the
     empty string stays as it is, and
     `SELECT org, namespace, agent, memory_key FROM loom.memory FINAL WHERE tombstoned_at IS NULL AND (user_id = '' OR session_id = '')`
     lists the live ones. For a request that names its agent and sends `""`, those ops on
     N do not address a row under an empty user. Under `agent: "*"`, the default
     `from_agent` of `memory.copy_to`, the ops that look a key up across the namespace
     (`memory.get`, `memory.bulk_get`, `memory.touch`, `memory.unpin` and
     `memory.copy_to`) reach such a row on both builds: N reads the key under any user and
     session, and N-1 does too except in `memory.bulk_get` and a `memory.touch` of several
     keys, which read it under the empty user as sent. `procedure.fork` reads its source
     under `agent: "*"` whatever its request names, and `procedure.locate` does under
     `agent: "*"`, its default over HTTP (MCP fills the client's agent into a call that
     names none, outside the assistant toolset), so both reach such a row on both builds.
     Under an empty session alone `memory.get`, `memory.delete` and `memory.unpin` still
     reach the row, since they look the key up under any agent and session of the same
     user, and so do `procedure.locate`, `procedure.record_run`, `procedure.evolve` and
     `procedure.revise`, which read their procedure through `memory.get`; an evolve or a
     revision writes the row it read, which stays under the empty session, and the other
     ops do not reach it. An observation stored under an empty user or session is not
     marked ready by an `observe.crystallize` that sends `""`; the extraction worker
     distills it only where a buffer threshold is set (`LOOM_OBSERVE_EXTRACT_BUFFER_CHARS`,
     off by default), once its session holds `LOOM_OBSERVE_EXTRACT_BUFFER_MIN_OBSERVATIONS`
     pending observations (8 by default) and their text reaches the threshold.
     `memory.search`, `memory.update`, `memory.amend` and the ops addressed by id address
     such a row on both builds, and `memory.changes` and `memory.clear` match a `user_id`
     as sent on both, so an empty one there names the rows stored under the empty string. A
     correction plan N-1 stored with `""` in a target keeps it. N serves the item with
     `readers: user` and publishes it only when it is a `procedure` item whose row is
     stored under an empty session alone. An `add` item, and an item that changes a
     row stored under an empty user, make an accept through N store the plan `stale`
     (`target_changed`, or `target_not_found` for a `procedure` item), since the item was
     checked as one user's row and N would write it under `'-'`. N finds a row stored
     under an empty session alone. A `revise` item of it is not published either: its
     write, which looks under `'-'`, fails and is recorded `refused`
     (`PRECONDITION_FAILED`). A `procedure` item is published: its revision writes the row
     it read, which stays under the empty session.
     The same `close` sent again through N answers 409 `state` where its request sent the
     `""`, in an `add` or a `procedure` target; a plan whose every `""` came from a row a
     `revise` names is answered as stored. The next attempt is checked under `'-'`, so a
     `revise` of a row stored under the empty string is refused at its `close`
     (`PRECONDITION_FAILED`).
     After a rollback N-1 addresses the empty string again, and a row N stored for such a
     request is read by a request that leaves the field out.
     `tests/unit/test_update_identity_sentinels.py`, `tests/unit/test_correction_plan.py`
     and `tests/unit/test_procedure_found_identity.py` check N's side,
     `tests/integration/test_identity_sentinels.py` checks the rows stored under the empty
     string, and the mixed-version gate does not check this rule.
199. **A row link names its row's key** (migration `191_graph_link_row_key.sql`, the
     columns `agent`, `session_id` and `memory_key` of `loom.entity_edge_rows` and
     `loom.entity_triple_rows`, default ''). N writes the sort key of a link's memory
     row on every link. Its walk over pairs (rule 195) reads the links of the pairs it
     reached through the `by_fact` projection (rule 124), then the rows those links name
     from `loom.memory` by that key. The columns are added as metadata: no part is
     rewritten, and the projection, which selects every column, serves them from the
     parts written before the migration and after it. No migration materializes a
     column or a projection on these tables, which would leave the projection of the
     older parts without the columns. N-1 names its columns on each insert and leaves
     the three out, so a link it writes, like a link stored before the migration, reads
     with an empty key. A link with an empty key names no row and supports no pair. The
     first two legs of the `graph_relink` worker read each link table a slice of 20,000
     stored links at a time and write each link whose newest copy has no key again with
     its row's key. Both tables are ReplacingMergeTree with no version column and the
     key is outside their sort key, so the keyed copy replaces the stored one at a
     merge. A link whose row is gone or is stored under another user, and a pair link
     of a `high` row to a pair the row does not name, is left without a key, and the
     worker logs how many a pass left. The worker's cursor carries an eighth element,
     the sweeps finished since sweeps key links. N-1 runs the worker too: it resumes
     from the first seven elements of N's cursor and stores a cursor without the
     eighth, which N reads as the start of a sweep that has keyed nothing, so N sweeps
     every namespace for its keys once it holds the worker lease. A namespace reads by
     rule 195 once such a sweep has gone past it; until then N follows every open pair
     there, also where rule 195 applied before the upgrade. An N-1 whose own sweep had
     passed the namespace keeps testing support by its own reads, so the two builds can
     answer one walk differently until N's sweep passes it. N reads the furthest of the
     worker's eight newest status rows, so a row a cancelled pass wrote late moves no
     namespace back. A link N-1 writes again while both builds serve is stored without a
     key beside the keyed copy: the link supports its pair while a stored copy carries
     the key, and supports nothing from the merge that keeps the copy without one until
     the worker's next sweep keys it. A sweep begins `LOOM_GRAPH_RELINK_INTERVAL_S`
     seconds (default 3600) after the one before it ended; set it to 60 while both
     builds serve. After a rollback N-1 names no key column in a read or an insert: the
     columns stay, the links keep their keys, and N-1 opens its gate from the first
     seven elements of the cursor and tests support by its own reads.
     `tests/integration/test_graph_link_projection.py` checks that the key is read
     through the projection from a part written before the migration, with the key and
     without it, also after a merge and after a delete;
     `tests/integration/test_graph_relink.py` checks what the worker keys and leaves;
     the mixed-version gate checks that a link either build writes is in the projection
     with an empty key or its row's key.

200. **An object value's strings are served as written** (no migration; the two date
     inference settings of the ClickHouse client and the read of an object from its
     stored text): nothing is gated. N-1 sends its statements with ClickHouse's date
     inference on, so the `value_json` column of a row it writes holds a string that
     reads as a date or a time as a `Date` or a `DateTime`, and N-1 serves an object
     from that column: `2024-1-1` as `2024-01-01`, `2025-02-30` as `2025-03-02`. N
     stores such a string as a string and serves an object from the row's stored text,
     so N serves as written a row whose text holds the value as written, whichever build
     stored it, and N-1 serves as written a row whose value N stored. A version written
     without a new value (a lock, a verification, a touch, a delete, a restore) copies
     the column's rendering into its column. Into its text N copies the row's text byte
     for byte, and N-1 copies the value it serves: the object as ClickHouse renders it,
     compact, with its keys in order, a whole float as an integer and no null member.
     One that N writes over a row N-1 stored keeps the text, so N serves the row as
     written, and N-1 and the reads of the column keep ClickHouse's spelling for it until
     `memory.set` stores its value again. One that N-1 writes parses the column with the
     inference on again, so N-1 serves the row in ClickHouse's spelling from then on,
     also a row whose value N stored; over a row whose column holds such a string as a
     date it writes that spelling into the text as well. The text the writer stored is
     then only in the `loom.memory_versions` row of the write: N-1 writes its rendering
     into every version it carries until it is replaced, no pass rewrites such a row, and
     N serves it from the text N-1 wrote, in ClickHouse's spelling where that text holds
     it, until `memory.set` stores its value again.
     For a row N-1
     stored that holds such a string in another spelling than ClickHouse renders, and
     whose text holds it as written, the two builds serve different values and a
     different `content_sha256`: a hash read from one build fails `if_match_sha256` on a
     replica of the other with a 409 that names the hash that replica compares, and the
     call sent again with that hash passes there. Both builds serve alike a row with no
     such string. The SQL views `sql_v1_memories` and `sql_v1_memory_history`, the
     `value_json` field of `namespace.snapshot` and a read of a row whose text is no
     object (an import keeps an object beside a string value) read the column under
     either build: they render such a string of a row N-1 stored in ClickHouse's
     spelling. Such a row holds no embedding row from N-1, whose embeddings insert admits
     a live row only when the hash the row carries is the hash of the object in its
     head's column. N's embeddings insert admits a live row only when the hash it carries
     is the hash of its head's value in one of the two forms a row stores: as a read
     serves it, the column's object with each string as the row's text holds it, which a
     verification and a restore store, or as the head's text holds it, which every write
     stores: `memory.search` and `context.pack` return the row once N writes its
     embedding row, as a `memory.set` of its key on N does. N takes both hashes from the
     value the head holds, so it refuses a row over a head that was replaced, deleted or
     redacted. N reads a version written without a new value as it serves the row in the
     commit checks and the refusal check. The two forms differ for an object the
     column does not render as written: one with a whole float or a key that holds a dot,
     or with a null member or an empty object beside another member. N-1 admits no live
     embedding row that carries
     the hash of such an object's text, the hash a write stores. N-1 writes no embedding
     row for its own write of such an object: `memory.search` and `context.pack` do not
     return the memory, and N's embedding worker embeds it. Where the object replaced an
     embedded value, the key keeps that value's embedding row and is found by its text.
     A live re-emit that N-1 sends over a row N embedded (a status, an expiry, a counter)
     is refused, so the change is on the memory row and not on its embedding row; a
     tombstone is admitted. The key's next write on N, or `memory.reindex` with `force`
     for its namespace, writes the embedding row of its head in both cases. An N-1 worker
     that takes a stub N queued for such an object embeds it and has its fill refused on
     each pass, until a worker of N fills it. A refusal
     record of a deleted object is the digest of the object. N-1 takes it of the column's
     object and checks a row by its column. N records the digest of each reading, the
     column's object and the object with each string as the row's text holds it, and its
     check inspects both, so a record of either build refuses a restored or carried
     version of the row on a replica of either build. A rollback
     changes no data: N-1 serves as written the rows
     whose value N stored and renders its own as before. A stub N queued for an
     object the column does not render as written stays queued: the worker of N-1 embeds
     it again on each pass and has its fill refused, until the deployment runs N again.
     `tests/integration/test_structured_value_strings.py` checks N's reading,
     `tests/integration/test_carried_version_stored_text.py` the text a version of N
     carries, and the mixed-version gate does not check this rule
     ([the `loom.memory` row](../concepts/memory.md#the-loommemory-row)).

201. **A full C++ delta's `full` feature** (written by
     `scripts/scip_harness/scip_to_delta.py` on a C++ conversion with `--full` or without
     `--changed-files`; no migration): N's apply sets `scip_ctor_calls` to `0` for a
     `clang`-tier delta that carries `full` without `ctor_calls`, which withdraws the
     claim an earlier full run recorded, and records `1` from a `clang`-tier delta only
     (N-1 records it from a delta of any tier). N-1's apply reads `ctor_calls` only, so a
     full run it applies leaves a recorded claim as it is, as before; a claim that should
     go stays until N applies the next full run. Both builds count only `1` as a claim, so
     N-1 reads N's `0` as no claim. N reads the claim's row again before an answer relies
     on a claim its probe cached, so its next answer reads a withdrawal; an N-1 replica
     keeps a claim it cached for up to an hour. A delta written by N-1's converter carries
     no `full`, and N leaves the claim as it is. `tests/unit/test_code_ctor_call_edges.py`
     checks N's side, and the mixed-version gate does not check this rule.

202. **A required suite holds new text under a document address** (no migration): N
     reads the required regression suites of the namespace before it stores a document
     row, on every route that stores one, and refuses new text under a covered address
     with 409 `CHECKS_REQUIRED` until the suite holds satisfied checks for its hash; N
     also publishes a required suite that selects documents. The change adds no column
     and no stored shape. Where N-1 holds the document columns of rule 192, it answers
     422 to a publish of a required suite that selects documents and, for such a suite
     N published, writes a covered document unchecked while N refuses the same write,
     so the requirement is whole once every replica runs N.
     Where the document selection and this rule reach a deployment in one release, the
     selection's fleet gate keeps every document selection unpublished while an N-1
     replica serves, and no such window exists. A source worker of the earlier build
     treats `CHECKS_REQUIRED` on a put as a failure of its turn and ends the turn with
     `internal` at the first held document: upgrade the source workers before a publish
     requires a suite over a source's documents. A sync turn of N-1 carries the
     `checks_held` record of a source's sync state forward without reading it, and
     writes a held file unchecked when its listing names it; N's next full listing
     finds that file stored at its revision and drops its record. A build that does
     not record an assigned source's held puts answers the same 409, records nothing,
     carries `checks_held` with its `listed` marks, `checks_held_over` and
     `checks_held_over_pending` through its commits and state updates, neither sweeps
     nor clears them when it closes a turn, and serves an assigned source's two fields
     empty: during a rollout the list can differ by replica, miss a put that build
     refused and keep an entry a turn it closed should have dropped, and the first
     full listing completed after the rollout sets it right. After a rollback to that
     build the record stays stored and unserved, and the worker needs no upgrade for
     it. After a rollback N-1 writes covered documents unchecked and the stored
     requirement applies again once N serves.
     `tests/unit/test_document_suite_gate.py` checks N's side, and the
     mixed-version gate does not check this rule
     ([regression suites](regression-suites.md#rolling-upgrades)).

203. **An erasure N-1 runs misses `loom.memory_instruction_refs`** (migration
     `193_memory_instruction_refs.sql`): N-1 never reads or writes the table, answers
     `memory.instructions_sync` with the unknown-op error, and serves `memory.get` and
     `memory.list` without `instruction_refs`. N-1 ignores `memory.list`'s
     `instruction_state` and `marker` and names them in `ignored_args`; the dashboard then
     filters the rows it read by their refs, which N-1 does not serve, so the two
     statuses list nothing, and it searches a pasted marker as words. N-1's saga and census do not know the table, so a namespace or
     user erasure N-1 runs leaves the refs N wrote in its scope (their `memory_key` and
     `user_id`) and still records `completed`. A saga N-1 left `in_progress` runs the
     table's rows in `code_links.delete` when N resumes it; one N-1 completed is not run
     again, and `loom erasure-re-verify` does not reach this table. File the erasure again
     once N serves alone; it finds only these rows. No gate holds the rollout
     ([instruction-file refs](memory-architecture.md#instruction-file-refs)).

204. **Session writers and the recording switch's change time** (migration
     `194_session_writers.sql`): nothing is gated. N-1 stores `writer = ''` on the
     conversation, embedding and evidence rows it writes. Session reach serves such a row
     only where every session is read, an own namespace or one that records, so in a shared
     namespace with recording off a turn N-1 wrote is nobody's
     ([session reach](security.md#session-reach)). A deferred extraction N queued and N-1
     replays stores `''` too; one N-1 queued and N replays stamps the token that queued it.
     N-1's `namespace.register` names its columns, so each settings save it serves writes
     `conversation_logging_set_at = 0`, and its `conversation.set_logging` keeps the stored
     value. A turn-off N-1 served, like every turn-off made before the migration, can
     therefore leave the change time at 0. `namespace.get`'s `logging_never_set` also reads
     `loom.audit_log`: it is true only when no `conversation.set_logging` row and no
     `namespace.register` row that sent `conversation_logging_enabled` as true or false
     exists for the namespace. Every build audits both ops, so a turn-off N-1 served counts
     as set. A failed audit read answers false. A rollback changes no data: N-1 reads
     neither column. N admits a writer to `conversation.set_logging` in their own
     namespace; N-1 still needs admin there and answers that writer 403, which the
     plugin's `record_sessions` reads as "not now" and asks again at the next session.

205. **`said_by`, `stage` and `stage_undecided` derived per read** (no migration): N
     derives a memory's speaker and stage from its tags, type, pin and attestation on each
     read and stores them in no row, blob or parked page. N-1 serves neither field and
     no `kept_tags` on `memory.get`, and its `memory.list` entries carry neither field;
     `said_by` and `stage` ride every projected list entry of N unnamed, as `sensitivity`
     does, so a reader that never names them in `fields` gets no 422 from N-1. A
     `memory.list` with `undecided_only` sent to N-1 names the field in `ignored_args` and
     lists every row. A past-time `memory.list` cursor binds `undecided_only` into its
     filter digest only when the request sets it, so a cursor of a request without it
     reads back on either build, and a cursor of one with it only on the build that issued
     it: N-1 ignores the field, so the builds digest the request apart and the other
     answers the cursor with a 422.
     The use guidance reason `stage_undecided` is derived per read; a client built from a
     closed enum of reasons reads it once regenerated, and an older Rust client fails to
     parse a hit that carries it. The startup primer, the memory stack, the profile, a
     symbol's lessons and code.ask leave undecided rows out on N and keep them on N-1,
     which is today's behaviour. N's profile sources leave them out too, so the digest of
     an affected user's sources differs between the builds: while both builds' workers
     run, each rebuilds a profile the other built, at most once per cooldown per affected
     user, and the churn ends with the rollout. A line N-1 prints keeps the hedge on a
     decided row and no label on an undecided one. A rollback changes no data
     ([stage and speaker](../features/memory/extraction.md#stage-and-speaker)).

206. **Entity types** (`loom.entity_type_rows`, migration `195_entity_type_rows.sql`): N
     types an entity only in a namespace whose ontology accepts entity types, and N-1
     neither writes nor reads these rows. N's reads count a type row only while its
     memory row holds the value that gave it (live, not deleted, not expired, not
     `high`), so a delete, a revision, a retirement, an expiry or a `high` relabel that
     N-1 writes stops the row's vote at once; rule 14 covers an erasure N-1 runs.
     A rollback to N-1 after types exist leaves them in place, and an erasure N-1
     completes then leaves the type rows in its scope, which hold entity names from the
     erased memories: once N serves again, run
     `loom erasure-re-verify --completed-since <rollback start> --resume`.
     `tests/unit/test_entity_type_rows_sql.py` checks the read, and the mixed-version
     gate does not check this rule.

207. **A redaction clears the rejection reason** (no migration): N's `memory.redact`
     sets `rejection_reason` to empty on every version row it scrubs, in `loom.memory`
     and `loom.memory_versions` and, under the Postgres memory authority, in the heads
     and the revision journal. N-1 scrubs the same rows and leaves the reason, which can
     quote the redacted value. So a redaction an N-1 replica serves during the rollout,
     and every redaction made before the upgrade, keeps the stored reason until the
     redaction is made again on N: a repeat of `memory.redact` on the same
     `(memory_id, version)` scrubs the named version again, and each later copy or
     profile version it reaches that is redacted and still stores a reason; that version
     takes the repeat's time and reason. `memory.history` returns no reason for a
     redacted version on either build. N-1 needs nothing for a reason N cleared: empty
     is the column's default. After a rollback N-1 leaves the reasons of the redactions
     it serves. `tests/integration/test_redact_clears_rejection_reason.py` checks the
     scrub and the repeat, and the mixed-version gate does not check this rule
     ([scrubbing history](../features/memory/history-and-provenance.md#scrubbing-history-memoryredact)).

208. **The PRs and issues a memory names** (migration `196_memory_event_refs.sql`, the
     table `loom.memory_event_refs`): nothing is gated. N's link worker writes the
     refs of every memory it links, and reads the refs table only to keep them current;
     no read path serves them. N-1 does not know the table. Its link passes consume
     writes from the shared queue and make no refs, so N's event backfill reads every
     memory that may name code once, and an hour after that scan finishes reads the
     queue again once, from just before the scan started to an hour past its end
     (`server/memory/app/event_refs.py`). A rollout that lasts more than an hour past
     the scan's end leaves the writes N-1 consumed after it without refs until the
     memory is written again. N-1 ignores the link worker's two new cursors,
     `event_backfill` and `event_sweep`. N-1's erasure saga and its census do not know
     the table either, so an erasure it runs during the rollout leaves the refs of the
     memories in its scope and records the saga `completed`, as in rule 14. Once N-1
     stops serving, run
     `loom erasure-re-verify --completed-since <rollout start> --resume`: it deletes, in
     each saga's scope, the refs whose memory has no live row and no row written since
     the census, as it does the orphan row links. A later build that changes the cue
     rules raises `CUE_VERSION`: N leaves the refs and the backfill cursor that build
     wrote alone, and a read never marks by a cue class it does not know. After a
     rollback the table stays and nothing reads or writes it; an erasure N-1 runs leaves
     its refs again, so run the re-verify from the rollback's start after the next
     upgrade. `tests/integration/test_erasure_re_verify_completed_ch.py` checks the
     re-verify, `tests/unit/test_event_refs_leg.py` the backfill's restart and catch-up,
     and the mixed-version gate does not check this rule.

209. **A soft-deleted namespace reaches only a call that names it** (no migration): N's
     sign-in (a password, OIDC, the OAuth authorize form or the device grant) also names a
     soft-deleted restricted namespace where the person holds a live direct `admin` grant,
     which N-1 never names. Both builds honour the claim, and the restricted gate both run
     still asks for the grant on every call. N's `all_mine` fan-out, its
     `tracker.duplicate_check` sweep, the namespace a call that names none lands in,
     `memory.instructions_sync` without namespaces and `namespace.list_mine` skip every soft-deleted namespace, standard or restricted, where
     N-1 reads or lists the ones a claim names. So during the rollout an N-1 replica still
     reads a soft-deleted namespace the caller's claim or grants reach in those places, a
     restricted one an N sign-in names included, and its `namespace.list_mine` offers that
     one to the dashboard; once every replica runs N, none of this happens. An N dashboard
     lands only on a claim `namespace.list_mine` lists, so served by N-1 it may open on
     such a namespace. After a rollback N-1 serves those reads again, and a token N minted
     keeps the name until it expires, as a token minted before the delete does. A delete
     or a claim release reaches N's reads at once in the server process that served it
     and within 30 seconds in every other process (`namespace_kinds._TTL_S`), as a
     namespace brought back does. `tests/integration/test_soft_deleted_reach.py` checks N's side, and the
     mixed-version gate does not check this rule.

210. **An undecided write disputes nothing, and a decision disputes no idea** (no
     migration): N leaves an undecided row out of every dispute. Its own `conflict` or
     `refines` lands `clear`, it retires no row under `newest_wins` and owes no conflict
     resolver judgement, and a decided write's conflict and owed mark skip every undecided
     peer, a key only an idea holds in another session included. The peer statements and
     the same-key read compute the stage in the statement and store it nowhere. N-1
     still marks a conflict, or owes a judgement, for an undecided write or against an
     undecided peer, for the writes it serves, and N-1's resolver still judges pairs that
     hold an undecided row: today's behaviour, in existing states. N's resolver judges a
     pair N-1 flagged, the undecided row against its flagged peers only, so no flag is
     left unjudged, and stamps an undecided row N-1 owed with no flag without a call. A
     rollback changes no data. `tests/unit/test_conflict_stage.py`,
     `tests/unit/test_key_supersession.py` and `tests/unit/test_conflict_resolver.py`
     check it, and the mixed-version gate does not check this rule
     ([conflicts and refusal](../features/memory/conflicts-and-refusal.md#how-a-write-is-judged)).

211. **An org is suspended** (router migration 008 and ClickHouse migration 197, a column
     each): `org.update` takes `state`. On a cell this is rule 3: the build before this
     one already refuses every org state but `active` in its gate and its workers'
     check, so a process of either build refuses a suspended org, and a router replica
     of the build before it refuses an update that names a state (503 on the first
     cell). The carry posts a state only to a router whose feed answers `suspended_at`.
     With no router, the build before this one neither refuses a suspended org nor
     keeps `state` when it rewrites the org's `loom.org_directory` row, so a suspension
     answers 503 while a live replica runs a build before migration 197
     (`instances.every_live_replica_at`), and before a rollback below this build a
     platform admin makes every suspended org active again, since the older build serves
     it.
     `tests/unit/test_org_suspension.py` checks the wait, and the mixed-version gate does
     not check this rule.

212. **Session word search** (migrations `199_session_lexical.sql` and
     `200_session_term_backfill.sql`): nothing is gated. N-1's inserts into
     `loom.conversations` and `loom.memory_evidence` feed N's two term views and build the
     text indexes into their parts, so the word statistics stay complete while N-1 serves,
     and N-1 reads none of the new objects. N-1's namespace erasure does not know
     `loom.session_term_freq` and leaves its rows, which hold hashed terms and turn counts,
     no words; run the erasure again once N serves
     ([rollback note](../operations/upgrades.md#rollback)). On the wire, an N hit of
     `conversation.search` names its speaker `said` where N-1's names it `role`: N's
     dashboard shows an N-1 hit with no speaker label and no ref, and N-1's dashboard shows
     an N hit with an empty label. N-1 names `phrase`, `search_mode`, `since`, `until`,
     `mine` and `order` in `ignored_args` and answers by meaning, and refuses a call with
     no `query`, which its model requires. On MCP, an N-1 replica keeps
     `conversation.search` hidden and answers `loom_op conversation.search` with its
     "call loom_search" redirect, so MCP clients see the op only once every replica runs
     N. A rollback leaves the indexes, the table and its views in place, and N-1 keeps
     feeding them.

213. **`audit.list` filters by actor** (no migration): `actor` takes 1 to 20 exact
     actors, and N answers the rows of any of them inside the caller's scope. N-1 does
     not know the field: it serves the page unfiltered and names `actor` in
     `ignored_args`, so while both builds serve, a page can hold other actors' rows. A
     caller that relies on the filter reads `ignored_args` on every page and treats a
     page that names `actor` as unfiltered: the knowledge factory example fails its
     check on such a page and never reads it as proof that a principal wrote nothing.
     The filter is sent again with every cursor, and a cursor one build issued pages
     on the other (rule 4).
     `tests/unit/test_audit_repo.py` checks the filter and
     `tests/unit/test_sdk_example_knowledge_factory.py` the example's failed check; the
     mixed-version gate does not check this rule.

214. **Contract facets** (`loom.code_contract_facets`, migration
     `202_code_contract_facets.sql`): N-1 neither reads nor writes the table (rule 1),
     and N writes no contract kind into `loom.code_test_facets`, so no reader of N-1
     sees one. The release carries a migration, so an N replica takes the worker lease
     (rule 6) and only N's ingest changes the rows. N tombstones a contract row when it
     re-indexes a file that no longer states it, and every contract row of a file when
     it deletes the file, the old path of a rename included, before the file row. After
     a rollback, N-1's ingest leaves the rows of the files it re-indexes as N wrote them,
     and N-1's file delete leaves the rows of the files it deletes or renames live at a
     path that no longer exists: such a row names a call that is gone. Run
     `loom code backfill --contract-facets` once N serves again: it re-ingests the
     contract files at the tip and retires the live rows whose path has no live
     `code_files` row ([rollback note](../operations/upgrades.md#rollback)). A namespace
     erasure or repository retire that N-1 runs purges the table too: `code_index.purge`
     reads the code tables from `system.columns` at run time.
     `tests/unit/test_contract_facets_table.py` checks that no contract kind is a
     `code.tests_for` kind or a closest-test weight, `tests/unit/test_code_tombstone_file.py`
     the delete step and `tests/unit/test_contract_facets_ingest.py` the re-index tombstone
     and the orphan sweep; the mixed-version gate does not check this rule.

215. **Coverage text languages** (no migration): N publishes the namespace's text rows per
     extension as `cov.text_exts` in the shared `coverage` state row. N-1 accepts N's row
     and ignores the key. N treats a row without `text_exts`, which N-1 publishes, as
     stale and computes it again once per counts fingerprint, so while both builds serve
     a namespace the row can be computed again after each N-1 publication. On the wire,
     `tier` and `text_languages` are added output fields that N-1 clients drop.
     `tests/unit/test_code_status_ops.py` checks the recompute, and the mixed-version gate
     does not check this rule.

216. **A report names versions** (migration `203_run_used_versions.sql`): nothing is
     gated. N-1 serves a `run.complete` that carries `used_versions`: it stores the keys,
     ignores the versions and names the field in `ignored_args`. Its argument check has
     no close field for the name, so the call is not refused as a misspelling of
     `memories_used`. The Python run scope's close is such a call.

217. **A run row N-1 writes again stores no versions** (no further migration): the run
     ledger is rewritten whole on a grade, a `run.begin` sent again and a close, and it
     is not among the tables whose unknown columns are carried, so N-1's write leaves
     `used_versions` at its default. `run.reliance` on N then reads the item `reported`
     with an empty `reported_version`, never `reported_and_served`: a state the report
     did not earn is not answered. A `run.complete` sent again to N stores the versions.
     N reads a row whose `memories_used` and `used_versions` have different lengths as
     one that names no version.

218. **A chunk's postings** (`loom.chunk_terms`, its view `loom.chunk_terms_mv` and
     `loom.chunk_supersessions.version_id`, migration `204_chunk_terms.sql`): once the
     migration ran, the view writes the postings of every chunk either build inserts.
     N sends `deduplicate_blocks_in_dependent_materialized_views = 1` with a chunk
     insert. N-1's insert leaves the setting to the server's profile, and where that is
     0 each retry of an N-1 insert stores the chunk's postings again: rows of one key,
     which a merge makes one. `version_id` is a materialized column no writer names, so
     N-1's supersession rows carry it. N-1 deletes no posting. The chunks its
     `delete_versions` and its retired-version purge remove and the scope of an erasure
     it runs keep their postings,
     the words of the text and their counts; its saga and its census do not know the
     table, so the saga still records `completed` (rule 14), and
     `loom erasure-re-verify` does not reach the table. N-1's search reads no posting.
     N's search ranks a namespace from its postings once N's worker has called it
     complete ([rank, then read rows](clickhouse.md#rank-then-read-rows)), so a posting
     whose chunk N-1 deleted ranks an id whose row read returns nothing: the search
     skips it and reads the next window, five at most, then returns a short page
     (`loom.knowledge.lexical_page_short`), until N removes the posting. N's check of a
     new namespace
     name reads the chunk rows, so a name whose erasure N-1 ran is in use for as long as
     its postings stay. They stay until N removes them. N's worker
     `knowledge_chunk_terms` checks a namespace it called complete every hour, and at
     once when a process below migration 204 has sent a heartbeat since the namespace's
     last check (`instances.read_below`, which counts stopped processes too): the
     check reads the versions whose postings are stored and whose chunks are gone or
     stamped, and deletes their postings once a second read 120 s later agrees. N's
     retired-version purge deletes the postings of its versions after their chunks and
     before their supersession rows; N-1's purge leaves them to that check. An
     erasure N runs over their namespace or their writer removes them as well. N
     deletes a chunk row only once a count finds no term row of its chunk, in
     a delete that names every row of that chunk, and N-1 deletes neither kind, so that
     erasure finds a writer's postings by their chunk rows. A saga N-1 left
     `in_progress` runs `chunk_terms.erase` when N resumes it, since the step is not in
     its `steps_completed`. N-1 writes and reads no `terms` or `terms_reset` row of
     `loom.chunk_vector_state`; its namespace erasure deletes the namespace's rows of
     every slot. The worker's fill writes the rows the view writes, so a chunk N-1
     inserts while N fills its namespace has its postings once after a merge. N-1's
     erasure does not wait for a fill statement of N's worker: the postings that
     statement writes of a chunk N-1 erased meanwhile are of a chunk that is gone or
     stamped, and the same check removes them. After a rollback the view keeps
     filling the table, N-1 deletes nothing from it, and the `terms` rows stay unread.
     `tests/integration/test_chunk_terms_ch.py` checks the view's writes and N's erasure,
     `tests/unit/test_chunk_terms_writes.py` the order of N's deletes,
     `tests/unit/test_retired_purge_postings.py` N's purge,
     `tests/integration/test_chunk_terms_worker_ch.py` the check after a delete that
     removed no posting, and the mixed-version gate does not check this rule.

219. **Session erasure** (migration `205_session_erasure.sql`: a bloom index on
     `loom.memory_evidence.session_id` and a 7-day TTL on the ledger's session rows): rule 3.
     N-1's `ScopeType` refuses `session`, so its `erasure.list` and `erasure.status` would
     fail on such a row and its recovery worker would count the saga failed. N writes a
     session scope only once every live replica runs migration 205
     (`machines.fleet_at(SESSION_ERASURE_MIGRATION)`); until then `erasure.request` with
     `scope_type: "session"` answers 503 `OVERLOADED` with `retry_after_s` 30. After a
     rollback below N, N-1 reads an unfinished session row as an unknown scope that may
     reach every namespace: intake in the whole org waits, and the org's conflict
     resolution and projection repair pause, until its recovery worker abandons the saga
     (5 attempts at least 300 s apart). N-1's `loom reconcile` refuses a session row, and
     its `erasure-re-verify` counts one as a namespace named by its JSON value and finds
     nothing: run both on N, and repeat a session erasure N-1 abandoned once N serves
     ([rollback note](../operations/upgrades.md#rollback)). The index and the TTL stay
     after a rollback. `tests/unit/test_erasure_authz_matrix.py` checks the gate.

220. **The branch a merged PR came from, and branch refs** (migration
     `206_code_pr_history_head_ref.sql`, the column `loom.code_pr_history.head_ref`, and
     `CUE_VERSION` 2): nothing is gated. N-1 does not know the column, so a PR row it
     writes or rewrites holds `''`, and that PR marks no memory that names its branch
     until N writes the row again. Rows mirrored before N hold `''` too and nothing
     refetches them (`walk_window` skips PRs the ledger holds), so a branch whose PR
     merged before the upgrade marks no memory. N extracts branch refs and raises
     `CUE_VERSION`, so its event backfill reads every memory that may name code once more
     (rule 208). N-1 leaves the refs and the backfill cursor N wrote alone, since their
     cue version is higher than its own, and its reads never mark by a branch ref: it
     reads only the numbers' items, so a branch ref reads unknown there. After a rollback
     the column stays, and the branch refs stay unmarked until N serves again.
     `tests/unit/test_event_refs_leg.py` checks that a newer build's refs are left alone,
     `tests/unit/test_code_branch_states.py` the branch read, and the mixed-version gate
     that both builds serve on the new schema.

221. **The relation reads and the other graph readers test row links**
     (`loom.entity_triple_rows`,
     `loom.entity_edge_rows`, `loom.memory`; the migration is rule 199's): N's
     `facts.list`, `facts.related`, labeled `facts.traverse`, the graph legs of
     `memory.search`, the top entities of `namespace.summary`, the hubs of
     `memory.outline`, `memory.backlinks`, the communities pass and
     `loom entity-export` serve a relation or a pair only while a live row links it at
     the value the row holds now, as N's walk over pairs does (rule 195), in a
     namespace a sweep of the `graph_relink` worker that keys links has gone past
     (rules 126 and 199). A `facts.path` with `labeled` or `relations` tests no link on
     either build. Until such a sweep has gone past a namespace N reads it as
     N-1 does: N-1 serves every open relation and pair in those reads, so the two
     builds can answer one read differently until N-1 stops serving. The gauge
     `loom.integrity.graph_facts_unlinked` reads 0 once a pass of the worker finds no
     fact unlinked and no link to key. A link N-1 writes while both builds serve
     carries no sort key, and a relation or a pair its revision carries over stays
     linked at the replaced value (rules 126 and 199): N serves no fact on the
     strength of such a link until the worker's next sweep, and at no time a fact
     whose only row N-1 deleted. N-1 runs no settle of a single-valued relation, so a
     relation whose current value N-1 deleted or rejected reads on N as having no
     value until the next write that touches it
     ([failure and recovery](failure-and-recovery.md#consistency-boundaries)). Set
     `LOOM_GRAPH_RELINK_INTERVAL_S` to 60 while both builds serve (rule 199). After a
     rollback N-1 serves every open relation and pair again, those of deleted rows
     among them: a delete ends none on either build.
     `tests/integration/test_graph_retirement_sequence.py` and
     `tests/integration/test_graph_retirement_chaos.py` check N's side; the
     mixed-version gate does not check this rule.

222. **Per-commit caches** (`loom.code_commit_cache`, migration
     `207_code_commit_cache.sql`): nothing is gated. N-1 neither reads nor writes the
     table (rule 1), and each build keeps its own process caches, so a payload N stored is
     built again on an N-1 replica. Erasure needs no second run: N-1's `code_index.purge`
     step and `code.repo.remove` read the code tables from the live schema
     (`retire.code_tables_keyed_by_namespace`), so they delete the table's rows of the
     namespace as N does.

223. **A memory's thread link reads session reach** (no migration): N's
     `memory.provenance` and `memory.proposals` call a conversation live only when one of
     its turns is in the caller's session reach, as `conversation.get` opens one. N-1
     reads no session reach there, so while both builds serve, an N-1 replica can call a
     conversation outside the caller's reach live (`thread_exists` and its title, a
     `readable` source), where N does not. Nothing is stored, so a rollback changes no
     data. `tests/unit/test_memory_provenance_thread.py`,
     `tests/unit/test_proposal_sources.py` and `tests/integration/test_conversation_reach.py`
     check N; the mixed-version gate does not check this rule.

224. **A scoped row is served everywhere by N-1** (no migration): N serves a memory
     tagged `scope:session`, `scope:branch` or `scope:person` on the automatic surfaces
     only on its line of work, read from the `X-Loom-Lineage`, `X-Loom-Branch` and
     `X-Loom-Repo` headers and the session owner. N-1 ignores the headers and serves such
     a row on every line, as it serves every row, and labels it nowhere. Neither build
     stamps a scope tag a writer did not send. `memory.apply_everywhere` is N's alone:
     N-1 answers 404, which the CLI and the dashboard name as an older server. N-1 names
     `include_scoped` (`search.query`) and `applies` (`memory.list`) in `ignored_args`,
     and the dashboard then narrows the rows N-1 listed by their tags itself. `fact_scope`,
     `fact_branch` and `fact_scope_label` come with every list entry and no reader asks
     for them by name, so no N-1 replica answers 422; an N-1 entry has none and the
     dashboard reads the scope from its tags. N's structured profile sources leave scoped
     rows out (`profile_sources.CURRENT_FACTS`), so the digest of the sources of a user
     with scoped facts differs between the builds: while both builds' workers run, each
     reads a profile the other built as behind and rebuilds it, at most once per cooldown
     per such user, and each such profile is rebuilt once after the upgrade and once after
     a rollback. Those profile versions aside, a rollback changes no data.
     `tests/unit/test_fact_scope_filter.py` and `tests/integration/test_capture_scope.py`
     check N's side, and the mixed-version gate does not check this rule
     ([scoped memories](memory-architecture.md#scoped-memories)).

225. **Evidence links come from captures N extracts** (no migration): N reads a
     message's `msg_id` on `memory.set_from_messages` and keeps it in the evidence row's
     metadata. N-1 drops the nested field, so a capture N-1 extracts, a queued N request
     it replays included, stores none; N's `memory.evidence` then links such a turn to its
     session alone, or to nothing when the session holds no live recorded turn. N-1's
     `memory.evidence` answers no link fields, and N's dashboard shows those items with
     no link and no note. A rollback changes no data: N-1 reads no `msg_id` in the
     metadata. `tests/unit/test_memory_evidence_op.py` and
     `tests/integration/test_memory_evidence_turns.py` check the link without `msg_id`;
     the mixed-version gate does not check this rule.

226. **Repository groups** (`loom.code_repo_groups`, migration `208_code_repo_groups.sql`):
     N-1 neither reads nor writes the table and answers the three group ops
     (`code.repo_group.list`, `code.repo_group.set`, `code.repo_group.delete`) with the
     unknown-op error, so a group edit routed to N-1 fails until the rollout ends. N-1's
     `code.repos` and `code.index_status` rows carry no `groups` field, which a client
     reads as `[]`; N returns `groups` on a `code.repos` row whatever `fields` names, so
     a client never names it, which N-1 would refuse with a 422. N-1 takes `repo_group`
     on `code.search`, `code.grep` and `code.symbol` as a field it does not know (rule
     12): it names it in `ignored_args` and answers for the request's `namespace` alone,
     the default one when unset. A group N writes is read by N alone:
     `code.repo_group.list` from the table, the other readers from a 30-second cache per
     org, so another N replica shows an edit there within 30 s. N files an edit's audit
     row under namespace `-`, which only a caller that reads the org whole reads; N
     answers it with only the members `code.repos` lists to the caller named, and N-1,
     which has no such rule, answers it as stored, so on N-1 such a caller also reads the
     name of a restricted member it holds no grant on. The table holds no memory content
     and no user identifier, so an erasure N-1 runs misses nothing (rule 14). A rollback
     leaves the table and the audit rows in place; N reads the table again once it
     serves.
     `tests/unit/test_repo_groups_table.py` checks that the table has no namespace column,
     that `code_tables_keyed_by_namespace` leaves it out and that it holds no memory
     content, and the mixed-version gate does not check this rule.

227. **A replaced value's restatements are flagged by N** (no migration): a write N serves
     that replaces a value flags the live rows of other keys that restate it, one-sided,
     against the row that replaced it, and `memory.health` answers `conflicted`. N-1 runs
     no probe, and its `memory.health` omits `conflicted`, which the SDKs read as null
     (unknown). N's `conflicts.list` says `conflict_with_hidden` when a narrowed read scope
     cut a row's `conflict_with`; N-1 omits it, so N's dashboard served by N-1 cannot tell
     such a row from one whose restatement is its one open conflict. N's flags are
     conflicted rows that N-1 lists and resolves. A resolve of a restater that N-1 serves
     still writes the row that replaced the value when that row awaits a decision of its
     own (`revise` retires it, `contract` and `allow` make it active), and an N-1
     `allow` of a restater that still names the retired row records its pair by key, so
     decide restate rows once every replica runs N. A rollback leaves the flags, which a
     person resolves as conflicts. `tests/unit/test_restate_flags.py` and
     `tests/unit/test_conflicts_resolve_writes.py` check it, and the mixed-version gate
     does not check this rule
     ([a replaced value's restatements](../features/memory/conflicts-and-refusal.md#a-replaced-values-restatements)).

228. **An off-the-record run keeps its mark** (no migration): N keeps `off_record` and
     `off_record_spans` when it cuts a run's oversize metadata to its marker, and N's
     `run.list(memory_activity="with")` keeps a run that carries `off_record`, which
     `"without"` leaves out. An N-1 replica cuts the mark from oversize metadata, which
     loses it for good on that row, and folds an off-the-record run with no memory
     activity, so while both builds serve, the Runs page's default list holds such a run
     on one replica's answer and not on the other's, and an N-1 count can differ from
     N's. N-1 serves no primer sentence on a switch no hook answered, and an N-1
     dashboard draws no badge. A rollback changes no data. `tests/unit/test_run_ledger.py`
     checks the cut and the fold, and the mixed-version gate does not check this rule.

229. **Code trace identity** (migration `209_code_trace_identity.sql`): nothing is gated.
     N-1 names the columns it inserts into `loom.code_search_trace` and
     `loom.code_search_outcome`, so its trace rows take `session_id = '-'`, `client = ''`,
     `actor = ''` and `origin = ''`, and its outcome rows `agent = '-'` and
     `user_id = '-'` besides: N reads them as unattributed calls with no client and no
     actor. N-1's user erasure deletes trace rows by `user_id` alone and leaves
     `code_search_outcome`, so the trace rows N stamped with the user's `actor` and the
     user's outcome rows survive it, and N-1's census does not count them, so the saga
     still records `completed`. File every user erasure completed since the rollout
     began again once N serves alone; it finds only these rows
     ([agent-use telemetry](agent-use-telemetry.md#erasure)). A namespace erasure needs
     no second run: both builds delete both tables by namespace. A rollback leaves the
     columns and indexes in place, and N-1 ignores them.
     `tests/unit/test_code_agent_use_migration.py` checks that rows N-1 inserts read with
     the defaults, and the mixed-version gate does not check this rule.

230. **An import batch is undone by N only** (no migration): N serves
     `conversation.undo_import`; an N-1 replica answers 404, and
     `loom ingest-transcript --undo` checks `ops.capabilities` first and asks the person
     to run it again when a call reaches N-1. Turns imported through any build carry
     `metadata.import_batch` as given, so N undoes batches written through N-1. An undo
     that empties a thread writes a version of its `loom.conversation_threads` row with
     the title and the titler's refusal mark removed, which N-1 reads as an untitled
     thread too. A rollback leaves tombstoned turns tombstoned and blanked titles blank.
     `tests/unit/test_conversation_undo_import.py` checks it; the mixed-version gate does
     not check this rule.

231. **A retention on the usage events** (`LOOM_RETENTION_MEMORY_USAGE_EVENTS_DAYS`, off
     by default, and migration `210_usage_events_retention.sql`, which records that the
     table had no TTL): N-1 sums `loom.memory_usage_events` over its whole history, so
     the setting is raised above 0 only once no N-1 process serves. A rollback below N
     first sets it to 0 on every running N process and waits until `system.tables` shows
     no TTL on the table, which the N leader's reconcile pass removes within one
     interval. A manual `REMOVE TTL` is not enough: while any N process holds the
     setting, its leader installs the TTL again. It then deletes the rows N's readers had
     left out, `DELETE FROM loom.memory_usage_events WHERE credited_at < <bound>` with
     the bound now less N - 1 days, and only then rolls back. A credit and its
     compensations share `credited_at`, so the delete takes whole credits, and N-1's
     reads equal N's at that moment. While the delete runs, `run.retract_credit`
     answers 503. N-1 neither reads nor writes `loom.retention_tables`'s row for the
     table. The procedure is in [upgrades](../operations/upgrades.md#rollback);
     `tests/unit/test_retention_overrides.py` checks that the TTL comes back while the
     setting is above 0, and the mixed-version gate does not check this rule
     ([the usage ledger](../features/memory/retention-and-erasure.md#the-usage-ledger)).

232. **Scope tags wait for the whole fleet** (migration `211_scope_ending.sql`): N
     compares only rows of one scope key wherever one row can absorb, fold,
     deduplicate or replace another: the conflict check, value-update links, same-key
     supersession, identity and hash dedup, the restatement probe, consolidation
     and a keep of a capture held for review.
     An N-1 replica has none of these rules, so an everywhere write it serves could
     merge into, deduplicate against or be retired behind a scoped row and be lost
     outside that row's session. N therefore stamps no scope tag on a capture and
     drops each fact the extractor kept for a session or a branch (`extract.scope`,
     `fleet_not_ready`) until every replica runs the migration (`fleet_at`, read at
     most every 30 seconds). An N-1 extraction replica uses the prompt that asks no
     scope, and N-1 ignores the plugin's `X-Loom-Branch` and `X-Loom-Lineage`
     headers. The migration adds a bloom index on `agent_runs.session_id`, which N-1
     never reads. A rollback to N-1 once scoped rows exist reopens the same fold: N-1
     serves those rows everywhere, and its conflict check, value-update links and
     same-key supersession can fold an everywhere write into a scoped row; a merge
     stores nothing, so that fact cannot be recovered. Roll forward instead; after a
     rollback, list what N-1 retired with `memory.auto_retirements` (`since` the
     rollback time) and undo each retirement behind a scoped row with `memory.restore`
     (`if_superseded_by` the scoped row's id). `tests/unit/test_line_isolation.py`
     checks N's side, and the mixed-version gate does not check this rule
     ([scoped memories](memory-architecture.md#scoped-memories)).

233. **Store-write counts ride the run metadata** (no migration): a coding plugin's close
     sends `metadata.store_writes`. N keeps it in its shape with the caller as `owner`,
     drops one a `run.begin` sends, and shows it on `run.get` and `run.list` to its owner
     and the namespace's admins only. An N-1 replica stores the client's object as sent,
     with no owner or one the client wrote, and returns it to every reader of the run, so
     while both builds serve, a member who is no admin sees another person's counts on an
     N-1 answer. N reads an object with no owner as no one's, which only admins see; an
     owner a client forged through N-1 stays on that row until the session closes again
     through N. N-1's `memory.health` has no `store_writes` and the dashboard shows "no
     data"; an N-1 dashboard draws no breakdown and no native count. A rollback changes
     no data. `tests/unit/test_run_privacy.py` and
     `tests/integration/test_run_ledger.py::test_store_writes_visible_to_owner_and_admin_only`
     check N's side, and the mixed-version gate does not check this rule.

234. **A rewritten draft and the count of them** (no migration; a `rejected` row of
     `loom.learnings_queue` whose `decision_reason` is `rewritten:` and the id of the
     reviewer's fact): nothing is gated. A build without the rewrite refuses the
     decision `rewrite` at validation, with 422 `VALIDATION_FAILED`, and writes nothing.
     It reads a rewritten draft as rejected, which is how it is stored: it refuses to
     promote it, a repeated rejection changes nothing, and its answers carry no
     `decision` and no `memory_id`. It stores a `reason` a person sends that begins with
     `rewritten:` as any other reason, which N refuses with 422. So on N a draft
     rejected with `rewritten:` and an id reads as rewritten, and the `drafts` section
     of `curator.status` counts it under `rewritten_30d` and not under `rejected_30d`.
     Nothing is disclosed: the count names no fact, and the fact such a reason names
     is opened under the caller's own token. After a rollback to a build without the
     rewrite, a rewritten draft stays a rejected row with its reason, and the
     reviewer's fact stays an ordinary memory row, which that build serves
     ([drafted answers](curator.md#rolling-back)). A build without the counts answers
     `curator.status` without them, and the command line and the dashboard then print
     no line for them. `tests/unit/test_curator_status.py` checks that the count reads
     a stored `rewritten:` reason with an id as rewritten whoever wrote it, and
     `tests/integration/test_curator.py` that N refuses such a reason from a caller;
     the mixed-version gate does not check this rule.
235. **Code hook events** (`loom.code_hook_events`, migration `212_code_hook_events.sql`):
     N-1 never inserts into the table, serves no read of it and answers
     `code.hook_events` with the unknown-op error, so a batch it refused is stored only
     when its caller posts it again to N. N-1's `code_index.purge` step finds the table
     in `system.columns` and deletes a namespace's rows with `ALTER TABLE … DELETE`, so
     a namespace erasure or retire that N-1 runs covers the table. N-1's `user_id`
     erasure leaves the user's hook events and still records `completed`; file the
     `user_id` erasures completed since the rollout began again once N serves alone
     ([agent-use telemetry](agent-use-telemetry.md#rolling-upgrade)). A rollback leaves
     the table and its rows, which age out under its 180-day TTL.
     `tests/unit/test_code_agent_use_migration.py` checks the table, and the
     mixed-version gate does not check this rule.
236. **Session and branch rows end** (no migration): N ends a branch row written
     by the time a pull request from its branch merged, as `code_pr_history.head_ref`
     records it: the automatic surfaces stop serving it on that branch, and
     `memory.search`, `memory.list` and `loom_search` with `include_scoped` label it
     `(branch <b> merged)`. N's PR history worker writes `head_ref` only when the head
     branch is in the repository itself, and `''` for a fork's PR. N-1 writes a fork's
     head branch too, so a fork's PR that an N-1 worker synced, or that was mirrored
     before the upgrade, ends the rows of a branch of the same name and marks a memory
     that names it (rule 220); nothing refetches that PR (`walk_window` skips PRs the
     ledger holds). N matches a branch to a PR's head branch in any case, for the
     out-of-date marks of rule 220 too; N-1 matches it exactly, so a memory that names
     a branch in another case than its PR's head reads out of date on N alone. A
     session row ends once its lineage had no run open for
     `memory_session_scope_idle_seconds`, read from `agent_runs`, which both builds
     write. N-1 serves the ended rows as before and labels nothing ended.
     `fact_scope_ended` comes with every list entry and no reader asks for it by name,
     so no N-1 replica answers 422 for it. N-1's `memory.list` refuses
     `applies: "ended"` with 422, or names `applies` in `ignored_args` when it predates
     the filter, and the dashboard then says the ended filter needs a newer server.
     N-1's `context.pack` names `scoped_ended_since` in `ignored_args`, so the plugin
     shows no weekly ended count. A rollback changes no data.
     `tests/unit/test_scope_ended.py` and `tests/integration/test_scope_ending.py` check
     N's side, and the mixed-version gate does not check this rule
     ([scoped memories](memory-architecture.md#scoped-memories)).

237. **Knowledge writes take their source's claim** (no migration): N's
     `knowledge.add`, `upsert`, `bulk_add`, `delete`, `bulk_delete`, `update_metadata`
     and `dedup_resolve`, a source worker's row-only rewrite of a copy and a mirror's
     rewrite of its permission lists hold `knowledge-source:{org}:{namespace}:{source_uri}`
     from their read of the source to their last insert. N-1's ingests, restores, moves,
     dataset approvals, metadata edits of ingested documents and a delete's retirement
     of a deleted source's leftover chunks take the same key, so N and N-1 exclude each
     other there. N-1's other writes take none: while it serves, one can land between an
     N write's read and its insert, and under the ClickHouse authority two writes can
     number one revision; once no N-1 replica writes, neither happens. N keeps the checks
     that cover such a write: a write's look for a newer delete once its row is in, and a
     delete's second look at its address's chunks. N's answers of these ops carry
     `outcome`, `revision`, `written` and `conflict` (`outcomes` on `bulk_add`), which
     N-1's lack. Each new field has a default on the wire (null, `conflict` false), so a
     generated SDK of N decodes an answer N-1 gave, with the fields null.

238. **Knowledge writes take `expected_revision`** (no migration): N's `knowledge.add`,
     `upsert`, `delete` and `update_metadata`, and each `knowledge.bulk_add` entry, store
     only over the live revision the field names, and answer `conflict` with `current`
     (and `note` on `add` and `upsert`) otherwise. N-1 ignores the field and stores the
     write: it names the field in `ignored_args`, except in a `bulk_add` entry, which it
     drops in silence, and answers without `outcome` or `outcomes`, which is how a client
     tells: the Python and TypeScript SDKs raise `OlderReplicaError` on such an answer to
     a guarded write (`server/operations/applied_fields.py`). During a rollout an N-1
     write takes no claim (rule 237), so it can land between a guarded N write's check
     and its insert; under the Postgres authority the commit refuses that N write
     (`HeadMoved`), which answers `conflict` when guarded and 409 when not. After a
     rollback the guards are ignored again; nothing is stored that N-1 cannot read.
     `scripts/gates/mixed_version.py` checks both builds' answers.

239. **Hidden-text marks from the extractor** (no migration): the reference extractor
     declares `hidden_text` in its capabilities, lifts the text a DOCX, HTML or PDF
     hides into blocks marked `attrs.hidden_text`, says in `attrs.hidden_checked`
     whether it checked the file, and marks a hidden sheet's row blocks `attrs.hidden`.
     The contract version stays 1: N-1 drops the capability key and every server build
     reads the marked blocks as the text blocks they are, so N-1 and N store an
     artifact of either extractor alike. An older or third-party extractor sets none of
     them, so its artifacts are not checked. The extractor is upgraded after the
     servers ([upgrades](../operations/upgrades.md#the-document-extractor)).
     `tests/unit/test_hidden_reasons_contract.py` checks the capability and the reasons;
     the mixed-version gate does not check this rule.

240. **An org is deleted** (router migration 009, ClickHouse migration 215 and Postgres
     migration 033): `org.delete` takes an org to `deleting`, and the `org_delete` worker
     to `deleted`. On a cell this is rule 3: the build before this one refuses every org
     state but `active` in its gate and its workers' check, and drops a `deleted` row from
     its map, which a required registry refuses. A router replica of the build before it
     has no delete route, which the first cell answers as 503, and the worker posts its
     close again at the next pass. With no router, the build before this one has no
     worker and does not keep `deleting_at` or `deleted_at` when it rewrites the org's
     `loom.org_directory` row, so `org.delete` answers 503 while a live replica runs a
     build before migration 215 (`instances.every_live_replica_at`). After a rollback
     below this build a deleting org stays refused and its deletion waits; its rows are
     erased once this build runs again. The build before this one lets `org.update` make a
     deleting org active again, so this build's worker erases only an org still deleting
     or deleted: it cancels the deletion of one that is not, with a log line, and starts a
     new one, stop wait included, if the org is deleted again. An org made active that way
     comes back without what its deletion already erased.
     `tests/unit/test_org_deletion.py` checks the wait and the cancel, and the
     mixed-version gate does not check this rule.

241. **`knowledge.grep`** (no migration): N-1 answers it as an unknown operation, 404 on
     `/v1/knowledge.grep` and the unknown-operation catalog through `loom_op`, and its
     assistant listing lacks the tool. The Python SDK raises `NotFound`, and
     `loom docs grep` exits 2 saying the server does not support the op. Its cursor is
     new in N, so no N-1 reader of it exists. It stores nothing, so a rollback leaves
     nothing behind.

242. **User correction events wait for the whole fleet** (migration
     `216_memory_user_corrections.sql`): N-1 names `count_user_corrections` and
     `served_keys` on `memory.set_from_messages` in `ignored_args`, records no user
     correction and makes no corrections call; a queued N request it replays drops both
     fields. Both builds send the same extraction call, so a capture's facts do not
     depend on which build serves it. N-1's erasure saga and census do not know
     `loom.memory_user_corrections`, so N writes no row to it until every live replica runs
     the migration (`every_live_replica_at`, from the instance heartbeats); until then a
     declared capture makes no corrections call and notes the degradation
     `user_corrections_unrecorded`. N-1's
     `namespace.register` rewrites a registry row without the `user_corrections` column,
     which resets a stored `false` to `NULL` (counting on), so N refuses turning the switch
     off with 503 `OVERLOADED` until `fleet_at` says every replica runs the migration; a
     `true` it takes at once, as such a reset keeps counting on.
     N-1 serves no `memory.user_corrections.list` (unknown op) and no `user_corrections` on
     `namespace.get` or `namespace.list`. A rollback to N-1 once rows exist leaves them in
     place: N-1 never reads them, and a user, session or namespace erasure N-1 runs
     leaves them behind, as rule 203 describes for another table; file the erasure
     again once N serves alone. A `namespace.register` N-1 serves during the rollback
     resets a stored `false` to `NULL`: after rolling forward, check `namespace.get`'s
     `user_corrections` on the namespaces that turned counting off and set it again.
     `tests/unit/test_user_corrections_record.py` and
     `tests/unit/test_namespace_user_corrections.py` check N's side, and the mixed-version
     gate does not check this rule
     ([user corrections](memory-architecture.md#user-corrections)).

243. **Four cue classes dropped** (no migration, `CUE_VERSION` 3): nothing is gated. N
     cues a ref only by "until", "in progress", "draft" and "not merged" wording, and its
     reads never mark by `waiting`, `blocked`, `open` or `todo`, also on a ref N-1 wrote.
     N-1 still marks by those four on the refs it wrote, so while both serve, a memory
     whose only cue is one of them reads out of date on N-1 alone. N raises
     `CUE_VERSION`, so its event backfill reads every memory that may name code once more
     and rewrites those refs (rule 208). N-1 leaves the refs and the backfill cursor N
     wrote alone, since their cue version is higher than its own. After a rollback, a
     memory whose refs N rewrote marks only by the classes N kept.
     `tests/unit/test_event_refs.py` checks that a dropped class never marks, and the
     mixed-version gate does not check this rule.

244. **The spelling roll-up** (`loom.memory_spelling_freq`, migration
     `217_memory_spelling_freq.sql`): N-1 neither reads nor writes it, and its refresh view
     folds the rows either build writes. A search N-1 serves keeps its own spelling lookup.
     An erasure N-1 runs has no step for the roll-up and its census does not count it, so a
     namespace erasure leaves the namespace's spelling counts and a user erasure leaves the
     user's spellings counted in the user's namespaces. Once N-1 stops serving, run
     `loom lexical-stats-rebuild --org <org> --namespace <ns> --no-knowledge` for each
     namespace an erasure completed since the rollout began reached, every namespace of the
     org for a user erasure: it folds the counts again from the rows left. A rollback to N-1
     leaves the table and its view in place, and once N serves again the same rebuild covers
     the erasures N-1 completed meanwhile. The same migration drops two columns of
     `memory_embeddings` and their text indexes, which no release reads.
     `tests/unit/test_erasure_term_aggregates.py` checks N's steps, and the mixed-version
     gate does not check this rule.

245. **User-correction offers come from N only** (no migration): N-1 serves none of
     `memory.user_corrections.dismiss`, `.accept`, `.decline` and `.undecline` (unknown op,
     404), names `offers_only` on `memory.user_corrections.list` and `correction_weeks` on
     `memory.health` in `ignored_args`, answers no `offers` and no `user_corrections` rate,
     and marks no hit, line or file-context row as contradicted by the user. A plugin that
     reaches N-1 therefore shows no offer and no trailer; it shows the counting notice and
     declares captures only where `memory.user_corrections.list` answers with `counting`,
     which a build without the op does not. N-1's worklist names `user_contradicted` in
     `unknown_kinds`. The `accept` and `decline` rows N writes, and the `dismissed` flag a
     dismissal or an undecline sets, use the columns and kinds of migration
     `216_memory_user_corrections.sql`; N-1's reads filter on `kind` and `dismissed`, so it
     counts neither, and a correction N dismissed stays out of N-1's totals. A memory an
     accept wrote is an ordinary pinned row; a `me` row carries `scope:person` and
     `person:` tags, which N-1 serves on every line (rule 224), so until the rollout ends
     a teammate's session served by N-1 can be given another person's accepted
     correction. N-1 reads the `X-Loom-Run-Id` header of the plugin's file-context
     lookups as a ledger label, as it does for every request, never as a read filter.
     `tests/unit/test_user_corrections_ops.py` and
     `tests/unit/test_user_contradicted_mark.py` check N's side, and the mixed-version gate
     does not check this rule ([user corrections](../features/memory/user-corrections.md)).
246. **The entity graph's marks in Postgres** (`loom.graph_inflight` and
     `loom.graph_writes`, Postgres migration `034_graph_marks.sql`): under the Postgres
     authority, N records each graph projection in flight and each graph write in the two
     Postgres tables alone, and a walk reads them alone before it serves or keeps a
     remembered walk. N-1 records them in `loom.graph_projections`, the KeeperMap, so
     neither build would wait on the other's projections or retire the other's
     remembered walks: N is the first release after 1.4, whose upgrade is a full stop, so
     no N-1 process serves beside it. Each stamp is the Postgres clock's, and a
     remembered walk is served only while the namespace's write generation is the one it
     was read at. What must count as a write at the walk (a write of this process not
     recorded yet, a projection still in flight after the wait, or one waited out before)
     is a flag, never a stamp. A failure is non-fatal, as before: a begin that recorded
     nothing, or whose outcome is unknown, counts as a write before the `memory.set`
     answers. Under the ClickHouse authority N writes and reads the KeeperMap alone, as
     N-1 does, and `loom.graph_projections` stays for it. A rollback is the full stop's
     restore: the marks hold no content, and a process starts with none in flight.
     `tests/unit/test_traverse_reads_own_graph_writes.py` checks each authority's marks,
     and `tests/integration/test_graph_marks_postgres.py` checks two processes' layouts
     on one Postgres; the mixed-version gate does not check this rule.
247. **Document writes record their sections and anchors** (`loom.document_parses` and
     `loom.document_anchors`, migrations `219_document_parses.sql` and
     `220_document_anchors.sql`): nothing is gated. N writes a parse record and anchor
     rows for each document it publishes or deletes, under the source's claim; N-1 writes
     neither and reads neither. A document N-1 wrote last keeps the record of its last
     N write, or none: its outline answers `anchors_current: false` (or no anchors) until
     N writes it again, and a delete N-1 serves leaves its record and rows behind until N
     writes the address. N's `knowledge.add`, `upsert` and `bulk_add` answers carry
     `anchor_warnings`, its `knowledge.list` entries their count and its outline the
     anchor fields, which N-1's lack. A list entry carries a count above 0 whatever
     `fields` names, so no reader names the field, which N-1 refuses with a 422. N-1's
     erasure has no step for the two tables, so an erasure it completes leaves their rows
     in its scope: `loom erasure-re-verify --completed-since <rollout start> --resume`
     deletes them (the versions written before the saga's census: a namespace's, and for
     a user every such version of each key holding one of theirs, so a document written
     since keeps its own) and counts them again. A rollback leaves both tables, which N-1
     ignores.

248. **Frontmatter properties are served and filtered** (no migration; the
     `properties` column of rule 247): N's `knowledge.get` answers `properties`, its
     `knowledge.list` rows carry them whatever `fields` names, and its `knowledge.add`,
     `upsert` and `bulk_add` answers carry `properties_skipped`; N-1's lack all three,
     and each has a default on the wire, so a generated SDK of N decodes N-1's answer with
     `properties` null. N-1 names `property_equals` in `ignored_args` and answers the
     list unfiltered; the Python and TypeScript SDKs raise `NotAppliedError` on such an
     answer. A document last written by a build without parse records (rule 247) keeps
     the record of its last write by a build with them: its list row serves `null`, and
     it matches no filter, from the time its text changes until N writes it again. N-1
     records a float property to six decimals (`0.1234567` as `0.123457`, `1e-7` as
     `0`), N every digit of its shortest repr. N reuses the record of unchanged text,
     so a record N-1 wrote keeps N-1's text in list rows and the filter, while
     `knowledge.get`, which reads the document, serves every digit, until N parses the
     document again. A rollback changes no data.

249. **Every erasure deletes, and none tombstones** (no migration): N's saga deletes every
     row of its scope in every table, and its census counts every row of the scope. N-1
     stamps `tombstoned_at` on the soft-delete tables for a request without `purge` and for
     any single namespace, and then counts only the rows a read serves. N records `purge`
     true on every ledger row; its `erasure.request` accepts the removed `purge`, as a field
     or as a key of a namespace list's object, applies nothing from it and names it in
     `ignored_args`. An N dashboard sends no `purge`, so an erasure N-1 serves for it
     tombstones. N-1 resuming a saga N started reads `purge` true and deletes, except a
     single namespace's, which it tombstones. N resuming a saga N-1 started deletes what its
     remaining steps reach. A checkpoint of `memory_embeddings.tombstone` N-1 wrote covers
     only the user's own search rows, where N's step also takes those of the summaries and
     the shared copies; the summaries' search rows go in whichever build's
     `consolidated.tombstone` ran, and the copies' in N's `shared.tombstone`, before the
     copies, so neither is left. When the row records `purge` false, the recovery worker
     also runs again the finished steps that own a table N-1 stamps, so the first attempt
     deletes their tombstones. A saga N-1 completes during the rollout or after a rollback
     leaves its tombstones. Once N serves alone, run `loom erasure-re-verify --purge`, then
     again with `--resume`: for every completed saga that may have tombstoned (its row
     records `purge` false, or it erased a single namespace before the ledger kept a census)
     it counts and deletes the rows of its scope stamped at or before its census, in the
     tables the census counts and, for a namespace, the entity alias map. A row written
     since, served or stamped later, stays. A `memory.delete` tombstones its row on both
     builds. `tests/integration/test_erasure.py`,
     `tests/integration/test_erasure_re_verify_completed_ch.py`,
     `tests/integration/test_erasure_summary_derived_live_ch.py`,
     `tests/unit/test_erasure_census_tail.py` and `tests/unit/test_erasure_detached.py`
     check it, and the mixed-version gate does not check this rule.

250. **The Library guards its writes** (no migration, dashboard only): N's dashboard
     sends `expected_revision` on each Library write of one document, `0` on an add and
     on a delete that finds nothing live, and reads a revision, its `ingested_at`, title
     and tags with a `knowledge.get` of one line (`lines`). An N-1 replica ignores the
     guard on `knowledge.add`, `upsert`, `delete` and `update_metadata` (rule 238), stores
     the write and answers without `outcome`, which N's dashboard reads as stored: while
     N-1 serves, an add can replace the document at a taken address and a replace, an
     edit or a delete can land over a revision written since, as from N-1's own
     dashboard. N-1's `knowledge.ingest` already applies the guard. An N-1 replica that
     predates `lines` answers the whole text, of which the dashboard reads only those
     four fields. A rollback serves N-1's dashboard, which sends no guard.

251. **`knowledge.get` answers the description** (no migration): nothing is gated. N's
     `knowledge.get` answers the document's `description` beside its title, tags and
     metadata, so a read-modify-write loop sends it back and its `knowledge.upsert`, which
     replaces the description whole, keeps it. N-1's answers none: a loop that read
     through N-1 sends no description, and either build then stores the document without
     one. A rollback stores nothing N-1 cannot read; the mixed-version gate does not check
     this rule.

252. **The regression suites in Postgres** (`loom.suite_revisions`,
     `loom.suite_result_sets`, `loom.suite_drafts` and `loom.suites_backfill`, Postgres
     migration `037_suites.sql`, whose `loom.suite_sends` no build writes; the `id` column
     of the three ClickHouse suite tables, migration `221_knowledge_suite_ids.sql`): under
     the Postgres authority, N reads and writes the suites in Postgres alone, each write
     one Postgres transaction that holds the namespace's suite lock, and a publish takes
     no KeeperMap claim. Before a process of N serves under the Postgres authority, its
     boot copies once the rows a ClickHouse-only deployment left in the three ClickHouse
     tables (`id` `''`): those of 1.4 under the Postgres authority, which kept the suites
     in ClickHouse, or of a deployment moved from the ClickHouse authority
     (`server/knowledge/app/suites_boot.py`). N-1 writes and reads ClickHouse alone, so
     neither build would serve the other's writes: N is the first release after 1.4,
     whose upgrade is a full stop, so no N-1 process serves beside it, and the copy ends
     before the first process of N serves. N's erasure deletes the ClickHouse rows, then the
     Postgres rows under the namespace's lock taken exclusive (`pg_suites.delete`), so
     neither a write nor the copy brings back a row it erased. Under the ClickHouse
     authority N writes and reads ClickHouse alone, as N-1 does, and the three ClickHouse
     tables stay for it. A rollback is the full stop's restore: the suites written under N
     are in Postgres alone. `tests/unit/test_suite_stores.py` and
     `tests/unit/test_suites_boot.py` check the reads, writes, copy and erasure, and
     `tests/integration/test_suites_postgres.py` checks them on a live ClickHouse and
     Postgres; the mixed-version gate does not check this rule.

253. **Document marks and the anchor worker** (`loom.document_open_marks`,
     `loom.document_marks` and `loom.document_mark_events`, migration
     `222_document_marks.sql`; workers `code_doc_anchors` and
     `code_doc_anchors_reconcile`): nothing is gated. N's writes close and open marks
     under the source's claim, and N's workers follow each trunk's document anchors and
     mark the sections whose code changed; N-1 neither reads nor writes the three tables,
     and its document writes run no anchoring (rule 22). N's reconcile parses again each
     document whose parse record is missing or behind its text, those N-1 wrote last
     included, at the current indexed head: a re-parse of unchanged text raises and
     closes nothing, and a text change only N-1 wrote closes its open parts
     `text_changed` in its writer's name with channel `worker`. The cursors under the
     `code_doc_anchors` state namespace of `loom.code_index_state` and the state keys
     `doc_anchors_checked`, `doc_anchors_pass` and `doc_anchors_written` are N's alone. A
     repository document N's mirror writes carries `repo_commit_changed` and
     `repo_commit_author` metadata, which N-1's mirror writes lack: a mark closed by such
     a write records no commit. N-1's erasure has no step for the three tables:
     `loom erasure-re-verify --completed-since <rollout start> --resume` deletes them with
     the parse records and anchors (rule 247). A rollback leaves the tables, which N-1
     ignores; their open marks stay open until N runs again.

254. **A cell's fingerprint that changes for an unchanged configuration** (no migration): a
     process of a cell serves only while its fingerprint matches its cell's `current` or
     `next` value ([cells](cells.md#the-cells-own-row)), so a release that computes another
     fingerprint for the same configuration is staged first. Before any N process of a cell
     starts, N's `loom cell update --cell <cell> --config <file>`, given a settings file
     that sets nothing (`version: 1` alone), stores N's value of the unchanged configuration
     as `next`: N-1's processes keep matching `current`, N's match `next`, and the router
     routes the issuers of both values. Once no N-1 process runs, the same command's
     `--finish` makes N's value current. An N process that matches neither value names the
     staging command in its gate reason. In this release a cell's bearer issuers leave out
     its end-user issuers and the fingerprint has no `end_user_orgs`, so only a cell with
     `LOOM_JWT_END_USER_ISSUERS_JSON` set computes another value; N's router ignores an N-1
     value's `end_user_orgs`, as any field it does not know. The router runs N first, which
     sends an end-user token by its `org` claim ([the router](cells.md#the-router), rule 3),
     so no end-user token loses its cell when a cell's value drops its issuer, and two cells
     may share an end-user issuer once both have finished. A token for an org placed nowhere
     goes to the first cell, which places the org on itself, where N-1 sent it to the later
     cell that alone listed its issuer: every platform end-user issuer is set on the first
     cell too, and an org placed at its first sign-in lands there. N's
     `loom.org_token_issuers` (Postgres migration `040_org_token_issuers.sql`) gates
     nothing: N-1 neither reads nor writes it, and an org's own issuer verifies on N alone.
     Under [the full stop](../operations/upgrades.md#the-full-stop-from-14) the staging runs
     after the router starts and before the cells' processes, and a rollback restores the
     directory and the cells' stores from that stop's backups, which hold N-1's values.
     `tests/unit/test_cell.py` checks the gate reason and
     `tests/unit/test_cell_fingerprint_reservations.py` the fields; the mixed-version gate
     does not check this rule.

255. **Automatic anchors and the switches that turn them off** (`loom.document_rules`,
     migration `224_document_rules.sql`; `loom.documents.auto_anchors_off`, migration
     `225_documents_auto_anchors_off.sql`): nothing is gated. N-1 neither reads nor
     writes parse records, anchors or marks (rules 247 and 253). N's `namespace.register`
     `document_repo` and `document_auto_anchors`, `update_metadata.auto_anchors`, the
     `code.repo.set_documents` switches and a source's `repo` are fields N-1 does not
     know: it names them in `ignored_args` and stores nothing. Under the ClickHouse
     authority a document write N-1 serves keeps `auto_anchors_off`, which
     `loom.documents` carries through `rmt_carry` (rule 2). Under the Postgres authority
     N-1 commits the head's `row` without the column, which N reads as 0: the document's
     switch is lost and its automatic anchors come back at its next parse, so an
     operator sets it again (`knowledge.update_metadata` `auto_anchors`) once every
     process runs N. The rest N-1 rewrites without them: N-1's
     `code.repo.set_documents` stores the anchor switches at their defaults, which N's
     reconcile applies on its next cycle, and N-1's update of a source drops its `repo`,
     so N's sync retags its documents without one. A sync turn N-1 serves writes the
     documents it adds or changes with the trunk's tag alone and keeps the `repo_applied`
     an N turn recorded, so N leaves them without the source's `repo:<id>` until their
     text changes again: an operator sets a source's `repo` only once every process runs
     N, and clears one set before then (`repo: ""`) once they do, then sets it again
     after the source's next sync turn. An erasure N-1 runs leaves the
     `loom.document_rules` rows in its scope, which hold no document text, and a user's
     name where a repository's documents options record them as a setter, until N's
     `living_documents.delete` step runs for that scope again. A rollback leaves the
     table and the column, which N-1 ignores.

256. **Memory deletions gate their scope; writes take one stripe of each scope** (no
     migration, no setting). A memory deletion (a forget, an erasure's drain) takes a gate
     key for each scope it covers whole, then every one of the scope's 32 refusal stripes
     in one sorted order, holding what it has while it waits; N-1's deletions take the
     same stripes all at once. A write takes one free stripe of each of its scopes (N), or
     the stripes its rows hash to (N-1). Every deletion of either build takes every
     stripe, and every write of either build holds at least one stripe of each of its
     scopes, on the same names, so a deletion and a write of one scope never run together
     in any pairing. N-1 writes do not read gates: a deletion waits for them as for any
     held stripe. A promotion holds its source key's `memory_insert/` fence on the
     ClickHouse authority, so a value write of that key cannot land between its head
     check and its shared send; an N-1 promotion without it relies on both hashing to the
     same stripes. So the write half ships in a release after the one that carries the
     promotion's fence and the ordered deletions. Against an N-1 promotion that holds
     hashed stripes only, an N value write of its key would share no fence 91% of the
     time; against N-1 deletions that take every stripe at once, a busy organization's
     deletions would starve. `_STRIPES` stays 32 in both builds: a deletion of a build
     with fewer stripes would miss a write on a stripe beyond them. A rollback leaves gate
     keys that expire with their lease and that N-1 never reads.
     `tests/integration/test_fence_admission_live_ch.py` checks the mixed pairs.

257. **Knowledge reads serve marks, and repository documents refuse new text**: nothing
     is gated and nothing stored changes. N's `knowledge.search` hits carry `code_state`,
     `code_changed_since`, `code_rev`, `code_moved`, `stale_anchors`, `text_owner` and
     `stale_note`, its answer `code_note`, its `knowledge.get` `text_owner`, `write_note`
     and `stale_sections`, its `knowledge.synthesize` `cited_chunks` a `code_state`, and
     each `anchor_warnings` item of its writes a `text`; N-1 serves none of them, and a
     client reads an absent field as not served. N's `knowledge.add` and
     `knowledge.upsert` that store text with warnings answer a `note` counting them,
     where N-1's `note` is empty. N moves a knowledge hit on a marked section down by
     `memory_search_code_changed_places` and N-1 does not, so the order of the same
     search differs by replica while both serve. N answers 423 `mirrored_from_repository`
     to new text for a repository's document; N-1 stores it as the writer's own document,
     which the mirror leaves alone, and once N serves only a delete gives the address
     back to the mirror, whose next pass writes the file again. An ingest job N-1 queued
     for such a document fails `mirrored_from_repository` when N runs it, and one N
     queued that N-1 runs publishes. N's `loom.agent_events` rows for `knowledge.search`
     and `loom_search` may name `out_marked_sections`, which N-1's never do. A rollback
     leaves nothing behind.

258. **Coverage lookups and collection take-up** (no migration): nothing is gated and
     nothing stored changes. N serves `knowledge.covering`; N-1 answers 404 for it, and
     no agent depends on it. N's `namespace.list_mine` and `collection.list` answer
     `in_sessions` for a collection the knowledge fan-out spans; N-1 answers null or no
     field, which the dashboard reads as stating nothing. N counts a visit
     (`namespace.mark_seen`, which both builds write the same way) as taking up a
     namespace the caller holds no live grant on; N-1 does not, and reads no visit for
     it. Memory reads are unchanged on both. N's `instruction_lines.loaded_path` also
     takes `CLAUDE.local.md`, so N tracks an instruction-file marker there and N-1 does
     not; a ref N writes for one reads the same on N-1. A rollback leaves nothing behind.

259. **Documents in the file hook** (no migration): nothing is gated and nothing stored
     changes. N's `memory.for_file` takes `include_documents`, `document_token_budget`
     and `session_document_tokens` and answers the documents fields; N-1 ignores the
     three, names them in `ignored_args` and answers none of the fields, which a plugin
     reads as no documents (the SDKs raise `NotAppliedError` for `include_documents`).
     A hook's two reads can land on different builds, so one file read may show
     documents and the next none until the rollout ends. N's `loom.agent_events` rows
     for `memory.for_file` may carry `out_documents_shown`, `out_document_tokens`,
     `out_document_marks`, `out_document_sections` and the argument
     `session_document_tokens`; N-1's never do. A rollback leaves nothing behind.

260. **Confirm and the marks a write closes**: nothing is gated and nothing stored
     changes. N's `knowledge.update_metadata` takes `confirm`, `note` and
     `client_channel`; N-1 names them in `ignored_args`, closes no mark and answers no
     `confirm_results`, which `APPLIED_FIELDS` names as the proof, so the SDKs raise
     `NotAppliedError`. N's write answers carry `marks_cleared` and `marks_open`, its
     `knowledge.outline` `mark` and `document_marks`, its single-document
     `knowledge.inspect` `stale_history`; N-1 serves none of them, and a client reads an
     absent field as not served. N records the client channel of a close (`mcp`, `http`,
     `worker`, or the one an HTTP client states) where N-1 records `worker` or nothing;
     a history reads both. N stores a person's close through `cli_unattended` in a
     `part_closed` event's `closer` as `agent`; N-1 knows no such channel and stores
     every person's close as `person`. A confirm's anchor versions (anchored again, or
     muted with `muted_at`) are rows of `loom.document_anchors` (rule 247). A rollback
     leaves nothing behind.

261. **File hook plugins ahead of the server** (no migration): nothing is gated and
     nothing stored changes. The Claude Code and Codex plugins send `include_documents`,
     `document_token_budget` and `session_document_tokens` on every `memory.for_file`; a
     server without the documents leg names them in `ignored_args` and answers no
     documents fields, and the plugin then prints the memory block it printed before,
     with no section, no edit line and no documents-off notice. While N-1 and N serve
     side by side, one read may show sections and the next none. What a session was
     shown lives in the plugin's own session state (`doc-context`), so a rollback of
     either side leaves nothing behind.

262. **A run row N-1 writes again stores no summary or requirements** (migration
     `226_agent_runs_summary.sql`): nothing is gated. N-1 serves a `run.begin` that
     carries `requirements` and a `run.complete` that carries `summary`: it stores
     neither and names the field in `ignored_args`. A `session.brief_save` that carries
     `run_id` it accepts silently, since its input declares `run_id` as an identity
     field: it stores the brief, names nothing and fills no summary. N-1's MCP transport
     also stamps the session's run into a brief save that names none, which N-1 ignores
     and N does not do. The run ledger is rewritten whole on a grade, a `run.begin` sent
     again, a close and the idle close, and N-1 writes the row without the two columns,
     so after any N-1 write they read `''` and `[]` (rule 217). The next brief save under
     the run on N starts the summary again from that save's additions, and a `run.begin`
     sent again to N with the requirements stores them; otherwise the requirements of a
     run N-1 rewrote stay lost. N reads a stored value that does not parse as none.
     N-1's idle close writes one version above the row it read, as N's brief fill does,
     so a fill from the same row ties with it and a fill after that one lands above it:
     the run may read `active` again until the next sweep closes it, or the fill's
     additions are lost.
     Erasure is unchanged: `agent_runs.delete` removes the row with both columns. A
     rollback leaves the columns, which N-1 neither reads nor writes.
     `tests/unit/test_run_writers_carry_columns.py` checks that every writer of N carries
     them; the mixed-version gate does not check this rule.

263. **The stale list and check state**: nothing is gated and nothing stored changes.
     N-1 does not know `knowledge.list`'s `stale`, `repo` and `mine`: it names them in
     `ignored_args` and lists every document, so a client reads a stale list only from
     an answer whose `ignored_args` names none of them. N-1 refuses
     `order: "stale_since"` with 422 `VALIDATION_FAILED`, and N refuses a `stale_since`
     cursor sent with another order as `CURSOR_ORDER_CHANGED`; a cursor of either order
     N-1 made reads on N, and N-1 refuses a `repo` list's cursor, which N binds to the
     repository. N's list rows carry `text_owner`, `marks`, `tracks_code_in`,
     `steward` and `responsible`, and its answer `checked` and `mine_note`, whatever
     `fields` names, so a reader never names them in `fields`, which N-1 refuses. N's
     `knowledge.inspect` answers `anchors`, `repositories` and each listed document's
     `anchors` and `marks`, and the stewardship item of each `stewardship.list`,
     `stewardship.get`, `stewardship.assign` and `stewardship.review` answer carries
     `open_marks`; N-1 serves none of them, and a client reads an absent field as not
     served. N-1's `namespace.worklist` names `stale_section` in `unknown_kinds`. A
     reminder N-1 posts has no `stale_sections` and `stale_sections_oldest_days` keys
     and is not posted for an old mark alone; the week's create key is the same, so the
     fleet posts one reminder a week either way. A rollback leaves nothing behind.

264. **Repository-document notices and the terminal commands that confirm**: nothing is
     gated and nothing stored changes. N's `code.repos` `documents` carries `repo_id`,
     `can_enable`, `notice` and `enable_effects`; N-1 serves none of them. Against an
     N-1 answer `loom docs enable` says the server does not support it and exits 2
     before it asks or writes, `/loom-setup` prints no notice, a `loom docs` command
     whose target is a path with `--repo` exits 2 in place of addressing
     `repo-doc:<repo_id>:<path>`, and a file of the checkout is read as a source_uri.
     `loom docs stale` and `confirm` call only fields of rules 260 and 263, and exit 2
     on an answer that did not apply them. A rollback leaves nothing behind.

265. **The refusal twin** (Postgres authority; no migration, no setting and no gate): each
     page of N's `memory.refusals` and `memory.refusals.delivered` also writes its refusal
     rows to ClickHouse's `loom.memory_refusals` once its Postgres transaction has
     committed, before the step's checkpoint, and each page of N's `pg_memory.delete` before
     it commits, since that commit removes the history its refusals come from. N's
     `loom reconcile --restored postgres` copies the rows of each erasure it lists, and of
     each abandoned since the point or left pending by a replay, back into Postgres before
     any step runs again. The table is migration 115's, which N-1 writes only under the
     ClickHouse authority and does not read under the Postgres one, so N's rows change
     nothing N-1 serves. A page N-1 captured has no twin row: after a Postgres restore to a
     point before N first ran, an erasure N-1 completed after that point loses its refusals
     as rule 153 says, until no restore point predates the upgrade. Under [the full
     stop](../operations/upgrades.md#the-full-stop-from-14) that holds for every erasure a
     1.4 process captured. Nothing writes the twin again after a ClickHouse restore: its
     reconcile's captures record only what the restored ClickHouse holds, so a memory
     written and erased after that restore's point has its refusals in Postgres alone, and a
     later Postgres restore to a point between that write and its erasure loses them as rule
     153 says. `tests/unit/test_memory_refusals.py` checks a page's order (its commit, its
     twin rows, then the next page; the twin rows of a page of `pg_memory.delete` before its
     commit) and the rows a copy reads, `tests/unit/test_restore_reconcile.py` that the copy
     runs before any erasure and that its failure runs none, and
     `tests/integration/test_restore_reconcile.py` an erased value refused again after a
     Postgres restore; the mixed-version gate does not check this rule.

266. **Hidden passages marked on chunks and left out of agent reads**
     (`loom.chunks.hidden_reason`, `hidden_passage`, `hidden` and
     `loom.documents.hidden_checked`, `hidden_json`, migration
     `227_hidden_text_marks.sql`): nothing is gated. N-1 reads no extractor mark, so it
     stores none: its chunks take the defaults (`hidden = 0`), and its search legs and
     reads ignore the columns. While both serve, an N-1 replica serves the passages of a
     document N ingested to agents, in search, reads, downloads and the file hook's
     section text; a rollback after marks exist does the same until the documents are
     written by N again. A text write N-1 serves over a document with spans keeps
     `hidden_json` through `rmt_carry` onto the new text: N verifies each span by its
     position and passage hash at every read, and serves the stored text when they do
     not hold (counted in `loom.knowledge.hidden_spans_stale`). An N-1 move writes the
     destination's row without `hidden_json` while its chunk copy (`SELECT *`) keeps the
     chunk marks. N writes no vector index row for a hidden chunk; N-1's index fill, its
     fill of a document's versions and a move's index copy write one for each hidden
     chunk they find. N's keyed read leaves those chunks out again (`hidden = 0`), so
     they serve nothing, but each takes a candidate place a default search then drops,
     which costs a spare key or a fallback to the scan, and
     `knowledge.vector_search_status` counts it in `chunks_indexed` and not in
     `chunks_live`. They stay until their version retires and the build counts them
     dead, or until the namespace's index is built again once N serves alone:
     `loom knowledge vector-search set --namespace <ns> brute_force --apply`, then the
     same with `hnsw`. N parses at `PARSE_VERSION` 3 and its reconcile parses every
     record written at 2 again; a document without spans parses to the same record (its
     spans are a parse input only when it holds some), so the two builds agree on every
     document N-1 can have written. While both serve, N-1 and N each parse again, in
     turn, a document N wrote with spans: N-1's digest of the parse inputs leaves the
     spans out, and it parses the text with the passages in, so a heading a passage holds
     can open a section and an anchor declared or a name cited in a passage is read. N
     trusts that record until its reconcile parses the document again. Its file hook
     prints the pointer, not the text, of a section whose spans do not verify over its
     slice, but the passage's heading line names that section in the hook's line, the
     pointer and `knowledge.covering`, and `knowledge.covering` serves the anchors N-1
     read in passages. N's `include_hidden` on get, outline, search,
     synthesize and grep is a field N-1 does not know: it names it in `ignored_args` and
     serves the stored text, and `APPLIED_FIELDS` names it, so the SDKs raise
     `NotAppliedError`. N's `hidden_omitted`, `hidden_note`, `hidden_passages`, a hit's
     or a grep line's `hidden`, `ops.capabilities` `extractors` and
     `hidden_text_unchecked` and the `extractor_hidden_text_missing` problem are absent
     from N-1's answers, and a client reads an absent field as not served. A rollback
     leaves the columns, which N-1 ignores.

267. **Identity decisions and the alias map's projection** (migration
     `228_entity_decisions.sql`): nothing is gated. N-1 ignores `loom.entity_decisions`,
     and its inserts into `loom.entity_canonical_map` fill the `by_canonical` projection
     as N's do, since ClickHouse keeps a projection on every insert. In this release only
     `loom instance import` writes decisions. An erasure N-1 runs knows neither the
     decisions nor the `entity_names.prune` step: a namespace erasure leaves the
     namespace's decisions, and a user erasure leaves the user's principal and words on
     the decisions they made or revoked, and in the alias map the names only their rows
     held, as an erasure did before this release. A completed saga is not run again by
     `loom erasure-re-verify`, so where an import landed decisions while N-1 served, file
     those erasures again once every process runs N: that reaches the decisions, not the
     names of rows already gone. An instance bundle is version 2, with an
     `entity_decisions` section: each build refuses the other's bundle, naming its
     version, and the operator exports again from a source on N
     ([consolidation](../operations/consolidation.md)). A rollback leaves the table and
     the projection, which N-1 ignores.

268. **A declared class on extracted facts** (`source_class` on
     `memory.set_from_messages`, setting `memory_extract_declared_source_class`, default
     off; no migration): N stores every fact the request extracts with the declared
     downgrade, and its queued payload carries the field. N-1 does not know it: a
     request N-1 serves, and a payload an N-1 worker replays, store the facts
     `extracted`, a promotion over the `imported` that `loom ingest-transcript`
     declares. So N answers a request that declares one with 422 `VALIDATION_FAILED`
     (`detail.reason` `declared_source_class_off`) while the setting is off, and
     `loom ingest-transcript --extract` then holds back the turns it was to extract and
     exits with code 4. N-1 refuses nothing: it drops the field it does not know and
     queues the request, whose facts it stores `extracted`, and extracts the turns
     removed from the session's thread that N leaves out. `APPLIED_FIELDS` names the
     field, so the Python and TypeScript SDKs raise `NotAppliedError` on that answer;
     the import, which posts without the SDK, reads `ignored_args` itself. The import
     checks `ops.capabilities` before it starts, and holds back every session to extract
     when N-1 answered it, so this reaches one call only when an N replica answered that
     check and an N-1 replica took the call: the import names that call's queue id,
     whose facts carry its `import-batch:` tag, writes that window's turns, holds back
     the rest as on the refusal, and exits with code 4 even when no window was left to
     hold back. While the namespace does not record conversations, N refuses a request
     that declares `imported` with 422 `VALIDATION_FAILED` (`detail.reason`
     `logging_disabled`), and the import stops before it writes that window's turns. N-1
     queues the request, the import's next turn write is refused, and the run after
     recording is back on extracts that window a second time. An import without
     `--extract` sends no `memory.set_from_messages`, so it runs the same on N-1 and N.
     Turn the setting on once no N-1 replica or worker runs, and off before a rollback;
     a payload queued while it was on replays on N with its class whatever the setting
     says. A rollback with such payloads still queued lets an N-1 worker store them
     `extracted`. `tests/unit/test_observation_provenance.py` checks N's side, and
     `tests/unit/test_cli_ingest_sessions.py` the import's; the mixed-version gate does
     not check this rule.

269. **Pages built from other documents** (`loom.document_links` and
     `loom.document_link_targets`, filled by `document_link_targets_mv`, migration
     `229_document_links.sql`): nothing is gated. N's `knowledge.add`, `knowledge.upsert`
     and `knowledge.bulk_add` entries take `derived_from`; N-1 names it in
     `ignored_args`, stores the text with no link and answers no `sources_linked`, which
     `APPLIED_FIELDS` names as the bulk proof, so the SDKs raise `NotAppliedError`. N-1
     runs no link effects: a source N-1 revises or deletes marks no page until N's links
     leg of `code_doc_anchors_reconcile` observes the edges naming it (its next cycle),
     and a page N-1 deletes or moves keeps its edges, inert, since effects skip a page
     that is not live and a move by N-1 carries none. N's delete closes a page's source
     mark `document_deleted` whether or not the page holds anchors, and N-1's restore
     reopens what a delete closed only when that delete tombstoned anchor rows less than
     six days before (N's reopens the source mark after any delete): a page without
     anchors that N deleted and N-1 restores comes back with no open source mark
     while its edges keep their `revised` or `deleted` state, and the links leg raises a
     part only on a change it observes in a source. Until one of its sources changes
     again, or the page is rebuilt from its sources' live text, N serves it with
     `freshness.source` `unchanged` and no built-from note, though its `derived_from`
     lists those sources `revised` or `deleted`. N-1 refuses a confirm entry that
     names `seen_source` or `mark_id` (it reads one with no `seen_commit`) and stores
     nothing, so `loom docs confirm --seen-revision` or `--mark` exits 2 with that
     refusal. N serves `derived_from` on `knowledge.get` and `knowledge.inspect`,
     `derived_into` on `knowledge.inspect`, `derived_from_changes` on a hit, and a
     built-from state in `freshness.source`; N-1 serves none of them. The `links` cursor
     under the `code_doc_anchors` state namespace of `loom.code_index_state` is N's
     alone. N-1's erasure has no step for the two tables:
     `loom erasure-re-verify --completed-since <rollout start> --resume` scrubs and
     deletes them (rule 247). A rollback leaves the tables, which N-1 ignores; their
     source marks stay open until N runs again.

270. **A commit takes its namespace's generation row last** (no migration, no setting):
     under the Postgres authority N's commit locks its heads first and the namespace's
     generation row in its one write statement, only while the row holds the generation
     the commit judged; a commit that judges again holding the row takes its heads
     without waiting (`NOWAIT`), so no N transaction waits for a head while it holds the
     row. N's redaction and erasure page lock their heads before the row too. N-1's
     commit, redaction and erasure page take the row before the heads, so an N-1 and an
     N transaction of one namespace can each hold what the other waits for; Postgres
     then aborts one (`40P01`), which answers 503 `POSTGRES_UNAVAILABLE` with nothing of
     it committed. N is the first release after 1.4, whose upgrade is a full stop, so no
     N-1 process commits beside it, and N retries no deadlock. Under the ClickHouse
     authority nothing changes. A rollback is the full stop's restore: the rows are the
     same, and N-1 reads the generations N advanced.
     `tests/integration/test_pg_commit_generation.py` checks N's order; the mixed-version
     gate does not check this rule.

271. **Reading order is served by N only** (no migration): nothing is stored. N-1 names
     `order` in `ignored_args` and answers `code.review_brief` in the stored order, with no
     `steps` in its symbols section and no `order` field; the Python and TypeScript SDKs
     raise `NotAppliedError` on such an answer, and a client that calls the op directly
     checks `ignored_args` before it reads the steps. N answers a request without `order`
     as N-1 does. A rollback changes no data; the mixed-version gate does not check this
     rule.

272. **The document check** (`loom.document_parses.md_links` and `md_links_cut`,
     migration `230_document_parses_links.sql`): nothing is gated. N parses at
     `PARSE_VERSION` 4 and stores the Markdown links a document check follows, and
     whether the text holds more than it keeps; its reconcile re-parses every record N-1
     wrote at 3, quietly, and N-1 never re-parses a record down, since it compares with
     `<`. A record N-1 writes holds no links: N's
     `document_link_broken` reads links only from a record at 4 or later and counts every
     other document in `skipped` as not checked, never as clean, until N's reconcile
     parses it again. N-1 does not know `knowledge.inspect`'s `finding` and
     `sample_cursor`: it names them in `ignored_args` and answers the whole report, and
     `APPLIED_FIELDS` names both, so the SDKs raise `NotAppliedError`. N's findings
     carry the five document-check codes with `sections`, `next_sample_cursor` and
     `repositories`, and its `repositories` totals `precision`; N-1 serves none of them,
     and a client that needs a code reads its absence from `coverage` as not checked. A
     rollback leaves the columns, which N-1 ignores.

273. **Settling an edge's upstream note, and a decision's dependencies** (`reaffirm` and
     `successor_key` of `memory.link`, `depends_on` of `decision.record`, the dependency
     edges `decision.chain` walks): nothing is gated, nothing new is stored and no
     migration runs. N-1 names `reaffirm` and `successor_key` in `ignored_args` and stores
     the call as a plain link at `to_key`: the edge's explanation, evidence and confidence
     become the call's, which a re-affirm leaves empty, and its author becomes the caller.
     The new write time still settles the note. N-1 names `depends_on` in `ignored_args`
     and records the decision without those edges. `APPLIED_FIELDS` names the three
     fields, so the Python and TypeScript SDKs raise `NotAppliedError` when the call set
     one. A `keep_call` sent through MCP `loom_op` passes no SDK: the caller reads
     `ignored_args` in the answer, and sends a re-point again, which N moves to the
     successor with the fields N-1 stored. A `decision.record` sent again restates the
     decision and writes the edges. N-1 answers none of the new answer fields
     (`watches_upstream`, `notes_settled`, `upstream_not_live`, `upstream_unknown`,
     `repointed_to`, `kept_old_edge`, `depends_on_linked`, `depends_on_unknown`), and a
     client reads an absent field as not served. N-1's `decision.chain` walks a
     `derived_from` edge with its `from_key` upstream and skips `depends_on` edges; N walks
     both from the key that rests on them to its upstream. N-1 still folds the relation
     `from` onto `derived_from`, an edge N watches; N stores `from` as its own verb. A
     rollback leaves the edges, which N-1 reads as before; the mixed-version gate does
     not check this rule.

274. **A person's review of hidden passages, and the recheck of earlier documents**
     (`loom.documents.hidden_visible`, `hidden_visible_by`, `hidden_visible_at`,
     `hidden_reviewed`, migration `231_hidden_text_review.sql`): gated on the fleet.
     `knowledge.update_metadata hidden_visible` and `knowledge.ingest recheck_hidden`
     answer 503 `OVERLOADED` (`reason: rollout_incomplete`, `retry_after_s` 30) until
     every live replica runs migration 231 (`machines.fleet_at`). Without the gate an
     N-1 replica would serve a shown passage as hidden and its next write would drop the
     choice, and an N-1 worker would read a recheck job as an upload and publish a new
     revision. N carries the four columns as sticky on every write. After a rollback, a
     version row N-1 writes keeps them under the ClickHouse authority (`rmt_carry`, rule
     2), so N serves the choice again once it is back; under the Postgres authority N-1
     commits the head from the columns it knows (rule 38), which drops them, and the
     passages read as hidden again, which fails closed. N's `knowledge.list`
     `holds_hidden_text` and `hidden_not_checked` are fields N-1 names in `ignored_args`
     and lists every document; `APPLIED_FIELDS` names them, so the SDKs raise
     `NotAppliedError`, the dashboard drops its filter and says so, and
     `loom docs recheck-hidden` exits 2 on such an answer, on a 422 whose `errors` say
     `upload_id` is missing and on `rollout_incomplete`. N's list fields
     `hidden_checked`, `holds_hidden_text`, `hidden_new_since_review` and
     `hidden_reviewed_by` ride a row unasked when set, and the dashboard never names
     them in `fields`, which N-1 refuses for a name it does not know; they and
     `knowledge.inspect` `hidden_text` are absent from N-1's answers, and a client reads
     an absent field as not served. A rollback leaves the columns, which N-1 ignores.

275. **The worklist's upstream changes** (the `upstream_changed` kind and `upstream_key` of
     `namespace.worklist`, `staleness.upstream_flagged`, `upstream_flagged_lower_bound`
     and `upstream_edges` of `memory.health`, `dependents_total` of `memory.backlinks`):
     nothing is gated, nothing is stored and no migration runs; every answer is read from
     the edges and versions both builds write. N-1 does not know the kind: it names it
     in `unknown_kinds` and answers no total for it, and
     `loom worklist --kind upstream_changed` exits 1 on that answer. It names
     `upstream_key` in `ignored_args`, and `APPLIED_FIELDS` names the field, so the
     Python and TypeScript SDKs raise `NotAppliedError`. The three staleness fields and
     `dependents_total` are absent from N-1's answers, and a client reads an absent field
     as not served. A rollback leaves nothing behind; the mixed-version gate does not
     check this rule.

276. **Replaces links** (no migration, `PARSE_VERSION` 5): nothing is gated. N's
     `knowledge.add`, `knowledge.upsert`, `knowledge.update_metadata` and
     `knowledge.bulk_add` entries take `replaces`, and `knowledge.list` takes
     `exclude_replaced`; N-1 names them in `ignored_args` (an entry's field is dropped
     unnamed), links nothing and answers no `replaces_linked`, which `APPLIED_FIELDS`
     names as the bulk proof, so the SDKs raise `NotAppliedError`. N-1 parses at
     version 4 and makes no frontmatter edge; N's reconcile leg re-parses those records
     (`parse_version < 5`, never `!=`, so N-1 never re-parses N's down) and makes them.
     An N-1 edit that drops a frontmatter key leaves its edge: a parse over a record of
     an older version (the reconcile's, or N's next write's) reads the document's edges
     whatever the text names, so that edge ends there.
     N-1 runs no replaces effects: a mark N-1 opens on a replaced document stays open
     until N's links leg closes it `replaced`, and a replacer N-1 deletes keeps its
     edges until the links leg ends them, while N's reads skip a replacer that is not
     live. N-1 reads a `replaced` close as A2 wrote it. N serves `replaced_by` on hits,
     `knowledge.get`, list rows and a `replaced` close of a mark's history, `replaces` on
     `knowledge.get`, `link_warnings` on write answers and the `document_replaced`
     guidance reason; N-1 serves none of them. A client built from a closed enum of
     reasons reads `document_replaced` once regenerated, and an older Rust client fails
     to parse a hit that carries it. A rollback leaves the edges, which N-1 reads as
     inert rows.

277. **The Library shows built-from pages, replacements and properties** (no migration):
     N's dashboard sends `property_equals` and `exclude_replaced` on `knowledge.list`
     when a property filter or Hide replaced is on, and `replaces` on
     `knowledge.update_metadata` from Replaces…. An N-1 replica names them in
     `ignored_args`, and the dashboard shows that the server does not support the field
     in place of the rows (on a later page too: N-1 takes N's list cursor) or the saved
     list. N-1 serves no `derived_from`, `replaces`, `properties` or `replaced_by` on
     `knowledge.get`, no `derived_into` on `knowledge.inspect` and no source marks, so
     the document view shows no Built from, Built into or Properties panel, no Replaces…
     action and no built-from callout for its answers. A rollback serves N-1's
     dashboard, which sends none of them.

278. **A move carries its row's watched edges and keeps its notes** (the lineage marker
     `\nmoved:{...}` at the end of the destination's `source_trace`, `duplicate_of` on the
     tombstone of a `keep_redirect: false` move, and the move's new answer fields):
     nothing is gated and no migration runs. N-1 moves a row without the edges out of its
     old key and without the marker, and its tombstone names no destination. N reads such
     a move as a departure: the rows resting on the old key read the source as `retired`,
     naming the destination as its successor when the redirect does, and the moved row
     rests on nothing until its `keep_call` re-points it. N-1's `caller_trace` does not
     refuse the marker: while N-1 serves, a caller can store a trace that names another
     row of its namespace as its source, and N reads that row's history as the forged
     row's own, which changes only the notes of rows resting on the forged row. N-1 does
     not cut the marker from a trace: its exact `source_trace` filter of `memory.list` and
     `memory.apply` does not match a row N moved with the marker, a redaction N-1 serves
     does not reach a profile row N moved with it (the same redaction run again on N
     does), and its answers serve the trace with the marker, which N refuses when a
     client sends it back. N-1's `memory.restore` of the tombstone of a
     `keep_redirect: false` move keeps its `duplicate_of`: the restored row is live and
     `memory.get` answers `duplicate_of` naming the moved row and
     `conflict_verdict: "duplicate"` until a `memory.set` writes the row again, or a
     delete and a restore on N. N-1 answers none of `edges_carried`, `edges_refreshed`, `old_edges_kept` and
     `rows_sharing_edges`, and a client reads an absent field as not served. A rollback
     leaves the copied edges, which N-1 reads as plain edges, the markers, and the
     tombstones' `duplicate_of`; the mixed-version gate does not check this rule.

279. **Content checks and the switch that keeps a document out**
     (`loom.documents.check_off`, `loom.document_parses.content_bytes` and
     `section_bytes`, migration `232_document_check_columns.sql`): nothing is gated. N
     parses at `PARSE_VERSION` 6 and stores the UTF-8 size of each document and section;
     its reconcile re-parses every record N-1 wrote at 5, quietly, and N-1 never re-parses
     a record down. A record N-1 writes holds no sizes: N's `document_over_budget` and
     `section_over_budget` read sizes only from a record at 6 or later and count every
     other document in `skipped` as not checked, never as clean, as for links (rule 272).
     N-1 does not know `knowledge.inspect`'s `document_budget_bytes` and
     `section_budget_bytes` or `knowledge.update_metadata`'s `check`: it names them in
     `ignored_args` and stores nothing of them, and `APPLIED_FIELDS` names all three, so
     the SDKs raise `NotAppliedError`. On ClickHouse, N-1's version writes keep
     `check_off` (rule 2). Under the Postgres memory authority, the head row of a write
     N-1 commits holds no `check_off`, so N serves the document with the content checks
     on again: its near-duplicate and budget findings return, nothing is refused or
     exposed, and `check: false` set again after the rollout holds
     ([upgrades](../operations/upgrades.md)). `loom-check: false` frontmatter is read from
     the text and holds once N parses it. N's findings carry the three new codes and each
     section's `group` and `boilerplate`; N-1 serves none of them, and a client reads a
     code's absence from `coverage` as not checked. A rollback leaves the columns, which
     N-1 ignores.

280. **A run's live state is written by N only** (`loom.run_state`, migration
     `233_run_state.sql`): N-1 drops `repo`, `branch`, `head_sha`, `base_commit`,
     `task_id` and `presence` on `run.begin` and names them in `ignored_args`, answers 404
     to `run.progress`, and never writes `loom.run_state`: a run N-1 begins has no
     live-state row, and N-1's `run.complete` and idle close leave the row of a run N
     began `active`. N reads a run's status from `agent_runs`, which both builds write,
     so such a run reads closed. N's `run.progress` on a run with no live-state row writes
     one from the run row, with `presence` `off` and the caller as the run's person:
     `agent_runs` holds no actor, so for a run N-1 began the first writer of the namespace
     that reports its state owns its turn and wait state. That writer already holds the
     writer role on the namespace, and only the session's own client knows the run id; a
     re-begin on N keeps the stored person. A client that sends the new `run.begin` fields
     reads `ignored_args` to tell an answer of N-1. N-1's erasure has no step for
     `loom.run_state`: `loom erasure-re-verify --completed-since <rollout start> --resume`
     deletes the rows in its scope. A rollback leaves the rows, which N-1 neither reads nor
     writes and which expire 30 days after their last write. N-1 also stores a
     requirement's text, a close's summary and a brief's items as sent, where N masks
     credentials and empties a blacklisted text: a run row N-1 wrote keeps those texts
     until a `run.begin` with requirements or a `run.complete` with a summary on N
     replaces them.
     `tests/unit/test_run_progress.py` checks the row a report writes for a run with none;
     the mixed-version gate does not check this rule.

281. **A knowledge job is held by its row's lease** (Postgres migration
     `049_knowledge_job_leases.sql`, `loom.knowledge_jobs.lease_until`): under the Postgres
     authority N's run claims a job Postgres holds by its `lease_until` and `lease_token`
     alone and takes no KeeperMap lease on the job's id; a job only ClickHouse holds runs
     under a `loom.leases` row on its id. N-1 takes the KeeperMap lease and raises the
     token without reading `lease_until`, so an N-1 run and an N run could hold one job at
     once. N is the first release after 1.4, whose upgrade is a full stop, so no N-1 run
     is beside it, and the migration leases each processing job for the job lease's TTL
     from N's first boot, as a stopped N-1 run's KeeperMap key held it. Under the
     ClickHouse authority nothing changes. A rollback is the full stop's restore: N-1
     ignores the column. `tests/integration/test_knowledge_job_leases_pg.py` checks N's
     leases; the mixed-version gate does not check this rule.

282. **A checkout's texts and the curator's document-check counts**: nothing is gated and
     nothing stored changes shape. N-1 does not know `knowledge.inspect`'s `check_texts`:
     it names the field in `ignored_args` and answers the namespace's report with no
     `check_results`, and `APPLIED_FIELDS` names it, so the SDKs raise `NotAppliedError`
     and `loom docs check --changed` and `--local` exit 2. An N-1 curator pass stores no
     `knowledge.<code>` key in `loom.namespace_finding_counts`: `namespace.findings_history`
     on N reads that day's keys as not counted, never as zero, and on N-1 serves a
     `knowledge.` key N stored with an empty meaning. The dashboard's Library Checks and
     the repository card's Check documents call only fields of rules 272 and 279, and
     read a code a report does not run as not checked. A rollback leaves the stored keys,
     which N-1 serves as above.

283. **Token subjects and role maps that N refuses** (no migration): N answers 401
     `AUTH_INVALID` to a token whose `sub` is empty or blank or starts or ends with
     whitespace, and to one whose `ns_roles` is present, is not null and holds no entry
     (an empty object, or an empty, zero or false value of another type); N-1 admits
     both. No product path mints such a token unless an operator types such a subject,
     which `loom mint-token --subject` signs as typed on N-1, so no gate holds the
     rollout. The refusal holds once no N-1 replica serves, and a rollback lifts it.

284. **A Slack source** (`237_slack_source_gate.sql`, no statement). N-1 knows no
     `slack` kind: its `knowledge.source.add` refuses the kind (`BAD_KIND`), and a
     registry row N writes for one has `kind` empty, the kind in `source_kind` and the
     credential in `secret_enc`. N adds or updates a `slack` source only once
     `machines.fleet_at` says every live process runs the gate migration (503
     `OVERLOADED`, `retry_after_s` 30 until then), so no N-1 process is live when the
     first `slack` row exists, and N-1 never reads the Slack keys of a sync state
     (`slack_channels`, `slack_config`, `next_due_at` of a Slack turn). N-1's
     `_write_state` keeps keys it does not know, so a turn N-1 runs on a `slack` row
     leaves them as N wrote them. Rolled back to N-1 with `slack` rows stored: N-1's
     sync runs its shared-folder turn on the row, which cannot open the bot token and
     ends `credential_invalid`, writing and retiring nothing; its lists show the source.
     An N-1 process that rewrites a `slack` row (a `mine_decisions` or `repo` switch, a
     rotation) writes `config_json` from its own `options_in`, which answers `{}` for an
     unknown kind, so `team_id` and `backfill_days` leave the row. N keeps a copy in the
     sync state (`slack_config`): its turn, `check`, `rotate`, `update`, `list` and
     `inspect` read `slack_sources.config_of`, which answers the row's values, else the
     copy, else `backfill_days` 0 (nothing before each channel's `read_from` is read);
     the next N `update` or `rotate` writes the config back. `members_notified` and
     `backfill_days` on `add` and `members_notified` on `update` are request fields N-1
     does not know: it names them in `ignored_args`, and the SDKs (`APPLIED_FIELDS`),
     the server CLI and the dashboard report them as not applied. The answer fields
     `channels`, `notice`, `backfill_days`, `participants` and `missing_scope` are
     additive; an older dashboard ignores them.

285. **A document's protection and a namespace's protected prefixes**
     (`loom.documents.protected_by`, `protected_at` and `protected_channel`;
     `loom.document_rules.protected_prefixes`; migration `238_document_protection.sql`):
     turning protection on is gated. N's `update_metadata` `protected: true` and a
     `namespace.register` that adds a prefix answer 503 `rollout_incomplete` until
     every live replica runs migration 238 (`machines.fleet_at`), since N-1 judges no
     agent write against protection. Removing protection or a prefix is not gated. N-1
     names `protected` and `protected_prefixes` in `ignored_args` and stores nothing;
     `APPLIED_FIELDS` names `protected` and `document_rules` as the proof, so the SDKs
     raise `NotAppliedError`. What a document N-1 rewrites keeps depends on the storage
     authority. Under the ClickHouse authority its version row keeps the three columns
     (rule 2), except the copy a move makes, which is a new key. Under the Postgres
     authority N-1 commits a head without them: until ClickHouse holds that version N
     reads the document as unprotected, and a publication N's worker makes stores it
     unprotected (N knows the columns, so nothing carries them); one N-1 makes keeps
     them (rule 2). N's `knowledge.get` and `knowledge.list` rows carry `protected`,
     `protected_by`, `protected_at` and `protected_prefix`, its `update_metadata`
     answers carry the first three, and its `namespace.get` carries
     `document_rules.protected_prefixes` and `document_rules_note`; N-1 serves none of
     them, and a client reads an absent field as not served. A
     rollback leaves the columns and the stored protection, which N-1 enforces nowhere,
     so list what is protected before rolling back
     ([upgrades](../operations/upgrades.md)).
286. **A retired operator entry** (`code.repo.remove` or `code.repo.remove_all` on an
     entry of `LOOM_CODE_REPOS_JSON`; no migration): N records the retirement as a removed `page`
     row in `loom.code_repos`, the row N-1 already reads as a namespace no operator
     entry is listed for. So N-1 neither indexes nor serves the retired entry, and logs
     that a member added the namespace from the page. N-1's `code.repo.remove` refuses
     an operator entry with `REPO_FROM_CONFIG`, and N-1 does not serve
     `code.repo.remove_all`: send either call again through N. N-1's `code.repos`
     answers no `self_service`, which the dashboard reads as on, so it offers the
     retirement and N-1 refuses it as above. N refuses both ops to a token narrowed below
     its namespace; N-1 still serves its `code.repo.remove` to one, so during a rollout
     such a token with ADMIN can retire a page entry there and erase every user's rows in
     its namespace, as it can on N-1 alone. No gate holds the rollout, and a rollback
     keeps the entry retired.
     `tests/unit/test_code_repo_remove.py` checks N's side; the mixed-version gate does
     not check this rule.

287. **Decision provenance is stored by N only** (no migration; three optional fields of
     the built-in `decision` record schema): N-1 names `answered_via` on
     `decision.record` in `ignored_args` and stores the decision without it, so an
     in-session decision a client sends to N-1 is a plain decision. It names
     `namespaces` on `decision.precedents` in `ignored_args` and searches `namespace`
     alone; `APPLIED_FIELDS` names the field, so the SDKs raise `NotAppliedError`, and
     the Python SDK sends it only when it names a namespace. N adds `answered_via`,
     `addressed_to` and `question_id` to a namespace's active `decision` schema on its
     next `decision.record` or `decision.outcome` there. N-1's `ensure_schema` leaves an
     active schema alone, and N-1's record writes, which leave the three fields out,
     pass its validation against the stored field list. A record N-1 writes in a
     namespace N has not evolved holds the ten fields N-1 knows, and N's next write
     there evolves the schema. An outcome N-1 records rewrites the record with the ten
     fields it knows, so a decision N recorded loses its provenance and reads as
     unaddressed with no `answered_via`. N-1 answers none of the new fields
     (`answered_via`, `addressed_to` and `ignored_args` of `decision.record`;
     `namespace`, `answered_via`, `addressed_to`, `question_id` and `record_id` of a
     decision row), which a client reads as no value. N declares `decision.record`
     session content: on a deployment that mirrors sources, N refuses a call without
     session protection, which N-1 admits. Nothing is erased differently. A rollback
     leaves the evolved schema and the records that hold the fields; N-1 validates
     against the stored field list and reads the fields as record fields it does not
     serve. The mixed-version gate checks that a schema the base build registered gains
     the fields and that the base build still records into it.

288. **A tracker source's feed report** (the `feed` row of `loom.code_index_state` under
     `tracker-source:<name>`, no migration): build N's `loom tracker-feed sync` writes
     the row after each run and N's `tracker.source.list` answers it as `feed` on the
     source's row. N-1 writes none and ignores it (its listing takes its own key of the
     namespace by name), so its rows carry no `feed`, which the dashboard reads as not
     known and marks nothing on. A feed host still on N-1 leaves `feed` `null` on N for
     that source until the host is upgraded. A `tracker.source.remove` that N-1 serves
     leaves the row, so a source registered again under that name answers the earlier
     report until its next reported run. A rollback leaves the rows; nothing reads
     them, and N reads them again with their own time.

289. **Checks are recorded by N only** (`loom.run_checks`, migration
     `239_run_checks.sql`): N-1 answers 404 to `run.progress`, or, when it serves live
     state, stores the report's other fields and names `checks` in `ignored_args`; it
     drops `checks` on `run.complete` and names the field there too, so the close is
     stored without its checks. The checks a client reports to N-1 are lost unless it
     reads `ignored_args` and sends them again once N answers, which stores each check id
     once. N-1's `run.get` answers no `checks` or
     `check_runs`, every requirement uncovered and no `repeated_failure` state; a client
     reads a missing field as none. N-1's erasure has no step for `loom.run_checks`:
     `loom erasure-re-verify --completed-since <rollout start> --resume` deletes the
     rows in its scope. A rollback leaves the rows, which N-1 neither reads nor writes
     and which stay until an erasure deletes them. The mixed-version gate does not check
     this rule.

290. **Names stored as written and the blocking index** (migration
     `240_entity_name_keys.sql`): nothing is gated. N stores every name as written in
     `memory.entities`, edges, triples, types, vectors and derived facts; N-1 stores a
     bulk write's names, and the names its projections write, as the map resolves them.
     Both builds resolve names through the identity on read, so a name N-1 stored
     resolved and its spelling N stored as written read as one cluster. N files each name
     it maps under its blocking keys in `loom.entity_name_keys`, before its map row, and
     reads a new name's candidates there; N-1 neither writes nor reads the table, so a
     name only N-1 mapped is no candidate, and N maps a new spelling of it to itself. N-1
     still re-points map rows when a name it sees again outweighs its canonical; N never
     rewrites a map row. N replays a triples failure N-1 recorded with the names it
     resolved (`triples_entity_map`) with the names as written; N-1 replays one N
     recorded, which carries no map, by resolving the names again, as for a failure
     recorded before the map rode the payload. An erasure N-1 runs knows no
     `entity_name_keys.delete` step: a namespace erasure leaves the namespace's keys, and
     a user erasure leaves the keys of the names it removes. A completed saga is not run
     again by `loom erasure-re-verify`, so file those erasures again once every process
     runs N: that reaches a namespace's keys, not the keys of the names whose rows N-1
     already removed. A rollback leaves the table, which N-1 ignores, and the names N
     stored as written, which N-1 reads through the identity as N does.

291. **Agent drafts and the change note** (`loom.document_rules.document_review`,
     `review_set_by`, `review_set_at` and `review_channel`;
     `loom.documents.change_note` and `published_by`; `loom.document_drafts`; migrations
     `241_document_review_policy.sql` and `242_document_drafts.sql`): turning Agent
     drafts on is gated. N's `namespace.register` `document_review: "agent_drafts"`
     answers 503 `rollout_incomplete` until every live replica runs migration 241
     (`machines.fleet_at`), since N-1 publishes an agent's write; turning it off is not
     gated. N-1 names `document_review`, `change_note`, `expected_draft_sha256`, the
     `knowledge.get` `draft` and `draft_id` and the `knowledge.list` `has_open_draft`
     and `my_drafts` in `ignored_args` and drops a bulk entry's; `APPLIED_FIELDS` names
     them, so the SDKs raise `NotAppliedError`. `knowledge.draft_decide` is unknown to
     N-1 (404). N-1 writes no drafts effect: the drafts a revision it publishes
     overtakes read `outdated` everywhere, since every reader derives a draft's state
     from the live head, and the next claimed act on the document stores it. A text
     write by N-1 carries the previous revision's `change_note` and `published_by`
     through `rmt_carry` until N's next text write. N's write answers carry `draft_id`,
     `content_sha256` and `last_decision`, its `knowledge.get` `your_draft`, `draft`,
     `drafts`, `change_note` and `published_by`, its `knowledge.list` `drafts`; N-1
     serves none of them. A rollback leaves the drafts stored and serves none of them,
     and N-1 publishes agents' writes again, so list the namespaces with Agent drafts on
     before rolling back ([upgrades](../operations/upgrades.md)).

292. **The fleet read is served by N only** (`run.active`, no migration): N-1 answers
     404 to it, which a client reads as a server that predates the op. N reads the
     status of each run from its run row, so a run N-1 closed, whose live state still
     says active, lists as closed. Nothing is written, so a rollback leaves nothing
     behind. The mixed-version gate does not check this rule.

293. **A collection's document rules are copied to a new child** (`loom.document_rules`;
     no migration): N's `collection.create` copies the parent collection's rules row to
     the child before its directory row; N-1 copies none, so a child N-1 creates starts
     without rules, as every collection did before. A copy only repeats rules that were
     set through the fleet gate of rule 285 or 291, so no N-1 replica serves by then.
     `collection.document_rules_set` is unknown to N-1 (404), and the dashboard that calls
     it ships with N. N-1 names `knowledge.list` `protected` and `namespace.list_mine`
     `include_review_counts` in `ignored_args`; `APPLIED_FIELDS` names them, so the SDKs
     raise `NotAppliedError`. N's `collection.list` rows carry `document_rules` and its
     `namespace.list_mine` rows `open_document_drafts` and `open_marks`; N-1 serves none
     of them. A rollback leaves the copied rows, which N-1 enforces as rules 285 and 291
     say.

294. **Intents are recorded by N only, and the plugins call `run.intent` only when health
     advertises it** (`loom.run_intents`, migration `243_run_intents.sql`): N-1 serves no
     `run.intent` and answers it 404, reads no `X-Loom-Run-Id` claim, and answers
     `run.get` with no `intents`. A coding plugin calls `run.intent` only while
     `GET /v1/health` answers `run_intent_hook: true` and reads a missing key (an N-1
     answer) as off, and any client treats a 404 from a call that reached N-1 as no
     overlap: an intent is advisory, and the next call on N records it again. N-1's
     erasure has no step for `loom.run_intents`:
     `loom erasure-re-verify --completed-since <rollout start> --resume` deletes the rows
     in its scope. A rollback leaves the rows, which N-1 neither reads nor writes and
     which expire 30 days after a key was last reported. `tests/unit/test_run_intent.py`
     checks the answer of a run with no live-state row; the mixed-version gate does not
     check this rule.

295. **Legal holds** (`loom.legal_holds`, migration `244_legal_holds.sql`): N reads,
     changes and releases holds and places none. `knowledge.legal_hold.place`, and
     `knowledge.legal_hold.update` with `add_targets`, answer 409 `PRECONDITION_FAILED`
     `detail.reason` `holds_not_in_release` (a dry run is answered), and
     `knowledge.legal_hold.list` answers `placement` `not_in_release`. `update` without
     `add_targets` and `release` answer 503 `OVERLOADED` until every server is at
     `LEGAL_HOLDS_MIGRATION` (`machines.fleet_at`). N-1 never reads the table and has no
     hold ops; with no hold placed, its deletes lose nothing. N's erasure step
     `legal_holds.release_erased` has no N-1 counterpart, and a namespace with no hold
     needs none. A rollback below the migration leaves rows nothing reads and held
     documents deletable, so release holds before rolling back. The numbers rule: the file takes
     the number one above the highest on `origin/main` when it merges, never a lower
     unused one, since a lower number would read as reached on an N-1 replica whose
     build carries a higher migration merged earlier. `tests/unit/test_legal_hold_ops.py`
     checks the gates; the mixed-version gate does not check this rule.

296. **Lineage edges of mined decisions** (`loom.decision_sources`, migration
     `245_decision_sources.sql`): nothing is gated. N's extractor writes an edge for each
     decision it records and reads its rows on a document through their edges; N-1 neither
     writes nor reads the table. N's `decision_cascade` worker backfills an edge for every
     standing extractor row without one of its own: a namespace with no edge yet is found
     by a discovery read every six hours, and a namespace is backfilled after a write there
     or every six hours, 2,000 rows a pass. N's extractor writes the same edge for a
     document's rows that have none before it reads its rows there, so a row N-1 mined is
     revised or retired as the extractor's own from N's first run on its document; a dry
     run, which writes no edge, refuses until the edge is there. A frozen row whose
     document was gone at the backfill gets a `kept` edge, which nothing in N releases
     when the document comes back. A row N-1 revises keeps its edge, whose quotes and
     section stay those of N's last run until N mines the document again; a row N-1
     deletes keeps its edge, which names no served row and is replaced when the key is
     mined again. N reads a quote field the JSON lacks as empty, so a later build may add
     fields. N-1's erasure has no `decision_sources.delete` or `decision_sources.scrub`
     step, so an erasure it completes leaves the edges in its scope:
     `loom erasure-re-verify --completed-since <rollout start> --resume` deletes a
     namespace's edges, stamps the other namespaces' edges quoting its documents and, for a
     user, stamps the edges quoting the user's documents, found by `doc_user_id` since N-1
     deleted the documents (rule 249), each up to the saga's census, and counts them again.
     Every rewrite of a stored edge lands only over the version its writer read, and only N
     writes edges. A rollback leaves the table, which N-1 ignores
     ([decision lineage](decision-lineage.md)).

297. **Draft review** (no migration): nothing is gated and nothing stored changes. N's
     `knowledge.list` rows and `namespace.worklist` `stale_section` entries carry
     `open_drafts`, its `knowledge.get` `draft` carries `review` for a writer who names
     it, its `stewardship.list` document items carry `open_drafts`, and its
     `knowledge.inspect` revisions `change_note` and `published_by`; N-1 serves none of
     them, and the dashboard and `loom docs` read an absent field as not served. N-1's
     `namespace.worklist` names `count_only` in `ignored_args` and answers the whole
     worklist, with `document_draft` in `unknown_kinds`, so the Review queue's badge
     counts no document draft from it. A reminder N-1 posts has no
     `document_drafts_pending` and `document_drafts_oldest_days` keys and is not posted
     for a waiting draft alone; the week's create key is the same, so the fleet posts one
     reminder a week either way. A rollback leaves nothing behind.

298. **Commit and PR links are written and resolved by N only** (`loom.code_run_links`,
     migration `246_code_run_links.sql`): N-1 stores the other fields of a
     `run.progress` or `run.complete` and names `commits` and `pr_number` in
     `ignored_args`, so the commits a client reports to N-1 are lost unless it sends them
     again once N answers, which stores each sha once. N-1's `run.get` answers no
     `code`, which a client reads as none. The release carries a migration, so an N
     replica takes the worker lease (rule 6) and only N's `code_pr_history` pass records
     trailers and resolves pending commits. A pull request N-1 synced before the
     hand-over has no trailer marker, and its body is not read again; the run's commits
     still resolve by branch, by head or as a direct push. A commit stays pending for
     its 30 days, so one recorded while N-1 led is resolved by N's next pass. N-1's
     erasure has no step for `loom.code_run_links`, and `loom erasure-re-verify` runs no
     step of a completed saga again, so file an erasure N-1 ran again once every process
     runs N: that deletes the links in its scope. A rollback leaves the rows, which N-1
     neither reads nor writes, and an erasure N-1 completes after the rollback leaves the
     links in its scope too: once N serves again, file again every erasure N-1 ran since
     the rollback. The mixed-version gate does not check this rule.

299. **The one-time identity pass** (the `entity_redecide` worker; no migration): gated
     on rule 290's migration. Its walk starts only once every live replica, in every
     deployment, runs migration 240 or later (`fleet_at`), so no process that maps a name
     without keys or stores a canonical name writes beside it, and the walk sees every row
     N-1 wrote. Two N processes may both run it during a lease handover: every row it
     writes is keyed by its content or a fixed id, a resumed pass starts from the
     furthest cursor either left, and a second runner's delete waits behind the first's
     unfinished mutation. `memory.health` answers `identity` on N; N-1 does not send the
     field, which a client reads as null. A rollback leaves what the pass wrote. A build of
     rule 290 or later reads the flattened and variant map rows and the re-derived links
     as N does, and every build reads past the `upgrade_separated` entries; an older build
     can re-point a map row the pass healed, and the pass, which runs once, does not heal
     it again: a walk that starts over once its cursor expires with the status rows, as
     after a rollback longer than their retention, passes every namespace it has swept.

300. **Runs by PR are served by N only; clients check `ignored_args`** (`run.active`, no
     migration): N-1 does not know `pr_number`, so it answers the call as a fleet read of
     the namespaces named, with runs that are not the pull request's, and names
     `pr_number` in `ignored_args`. A client checks `ignored_args` before it shows the
     list as the pull request's runs; `APPLIED_FIELDS` names the field, so the Python and
     TypeScript SDKs raise `NotAppliedError`, and a client sends `pr_number` only above 0.
     N-1 refuses `closed_within_seconds` above a day without `task_id` with 422, so such a
     call lists nothing there. Nothing is written, so a rollback leaves nothing behind.
     The mixed-version gate does not check this rule.

301. **Discussion documents keep a turn map** (`loom.discussion_turns`, migration
     `247_discussion_turns.sql`): nothing is gated. N writes a turn map for each meeting
     document it publishes (a Zoom transcript, a recognized Meet export), under the
     source's claim, after the document's row; N-1 writes none and reads none. A document
     N-1 wrote has no map for its revision: N's reads answer `time_precision: "section"`
     and no turns. It stays so until its item changes in the store and a sync writes it
     again, which may be never: a sync writes nothing for an unchanged item (a stored
     Zoom transcript is not fetched again, and a Drive export is written again only when
     its `modifiedTime` changes). N's `knowledge.get` takes `include_turns` and
     `turns_cursor`, which N-1 ignores and names in `ignored_args` (`APPLIED_FIELDS`
     names both, so the SDKs raise `NotAppliedError`); its answer's `discussion` is
     absent from N-1's. A same-text rewrite N-1 runs (a reindex, `loom rechunk`) writes
     a new revision without the map, and N's later same-text rewrites of it carry none,
     so it too reads `section` until its item changes and is written again. N-1's
     erasure has no step for the table:
     `loom erasure-re-verify --completed-since <rollout start> --resume` deletes the rows
     in its scope written before the census. N-1's retired-version purge leaves the maps
     of retired revisions; N's purge deletes those whose chunks N-1 has not purged yet,
     and the rest stay, unserved, until the document is written again or erased. A
     rollback leaves the table, which N-1 ignores. N converts a transcript upload
     (`.vtt`, `.transcript.json`) itself and queues its ingest job with
     `format: transcript` in its options; N-1 knows no such format, so an ingest job of
     a transcript format queued by N fails `unsupported_format` on an N-1 worker, and the
     caller ingests the upload again once N serves. A `.vtt` job N-1 queued carries no
     format: an N-1 worker stores the file as text, an N worker converts it by its name.
     N leaves a transcript job's title empty when the ingest names none, for its worker
     to take the file's own title, else its name; an N-1 worker fails that job before it
     reads the title, and a job N-1 queued keeps the file name N-1 gave it as its title.
     A published transcript's job waiting to write its map again (`turn_map_retrying`)
     that an N-1 worker takes ends `ready` without the map, so its document reads
     `section`, while a document row still names the job. N reads the published revision
     from the job row, but N-1 reads it only from that document row: once a later write
     of the source has landed and a merge has folded the row into it, N-1 runs the job
     again. One N queued then fails `unsupported_format`, and a `.vtt` job N-1 queued
     stores the file as text over the later write. N-1 omits a turn's `asr_confidence`,
     which a client reads as none.

302. **Linked runs on history and briefs come from N only** (`code.history`,
     `code.review_brief`, no migration): N-1 answers `code.history` rows with no `runs`
     and review briefs with no `runs` and no `run_rows` in the rationale section, which a
     client reads as no linked run, whatever the links hold; the brief's verdict is the
     same on both builds. Nothing is written, so a rollback leaves nothing behind and no
     erasure is affected. The mixed-version gate does not check this rule.

303. **`code.why` is served by N only** (no migration): N-1 answers 404 to it, which a
     client reads as a server that predates the op; `loom why` checks `ops.capabilities`
     first and exits 2 naming the op. N's blame answer adds `unmapped_commits`, which an
     N-1 replica leaves out. Nothing is written but the call's own code trace row (the
     blame it runs in process writes none), so a rollback leaves nothing behind. The
     mixed-version gate does not check this rule.

304. **Instance transfers as jobs** (no migration; `loom.jobs`, kind `instance_transfer`):
     under the Postgres authority N queues a transfer as a job, runs it under the job's
     claim and fences each of its writes by the job's token, and writes no row of
     `loom.instance_transfers`. Before a process of N serves, its boot moves each transfer
     the ledger holds into a job of its id, as its latest version stood, and then deletes
     its ledger rows (`server/identity/app/transfers_boot.py`), one boot at a time under a
     Postgres lock; a job that exists is kept. N-1 queues and runs transfers in the ledger
     under a KeeperMap lease and would neither see N's jobs nor be fenced by them: N is the
     first release after 1.4, whose upgrade is a full stop, so no N-1 process serves beside
     it, and the move ends before the first process of N serves. An erasure that N runs
     before then, from the CLI during the stop, reads the ledger and refuses while it holds
     a transfer the erasure drops: it would find no job to delete, and the boot would move
     the transfer's map and result into a job no org row finds. A deployment moved from the
     ClickHouse authority has its transfers moved at its first boot under the Postgres
     authority. Under the ClickHouse authority nothing changes. A rollback is the full
     stop's restore: N-1 reads the ledger the backup holds.
     `tests/integration/test_instance_transfers_pg.py` and
     `tests/integration/test_instance_transfers_ch.py` check the move, the erasure's
     refusal before it, and that no other path of N reads the ledger; the mixed-version gate
     does not check this rule.

305. **Questions are served by N only** (the task kind `question`, `questions-` inboxes;
     migration `248_tasks_question_columns.sql`): N-1 answers 404 to `question.ask` and
     `question.answer`. ClickHouse computes the `q_run_namespace`, `q_run_id` and
     `q_addressed_to` columns of `loom.tasks` on every insert, N-1's included, and neither
     build names them in an insert. N-1 does not reserve the kind: its `task.create` posts
     a task of kind `question`, which `question.answer` and a poll answer 404 unless its
     brief is the version-1 brief `question.ask` writes, and N-1 lets an owner-side writer
     edit, unblock, reopen or move a question, each of which N refuses. A question N-1
     unblocked reads `open` and `question.answer` still answers it. N-1's `inbox.register`
     does not reserve the `questions-` names, so an admin can register another
     namespace's question inbox on N-1, and that namespace's questions asked without `to`
     then answer 409 `QUESTION_INBOX_TAKEN`. N-1 names `task.list`
     `for_me` and `task.counts` `question_namespaces` in `ignored_args`, so it lists every
     question of an inbox and counts none per namespace; `APPLIED_FIELDS` names both, so the
     SDKs raise `NotAppliedError`, and N-1's `task.counts` rows carry no `for_me`, which a
     client reads as true. N-1's `run.active` and `run.get` read no question and no task
     of a run: a run waiting on either reads by its live state alone, never `question` or
     `task_blocked`, and N-1's `run.active` rows carry no `open_questions` and no
     `oldest_question`, which a client reads as none. N-1's user erasure runs
     `tasks.reminder_delete`, which deletes reminders and misses questions:
     `loom erasure-re-verify --completed-since <rollout start> --resume` deletes the
     questions in each erased user's scope. A rollback leaves the question tasks, which
     N-1 serves as ordinary tasks of their inbox, and the decisions their answers
     recorded. `tests/unit/test_task_question_guards.py`,
     `tests/unit/test_task_question_columns.py` and `tests/unit/test_run_active.py` check
     N's side; the mixed-version gate does not check this rule.

306. **An argument nests at most 100 arrays and objects, each dot of an object key
     counted as one** (no migration; no stored form, wire field or statement changes): N
     refuses a call with a deeper argument before validation with 422 `VALIDATION_FAILED`
     naming the argument, refuses with the same code a write whose handler builds a
     memory value nested deeper, and refuses a `namespace.restore` or an instance import
     of a memory whose value nests deeper, naming the memory. N-1 accepts each and stores
     the value. N also refuses, before validation and with the same code, a call
     whose unread argument names cannot all be listed (one is empty or not valid
     UTF-8, or together they pass 2,048 bytes). N-1 runs such a call, except on an
     operation that retains no payload, where N-1 refuses names past 1,024 bytes and
     N lists names up to 2,048. A retry that reaches N after N-1 ran the call is
     refused, so the caller reads the state before it writes again. Where an answer
     of N holds a value nested deeper than the encoder writes,
     it is served with the arrays and objects below level 116 as `null` and
     `answer: nesting_cut` in `degraded`, trimmed by neither transport; a memory whose
     stored text nests deeper than the parser reads is served as that text and deleted
     as any other. The stored row is unchanged
     ([degraded answers](../reference/http-api.md#degraded-answers)). No client of either
     build needs a change: the 422 carries a message a client already shows. A rollback
     leaves nothing behind, and N-1 accepts a deeper argument again. The mixed-version
     gate does not check this rule.

307. **Presence is served by N only** (`run.active`, `run.intent`, `run.get`,
     `GET /v1/health`; no migration): N-1 shows no run outside the namespaces the caller
     reads, answers no hidden overlap, names `my_repos` and `with_intents` in
     `ignored_args` and answers no `repos_read`, `presence_scope`, `visible_to` or `cwd`
     on `run.get`. `APPLIED_FIELDS` names `my_repos`, so the SDKs raise
     `NotAppliedError` when an answer from N-1 shows it was ignored. N-1's health has no
     `run_presence_scope`, which a coding plugin reads as `off`: it shows no presence
     notice and begins its runs with `presence: off`. N-1 stores a run's `presence` as N
     does, so a run begun with `on` on N-1 is shown as presence by N. Nothing is
     written, so N-1's erasure misses nothing and a rollback leaves nothing behind. The
     mixed-version gate does not check this rule.

308. **Drafts that carry links** (`loom.document_drafts` `replaces` and `derived_from`;
     no migration): nothing is gated. N holds as drafts that carry their links an agent's
     write judged `draft` that sends `derived_from` or `replaces`, an unchanged one that
     sends them, and a new document whose `replaces`, or frontmatter `replaces` or
     `supersedes`, names a live document; N-1 refuses each with 403 `review_required` but
     the frontmatter one, which it does not judge and publishes. N-1 reads N's drafts as
     N does: it derives a base-0 draft with stored `replaces` as open while nothing is
     live at its address. N-1 serves no `replaces` in `DraftOut` or `DraftReviewOut` and
     no `derived_from`, `ends_replaces`, `ends_derived_from` or `writes_revision` in
     `DraftReviewOut` (a client reads a missing `writes_revision` as a publish that
     writes one, and missing ended links as none), and its `knowledge.draft_decide`
     publishes such a draft without its links: the text of an edit or a new document
     lands and the links do not, and a draft of the live text answers 409 `draft_live`.
     An author's next write that builds on such a draft and leaves its links out keeps
     them on N; on N-1 it stores a version without them, and the next write of a new
     document's draft, which then names nothing live, publishes there unreviewed and
     unlinked. Publish the drafts that carry links once every replica runs N, or re-send
     their links after a publish through N-1. N publishes a draft of the live text by its
     links alone and records it `published` at its base revision; N-1's revision history
     reads every published draft as the one that wrote its revision, so on N-1
     `knowledge.inspect` gives that base revision the links draft's change note and
     publisher while the row is kept (30 days). A rollback leaves both kinds of row
     stored, so list them before rolling back ([upgrades](../operations/upgrades.md)).

309. **A `revise` supersedes the peers it settles** (no migration; no wire field
     changes): N's `conflicts.resolve` with `decision="revise"` retires each flagged peer
     as `superseded` behind the kept row (`superseded_by`, `invalid_at`) and announces it
     as `memory.revised`; N-1 tombstones it and announces `memory.tombstoned`. Both
     builds read both forms: either keeps the peer out of search, answers its key with
     its status and serves it again on `memory.restore`, and a memory that rests on it
     reads `superseded` naming the kept row when N settled the pair, `retired` when N-1
     did. A webhook receiver gets either event for a `revise` until every replica runs N.
     A decision row N supersedes keeps its record, which `decision.chain` on either build
     serves; N-1's `revise` retires it. N's `decision.outcome` answers not-found for a
     decision row that either resolver superseded, and N-1's writes the outcome over it
     and serves it again.
     `conflicts.bulk_accept` on either build answers a pair whose row an earlier pair
     superseded as `stale`. A rollback leaves the superseded peers, which N-1 serves as
     the conflict resolver's supersessions. `tests/unit/test_conflicts_resolve_writes.py`,
     `tests/unit/test_tombstone_cascade.py`, `tests/unit/test_decision_ops.py` and
     `tests/integration/test_upstream_notes.py` check N's side, and the mixed-version gate
     does not check this rule
     ([resolving conflicts](../features/memory/conflicts-and-refusal.md#resolving-conflicts)).

310. **Catch-up is served by N only** (`code.catch_up`, no migration): N-1 answers 404
     to it, which a client reads as a server that predates the op; `loom catch-up` checks
     `ops.capabilities` first and exits 2 naming the op. A position N keeps is a row of
     `loom.read_receipts` (migration 122) of kind `code_catch_up`, written only when the
     call asks and only while every live replica can erase receipts, as every receipt is.
     N-1 reads no position, and its erasure deletes the rows as any receipt, by the
     reader's `actor` or the namespace. A rollback leaves the rows, which N-1 ignores and the
     table's TTL expires. The mixed-version gate does not check this rule.

311. **Removal records and the document purge** (`loom.document_removals`, migration
     `250_document_removals.sql`): nothing is gated. No op or worker of N removes a
     document for privacy: `document_removals.privacy_remove` has no caller, and a
     caller gates on every replica running this migration (`fleet_at`). N's
     `knowledge.restore` answers `purged`, checked before its first read answers and
     again under the source's claim; N-1 answers a purged document `not_found`, and an
     unpurged one it may restore. A live head N-1 restored that still carries a removed
     `doc_id` is never treated as written again: N's `knowledge_document_purge` worker
     tombstones it again and purges it whole (`unremoved`), and marks a record `purged`
     only once its residue reads clean, never while the document is served. N's worker
     deletes `purged`, `cancelled` and restorable `removed` records 120 days after
     `changed_at`, every version by key; other records stay until worked. N-1 reads a
     purged revision's `loom.discussion_turns` and a whole-purged document's mark rows
     as missing, as for any deleted document. The purge window: N's automatic purges
     write a `purge_due` row, which the first audit after its `due_at` answers with a
     rebuild; N-1 reads the state slots by name (`anyIf`) and ignores the new slot, so a
     window that closes while an N-1 replica leads the build waits for an N leader (the
     copies are never served: a search takes its rows from the source tables), and a
     caller that asks for the copies to go now writes `purge`, which both builds answer.
     The decision purge takes the rule-256 fence (the namespace's gate and every stripe),
     which N-1's memory writes respect, and deletes the Postgres followers and content
     keys with the same statements N-1's erasure runs. A rollback leaves the records,
     which N-1 neither reads nor writes, stops the purge worker, and leaves `purge_due`
     rows for the next N build; the mixed-version gate does not check this rule.

312. **Decision trust fields are served by N only** (no migration): N serves a decision
     row's `origin`, `check_flags` (`[]`), and on `memory.get` and `memory.get_by_id` its
     `quote` (with `recording_file`, `recording_files` and `link_kind`) and `source_gone`,
     and on `decision.precedents`, `decision.chain`, `run.get` and the linked runs of
     `code.why` and `code.review_brief` its `quote` and the row's `memory_id`,
     `content_sha256` and `version`; N-1 serves none of them, which the
     dashboard reads as no origin badge, no "Said by" line and no source-gone banner. A
     stored quote without the `recording_file` key reads 0 and prints no file; only N writes
     quotes located in turns, and fills it. N-1's extractor mines rows without `valid_at`,
     and edges whose quotes have no turn; N's first run on the document rewrites such a
     `live` edge's quotes, with no new version of the row. A row with no edge yet reads its
     `origin` from its cited document's head, the read the edge backfill makes, so it reads
     the same before and after the edge is written. N-1's `decision.outcome` drops the row's
     `valid_at`; such a row is dated by its `created_at` until the extractor revises it.
     Nothing new is stored, so a rollback leaves nothing behind and no erasure is affected.
     The mixed-version gate does not check this rule.

313. **Linked-run presence is served by N only** (`code.why`, `code.history`,
     `code.review_brief`, `code.catch_up`, `run.active` with `pr_number`; no migration):
     N-1 lists a linked run only to a reader of its namespace, so a maintainer who reads
     an answer from N-1 sees no run with `presence_only` true, and the same `code.why`
     answer reads `no_readable_run`. N lists such a run with its presence fields alone and
     omits `agent` from it, which a client that reads `agent` sees as absent. Both builds
     read the same link rows, and N reads no column N-1 does not write. Nothing is
     written, so N-1's erasure misses nothing and a rollback leaves nothing behind. The
     mixed-version gate does not check this rule.

314. **Deferred removals and the release leg** (no migration): nothing is gated. Only N
     writes `deferred` records in `loom.document_removals` for a document a hold keeps
     from a background deletion, and only N runs the `knowledge_source_governance` worker,
     which runs them after a release. No hold can be placed on either build (`placement`
     `not_in_release`), so production holds no such record, and
     `document_removals.privacy_remove` has no production caller: the release leg calls it
     only for a privacy cause, and no build registers an evaluator for one yet, so the leg
     keeps those records. N-1's sync and retirement queue keep a held document without a
     record (the funnel refuses its tombstone), which N's release leg never sees: a later
     listing retires it, as on N-1. N's retired-version purge, old-tombstone purge and
     original-blob GC skip held rows; N-1's do not, which loses nothing while no hold
     exists. N-1 names `get`'s `waiting_only` and `if_removed` in `ignored_args` and pages
     every document the hold covers, each without a `deferred_cause`; it answers no
     `deferred_deletions` on holds and sources, and no `documents_on_hold` on
     `knowledge.source.remove`. A rollback leaves the records, which N-1 neither reads nor
     writes, and stops the release leg; the mixed-version gate does not check this rule.

315. **Decision time on reads** (no migration): N serves a decision's `made_at` as its
     record's `valid_at`, else its `created_at`, on `decision.precedents`,
     `decision.chain`, `run.get` and the linked runs of `code.why` and
     `code.review_brief`, and `context.pack` prints that date on a recorded decision's
     line; N-1 serves the `created_at`. The dashboard renders either answer the same way,
     so behind N-1 a decision mined from a meeting reads as said on the day it was mined.
     `memory.search` and `search.query` take `since` and `until` on N only, and N's
     `memory.search_trace` refuses them: N-1 answers each unfiltered and names both in
     `ignored_args`, on which the Python and TypeScript SDKs raise `NotAppliedError` and
     `loom memory-search --since` prints no hit. A page parked by N records its window,
     which N-1 neither reads nor writes; an N page call refuses a page whose window
     differs from the call's, so a page parked by N-1 is refused to a call that sends a
     window. Nothing new is stored, so a rollback leaves nothing behind and no erasure is
     affected. The mixed-version gate does not check this rule.

316. **A JVM-tier SCIP delta is `delta_version` 3** (producer `scip-jvm`, watermark
     `scip_commit_jvm`, written by `scripts/scip_harness/run_jvm_delta.sh`; no
     migration). N's `code_scip_apply` applies versions 1 to 3 and moves the watermark
     of the tier the batch's producer names. N fails a batch whose producer maps to
     `scip_commit_jvm` and that names no `indexed_at` before it writes a row, while N-1
     applies a version 1 or 2 batch under `scip-java` as C++ rows that move
     `scip_commit`: during the upgrade, the replica that picks such a batch decides
     which. A delta file that a worker or
     `scip-full --apply-delta` reads applies as the reader's own tier, so it stays at
     versions 1 and 2. N-1 applies versions 1 and 2 only and maps a
     producer it does not know to the C++ tier, so it fails a version-3 batch
     (`unsupported delta_version 3`) and moves no watermark, instead of applying the
     upload as C++ rows and advancing `scip_commit`; a rollback past N does the same.
     The harness reads the failed batch from `code.scip_status` and exits nonzero, so
     the window is uploaded again by its next run; `loom code scip-retry <batch_id>`
     applies the failed batch once N runs the workers, as long as no later JVM batch has
     applied. N-1 neither reads nor writes `scip_commit_jvm` or `scip_stale:jvm:` marks.
     Its `scip_stale_paths` reads the JVM tier's `.java` and `.scala` compiler rows
     against `scip_commit`: in a namespace with both a C++ tier and a JVM tier, a Java or
     Scala file the fast tier rewrote reads as current once the C++ watermark passes
     its file row, so N-1 serves that file's older JVM edges as current; in a
     JVM-only namespace `scip_commit` is unset and those rows read as stale. N appends
     `scip_commit_jvm` to the counts fingerprint only once it is set, so the builds agree
     on the shared `coverage` row of every namespace without a JVM tier; in one with a
     JVM tier each build computes and publishes that row again after the other
     publishes it, once per counts fingerprint while both serve the namespace.
     It still reports a failing `tier_health:jvm` record, which
     `loom code entry-lock --tier jvm` on N writes, in `code_tier_failing` with a lag
     of -1, but its status and gauges list no JVM tier, and it neither writes nor
     forgets the record. The mixed-version gate does not check this rule.

317. **A delivery's send takes no refusal fence** (Postgres authority; no migration, no
     setting and no gate): a flush's memory rows, search documents and old vectors'
     retirement, and the publication lanes' sends, take no `memory_refusal/` stripe and hold
     only the refusal locks and checks in Postgres, under their delivery lease. The
     `memory.refusals` step's drain therefore no longer waits for them, and the step reads
     neither `loom.memory_versions` nor `loom.memory_embeddings`:
     `memory.refusals.delivered` (rule 153) is the one capture of both, after
     `pg_memory.delete` has waited out every lease of the deliveries it removed, so it
     records whatever such a send landed. A 1.4 process fences its own sends but runs no
     such capture, so its saga would miss a row N's send lands after its refusal step. N is
     the first release after 1.4, whose upgrade is a full stop, so no N-1 process serves
     beside it, and a saga a 1.4 process started and N resumes runs the capture after
     `pg_memory.delete`, whichever build ran that step. Every other sender keeps its fence
     and the drain before the first capture. The decision purge (rule 311) waits out the
     leases of the deliveries it removes in Postgres before its ClickHouse deletes, so their
     sends have ended by then. A delivery it did not remove, of a key committed again or an
     id its first read missed, can land between those deletes, so the purge's residue check
     also counts the keys' Postgres heads and leaves such a key unconfirmed for its next
     call. Under the ClickHouse authority every sender keeps its fence and the first capture
     reads both tables, since that saga runs no second capture. A rollback is the full
     stop's restore: N stores nothing for this rule, and N-1's sends take the fence again.
     `tests/unit/test_delivery_sends_unfenced.py` checks the four sends, that one outside a
     delivery lease raises and the senders that keep their fence,
     `tests/unit/test_decision_purge.py` that such a key stays unconfirmed,
     `tests/unit/test_memory_refusals.py` that under Postgres the two captures read each
     source table once and that under the ClickHouse authority the first reads every table,
     and `tests/integration/test_pg_authority.py` a send held inside its insert while the
     refusal step drains; the mixed-version gate does not check this rule.

318. **Decision review records** (`loom.decision_reviews`, migration
     `251_decision_reviews.sql`): `memory.verify` and `stewardship.review` of a decision
     write records, and the `decision_cascade` worker's review leg runs, only once every
     replica runs this migration (`fleet_at(ch, DECISION_REVIEW_MIGRATION)`, cached true
     for 60 seconds). Until then N writes the attestation alone, as N-1 does. Every N
     read folds an attestation no record explains as a record of the attestation's actor
     (on a decision with no record, or when the attestation is newer than every record
     and its actor has none standing), so N-1's confirmations read `confirmed` at once;
     the backfill, the next review and the leg store that record under one id. N reads
     `confirmation` on every read of a decision; N-1 serves no `confirmation` and no
     `reviews`, and ignores `include_reviews`. N's extractor reads the records of its
     own rows and holds the review guards; N-1's has none, and no record N writes
     rejects or corrects a row, so the extractors agree. **Rollback** leaves the records
     in place and unread. The attestation N-1's last confirmation of a decision leaves is
     folded by N's reads once N serves again, as above. An earlier confirmation that a
     later N-1 attestation overwrote, a revoke, or a `correction_requested` or
     `needs_evidence` review that N-1 makes on a decision that has records is not
     recorded: once N serves alone the records decide again, so `confirmation` and
     `verified_by` disagree on that decision until its next review or leg repair
     rewrites `verified_by` from the records. Repeat each such review then; N-1's audit
     rows for `memory.verify` and `stewardship.review` since the rollback name them. A
     namespace or user erasure N-1 runs leaves the records of its scope: run
     `loom erasure-re-verify --completed-since <rollback start> --resume` once N serves
     alone. A decision purge N-1 runs leaves the purged decision's records (reviewer
     names, reasons, notes; no decision text): delete them with the statement in
     [upgrades](../operations/upgrades.md#rollback). The mixed-version gate does not
     check this rule.

319. **Drafts from code** (route `internal:code_draft`, no migration): N reads a base-0
     draft by `loom-code-docs` (`drafts.CODE_DRAFT_AGENT`) with no live document as
     open (`drafts.creates`, and `_effective_open` and `expired` in
     `server/knowledge/store/document_drafts.py`); N-1 reads it as outdated, so it
     neither counts nor lists it and refuses its publish. No such draft exists until
     the op that drafts documents from code answers, and that op waits until every
     replica runs a build that holds migration `CODE_DRAFT_READER_MIGRATION`
     (`server/knowledge/app/code_drafts.py`), the first migration merged after this
     reader, so every replica it counts reads such a draft as open. In this build
     nothing calls the route. N serves `DraftOut.creates`, `DraftOut.drafted_from` and
     `OpenDraftOut.drafted_from`, which N-1 leaves out: a dashboard page from N reading
     N-1's answer lists no new document's drafts and reads one as building on revision
     0 until the upgrade completes. N-1 answers a trunk reader's read of a code draft
     `draft: null`. The stored draft row is one N-1 reads, and nothing new is stored.
     The mixed-version gate does not check this rule.

320. **The decision cascade, the deleted list and the decisions a restore brings back**
     (no migration): N's `decision_cascade` worker retires, purges, keeps and revives
     mined decisions whose document left every read, whichever build wrote the
     tombstone: a document N-1 deleted is read through its tombstone, and one N-1
     restored brings its decisions back at N's next pass (R3). A retire is a memory
     tombstone with no content refusal, which N-1 reads and restores as any tombstone; a
     decision N-1 restores on its own while its document is gone is kept (`restored`).
     The phase-1 tombstone of a privacy removal carries the reserved trace
     `decision_cascade:privacy:<cause>`, which N's dashboard offers no restore for; a row
     either build restores anyway keeps its edges' stamped cause, so N's next pass
     tombstones and purges it again. N-1 neither refuses a caller's `decision_cascade:`
     trace nor drops the prefix when a version carries a row's trace, so a decision N-1
     restores keeps the cascade's trace while live, and a tombstone N-1 writes over it
     carries the trace too. N tolerates both: it reads the trace only on a tombstoned
     extractor row, a revive goes through `memory.restore`, which a person's delete
     refuses (its content refusal), so such a row stays tombstoned, and a caller's own
     row under another identity has no edges. `knowledge.list` `deleted_only` and
     `knowledge.inspect` `decisions_of` are new fields: N-1 serves the ordinary listing
     and report and names the field in `ignored_args`, which the SDKs raise as
     `NotAppliedError`, the CLI refuses with exit 2 and the dashboard reads as the
     feature missing. An N-1 `memory.list` row carries no `memory_id`, so the dashboard
     offers a retired decision's own restore only. `knowledge.restore`'s
     `decisions_restored` reads 0 from N-1, whose restore brings no decision back until
     N's next pass revives them. `decision_cascade_enabled` off stops the cascade; a
     rollback leaves the retired edges, which N-1 neither reads nor writes, and the
     tombstoned decisions restorable for 14 days. The mixed-version gate does not check
     this rule.
321. **An MCP request's `id` is bounded by N only** (`POST /mcp`; no migration, no stored
     form): N answers invalid request `-32600` under the id `loom-transport`, and runs
     nothing, for a request whose `id` is not a string of valid UTF-8 and at most 4,096
     bytes as JSON with every non-ASCII character escaped or an integer of at most 128
     bits, or is the string `loom-transport`, the transport's own id; N-1 serves such a
     request under that id. A retry that reaches N after N-1 applied such a write is
     refused, so the caller reads the state before it writes again. N refuses with
     `VALIDATION_FAILED` a `loom_op` help `query` that is not valid UTF-8 or is past the
     bound of a name an error repeats, which N-1 answers with its catalog. N files the
     early refusal of a call to a tool no op answers to under `tools/call`, which N-1
     reads as any row whose op the registry does not have. A rollback leaves nothing
     behind. The mixed-version gate does not check this rule.

322. **Document source sync state in Postgres** (`loom.cursors` and
     `loom.cursor_entries`, Postgres migration `052_cursors.sql`): in Postgres mode N
     reads and writes each document source's sync state in Postgres alone, a head of
     `loom.cursors` with its maps keyed by document in `loom.cursor_entries`, and no
     `knowledge_source:<name>` row of `loom.code_index_state`. Before a process of N
     serves in Postgres mode, one copy carries the ClickHouse sync rows to Postgres
     (`server/knowledge/app/source_states_boot.py`): at the boot of the first process,
     under a lock every other booting process waits on, or in `loom migrate`, which runs
     it once its files applied. Run `loom migrate` before starting the servers: a
     deployment whose sources hold large maps copies for minutes, which add to the full
     stop's outage, and a boot the startup probe kills goes on where it stopped. This
     ClickHouse query sizes it:

     ```sql
     SELECT count(), sum(length(detail)) FROM loom.code_index_state FINAL
     WHERE startsWith(state_key, 'knowledge_source:')
     ```

     Until the copy has ended, every read, write and erasure of a sync state refuses
     (`pg_cursors.NotCopied`, which names `loom migrate`), so a `loom knowledge sync` run
     before it writes nothing and exits 1. The copy deletes nothing from ClickHouse: the
     rows stay there, frozen, read only by the copy, which runs again after a Postgres
     restore to before it ended (in the restore's `loom migrate`, or in
     `loom reconcile --restored postgres --apply`), and `code.index_status` and
     `code.repos` leave them out. N-1 reads and writes ClickHouse alone, so neither build
     would serve the other's writes: N is the first release after 1.4, whose upgrade is a
     full stop, so no N-1 process serves beside it. Under ClickHouse-only N reads and writes
     `loom.code_index_state` as N-1 does. A rollback is the full stop's restore: the sync
     state N wrote is in Postgres alone. `tests/unit/test_source_states_pg.py` checks the
     reads, writes and erasure, `tests/unit/test_source_states_boot.py` the copy, and
     `tests/integration/test_source_states_postgres.py` all of them on a live ClickHouse and

323. **Held writes** (`loom.memory_held_writes`, Postgres migration
     `053_memory_held_writes.sql`; `admission`, `held_id` on the `memory.set` and
     `memory.update_by_id` answers, `held_version` on `memory.get`, the op
     `memory.held_status`): the build that adds the table stores no held write, since it
     accepts only 0 for both bounds (`LOOM_PG_HELD_WRITES_PER_NAMESPACE`,
     `LOOM_PG_HELD_WRITES_PER_ORG`), and its erasure, redaction and `memory.delete` reach
     the table, so the rows a later build holds, and those a rollback from it leaves, are
     never missed. The next build raises the bounds (rule 324) and holds, under the Postgres
     authority, a write whose embedder is unreachable or whose check passed its deadline,
     where the build that adds the table answers the 503 it failed with, and holds nothing
     while a live replica's schema version is below 252, the version at which a build admits
     the table's writes. N-1 never reads the table, and a held write is no revision and owes
     no delivery, so no publisher of either build sends it. N-1's erasure, redaction,
     `memory.delete` and residue census do not reach the table: a held write of a scope N-1
     erased, or of a key N-1 deleted, would keep its row and its request, and no build
     serves its value (`held_version` carries none). A held `memory.update_by_id` answers
     `updated: false`, which a client that does not read `admission` takes for an update not
     made. An N-1 replica answers `memory.held_status` as an unknown op, omits
     `held_version` from a `memory.get`, and refuses (422) one whose `fields` names it, so a
     client reading through a mixed fleet leaves `held_version` out of `fields`. A rollback
     to the build that adds the table, from the one that raises the bounds, first sets both
     to 0 there and waits until no held write is undecided (rule 324): the build that adds
     the table admits none, so one left would stay held, and be answered by `held_version`
     and `memory.held_status`, until the fleet rolls forward. A decided write keeps no
     request and no claims, so that build's `erasure.export` and `instance.export`, which do
     not read the table, leave out no content it stores. The rollback then unsets both
     bounds in the environment, since that build refuses to start with either above 0 (a
     live override above 0 it ignores with a warning). `tests/unit/test_pg_held_writes.py`
     checks which writes are held and what a delete supersedes, and
     `tests/integration/test_pg_held_writes.py` the hold, its replay and its erasure against
     Postgres; the mixed-version gate does not check this rule.

324. **Held write admission** (the `held_admission` and `held_erasure_sweep` workers,
     Postgres migration `054_memory_held_admission.sql` and ClickHouse migration
     `252_memory_held_admission.sql`, which has no statement; the bounds' defaults 1,000 and
     10,000; the `held_writes` section of `erasure.export`): N holds writes where N-1 holds
     none, since N-1 accepts only 0 for the bounds, and N holds nothing while a live
     replica's schema version is below 252 or before it has read the fleet's heartbeats,
     since N-1's commits neither supersede nor carry held writes as N's do: N-1's
     `memory.clear` supersedes no held write, so a write held to a key with no head before
     an N-1 clear would be admitted after it; N-1's `memory.bulk_set` skips an entry that
     restates its key's head and folds a new key into a row of its value, where N writes the
     key's row to supersede its held writes; and no N-1 commit carries a held write's base,
     so a write held to a key that N-1 moved with a commit N carries over, such as a
     `memory.delete_version`, an unpin or the expiry pass
     ([bases](storage-authority.md#held-writes)), would be superseded where N keeps it (a
     held `memory.set`; N supersedes a held `memory.update_by_id` whose memory such a commit
     tombstoned too). A bound set above 0 in the environment stops an N-1 replica from
     starting; a live override above 0 is ignored by N-1 with a warning. Both bounds at 0
     stop new holds and not the admission. A rollback to N-1 first sets both bounds to 0 on
     N and waits until the `held_admission` pass's outcome reports `held` and
     `held_inactive_orgs` 0 (`/v1/admin/workers.status`): N-1 runs neither worker, so a
     write left held would wait through every N-1 clear and be admitted after it once N
     returns, and N-1 answers its `memory.held_status` as `held` meanwhile. A write that
     keeps waiting (its embedder still down, a setting that defers it) does not drain on its
     own: a `memory.delete` of its key supersedes it, and an erasure of its scope drops it.
     The writes of a suspended or deleting org are counted in `held_inactive_orgs`, as no
     pass takes them: a suspended org's drain once it is active again, or an erasure of its
     scope drops them, and a deleting org's go with its data. A deleted org's are not
     counted: no build admits them, and N-1 erases them as N does. The gate reads the
     heartbeats N last cached, so an N-1 replica started before the drain may serve a clear
     before N stops holding; the drain closes that window too. N-1's erasure, redaction and
     `memory.delete` reach the table as N's do (rule 323). N-1 ignores the lease and attempt
     columns. A build leaves a held write whose stored claims or request it does not read
     back as written (a field or a value it does not know, at any depth) held, with no
     attempt, for a build that reads them, never refusing the write or replaying it without
     what it would drop; a field they leave out reads as its default, as a token or a
     request without it would. A build that removes, narrows or retypes a claim or request
     field still reads the writes held with it the old way: those writes would otherwise
     wait until a delete or an erasure clears them. An N-1 answer to `erasure.export` has no
     `held_writes`. N's `instance.export`, like N-1's, carries committed heads only, so an
     org transfer drains the held writes first, as a rollback does
     ([consolidation](../operations/consolidation.md#procedure)).
     `tests/unit/test_held_admission.py`, `tests/unit/test_held_writes_model.py` and
     `tests/integration/test_pg_held_admission.py` check the admission and the sweep; the
     mixed-version gate does not check this rule.

## What checks them

`scripts/gates/mixed_version.py` (`make test-mixed-version`, the `mixed-version` CI job)
boots the base build on an empty ClickHouse, then
this build, which applies its migrations, then the base again on the newer schema, and a
third process of this build with a changed dashboard bundle and one no-op migration more
(N+1). It checks:

- each build answers ready after the cross-boot;
- memories, a run begun on one build and completed on the other, and a conflict verdict
  through the other build's version write read back whole across builds;
- a column added as N+1's migration would survives a version write by each build, made
  as soon as every process has acknowledged the column (rule 2);
- a lexical `knowledge.search` with `order: "recent"` over one document is answered with
  that document as one unscored hit by a build that knows `order` and named in
  `ignored_args` by one that does not, and neither refuses it (rule 117);
- the second page of that search, read with a `next_cursor` this build issued, holds the
  older of two documents alone from a build that knows `cursor` and is named in
  `ignored_args` by one that does not (rule 123);
- a `knowledge.upsert` and a `knowledge.bulk_add` entry that name a revision that is not
  live are stored by neither on a build that knows `expected_revision`, which answers
  `conflict`; a base build that does not names the field in `ignored_args` on the upsert
  and answers neither `outcome` nor `outcomes` (`guarded_writes_across`, rule 238;
  skipped where the base build answers `outcome` without the guard);
- `memory.changes` on this build lists the keys both builds wrote, with a coverage
  block and no text, and a base build that has no such op answers 404;
  `memory.history` with `since` and `until` lists the period's revisions on this build,
  and a base build that does not read the two fields names them in `ignored_args`;
- `memory.amend` on this build writes a correction and the head's copy two stamps
  above it; a base build that has no such op answers 404 and serves the amended key's
  current text (rule 149);
- a `context.pack` with documents and a `memory.ask` that this build serves under a run
  leave a receipt for the document passage each shows, which `run.reliance` lists on
  either build; the same reads served by a base build that writes no passage receipt
  list the run's memory and no document (`passage_receipts_across`, rule 181). Beside a
  base build without the receipt table this build writes no receipt, so both builds
  serve the two reads and what a run lists is skipped;
- a `run.complete` that carries `used_versions` is served by a base build that does not
  know the field, which stores the keys and names the field in `ignored_args`, from the
  op and from the Python run scope; a run this build closes with the version it was
  served reads `reported_and_served`, and after a grade by such a base build reads
  `reported` with an empty `reported_version` (`reported_versions_across`, rules 216 and
  217; what the run reads is skipped where the base build has no receipt table);
- a promote by each build, and a demote by the base build, are in the history of shared
  copies: after each, this build states where that history starts and lists no gap of
  the shared copies with a count (`shared_history_across`, rule 158);
- while a base build without the migration serves, this build refuses
  `knowledge.schema_checks.set`, `knowledge.schema_checks.run`, and
  `knowledge.query_history.add` with `query_log` false, with a 503 and a 30-second
  retry, and the base build answers `knowledge.schema_checks.set` as 404 (rules 135 and
  136); this build serves `knowledge.schema_checks.list` and
  `knowledge.schema_checks.get` beside either base, and a base build with the table
  serves the list;
- a report filed through this build that cites a schema check's result is served by
  this build with the reference, and this build takes more evidence on it; a base build
  that does not know the reference kind serves the report without the reference and
  refuses more evidence on it with a 422, and a base build that knows the kind serves
  the reference (rule 145; skipped where the base build has no report table);
- a review of a document stored without `target_revision`, as a build without the
  column writes it, reads on this build, once the text is stored again under the same
  hash, with `last_review.target_revision` null and `rewritten_since_review` false; a
  base build without the column serves the item with neither field, and one with it
  answers as this build does (`review_without_revision_across`, rule 196; skipped where
  the base build has no stewardship ops);
- a row link of a pair of entities that N-1 inserts, and then deletes by making its row
  `high` over one of the two, enters and then leaves the `by_fact` projection of
  `loom.entity_edge_rows` (rule 124);
- this build answers `knowledge.get` of a copy of an assigned source two days unverified
  as it answers an address that holds nothing, and `knowledge.search` without the copy;
  the base build answers both without an error, and stays ready after this build set an
  override of `knowledge_source_worker_copy_withhold_seconds` (`withheld_copy_across`,
  rule 148). The check prints which reads of the base build served the copy and does not
  judge them: a base build without the bound serves it;
- in a namespace whose `decision` schema the base build registered, this build's
  `decision.record` and `decision.outcome` leave one schema of the name that holds the
  provenance fields, and the base build records a decision into it after them. What N
  reads of its decision after the base build records an outcome on it is printed and not
  judged: a base build that knows the fields keeps them (`decision_schema_across`,
  rule 287);
- a build on a ledger newer than itself logs the WARNING;
- every asset each dashboard page names loads from a replica of the other build
  (rule 9);
- with every process on `LOOM_BACKGROUND_WORKERS=auto`, exactly one process runs the
  workers, and it is N+1: N, which took the lease first, hands it over to the
  higher schema version (rule 6).

It does not check new enum values (rule 3), wire formats (rule 4), signing keys other
than `default` (rule 5), new revocation keys (rule 18), an `/assistant` history entry
(rule 46), or a process killed mid-migration. It skips with exit 0 where docker is
unreachable; CI passes `--require`, which fails there instead.

The CI job runs the gate twice, each on its own empty ClickHouse:

- The first run takes `HEAD~1` as the base build and boots in the order above. It also
  checks that the base build creates its schema on an empty ClickHouse and restarts on
  this build's schema.
- The second run takes a published release as the base build and passes
  `--schema-from-head`: this build boots first on the empty ClickHouse and applies its
  migrations, and the published build starts once, on that schema. It checks that the
  published build serves beside this build on this build's schema. It does not check
  that the published build creates its schema on an empty ClickHouse, or that this
  build's migrations apply to a schema the published build created: the migrations of a
  published build are fixed, and the ClickHouse release under test can refuse a
  statement of theirs.

### Analyst event storage cutover

The ordinary `agent_events` table keeps the `ordinary_events_only` CHECK. It rejects
marked rows and reserved mirror namespaces. Marked requests and mirror workers write
to `agent_events_private`. Readers for trusted cost, budget and history-policy queries
cover both stores.

The analyst reads `analysis_ordinary_agent_events` for ordinary requests and worker
events. The signed view excludes marked rows and reserved namespaces. The
`analysis_agent_events` view combines both stores and masks marked fields before
returning rows. With column grants only on these views, the analyst cannot inspect
the physical event tables or their storage metadata.

Deploy Loom v1.3.0 or later to each serving replica before installing these views.
During setup, Loom revokes legacy grants on the physical event tables before
granting the views. Both versions keep the same analyst login and signed canary.
Once the new version writes its entities, a query that names `loom.agent_events`
must use `loom.analysis_ordinary_agent_events`. A replica still serving the previous
build can report the old catalog until it is upgraded.

The provisioner checks native `SHOW CREATE ROW POLICIES ON <loom_database>.*` before
writing Loom's policies and grants. This requires policy visibility in Loom's
database. The views filter data at read time and the analyst has no storage grants,
so setup needs no global policy catalog or per-writer proof of the ordinary table's
contents. `loom ch-setup --apply-analyst-sql` runs the same live checks.

Mirrored creation remains disabled until the fleet, read and session protections
and enablement procedure are complete. Before an older build serves after enablement,
the rollback procedure must settle writes and erase every mirror store, including
`agent_events_private`; restoring a grant or downgrading the schema is insufficient.

### Analyst probes across catalog versions

The analyst probe checks its signed key canary before reading the stored entity version.
When a newer build owns the entities, the older probe leaves that build's catalog and
grant checks to it. It does not query retired tables or overwrite the newer entities.
A failed key canary still refuses analysis, regardless of the version stamp.

Deploy this probe ordering across the fleet before a later catalog change revokes a raw
relation. Builds with the earlier probe order can refuse `insights.query` after that
cutover because they probe the retired relation before checking the entity version.
Statements naming a removed relation still fail its grant check; trusting the newer
catalog does not restore a retired grant.

### Connected-account registrations

The account registry is additive and is read only by builds that understand connected
sources. Such a source stores an empty legacy `kind` and credential, with its provider
kind in `source_kind`; an older worker cannot interpret it as a shared credential. Its
`owner_subject` and `connection_id` bind every credential checkout and publication to
the canonical person's current account generation. The source id also distinguishes
its mirror copies from another registration using the same item address.

Keep connected and mirrored creation disabled until the fleet's mirror read and session
protections are complete. A rollback or restore must settle source writers and perform
the mirror cleanup described in [document sources](document-sources.md#rolling-upgrades)
before an older build serves. Account rows restored without their matching Keeper
fence refuse credential checkout. That refusal does not prove physical erasure: restored
provider identities, sealed credentials and source history still need canonical-owner
cleanup and its census. Namespace or end-user erasure cannot substitute for that exact
owner key. `loom reconcile --apply` ends connection authority before publication for
either restored store. On a ClickHouse-only deployment, stop all serving processes,
restore the configured stores, then run `loom restore-cleanup` first
without flags and then with `--apply`. It refuses recent worker activity and never
remaps a scratch restore target into the deployment client. Both paths fence all
historical connection keys and verify physical owner-history deletion. Complete the
separate mirror-content cleanup before serving; this account procedure does not replace it.

## Independent proposal approval

Stop and drain every older API, worker and command-line writer **before** applying
`114_memory_proposal_review.sql`. Keep writes paused until the upgraded processes serve.
The migration adds review state to current and historical memory rows, marking proposed
and rejected rows pending. Older writers do not enforce approval and can reset the review
flag when they rebuild a row without the added column. Rolling back restores the older
authorization behavior.

If older writers ran after migration, keep writes paused until an independent audit has
identified every affected proposal lineage. Inspect historical proposal and rejection
transitions and their later revisions by full identity and memory id, including currently
active rows whose review flag is false or absent. A scan of `requires_review = 1` cannot
find rows whose flag an older writer discarded. Under Postgres inspect the authoritative
revision journal and `memory_current.row`; a ClickHouse projection can lag. If available
history cannot establish the affected set, keep writes paused until the audit resolves it.
Quarantine affected current rows with `memory.reject`, then write each complete value as
a proposal with `memory.set(proposed=true)` for independent review. Do not clear the review
bit or treat a passing grade as approval. Consolidation excludes pending sources.
A proposal that a build stored as an active row is found with the statements of
[proposals stored as active rows](../operations/upgrades.md#proposals-stored-as-active-rows).
Legacy rejected native rows and snapshots without the review field conservatively require
review; an explicit false field on an ordinary rejected fact preserves its correction path.

Clients accepting proposals must send `approved_sha256` for each key and use an
authenticated human administrator independent of the proposer. Automatic policies continue
to reject failed proposals and leave passing proposals pending human review.

A rejection is bound to the text that was read by the same field, which a build a release
behind does not check:

- Build N refuses a rejection that sends no `approved_sha256` for a key with
  `hash_required` and writes nothing. A client that rejects without it, such as a
  dashboard page loaded from build N-1, is refused until it sends the hash. A result
  without `code`, from N-1, is shown by its `reason`.
- Build N-1 compares no hash on a rejection, accepts one without it, and rejects the
  newest row of the key, whichever pending proposal the reviewer read. While both builds
  serve, decide a key that several pending proposals hold only once every server is on N.

306. **A commit an N-1 ingest worker is publishing** (`code.branch.diff`'s `heads_stable`):
     N sets a slice cursor before the first row and clears it after `git_head` moves.
     N-1 may omit that cursor for a one-round commit and clear it before publishing the
     head. The reader repeats the file and definition reads to detect changes during the call.
     For a deletion already in progress, a live file row that records chunks and has
     only tombstones under the served model shows a retirement. This check is scoped
     to the paths whose definitions were read and, for an overlap sibling, every path
     the diff names, because a sibling's file row can still match `against` while its
     chunks are retired. It counts all live chunks, including
     untagged chunks such as those of a file reduced to a constant. It uses no writer
     clock or commit ancestry. The git legs check recorded commits against the pinned
     head's history and compare live and deleted file rows against its tree.
     `heads_stable=true` reports agreement of the available checks. An older write
     without a cursor or observable evidence can escape the fence. N-1 records no
     repair evidence. N records the identity and version of each tombstone a completed
     repair wrote in `loom.code_repair_done` (migration `249_code_repair_done.sql`).
     The reader matches this evidence to the tombstone and the published head.
     Tombstones from an interrupted repair or a different writer remain counted.
     An already retired row from an interrupted repair can keep the answer unstable
     until a new head publishes. N-1 never reads the evidence table.
     Examples include
     a partial replacement before either read, a legacy file row without a chunk
     count and, without a usable mirror, a deletion that has already retired the
     file row. `tests/integration/test_code_branch_diff.py` pauses a slower writer
     before its symbols and file row with and without a mirror. The mixed-version
     gate does not run this scenario.
