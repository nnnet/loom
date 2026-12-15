# Memory consent and derived text

A deletion contracts memory and records content refusal before its tombstone commits.
`memory.delete`, a successful `memory.delete_version`, natural-language forgetting and
`memory.clear` keep canonical JSON hashes and normalized literal fingerprints in
`memory_refusals`. Refusal records contain no deleted plaintext and have no TTL. Ordinary
revision, supersession, expiry and an internal move do not express permanent refusal.
Nor does the decision cascade
([decision lineage](decision-lineage.md#the-cascade)): a mined decision it retires
because its document left every read is a writer tombstone with no content refusal, so a
document restored or uploaded again is mined again, and a decision it purges after a
privacy removal of its document records none either.

A point deletion applies to the same user in its namespace, across agents and sessions.
A user erasure applies across the organization, including namespaces created later.
A namespace erasure applies to later intake by every user in that namespace. The policy
scope is separate from the original row's identity tuple, so a derived row keeps its
writer identity without narrowing the erased subject's refusal. Captured derived content
also records an indexed erasure refusal under that writer's namespace and user identity.

Canonical values are compared after JSON decoding. Literal comparisons normalize Unicode,
letter case and whitespace, and check passages within later strings. Wrapping a deleted
value in another JSON object does not bypass the check. These fingerprints compare
content; they do not recognize arbitrary semantic paraphrases. Verification work is
bounded and an incomplete check refuses the write.

A deleted string of at most eight tokens is looked for at every position of a later
string. A longer one also records an anchor, the hash of its first eight tokens, and a
mark that names its literal hash. The check hashes each eight-token run of the later
string once, looks those hashes up as anchors, and hashes the full length only where an
anchor matched. The hashing therefore grows with the write and the anchors it matches,
not with how many values its scope deleted: one run per token for each short length
deleted, one for the anchors, and one full-length hash per anchor match. A long literal
without the mark is looked for at every position. Each run is hashed from one encoding of
the string, and the work bound counts hash calls, a long run as several. With ClickHouse
alone the policy reads scan the scope's literal rows, so their cost grows with the values
the scope deleted. Under Postgres a write's check runs inside the commit's locks and uses
the lookups of the batched reads of the past, below, for its one key. Its policy read
finds which of its scopes hold a row, with their lengths, and the unfinished erasures; a
write whose scopes hold none sends nothing more. Otherwise one statement looks up the
write's hashes and its anchors together, only in the scopes that hold a row, and a second
looks up the full-length hashes where an anchor matched.

Under Postgres a long literal stored without its mark also has a hint row: the literal's
own row with kind `unmarked`. Builds before the mark recorded long literals without one,
and an import can copy such a row; neither can add the mark, which needs the deleted text.
A Postgres migration writes the hints for the rows already stored, and every Postgres
writer of `memory_refusals` adds one beside each unmarked long literal it inserts
(`hint_unmarked` in `server/memory/store/refusals.py`). A hint carries only the literal's
key and digest and refuses nothing on its own; it records which long lengths of a scope
must be looked for at every position. An instance export leaves hints out, since the
importer writes its own. A hint can outlive its literal's unmarked state, when the mark
is stored later, and then only widens that scope's scan by one length.

Under Postgres a read of the past by key, a list page, a search at a time and a read of
named versions check the refusal scopes of all the keys they serve in one batch on one
connection (`refused_values_many` in `server/memory/store/refusals.py`); `memory.history`
and shared copies still probe one group of keys at a time. The batch first reads which of
those scopes hold a row, and looks fingerprints up only in them. Each lookup is an index
equality. A user's own scopes are read through the primary key. A deletion of a user
everywhere and a namespace's scope record each captured row under that row's own user, so
they are read through `memory_refusals_by_fingerprint`, keyed by scope, kind, length and
digest without the user. Anchors are read through `memory_refusals_by_anchor`, which holds
the anchor rows alone, keyed by scope, digest, user and length, since a lookup knows an
anchor's digest but bounds its length only from above. Each literal length of a scope
costs one index descent: every length up to eight tokens, and a longer one only where a
hint says the scope holds such a literal without its mark. The batch's reads therefore
grow with the distinct lengths and the fingerprints it looks up, not with how many values
a scope deleted. With ClickHouse alone a read of the past folds the sizes of its scopes
into the erasure ledger read ([reads of the past](../features/memory/past-time-reads.md)).

ClickHouse writers and deletions share admission fences. Every scope (organization,
namespace, user id) has 32 admission stripes and a gate. A publisher takes one stripe of
each scope its rows are in, any stripe that is free, and none while a deletion holds the
scope's gate; its row count does not change what it takes. Under Postgres a delivery's send
takes none: its delivery lease bounds it, and the erasure waits that lease out. Nor does a
content send (evidence, chunks, a user correction): it commits a content delivery row
before its checked transaction and deletes it once its send answered, and an erasure waits
until that row is gone or past its lease and the insert bound. A deletion
takes the gate of each scope it covers, then every stripe of it, in one order shared by all
deletions, holding what it has while it waits for the rest: a successful delete covers its
user's scope, or its namespace's when the user id is `'-'`, the default shared across
namespaces, records refusal under the exact head's write fence, and takes one free stripe of
each other scope its rows are in; an erasure covers its scope, and a user erasure the
organization's too. A deletion and a fenced publisher of one scope therefore always share a
stripe, so one waits for the other. Two publishers wait for each other only on a shared key
fence, or when every stripe of a scope is held. Each pass of a deletion's wait ends once its
gate has used half its work time, so the deletion's own work keeps the other half; it then
releases what it holds and takes again, until the 60 s write limit. While a deletion holds a
scope's gate, writes of that scope wait for it, usually for one write in flight plus the
deletion's own work, at most the 60 s write limit, after which a write answers 503
`BACKEND_UNAVAILABLE`; a gate whose holder died is ignored about a minute after it was last
renewed. A deletion that meets a stripe another write left to expire waits for it as for a
write in flight until the stripe has gone unrenewed past its holder's block deadline, about
a minute at the defaults. From then it releases what it holds, so writes are not held back
meanwhile, and takes everything again once the stripe expires. When that is past its wait, a
forget answers 503 `BACKEND_UNAVAILABLE` with `retry_after_s`, the seconds until that stripe
expires (1 to 60), and an erasure step fails without spending one of the saga's attempts. A
stripe already expired it takes over at once. No code path takes these fences while it holds
them, since a deletion holding the gate would wait on the outer block while refusing the
inner one; such a take raises an internal error before any key is taken. Work the block
starts and does not wait for, such as an after-write, is outside the block and takes fences
of its own. An erasure drains before its first capture, so it waits out admitted sends
before deleting content. Postgres stores policy beside canonical memory. Native writers try
their namespaces' locks and their users' erasure locks together, then take their user locks,
then generation and head locks. A namespace erasure takes its namespaces' locks exclusively.
A user erasure page takes its user's erasure lock exclusively, reads its cut, then takes the
locks of the cut's namespaces, so the page's locks hold back only its user's writes and
those namespaces' writes; the erasure's open ledger row still blocks the intake it may reach
(below). Erasure pages order among themselves on the organization lock, which writers do not
take: a user erasure holds it exclusively, and a namespace erasure shares it, including when
it spans several namespaces. Under Postgres, once the erasure has waited out the publishers
of the deliveries it removed and the content sends in flight, its next step is the one
capture of the scope's memory rows, search documents, evidence and chunks, so whatever
those sends landed is refused too.

Why the fences hold: a deletion holds every stripe of each scope it covers, and a fenced
write holds at least one stripe of each scope it is in, so the two hold a common key, and a
strict insert of the key lets only one holder have it. A write whose turn came first has
landed, stopped or left its stripe to expire before the deletion records its refusal or
captures; a write whose turn came after reads that refusal or the open erasure at its
policy read. Which stripe of a scope a write holds does not matter, since a deletion takes
all of them; so a forget takes any free stripe of the scopes it does not cover whole. A
deletion takes its gates first and its names in one sorted order, and the one free stripe
a forget takes of a scope it does not cover whole ignores that scope's gate, so a deletion
holding its own gates never waits on another's in a cycle. The gate carries no safety: one that is missing, stale or ignored never
admits a send a stripe would refuse. A publisher ignores a gate idle past its holder's
block deadline: a live deletion's pass ends at half its work time and its block within the
rest, so such a gate's holder died. A publisher refused for a gate waits with growing,
jittered pauses up to 1 s, since the gate frees every waiting writer at once; one refused
for a scope with every stripe held does the same, since that scope is saturated and polling
would only lengthen every holder's hold. One refused for a held key fence polls every
0.1 s, since the key admits one waiter when it frees and a long pause would hand it to a
newcomer. The number of stripes is a protocol constant that every build shares: a deletion
of a build with fewer stripes would miss a write on a stripe beyond them.

An unfinished erasure blocks the new intake it may reach until it completes or is
abandoned. A namespace erasure blocks writes to its own namespaces. A user erasure
blocks every namespace of the organization: its refusals also bind the writers of
derived copies, which its capture finds only as it runs. A session erasure blocks only
intake of its own session's rows. The policy read leaves out erasures of other single
namespaces and other namespaces' sessions; a scope it cannot parse, or a full page of 100
of the remaining unfinished erasures, blocks the organization too. It filters the
organization and scope in `PREWHERE`, before `FINAL`, so a write reads its organization's
ledger rows and only the `org` column of the others. A failed policy read refuses
intake. Raw evidence, deferred extraction, canonical writes, embeddings and shared
promotion use the same policy. A delayed projection rechecks its source under admission
before publishing.

Erasure captures ClickHouse revision history under either storage authority. A native
revision whose payload was cleared still supplies its typed identity for raw dependent
capture; ClickHouse history supplies its content before either copy is removed.

Canonical tombstones check erasure policy even though their content is no longer served.
Point deletion can retain its canonical history. Native authority commits check point
refusal before entering the journal. Delivery can publish those committed revisions after
point deletion, while rechecking erasure policy under the policy locks. Raw evidence,
chunks, extraction payloads and new vector publication still check point refusal.

A vector retirement keeps cache bytes
only while its authoritative source and policy permit them; point refusal produces an
empty marker. With no source or an erasure match, cleanup deletes older vector versions
across every partition, bounded by the caller's retirement version. It inserts no new row
and preserves equal or newer versions. Native publication proves source absence with a
durable read before borrowing a connection, then rechecks on that connection under policy
locks. Present heads remain locked until publication finishes.

Native delivery clears search-document debt only for acknowledged publications or a
source that no longer needs a document. A vector withheld after source selection stays
owed for another pass. Receipts match the complete identity and published version;
a newer metadata copy settles its original revision's delivery. Copy follow-ups confirm
the exact document in ClickHouse before settling debt.

Each native publication batch sends its vectors alongside its canonical send, and after it
only when one of its entries has a stub document, which is sent only once its row has
landed. Audit publication runs alongside them. A failed canonical send still permits the
independently checked vector send and preserves each target's debt.

Shared canonical retirement holds admission through its final send. It checks the
promoted source identities against erasure policy and requires the shared head to remain
present. Missing heads, erased content and unproven legacy sources are removed below the
retirement version without inserting plaintext or a marker. Definition promotion and
demotion acquire the namespace claim before borrowing a source connection.

A capture, inline or deferred, checks the caller data that `refusals.transcript_content`
reads before it extracts or queues anything: the content, name and any non-standard role
of current and prior messages, session values, tags, served keys, changed files,
instructions, schema names and enums, pipeline arguments, the observation date and the
record key. A capture with one match is refused whole with 422 and the reason
`forgotten`. Standard protocol fields do not become refusal patterns. Enqueue, claim and
every payload-carrying transition share this admission.
A transition also requires its exact source revision and payload hash to remain present.
A refused job ends through a control-only update bound to that same source; its transcript
is never copied into the terminal update. A missing source cannot be recreated.

An extraction also checks the facts it is about to write, before the write. A transcript
can pass admission while the model states a fact whose value is, or contains, content its
writer deleted. The write fence refuses a whole batch that holds one such value, and a
queued capture would repeat that refusal on every attempt. A deletion is a decision, not
a failure: the extraction skips that fact, reports it in `refused` with the verdict
`forgotten`, and writes the other facts, so the capture ends `done` with no attempt spent.
The check costs one policy read per user of the write and, inside a group that matches,
reads by halves until each refused fact is found (`refusals.refused_rows`). A value too
large to verify and an unfinished erasure that may reach the write still fail it. The
fence remains the authority: a deletion that lands between this check and the insert
refuses the batch once, and the next replay skips the fact.
`memory.set`, `memory.bulk_set` and `memory.import` state their values themselves and
answer 422 with the reason `forgotten`.

An owed `memory.delete_version` check carries a hash of the exact checked state.
Recovery compares that hash before writing a missing tombstone. A numeric version
collision cannot turn a different fact into the target of permanent refusal.

Vector maintenance reports only acknowledged replacements. A legacy vector without a
source hash stays held when its complete source cannot be proved; `--delete-old` keeps
that organization's old vectors. Run `memory.reindex` with `force=true`, passing each
call's `next_cursor` back until it is null, to rebuild such vectors from the complete
authoritative values.

Permanent refusal also applies to `memory.restore` and snapshot restoration. Automatic
retirement can still be undone when the content has not been refused. Keeping the
historical row for inspection does not grant permission to publish it again.

## Session digests

A session digest contains complete committed source facts joined by newlines. Each fact
has a corresponding key in `derived_from`, under the same complete identity. A model does
not draft session digest text. Search and other digest consumers reconstruct the text
from the authoritative current heads and withhold any digest whose source is missing,
changed, retired, expired, sensitive, incomplete or awaiting review. A metadata touch
keeps an unchanged fact valid. A legacy digest without a complete proof is withheld.

Publication checks the complete digest text and each source fact against the effective
blacklist before any write. Every digest reader repeats the pattern check, so a later
pattern also withholds an existing digest without waiting for its source sweep.
Under Postgres the publisher holds the checked policy generations through its final
send; a changed generation refuses publication. The composition root supplies the
pattern checker to stores, and an unwired or unreadable policy fails closed.

Digest listing, outline and evidence export scan past withheld candidates to fill their
requested rows. `memory_digest_listing_page_size` bounds candidates per query and
`memory_digest_listing_max_pages` bounds queries per call; both default to 256. If that
budget cannot find enough verified rows or prove exhaustion, the operation returns
`BACKEND_UNAVAILABLE` rather than claiming the listing is complete.

Period planning selects the newest live digest per session before pagination. Source
verification applies to each digest row; a valid row cannot admit another model's stale
digest from the same session.

Period and contrast synthesis remain proposals. A model-generated restatement therefore
waits for independent review before ordinary fact retrieval serves it.
Period synthesis checks its generated text against the blacklist before embedding or
writing, and binds the native commit to that checked policy.

## Rollout

Stop and drain older APIs, workers and command-line writers before applying the additive
ClickHouse and Postgres migrations. Finish pending versioned deletion checks before
the drain. Without a checked-state hash, recovery closes a check that would need
a missing tombstone without deleting the fact; retry the deletion to check its current state.
Keep writes paused until every publisher enforces the
consent rules. If an older writer ran alongside a migrated store, keep traffic paused
until the affected deletion and erasure scopes have been verified again; a migration does
not certify writes admitted by the older build. Existing rows removed before policy recording was
introduced have no reconstructed consent record. Operators needing a historical guarantee
must establish the intended refusals from their deletion records before resuming intake.
Rolling back restores the earlier admission behavior. Audit records use their separate
retention policy and do not inherit namespace deletion windows.
