---
description: Find relationships between entities and trace each edge back to the agent memories that produced it.
seo:
  title: Entity graph for AI agent memory
---

# Entity graph

Loom keeps an entity graph beside the memory rows, in the same ClickHouse database. Entities are nodes. Two
entities named in the same memory share a co-occurrence edge; extraction adds typed `(subject, relation, object)`
triples as a second edge set. The graph is a projection of memory: every edge traces back to the rows that produced
it. Use it for questions vector search cannot answer, such as "what is connected to the billing service".

Entity communities are off by default (`LOOM_ENTITY_COMMUNITIES_ENABLED`).

## What the graph holds

| Table                                                                    | Holds                                                                                                                                   |
| ------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.entity_edges` (+ `entity_edge_memories`, `entity_edge_rows`)       | One row per co-occurrence observation (`co_occur = 1`); readers sum per pair. Source key per pair, and the row and value that named it. |
| `loom.entity_triples` (+ `entity_triple_memories`, `entity_triple_rows`) | Typed triples with `confidence` and the extractor model as `adapter_name`. Source key per triple, and the row and value that stated it. |
| `loom.entity_type_rows`                                                  | The accepted type an extraction gave an entity in one row ([entity types](#entity-types)).                                              |
| `loom.entity_degree`                                                     | Each entity's total co-occurrence degree (`SummingMergeTree`); the hub rules read it.                                                   |
| `loom.entity_canonical_map`                                              | Mention text → canonical entity.                                                                                                        |
| `loom.entity_name_keys`                                                  | The blocking keys of each name the map holds, by which a new name's candidates are read.                                                |
| `loom.entity_communities`                                                | Community id per entity, per level.                                                                                                     |
| `loom.entity_vectors`, `loom.entity_summaries`                           | Embeddings read by the entity legs of search.                                                                                           |
| `loom.derived_facts`                                                     | Numeric facts with unit and date, for computed answers in search.                                                                       |
| `memory.link` edges                                                      | Edges an agent or person asserts (`supports`, `depends_on`, `caused`, …); read by graph-mode search.                                    |

Edges and triples carry `valid_from` / `valid_to` (from the source memory's `valid_at` / `valid_to`) and an
`invalid_at` stamp that retires them. A read with `as_of` sums only observations valid at that instant.

The graph lives in ClickHouse so that edges are written in the same request as their row, erased by the same saga,
and joined against memory without a network hop. The cost: a walk is a series of bounded aggregate queries, so every
walk is capped.

## How the graph is built

The memory row lands first; the graph rows are projections of it. A failed projection is logged to
`loom.memory_projection_failures` and retried, only while the row still has the value that failed to project. It
never fails the write. A `high`-sensitivity bulk entry projects nothing; a `high` `memory.set` projects only the
edges of the entities its writer declared, never its text.

1. **Entities.** The writer passes `entities` on `memory.set`, or `memory.set_from_messages` extracts them. The
   `entity_extractor` worker (`LOOM_ENTITY_EXTRACT_ENABLED`, on) tags rows written without them, off the write path; it
   needs a real LLM provider. A pass works on `LOOM_ENTITY_EXTRACT_PASS_ROWS` rows (40) with up to
   `LOOM_ENTITY_EXTRACT_CALL_CONCURRENCY` model calls in flight (1), each carrying up to `LOOM_ENTITY_EXTRACT_CALL_ROWS`
   values (20) of one namespace, user and session; all three are live settings. No new group of values is sent in the
   second half of the pass's deadline (`LOOM_ENTITY_EXTRACT_MAX_PASS_SECONDS`), and the calls still running at three
   quarters of it are cut, so a slow pass writes what its finished calls extracted and the other rows wait. It sends a
   value in a call of its own when the answer leaves it out or garbles it, or when the provider rejects the call for
   what it carries. Entity text is canonicalised the same way on write and read (articles and possessives stripped, head
   noun singularised, first person mapped to `user`), so "The Billing Service's" and "billing service" are one node. The
   head noun loses a plural ending only when what is left is an English common noun and the name does not end in a
   proper noun, per a noun lexicon derived from WordNet 3.0 that ships with the server: `kits` is `kit` and
   `Billing Services` is `billing service`, while `Texas`, `United States`, `Tomas`, `Kubernetes` and `Postgres` keep
   their "s". A name that is also an ordinary plural folds unless it is a place, a natural object or an acronym: `Gates`
   and `Windows` are `gate` and `window`, while `Wales` and `AIDS` are kept. The lexicon holds names in lower case, so a
   name that ends in such a word keeps its "s" as well (`hearing aids`). A word the lexicon does not know keeps its "s"
   too (`repos`, `webhooks`). A `commit:<sha>` or `error:<name>` name is an identifier, canonicalised the same way but
   never singularised: `error:Timeouts`, or the same name in backticks or quotes, is the node `error:timeouts`. A blank
   or markup right after the colon (`Error: the build failed`, ``error:`Timeouts` ``) makes it prose. Pronouns,
   interjections, light verbs and two-character tokens are dropped, and so is text longer than 256 characters as written
   or once normalised (NFKC turns `ﬁ` into `fi`), on write and in an `entity_filter`; a point write refuses such a fact
   subject or object instead. Rows store each name as written, in this canonical form. Within a namespace, a name the
   alias map (`loom.entity_canonical_map`) has never seen is mapped once: it joins a stored name spelled almost like it
   (`Billing_Service`, `billing service`) when one candidate clearly wins, or maps to itself. Its candidates are the
   stored names that share a blocking key with it (`loom.entity_name_keys`): the same compact form or identifier, the
   same file under a longer root or cut short, the same first or last five characters at a length within two of its
   own. Spellings one write brings that are all new and differ only in case, `-`, `_` or spaces map to one of them.
   The namespace's size and the order its names arrived in change no decision. A name with a map row keeps it, so
   a write never re-points another name, and a new name a person decision names maps to itself. An identifier (a path,
   URL, version, commit or error name) joins only another spelling of itself (`a/server/x.py`, `server/x.py:469` and
   `server/x.py`; never `x.py` and `x.pyi`), and names whose numbers differ stay apart (`shard-12` and `shard-13`,
   `windows 10` and `windows 1.0`, `ghcr.io/acme/api:16` and `ghcr.io/acme/api:15`). A `.js` name without a slash
   (`node.js`) and a date (`2024/01/05`) are names, not identifiers. A stored mapping that breaks that rule joins
   nothing for a read.
2. **Edges.** Every pair of a memory's entities becomes one observation row, at most 100 pairs per memory.
3. **Triples.** An extracted fact's relations become triples, at most 8 per memory. Verbs are normalised to
   `lower_snake`. `namespace.register_ontology` (admin) registers preferred entity types, verbs and attributes with a
   cardinality. An entity type or verb outside the set produces an `ontology_warnings` entry; nothing is rejected.
   Accepted entity types reach the extraction prompt ([entity types](#entity-types)). A bulk entry's `files`,
   `concepts` and `topics` become facet triples about the writing agent (`provenance` `facet`). A facet is the
   agent's, shared by the rows that name it: no revision or retirement of a row closes it.
4. **Supersession closes triples.** When a row supersedes another, the old row's open triples that the new one does
   not attest get `invalid_at`. For a `one` relation (employer, location), the newer value stays current and the older
   one closes when the newer starts. A write that states the older value again while that close runs keeps it open.
   - Values order by the day they start (an undated value starts when it arrives, or a second before its end when
     that end had passed by then), then by arrival to the microsecond, so racing writers agree on one current value.
     Within one write, the later-stated value is newer.
   - Within one write, an undated value in the past tense (`lived_in`, `worked_at`) is older than a dated one, in
     either order: "user lived_in london" next to Paris from Oct 1 leaves Paris current.
   - A value is judged at its newest row: "London from Oct 15, Paris from Oct 14, London from Oct 13" leaves London
     current.
   - A value stated with its own end ("London until December") is never closed early. It stays current beside the
     newer value until that end.
   - An Undo (`memory.restore`) makes the restored value current from the restore on, or from the fact's own later
     start ("moving to Berlin on Dec 1"). The other value closes, and its row stays live. A value dated on a later
     day still wins, and so does a value stated after the Undo. Undoing back and forth adds no weight.
   - A failed close is replayed as of the write or Undo that made it, so a value stated since stays current.
   - A delete and a rejection close none of the row's triples: the value stops being served because no live row
     states it. A write that makes a row `high` through `memory.set`, `memory.update`, `memory.bulk_set` or the
     sensitivity sweep closes the triples no other live row states and keeps one value current itself. Where a
     deleted or rejected row's value was the current one of a `one` relation, the newest value a live row still
     states is stated again shortly after the response: with the row that said London live, deleting the row that
     said Paris leaves London current. Where no live row states another value the relation stays empty. A row that
     expires by time is settled when the expiry sweep writes it.
   - A row that states its value again without a new write of it (a restore, a rollback, a touch that extends an
     expired row, a `high` row written plain again) ends the value stated while it was away when its own is the
     newer, so the relation keeps one current value.

   How an Undo restates its facts and edges, weighs them and is replayed is in
   [memory architecture](../architecture/memory-architecture.md#undo).

A point write (`memory.set`, `memory.update`, `memory.update_by_id`) writes the triples the caller passes in
`relations`, at most 8, over HTTP and in the SDKs' typed operations (not in the MCP listing); it extracts none.
Automatic extraction runs on the bulk path: `memory.set_from_messages`, or a bulk writer that supplies relations.
With the stock fake providers, only the entities you pass form edges.

### Entities on a revision

`memory.update` and `memory.update_by_id` take `entities`, in the same form as `memory.set`. The new version stores
the list, and its pairs are linked to the new value.

| The revision sends             | The row stores entities | The new version's entities                     | Pairs linked to the new value                               |
| ------------------------------ | ----------------------- | ---------------------------------------------- | ----------------------------------------------------------- |
| `entities`                     | either                  | The list sent. `[]` says the value names none. | The pairs of the list. The text is not mined.               |
| A new value and no `entities`  | yes                     | The stored entities the new text still names.  | The pairs of the entities kept and the names mined from it. |
| A new value and no `entities`  | no                      | None.                                          | The pairs of the names mined from it.                       |
| No new value and no `entities` | either                  | The stored entities.                           | Unchanged.                                                  |

- A name is still named when each of its words is a word of the new text, or begins one: the test that decides
  whether a revision still states a relation. The first person, stored as `user`, is always kept: a first-person
  value does not spell it.
- The stored entities are the ones the row's writer declared, or the ones the `entity_extractor` worker tagged a row
  written without them. The two are stored alike, so a revision that sends no `entities` treats them alike and
  mines its new text beside the list it keeps. Only a revision that sends `entities` stops the mining.
- A list sent as `[]` stays empty: the `entity_extractor` worker does not tag that row. A list no stored name is
  left of is empty as on a row written without entities, and the worker tags it.
- A `memory.set` that sends no `entities` and repeats the value its row holds keeps the stored entities, as a revision
  with no new value does, and the `entity_extractor` worker does not read that text again. One over the worker's
  `_parse_failed_` mark, left after replies it could not parse, keeps none: the worker tries that row again.
- Fewer than two entities make no pair.
- A revision that sends `entities` for the value the row already holds removes, after it answers, the row's links
  at that value to every pair the list does not make. An edge that no other row names ends with its link.
- Such a revision adds no weight to a pair the row already links at that value: it observes only the pairs the list
  adds, once each. A pair the row links whose edge has ended stays ended, as after a `memory.set` of an unchanged
  value.
- A `high` row's revision projects the pairs of the list it sends or keeps, as a `high` `memory.set` does, and
  never mines its text. Sending none, it keeps its whole list: its text is not read for names.

### Entity types

`namespace.register_ontology` with `kind: "entity_type"` and `status: "accepted"` registers a type and its description.
Each replica caches a namespace's accepted entries for `LOOM_NAMESPACE_ONTOLOGY_CARDINALITY_TTL_S` (60 seconds by
default), so an accepted type reaches another replica's extraction and reads within that time. While a namespace has
accepted types, `memory.set_from_messages` offers the first 20 by name, each with the first 160 characters of its
description, in its extraction prompt (not in a session capture's), beside the first 20 of the namespace's accepted
verbs as preferred relation words for a relation the text states, read subject first. A relation the text denies, or
says has ended without a date, keeps its own words; one that ended on a date keeps the listed word, with that date as
the fact's `valid_to`. The relation backfill, which gives a relation to a fact the first reading left with two or more
entities and no relation, is not offered the verbs. A fact may then give some of its entities a listed type. A type
outside the accepted set is not stored and yields an `ontology_warnings` entry. Each typed entity of a row the write
stores becomes a `loom.entity_type_rows` row, under the entity's name as the row stores it.

- An entity's type is the accepted type the most distinct rows gave it, the first by name on a tie. Each row votes once:
  a row whose value was given two types votes for the first by name. An entity typed in more than 256 rows is voted on
  256 of them, chosen by a hash of the row id among every row that ever gave it an accepted type, so a retired or
  deleted row takes a place and gives no vote. `facts.list` returns it as `subject_type`
  and `object_type`, and `facts.related` as `entity_type`; "" when it has none. While the namespace accepts no type, no
  read looks it up. The dashboard's Graph view shows the type in brackets after each entity in the selected entity's
  facts and in a selected edge's rows, and after the selected entity's name.
- A namespace with no accepted type, or with verbs only, gets the extraction prompt with no entity-types block.
- A `high` row gets no type: a type is read from the row's text.
- A type counts while its row holds the value that gave it: deleting, revising, retiring or expiring the row, or making
  it `high`, stops its vote, and restoring that value brings it back. The end of the row's validity window does not: a
  type belongs to the entity, not to the dated fact. A type that is no longer accepted is no longer served, and its rows
  take no place in an entity's 256 votes: the read takes the accepted types from `loom.namespace_ontology` in the same
  statement, and the table's sort key skips the granules that hold only the other types' rows, so those count toward no
  row cap.
- Only a write that stores a row types it: an extraction that restates a stored fact unchanged stores nothing, so a
  row stored before its namespace accepted a type gets one only when a write changes it.
- `memory.consolidate` writes its summary as a new value with no type rows and retires the cluster's rows, so their
  votes stop: an entity only they typed reads untyped until a later write types it again.
- A failed type write is neither logged to `loom.memory_projection_failures` nor replayed: it loses that write's votes
  only, and an entity keeps its type while another live row gives it. `memory.set_from_messages` names it
  `entity_types_dropped` in the reply's degradations; a deferred extraction (`defer=true`) logs it.
- The read takes the type rows of the page's entities and checks those that vote against their `loom.memory` row
  under `FINAL`, found by the row's identity, which the type row carries and which is that table's sort key. Both
  tables keep 128-row granules, so the read costs the page's type rows, read three times, and about one `loom.memory`
  granule per voting row in every part that holds the namespace's rows, at most the namespace's rows. Each statement
  of the read stops at 2,000,000 rows scanned (a page whose names fill more than one 64 KiB parameter takes more than
  one): past it the page is answered without types and the reply's degradations name `entity_types_unread`. The
  256-vote limit keeps one heavily typed entity from carrying its page past that cap; a page of several, in a
  namespace of millions of rows spread over many months, can still pass it.
- `memory.set` and the `entity_extractor` worker type no entity.
- `namespace.tune` drafts the verbs a namespace's facts already use and, on an admin's request, entity types a model
  groups the entities its facts are most about into; nothing is registered until an admin accepts a draft
  ([ontology drafts](namespaces-and-sharing.md#ontology-drafts)).

## What a graph read serves

One rule holds for the reads of the graph: **a pair or a relation is served only while a live row states it in its
current value.** The read decides it, from the links between a fact and the rows that stated it
(`loom.entity_edge_rows` for a pair, `loom.entity_triple_rows` for a triple) and from those rows as they are stored
when the read runs. No read waits for a close. A delete, an expiry and a rejection change the row and
write nothing to the graph; a supersession also records an end on the triples its winner does not state, for reads at
a past time. Every read but one stops serving what only the retired row stated as soon as the row is retired: a
`facts.path` with `labeled` or `relations` crosses a triple on its interval alone ([limits](#limits)).

**What is current.** A fact is current while a row linked to it at the value the row holds now is live: not deleted,
of a live status, not expired, its validity not ended. A triple also needs a row whose sensitivity is not `high`. A
triple's own interval is tested as well, and it is half-open: a triple is served from its `valid_from` up to, not
including, its `valid_to`.

| The row is                                            | Its facts                                                                                                                                                                                                                                               |
| ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Deleted                                               | Not served. A fact another live row states stays, with that row as its source, until that row is retired too.                                                                                                                                           |
| Revised                                               | Those of the new value. A triple the new value still states is served at once; one it no longer states is not served on the strength of that row. Its pairs are those the new version is linked to ([entities on a revision](#entities-on-a-revision)). |
| Expired                                               | Not served from the second the expiry passes, before any sweep. A touch that extends the row serves them again.                                                                                                                                         |
| Rejected, superseded, or past the end of its validity | Not served. A triple the winner of a supersession still states is served from the winner.                                                                                                                                                               |
| A proposal                                            | Its pairs are served once it is accepted. Its relations are written neither when it is proposed nor when it is accepted: they are served once a later write states them.                                                                                |
| Restored (`memory.restore`)                           | Served again: the row holds a value its links were written for. A rollback restates no triple a revision ended ([limits](#limits)).                                                                                                                     |

**`as_of`.** The fact's recorded interval is tested at `as_of`, and the rows behind it are tested now: the graph
keeps no history of which row stood behind a fact at a past time. An observation with no recorded end counts while
a live row states the fact now. An observation with a recorded end counts while a row that stated the fact, at any
of its values, is not deleted, not rejected and not a proposal nobody accepted; for a triple, also while that row is
not `high` and the version that stated it is not redacted. A deleted row's facts are served at no time. A fact that
only a value written before rows were linked to facts stated is not served at a past time when that value was
replaced before the `graph_relink` worker linked its row.

**Single-valued relations.** A `one` relation (employer, location) has one current value. Where a deleted or
rejected row's value was the current one, the newest value a live row still states is stated again shortly after the
response; where no live row states another value the relation stays empty
([how the graph is built](#how-the-graph-is-built), step 4). The task that writes it has no record: if its process
dies first, the relation reads empty, never the retired value ([limits](#limits)).

**Sources.** `source_keys` and `sources` of `facts.list` list the rows behind the served triple: the rows that state
it now, or with `as_of` the rows that stated it. A key whose memory was deleted, or revised to a value that no
longer states the triple, is not listed.

**Facts with no row.** A triple stored only as facet edges and a link an agent or a person asserted (`memory.link`)
have no row link. A facet triple is served on its interval, its sources are the keys that name it, and `stale` marks
it when none of those memories is live. A `memory.link` edge is followed as its writer left it.

**Under the Postgres memory authority** the test reads ClickHouse's copy of the row, so a change to a row, a delete
among them, shows in a graph read once it is published: `loom.pg.projection_lag_ms` is that lag
([telemetry](observability/telemetry.md)).

**Before a namespace's rows are linked.** A namespace is read under this rule once a sweep of the `graph_relink`
worker that gives each link the key of its memory has gone past it ([workers](../reference/workers.md)). Until then
a read serves every fact whose interval is open, so a deployment that runs no worker never applies the rule. The
switch is read from the worker's newest status rows and kept by each process. The row is kept for 30 days: where no
worker ran for that long, a process started afterwards reads a namespace as before the sweep until the worker's next
sweep has gone past it. A `facts` read under the rule that cannot read that row fails; a graph-mode `memory.search`
drops its graph legs and answers from its other legs.

Each operation below says how it applies the rule: which facts it tests before it ranks, and what it returns when
the tested ones hold fewer than it was asked for.

## Operations

| Operation                    | Role   | Answers                                                                                                       |
| ---------------------------- | ------ | ------------------------------------------------------------------------------------------------------------- |
| `facts.list`                 | viewer | Triples filtered by `subject`, `object`, `relation` (AND) or `entity` (either end).                           |
| `facts.related`              | viewer | Entities that co-occur with one entity, strongest first, and which side the seed is on.                       |
| `facts.traverse`             | viewer | The neighbourhood N hops out from a seed.                                                                     |
| `facts.path`                 | viewer | The shortest chain of edges between two entities within `max_hops`.                                           |
| `facts.expire_by_adapter`    | admin  | Tombstone the triples one extractor wrote. The memories stay.                                                 |
| `memory.search` (graph mode) | viewer | `search_mode="graph"`: hits one hop from the query's entities ([search and ask](./memory/search-and-ask.md)). |
| `memory.related`             | viewer | Memories that share entities with a given memory.                                                             |
| `memory.timeline`            | viewer | An entity's memories in time order (`entity=…`).                                                              |
| `memory.backlinks`           | viewer | Memories that share a row's entities.                                                                         |
| `namespace.taxonomy`         | viewer | A namespace's top entities, and communities when computed.                                                    |
| `entity.decide`              | admin  | Record that two names are one entity, that they are not, or that a name is no entity; or revoke one of these. |
| `entity.history`             | viewer | A name's cluster and the decisions on it, the names a prefix matches, or the namespace's decision lists.      |

Field lists: [facts](../reference/operations/facts.md), [memory](../reference/operations/memory.md),
[entity](../reference/operations/entity.md). Outside graph
mode, `entity_filter` boosts rows about the named entities, and search's entity legs find rows about an entity the
query names in other words ([retrieval and ranking](../concepts/retrieval-and-ranking.md)).

### Looking a name up

A name given to `facts.list`, `facts.related`, `facts.traverse`, `facts.path` or `memory.timeline` matches every
spelling a stored node can have for it, in the one statement the operation sends: its canonical form, the name as
given in lower case (a `commit:` or `error:` facet row can hold it), and the canonical form in the other number. That
last one finds a plural that the noun lexicon keeps from its singular and back (`repos` and `repo`, `webhooks` and
`webhook`), and a node stored without the name's final "s" (`toma` for `Tomas`). A plural is offered only
where a writer keeps it, so `kit` matches no `kits`, and a word without a vowel is no plural, so `HTTP` does not match
`https`; nor does `API` match `apis`, a plural the spelling rule does not read as one. An identifier (a
URL, a commit, an error name, a version, a file path) has no other number: it names one thing exactly. Rows keep the
spelling they were stored in: `facts.list` shows `toma` until the triple is written again. `facts.traverse` walks
from every spelling with edges at once and reports the first of them as `seed`; a node's `path` starts at the spelling
its first edge is stored on (`mar` for a neighbour of `mar` reached from `Mars`). `facts.path` starts each end from all
its spellings, and its `edges` name the stored nodes. In `memory.search`, an `entity_filter` name also matches the
other spellings of it that the namespace holds, and so do the subject and category of a computed aggregate. The
`entity_type` that `facts.related` returns is the type of the canonical form alone: a node stored without the name's
final "s" (`toma`) gives `Tomas` its neighbours and no type, until a write types `tomas`.

### A name's cluster

Each of those reads, and `memory.related` and `memory.search`, matches a name's cluster in the namespace's identity:
the stored names the alias map joins to it, followed for at most three hops, together with the identity decisions
recorded for the namespace (`loom.entity_decisions`). A `same` decision joins two clusters, a `different` decision
separates two names whatever the map says, and a `not_entity` decision hides a name: a read matches nothing for it,
and the relations, neighbours and nodes that name it are left out. Memory rows that name a hidden name are still
served by their text. A map row between two identifiers that name different things (`file-1` and `file-2`, two
commits) joins nothing until a `same` decision joins them. The identity is read at every call, beside the read's own
statements; nothing is kept between calls.

The answer names what the identity did in an `identity` list, left out when empty: one entry for each asked name it
widened to more stored names (its `display_name`, up to 10 of the stored names it matched, the asked name and the
display name first and the rest by graph degree, their count, and the `same` decision that joined it, if any), and one
with `hidden: true` for each asked name a person hides. A search lists them per namespace, and each hit that matched
through another name of the cluster says which in `entity_via`. A search also lists a name it found in the query text
when a person hides it. The `loom_search` text and a `context.pack`'s memories section print nothing for the list but
one line for each hidden name, `('todo' is marked not an entity in this namespace)`, which names the namespace when it
is another one the search read. Under a token whose read scope is narrowed to a user or a session, an entry names only
the asked name and the stored names the answer's own rows matched. A cluster matches at most 256 stored names, the
asked name first; past that the read matches the first 256 and lists `identity_capped` in `degraded`. When the
identity cannot be read in its time slice (50 ms times `LOOM_LATENCY_BUDGET_MULTIPLIER`, which a ClickHouse across a
WAN raises to about 20), the read matches each name as written and lists `identity_unavailable`.

Rows keep the names they were stored under. In `facts.list`, a single-valued relation stated under two names of one
cluster keeps the value seen last current; the other values carry `current: false` and a `not_current_reason` naming the
join. `facts.traverse` reports the names of one cluster as one node, under the cluster's display name, with the stored
names it reached in `spellings`. Each name a walk or a path reaches brings the other names of its cluster into the
frontier. `facts.path` reads two names of one cluster as one entity, a zero-hop path, and its `path` names each node by
its cluster's display name. `memory.related` counts a source entity once, whichever name of its cluster a row shares.
`facts.list` and `facts.related` give an entity the type that the rows of every name of its cluster the read reached
voted for most.

### Counts over clusters

`namespace.taxonomy` entities, `namespace.summary` top entities and `memory.outline` hubs list a cluster once, under
its display name, with the counts or degrees of its names added up, and leave a hidden name out. Each ranks three
times the entities asked for, reads the identity of those names and keeps the strongest clusters: a name ranked below
them adds nothing to its cluster's count. A taxonomy community leaves hidden names out of its top entities, and one
whose label is hidden takes its first remaining top entity as its label, or is left out when none remains.

The `entity_communities` worker, `loom entity-export` and `memory.consolidate` read the namespace's whole identity:
every join of the alias map and every decision in force, the decisions read with sequential consistency in the
read-your-writes window after a decision. The communities pass reads each pair between the display names of its two
ends: a pair inside one cluster is no pair, a pair that names a hidden name is left out, and the weights of the pairs
between two clusters add up. When its read held every pair of the namespace and none is left between two clusters (each
names a hidden name or lies inside one cluster), it removes the namespace's communities, as it does when no live row
names a pair; a read cut at its bound keeps the last pass. `memory.consolidate` reads two rows as sharing an entity when
they name one cluster under two names, and a hidden name as shared by no row; when the identity cannot be read, it
compares the names as written and lists `identity_unavailable` in `degraded`. The export writes one node per cluster,
under its display name, with its other names (GraphML `aliases`, a JSON list; JSON-LD `owl:sameAs`) and the decisions in
force (GraphML `decisions` on the graph; JSON-LD `loom:decisions`). It leaves hidden names and the pairs inside a
cluster out, and keeps each triple with its ends named by their clusters. `--no-identity` exports the names as stored.

`namespace.taxonomy` keeps its answer in each process and publishes it for the others, under the namespace's newest
memory, map and decision versions: a write, a join, a decision or a revoke makes the next call compute it again. The
versions are read as the decisions are. An answer computed while the identity could not be read is not kept.

### `facts.list`

Unfiltered, it returns the top triples by `co_occur`; `sort_by="recency"` orders by `last_seen`.

| Field                   | Effect                                                                                               |
| ----------------------- | ---------------------------------------------------------------------------------------------------- |
| `include_sources`       | Adds `source_keys`: up to ten keys of the memories behind each triple.                               |
| `include_source_status` | Adds `sources`, each source key with its row's status (`deleted` for a deleted memory), and `stale`. |
| `provenance`            | `extracted` (both ends in the source text), `inferred`, or `facet` (a navigation edge Loom minted).  |
| `as_of`                 | Keeps triples whose interval holds that instant.                                                     |

**What is current.** `facts.list`, `facts.related` and a walk over typed triples (`facts.traverse` with `labeled` or
`relations`) serve a triple under [the rule above](#what-a-graph-read-serves), now and with `as_of`. The test is
applied before the rank, so a page holds `limit` triples a live row states when the read has that many, and
`facts.related` returns no neighbour that only a retired row related. A read with nothing to serve answers
`rows: []` with `truncated: false`, except a list of the whole namespace that stopped at its last tested candidate
(below).

**A list of the whole namespace.** A list filtered by `subject`, `object`, `entity` or `relation` tests every triple
the filter keeps and is exact. A list with none of them ranks the namespace's triples and tests the strongest
`4 × (limit + 1)`; when those hold fewer than a page it tests the strongest `50 × (limit + 1)` and answers with
what it found. `truncated: true` on such a list that returns fewer than `limit` rows means it stopped there: filter
by a name for the exact list. Those second reads are counted in `loom.memory.graph.support_rereads`
([telemetry](observability/telemetry.md#retrieval-quality)).

**The neighbours of an entity.** `facts.related` answers one row a neighbour: `co_occur` is the sum of the triples
on both sides of the entity, and `role` is `both` for a neighbour that is the subject of one served triple and the
object of another. The sum is taken before the cut, so the answer for a smaller `top_k` is the start of the answer
for a larger one. The read ranks the neighbours by the `co_occur` of every triple in the interval and tests the
triples of the strongest `4 × top_k` neighbours. A neighbour keeps its place before every neighbour past those when
all of its triples pass, or when the ones that pass outweigh the first neighbour past them. While `top_k` neighbours
keep their place, the answer is final: it is the one a test of every triple gives. Otherwise the read is made again
with every triple of the entity tested, and counted in the same counter. Equal sums are ranked by name.

**Before a namespace's rows are linked.** In a namespace the `graph_relink` worker's sweep has not gone past
([above](#what-a-graph-read-serves)), `include_source_status` reports a deleted memory's key as `deleted` and marks
`stale` a triple with no live row behind it.

**Consistency.** `facts.list` and `facts.related` read with sequential consistency inside the replication window
after the namespace's last graph write, as a walk does, so a list sent to another replica right after a write reads
it.

From the command line, the triples about one entity with their sources, and the list at a past instant:

```bash
loom call facts.list --namespace local subject=alice include_source_status:=true
loom call facts.list --namespace local as_of="$AS_OF"
```

### `facts.traverse`

The walk trims before it expands. Each hop reads its frontier in parts that each fit one query parameter, sums
observations per pair inside the validity window, drops visited entities, and keeps each parent's `top_k_per_hop`
strongest pairs. A hop-h frontier has at most K^h nodes, each with the names of its cluster
([a name's cluster](#a-names-cluster)). Each entity is reported once, at the first hop that reaches it, through its
strongest parent, so the result draws as a tree.

One recursive query that expands everything and trims afterwards would materialise the whole neighbourhood; on a large
namespace a three-hop walk can exceed the ClickHouse memory limit. Trimming per hop bounds the cost by the answer size.

| Field                   | Default                                  | Effect                                                                                                         |
| ----------------------- | ---------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `max_hops`              | 2 (1–4)                                  | Walk depth.                                                                                                    |
| `top_k_per_hop`         | 20 (up to 100)                           | Children kept per parent per hop.                                                                              |
| `min_co_occur`          | 1                                        | Minimum observations per pair.                                                                                 |
| `max_nodes`             | 400 (up to 5,000)                        | Hard bound; `truncated=true` when hit.                                                                         |
| `as_of`                 | unset                                    | Keep observations valid at that instant.                                                                       |
| `labeled` / `relations` | false / unset                            | Walk typed triples (all, or only these verbs); nodes carry `via_relation`, `via_direction`, `via_provenance`.  |
| `hub_degree`            | 0 (off)                                  | A node with total degree at least this is a hub.                                                               |
| `hub_share`             | `LOOM_FACTS_TRAVERSE_HUB_SHARE` (0.01)   | A node is a hub when the edge that reached it is at most this share of its degree.                             |
| `rank_by`               | `LOOM_FACTS_TRAVERSE_RANK_BY` (`cosine`) | Per-hop trim: `co_occur`, `specificity` (`via_co_occur / degree`) or `cosine` (`via_co_occur / sqrt(degree)`). |

Each node reports `hop`, `cumulative_weight`, `via_co_occur`, `path` (the stored chain to the node), `valid_from` /
`valid_to`, `degree`, and `community_id` when communities exist. Nodes are ordered by hop, then weight.

**What a walk over pairs follows.** A walk without `labeled` or `relations` follows a pair under
[the rule above](#what-a-graph-read-serves): only while a live row names both of its entities in its current value.
A parent whose strongest pairs lost their rows still yields its weaker ones: a hop keeps each parent's first
`top_k_per_hop` pairs, in rank order, that a live row names. A seed whose pairs all lost their rows returns no node,
with `truncated: false`. A pair's `via_co_occur` still counts a retired row's observations while another row keeps the
pair.

A hop tests only the pairs a parent can keep. It ranks a parent's pairs, tests the first `4 × top_k_per_hop` of them
and keeps the first `top_k_per_hop` that pass, which are the pairs a test of every pair would keep whenever the parent
has no more pairs than that or `top_k_per_hop` of them pass. A parent with more pairs and fewer passing ones may hold
live pairs further down its rank, so the hop is then read a second time with every pair tested before the trim. A
`facts.path` frontier does the same, and is also read a second time when a parent's tested pairs cannot tell it
whether a trim happened. A walk from an entity with thousands of pairs therefore tests a few dozen of them, and the
answer is the one a test of every pair gives. The second reads are counted by operation in
`loom.memory.graph.support_rereads` ([telemetry](observability/telemetry.md#retrieval-quality)): they are frequent
only where most of an entity's strongest pairs belong to rows that are gone.

A walk over typed triples (`labeled`, `relations`) follows a triple under the test `facts.list` serves it by
([above](#factslist)), with the same window a hop over pairs tests. In a namespace the `graph_relink` worker's sweep
has not gone past, a walk follows every open pair and every open triple.

**Remembered walks.** A walk is remembered for `LOOM_MEMORY_FACTS_TRAVERSE_TTL_S` (60 seconds) per seed and
arguments, and dropped when the namespace's graph is written. An insert into a graph table records a write. So does
a memory write that changes what a row holds: a delete or any other retirement, a rejection, a proposal, a revision
of the value or of a row that held no pair (an expired one made live again), a touch that extends an expired row, a
restore, a rollback, a demotion by the expiry sweep and an accepted proposal. A memory write over a live row that
retires nothing and changes no value records none, so the remembered walks stay. A row that expires or whose
validity ends does so with no write: a remembered walk can serve its pairs until the walk's own lifetime ends.

**Hubs.** Generic entities ("user", "pr") co-occur with everything. A hub is reported (`hub: true`, listed in `hubs`)
but not expanded. The seed always expands, so seed from a hub to see its neighbourhood. `hub_share` is the default
rule because it does not depend on the namespace's degree scale. `hub_degree` is namespace-specific; read the degree
tail before setting it.

### `facts.path`

A bounded bidirectional breadth-first search over the same edges, meeting in the middle. `max_hops` (1–4, default 3)
bounds the total length. The answer is `found`, `path` and `edges` with each pair's `co_occur` and validity. A path
over pairs crosses a pair under the test a walk follows it by, now and with `as_of`. Every path reads with
sequential consistency inside the replication window after the namespace's last graph write, as a walk does.
`truncated=true` means the answer may be incomplete. `found=false` with `truncated=false` means no connection within
`max_hops`.

### One rule for every other reader

Every other read that lists a name or a row from the graph applies [the same rule](#what-a-graph-read-serves): a
pair or a relation counts only while a live row states it in its current value.

| Reader                           | Under the test                                                                                                                                                                                      |
| -------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory.search` graph expansion  | A query entity reaches a neighbour only over a pair a live row names. With `query_date` the pair is tested as a walk with `as_of` tests it.                                                         |
| `memory.search` triple match     | A row is boosted for a matched relation only while its current value states that relation.                                                                                                          |
| `namespace.summary` top entities | An entity is listed only while a pair a live row names holds it.                                                                                                                                    |
| `memory.outline` hubs            | The same.                                                                                                                                                                                           |
| `entity_communities` worker      | A pass builds its communities from the pairs live rows name. An entity no such pair holds is in no community of the next pass. When no pair is left, that pass removes the namespace's communities. |
| `loom entity-export`             | The export holds the facts a live row states. With `--all` it holds every stored fact that was not retired, and its description says so.                                                            |
| `memory.backlinks`               | An entity is shared with another memory only while a live row under each of the two keys names it in a pair. A deleted memory lists none. An entity whose total degree is over 500 is not followed. |

A graph-mode search whose expansion finds no such pair, or whose triples match no such relation, answers from its
other legs. An expansion over several namespaces tests each pair in the namespace that stores it. A link an agent or
a person asserted (`memory.link`) has no row behind it and is followed as its writer left it. A relation stored only
as facet edges (`<agent> modifies <file>`, `<agent> about <topic>`) has no row behind it and boosts no row in the
triple match.

The summary and the outline list three times the entities asked for ([counts over clusters](#counts-over-clusters)),
and test the strongest of them first: four times the number they list. When fewer than the number they list pass,
they rank further down once, to fifty times it, and answer with what they found.
An entity is tested on its four strongest pairs. One that has more pairs, none of those four named by a live row, has
every pair tested in a second read of that entity alone, counted in `loom.memory.graph.support_rereads`
([telemetry](observability/telemetry.md#retrieval-quality)).
The communities pass tests the strongest pairs it reads: `LOOM_ENTITY_COMMUNITIES_MAX_EDGES` of them and one more.
It removes a namespace's communities only when that read held every pair of the namespace and found none a live
row names.
The export tests every fact of the namespace.
`memory.backlinks` counts, for every memory, the entities it shares with the asked memory, and lists the memories
that share most first. A memory shares an entity the read follows when it names that entity first in a pair, or
holds the asked memory's own pair of that entity and one the read does not follow.

Each of these reads a namespace as before until the `graph_relink` worker's sweep has gone past it
([above](#what-a-graph-read-serves)).

## Example

```python
from loom import Agent

async with Agent("dev", "local", "sre-bot", base_url="http://localhost:7777") as agent:
    await agent.memory.set(
        "billing/depends_on",
        "The billing service reads invoices from the ledger database.",
        entities=["billing service", "ledger database"],
    )
    walk = await agent.facts.traverse("billing service", max_hops=2, top_k_per_hop=10)
    for node in walk["nodes"]:
        print(node["hop"], " > ".join(node["path"]), node["via_co_occur"])

    route = await agent.facts.path("billing service", "ledger outage")
    print(route["found"], route["path"], route["truncated"])
```

Over HTTP, a walk as the graph stood at a past instant:

```bash
curl -s localhost:7777/v1/facts.traverse -H "Authorization: Bearer $LOOM_API_KEY" \
  -H 'content-type: application/json' \
  -d '{"org":"dev","namespace":"local","seed_entity":"billing service","max_hops":2,"as_of":"'"$AS_OF"'"}'
```

Over MCP, call `loom_op` with `op="facts.traverse"`.

## Correcting identity

The alias map joins names automatically, and a join can be wrong (`memorycard.tsx` and `memory-card.tsx` are two
files) or missing (`k8s` and `kubernetes`). A namespace admin corrects it with `entity.decide`; every read applies the
decision from the next call on, on any replica, and a revoke undoes it exactly. A decision rewrites no memory row and
no graph row: reads apply it ([a name's cluster](#a-names-cluster)). It holds for every date, past-time reads
included, and only in the namespace it names.

| `decision`   | Names                                       | Effect on reads                                                                                           |
| ------------ | ------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| `same`       | `entity`, `other`                           | The two clusters are one entity. `keep` names the side whose name the cluster shows (`other` by default). |
| `different`  | `entity`, `other`                           | `entity` leaves the cluster of `other`, whatever the map says.                                            |
| `not_entity` | `entity`                                    | Reads match nothing for the name and leave out the relations, neighbours and nodes that name it.          |
| `revoke`     | `decision_id`, or the names of the decision | The decision stops applying; reads answer as if it had never been made.                                   |

**Preview first.** A call is a dry run unless it sends `dry_run: false`. The dry run answers the cluster before and
after (each listed to 50 names, with `members_total`), the facts and memories each name holds, the values of
single-valued relations that stop being current, a type conflict, and `rows_not_separated`: the served rows stored
under one name of a separated pair whose text names only the other, which a separation cannot reach. A count not made
in time is null and named in `preview_incomplete`, never 0. A commit needs a `reason`, 1 to 512 characters. A repeat of
a decision in force, and a revoke of a revoked one, write nothing and answer `applied: false` with the existing
decision; a retry, or two admins deciding at once, write one decision.

**What it refuses.**

- Two names that name different commits or versions are never one entity: a `same` on them answers 422
  `identifiers_differ`, with no override. Two names that only look like different identifiers (digit runs, file
  paths, URLs, error names) are listed in `warnings` as `identifier_mismatch` and need
  `allow_identifier_mismatch: true` to commit.
- A name no memory has stored answers 422 `unknown_name` with the nearest stored names in `did_you_mean`;
  `allow_unknown: true` decides it before a write names it.
- A decision against one in force (a `same` across a `different`, a `different` beside a `same`) answers 409
  `PRECONDITION_FAILED` with the decisions in its way in `blocking_decisions`: revoke that one first. A cluster too
  large to read whole answers 409 `cluster_too_large` for `same` and `different`.
- When the identity cannot be read in time, the call answers 503 with reason `identity_unavailable` and writes
  nothing.
- A caller below admin that reads the namespace gets 403 `AUTH_INSUFFICIENT` whose message ends with where a namespace
  admin decides identity in the dashboard, so an HTTP or SDK client can tell its user. A caller that cannot read the
  namespace gets the refusal any op answers it. Over MCP the op is refused with `OP_NOT_ON_MCP` and the same places.

**Reading decisions.** `entity.history` with `entity` answers the name's cluster (each member with how it joined: the
map's strategy and confidence, or the person decision that joined it, and its hidden state), the decisions that name
it, the automatic joins of its cluster and the upgrade's separations. With `prefix` (2 to 64 characters) it lists up to
20 stored names whose whole name, path segment or word starts with it, each with its cluster's other names, so
`payments` finds `src/payments.py`. Without either it lists the namespace's decisions by name, revoked ones included;
`only` picks one list (`decisions`, `automatic_joins` lowest confidence first, `upgrade_separated`, or `matches` for a
prefix's names alone), and each list pages with its own `next_cursor`. Send `decided_by: "person"` to answer who
decided something.

**In the dashboard.** The Graph view's Inspector has an Identity section for the selected node: its display name,
each other name with an **automatic** badge (the strategy and a confidence band) or a **decided** one (who, when and
why), the decisions that name it, and the upgrade's separations, with **Same entity as…**, **Not the same**,
**Not an entity** and **Revoke…** for an admin. The memory drawer's entity chip names the alias it matched ("Same entity
as `memorycard.tsx` (automatic, spelling variant)") with **Not the same** and **Open identity**, an address that opens
the node's Identity section. Settings → Structure has an Entity identity panel with four lists: Names (a name search,
or the most-written names, each with a checkbox for a batch **Not an entity**), Decisions, Automatic joins, and, for
90 days after the [one-time identity pass](#the-one-time-identity-pass), Separated by the upgrade. Each decision opens
a dialog that runs the dry run, asks for the reason and records it; the toast that confirms it offers **Revoke…**.
Anyone who reads the namespace sees all of it; the controls are an admin's
([dashboard](./dashboard.md#the-pages)).

## Maintaining the graph

| Task                                | How                                                                                                                                                                                                      |
| ----------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Roll back a bad extractor's triples | `facts.expire_by_adapter(adapter_name=…, max_confidence=…)`. The memories stay.                                                                                                                          |
| Export the graph                    | `loom entity-export --org O --namespace N --format graphml` (or `jsonld`; `--all` adds the facts whose interval ended and the facts no live memory states; `--no-identity` exports the names as stored). |
| Cluster entities into communities   | Set `LOOM_ENTITY_COMMUNITIES_ENABLED=true` (below).                                                                                                                                                      |
| See it                              | The dashboard's Graph view ([dashboard](./dashboard.md)).                                                                                                                                                |
| Correct a join                      | `entity.decide`, or the Identity section and Settings → Structure ([correcting identity](#correcting-identity)).                                                                                         |

The `entity_communities` worker runs label propagation per namespace into `loom.entity_communities`, read by
`namespace.taxonomy`, graph-mode expansion and `community_id`. It covers namespaces with consolidation on plus those
walked in the last `LOOM_ENTITY_COMMUNITIES_WALKED_DAYS` (14). It drops the highest-degree entities first
(`LOOM_ENTITY_COMMUNITIES_HUB_DROP_FRACTION`) and doubles that fraction while one community holds more than
`LOOM_ENTITY_COMMUNITIES_GIANT_SHARE` of the entities, so generic tokens cannot fuse the graph into one community.
A pass takes the namespaces in (org, namespace) order, from after the last one the previous pass reached to the end, and
the walk after that starts again at the first. A pass starts no namespace past three quarters of its deadline, and the
next one follows `LOOM_ENTITY_COMMUNITIES_BEHIND_INTERVAL_SECONDS` (60) later instead of an interval later, so a walk
longer than one pass still ends within about one interval. A namespace that fails waits for the next walk, which a walk
of one pass brings forward as any worker's partial pass does
([`LOOM_WORKER_PARTIAL_RETRY_S`](../reference/workers.md#how-workers-run)). A longer walk does not bring it forward,
since a retry would rerun the whole walk and the walk's clean passes would reset its backoff. A namespace that fails in
every walk makes one partial pass a walk: the streak never reaches three, so the worker is not DEGRADED and
`LoomWorkerFailing` does not fire for it; the failure shows on that pass's status row and in the log.

### The one-time identity pass

Graph links an older build wrote can hold the name a join gave them rather than the name their memory's text names.
The `entity_redecide` worker runs once over every namespace, after every replica runs the build that keys names
(`loom.entity_name_keys`), in three steps across the deployment:

1. **Keys.** Every stored name gets its blocking keys, so the resolver finds it as a candidate.
2. **Repair.** A graph link whose endpoint a join gave it is written again under the name its own memory's text names.
   The names a namespace's stored joins connect, older versions included, form a group; an endpoint whose text does not
   name it and names exactly one other name of its group is re-derived to that name, with its aggregate and type rows,
   and the old link row is deleted. The text is matched as `entity.decide` matches it when it counts the rows a decision
   cannot separate. Each aggregate row stands as the old name's row did for that memory: its validity, the close that
   ended it and when it was seen, so a value a later value superseded stays superseded under its new name, and for a
   triple its confidence and adapter, so `facts.expire_by_adapter` still removes it with its extractor's other triples.
   A value stated again after that close (an Undo, a restore, or the settle that gives a single-valued relation back the
   value a live row holds) stays current under its new name: the marker row that stated it again goes to the new name
   too. A link stays as stored, counted as not re-derived, when its text names no single other name of its group for an
   endpoint, when both its ends would become one name, or when no stored version holds its memory's value. A link whose
   ends would become one name is still deleted when another link of the same memory re-derives one of its endpoints: the
   delete takes every row of that memory holding the endpoint, and the memory keeps the other link's replacement.
3. **Sweep.** Chains in the alias map become one hop, a cycle ends at its smallest name, and a join the identifier
   gate refuses becomes a self row with an `upgrade_separated` entry naming the pair, which a person can undo with
   `same`. Then names whose own row is a self row and that share a compact form (`github actions`, `github-actions`)
   join the one with the largest star, unless a person decision names a name of one of their stars or the gate refuses
   two of them, or a member of a smaller one against the largest.

Reads answer the same before and after the flatten; only the variant joins change what they serve. The pass waits
while an erasure may reach the namespace in hand, while a link-table mutation is unfinished and, in the repair, until
the `graph_relink` worker has keyed the namespace's links. An org that is suspended or deleting, or whose registry row
changed while the pass walked, is stepped past and caught up once it takes work again. A namespace the pass has swept
is never visited again, also by a walk that starts over once its cursor expires with the worker's status rows.
`memory.health` reports the pass in `identity`: `pending`, `swept` or `not_needed`, with the namespace's counts once it
has swept it.

## Settings

| Setting                                      | Section                                                                                                                      |
| -------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_FACTS_TRAVERSE_HUB_SHARE`, `…_RANK_BY` | [Namespace health, knowledge graph, communities](../reference/configuration.md#namespace-health-knowledge-graph-communities) |
| `LOOM_ENTITY_COMMUNITIES_*`                  | Same section.                                                                                                                |
| `LOOM_ENTITY_EXTRACT_*`                      | [Consolidation](../reference/configuration.md#consolidation)                                                                 |
| `LOOM_MEMORY_SEARCH_GRAPH_SEED`              | [MemorySearch](../reference/configuration.md#memorysearch)                                                                   |

## Limits

- **Co-occurrence is not a relation.** Two entities in one memory are linked whatever the sentence says. Use typed
  triples (`labeled`, `relations`) or `memory.link` when the relation matters.
- **The graph is only as good as the entities.** Rows without entities add no edges until the `entity_extractor`
  worker reaches them.
- **Walks are bounded.** Read `truncated` before concluding two entities are not connected.
- **A typed path follows every open triple.** `facts.path` with `labeled` or `relations` crosses a triple on its
  interval alone, so it can cross one whose row was deleted. `facts.list`, `facts.related`, a walk and a path over
  pairs do not: they serve a fact only while a live row states it.
- **A rollback restates no triple.** A triple a revision ended stays ended when `memory.rollback` or
  `namespace.rollback` brings the earlier value back: it is listed again once a later write states it.
- **The neighbours of a hub cost its triples.** `facts.related` sums every triple an entity is an end of before it
  ranks, with the test or without it. On synthetic rows an entity with 100,000 triples, a tenth of them stated by
  deleted rows, answered in 0.5 s (0.2 s where the test does not apply). Where the entity's strongest neighbours
  have all lost their rows the read is made again with every one of its triples tested, which took 5.7 s on those
  rows.
- **Degree counts every open pair.** The `cosine` and `specificity` rankings, the hub rule (`hub_share`,
  `hub_degree`) and a node's reported `degree` read a neighbour's degree, which still counts a pair no live row
  names any more. Such a pair is not followed, but it can lower the rank of a neighbour that live rows name, or
  hold it as a hub. The `degree` beside a top entity of `namespace.summary` or a hub of `memory.outline` is that
  count too: the entity is listed because a live row names one of its pairs, and its number can include pairs no
  live row names.
- **Backlinks follow no hub.** Under the test, `memory.backlinks` shares no entity whose total degree is over
  500, the degree at which a graph-mode search drops a query entity: an entity that common does not say which
  memories belong together. A memory that shares only such an entity with the asked one is not listed. One that
  shares it beside another entity is listed for the other entity when it names that entity first in a pair, or
  holds the asked memory's pair of the two. In a namespace the `graph_relink` worker's sweep has not gone past,
  the read follows every entity. Both forms find the asked memory's own links by its key name, which reads the
  namespace's links by key name.
- **A communities pass tests the strongest pairs only.** In a namespace with more pairs than
  `LOOM_ENTITY_COMMUNITIES_MAX_EDGES`, a weaker pair a live row names is in no community while the strongest
  pairs fill the read. Where no live row names one of those strongest pairs, the pass writes nothing and
  removes nothing: the namespace keeps the communities of its last pass.
- **An erasure reads a pair's owner by key name.** A user's erasure removes the graph links of the keys that user
  holds and of the summaries built from that user's memories. Where another user's memory under the same key name
  names a pair and no other key name links it, the pair is removed with them: no walk reaches it until a new value
  names the pair.
- **A settle has no record.** The value a retirement brings back is written by a task of the process that wrote the
  retired row. If that process dies before the task runs, the relation reads empty, never the retired value, until
  the next retirement of a row that links a value of it, the next revision that drops one, or a new value
  ([consistency boundaries](../architecture/failure-and-recovery.md#consistency-boundaries)). An erasure of a user
  retires that user's rows with no insert and runs no settle: a relation whose current value only the erased user
  stated reads empty until the next write that touches it.
- **The one-time pass leaves some old counts.** Rows search still serves whose entities hold a joined name their
  text does not name are counted (`residue_rows`) and not rewritten. A join reversed before the pass whose version a
  merge removed leaves no trace, so its links are neither repaired nor counted. The old name's aggregate rows, type
  votes and vectors stay: its co-occurrence and degree still count the moved links, and are not served once their
  link rows are gone. A repair page read again, by a pass that follows one stopped before its delete or by a second
  runner, adds its re-derived links' co-occurrence again; no fact is lost or served under a wrong name.
- **A `not_entity` hides the spellings that exist.** A spelling of the name written after the decision is a new
  name, and is not hidden until a decision names it: the Names list finds it.
- **A separation leaves older rows joined in one filter.** A row an older build stored under the
  joined name, while its text names the other, keeps that name: search's entity filter still finds
  it under the name it was stored with. The dry run counts these rows (`rows_not_separated`).
- **Validity is valid time.** `as_of` reads when a fact held, not when Loom learned it.
- **The graph keeps no history.** `as_of` filters the graph as it is projected today: the interval is read at
  `as_of`, and which rows stand behind a pair is read now. An answer to a
  call that sent it carries a `coverage` block whose graph kind is at level `today_only`, whose gap is
  `todays` and whose `complete` is false. The graph reads have no `known_as_of`: sending it is refused
  with `PAST_TIME_UNSUPPORTED` ([past-time reads](memory/past-time-reads.md#reads-that-filter-todays-state-by-a-date)).
- **A stored name keeps its spelling.** A row can say `toma` or `kubernete`, from a build that cut every final "s"
  ([rolling upgrades](../architecture/rolling-upgrades.md)); lookups by `Tomas` or `Kubernetes` find it, and a new
  write of the name stores `tomas` beside it. A lookup by a name also reaches a lookalike that differs by a final "s"
  (`Lucas` reaches `luca`).
- **A new value closes an older one only under the same spelling of the subject.** A single-valued fact about `Tomas`
  leaves open the value a row holds for `toma`, and one about `repos` the value held for `repo`: a spelling that a
  lookup also tries is no proof of one entity. `facts.list` by the name returns both values until the row that
  states the older one is superseded, expires or is deleted. Under two names the identity joins, the older value is
  served with `current: false` ([a name's cluster](#a-names-cluster)); no row is closed.

## Related

- [Search and ask](./memory/search-and-ask.md): graph mode.
- [Writing memories](./memory/writing.md): passing `entities`.
- [Extraction](./memory/extraction.md): where extracted entities and triples come from.
- [Memory architecture](../architecture/memory-architecture.md): the projection writers.
- [Entity identity](../architecture/entity-identity.md): how reads combine the alias map and the decisions.
- [Workers reference](../reference/workers.md).
