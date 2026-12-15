# Search and ask

`memory.search` returns ranked hits for the agent to read. `memory.ask` runs the same
retrieval and has an LLM write an answer grounded in those memories, citing their keys.
Both abstain when memory does not support an answer, and say why in `abstain_code`. This
page owns the abstain codes. The ranking model is in
[retrieval and ranking](../../concepts/retrieval-and-ranking.md); the query path is in
[memory architecture](../../architecture/memory-architecture.md).

Over MCP, agents use the `loom_search` tool, which searches memory, profile, knowledge
and conversations in one call. `memory.search` is not an MCP tool of its own. See
[unified search](../unified-search.md).

## The read operations

| Operation                 | Returns                                                                                                                              |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `memory.search`           | Ranked hits with scores, abstain and risk.                                                                                           |
| `memory.ask`              | A synthesised, cited answer, or an abstain.                                                                                          |
| `memory.search_trace`     | The vector leg of `memory.search`, with a per-hit scoring breakdown (no fusion, assembly or reranker).                               |
| `memory.search_trace_log` | Past searches of the namespace: keys and scores returned, abstain, risk, latency.                                                    |
| `memory.get`              | One row by exact key.                                                                                                                |
| `memory.bulk_get`         | Up to 1,000 keys in one round trip, each as `memory.get` answers it (without `conflict_verdict` and `code`); `missing` lists misses. |
| `memory.list`             | Keys and types under the identity, by recency or score; at most 1,000 per call.                                                      |
| `memory.timeline`         | Rows about an entity, tag set or key prefix, in time order.                                                                          |
| `memory.related`          | Rows that share entities with a known key, ranked by overlap.                                                                        |
| `memory.recall`           | The raw conversation turns behind the facts. See [below](#memoryrecall).                                                             |
| `memory.brief`            | Orientation on a task: an answer, its grounding, unknowns, what to read next.                                                        |

All are viewer ops. Reads default to `agent="*"` (every author in the namespace):
membership is the read boundary, and `agent` records authorship. Pass `agent` only to
narrow to one author.

## `memory.search`

### What a hit carries

| Field                                           | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `memory_key`, `content_excerpt`                 | The row and the text it matched on.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `similarity`                                    | Cosine to the query in [0, 1]. Threshold on this; no boost is added to it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `rank_score`                                    | The score the list is sorted by: the fused score, under `rrf` a reciprocal-rank sum (about 0.03). After a reranker that changed the order it is the pool's score for the rank the row now holds (above 1.0 where the pool's own was, as a parent-boosted chunk's can be), and its own fused score is `score_components.rank_score_pre_rerank`; a kept order leaves every row its own score. A row moved down because its linked code changed scores between its new neighbours (a decision `loom_search` merges in keeps its own score). A key's newest row in a better-ranked row's place scores as that place (`score_components.newest_of_key`), above its own by `newest_of_key_lift`. |
| `below_threshold`                               | Under the similarity floor but kept (`floor_mode="readmit"`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `source`                                        | `fact` (memory embeddings), `chunk` (a passage of a long value) or `summary` (a session digest).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `parent_memory_key`                             | For a chunk, the memory it belongs to.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `status`, `superseded_by`                       | Lifecycle state; a superseded row served on request names its successor.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `source_class`, `verified`                      | How the content entered memory, and whether a live attestation stands.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `valid_at`, `created_at`                        | Validity time and record time.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `score_components`                              | The main ranking terms (`explain=true` for more; `foreign=1.0` marks a hit from another namespace).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `namespace`                                     | The source namespace on a cross-namespace search.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `fact_scope`, `fact_branch`, `fact_scope_label` | Where a memory kept for one session, branch or person applies, its branch, and the label a line prints ([scoped memories](#memories-kept-for-one-session-branch-or-person)); absent on a row that applies everywhere.                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `fact_scope_ended`                              | A session memory whose session idled, or a branch memory written before its branch merged ([scoped memories](#memories-kept-for-one-session-branch-or-person)); absent otherwise.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `contradicted_by_user`                          | The date of the newest user correction that marks the hit as said to be wrong ([marked memories](user-corrections.md#marked-memories)); `""` when nothing marks it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |

The response adds `abstain`, `abstain_code`, `retrieval_risk`, `candidates_total`,
`namespaces_searched`, `pending_extraction`, `degraded` and `next`.

### Modes and recipes

`search_mode` picks the fusion:

| Mode          | Ranks by                                         |
| ------------- | ------------------------------------------------ |
| `semantic`    | Cosine only. The server default.                 |
| `rrf`         | Reciprocal-rank fusion of lexical and semantic.  |
| `lexical`     | Token overlap only (identifiers, exact phrases). |
| `hybrid`      | `alpha` × lexical + (1 − `alpha`) × cosine.      |
| `bm25_hybrid` | IDF-weighted BM25 fused with cosine.             |
| `graph`       | Entity-edge expansion plus triple-match boosts.  |
| `related`     | Facet overlap (tags and `entity_filter`).        |
| `temporal`    | Date-aware ordering.                             |

A request that sets neither `search_mode` nor `recipe` gets the namespace's
`retrieval_defaults.search_mode`, else `LOOM_MEMORY_SEARCH_DEFAULT_MODE` (`semantic`).
The Python SDK's `search` always sends `search_mode` (default `rrf`), so the server
default applies to HTTP and MCP callers that leave it out.

`recipe` is a named preset. It fills only fields the caller left unset, so
`{"recipe": "quality", "hyde": false}` runs without HyDE:

| Recipe     | Sets                                                       |
| ---------- | ---------------------------------------------------------- |
| `fast`     | `semantic`, no HyDE, no unmatched candidates.              |
| `balanced` | `rrf`, no HyDE.                                            |
| `quality`  | `bm25_hybrid`, HyDE allowed, at least 50 extra candidates. |
| `verbatim` | `lexical`, `alpha` 0.85.                                   |
| `code`     | `bm25_hybrid`, `alpha` 0.75.                               |
| `temporal` | `temporal`.                                                |
| `graph`    | `graph`.                                                   |

`retrieval_budget` (`fast`, `standard`, `deep`) sets the cost. `standard` runs cheap
recall first and adds the LLM, graph and rerank legs only when the planner or a
weak-result fallback calls for them. `fast`, like the `fast` recipe, makes no LLM call,
whichever field asks for one: no HyDE, graph triples, retry judge or `builtin:openai`
rerank. A count or sum question still gets its computed answer when the
query parser reads its intent, matched on the predicate without LLM synonyms; when the
parser cannot, the search answers from recall alone. It also runs no set-expansion legs (the
extra vector legs a question naming a collective noun, such as "siblings", gets for its
instance phrases). `context.pack` runs its memory search the same way in every mode, keeping
its recipe's planes.

A computed count or sum (`derived_aggregate`) covers live memories only. The amounts and
dates a memory was written with stop counting, and leave the listed items, once the
memory is deleted, retired, expired, past its `valid_to` or marked `high`, and they count
again after `memory.restore`. When no live memory is left behind the answer, the search
answers as if those memories had never been written: it returns no computed answer and
serves its other results. A question that names a category is the exception. When the
predicate has live memories in other categories, the search computes over those and marks
the answer `[category filter broadened]`. A revised memory is live: the amounts written
with the value it replaced still count beside those of its current value.

`LOOM_READS_LLM_FREE=true` applies the same rule to every search, whatever its recipe or budget, and
to every other read: a search also skips the spelling-fix embedding and runs no
namespace reranker (a reranker is a model call, so only one the request names runs, and never
`builtin:openai`), `memory.ask` answers 409 `READS_LLM_FREE` unless it asks with
`allow_synthesis=false`, and `memory.brief` returns its evidence with no answer
([LLM-free reads](../../architecture/llm-architecture.md#llm-free-reads)).

### Filters and scope

| Field                                                          | Effect                                                                                                                                            |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory_type`                                                  | One type. Unset: every searchable type except `reflection`, which only an explicit filter returns.                                                |
| `tags` / `tags_soft`                                           | OR filter on tags; with `tags_soft`, a boost (`tag_boost`) instead.                                                                               |
| `category` / `category_soft`                                   | The same for a registered category.                                                                                                               |
| `demote_tags`                                                  | Sinks matching rows to the bottom without dropping them.                                                                                          |
| `entity_filter`                                                | Rows naming these entities.                                                                                                                       |
| `user_id`, `session_id`, `run_id`                              | Narrow to one end user, session or run; `-` means no filter.                                                                                      |
| `read_scope`                                                   | `own_user` or `own_session`. A token's `read_scope` claim is a ceiling a request can only narrow.                                                 |
| `namespace_scope`                                              | `this` (default), `all_mine` (the caller's own namespaces too, up to the fan-out cap; the rest in `namespaces_skipped`) or `taken_up` (below).    |
| `exclude_keys`                                                 | Up to 200 keys the caller already holds, removed before the window is cut.                                                                        |
| `kinds_first`                                                  | Up to 16 kinds (a row's `kind:<name>` tag) whose rows are served ahead of the rest on the first page, each group in rank order ([kinds](#kinds)). |
| `include_duplicates`, `include_superseded`, `include_proposed` | Serve rows the default hides.                                                                                                                     |
| `reviewed_only`                                                | Only memory rows a person other than their writer attested at their current content ([reviewed rows only](#reviewed-rows-only)).                  |
| `known_as_of`, `as_of`, `as_of_basis`, `stated_dates_only`     | Search what was recorded at another time, in this namespace alone, with `coverage` ([past-time reads](./past-time-reads.md#search-and-ask)).      |
| `observation_date`                                             | `YYYY-MM-DD` anchor for relative dates in the query ("last week").                                                                                |
| `top_k`                                                        | Window size, default 5, at most 500.                                                                                                              |
| `bodies`, `body_budget_tokens`                                 | How much of each value rides the hit (`full`, `excerpt`, `none`, `unit`, `source`).                                                               |
| `short_summaries`                                              | A `kind:summary` row is served by its first 200 characters under `full` too ([kinds](#kinds)). Off by default.                                    |
| `render="reader"`                                              | Also return the hits as `memory.ask` reads them (`reader_block`).                                                                                 |

`entity_filter` accepts at most 64 names before deduplication. In each namespace searched,
a name expands to its cluster in that namespace's identity ([a name's cluster](../entity-graph.md#a-names-cluster))
and to the other spellings of it that the namespace holds (`repo` for `repos`, a stored `toma` for `Tomas`; see
[looking a name up](../entity-graph.md#looking-a-name-up)), the asked names first, at most 256 names. A larger
expansion is cut to 256 and the answer lists `identity_capped` in `degraded`. A row's entity boost is the share of
asked names it names, and an asked name counts once whichever of its cluster's names and spellings the row holds.
The answer's `identity` list names each asked name a namespace widened or hides, and a hit matched through another
name of the cluster carries it in `entity_via`.
Entity-summary seeds use the ordered distinct union of the asked names, query handles and query tokens found in the
summary vocabulary; the 257th distinct seed returns 422 `VECTOR_INPUT_TOO_LARGE`. Narrow the query or filter before
retrying. This refusal propagates through search retries, `memory.ask` and `loom_search`; these paths do not replace
the refused read with an empty or partial result.

A search that reads the whole namespace (scope `private`, no agent, `user_id`,
`session_id` or `session_ids`) over a namespace past `LOOM_SEARCH_SCOPE_CEILING_ROWS`
vector rows returns 422 `SCOPE_TOO_LARGE` with `field: read_scope`; `memory.search_trace`
does the same. Narrow it by agent, user or session, or with `read_scope` ([search cost
per tenant](../../architecture/failure-and-recovery.md#search-cost-per-tenant)).

`namespace_scope: "taken_up"` answers the addressed namespace as `this` does and adds a
second list, `taken_up_results`: up to three hits from the memory namespaces the caller
took up ([what a session is given from other namespaces](../namespaces-and-sharing.md#what-a-session-is-given-from-other-namespaces)
says what taking a namespace up is).

- **The home results do not move.** `results`, `abstain` and its code, `retrieval_risk`,
  `candidates_total`, the page handle and `next` are those of the same request with
  `this`. The taken-up hits are answered whether or not the home search abstains.
- **Its bounds.** The first three taken-up namespaces, in fan-out order, are each read
  once, for three rows, by the dense leg with the request's query vector and filters.
  The reinforcement boost (`reinforcement_weight`) and the recency re-rank
  (`recency_pool_weight`) do not apply to its rows: a namespace's rows are ranked by
  similarity alone. No model is called and the query is not embedded again.
  `namespaces_searched` names the addressed namespace and then each taken-up namespace
  whose read completed; `namespaces_skipped` names the ones after the third, and those
  of the first three past the scope ceiling (below). A taken-up namespace past the
  fan-out cap (`LOOM_MEMORY_SEARCH_FANOUT_MAX_NAMESPACES`) is not read and not named.
  The three hits with the highest similarity are answered.
- **What drops a hit.** Its namespace's own verdict abstains; its similarity is below
  that namespace's abstain threshold; its current row is graded `high`, redacted,
  expired, no longer live, not an accepted row (a proposal, a rejected, superseded or
  duplicate row), or holds another body than the one the hit read; under the Postgres
  memory authority, the authority no longer serves it; or its content is that of a hit
  of `results` or of a taken-up hit with a higher similarity.
- **What a hit carries.** Its `namespace`, its excerpt and `author`: the recorded writer
  of its row, `""` when the row names none. `bodies`, `include_usage`, `explain`,
  `include_proposed`, `include_superseded` and `include_duplicates` do not apply to it.
  It earns no recall credit, and it is recorded in the served counters and the read
  receipts under its own namespace.
- **A read that fails or is slow.** The taken-up namespaces are read beside the home
  search, so the bound counts from the moment the home results are ready: from then on
  the taken-up part as a whole adds at most 300 ms. On a host with no free core for
  those reads, the home search itself is slower while they run. The one bound covers the
  read of which namespaces were taken up, the namespaces' reads and the read of the
  current rows of the hits. A namespace whose read fails, or has not answered when its
  share of the bound ends, is left out of that answer, and `degraded` names it:
  `memory.search: taken_up_namespace_dropped (<namespace>)`. When the read of which
  namespaces were taken up fails or has not answered by then (`taken_up_unread`), or the
  read of the current rows of the hits fails or does not answer inside what is left of
  the bound (`taken_up_rows_unread`), no taken-up hit is answered. The search itself
  answers in each case.
- **What a read costs.** A namespace's read scans that namespace's vectors, and a
  [codes-first read](../../architecture/clickhouse.md#vector-storage) rescores its
  candidates on their full vectors. Its cost therefore grows with the namespace's rows
  and with the embedding dimension, and a namespace that does not answer in time on
  the deployment's ClickHouse is left out as above. A namespace's read that is cut
  stops on ClickHouse within a second of the cut: it is sent
  [read-only](../../architecture/clickhouse.md#statement-classes-deadlines-and-traffic-classes),
  so ClickHouse stops it when the server closes its connection, and it does not scan
  on to the read deadline (`LOOM_CH_TIMEOUT_READ_S`).
- **Past the scope ceiling.** A taken-up namespace that holds more vector rows than
  the scope ceiling (`LOOM_SEARCH_SCOPE_CEILING_ROWS`) is not read by a search that
  would read it whole: that read would be cut at every search. A search narrowed by an
  agent under scope `private`, by `user_id`, `session_id` or `session_ids` reads it, as
  it is served when it addresses the namespace by name. `namespaces_skipped` names a
  namespace left unread, and `degraded` does not, since no read failed. The count is the one the ceiling keeps for a search of that
  namespace itself, counted beside a search and kept for
  `LOOM_NAMESPACE_SCAN_SIZE_TTL_S`, so a namespace with no count yet is read.
- **Under a full pool.** The taken-up reads take slots of the server's ClickHouse pool
  (`LOOM_CH_POOL_MAXSIZE`) beside the home search's statements, and start only when
  the pool has room: the read of which namespaces were taken up when two slots are
  free and no statement waits for one, the namespaces' reads when two slots a
  namespace are. Otherwise they are not sent, so they take no place in the pool's
  queue ahead of a home statement, and `degraded` names what was left unread
  (`taken_up_unread`, or `taken_up_namespace_dropped` for each namespace). A read that
  started holds its slots until it answers or is cut.
- **Who gets none.** A token bounded to one user or session, a request whose
  `read_scope` is below `namespace`, a request whose `scope` is `shared`, and a request
  for a parked `page`. A request that sends a time field with the value is refused with
  422 `PAST_TIME_UNSUPPORTED`, as with `all_mine`.
- **Under an `all_mine` default.** Where the deployment's default scope is `all_mine`
  the value reads as `all_mine`: the hits of every namespace the caller reads are in
  `results`, and `taken_up_results` is empty.

`memory.search` and `context.pack` take the value; a pack prints the hits in its
`taken_up_memories` section ([`context.pack`](../unified-search.md#contextpack)).
`memory.ask`, `memory.search_trace`, `search.query` and the other operations with a
`namespace_scope` answer 422 to it.

#### Reviewed rows only

`reviewed_only: true` keeps a memory row only when a person other than its writer
attested it at its current content: `verified_by` names a person (`human:`), differs
from the row's writer, and the attested hash is the row's stored content hash. A
service account's attestation, a writer's own and one made before an edit do not count,
and a row with no stored content hash does not pass. The row must also be live and of a
status a default search serves, whatever `include_duplicates`, `include_superseded` and
`include_proposed` say. A hit's `verified` is true for any live attestation, so it does
not tell these rows apart; the filter does.

The filter runs on the ranked pool before the page is cut, so the page fills with
reviewed rows from below the unfiltered cut, and the pool is widened by
`LOOM_MEMORY_SEARCH_QUALITY_POOL_MULTIPLIER` (once, with or without `quality_filter`).
Hits that are not memory rows are not served: chunks, records, session digests, entity
summaries, observations, computed rows, `derived_aggregate` and promoted shared rows.
Chunks and records hold no place in the pool either: no record is read, and a chunk
leaves each namespace's pool before it is cut, after the chunks of a long row's own
value are folded onto that row. A
governed definition is served when its namespace-wide source row passes the rule.
The rule holds for the other definitions a hit's `use_guidance.definition_dispute`
lists: one whose current text no person other than its writer attested is listed with
`body: null`, the object reads `incomplete`, and a text built from the object prints
`(text not shown)` for it. A later page of a filtered search applies the same rule.
`taken_up_results` holds reviewed rows only. `retrieval_work.review_filter_dropped`
counts the rows the filter dropped. The filter fails closed: when the read of the
rows' current state fails, the search serves none of them and `degraded` names
`review_check_rows_dropped`. A search that finds nothing under the filter records no
[knowledge gap](../../architecture/knowledge-gaps.md): rows nobody reviewed may answer
the query.

A request that combines the field with `as_of`, `known_as_of`, `recent_first`,
`anchor_first`, `bodies` `unit` or `source`, or `legs` without `memory` answers 422
`VALIDATION_FAILED`, naming the field. A `bodies` value the namespace's
`retrieval_defaults` set counts as the request's: where the default is `unit` or
`source`, the message says the value is the namespace's default, and the caller sends
`bodies: "full"` (or `excerpt` or `none`) with the field. A server that does not know
`reviewed_only` answers unfiltered hits and names it in `ignored_args`: a caller that
depends on the filter checks that list. `loom memory-search --reviewed-only` sends
`bodies: "full"` with the field, checks that list, prints no hit and exits 1 when the
field is in it.

`search.query` and `context.pack` take the field too: each runs this search with it and
names the sections it did not search or left out
([`loom_search`](../unified-search.md#reviewed-rows-only),
[`context.pack`](../unified-search.md#a-pack-of-reviewed-rows-only)).

#### Memories kept for one session, branch or person

A memory tagged `scope:session`, `scope:branch` (with its `branch:<b>` and
`repo:<10 hex>` tags) or `scope:person` (with its `person:` tag) applies to one line of
work. `memory.search`, `memory.get` and `memory.list` serve it on any line, with
`fact_scope` (`session`, `branch` or `person`), `fact_branch` on a branch memory, and
`fact_scope_label`, the label a line prints: `(this session only)` on the request's own
session line, `(applies to: session of 12 Dec)` for another session's, `(branch feat/x
only)`, `(applies to you)` or `(applies to dana)`, its writer when the writer is the
person it applies to (`(applies to one person)` when a teammate revised it last, or a
search could not read the writer). An undecided memory's line names both,
`(undecided, this session only)`. `memory.list` takes `applies` (`session`, `branch` or
`person`) to list one scope's memories.

A session memory ends once its session lineage has had no run open for
`LOOM_MEMORY_SESSION_SCOPE_IDLE_SECONDS` (a day by default); a run opened again in the
lineage reopens it. A branch memory ends when a pull request from its branch merges at or
after it was written, as the code namespace's pull request history records it; a pull
request from a fork ends nothing. An ended memory
keeps its content and history. The automatic surfaces stop serving a branch memory on
its branch once the branch merged. `memory.search`, `memory.list` and `loom_search`
with `include_scoped` mark it with `fact_scope_ended`, and a search hit, in `reader_block`
too, reads `(session ended)` or `(branch feat/x merged)`; another session's memory that
has not ended reads
`(applies to: session of 12 Dec, "fix flaky test")`, with the goal of that session's
newest run when the run is on the record and the caller may read that user's rows.
`memory.list` takes `applies: "ended"` to list the ended ones, and the coding plugins
say once a week at session start how many of your session and branch notes ended. A
branch whose repository you cannot read reads as never merged.

The automatic surfaces (the startup primer and `context.pack`, `memory.for_file`, the
memory stack, the procedures a pack or the stack matches, and `loom_search`) serve a
scoped memory only on its line: the session
lineage the request names with `X-Loom-Lineage`, the branch it names with
`X-Loom-Branch` and `X-Loom-Repo`, and its session owner
([headers](../../reference/http-api.md#headers)). A request that names no line is served
no session or branch memory. `loom_search` serves every scoped memory, labelled, when the
call sets `include_scoped: true`, as an agent does to review the notes kept for its task.

`memory.apply_everywhere` makes a scoped memory apply everywhere, as a new version
without its scope tags; the provenance tags (`lineage:`, `branch:`, `repo:`) stay, and
`undo: true` restores the scope the last one removed. `loom memory apply-everywhere
<key or phrase> --namespace <ns>` and the dashboard's memory panel (**More actions**, **Apply
everywhere**) call it ([scoped memories](../../architecture/memory-architecture.md#scoped-memories)).

### Kinds

A row's kind is the name in its `kind:<name>` tag (`kind:false_positive`,
`kind:maintainer_preference`, `kind:summary`). `memory_type` names the plane a row is
retrieved on, so rows of one type differ by kind only in their tags. Two fields read it,
from the tags the search legs already read with each hit:

- `kinds_first`: on the first page, the served rows of the named kinds come ahead of the
  others, each group in rank order. A pull-request review that passes
  `["false_positive", "maintainer_preference"]` reads its lessons before the summaries
  that outrank them. It orders the rows and picks none: the window, the similarity floor,
  the abstain and confidence gates and the stale-code move are those of the same search
  without it, so a lesson ranked past `top_k` stays on a later page, which serves its
  rows in rank order. Rows placed by something other than their rank (computed evidence
  and observations, governed definitions, tier and identifier-match rows), rows under the
  similarity floor or the abstain threshold, and rows the stale-code move applies to
  (served lower, or left in place for a question about which came first) stay where the
  search put them. Under `bodies` `unit` and `source`, `memory.search` spends the body
  budget on the rows in the order they are served; `search.query` spends it in rank order.
  It orders `results` only: a `reader_block` (`render="reader"`) reads its rows in
  `memory.ask`'s evidence order, rank order or by date for a question about time, and
  `loom_search`'s memory section reads the leading home fact first, then rank order (all
  by date for a question about time). A `tags` filter serves only the named kinds instead.
- `short_summaries`: a `kind:summary` row, the summary of something longer such as a pull
  request, is served by its first `LOOM_MEMORY_SEARCH_EXCERPT_CHARS` (200) characters when
  it is longer, under `bodies` `full` and `excerpt`, with `body_truncated: true` and its
  `memory.get` in `next`. The call names the row's `namespace`, `memory_key` and `agent`,
  and its `user_id` and `session_id` where they are not `-`, so it reads that row: one key
  holds a row per writer and session, and a client that follows the call fills a missing
  namespace with its own default. A shared row carries no tags, so only `bodies` `unit` or
  `source` serves one short (below). Each value in a call is a JSON string, with `<`, `>`,
  U+0085, U+2028 and U+2029 written as `\uXXXX`, so the text around the call (a block that
  escapes `<`, a line that ends at a line separator) leaves it whole. Every MCP toolset and
  profile lists `agent`, `user_id` and `session_id` on `loom_memory_get`, each with its
  description, so a model passes what the call names. Every other row keeps `bodies`, a
  decision or constraint is served as stored, and `unit` and `source` serve whole values as
  asked. The stored row is not changed. `loom_search` and `context.pack` (the coding
  plugins' per-prompt recall) turn it on; `memory.search` and `memory.ask` leave it off, so
  a reader that answers from whole bodies keeps them.
- A row served short, a summary served by its head or a `bodies` `unit` or `source` value
  over the body budget or whose body no read returned, ends with
  `[cut here: <its next> reads the whole record]` in its paragraph of `reader_block`
  (`render="reader"`), its excerpt cut so the two fit the block's 2,000 characters a row,
  and in its `loom_search` line.
- A definition whose `use_guidance.definition_dispute` lists other definitions of its
  name is followed in `reader_block` by one indented item for each,
  `- [<other key> by=<writer>] <lead> <text>`, inside the definition's paragraph: data
  with its own writer, under a lead that prefers no definition. When a disputed
  definition's object reads `incomplete`, the last printed of the definitions that share
  a key with it ends with
  `(disputed: the definitions of this name may not all be shown in full)`
  ([reading the memory section](../unified-search.md#reading-the-memory-section)).
- A shared row's copy is in `loom.shared`. `memory.get` does not read the copy: it reads
  `loom.memory`, where the key names other rows. `unit` reads the copy itself, and a
  governed definition carries its whole value already. Over the budget, a shared row's
  `next` is the same `memory.search` with a larger `body_budget_tokens`, when the same
  search at the largest budget, 32,000 tokens, serves it whole; under `search.query`,
  which takes no `body_budget_tokens`, `next` is empty. `memory.ask` returns its
  search's hits in `results` with that `next`; there the call to repeat is the ask, with
  a larger `body_budget_tokens`. A shared row whose copy no read returned, such as one
  demoted since, whose copy reads as high (a credential, card number, SSN or stated
  PIN), or that the same search at the largest budget does not serve whole, keeps its
  clip and has an empty `next`. A copy is judged by its own row, not by its source row.
  It stays promoted until an admin demotes it or an erasure of its source's user or
  namespace tombstones it, and `loom.shared` holds no sensitivity label: a label the
  source row is given later does not reach the copy, and a copy whose source row is
  deleted with `memory.delete` after the promotion is still served. A copy that reads as
  high still takes its room in the budget.
- A record (`source: "record"`, a row of `loom.memory_records`, which `memory.get` does not
  read) is keyed by its parent fact or `record:<schema>:<id>`; a read of the parent's key in
  `loom.memory` returns the fact, not the record. Under `unit` a record keeps the text the
  records leg renders from its own row, the text `full` serves: up to 12 of its fields, with
  no length clip. It is not marked `body_truncated`.
- Under `source`, a shared row other than a governed definition, and a record, are
  served the passage linked to their key, as a fact is; a governed definition keeps its
  whole value. A shared row's `next` there is the one the `unit` step named, which
  weighs the copies a larger budget would serve and not the passages, so a row whose
  passage only a larger budget would serve can have an empty `next`.
- A row served short with an empty `next` ends with `[cut here]` alone.

### Ranking terms beyond relevance

Each has a request field and a deployment default. `personalization="none"` turns every
user-derived term off for one request.

| Term          | Control                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Reinforcement | Use lifts a row, decaying with a half-life (`LOOM_MEMORY_SEARCH_REINFORCEMENT_WEIGHT` 0.15, `…_HALF_LIFE_DAYS` 90). Use comes from `run.complete(memories_used=…)`, `memory.outcome_run`, `memory.outcome` and the keys `memory.ask` cites; the `usage_fold` worker folds it. A `harm` event takes back earned boost but never ranks a row below its relevance.                                                                                                                                                                                                                                                                            |
| Confidence    | `confidence_weight` (default 0.1) × the row's `confidence`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| Metadata      | Soft tags and categories, `demote_tags`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| Key match     | Rows whose key covers the question's content words, as a tie-break (`LOOM_MEMORY_SEARCH_KEY_MATCH_MODE`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| Provenance    | `LOOM_MEMORY_SEARCH_TRUST_WEIGHT` (default 0, off): a bounded term for source class and attestation.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| Recency       | `recency_pool_weight` re-ranks a "latest" / "most recent" query by date.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| Reranker      | `rerank`, or the namespace's `rerank_endpoint`: `builtin:cohere[:model]`, `builtin:openai[:model]` or the name of an endpoint in `LOOM_RERANK_ENDPOINTS_JSON` (a URL is a 422). It orders the fact pool the results are cut from (the abstain and confidence gates still read the fused order, and the similarity floor still puts rows under it last or drops them); an endpoint names rows by key, so the rows of a key it names twice keep their fused order. Past `LOOM_MEMORY_SEARCH_RERANK_TIMEOUT_S` (8 s) for the provider call, connect included, it keeps the input order and says so in `degraded`; it never drops a candidate. |

### Query spelling

An embedder reads `datalakecatalog` and `DataLakeCatalog` as different strings. So a query
of at most `LOOM_MEMORY_SEARCH_QUERY_SPELLING_MAX_WORDS` words (default 6) embeds each
all-lowercase word of four or more letters in the identifier spelling the caller's rows in
the addressed namespace use: one with a capital past the first letter (`DataLakeCatalog`,
`PREWHERE`), used by at least two rows and by twice as many as write the word plainly. A
sentence-initial capital is not evidence of how the corpus spells a word, so title case
counts as plain and `what` never becomes `What`. Lexical matching is case-insensitive
already and is unchanged.

A caller that may read the whole namespace takes the counts from a roll-up of the
namespace's served rows (`loom.memory_spelling_freq`), refreshed once a minute, in one read
by key: a new row counts from the next refresh, the counts are within a few percent, and the
body's filters do not change them. The roll-up holds the rows an unfiltered search reads:
served statuses only and no `reflection` rows (`episodic` and `profile` rows have no search
row at all). A search that names `memory_type="reflection"` or widens the statuses
(`include_proposed`, `include_superseded`, `include_duplicates`) takes the same counts, so a
spelling only those rows write does not respell its query. A narrowed caller (`own_user`,
`own_session`, or a token bound below the namespace) counts its own rows instead, so no
spelling only other users write reaches its query.

The lookup runs beside the embed of the query as typed, and its answer is cached for a
minute. A rewrite shows in `retrieval_work.query_spellings` (`memory.search_trace`:
`query_spellings`). The first time, it costs a second embed, of the respelled text; while
cached, only the respelled text is embedded, and the text as typed only if that embed fails.
After a timeout the try as typed gets 0.25 s, time for an embedding-cache hit, so a hung
provider still answers `EMBED_TIMEOUT` within one embed bound plus 0.25 s. A search fails
only when every embed it tried failed, so a provider that refuses fails it once the lookup
has answered (at most 0.4 s). The query embeds as typed, with
`retrieval_work.query_spellings_skipped` set (`memory.search_trace`:
`query_spellings_skipped`), when the lookup fails or runs past 0.4 s, when the namespace is
backing off after three such failures of narrowed lookups in a row (a minute, doubling with
each further failure up to an hour; a success ends the streak), or when the respelled embed
fails. A whole-namespace lookup never backs off. `retrieval_cost_estimate` is made before
the lookup answers, so it counts one embed even when a rewrite adds a second.
`loom.search_trace_log` keeps the query as typed, so a logged query can score differently
from a fresh embed of the same text.

### Similarity floor and abstain

With `LOOM_ADAPTIVE_THRESHOLDS` on (the default), a boot probe derives the search gates
from the live embedder's score distribution; `calibration.get` shows a namespace's
calibration. The scalar settings (`LOOM_MEMORY_SEARCH_MIN_SIMILARITY` 0.22,
`LOOM_MEMORY_SEARCH_ABSTAIN_THRESHOLD` 0.30) apply when adaptivity is off or the embedder
is fake; then re-bench after an embedder change.

A namespace (`retrieval_defaults`) or request may set `min_similarity` and `floor_mode`:
`readmit` keeps sub-floor hits labelled `below_threshold`, `ids_only` returns them
without bodies, `drop` removes them.

When the best hit is not good enough, the response says `abstain=true`:

| `abstain_code`              | Meaning                                              |
| --------------------------- | ---------------------------------------------------- |
| `no_match`                  | Nothing in scope matched.                            |
| `below_threshold`           | The best hit is under the similarity floor.          |
| `low_calibrated_confidence` | The calibrated confidence of the top hit is too low. |
| `entity_absent`             | The entity the question is about is not in memory.   |
| `page_expired`              | A `page=` handle named a parked list that is gone.   |

`retrieval_risk` grades the answer `low`, `medium`, `high` or `abstain`. Treat an abstain
as "Loom does not know". Branch on `abstain_code`, never on the free-text
`abstain_reason`. If `pending_extraction > 0`, a deferred `memory.set_from_messages` for
this scope has not run yet, so a thin result is not evidence of absence.

### Paging

`candidates_total` is the size of the fused pool, counted in rows. One key holds a row
per writer and session, so a search can serve several rows of one key, each with its own
`session_id` and text. `LOOM_MEMORY_SEARCH_PER_KEY_CAP` bounds how many, except for
aggregational and `temporal_diff` queries; 0 means no bound. Of a key with more ranked
rows than the bound, the best-ranked keep their places; under a bound of 1 that is the
best-ranked row alone. Above 1, the newest of the rows the search ranked (the latest
`valid_at`, else the event date, else `created_at`) takes the last of those places when
rank alone leaves it out. It is served with that place's `rank_score`, so the list stays
in score order, and `explain=true` marks it `newest_of_key`. The row it replaced has left
the block, so the steps that drop rows after this one keep it. The block serves rows
with identical text once, and a row placed this way is served beside the row it repeats:
a value that was changed back shows at its earlier date and again as the key's newest. It
is also served from a session that `diversify` has filled and past `summary_cap`. The
place is one in the
ranked list: when `top_k` ends before it, the first page serves the key's better-ranked
rows and the newest is on a later page. Only rows in the search's pool are dated, so a
newer row that no leg retrieved takes no place, and a row the entity and date anchor
pool added carries no `created_at`: without the other two dates it counts as undated.
The key's other rows are on later pages. With `paging=true` (the
`loom_search` tool always asks), a larger pool is parked and `next_page` returns a
handle to pass as `page=`. A page serves its rows in their parked rank order and applies
the `full`, `excerpt` or `none` bodies and the `short_summaries` of the call that reads
it; under `unit` and `source` it expands only governed definitions. Every page of a
search made with `reviewed_only` checks its rows again, whether or not the page call
sends the field: a row whose review was revoked since the first page is dropped and
counted in `stale_dropped`, and the page fills from the rows after it. A page call that
sends `reviewed_only: true` for a page searched without it answers 422.

### Example

```python
from loom import Agent

async with Agent(org="acme", namespace="support", agent="triage-bot") as agent:
    hits = await agent.memory.search(
        "when can we deploy to production?",
        tags=["deploy"],
        top_k=5,
    )
    if hits.abstain:
        print("memory does not know:", hits.abstain_code)
    else:
        for hit in hits:
            print(hit.memory_key, round(hit.similarity, 3), hit.content_excerpt)
```

The SDK returns a `MemorySearchResult`: a list of `MemorySearchHit` with the envelope
(`abstain`, `abstain_code`, `retrieval_risk`, `pending_extraction`, `degraded`, `next`)
as attributes. Under `namespace_scope="taken_up"` the hits of the taken-up namespaces are
in its `taken_up_results`, apart from the list. Over HTTP it is `POST /v1/memory.search`;
from a terminal, `loom memory-search --namespace support --query "deploy window"`.

## `memory.search_trace`

`memory.search_trace` takes the same fields as `memory.search` and returns, per hit, the
cosine `distance` and `similarity`, `entity_boost`, `rank_score` and `rank`. It scores the
vector leg alone: no fusion, assembly or reranker, so use it to inspect what the vector
leg found. It scores today's vectors and refuses a time field (`PAST_TIME_UNSUPPORTED`).
It runs no review check and refuses `reviewed_only: true` with 422.
When a hit you expected ranks below one you did not, run the search with
`explain=true`: its `score_components` carry the ranking signals and, after a reranker,
each row's move (`rerank_from`, `rerank_pos`, `rerank_delta`) and, when it changed the
order, the row's own fused score (`rank_score_pre_rerank`). A row moved down because its
linked code changed carries the places it moved (`code_changed_places`). A key's newest
row served in the place of a better-ranked row of that key carries `newest_of_key` and,
in `newest_of_key_lift`, how far the place's score is above its own.

With `LOOM_SEARCH_TRACE_LOG_ENABLED=true`, every search appends a row to
`loom.search_trace_log` (keys and scores returned, abstain, risk, latency, run id,
calling op), kept 180 days and read with `memory.search_trace_log`. The query text is
stored only when the namespace consents to text capture. A non-admin sees only its own
rows, and an empty answer names its reason in `empty_reason` (`log_off`: the deployment
does not record searches; `own_rows_only`: only the caller's own searches are listed).
`run.get` uses this log to report which keys a run recalled.

## `memory.ask`

`memory.ask` retrieves as `memory.search` does (default `top_k` 15) and writes an answer,
citing keys in `memory_keys` and sessions in `cited_sessions`. `source` says how it
answered:

| `source`         | Meaning                                           |
| ---------------- | ------------------------------------------------- |
| `synthesized`    | An LLM answer grounded in the retrieved memories. |
| `retrieval_only` | `allow_synthesis=false`: hits only, no LLM call.  |
| `abstained`      | Retrieval did not support an answer.              |
| `record`         | Answered from typed records.                      |
| `precedent`      | Answered from a recorded decision precedent.      |

Superseded rows leave synthesis and sentences restating a retired value are masked
(`superseded_dropped`, `stale_sentences_masked`); `include_superseded=true` keeps them as
former values. A question whose premise no memory records is answered with that fact
first (per request `presupposition_rule`). Cited keys get a `used_cited` usage event, so
ranking follows use.

When the retrieved memories hold a definition whose name another definition of the
namespace also holds, the answering model is told to state each definition it is given
and to prefer none. It is given the other definitions the hit's
`use_guidance.definition_dispute` lists (at most three, each cut at 600 characters), each
under its own key, marked as disputed, as an alternative for another team, product or period, or
as applying too, is told when that list is incomplete, and is told that a later date does
not make one definition replace another. The same holds for a `conflicted` definition
and for one that could not be compared, which includes every definition a token narrowed
to one user or session reads. Another definition that is an unattested `external` row is
given by its key, without its text, while `LOOM_MEMORY_ASK_EXCLUDE_UNVERIFIED_EXTERNAL`
is on. This policy is fixed: no setting or request field changes
it. `memory.ask` adds no field for it: read the dispute from the hits
(`results[].use_guidance.dispute` and `definition_dispute`, described under
[using retrieved guidance](./history-and-provenance.md#using-retrieved-guidance)), which
a `retrieval_only` answer carries too. `memory_keys` names another definition the answer
cites. Such an ask neither reuses an earlier answer nor stores its own, and a stored
answer whose evidence holds a definition is not served before retrieval.

Behaviour, each a setting in the
[MemoryAsk section](../../reference/configuration.md#memoryask):

| Setting                                       | Behaviour                                                                     |
| --------------------------------------------- | ----------------------------------------------------------------------------- |
| `LOOM_MEMORY_ASK_EXCLUDE_UNVERIFIED_EXTERNAL` | Unattested `external` rows stay out of synthesis; they still surface as hits. |

Knowledge documents are searched too and cited as `[knowledge:<source>#<chunk>]` (per
request `knowledge=false` opts out).

With `known_as_of` or `as_of` the answer is written from what was recorded at that time
in this namespace alone: the hits of the search at that time, with no knowledge
document, record, precedent or cached answer, and a `coverage` block
([past-time reads](./past-time-reads.md#search-and-ask)).

`recent_messages` (up to 40 turns, never stored) lets a follow-up resolve its referents.
`max_answer_chars` bounds the answer. Synthesis needs a real LLM provider; the stock fake
provider's answer text is not meaningful.

```bash
curl -sX POST http://localhost:7777/v1/memory.ask \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org":"dev","namespace":"local","agent":"ops-bot",
       "query":"Can we deploy to production on a Friday?"}' \
  | jq '{answer, source, abstain, memory_keys}'
```

## `memory.timeline` and `memory.related`

`memory.timeline` returns rows in time order by `coalesce(valid_at, created_at)`, or by
`valid_to` for a row with no `valid_at` that ended before it was written, newest first
unless `order="asc"`. It needs one of `entity`, `tags` or `memory_key_prefix`;
`since`, `until` and `top_k` (default 50) window it, and `total_matching` says whether
there is more.

`memory.related` finds rows that share entities with a known `memory_key`, ranked by the
number shared (`min_overlap`, default 1). It depends on entity extraction
(`LOOM_ENTITY_EXTRACT_ENABLED`, on by default). A source row with no entities answers
`results=[]` with `reason="source_has_no_entities"`. For multi-hop walks use the
[entity graph](../entity-graph.md).

## `memory.recall`

`memory.recall` pages the turns [extraction](./extraction.md) kept as evidence
(`loom.memory_evidence`): user and assistant messages, never the documents an extraction
read. It needs a `query` with a word of 3 or more characters (stop words do not count), a
`since`/`until` window, or a `thread`. A turn holds every query word (`match="all"`, the
default) or any. `order="relevance"` ranks by Okapi BM25 with the evidence's word
statistics and pages by `offset`; `order="recent"` lists newest first and pages by
`cursor`. A turn several extraction windows kept is one row, and `total_matched` counts it
once. `agent` `*` or `-` reads every author; any other value narrows to that one. It reads
inside the caller's [session reach](../conversations-and-sessions.md#searching-past-sessions)
and the namespace's retention window, like session search, of which it is the evidence
leg.

The op is not on MCP: `loom_op` refuses it and names `conversation.search` and
`loom_search`, whose conversation section finds the same turns with refs to read around
them. It is callable over HTTP and from the SDKs.

## After changing the embedding model

Search reads only vectors of the live `LOOM_EMBEDDING_MODEL`. Rows embedded by another
model are invisible until re-embedded:

```bash
loom reembed --dry-run          # count off-model rows
loom reembed                    # re-embed them with the live embedder
loom reembed --namespace NS     # one namespace
loom reembed --resume TOKEN     # continue after the last `resume:` line
loom reembed --delete-old       # drop old-model vectors once verified
```

`loom reembed` regenerates vectors from stored content and keeps metadata. Adaptive
thresholds recalibrate at boot; `loom recalibrate` does it at once (the `recalibration`
worker otherwise runs weekly).

## Settings

| Setting                                       | Default    | Effect                                                                              |
| --------------------------------------------- | ---------- | ----------------------------------------------------------------------------------- |
| `LOOM_MEMORY_SEARCH_DEFAULT_MODE`             | `semantic` | Mode for a request that sets neither mode nor recipe.                               |
| `LOOM_MEMORY_SEARCH_DEFAULT_NAMESPACE_SCOPE`  | `this`     | `all_mine` also reads the caller's own namespaces (search, `memory.for_file`).      |
| `LOOM_MEMORY_SEARCH_FANOUT_MAX_NAMESPACES`    | 32         | Cap on the caller's namespaces an `all_mine` search reads (plus the addressed one). |
| `LOOM_ADAPTIVE_THRESHOLDS`                    | true       | Derive similarity gates from the live embedder.                                     |
| `LOOM_MEMORY_SEARCH_MIN_SIMILARITY`           | 0.22       | Scalar floor when adaptivity is off or the embedder is fake.                        |
| `LOOM_MEMORY_SEARCH_ABSTAIN_THRESHOLD`        | 0.30       | Scalar abstain gate under the same conditions.                                      |
| `LOOM_MEMORY_SEARCH_REINFORCEMENT_WEIGHT`     | 0.15       | Weight of the decayed-use term. 0 disables.                                         |
| `LOOM_MEMORY_SEARCH_TRUST_WEIGHT`             | 0          | Provenance term. 0 disables.                                                        |
| `LOOM_SEARCH_TRACE_LOG_ENABLED`               | false      | Record each search in `loom.search_trace_log`.                                      |
| `LOOM_MEMORY_SEARCH_QUERY_SPELLING_MAX_WORDS` | 6          | Longest query whose lowercase words embed in the corpus spelling. 0 disables.       |

Per namespace, `namespace.register` sets `retrieval_defaults` (`search_mode`, `top_k`,
`bodies`, `min_similarity`, `floor_mode`, `chunk_max_share`, `recency_pool_weight`,
`reinforcement_weight`, …) and `rerank_endpoint`. See the
[configuration reference](../../reference/configuration.md#memorysearch).

## Limits

- **Fake providers make recall meaningless.** Judge ranking and `memory.ask` only with
  real providers.
- **Writes are eventually consistent.** Deferred extraction reports `pending_extraction`.
- **Hidden by default:** duplicates (the canonical takes the slot), superseded rows,
  proposals, `reflection` rows, expired rows, `high` sensitivity rows (never embedded,
  readable by key only), and `chunk` and `summary` hits whose text reads as high (a
  credential, card number, SSN or stated PIN). A `chunk:` key still reads by
  `memory.get`, with an audit row ([sensitivity](../../architecture/security.md#sensitivity)).
  A shared definition whose namespace-wide source is gone or labelled `medium` or `high`
  is withheld too ([the shared
  layer](../../concepts/identities-and-namespaces.md#agent-written-rows-and-the-shared-layer)).
- **Degraded providers are reported** in `degraded` (a reranker timeout, a skipped HyDE
  call).
- **Off-model vectors are invisible** until `loom reembed` runs.
- **A write ClickHouse does not hold yet is searched from Postgres.** Under the Postgres
  memory authority a search scores the writes the publication lanes have not sent, parked
  ones included, beside what ClickHouse holds, so it waits for none while its namespace
  has at most `LOOM_PG_SEARCH_OVERLAY_ROWS` of them; past that it waits for their
  publication. A write ClickHouse kept refusing waits, parked, until an operator retries
  it, or one a restore reconcile holds until it releases it ([Postgres
  operations](../../operations/postgres.md#what-the-boot-checks)). A search reads without
  a parked write when it has a time field, when its namespace is past that cap, or when
  the write left no vectors to score, as a reconcile's hold does, and names
  `memory.search: writes_parked` in `degraded`: with no time field while the write is its
  key's current version, with one until ClickHouse holds it. The note is the namespace's,
  so a search narrowed to one user or agent names another's parked write too.
- **A `reviewed_only` page can be short.** The pool is widened by a fixed multiplier and
  no further, so where rows a service account attested fill it, the page holds fewer
  than `top_k` rows.
- **A row attested moments ago can be absent from a `reviewed_only` search** until its
  search copy carries the attestation; the vector reconcile worker repairs a copy that
  missed it.

## Related

- [Retrieval and ranking](../../concepts/retrieval-and-ranking.md)
- [Unified search](../unified-search.md): `loom_search` and `context.pack`.
- [Writing memory](./writing.md)
- [Runs](../runs.md): reporting which memories a task relied on.
- [Performance tuning](../../guides/performance-tuning.md)

See [Using retrieved guidance](history-and-provenance.md#using-retrieved-guidance) for the next step on a maintained result.
