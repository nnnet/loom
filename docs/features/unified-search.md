# Unified search and context packs

`loom_search` searches memory, profile, knowledge, past conversations and readable issues and PRs across the
caller's namespaces in one round trip. `context.pack` builds the bounded bundle an agent loads at the start of a task. This page covers how they combine
the per-plane searches. How each plane ranks is on its own page: [search and ask](./memory/search-and-ask.md),
[knowledge](./knowledge.md), [conversations](./conversations-and-sessions.md).

## `loom_search`

`loom_search` is the MCP tool for the registry op `search.query`. It is listed in every MCP toolset. Over HTTP and the
SDKs the op returns the same sections without the MCP text summary ([below](#searchquery-over-http-and-the-sdks)).
One call runs these legs in parallel:

```mermaid
flowchart LR
  Q["loom_search(query)"] --> NS["namespaces: home first, then the caller's memory-kind namespaces"]
  NS --> M["memory.search (reader render, paging, quality filter; + the scoped repository's decisions)"]
  NS --> K["knowledge.search (+ the scoped repository's docs)"]
  NS --> P["profile sections (words, then meaning)"]
  NS --> C["conversation.search"]
  Q --> T["tracker search (duplicate verdict for scoped defect reports)"]
  M --> F["floors and home-fact-first"]
  K --> F
  P --> F
  C --> F
  T --> F
  F --> R["one response: tracker?, memory, knowledge, profile, conversations"]
```

| Leg           | What runs                                                                                                                                                                                                                                                                                                                            | Kept when                                                                                |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------- |
| Memory        | `memory.search` over every author with `render="reader"`, `paging=true`, `quality_filter=true`, `short_summaries=true`; under a code scope also the `decision` memories in the scoped repository's trunk code namespace, when the caller may read it (1.5 s bound).                                                                  | The hit clears the precision floor (below).                                              |
| Knowledge     | `knowledge.search`; under a code scope also the scoped repository's docs (1.5 s bound). Leaves out rules promoted for another agent (tagged `agent:<other>`); see [extraction](./memory/extraction.md#rules-the-assistant-states-about-itself). A [noise section](./knowledge.md#searching) ranks below the hits close to the query. | Similarity ≥ `LOOM_MCP_LOOM_SEARCH_KNOWLEDGE_MIN_SIMILARITY` (0.30).                     |
| Profile       | Profile sections in scope, matched by words, then by cosine against `label` + value.                                                                                                                                                                                                                                                 | A word match, or cosine ≥ `LOOM_MCP_LOOM_SEARCH_PROFILE_MIN_SIMILARITY` (0.38).          |
| Conversations | `conversation.search` over every author, words and meaning fused; with `phrase` the turns holding it, newest first; words alone with `recipe` `verbatim`.                                                                                                                                                                            | A word match (BM25) or cosine ≥ `LOOM_CONVERSATION_SEARCH_MIN_SIMILARITY` (0.30).        |
| Tracker       | `tracker.similar` over readable tracker namespaces. A defect-shaped query under `X-Loom-Code-Scope` uses the duplicate check. One shared 3 s budget includes namespace discovery.                                                                                                                                                    | General matches cite their issue or PR and tracker namespace; a duplicate verdict leads. |

A leg that fails returns `{"error": ...}` under its own key; the other sections still answer.

| Argument        | Meaning                                                                                                                                                                     |
| --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `query`         | Required.                                                                                                                                                                   |
| `phrase`        | Exact text every past-session turn must hold (an error string, a flag), listed newest first; a leading home fact withholds none. Other sections ignore it.                  |
| `top_k`         | Default 5, 1–100.                                                                                                                                                           |
| `tags`          | Filter memory and knowledge rows carrying any of them; profile, conversations and tracker search ignore tags. Coding-session rows carry `project:<folder>` and `repo:<id>`. |
| `recipe`        | `fast`, `balanced`, `quality`, `verbatim`, `code`, `temporal`, `graph`.                                                                                                     |
| `bodies`        | `excerpt` (default, 200 characters; a decision or constraint row as stored), `full`, `unit`, `none`.                                                                        |
| `page`          | A `memory.next_page` handle from an earlier response.                                                                                                                       |
| `explain`       | A `why:` note per memory hit; nothing withheld.                                                                                                                             |
| `live`          | Default false. Add ephemeral hits from the asker's connected sources on an untagged first-page search.                                                                      |
| `reviewed_only` | Default false. Keep only the memory rows a person other than their writer verified; the other sections are not searched ([below](#reviewed-rows-only)).                     |

### Live connected sources

`live=true` searches the asker's own connected registrations with the provider's
native search: Drive full-text, Notion titles and Linear documents in registered
projects. It requires the existing session-protection contract and mirrored-source
configuration. Another person's registration or a shared ingestion credential is
never used for this leg.

The optional `live` section contains at most ten hits marked `live=true`, with
their provider, identifier, title and URL. Results are returned to the caller and
never ingested or stored. It has one five-second budget across at most three
registrations; queries over 1,000 characters, tags and later pages do not run it.
Timeout or unavailability leaves the indexed sections unchanged. An attempted
private read still marks the whole response for protected-client handling.

Coverage is bounded: Drive folders contribute direct children, and explicit file
items do not widen to an account search. Notion checks each page's registered
ancestry. Linear checks each document's current registered project membership.
Native search failure or incomplete coverage is not proof of absence.
See [live-source search](../architecture/live-source-search.md) for corpus,
publication and content boundaries.

### Which namespaces it reads

The tool has no `namespace` argument; the server picks. A call that sends one anyway searches the namespaces below,
and its result names `namespace` in `ignored_args`, beside any other argument the op has no field for, and on an
`Ignored arguments:` line of the text summary.

- **Fan-out:** the caller's namespaces of the kinds in `LOOM_MEMORY_SEARCH_FANOUT_KINDS` (default `memory`). Code and
  tracker namespaces have separate legs. Tracker search reads up to `LOOM_TRACKER_DUPCHECK_FANOUT_NAMESPACES`
  readable records (default 4, general-search ceiling 8). Under a code scope (`X-Loom-Code-Scope`), the memory and
  knowledge legs also read the scoped repository's trunk decisions and documents when authorized. A
  namespace with no recorded kind counts as memory. The fan-out and the tracker sweep skip soft-deleted
  namespaces.
- **Home first:** the caller's own namespace leads, even when the token's first namespace is a teammate's. A
  platform admin's leads only where their claims and grants open it, as for their default namespace.
- **Restricted** namespaces stay out unless the caller passes their read check. A restricted tracker requires its
  live direct grant; standard tracker reads retain `is_private = 0` and repository allowlists. User- or session-scoped
  reads search no trackers.
- **Capture consent:** tracker targets are resolved before any parallel leg starts. Prompt capture uses the most
  restrictive policy across memory, scoped repository and planned tracker namespaces. Execution cannot add targets.
- **Tracker budget:** general search uses lexical, field, frame and mention matching without embeddings or model
  calls. No match, failure or timeout leaves the other sections as they were. The result has `mode="search"` and
  `results` with `namespace`, `kind`, `number`, `title`, `state`, `url` and `score`; it carries no duplicate verdict.

### What it withholds

Each rule reports what it withheld in `withheld` and in the text summary, and a withheld memory row leaves the reader
block too. `explain=true` keeps everything these rules withhold.

1. **Precision floor.** Memory hits below the floor are withheld; hits from another namespace need
   `LOOM_MCP_LOOM_SEARCH_FOREIGN_MARGIN` (0.08) more. `LOOM_MCP_LOOM_SEARCH_PRECISION_FLOOR` below 0 (the default)
   derives the floor from the embedder's calibration; 0 turns it off.
2. **Home fact first** (`explain=true` withholds nothing; the fact still goes first). When the lead memory hit is a
   home-namespace fact, or a home fact is within 0.03 similarity of the lead, that fact goes first. The response then
   drops foreign memory hits more than 0.03 below it, home hits more than 0.15 below it, quoted Loom recalls, foreign
   knowledge hits and the past-session turns after the best two, which quote why the fact holds (a `phrase` or
   `recipe` `verbatim` keeps every turn). At most one transcript chunk stays as evidence. The comparison uses
   similarity, not rank, because rank includes recency and reinforcement boosts. A fact the search ranks down because
   its code changed (moved, or left in place with nothing below it to pass) never leads, even from the top, where
   another home fact within 0.03 of it may lead instead; it withholds nothing, transcript chunks included.
3. **Tracker verdict first.** When the tracker leg returns a duplicate-check verdict, that verdict leads and Loom's own output quoted back in
   memory is dropped.

### One issue, one entry

An issue can be a tracker record and a document at once: the document's `source_link` is the issue's address. When a
general tracker match (`mode="search"`) has the `url` of a knowledge hit the answer serves, the tracker row is left out
and the knowledge hit stays. The hit carries the passage that matched, the link and the source date; the tracker row
carries the kind, number, title, state and link, so the issue's open or closed state is not in the answer unless the
passage says it. The two links are compared without a fragment and without a trailing slash, so a link to one comment
of an issue names the issue.

- `tracker.duplicate_dropped` counts the rows left out and is absent when there are none. The section is not refilled:
  it can hold fewer than `top_k` rows, or none, and the text summary lists the rows that remain.
- A knowledge hit that a rule above withheld, or one with no `source_link`, stands for no issue: its tracker row stays.
- A duplicate-check verdict is served whole, because its rows answer whether the defect is already reported.
- `explain=true` does not bring a left-out row back. Because it serves the knowledge hits the rules above withhold,
  it can leave out a row the plain answer serves; the count says how many.
- The knowledge section is never changed, and a tracker leg that failed or timed out drops nothing.

### Reading the memory section

The memory section has one paragraph per hit, `[date] [key] (type) excerpt`, in the order `memory.ask` would read
them. A decision from the scoped repository names its namespace beside its type, `(decision, <namespace>)`, and is
placed by similarity among the home hits its search did not rank down, then moved down like a home hit when its code
changed. A home hit ranked down for stale code (moved, or left in place with nothing below it to pass) holds no place
for a decision: a decision lands after it only when a hit below it that the search did not rank down is at least as
similar, and the hit's `code_changed_places` counts only the home rows. A hit served short, a `kind:summary` hit served
by its head or a `bodies="unit"` value over the body budget or whose body no read returned, ends with
`[cut here: <its next> reads the whole record]`, in the block and in the plain hit lines of a later page. Its `next`
is the `memory.get` that reads that row, naming its namespace, key and agent, and its user and session where they are
not `-` ([kinds](./memory/search-and-ask.md#kinds)). A shared row, a governed definition included, has none and ends
with `[cut here]` alone.

A definition whose name another live definition of the namespace holds with different text
([using retrieved guidance](./memory/history-and-provenance.md#using-retrieved-guidance)) is followed by the other
definitions its `use_guidance.definition_dispute` lists, one indented item each, inside its paragraph:
`- [<other key> by=<writer>] <lead> <text>`. The item is data with its own writer, and its lead prefers no
definition:

| The object's `state`     | Lead                                                                                           |
| ------------------------ | ---------------------------------------------------------------------------------------------- |
| `alternatives`           | `ALTERNATIVE to <key> (name "<name>"): this one applies to <scope>, <key> applies to <scope>.` |
| `allowed`                | `BOTH APPLY with <key> (name "<name>").`                                                       |
| `suspected`, `confirmed` | `DISPUTED with <key> (name "<name>"): none is preferred, so show both or ask which applies.`   |

`<key>` is the served definition's key, `<name>` the first name both hold, and `<scope>` what a definition declares it
applies to (`team=<value>, product=<value>, effective_from=<day>, effective_to=<day>`, each when declared, or
`no declared scope`; a `note` is not printed). Keys, names and scope values are
percent-escaped, so stored text cannot close the label or add a writer. A definition served without its text reads
`(text not shown)`. The first item of a text ends with `(every claim: memory.definitions.disputes)`, the read that
lists every definition of the name. When the dispute object of a `suspected` or `confirmed` definition reads
`incomplete` ([using retrieved guidance](./memory/history-and-provenance.md#using-retrieved-guidance)), the text says
`(disputed: the definitions of this name may not all be shown in full)` once for the definitions that share a key with
it, after the last of them it prints, and names `memory.definitions.disputes` before the note when no line named it
yet. Another definition that is itself a hit is printed once, in its own place, and its text starts with the lead. A
definition whose other definition is already printed under an earlier hit starts with the lead that names it. In the
block each line of an item's text is indented under the item, so a line of it starts neither an item nor a paragraph;
on the plain hit lines of a later page the text is on one line, cut at 200 characters. A token narrowed to one user or
session is served no dispute object and so no item, and a definition whose dispute was not read (`dispute: unknown`)
has none. The structured result keeps the object on the hit.

The reading rule rides ahead of the block once per MCP session, then as a one-line pointer (every time for a client
that sends no session id).

- `memory.candidates_total` counts the matches, decisions merged in included. Decisions do not count against `top_k`
  (at most `top_k` of them join), so no home row is pushed out. When `memory.next_page` is set and the answer needs
  every match (a list, a count), call again with `page` = `memory.next_page`; later pages continue the home search
  alone and count its matches only. An expired handle abstains with `page_expired`.
- Repository decisions are served at the stored clip (a recorded statement fits it, reason included), or as keys
  only under `bodies=none`. `bodies_returned`, `bodies_elided` and `tokens_returned` count the home
  search's hits only.
- The home search's trace row, exposure record and recall credit describe its own results before the merge; the
  decisions merged in get one exposure record and recall credit of their own.
- `LOOM_MCP_LOOM_SEARCH_FLOOR_MODE`: `drop` (default) drops sub-floor rows, `readmit` pads `top_k` with them,
  `ids_only` pads with empty bodies.
- Score components, retrieval plans and empty fields are dropped unless `explain=true`.

Abstain codes are listed in [search and ask](./memory/search-and-ask.md).

### Example

```json
{
  "jsonrpc": "2.0",
  "id": 7,
  "method": "tools/call",
  "params": {
    "name": "loom_search",
    "arguments": { "query": "when can we deploy?", "top_k": 5 }
  }
}
```

The text block starts with a count line (`loom_search 'when can we deploy?': 1 memory, 0 profile, 0 knowledge, 0
conversation hit.`), then the sections with hits, then a clause for anything withheld.

A knowledge hit's line names its document, so an answer can cite it:

```text
Knowledge hits: cite a hit by its link when it has one, else by its [source_uri].
  - [<source_uri>] <title> (<source_link>, <date>) <passage>
```

`<title>` is the document's title, `<source_link>` its https link at its source and `<date>` the UTC day that source
last changed; each part is left out when the document has none, and the structured hit carries the three fields whole
(`title`, `source_link`, `source_modified_at`; see [searching](./knowledge.md#searching)). The section's header tells
the agent to cite the link when a hit has one and its `source_uri` otherwise, and it is part of the answer, so it
reaches every toolset and schema profile.

A hit on a section whose code changed ends its line with its `stale_note`, before the use hint, and ranks below the
next fresh hits ([living documents](./living-documents.md#what-a-search-hit-says)):

```text
  - [docs/billing.md] Billing To bill a card, call it with the amount in cents. (code_state=changed) (the code this section describes changed: `src.billing::charge` (body), anchored at 3f2a47067122, changed in 08764caab60c; check the code before relying on it; fix it with knowledge.upsert)
```

A hit on a page built from other documents whose source changed ends its line with the same `stale_note`, naming the
source as you may know of it, and carries the changed sources in `derived_from_changes`
([built from](./living-documents.md#built-from)).

A hit on a document another live document replaces carries that document in `replaced_by`, as you may know of it,
ranks below the next fresh hits, and its `stale_note` starts with the replaced line, `(replaced by [docs/billing.md]
Billing: read that one instead)` ([replaces and renames](./living-documents.md#replaces-and-renames)).

The section then says once what its hits' code states compare (`code_note`): the repository as indexed, not your
checkout, left out when the memory section said it already; and, when a repository document's section is marked, that
a mark your branch already fixes clears at the merge. The knowledge section's structured result carries `code_note`,
and keeps the first two `stale_anchors` of a hit with the count of the others in `stale_anchors_more`.

Past-session turns print under the header `context.pack` uses, which says the turns are quotes, not current facts, and
names the `conversation.get` call that reads around one. Each turn is one line, and the section ends with the
`conversation.search` call that reads more:

```text
  - [<ref> <YYYY-MM-DD>[ "<title>"][ said=assistant][ by=<writer>][ ns=<namespace>]] <excerpt>
  More turns: loom_op {"op": "conversation.search", "arguments": {"query": "<words>", "phrase": "<exact text>", "since": "YYYY-MM-DD"}}
```

`said=assistant` marks a turn the agent wrote, `by=` a session someone else wrote, and `ns=` a turn outside the
addressed namespace. A section with no turn prints nothing, except `Past-session turns: <note>` with the search's
`empty_note` when the call named a `phrase` or `recipe` `verbatim`, or when the note says only the caller's own
sessions were searched ([searching past sessions](./conversations-and-sessions.md#searching-past-sessions)). The
structured hit keeps `ref`, `thread_id`, `said`, `ts` to the minute, `title`, `by`, `content_excerpt` and a non-home
`namespace`, each only when set, and `msg_id` only under `bodies` `full` or `unit`. Unlike `context.pack`, the section
can hold a turn of the current session: an MCP call carries no client session id.

### `search.query` over HTTP and the SDKs

`search.query` (viewer, read-only, idempotent) is served at `POST /v1/search.query` and through the SDKs' generic
call. It is the same search with the identity explicit:

| Difference                    | MCP `loom_search`                                     | `search.query` over HTTP / SDK                                                                                                                                                                                            |
| ----------------------------- | ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Identity                      | `org` from the token; the server picks namespaces     | `org` and `namespace` required; `namespace` is never rewritten                                                                                                                                                            |
| Scope                         | the fan-out above                                     | `namespace_scope` limits memory, knowledge, profile and conversations: `all_mine` adds readable memory-kind namespaces; `this` reads `namespace` only                                                                     |
| Result                        | text summary plus the lean structured result          | `memory`, `knowledge`, `profile`, `conversations`, and `tracker` / `withheld` when they fired                                                                                                                             |
| Tracker leg                   | general matches; duplicate verdict under a code scope | general matches; no code scope is needed                                                                                                                                                                                  |
| Repository docs and decisions | read under an `X-Loom-Code-Scope` connection          | not read: only an MCP connection sets a code scope                                                                                                                                                                        |
| Kinds first                   | not in the tool's schema                              | `kinds_first` serves the first page's memory rows of the named kinds first, after the home fact that leads; the memory section's reader block reads it first, then rank order ([kinds](./memory/search-and-ask.md#kinds)) |

A knowledge hit of a meeting or chat carries `discussion`: who said the passage and when
([who said a passage](./knowledge.md#who-said-a-passage-of-a-meeting-or-chat)). `include_turns: true` lists every
cited turn, up to 20, instead of the first and last; the MCP tool's schema does not name it, and its text prints the
same `date=`, `speaker=`, `at=`, `offset=` and `link=` labels in each hit's bracket, with one legend under the hits
header.

When the fan-out namespaces cannot be resolved, `all_mine` narrows to `namespace`; it never widens. Which namespaces
count as the caller's, and the cap on how many are read, are in
[Reading several namespaces](../concepts/identities-and-namespaces.md#reading-several-namespaces).

```bash
curl -s -X POST "$LOOM_BASE_URL/v1/search.query" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org": "acme", "namespace": "team-a", "query": "when can we deploy?", "top_k": 5}'
```

```python
out = await bot.call("search.query", {"query": "when can we deploy?", "top_k": 5})
```

### At another time

`known_as_of` (a record time) and `as_of` (a date in the world) make `loom_search` and
`search.query` answer from what memory had recorded then. The search reads the
addressed namespace alone and returns the memory section alone: `coverage`, at the top
of the answer, names documents, conversations, tracker records and shared copies as not
read at another time, and says what is today's (the ranking, the vectors and the access
check). The text of the result starts with that block's sentence. `namespace_scope:
"all_mine"`, `page`, `live` and `bodies: "unit"` are refused beside a time field
([past-time reads](./memory/past-time-reads.md#search-and-ask)).

### Reviewed rows only

`reviewed_only: true` makes `loom_search` and `search.query` answer only the memory rows
that a person other than their writer attested at their current content
([the rule](./memory/search-and-ask.md#reviewed-rows-only)). The memory leg runs with the
field, so its rows are filtered before the page is cut, the scoped repository's decisions
among them. Documents, profile sections, conversations, tracker records and live sources
record no such review, so their legs do not run:

| Section                                 | Under `reviewed_only`                                           |
| --------------------------------------- | --------------------------------------------------------------- |
| `memory`                                | Reviewed rows only.                                             |
| `knowledge`, `profile`, `conversations` | `{"results": [], "skipped": "reviewed_only"}`.                  |
| `tracker`, `live`                       | Not searched; the answer has neither key, whatever `live` says. |

Over MCP the text counts the memory hits as verified by another person, and its second
line names what was not searched:
`Not searched (reviewed_only): knowledge, profile, conversations, tracker`, with
`live sources` added when the call asked for them. The lean structured result keeps each
section's `skipped`.

Send the field on every `page` call: a later page checks its memory rows again, and the
field is what keeps the other legs from running on that call. A refusal of the memory
leg is the call's answer, a 422, where an unfiltered search reports it as that section's
`error`: `bodies: "unit"`, `known_as_of` and `as_of` are refused beside the field. A
search that finds nothing under the field records no
[knowledge gap](../architecture/knowledge-gaps.md). A server that does not know the field
answers every section unfiltered and names it in `ignored_args`.

```bash
curl -s -X POST "$LOOM_BASE_URL/v1/search.query" \
  -H "Authorization: Bearer $LOOM_API_KEY" -H 'Content-Type: application/json' \
  -d '{"org": "acme", "namespace": "team-a", "query": "when can we deploy?", "reviewed_only": true}'
```

## `loom_search` or `memory.search`

| You need                                      | Call                                                                             |
| --------------------------------------------- | -------------------------------------------------------------------------------- |
| An agent answering a user's question          | `loom_search`                                                                    |
| One namespace, one plane, explicit filters    | `memory.search` (`namespace_scope` defaults to `this`), `knowledge.search`, …    |
| Ranking knobs (`search_mode`, weights)        | `memory.search`, with `explain=true` for each hit's breakdown                    |
| What memory held at another time              | `loom_search` or `memory.search` with `known_as_of` or `as_of`                   |
| An answer written from memory, with citations | `memory.ask`                                                                     |
| Code                                          | `code.search` and the other [code tools](./code-index/overview.md)               |
| An exact string or a regex in documents       | `knowledge.grep`, line by line ([grepping lines](./knowledge.md#grepping-lines)) |
| The all-plane search from HTTP or an SDK      | `search.query`                                                                   |

`memory.search` is hidden from MCP: neither listed nor callable through `loom_op`. Call it
over HTTP or the SDKs. `knowledge.search` is on no curated listing, and an agent calls it through `loom_op`.
MCP serves `search.query` only as `loom_search`. `conversation.search` is not listed, and an agent
calls it through `loom_op` to search past sessions by words, phrase or time window. An exact string or a regex in
documents, line by line, is `knowledge.grep`, which an agent also calls through `loom_op`.

## `context.pack`

`context.pack` (viewer) builds the context an agent loads near the start of a task, within a token budget. The coding
plugins' session primer and per-prompt recall call it.

| Field                                                                          | Default     | Meaning                                                                                                                                                                                                                                                                                  |
| ------------------------------------------------------------------------------ | ----------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `query`                                                                        | `""`        | Selects memories, decisions, knowledge and conversations.                                                                                                                                                                                                                                |
| `situation`                                                                    | `""`        | Matches procedures.                                                                                                                                                                                                                                                                      |
| `token_budget`                                                                 | `2000`      | 200–12,000; outside that range is a 422, not a clamp. The `skills`, `other_namespaces` and `taken_up_memories` sections are served on top of it: `rendered` is longer by them, at most 200, 400 and 300 tokens and their tags.                                                           |
| `mode`                                                                         | `task`      | `startup`, `task`, `debug` or `handoff`: shifts each section's share of the budget.                                                                                                                                                                                                      |
| `include_knowledge`, `include_conversations`, `include_runs`, `include_chunks` | off         | Opt-in sections; `runs_limit` (12) sizes the runs manifest. The knowledge section leaves out rules promoted for another agent (tagged `agent:<other>`; see [extraction](./memory/extraction.md#rules-the-assistant-states-about-itself)) and [noise sections](./knowledge.md#searching). |
| `include_decisions`                                                            | on          | Decision-typed hits get their own `<decisions>` section.                                                                                                                                                                                                                                 |
| `only_sections`                                                                | all         | Restrict the pack, e.g. `memories`, `decisions`, `procedures` for a per-prompt call.                                                                                                                                                                                                     |
| `read_scope`                                                                   | `namespace` | `own_user` or `own_session`, capped by the token's claim.                                                                                                                                                                                                                                |
| `namespace_scope`                                                              | unset       | `taken_up` adds a `taken_up_memories` section: the accepted memories that match `query` in the first three namespaces the caller took up. Any other value is a 422. Unset, the pack's memory search reads the deployment's default scope.                                                |
| `reviewed_only`                                                                | off         | Keep only the memory rows a person other than their writer verified, and leave out every section that holds anything else ([below](#a-pack-of-reviewed-rows-only)).                                                                                                                      |
| `deadline_ms`                                                                  | `0`         | The caller's wait in ms, up to 60,000; 0 is no deadline. A section still running after three quarters of it is left out (`partial`, `partial_reason`).                                                                                                                                   |

Section order: `skills`, `other_namespaces`, `working_memory`, `profile`, `namespace_health`, `namespace_guide`,
`mentor`, `memory_stack`, `memories`, `taken_up_memories`, `procedures`, `decisions`, `knowledge`, `conversations`,
`runs`. The query-independent sections lead, so the start of `rendered` is the same bytes for every question until
working memory, profile, pins or a guide change.

- `skills` lists the published skills of the pack's namespace and of the other namespaces the caller has taken
  up, one line a skill: its namespace, its name and the first 96 characters of its description
  ([what a session is listed](./skills.md#what-a-session-is-listed)). It is served on top of `token_budget` as
  `other_namespaces` is, by at most its default budget of 200 tokens in every mode and its tags
  (`section_meta.skills.added_chars`). A line is kept whole or left out: the last line counts the skills left out,
  as does `section_meta.skills.left_out`, and `skill.list` lists them. The section is absent when no skill is
  published and listed, and for a token narrowed to one user or session.
- `other_namespaces` holds the guide and the pinned rows of up to three other namespaces the caller has taken up
  ([what a session is given from other namespaces](./namespaces-and-sharing.md#what-a-session-is-given-from-other-namespaces)).
  It is served on top of `token_budget`: the pack is cut at `token_budget * 4` characters plus the section's
  `section_meta.other_namespaces.added_chars`, so every other section is the same bytes with and without it. The
  addition is the section's length with its tags, and never more than its default budget of 400 tokens:
  `section_token_budgets` can raise the section, and what it holds past 400 tokens is spent from `token_budget`. A
  `block_order` that puts a home section ahead of `skills` or `other_namespaces` gives the guarantee up: the
  pack's cut can then fall inside the section.
- `taken_up_memories` is printed for a pack that sends `namespace_scope: "taken_up"` with a `query`: the hits its
  memory search answers in `taken_up_results`
  ([filters and scope](./memory/search-and-ask.md#filters-and-scope)), at most three accepted rows of the first
  three namespaces the caller took up, pinned or not, in the search's order. A line is
  `- [memory:<namespace>/<key> by=<writer> date=<day>] <text>`: it names the namespace that holds the row and
  its writer, the caller's own row included; a row with no recorded writer reads `by=unknown`. The section's
  budget is shared between the hits: a line shorter than its share leaves the rest to the longer ones, and a line
  longer than its share is cut and ends with `[cut here: memory.get(...) reads the whole record]`, the call that
  reads that row, or with `[cut here]` where that call leaves the share no text. A hit whose label fills its share
  is left out, and `section_meta.taken_up_memories.evidence_truncated` is true; when every hit is left out, no
  section is printed. The section is printed whatever the pack's own namespace found, also when its
  search abstains or has no hit; a decision-typed row stays a line here, and `decisions` holds the pack's own
  namespace's. `only_sections` has no value for it: it is printed whenever `memories` is wanted.
  `section_meta.taken_up_memories` names the `namespaces` of its lines and `namespaces_skipped`, the taken-up
  namespaces after the third and, for a pack that names no `user_id`, those of the first three past the scope
  ceiling (`LOOM_SEARCH_SCOPE_CEILING_ROWS`). The pack resolves the taken-up namespaces once for this section, `other_namespaces`
  and `skills`. No section is printed for a token narrowed to one user or session, for a caller who took no
  namespace up, or where the deployment's default scope is `all_mine`: the search then reads every namespace of
  the caller and its hits are in `memories`.
- `taken_up_memories` is served on top of `token_budget` too, by at most its default budget of 300 tokens in every
  mode and its tags (`section_meta.taken_up_memories.added_chars`); `section_token_budgets` can raise it, and what
  it holds past 300 tokens is spent from `token_budget`. It follows `memories`, so every section before it is the
  same bytes with and without it, and no section is shorter with it than without. When the sections fit
  `token_budget`, each is the same bytes. When the pack's cut falls after the section, the sections after it are
  cut where they are without it. When the cut falls before the section's end, the text before it keeps more.

- `stable_sections`, `stable_prefix_chars` and `stable_hash` describe that prefix. Put a prompt-cache breakpoint at
  `stable_prefix_chars`; compare the hash to see whether the prefix moved. The Python SDK splits it as
  `pack.stable_prefix` and `pack.volatile_suffix`.
- A pack makes no LLM call in any mode; it costs embeddings and ClickHouse reads. Its memory search keeps the mode's
  recipe (`balanced` for `task` and `handoff`, `quality` for `debug`, `fast` for `startup`) for its planes and pool
  width, but runs none of the recipe's LLM steps (HyDE, graph triples, the retry judge, an LLM count intent or verb
  synonyms, a `builtin:openai` reranker) and none of the set-expansion legs (an extra vector leg for each
  instance phrase of a collective noun in the query). A caller that wants those steps calls `memory.search` with
  the recipe.
- Its memory search serves a `kind:summary` row by its head, the rest one `memory.get` away
  ([kinds](./memory/search-and-ask.md#kinds)), so a long summary does not take the budget from the rows after it, and
  the block charges and judges that summary by its head. Its line ends with
  `[cut here: <call> reads the whole record]`, naming the `memory.get` in its `next`, which names the row's namespace,
  key and agent, and its user and session where they are not `-`.
- `tokens_estimate` and `fill_ratio` report budget pressure. `tokens_estimate` counts all of `rendered`;
  `fill_ratio` is the tokens without the `skills`, `other_namespaces` and `taken_up_memories` sections over
  `token_budget`, so it is the same figure with and without them.
- `session_id` names the session that reads. The working-memory and stack sections read the rows filed under it. The
  memories, decisions and procedures sections read every session's rows, so a new session is served what earlier ones
  wrote; `read_scope: own_session` keeps them to the request's session.
- The `memories` section opens with one line, with no citation, for each name of the query that a person marked not an
  entity: `('<name>' is marked not an entity in this namespace)`
  ([a name's cluster](./entity-graph.md#a-names-cluster)). When the search prints no hit, those lines are the section.
- A line of the `memories` section is `- [<citation> <labels>] <text>`, or `- [<citation>] <text>` with no label: it
  carries a label only where the label tells the reader something to act on. `source=` is printed for a hit that is not a plain fact (a transcript chunk,
  a summary). `by=<actor>` names the writer of a memory another principal wrote, and `by=unknown` a memory with no
  single recorded writer; a line with no `by=` is the caller's own write, which the pack's first line says of this
  section alone. A line of the `decisions` section names its writer whoever wrote it, and a profile or knowledge
  entry of `memory_stack`, a `knowledge` passage and a `conversations` line name none. `code_state=`, `rev=` and the day are
  printed for a link that is not `fresh` ([memories linked to code](../concepts/memory.md#memories-linked-to-code)).
  The key is on the line once, in the citation; a key the label escapes also follows the text as `(#<key>)`.
- A definition of the `memories` section whose dispute object lists other definitions
  ([reading the memory section](#reading-the-memory-section)) is followed by each of them as a line of its own,
  `- [memory:<namespace>/<other key> by=<writer>] <lead> <text>`, directly after the definition's line and never under
  the definition's writer. These lines count in the section's budget and are dropped before the definition's line is:
  one that does not fit is left out and the list goes on. A definition whose state is `suspected` or `confirmed` ends
  with `(disputed: the definitions of this name may not all be shown in full)` when one of the listed definitions is
  not printed or its dispute object reads `incomplete`
  ([what sets it](./memory/history-and-provenance.md#using-retrieved-guidance)). The first line printed under a
  definition ends with `(every claim: memory.definitions.disputes)`, the read that lists every definition of the name.
  When the section prints no such line, the first line that ends with the note names that read before the note. Another
  definition that is itself a hit is printed once, where it ranks, and its text starts with the lead. A definition
  whose other definition is already printed under an earlier hit starts with the lead that names it. A printed other
  definition is a served row: the pack's receipts name its version and hash, and the `use_guidance` list holds no
  entry for it. Under a memory search that keeps reviewed rows only, a definition whose current text no person other
  than its writer attested is listed without its text and the object reads `incomplete`
  ([reviewed rows only](./memory/search-and-ask.md#reviewed-rows-only)). The startup pack with no `query` runs no
  search and prints no such line; the `memory_stack`, `procedures`, `decisions` and `knowledge` sections print none
  either.
- A section that fails is empty; the pack still answers.
- With `deadline_ms`, the sections have three quarters of it, counted from the request's arrival at the server, so
  the token check and the request's admission come out of their share. A section still running then is left out,
  and the answer holds the sections that finished, with `partial: true` and a `partial_reason` such as
  `deadline 3000 ms: procedures not finished`. The caller has the answer inside its deadline when the round trip and
  the pack's assembly fit in the remaining quarter; nothing bounds those two. A `decisions` section is written from
  the memories section's hits and is left out with it, and so is a `taken_up_memories` section, which
  `partial_reason` then names. The memory search of a `taken_up` pack holds its answer for the taken-up hits for
  the smaller of 300 ms and a quarter of the deadline, and for no more than half of the time the sections have left
  when its home answer is built; a namespace with no answer by then is left out and `degraded` names it. The checks
  a `knowledge` or `memory_stack` section runs after
  the sections are not cut. The coding plugins' per-prompt recall sends its request bound as the deadline; without
  one the pack waits for every section.
- `mentor` and `namespace_health` render only when they have something to say
  (`LOOM_MENTOR_TTL_SECONDS=0` / `LOOM_NAMESPACE_HEALTH_TTL_SECONDS=0` turn them off), and
  `namespace_guide` only when the namespace has a
  [guide](./namespaces-and-sharing.md#a-namespaces-guide). `other_namespaces` renders only when one of the
  first nine other memory namespaces the caller has taken up has a guide or a pinned row, and never for a token
  narrowed to one user or session.

Section contents and limits: [working memory and profiles](./memory/working-memory-and-profiles.md),
[procedures and learnings](./memory/procedures-and-learnings.md).

```python
pack = await agent.context.pack("fix the flaky export test", mode="task", include_knowledge=True)
system_prompt = pack.stable_prefix + pack.volatile_suffix
team = await agent.context.pack("can I deploy on Friday", namespace_scope="taken_up")
print(team.sections.get("taken_up_memories", ""))
```

From the command line the same pack is `loom call context.pack query="can I deploy on Friday" namespace_scope=taken_up`.
Over MCP the pack tool's listing leaves the field out, as it does `deadline_ms`; a call that sends it, to the tool or
through `loom_op` with the operation's name, gets the section in `rendered`.

A knowledge line cited from a meeting or chat is dated by the day its first cited turn was said and carries the
same labels in its bracket; `discussion` lists, per such line, its `section`, `citation`, `item_index` and the hit's
`discussion` ([who said a passage](./knowledge.md#who-said-a-passage-of-a-meeting-or-chat)). The Python SDK's pack
carries the list as `pack.discussion`.

### A pack of reviewed rows only

`reviewed_only: true` builds the pack from the memory search alone, run with the field
([the rule](./memory/search-and-ask.md#reviewed-rows-only)). Three sections are served,
each holding only rows a person other than their writer attested at their current content:

- `memories`, the hits of the filtered search. The 20 unmatched chunks of `include_chunks`
  are not added.
- `decisions`, written from those hits. The decisions the pack otherwise reads by key are
  not read.
- `taken_up_memories`, for a pack that sends `namespace_scope: "taken_up"`: the search
  filters the taken-up hits by the same rule.

Every other section is left out, since nothing in it records a review by another person:
`skills`, `other_namespaces`, `working_memory`, `profile`, `namespace_health`,
`namespace_guide`, `mentor`, `memory_stack`, `procedures`, `knowledge`, `conversations`
and `runs`. Their producers do not run. A pack with no `query` has no search to filter,
so its `memories` section is left out too, the startup recall included.

The answer names each section it left out that the request asked for (a section
`only_sections` excludes, or an opt-in section whose flag is off, is not named):

- `section_meta.<name>` is `{"skipped": "reviewed_only"}`, and the section has no entry in
  `sections` or `blocks`.
- The last line of `rendered` is `Left out (reviewed_only): <names>`, in section order. Its
  length is taken from the budget, so `rendered` stays within `token_budget`. Over MCP,
  where `rendered` is the pack's text, the line is what tells the reader the pack is not whole.

When the memory search fails or is refused, `memories` and `decisions` are empty, as for
any section that fails, and no other section answers in their place. A server that does
not know the field builds the whole pack and names the field in `ignored_args`.

```python
pack = await agent.context.pack("can I deploy on Friday", reviewed_only=True)
print(pack.rendered.rsplit("\n", 1)[-1])
# Left out (reviewed_only): skills, other_namespaces, working_memory, ...
```

## `context.offload` and `context.fetch`

`context.offload` (writer) parks a large tool result, such as a long log, in `loom.context_blobs` (ZSTD-compressed)
and returns a one-line `pointer` with the key, size and summary to put in the transcript instead. `context.fetch`
(viewer) reads it back as a character slice (`offset`, `limit` default 4,000, up to 64,000) or as the lines matching
a case-insensitive regex `pattern` with `context_lines` around them.

- An empty `blob_key` is content-addressed (`blob/<sha256 prefix>`); parking the same output twice stores one row.
- `summary` is the caller's one-liner; empty means the first 200 characters. No model call is made.
- A blob expires after `ttl_seconds` (default 7 days, 60 s to 90 days). The size cap is `LOOM_CONTEXT_OFFLOAD_MAX_BYTES`.
- Scope is the namespace: any agent in it can fetch the blob.

The SDK's `Session.offload` / `Session.fetch` wrap the pair for one session.

## Settings

| Setting                                    | Effect                                                                                                                                      |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_MCP_LOOM_SEARCH_*`                   | Legs, floors and withholding rules ([Mcp](../reference/configuration.md#mcp)).                                                              |
| `LOOM_MEMORY_SEARCH_FANOUT_KINDS`          | Namespace kinds a fan-out spans ([MemorySearch](../reference/configuration.md#memorysearch)).                                               |
| `LOOM_MEMORY_SEARCH_FANOUT_MAX_NAMESPACES` | How many of the caller's namespaces a fan-out reads besides the addressed one ([MemorySearch](../reference/configuration.md#memorysearch)). |
| `LOOM_MCP_TOOLSET`                         | Which tools `tools/list` shows ([toolsets](../reference/mcp.md#toolsets)).                                                                  |
| `LOOM_CONTEXT_OFFLOAD_MAX_BYTES`           | The largest body `context.offload` stores ([Context](../reference/configuration.md#context)).                                               |

## Limits

- **An empty `loom_search` is not "nothing in Loom".** The memory leg may have abstained or rows may have been
  withheld; the text says which.
- **Memory fan-out excludes code and tracker namespaces.** The scoped repository's decisions and documents join
  under a code scope; a separate tracker leg searches authorized tracker records. For code, use the code tools, or
  `memory.search` with that namespace.
- **A decision written moments ago may be missing.** The repository's decision search keeps only the up-front
  read-your-writes check (a namespace marked as just written is read with sequential consistency). It runs no re-read
  of its own, and the home search re-reads only the home namespaces, so a decision written through another replica can
  be missed until replication catches up. Decisions are written rarely; an extra pass on every scoped search would
  cost more than it saves.
- **One call per question.** Repeating the same question repeats the ranking; call again only with `page`.
- **Paging handles expire** (`abstain_code="page_expired"`); search again.
- **Offloaded blobs expire.** A pointer in an old transcript can outlive its blob (`found: false`).

## Related

- [Search and ask](./memory/search-and-ask.md): the memory leg's modes, filters and abstain codes.
- [Retrieval and ranking](../concepts/retrieval-and-ranking.md): why a hit ranks where it does.
- [MCP reference](../reference/mcp.md): toolsets, identity defaults and the code-scope header.
- [Tracker](./tracker/overview.md): the duplicate check behind the tracker leg.

See [Using retrieved guidance](memory/history-and-provenance.md#using-retrieved-guidance) for the next step on a maintained result.
