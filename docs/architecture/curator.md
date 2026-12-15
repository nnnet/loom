# Curator status

`curator.status` reports what in one namespace needs a person: the proposal queue in counts, the accepted facts with a harm report or a failed graded run, the served facts whose linked code or source document changed, the startup budget the guide and the pinned facts spend, and the facts to pin or unpin. This page describes what the operation reads, the bound on each read and the codes it answers with, [the namespace's mode](#the-namespaces-mode), which records whether a scheduled pass may read a namespace, [the scheduled pass](#the-scheduled-pass), which counts the same findings on a schedule and records that it looked, [the model step](#the-model-step) of a pass in `assist` mode, which asks a model whether each pending proposal fits the namespace's guide, and [the state](#whether-the-pass-runs) every answer carries: whether that pass runs in the namespace, how the newest one ended and [what the curator needs](#what-the-curator-needs) there.

The answer is computed on every call from rows Loom already holds. The operation stores nothing, calls no model and changes no fact: each finding names the write that applies it, for a person to run under their own name.

## The caller

The operation needs the admin role on the namespace it addresses. A caller below it is refused with 403 `AUTH_INSUFFICIENT`. The report counts the whole namespace, so a token whose read scope is narrowed to one user or session is refused with the same code, as for the [knowledge gap](knowledge-gaps.md) operations.

| Surface      | How                                                                                                                                              |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| HTTP         | `POST /v1/curator.status`                                                                                                                        |
| MCP          | the tool `loom_curator_status`, called by name; it is on no toolset                                                                              |
| SDKs         | the generated `curator.status` method of each SDK                                                                                                |
| Command line | `loom curator status --namespace <namespace>` ([without the dashboard](../guides/without-the-dashboard.md#what-a-namespace-needs-from-a-person)) |
| Dashboard    | the **Curator** tab of the **Review queue** ([the dashboard tab](#the-dashboard-tab))                                                            |

## Input

| Field           | Meaning                                                                                                                                                                                                                                                                      |
| --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sections`      | Which of `proposals`, `flagged`, `stale`, `primer`, `pin`, `unpin`, `opinions`, `budget`, `stewardship` and `drafts` to compute. Empty, the default, computes all of them. A section that was not asked for is `null` and makes no read. Another name is a validation error. |
| `limit`         | The most findings one section lists, 1 to 50, default 20. The `opinions` section lists that many opinions and that many withheld entries.                                                                                                                                    |
| `memory_ids`    | At most 100 proposal ids. The `opinions` section then returns the opinion or the withheld entry of each of them that has one, whatever `limit` is. Empty, the default, returns the opinions of the `limit` newest proposals and the `limit` newest withheld entries.         |
| `candidate_ids` | At most 100 candidate ids. The `drafts` section then lists each of them that is a drafted answer waiting for review. Empty, the default, lists every waiting draft.                                                                                                          |

A server on a build without a section refuses its name. A client that wants every section sends the empty list, which every build accepts, and reads a section missing from the answer as not computed.

## What each section reads

Every statement names one `(org, namespace)`. A fact's `value` is read to hash it for [the write its finding names](#the-write-a-finding-names), for the facts a list shows, and to measure the text of each pinned fact. No answer holds a fact's value. The [`drafts`](#drafts) section alone holds content: a question people asked and a passage of a document.

### `proposals`

| Field                          | Read                                                                                                                                                                                                           |
| ------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `pending`                      | The live rows of `loom.memory` with `status = 'proposed'`.                                                                                                                                                     |
| `oldest_days`                  | The age in whole days of the oldest of them, 0 when none is pending.                                                                                                                                           |
| `filed_7d`                     | The facts with a version in `loom.memory_versions` written as a proposal and a `created_at` in the last 7 days. A fact keeps its `created_at` through every version, so a proposal decided since still counts. |
| `decided_7d`                   | The `memory.proposal_accept` and `memory.proposal_reject` rows of `loom.audit_log` in the last 7 days: two ranges of its sort key `(org, namespace, event_type, ts)`.                                          |
| `over_scan_cap`                | True when `pending` is more than `LOOM_MEMORY_PROPOSALS_SCAN_CAP`, the most proposals `memory.proposals` reads for one listing. The count stays exact.                                                         |
| `with_opinion`                 | The verdicts the [`opinions`](#opinions) section serves under `items`, before `limit` and `memory_ids` cut the list. 0 where that section is empty or not computed.                                            |
| `opinion_withheld`             | The entries that section lists under `withheld`, before `limit` and `memory_ids` cut the list. 0 where that section is empty or not computed.                                                                  |
| `accepted_7d`, `rejected_7d`   | The `memory.proposal_accept` rows and the `memory.proposal_reject` rows of those 7 days. `decided_7d` is their sum.                                                                                            |
| `accepted_30d`, `rejected_30d` | The same two counts over the last 30 days, from the same statement.                                                                                                                                            |
| `overridden_30d`               | The decisions of the last 30 days that a person made [against the model's stored opinion](#decisions-against-an-opinion).                                                                                      |
| `overridden_since`             | The time the stored opinions behind that count reach back to, and null when no row read holds an opinion. A decision before it is not counted.                                                                 |
| `overridden_unavailable`       | `too_large` when more than 5,000 decisions matched and the count was not computed. Empty otherwise.                                                                                                            |

One audit row is one decided proposal, so a batch of five decisions is five. Every decision of the namespace counts, whatever agent, user or session the proposal was filed under, and a rejection by the namespace's review policy counts as a rejection. A decision whose audit row was not written is not counted.

[Proposals](../features/memory/writing.md#proposals) describes the queue and its decisions.

#### Decisions against an opinion

`overridden_30d` counts a decision when all three hold:

1. Its actor is a person: the audit row's `actor` begins with `human:`. A decision by the review policy, by a service account or by an actor of neither kind never counts.
2. A pass row or a request row that started before the decision stores an opinion on the decided proposal and on the content that was decided: the opinion's `memory_id` is the audit row's, and its keyed prefix is the one of the content hash the audit row records. Of several such rows, the opinion of the newest is compared.
3. The decision accepts what that opinion says does not fit (`does_not_fit`), or rejects what it says fits (`fits`).

An `unclear` verdict, a proposal with no stored opinion, an opinion on other content and an opinion stored after the decision count as none. The guide's revision of the opinion is not compared.

The count is computed in every curator mode: a namespace that left `assist` still has decisions made beside an opinion. It reads the stored opinions the [`opinions`](#opinions) section reads, the namespace's last 100 pass rows and its last 100 request rows, and a call that computes both reads them once. A range that returned 100 rows has older rows that were not read. `overridden_since` is the start of that range's oldest row, the later of the two when both ranges returned 100 rows, and otherwise the start of the oldest row read. A decision before it is not counted. A later decision is not counted either when the opinion it went against is in a row that was not read, so the count can be lower than the decisions people made against an opinion since that time.

The decision rows are read for the proposals with a stored `fits` or `does_not_fit` opinion, from the later of 30 days ago and `overridden_since`, a slice of ids at a time. With no such opinion no decision row is read. The comparison runs in the server on ids, keyed prefixes, times and codes: the answer holds the count and the time, and names no decision, opinion, person or proposal. A scheduled pass does not compute the count.

### `opinions`

What the model answered about the pending proposals of a namespace in `assist` mode, from the rows [the model step](#the-model-step) stored. The section holds `items`, the verdicts it serves, `withheld`, the proposals whose stored opinion it does not serve, `unavailable`, and `request`, the namespace's newest [request for opinions](#a-request-for-opinions). Both lists have the newest proposal first, and of proposals created in the same second, the one written last comes first. An item holds:

| Field                     | Meaning                                                                                                                                                                                                                                                                |
| ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory_id`, `memory_key` | The proposal.                                                                                                                                                                                                                                                          |
| `verdict`                 | A code and its title: `fits` (Fits the guide), `does_not_fit` (Does not fit the guide) or `unclear` (Unclear).                                                                                                                                                         |
| `reason`                  | A code and its title: `in_scope` (The guide covers it), `outside_scope` (The guide does not cover it), `not_durable` (True for a moment, a task or one person only), `sensitive` (A secret or personal data) or `unclear` (The guide or the fact does not say enough). |
| `guide_revision`          | The revision of the guide the model read.                                                                                                                                                                                                                              |
| `prompt_version`          | The version of the prompt the pass asked with.                                                                                                                                                                                                                         |

A verdict is served only for a proposal's content now, at the guide's revision now. The evidence an opinion reads is the guide's revision. For each pending proposal a model may be sent, with `p` the keyed prefix of its content hash now and `g` the guide's revision now, the stored opinions of its id in the namespace's last 100 pass rows and its last 100 request rows decide, the newest row first:

| Stored opinions of the proposal                 | Answer                                                             |
| ----------------------------------------------- | ------------------------------------------------------------------ |
| One has prefix `p` and revision `g`             | The newest such is served in `items`.                              |
| None of those, and one has prefix `p`           | Withheld, `evidence_changed`.                                      |
| None has prefix `p`, and at least one is stored | Withheld, `proposal_changed`, also when the guide changed as well. |
| None                                            | Neither: no model was asked about the proposal.                    |

An entry of `withheld` holds:

| Field                     | Meaning                                                                                                                                                                   |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory_id`, `memory_key` | The proposal.                                                                                                                                                             |
| `reason`                  | `proposal_changed` when the proposal holds other text than the model read, `evidence_changed` when the text is the one the model read and the guide has another revision. |
| `title`                   | The words for the reason: "Text changed since opinion" or "Guide changed since opinion".                                                                                  |

The section reads three things, in this order: the ids, keys and content hashes of the pending proposals a model may be sent, at most `LOOM_MEMORY_PROPOSALS_SCAN_CAP` of them; the namespace's last 100 pass rows and its last 100 request rows, each range in a statement of its own; and the guide's current revision, last and with a sequentially consistent read. A guide saved while the section is computed, or a moment ago on another replica, is therefore the revision the comparison uses. The section reads no value and calls no model: the comparison is a keyed hash check and an integer comparison.

- A withheld opinion serves no verdict and no reason of the model, and is never served again. The next pass asks about the proposal again, and its answer is served. The withheld opinion stays in its pass row, which is erased with the namespace. Once 100 newer passes follow that row the section no longer reads it, and a proposal with no newer stored opinion has no entry.
- `withheld` lists only proposals that are pending now and that a model may be sent: a decided, deleted or erased proposal, and one marked `high` or moved under a user since, has no entry.
- `limit` and `memory_ids` cut `withheld` as they cut `items`.
- An `unanswered` entry of a pass row is not an opinion and withholds nothing.
- The keyed prefix is made with the deployment's root secret. After that secret is rotated no stored prefix matches, so every stored opinion reads `proposal_changed` until a pass asks again.
- The section is empty when the namespace's mode is not `assist`, when it has no guide and when no pending proposal may be sent to a model.
- With more such proposals than the scan cap the section answers `unavailable: "too_large"` with both lists empty: a cut list would read as the whole one.
- A stored opinion of another shape, or with a code outside the two sets, reads as not there.

`request` is the namespace's newest [request for opinions](#a-request-for-opinions), read with one statement whenever the section is asked for, in every mode and whatever `unavailable` says. It is null for a namespace with no request. It holds:

| Field         | Meaning                                                                                                                                                                                                                                                                   |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `request_id`  | The id of the request's row.                                                                                                                                                                                                                                              |
| `state`       | `queued`, `running`, `done`, `mode_changed`, `expired` or `abandoned`, derived at the time of the call ([the states](#a-request-for-opinions)).                                                                                                                           |
| `filed_at`    | When the request was filed, as the run ledger serves a time.                                                                                                                                                                                                              |
| `asked`       | The proposals the request names.                                                                                                                                                                                                                                          |
| `answered`    | The opinions its row stores.                                                                                                                                                                                                                                              |
| `calls`       | The model calls it made.                                                                                                                                                                                                                                                  |
| `usd`         | What those calls cost. Null when a call's model has no price: the spend is then not known.                                                                                                                                                                                |
| `model`       | Why the model work stopped before the last proposal: `no_provider`, `off`, `over_cap` or `unavailable`, the codes of [the model step](#the-model-step). Empty otherwise.                                                                                                  |
| `model_title` | The words for `model`: "The deployment has no model provider", "The org's model calls are switched off, or the switch could not be read", "The curator's share of the namespace's daily cost cap is spent" or "Three calls in a row failed". Empty with an empty `model`. |

A request row whose metadata cannot be read still answers, with its state and zeros. The state of the scheduled pass, `next_due_at` and `last_pass` never read a request.

The **Proposals** tab of the **Review queue** reads the section for a caller with the admin role: one call beside the list's, with `sections: ["opinions"]` and the `memory_ids` of the rows it lists.

- A row with a served verdict ends its **Fact** cell with one line: "Model opinion:" and the verdict's title. A row whose opinion is withheld ends it with "Needs a new opinion:" and the entry's title. A row with neither shows no line.
- The review shows the verdict's and the reason's titles as the fact **Model opinion**, after **Advice**, and says there once that an opinion is not evidence. For a withheld opinion the fact reads "Needs a new opinion." and the entry's title, with no verdict, no reason of the model and not the sentence on evidence.
- The line is apart from the advice. The advice's badge and reasons are what `memory.proposals` sent, and an opinion changes none of them.
- Below the admin role the tab makes no call and shows no line. A call that fails leaves the rows as they are.
- A proposal opened from an address, and not among the rows listed, shows no opinion.

### `budget`

What the model step may spend in the namespace and what it spent, over the current hour and the 24 before it.

| Field                   | Meaning                                                                                                                                                                                                  |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `cap_usd`               | The namespace's daily cost cap, 0 when it has none.                                                                                                                                                      |
| `spent_24h_usd`         | What every operation spent in the namespace.                                                                                                                                                             |
| `curator_cap_usd`       | The curator's share of the cap: `LOOM_CURATOR_CAP_SHARE` times `cap_usd`. 0 for a namespace without a cap, where the curator's calls are not capped.                                                     |
| `curator_spent_24h_usd` | What the model step's calls spent: the cost recorded under the operation `worker.curator`.                                                                                                               |
| `unavailable`           | `unreadable` when the cap or the spend could not be read: the four amounts are then 0, not computed, and the answer says so in `degraded` (`curator.status: budget_unread`). "" when they were computed. |

The section makes the read the model step makes before each call: one of the namespace's cap and one of its spend. The amounts are the ones the `under_cap` entry of [`setup`](#what-the-curator-needs) is decided on. The spend is read for a namespace without a cap too.

A client shows a code it does not know by its title. No field holds the proposal's value or a word the model wrote.

### `flagged`

Accepted facts, `status = 'active'`. A conflicted fact is not listed: `conflicts.list` already holds it.

1. The memory ids whose harm reports in `loom.memory_usage_totals` sum to more than zero, most reports first. A report is a `negative` outcome recorded with `memory.outcome`, `memory.outcome_run` or `run.complete`; a retraction (`run.retract_credit`) subtracts it.
2. The keys named in `memories_used` by the runs of `loom.agent_runs` graded `fail`, the key of the most runs first. A run counts once for a key, and a run regraded to `pass` no longer counts.
3. The current status of each of those ids, by the read `memory.statuses` makes, and the live accepted rows under those keys.
4. The namespace's open [knowledge reports](knowledge-reports.md#storage): how many are open of each kind and when the oldest was filed (`open_report_counts`), and the memory rows and documents with an open `incorrect` or `outdated` report, most open reports first (`reported_targets`).
5. The live accepted rows at the agent, user, session and key each reported memory row names.
6. Once the list is cut at `limit`, the newest [correction](corrections.md) on the report of each reported fact it holds: one statement over the namespace's range of `loom.corrections` for all of them (`newest_by_reports`), beside the read of the facts' revisions.

The list holds the reported facts first, most open reports first, then the harm reports, then the failed runs, cut at `limit`. A harm report and a failed run never age out, so a namespace with `limit` of them would otherwise list no reported fact.

A report names one row: an agent, a user, a session and a key. The fact listed is the accepted row there, and a report on one user's row lists no other row under the same key. A report on a row that is conflicted, deleted or not accepted lists nothing, and neither does a report on a mirrored copy of a document. A `missing` report names no row and is counted only.

The section's `reports` holds what the two report reads answered:

| Field                              | Value                                                                                                                                                                                                                                           |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `missing`, `incorrect`, `outdated` | The open reports of each kind.                                                                                                                                                                                                                  |
| `oldest_at`                        | When the oldest open report was filed, null with none open.                                                                                                                                                                                     |
| `documents`                        | The reported documents the namespace itself holds, most open reports first, at most `limit`: each one's `source_uri`, its `count` of open reports and the newest one's id in `ref`. A document carries no `apply`.                              |
| `not_listed`                       | The reported rows and documents the answer cannot list at any `limit`: a row with no accepted fact, a mirrored copy and an address the namespace holds no document at. A finding or a document that `limit` cut is not counted.                 |
| `unavailable`                      | `too_large` when more rows and documents are reported than the read's bound: the counts and `oldest_at` are served, and no reported fact and no document is listed. `unreadable` when a report read failed: every count is 0 and means nothing. |

A report read that fails does not fail the call: the section keeps its harm reports and failed runs, `reports.unavailable` is `unreadable`, and the answer says so in `degraded` (`curator.status: reports_unread`). A `flagged` section over a bound of its own answers `too_large` with no item and still carries `reports`. A finding and a listed document hold a report's id and a count, and no word of a report.

A `problem_reported` finding carries `correction`: of the corrections that name the report in its `ref`, the one that changed last, whoever opened it.

| Field                           | Value                                                                                               |
| ------------------------------- | --------------------------------------------------------------------------------------------------- |
| `correction_id`                 | The correction's id, the one `knowledge.corrections.get` reads.                                     |
| `state`, `result`, `plan_state` | Each as the correction stores it, `""` when unset ([the correction row](corrections.md#storage)).   |
| `by_curator`                    | True when the curator's pass opened the correction (`process:curator`), false for any other opener. |

`correction` is null when no correction names the report, and for a finding of any other code. The read is made by the call and no pass stores its answer, so a plan a person accepted a moment ago shows on the next call. The call does not make it for a list with no reported fact. A correction read that fails does not fail the call: every `correction` is null, the section's `corrections_unavailable` is true, and the answer says so in `degraded` (`curator.status: corrections_unread`). A surface then says that the corrections were not read, never that a fact has none. The scheduled pass, which counts the section, does not make the read. [Where a correction shows](#where-a-correction-shows) lists what each surface says for a correction.

### `stale`

Served facts, `status` `active` or `conflicted`.

1. The namespace's code links in the state `changed`, `unresolved` or `missing`, made from the fact as it is now, into repositories whose code namespace the caller may read, one per fact, newest check first.
2. The live rows tagged `source-changed`, newest write first. [Decision extraction](../features/tasks-and-decisions.md#extract-decisions-from-a-document) sets the tag on a decision that its source document no longer states.
3. The facts of the namespace-wide scope (`user_id` and `session_id` both `-`) whose cited document holds another title or text or is gone, newest write first, less the facts the tag already lists.

The list holds the stale links first, then the tagged facts, then the facts of the third kind, cut at `limit`.

#### A cited document

Three kinds of fact are judged against the documents they came from:

- A fact graded `cited`: an accepted [drafted answer](#the-fact), an accepted proposal that [cites a document](../features/memory/writing.md#citing-a-document-on-a-proposal), a row an accepted correction plan wrote. Each stored reference of kind `document` that names a document of the fact's namespace and holds `doc_sha256`, the hash the document's row stored when the citation was checked, is compared with the hash the document's live head stores. The hash covers the document's title and text. The finding is `source_changed` when the head holds another hash, and `source_gone` when the document has no live head: it was deleted or erased. A fact is listed once, for its first such reference in stored order, with `ref` `document:<address>`.
- A definition that is not graded `cited` and whose `source_resource_id` is the address of a shared document of the namespace: `source_changed` when the document's row was written after the definition's row, `source_gone` when the document was deleted after the definition's row was written. A definition whose source names no document row is not listed.
- A decision mined from a document whose [lineage edge](decision-lineage.md) is `kept`: the document was gone and the row stays, frozen. The finding is `source_gone`, with `ref` `document:<source_uri>`, or `knowledge:<doc_namespace>/<source_uri>` when the document is in another namespace (a decision mined with `--into repo`). Only the edge of the row a read serves counts: an edge of an earlier incarnation of the key, or of a row deleted since, is not listed.

The revision number is not the rule. Writing the same title and text again, a rechunk, a reindex and a metadata update that leaves the title store the same hash and list no fact; a changed title lists it. A reference without `doc_sha256`, of another kind or to another namespace's document is not judged. A document that belongs to one user reads as an address that holds nothing, as does a copy of an assigned source that is [withheld](./document-sources.md#copies-of-a-connection-nobody-verified): a `cited` fact that names one is `source_gone`, and a definition that names one is not listed.

Four reads, with no title, text or fact value: the facts (one row over `SCAN_CAP`), the document addresses and hashes of the `cited` ones, extracted from the stored references in the statement, the heads of the distinct addresses, one statement for each list of addresses a parameter carries, and the namespace's kept lineage edges, newest first (one over `SCAN_CAP`). A namespace with no such fact issues the first and the last read alone. The first read takes a definition only when its source is the address of a document row of the namespace, so a definition whose source is a gap or a group of questions takes no place under `SCAN_CAP`. It looks the document rows up by the sources the namespace's definitions name, keys of the documents' sort key `(org, namespace, source_uri)`, so its cost grows with the namespace's facts and not with its documents: a namespace with no definition reads no document row. When a cited address is a copy of an assigned source, the sources' verification stamps are read first, two statements a process keeps for 30 seconds, and under the Postgres authority each list of addresses also asks Postgres for its heads.

The facts of this kind are listed whole or not at all. `citing_unavailable` on the section says why they are missing, and the stale links and tagged facts are listed either way:

| `citing_unavailable` | Meaning                                                                                                                                                                                         |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `too_large`          | More than `SCAN_CAP` (2,000) facts cite a document or are a definition taken from a document, or more than `SCAN_CAP` mined decisions are kept. A list of the newest would read as all of them. |
| `unavailable`        | A read failed, or the verification stamps of a cited copy could not be read. The answer says so in `degraded` (`curator.status: citing_unread`).                                                |
| ""                   | Every such fact was judged.                                                                                                                                                                     |

A fact leaves the list when:

- its text is saved: `memory.update_by_id` or `memory.update` with a `value`, changed or not, writes the new version with no grade, no stored citations and no `source_resource_id`. The person who saves the text stands behind it without the old source. A revision that names only tags, concepts or relations keeps the citation, and so does a revision a pipeline makes with no caller;
- a write stores a new reference on it;
- the document holds the cited title and text again. Nothing is written to the fact;
- for a definition without a reference, any new version of it is written.

The status changes no fact, and a scheduled pass counts what the section lists.

### `primer`

Every session of the namespace starts with its guide and its pinned facts, each inside a token budget of the [startup context](../features/unified-search.md#contextpack). The section measures both against those budgets and names no write: a person shortens the guide with [`namespace.guide_set`](../features/namespaces-and-sharing.md#a-namespaces-guide), and the `unpin` section lists the pins to lift.

| Field                  | Read                                                                                                                                                                                                                                                                |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `guide_tokens`         | The estimate for the guide's current revision as the startup context shows it: the line naming its revision, writer and summary, then its text. 0 when the namespace has no guide.                                                                                  |
| `guide_budget_tokens`  | 200, the startup budget of the `namespace_guide` section.                                                                                                                                                                                                           |
| `pinned`               | The live pinned rows of `loom.memory` with `status` `active` or `conflicted`.                                                                                                                                                                                       |
| `pinned_tokens`        | The sum of the estimates for their values, each measured as the startup context prints it: the text of a string, any other value as it is stored, counted in characters.                                                                                            |
| `pinned_budget_tokens` | 500, the startup budget of the `memories` section, which the pinned facts lead.                                                                                                                                                                                     |
| `over`                 | True when `guide_tokens` or `pinned_tokens` is more than its budget, and when the pinned facts were not computed.                                                                                                                                                   |
| `unavailable`          | `too_large` when the namespace holds more pinned facts than the section reads: `pinned` and `pinned_tokens` are then 0, not computed, and `over` is true, since that many pins are over their budget. `guide_tokens` is computed. "" when the section was computed. |

The budgets are read from `server/memory/domain/context_layout.py`, and the estimate is the one the startup context uses: 4 characters a token, and at least one token for any text. A request that raises a section's budget with `section_token_budgets` is not what the section measures.

The pinned rows are read in two statements. The first lists each pinned row's id and live version and reads no value. The second reads the value of those rows, by id and version, and returns the length of the text the startup context prints for it. `memory.set` and `memory.pin` store a string as JSON, which writes a character outside ASCII as six bytes or twelve, so the stored length is not that length.

### `pin`

Served facts, `status` `active` or `conflicted`, that are not pinned and that either rule lists: served on at least 3 of the last 7 days, or served to at least 3 readers in them. A pin puts a fact in front of every session of the namespace, so how many readers needed it counts beside how many days one reader asked for it.

1. Side by side:
   - The day rule: the memory ids of `loom.memory_served_daily` with a row on at least 3 of the last 7 days, today among them. The table holds one row for a memory, an agent label and a day. A caller chooses its agent label, so the days are counted and the labels are not: a fact that many agents read on one day was served on one day.
   - The breadth read: one statement over the namespace's memory receipts of the same seven UTC dates ([read receipts](read-receipts.md)). For each key it counts the distinct readers, the distinct pairs of reader and session among the receipts that name a session, and the UTC dates, and returns the keys with at least 3 readers or at least 3 dates, so it also returns the readers of the day rule's facts.
2. The live rows with a served status under the keys the breadth read returned. A receipt names a key, not a row, and a key is held once by each agent, user and session that wrote it: a key one row holds counts for that row, and a key several rows hold counts for none of them.
3. Those of the ids of both rules that are live rows of the namespace, not pinned, with a served status. A proposal that was not accepted, a rejected fact and a deleted fact are not candidates, however often they were read.
4. The days of the facts listed for their readers alone, read by id from `loom.memory_served_daily`.

A reader is the user a read named, else the token's subject, compared in lower case. A service account is a reader, and every end user behind a token that names no user is one reader.

The breadth read counts the receipts of the operations that write a served day (`memory.search`, `memory.ask`, `context.pack`, `memory.stack`, `memory.for_file`, `procedure.match`, `search.query`; `RECALL_OPS`) made by no inspecting client. A lookup by key writes a receipt and is not counted. A receipt does not say whether a read was an evaluation's or a script's (a search sent with `auto_touch: false`, an ask with `reinforce: false`, a benchmark label), so such a read counts as a reader and writes no served day.

Each candidate carries three counts and names no reader and no session:

- `count`: the days of the window the served-read log holds for the fact. It is below 3 for a fact listed for its readers alone, and 0 when every read of it was one the log leaves out.
- `readers` and `sessions`: the counts of the fact's key from the breadth read. `sessions` is 0 when no receipt named a session.
- Both are null, together, when they were not counted: several live rows hold the fact's key, the breadth read did not return the key (the record holds receipts of it on fewer than 3 days from fewer than 3 readers, which happens for a fact of the day rule where receipts were off or lost for part of the window), or the breadth read was not used. Null never means 0.

The list is ordered by days, most first, then by readers, most first with null as 0, then by memory id, and is cut at `limit`.

The section carries `partial`, `{code: "breadth_unread", title: "Facts read by many readers are not listed: the read record could not be counted"}`, when the breadth read was not used. It then lists the facts of the day rule, each with null `readers` and `sessions`. There are four cases:

- Read receipts are off (`LOOM_READ_RECEIPTS_ENABLED`): no statement is sent and the answer is not degraded.
- The breadth statement fails: its row bound, its time bound or any other error. The answer says so in `degraded` (`curator.status: breadth_unread`).
- The statement returns more than 2,000 keys.
- More than 2,000 live rows sit under the keys it returned.

`partial` is null in every other case, and whenever the section is `unavailable`. More than 2,000 ids from the day rule's read still answers `too_large`.

A build one release behind lists the facts of the day rule and sends no `readers`, `sessions` or `partial`, so two calls can differ by the facts listed for their readers alone while both builds serve.

### `unpin`

Pinned facts, read as for the `primer`.

1. Whether any memory of the namespace has a `used` label: one row of `loom.memory_usage_totals` with a `used_count` other than 0. A `used` label is what `run.complete` records for the keys in `memories_used`, and `memory.outcome` for `outcome: "used"` ([recalled is not relied on](../features/runs.md#recalled-is-not-relied-on)). Where there is none the section answers `unavailable: "no_usage_labels"` with no items: nobody labels usage in that namespace, so a pin without a label is not known to be unused.
2. The `used` labels of the pinned ids in the last 30 days, from `loom.memory_usage_events`, retractions subtracted.

The list holds the pins with no label in those 30 days, in key order. Then, while the tokens of the pins left are more than `pinned_budget_tokens`, it holds the least used of them first, until the rest fit. It is cut at `limit`. A namespace with no pinned fact answers an empty list and asks nothing about its labels.

### `stewardship`

The namespace's [items under stewardship](stewardship.md) in counts, and where its [weekly reminder](stewardship.md#reminders) goes.

| Field            | Meaning                                                                                                                                                                                                                                                                                                               |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `by_state`       | Items for each state; a state with no item is left out. Exactly `counts.by_state` of `stewardship.list`.                                                                                                                                                                                                              |
| `nobody_to_act`  | Items that have a state and name nobody who can act: `counts.nobody_to_act` of `stewardship.list`.                                                                                                                                                                                                                    |
| `reminder_inbox` | The task inbox the namespace named for its reminder, "" when it named none.                                                                                                                                                                                                                                           |
| `inbox_ok`       | True when an inbox is named and is still a task inbox the namespace owns, which is what a post checks. False when none is named; `reminder_inbox` tells the two apart.                                                                                                                                                |
| `last_reminder`  | The newest reminder task of the namespace in that inbox, whatever its status: `task_id`, `week`, `status` and `created_at`. Null when no inbox is named or none was posted.                                                                                                                                           |
| `unavailable`    | `too_large` when the namespace holds more rows than one derivation reads: no count is computed, and the three reminder fields are. `unreadable` when a read of the section failed: no field is filled, and the answer says so in `degraded` (`curator.status: stewardship_unread`). "" when the section was computed. |

1. The inbox: one row of `loom.namespaces` by its key.
2. Then, side by side: the derivation `stewardship.list` makes, as of the call; whether the namespace owns the inbox; and the newest reminder, one row of the task list's statement, which names the namespace as well as the inbox. A namespace that named no inbox reads no inbox row and no task, so a reminder left in an inbox the admin cleared is not shown.

The section is in the default set and is read beside the other sections. A failure inside it leaves the other sections served. It holds counts, an inbox name and one task's id, week and status: no key, no account and no content. A scheduled pass does not count it. What else waits for a decision in the namespace, the pending proposals, open reports and pending drafts, is counted in the weekly task and not here.

### `drafts`

The curator's [drafted answers](#drafted-answers) that wait for review, each beside the question it answers and the passage it quotes. The section holds `open`, the drafts that wait in the namespace, `cap`, the 20 at which [the draft step](#the-draft-step) drafts no further answer, `items`, the newest draft first, `unavailable`, and three counts of the drafts decided in the last 30 days.

| Field                                                | Meaning                                                                                                                                                                                                                                                             |
| ---------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `candidate_id`, `memory_key`                         | The candidate and the key its fact would be written under.                                                                                                                                                                                                          |
| `content_sha256`                                     | The hash of the drafted answer the section read: the one `learnings.list` serves for it and `learnings.review` takes as `approved_sha256`. The section does not hold the answer.                                                                                    |
| `question`, `question_state`                         | The question the draft answers and `current`, while `knowledge.gaps.list` still shows it. Otherwise `null` and `expired`: the gap left the latest build, capture is off in the namespace, or the gaps are off. For a report's draft `null` and `current`.           |
| `report_id`                                          | The missing-knowledge report the draft answers, which `knowledge.reports.get` reads; empty for a draft that answers a repeated question. The section serves none of the report's words.                                                                             |
| `source_uri`, `revision`, `run_id`                   | The document the draft cites, the revision the curator read and the pass that drafted it, from the candidate's pointer.                                                                                                                                             |
| `source_actor`, `source_class`, `source_ingested_at` | Who wrote the cited revision, as what class of source, and when. Filled only when the check compared the text of that revision: empty for an `unchecked` draft, and for one whose document holds the same text in a later revision.                                 |
| `evidence`                                           | `verdict` and `reason` of [the citation check](../features/knowledge.md#checking-a-quote) on the draft's quotes, and, when every quote is `found`, `passage`, the text around the quotes, and `quote_spans`, the start and end of each quote in it, in code points. |

The counts are of the candidates of kind `curator_draft` whose decision is at most 30 days old:

| Field           | Counts                                                                                                                                                        |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `accepted_30d`  | The promoted drafts.                                                                                                                                          |
| `rewritten_30d` | The rejected drafts whose `decision_reason` is `rewritten:` and the id of a fact: the rule by which [one decision](#one-decision) reads a draft as rewritten. |
| `rejected_30d`  | Every other rejected draft.                                                                                                                                   |

A rewritten draft whose reason a [redaction](#redaction-and-erasure) blanked names no fact, and counts as rejected. The statement reads the id after `rewritten:` in its hyphenated or its 32-digit form. A reason that holds the id in braces or after `urn:uuid:`, which only a build without the rewrite can store, counts as rejected, while the review reads that draft as rewritten. The counts are computed in every curator mode.

The section makes these reads:

1. One statement that counts the decided drafts. It compares the reason in the statement and returns three numbers: no id, key, text or reason of a decided draft is read into the server.
2. The pending candidates of kind `curator_draft`, 20 at the most, or those of `candidate_ids` among them. A call that names ids also counts the waiting drafts, up to 20.
3. The questions of the drafts' gaps in the latest finished gap build, when the gaps are listed for the namespace.
4. For each draft, the citation check on the tokens its pointer stores, under the caller's token, one draft after the other. A draft whose pointer stores no token makes no check.

**The evidence is computed on the call and never stored.** It states the document as it is at the call and as the caller may read it:

| `verdict`               | `reason`                                    | Meaning                                                                                                                 |
| ----------------------- | ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `found`                 |                                             | Every quote stands in the revision the draft cites. `passage` and `quote_spans` are filled.                             |
| `not_in_cited_revision` |                                             | A quote is not in that revision.                                                                                        |
| `unchecked`             | `superseded`                                | The document's text changed since the draft was written. A newer revision that holds the same text still reads `found`. |
| `unchecked`             | `missing`                                   | The namespace holds no live document at that address, or the draft stores no quote to check.                            |
| `unchecked`             | Another reason of the check, as it gives it | The check could not compare the text, for example a document over the check's size bound (`too_large`).                 |

A draft with several quotes reads the worst of their answers, so one quote that is gone makes the draft `not_in_cited_revision`. The passage is cut from the document's text in the form the check compares, 240 characters around each quote. Excerpts that overlap are joined into one, and excerpts apart are separated by an empty line.

**What the check proves.** A `found` verdict proves that the quoted words stand in the cited revision. It does not prove that the answer follows from them, that the document is right, or that the passage shown is all the document says on the question. The reviewer decides that.

A read of the section that fails answers `unavailable: "unreadable"` with no item, and the answer says so in `degraded` (`curator.status: drafts_unread`). The counts are read first: when a later read fails they are served beside `unreadable`, and when their own read fails each is 0. The other sections are served. A scheduled pass does not compute the section.

## Findings

A finding carries the fact's `memory_id` and `memory_key`, a `code`, the code's `title`, a `count`, a `ref` and the write that applies it in `apply`. A `served_often` finding also carries `readers` and `sessions`, which are null for every other code, and a `problem_reported` finding the newest [`correction`](#flagged) on its report, which is null for every other code. The titles are in `server/memory/domain/curator.py` (`FINDING_TITLES`), so every surface prints the same words.

| Code               | Title                                                                                                                      | Section   | `count`                                      | `ref`                                                                  |
| ------------------ | -------------------------------------------------------------------------------------------------------------------------- | --------- | -------------------------------------------- | ---------------------------------------------------------------------- |
| `problem_reported` | Reported incorrect or outdated                                                                                             | `flagged` | Its open `incorrect` and `outdated` reports. | The id of the newest of them.                                          |
| `harm_reported`    | Reported harmful                                                                                                           | `flagged` | The harm reports left after retractions.     |                                                                        |
| `graded_fails`     | Relied on by runs graded fail                                                                                              | `flagged` | The runs graded `fail` that named the key.   |                                                                        |
| `stale_link`       | Linked code changed                                                                                                        | `stale`   | 0                                            | The linked file, then `::` and the definition when the link names one. |
| `source_changed`   | Source document changed                                                                                                    | `stale`   | 0                                            | For a cited document, `document:` and its address.                     |
| `source_gone`      | Source document gone                                                                                                       | `stale`   | 0                                            | `document:` and the document's address.                                |
| `served_often`     | Served on 3 or more of the last 7 days, or to 3 or more readers in them; a pin stamps the fact with the person who pins it | `pin`     | The days of the last 7 it was served on.     |                                                                        |
| `unused_pin`       | Pinned, with no use labelled in 30 days                                                                                    | `unpin`   | 0                                            |                                                                        |
| `over_budget_pin`  | Among the least used pins while the pinned facts are over budget                                                           | `unpin`   | Its `used` labels of the last 30 days.       |                                                                        |

A fact can be listed under more than one code.

## The write a finding names

`apply` has the shape `namespace.tune` gives its drafts. Its `required_role` is the role the named operation declares, read from the operation registry.

| Finding            | `op`                  | `args`                                                                                                                   | `args_complete`                              | `guard`                                                                                          |
| ------------------ | --------------------- | ------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| `flagged`, `stale` | `memory.update_by_id` | `org`, the fact's `memory_id`, and `if_match_sha256`, the content hash the report read for it.                           | `false`: the person adds the new `value`.    | The write is refused with 409 `PRECONDITION_FAILED` when the fact changed after the report.      |
| `pin`              | `memory.pin`          | `org`, `namespace`, the `agent`, `user_id` and `session_id` that hold the fact, its `memory_key`, and `if_match_sha256`. | `false`: the person adds the fact's `value`. | The same refusal.                                                                                |
| `unpin`            | `memory.unpin`        | `org`, `namespace`, the `agent`, `user_id` and `session_id` that hold the fact, and its `memory_key`.                    | `true`                                       | None: an unpin changes no content, and answers `not_pinned` for a fact that is no longer pinned. |

`memory.pin` writes a whole new version of the fact, as `memory.set` does, and takes the key and the identity that holds it, not an id. The person reads the fact (`memory.get_by_id` with the finding's `memory_id`) and sends its `value` back with the named arguments, and with the tags and the other fields the fact should keep. The new version carries the person who pins as its `actor`, which the finding's title says. `memory.unpin` needs the admin role.

The hash is the `content_sha256` that `memory.get` serves for the fact, which is the one `memory.update_by_id` and `memory.pin` compare. The stored `content_sha256` column can differ from it: a read serves an object without its null fields, and hashes what it serves. After the sections are read, one read fetches the live revision and this hash of every fact the lists show. It is the read that [`namespace.audit`](../features/namespaces-and-sharing.md#reading-a-namespaces-health) cites its rows with.

That read cites no hash for a high-sensitivity fact, for a value larger than `LOOM_NAMESPACE_REPORT_HASH_MAX_BYTES` (0 cites none), or for a fact revised while it ran. Such a fact is listed with `apply: null` under a `flagged`, `stale` or `pin` finding: an empty `if_match_sha256` is no precondition, so the write it would name could overwrite a change made since the report. An `unpin` finding compares no hash and always names its write.

A fact that is no longer live when its revision is read is left out, so a list can hold fewer than `limit` findings while a fact is being deleted. Under the [Postgres memory authority](storage-authority.md) a fact is listed only while the ClickHouse row the report read is the live head of its key there. The report's reads start once ClickHouse holds every revision the namespace committed, at the barrier a search waits at: past that wait the call answers 503 `PROJECTION_BEHIND`, and 503 `POSTGRES_UNAVAILABLE` when Postgres does not answer.

## The dashboard tab

The **Review queue**'s **Curator** tab calls the operation once each time it opens, with no `sections` and a `limit` of 50, the most the operation takes. It draws the **Scheduled pass** card when the answer holds a `state`, then one card per section the answer holds, in this order:

| Section       | Card                    | What the card shows                                                                                                                                                                                 |
| ------------- | ----------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `proposals`   | **Proposals**           | `pending`, `oldest_days`, `filed_7d` and `decided_7d`, a line with what was accepted and rejected over 7 and 30 days, and a link to the queue's **Proposals** tab.                                  |
| `drafts`      | **Drafted answers**     | `open` against `cap`, a link for each draft that opens its review in the queue's **Learnings** tab, and a line with the drafts decided in 30 days.                                                  |
| `stewardship` | **Stewardship**         | A figure for each state of `by_state` that holds an item and for `nobody_to_act`, the reminder's inbox, the newest reminder with a link to its task, and a link to the queue's **Stewardship** tab. |
| `flagged`     | **Needs a second look** | Its findings, the reported documents and a line with the open reports of each kind.                                                                                                                 |
| `stale`       | **Out of date**         | Its findings.                                                                                                                                                                                       |
| `primer`      | **Startup budget**      | The guide's tokens and the pinned facts' tokens, each as a meter against its budget, and whether `over` is set.                                                                                     |
| `pin`         | **Worth pinning**       | Its findings.                                                                                                                                                                                       |
| `unpin`       | **Pins to remove**      | Its findings.                                                                                                                                                                                       |

A finding is one row: the fact's `memory_key`, the `title` the server sent with its `ref`, and its `count`. A row of **Worth pinning** adds a line under the title, "Served on 5 of 7 days to 4 readers in 9 sessions": it leaves the sessions out when `sessions` is 0 and says the days alone when `readers` is null or absent, and the Count column keeps the days. When the section carries `partial`, the card shows its title as a line above the table. The key opens the fact in the memory drawer, where a person edits, pins or unpins it. The tab changes no memory and shows no `apply`: the write a finding names stays on the API and the command line.

Two cards carry the action **Start a skill draft**, which opens the skill editor on a [draft built from memories](../features/skills.md#start-a-draft-from-memories). **Startup budget** starts from the namespace's pinned memories: one `memory.list` call for the pinned rows of every agent, user and session, 200 at most and newest first, that asks for each row's key, version, writer and sensitivity and for no value. The tab takes the rows last written first, so of two pinned rows of a key it keeps the one the server copies. A list row carries no id, so the tab then reads each row it keeps with `memory.get` under the agent, user and session that hold it, one after another, for its `memory_id`. **Pins to remove** starts from the facts the card lists, once each: a finding names its fact by id and key only, so the tab reads each by `memory_id` (`memory.get_by_id` with `omit_high_value`), one after another, for the user that holds it and its sensitivity. A read that fails, or that answers no row of the namespace or of that writer, stops the start and names the key on the card. Either start leaves out a row filed under a user, a row labelled `high`, a second row of a key it already uses and every row past 50, then sends the keys it kept to `skill.check` as `from_memories`: the server reads those memories and writes the text, and the tab opens the editor on the answer with one evidence entry a memory. The server reads a key's newest row, whoever wrote it: when the answer's evidence names another row than the one the tab read, no editor opens and the card says that the key is held by more than one writer. The only write is the editor's `skill.save`. The other cards carry no such action. A card with nothing pinned, or with nothing listed, keeps the action in view with the reason.

A key can be held by more than one agent, user or session, and the drawer reads and writes the row of one of them. The tab therefore reads the fact by the finding's `memory_id` (`memory.get_by_id` with `omit_high_value`, so no high-sensitivity value is read) and opens the drawer on the agent, user and session that hold it. Under each key of **Needs a second look**, **Served revisions** opens the same fact that way with the drawer's [Served revisions](../features/dashboard.md#served-revisions) section unfolded. The read by id answers no row for a deleted fact, and also for a live one whose id the caller can read in more than one namespace: a namespace restored from a snapshot keeps the memory ids ([storage authority](storage-authority.md)). The tab cannot tell the two apart, so when the id reads no row, or a row of another namespace, the finding's row says "This fact can't be opened from here. It may have been deleted; if not, open it by its key in Memories." and no drawer opens. A read that fails says why on the same row, with the request id and whether to try again.

The **Scheduled pass** card says [whether the pass runs](#whether-the-pass-runs): a badge and one sentence for the `state`, with the time `next_due_at` names where a pass is due, then the newest pass, when it started and how it ended in words for its `outcome`. A due time that is not ahead reads **now**: the first pass of a `waiting` namespace is due at the time of the call, and only `overdue` says how long ago a pass was due. One link, **Pass history**, opens the Runs page on the curator's runs (`/runs?agent=loom-curator`), where the newest pass is the first row. A `state` or an `outcome` the tab has no words for draws no sentence of another state's: the card keeps the last pass and the link, and shows the outcome's code.

Under the state the card lists each entry of [`setup`](#what-the-curator-needs) that is not met and that the namespace's mode needs, with what it is needed for (a pass, model opinions or a draftable question) and who can change it. For a newest pass that ran in `assist` mode it adds one line: how the model step ended, in words for its `model` code, the calls it made and what they cost, then what the curator spent over the current hour and the 24 before it against its share of the cap, from the [`budget`](#budget) section. For a newest pass whose `corrections` holds an entry it adds the line "Corrections:" with each entry's title and count, in the order served.

- A card draws the first 10 findings of its list. With more it says "Showing 10 of 37." beside **Show the other 27**, which draws the rest. The answer carries no total, so a list as long as the `limit` reads "Showing 10 of at least 50." and, with every row drawn, "Showing the first 50. Settle these to list the rest."
- A section with `unavailable` shows the reason in words: `too_large` reads "Too many rows to list here" and `no_usage_labels` reads "No usage labels in this namespace yet". For `primer` the guide's meter stays and "Too many pinned facts to measure" takes the place of the pinned facts' meter, which lists no row.
- A section with no finding says "Nothing to do". **Needs a second look** says it only when its reports were read and none is open.
- The Count of a `problem_reported` finding is a link to the queue's **Reports** tab: to the report itself when the fact has one open report (`/admin/review_queue?tab=reports&report=<ref>`), and to the tab filtered to the fact's key when it has several (`tab=reports&key=<memory_key>`). A plain click moves there and a modified click opens the address in a new tab.
- Under the title of a `problem_reported` finding, **Needs a second look** says where the newest correction on its report stands, in the words of [where a correction shows](#where-a-correction-shows), with the link **Open the correction** to the queue's **Corrections** tab (`/admin/review_queue?tab=corrections&correction=<correction_id>`). A finding with a null or absent `correction` adds no line, so the tab works against a server on a build without the field. With `corrections_unavailable` one line under the table reads "The prepared corrections could not be read, so the rows show none."
- Under its findings **Needs a second look** draws a **Reported documents** table when `reports.documents` holds one: the document's address, which opens it on the Knowledge page, and its count, a link by the same rule with the address as the key. A document's row has no other control. A table that holds 50 documents says "The first 50 documents are listed." under it: `not_listed` does not count a document that `limit` cut.
- Under the tables one line says the open reports: "Open reports: 2 incorrect, 1 outdated, 4 missing knowledge.", when the oldest was filed, a link that opens the **Reports** tab, and how many reported items are not listed when `not_listed` is above 0. With `reports.unavailable` `too_large` the line starts "Too many reported items to list here." and keeps the counts. With `unreadable` it reads "The open reports could not be read." with the link and no number, and a code the tab has no words for reads "The open reports are not available." A section that is itself `unavailable` shows its reason and still draws the line. An answer without `reports` draws no line and no table, so the tab works against a server on a build without them.
- The **Stewardship** card labels each state as the Stewardship tab does and draws no figure for a state with no item; with none at all it says "Nothing under stewardship needs attention." Under the figures it says where the [weekly reminder](stewardship.md#reminders) goes: "Reminders: inbox" and the name, "Reminders: off" when no inbox is named, or that reminders are not posted when `inbox_ok` is false for a named inbox. A `last_reminder` adds its week, its status in the Tasks page's words, when it was posted and, unless `inbox_ok` is false, a link that opens the task on the Tasks page, which lists only the namespace's own inboxes. With `unavailable` `too_large` the card says the counts are not available and still says where the reminder goes; with `unreadable` no field is filled, so the card says the section could not be read and says nothing of the inbox.
- Under its figures the **Proposals** card says "Last 7 days: 2 accepted, 3 rejected. Last 30 days: 8 accepted, 30 rejected." When a row holds a stored opinion, or `overridden_30d` is above 0, the line goes on "People decided against the model's opinion 1 time." When `overridden_since` is less than 30 days ago it ends "since Feb 2, as far back as the stored opinions reach." in place of the full stop. With `overridden_unavailable` `too_large` it says instead "Decisions against the model's opinion are not counted: there are too many to read.", and for a code the tab has no words for "Decisions against the model's opinion are not available." An answer without `accepted_30d` draws no line.
- Under its drafts the **Drafted answers** card says "Last 30 days: 1 accepted, 1 rejected, 1 rewritten." An answer without `accepted_30d` draws no line, and neither does a section that is `unavailable` with three counts of 0, which a failed read of the counts also sends.
- The **Drafted answers** card with no draft says "No drafts waiting", and with `unavailable` that the drafted answers could not be read. A draft's link names its key and opens `/admin/review_queue?tab=learnings&candidate=<candidate_id>`, where [the review](#the-review-in-the-dashboard) is drawn. In a namespace in `assist` mode whose answer says `mirrored_source`, the card ends with the answer's `mirrored_source_note` and, when the newest pass counted questions as `older_misses`, "Waiting for 2 questions recorded before this rule to expire." ([questions in a mirrored namespace](#questions-in-a-mirrored-namespace)).
- A section the answer does not hold draws no card, so the tab works against a server on a build without that section ([rolling upgrades](rolling-upgrades.md#the-rules), rule 82).
- An answer without `state` draws no **Scheduled pass** card, so the tab works against a server on a build without it.
- A caller below admin sees the tab and the role the report needs, and the tab does not call the operation. The role check is the server's; the tab's own check only avoids a refused call. Above the role line the tab shows the namespace's newest pass, when it started and how it ended, from one `run.list` call for the newest run of the agent `loom-curator`: a pass's row is a run every viewer of the namespace may list. A row whose id is not a pass's is not shown, and a read that fails leaves the role line alone.
- Against a server that does not serve the operation the tab shows one line, "The curator's findings are not available on this deployment yet.", with no retry. Any other failure shows the queue's error state with a retry.

## Bounds

| Read                          | Bound                                                                                                                                                                                                                                                       |
| ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Harm reports, failed-run keys | 2,000 each (`SCAN_CAP` in `server/memory/store/curator.py`). The statement asks for one row more.                                                                                                                                                           |
| Rows under the failed keys    | 2,000. A key is held once by each agent, user and session that wrote it.                                                                                                                                                                                    |
| Statuses of the harmed ids    | The ids the harm-report read returned.                                                                                                                                                                                                                      |
| Open reports                  | Two statements over the namespace's range of `loom.knowledge_reports`, closed reports included: the counts by kind, and 2,000 reported rows and documents (`SCAN_CAP`), for which the statement asks for one row more.                                      |
| Rows a report names           | The reported memory rows that read returned, at most 2,000, each by its agent, user, session and key: a range of the table's sort key for each. No value is read.                                                                                           |
| Reported documents held       | The reported addresses that read returned, a slice at a time, against the namespace's documents.                                                                                                                                                            |
| Stale links, tagged rows      | `limit` rows each.                                                                                                                                                                                                                                          |
| Pinned rows                   | 2,000, read once for the `primer` and the `unpin` sections. The statement asks for one row more.                                                                                                                                                            |
| Lengths of the pinned values  | The pinned rows that read returned, each by its id and version; none when it returned more than 2,000.                                                                                                                                                      |
| The guide                     | Its current revision, one row.                                                                                                                                                                                                                              |
| Ids served on 3 days or more  | 2,000, from the rows of the last 7 days. The statement asks for one row more.                                                                                                                                                                               |
| Readers of the served keys    | The namespace's memory receipts in the monthly partitions of the 7-day window, at most two: 4,000,000 rows and 1 second (`BREADTH_MAX_ROWS`, `BREADTH_MAX_SECONDS` in `server/memory/store/receipt_reads.py`). It returns 2,000 keys and asks for one more. |
| Rows under those keys         | 2,000. The statement asks for one row more.                                                                                                                                                                                                                 |
| Which of them are not pinned  | The ids the served-days read returned and the rows read by at least 3 readers.                                                                                                                                                                              |
| Days of the facts read widely | The candidates the served-days read did not return, at most 2,000: a range of the table's sort key for each id.                                                                                                                                             |
| Whether usage is labelled     | One row of `loom.memory_usage_totals`, which holds one row a memory.                                                                                                                                                                                        |
| `used` labels of the pins     | The pinned ids, and the events of the last 30 days: a range of the table's sort key for each id.                                                                                                                                                            |
| Revisions and hashed values   | The facts the lists show, `limit` a list, each value at most `LOOM_NAMESPACE_REPORT_HASH_MAX_BYTES`.                                                                                                                                                        |
| Corrections on the reports    | One statement over the namespace's range of `loom.corrections` for the reports of the reported facts listed, at most `limit` ids: one row a report, with no JSON column.                                                                                    |
| Proposals with an opinion     | `LOOM_MEMORY_PROPOSALS_SCAN_CAP` ids, keys and hashes, no value. The statement asks for one row more.                                                                                                                                                       |
| Stored opinions               | The namespace's last 100 pass rows and its last 100 request rows, each under 6,000 characters of metadata: about 600 KB a range at the largest. One read a call, in every curator mode when the `proposals` section is asked for.                           |
| Decisions of 30 days          | The namespace's `memory.proposal_accept` and `memory.proposal_reject` rows of 30 days in `loom.audit_log`: two ranges of its sort key, counted in one statement.                                                                                            |
| Decisions by people           | 5,000 rows (`OVERRIDE_DECISION_ROWS`) for at most 4,000 proposal ids, one slice of ids after the other. The read asks for one row more, and runs only when a row stores a `fits` or `does_not_fit` opinion.                                                 |
| The newest request            | One row of the request range, read when the `opinions` section is asked for.                                                                                                                                                                                |
| The prerequisites             | One read each: the registry row, the classification, the schema versions of the live replicas, the org's model switch, the guide's current revision, and the namespace's cap and 24-hour spend.                                                             |
| The whole call                | A p99 budget of 1,500 ms (`OP_BUDGETS_P99_MS` in `server/settings/catalog.py`).                                                                                                                                                                             |
| Drafted answers               | 20 candidates, the questions of their gaps, and one citation check per draft, each inside [the check's own bounds](../features/knowledge.md#checking-a-quote), one after the other on one connection.                                                       |
| Decided drafts                | One statement over the namespace's range of `loom.learnings_queue`, candidates of every kind included, run before the drafts are listed.                                                                                                                    |
| Calls at once                 | Two in a process (`CALLS_AT_ONCE`); a call past them waits its turn. One call holds 27 ClickHouse connections at its widest, so two hold 54 of the default pool of 64 (`LOOM_CH_POOL_MAXSIZE`).                                                             |
| Facts that cite a document    | `SCAN_CAP` rows without a value, the addresses and hashes their stored references name (each stored value at most 16 KiB) and the heads of the distinct addresses. The statement asks for one row more.                                                     |

A `flagged`, `pin` or `unpin` section with a read over its bound answers `unavailable: "too_large"` with no items, because a cut list would read as the whole one, and so does the `primer`, whose pinned tokens would be those of a part. The other sections still answer. With more decisions by people than their bound, the `proposals` section says `overridden_unavailable: "too_large"` with a count of 0 and no `overridden_since`, and keeps its other counts. The open reports of the `flagged` section are bounded apart from its other reads: with more reported rows and documents than their bound, [`reports.unavailable`](#flagged) is `too_large`, no reported fact is listed, and the section keeps its harm reports and failed runs. The `stale` section over the bound of its citing facts keeps its other findings and says [`citing_unavailable: "too_large"`](#a-cited-document). The breadth read of the `pin` section is the exception: over its bound the section lists the facts of the day rule, which are known, and says in `partial` that the others are missing.

`loom.memory_usage_events` keeps its events for `LOOM_RETENTION_MEMORY_USAGE_EVENTS_DAYS`, forever by default and never less than 31 days, so the 30-day read stays inside it; every reader that sums credits counts by its window ([the usage ledger](../features/memory/retention-and-erasure.md#the-usage-ledger)). No statement here reads it without the ids and the 30-day bound, and the question whether anybody labels usage is asked of the totals.

A failed statement fails the call, which gives its turn back while the statements read beside the failed one still run: the 54 connections are those of two calls that are computing. A failed breadth read fails neither the call nor a scheduled pass, and neither does a failed read of the facts that cite a document or of the open reports. A failed read of the corrections on the listed reports does not fail the call, and no pass makes that read. A repository whose grant could not be read is left out of the stale links, and the answer says so in `degraded` (`identity: code_links_unverified`).

## Limits

- Harm reports and failed runs are counted over the namespace's whole history. A fact keeps its id through a revision, so a revised fact stays listed, with the hash of its current content in `apply`, until its reports are retracted or it is deleted.
- `graded_fails` matches by key: a run records the keys it relied on, so every identity of the namespace that holds the key is listed.
- A namespace that has passed a bound of the `flagged` section keeps answering `too_large` for it: the counts never age out.
- With `limit` or more harm reports, the `flagged` list holds no failed run, and with `limit` or more reported facts it holds neither. Ask again with a larger `limit`, up to 50.
- A reported fact is listed while a report on it is open: `open`, `taken` or `needs_evidence`. Resolving or dismissing the report takes the fact off the list, and reopening it puts it back. Nothing else does: a revision of the fact keeps it listed.
- The two report reads cover every report the namespace holds, closed ones included, so their cost follows the namespace's reports and not the open ones.
- `not_listed` is a number with no cause: it does not say which of its items is a mirrored copy, an address with no document or a row that is not accepted. The **Reports** tab lists every open report.
- A reported document is listed by the address the report stored. A copy of an assigned source nobody verified within the bound is counted in `not_listed`.
- A stale link into a repository the caller may not read is not listed.
- A served day is a UTC date on which an agent's recall (a search, a context pack, an answer) returned the fact. A lookup by key and a read by the dashboard write none.
- A reader is a user id or a token subject as the client sent it: one person under two tokens is two readers, and every end user behind a token that names no user is one. A fact one agent recalls every day is still a candidate, and so is a fact the startup context shows for being recent.
- Evaluation and script reads count as readers and not as days: a receipt does not tell them from an agent's read.
- A key that several agents, users or sessions hold is never listed for its readers, and a fact of the day rule under such a key shows no reader count.
- `pinned_tokens` counts the text of each value. The label the startup context prints before each fact and its escaping of `<` and `>` are not counted.
- A pin rewritten between the two statements that read the pinned rows can have no row left at the version listed. It is then left out of `pinned`, `pinned_tokens` and the `unpin` list of that call.
- The `primer` and the pin lists count every identity of the namespace, whichever of them one session's startup context reads. A pinned fact the startup context leaves out, such as a high-sensitivity one, still counts in `pinned` and `pinned_tokens`.
- A pin with a `used` label older than 30 days and a pin that was never labelled are listed alike.
- The decision counts are counts of audit rows. A proposal rejected, proposed again and rejected again is two decisions, and the audit log is the only record: a decision whose audit write failed is in no count.
- An opinion the model gave under an earlier revision of the guide still counts for `overridden_30d`.
- The stored opinions reach back only as far as `overridden_since`. A namespace with more than 100 passes or more than 100 requests in 30 days has a count that covers less than 30 days, and the answer says from when. A decision since then against an opinion in an older row that was not read is not counted. Where one range was read further back than the other, a decision can be compared with an opinion in the first while a newer opinion on the same content is in a row of the second that was not read.
- An opinion counts as stored when its pass or its request started. A decision made while that pass was still asking the model is compared with the opinion the pass stored after it.
- A namespace erasure deletes the pass rows and the request rows, so an erased namespace counts no decision against an opinion.
- The count of decided drafts reads the namespace's candidates of every kind to find its drafts, so its cost follows the candidates the namespace holds.
- The `unpin` rule reads labels and not the age of a pin. A pin younger than 30 days with no `used` label is listed like an old one, a fact pinned from a `pin` finding included: a `pin` candidate is chosen by its served days or its readers, so it can be listed under `unpin` at the next call after it is pinned.

## The namespace's mode

A namespace's registry row holds `curator_mode`: whether a scheduled curator pass may read the namespace. It is the namespace's choice, made by one of its admins, and it is `off` on every namespace until an admin sets it.

| Mode       | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `off`      | No pass reads the namespace. A row that never set a mode stores an empty string, which reads as `off`.                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `findings` | A pass may compute what `curator.status` reports for the namespace. It calls no model and changes no fact.                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `assist`   | A pass does the same, then asks a model whether each pending proposal fits the namespace's guide ([the model step](#the-model-step)), and drafts an answer to a question people keep asking, or to an open missing-knowledge report, from a shared document that answers it, as a candidate an administrator reviews ([the draft step](#the-draft-step)), and prepares a correction plan for a reported fact that a shared document contradicts, for a person to accept or reject ([prepared corrections](#prepared-corrections)). It changes no fact. |

In `assist` mode the curator sends content of this namespace to the deployment's model provider:

- the namespace's guide;
- the text of each pending proposal of its shared scope that is not marked `high`, cut to 2,000 characters;
- the questions people keep asking that no search answered;
- the text of open missing-knowledge reports, cut to 600 characters;
- the passages of its shared documents that answer them;
- each reported fact of its shared scope that is not marked `high`, with the words of the report about it and the passages of its shared documents on the subject.

A pass in this mode also sends the deployment's embedder the text of each repeated question and of each report it searches the namespace's shared documents with ([the question walk](#the-question-walk)), and the text of each answer it drafted, which a dry run of `memory.set` compares with the namespace's facts ([the draft step](#the-draft-step)). The gap build sent the embedder the question's text when it grouped the question.

A report's text is sent from the first pass of a namespace in `assist` that finds the report open. An admin who wants none sent sets the namespace to `findings`, under which no pass reads a report's text.

A reported fact and the words of the report about it are sent the same way, to the embedder with the search of [a prepared correction](#prepared-corrections) and to the model with its one call, from the first pass of a namespace in `assist` that finds the report open. The embedder is also sent the text of each correction a pass prepared, which a dry run of the write compares with the namespace's facts. Under `findings` no pass sends either.

The mode is the namespace's side of the choice. A pass also needs the deployment's own switch, `LOOM_CURATOR_ENABLED`, which only the operator sets and which is off by default. With both, [the scheduled pass](#the-scheduled-pass) reads the namespace. [What the curator needs](#what-the-curator-needs) lists every prerequisite and who changes it.

| Surface      | How                                                                                                                                                                                                                                                                                                 |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| HTTP, MCP    | `namespace.register` with `curator_mode`. A call that omits the field keeps the stored mode.                                                                                                                                                                                                        |
| SDKs         | Read the row with `namespace.get`, then call `namespace.register` with its `owner_email`, its `tags` and the new mode.                                                                                                                                                                              |
| Command line | `loom curator mode --namespace <namespace> off\|findings\|assist` prints that row and sends it with `--apply`.                                                                                                                                                                                      |
| Dashboard    | **Settings** on the namespace, **Curator**: **Off**, **Findings only, no model** or **Findings, opinions and drafts, uses a model**. A pick of the first two is saved at once. A pick of the third opens a note, and **Save** on the note sends the mode. No other save in the dialog sends a mode. |

The note of the third option says, before anything is saved:

- what is sent: the sentence and the list above, that the model's answer accepts and rejects nothing, and that an answer it drafts waits in the review queue until an admin accepts it;
- the amount the curator's share of the namespace's daily cost cap allows in 24 hours, or that the namespace has no cap;
- each [prerequisite](#what-the-curator-needs) that is not met, except the mode itself, with what it is needed for and who can change it.

The amount and the entries come from one `curator.status` call with `sections: ["budget"]`. **Save** waits for its answer and is allowed with entries unmet: the mode is the admin's part, and the rest may be another person's. When the call fails the note says the needs could not be read, and **Save** still sends the mode. A stored `assist` keeps the note, with nothing to save. A caller below the admin role sees what is sent, and the dialog makes no call for them.

`namespace.register` takes the mode under the rule it applies to every setting: the caller is an admin of the namespace, and a restricted namespace needs a direct grant as well. It refuses:

- a mode other than `off` on a person's own namespace, with 422 `PERSONAL_NAMESPACE`. The rule is the one a [document source](document-sources.md) is refused by: a name of a personal form, or a namespace claimed at signup, whose row names the namespace itself as its owner;
- a mode other than `off` on a namespace whose `kind` is not `memory`, with 422 `VALIDATION_FAILED`;
- a value outside the set, with 422.

The refusal judges the row the call writes, with no further read. A first row that names the namespace as its owner is refused the mode, and so is a soft-deleted row claimed at signup, which a restore reactivates with the mode it holds. A call that omits the mode keeps the stored one, so it is refused when it would leave that mode on a namespace that takes none: a call that changes the `kind`, or one that names the namespace as its owner. Send `curator_mode: "off"` with such a call.

`off` is accepted on every namespace. `namespace.get` and `namespace.list` return the stored word. A word this build does not accept on a write, stored by a newer build, is served as it is and kept by a register that omits the field.

`namespace.register` writes the whole row, so of two admins who save at the same moment one change is kept. During a rolling upgrade a register served by the previous build returns the mode to `off` ([rolling upgrades](rolling-upgrades.md#the-rules), rule 80).

## The scheduled pass

The worker `curator` runs a pass over each namespace whose mode is not `off`, once every `LOOM_CURATOR_CADENCE_SECONDS` (a day by default, an hour at the least; a runtime override reaches the next tick). A pass counts what `curator.status` reports for the namespace and writes one row of the [run ledger](../features/runs.md#curator-passes) that says when it ran, how it ended and what it counted. It changes no fact and stores no finding: the report is still computed when someone asks for it. It also runs the namespace's usage report, its integrity report, its worklist and its document check and stores how many each rule counted, one row a namespace and day ([the finding counts](#the-finding-counts)): counts of findings, and still no finding. In `findings` mode it calls no model. In `assist` mode it then runs [the model step](#the-model-step), and its row also holds the model's opinions. It then decides which of the questions people keep asking, and of the namespace's open missing-knowledge reports, a shared document could answer ([the question walk](#the-question-walk)), and its row holds a count for each code. It then drafts an answer to the questions the walk left `draftable` ([the draft step](#the-draft-step)): each is a review candidate that only the namespace's administrators read, and no fact.

The worker is off until the operator sets `LOOM_CURATOR_ENABLED`. A stored mode this build does not know, which a later build wrote, runs the same pass as `findings`.

### A tick

The worker ticks every 300 s. A tick:

1. Does nothing until every live replica has the migration that adds the mode ([rolling upgrades](rolling-upgrades.md#the-rules), rule 83).
2. Reads the namespaces that are active, of kind `memory` and hold a mode other than `off`, in one statement. A deployment where none does stops here.
3. Serves the [requests for opinions](#a-request-for-opinions) that wait in those namespaces, one a namespace, the namespace whose oldest open request was filed first going first.
4. Reads the newest pass of each from the run ledger. A namespace is due when it has no pass, when its newest pass started more than the cadence ago, or when that pass is [abandoned](#an-abandoned-pass). A namespace whose mode is `assist` is also due when its newest pass is closed and ran in another mode: the mode was set since, and the namespace gets its first [model step](#the-model-step) at the next tick. A pass that ran as `assist` records that mode however it ended, so the rule runs one pass.
5. Reads, when a namespace is due, whether every live replica has the migration that adds `loom.namespace_finding_counts`. On a fleet below it the passes of the tick run and store no finding counts.
6. Runs the due namespaces one after another, the longest without a pass first. A namespace with no pass in the last two cadences sorts with those that never had one.

What is due is read from the ledger and the registry, so a restarted worker and a second replica need no state of their own.

### A pass

For each due namespace the tick:

1. Reads the namespace's classification. A namespace whose classification cannot be read is skipped, and so is a restricted one while `LOOM_RESTRICTED_SERVE` is false. Neither gets a row.
2. Takes the lease `curator:<org>:<namespace>` for 120 s, renewed while the pass runs. A lease another replica holds skips the namespace.
3. Reads the mode again and the namespace's newest pass, of any age, under the lease, as of every write that landed. A namespace whose mode changed, or whose newest pass is no longer the one the tick selected it by, is skipped: another replica ran its pass, or an admin turned it off.
4. Writes one `namespace.restricted_access` audit row when the namespace is restricted, under the actor `worker:curator`, before it counts a section. A row that cannot be written stops the pass.
5. Writes the pass row as `active`.
6. Counts the sections in five steps: `proposals`, `flagged`, `stale`, `pin`, then `primer` and `unpin` together, which share one read of the pinned facts. Each calls the function `curator.status` computes that section with, at 20 findings a section.
7. When every section was counted, the fleet has the table of [the finding counts](#the-finding-counts) and the pass is less than 30 s old, reads the mode again, runs the namespace's four reports and reads the mode once more: a mode set to `off` before the reports or while they ran ends the pass as `mode_changed`.
8. In `assist` mode, and when every section was counted, runs [the model step](#the-model-step).
9. In `assist` mode, and when the model step left the outcome `ok`, runs [the question walk](#the-question-walk).
10. In `assist` mode, and when the walk left the outcome `ok`, runs [the draft step](#the-draft-step).
11. In `assist` mode, and when the outcome is still `ok`, runs the correction step ([prepared corrections](#prepared-corrections)).
12. Reads the erasure ledger. An erasure of the namespace that was open during the pass, or a ledger that cannot be read, closes the pass with no count, no finding counts, no opinion, no `unanswered` entry, no question and no count of the correction step.
13. Stores the finding counts, when the fleet has their table and the outcome is `ok` or `time_bound`.
14. Writes the row again as `completed` or `failed`, with the outcome.

| `outcome`      | `status`    | When                                                                                                                                                                                                                                                     |
| -------------- | ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ok`           | `completed` | Every section was counted. A namespace with nothing to find has every count at 0. The finding counts are stored.                                                                                                                                         |
| `time_bound`   | `completed` | The pass reached 120 s. The row holds the sections counted and the questions decided until then. The finding counts are stored, with each report the pass did not run skipped.                                                                           |
| `mode_changed` | `completed` | The mode was set to `off` during the pass, which is read before each step, or was no longer `assist` before a model call, a question of the walk or a call of the draft step. Later steps, calls and questions do not run. No finding counts are stored. |
| `erasure`      | `completed` | An erasure reached the namespace during the pass. The row holds no count, and no finding counts are stored.                                                                                                                                              |
| `error`        | `failed`    | A read failed. The row holds no count, no finding counts are stored, and the worker notes a failed leg.                                                                                                                                                  |
| `abandoned`    | `failed`    | The pass never closed its row, and a later tick closed it with `findings_stored` false. A pass that died between its insert and the close of its row has stored its finding counts.                                                                      |

A pass that ends `error` is the namespace's pass of that cadence: the next one runs a cadence later.

### The finding counts

`namespace.audit`, `namespace.validate`, `namespace.worklist` and the document check of `knowledge.inspect` say what is wrong in a namespace when someone asks. A pass runs the four and keeps how many each rule counted, so that one day's answer can be compared with another's. It keeps the counts in `loom.namespace_finding_counts`, one row a namespace and UTC day.

The reports run in process, side by side, each with 10 s and each inside its own read barrier:

- the usage report, as `namespace.audit` computes it at its default inputs;
- the integrity report, as `namespace.validate` computes it at its default inputs, over the whole namespace;
- the worklist, as `namespace.worklist` reads it for an admin at its default window, with every kind counted and no row listed;
- the document check, as `knowledge.inspect` runs its eight codes at the default size budgets, with the near-duplicate rule's bound of `finding: near_duplicate_sections` and no place listed. A pass runs only on a shared memory namespace, so these counts never cover repository documents, collections or knowledge namespaces.

No transport runs, so a report writes no usage row, no audit row and no read receipt. A pass has no caller, so each report reads the whole namespace. A report that raises or runs out of its time is skipped by its name, the others are kept, and the worker notes a failed leg. Under the Postgres memory authority a worklist that cannot be read at the authority's barrier is skipped the same way, and the two reports name the projection among the rules they skipped.

The row holds, for a key `<source>.<code>` whose source is `audit`, `validate`, `worklist` or `knowledge`:

| Column          | Value                                                                                                                                                                                         |
| --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `counts`        | The count of every finding code and check that ran, 0 for a clean one, and the total of every worklist kind that was counted. A kind whose read stopped at a scan cap stores its floor.       |
| `severity`      | The severity the report gave each `audit`, `validate` and `knowledge` key. A worklist kind has none.                                                                                          |
| `rule_versions` | The version of the rule behind each key of `counts`.                                                                                                                                          |
| `rules_run`     | Every rule a report ran, and every worklist kind that was counted.                                                                                                                            |
| `rules_skipped` | Every rule a report skipped, every worklist kind whose read failed, and the bare source name of a report that did not answer. A skipped rule has no key in `counts`: it is never stored as 0. |
| `complete`      | 1 when `rules_skipped` is empty.                                                                                                                                                              |
| `day`           | The UTC date the pass started.                                                                                                                                                                |
| `version`       | The epoch second the pass started, which rises with every pass of a namespace: the newest pass of a day is the day's row, complete or not, whatever a replica's clock reads.                  |
| `computed_at`   | When the pass started its reports, or closed for a pass that ran none.                                                                                                                        |

The row holds no memory key, value, sample, evidence, user, agent or reason text: codes and kind names the server defines, numbers and severities.

A pass that ends `ok` or `time_bound` stores one row. One that ran no report, because it was 30 s old after its sections or reached its time bound in them, stores every source as skipped: the day reads as incomplete, not as missing. A pass that ends `erasure`, `mode_changed` or `error` stores none, and neither does a pass that was stopped or lost its lease before its insert. A pass that dies between the insert and the close of its row leaves the stored row under a pass row that says `findings_stored` false, and the pass that follows stores its own. An insert that fails is noted as a failed leg and leaves the pass as it ended; the next pass stores its own row.

The table is a `ReplacingMergeTree` on the pass's start, partitioned by month, with `ttl_only_drop_parts`: rows leave a whole part at a time, once every row of the part is 400 days past its day. It is not live memory and stays in ClickHouse under both storage authorities. It holds no memory content, so no erasure reads or removes it, and the rows of a deleted or erased namespace stay until their TTL. At one row a namespace and day, 5,000 namespaces hold 2 million rows.

Two readers serve the rows. `namespace.findings_history` answers a namespace's stored days of the last 90 days at most, newest first, each compared with the stored day before it ([stored findings](../features/namespaces-and-sharing.md#stored-findings)): one statement over the `(org, namespace)` prefix of the sort key with a day bound, in which the keys of worklist kinds the caller is not shown leave every map before a day is compared. A caller below admin is not shown a kind its role may not list, nor a kind that counts such a caller only its own. The weekly reminder reads the newest row for its critical audit findings and validation errors, and for whether the counts stopped ([reminders](stewardship.md#reminders)).

A pass writes the table only once every live replica runs the migration that adds it ([rolling upgrades](rolling-upgrades.md#the-rules), the rule on the curator's scheduled pass). That gate stops no pass and is no entry of [what the curator needs](#what-the-curator-needs).

### The model step

A pass in `assist` mode asks the deployment's model one question about each pending proposal: does this fact fit the namespace's guide. The answer is an opinion for the person who reviews the proposal. It accepts and rejects nothing, it changes no `advice` of `memory.proposals`, and no other code reads it.

What a model is sent, and nothing else of the namespace:

- the namespace's guide;
- the text of one pending proposal a call. A proposal is sent only when it is of the namespace's shared scope (`user_id` and `session_id` are `-`), is not marked `high` and is not redacted. Its text is cut to 2,000 characters by the statement that reads it. The step then reads the cut text and sends none that reads as `high` ([sensitivity](security.md#sensitivity)), whatever the row is marked: a writer's own level wins on a write, and a deployment can turn detection off.

Both are placed inside a fence with a nonce made for the prompt (`fence` in `server/memory/domain/prompt_fence.py`, as for recalled memory in [security](security.md)), and the system text tells the model that fenced text is data. Nothing of a namespace that mirrors a source or holds a code store is sent.

The step ends its model work at the first of these gates that holds, and records why in the row's `model`. The pass still completes with its counts.

| `model`       | When                                                                                                                                                                     |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `no_provider` | The deployment has no model provider: a keyed provider without its key, or none chosen.                                                                                  |
| `off`         | The org's model calls are switched off, or the switch cannot be read.                                                                                                    |
| `over_cap`    | The curator's calls in the namespace reached `LOOM_CURATOR_CAP_SHARE` of its daily cost cap (a quarter by default), the whole cap is spent, or the spend cannot be read. |
| `unavailable` | Three calls in a row raised or ran out of time: the provider is down, or the inference gateway refuses the curator's calls.                                              |
| `not_called`  | No call was made. The namespace has no guide or no proposal to ask about, the pass spent its first 60 s counting, or the mode changed before the first call.             |
| `ok`          | Calls were made and none of the gates above stopped them.                                                                                                                |

Before every call the step reads the namespace's mode, the org's model switch and the spend again, after it flushed the cost of the calls it already made. A mode that is no longer `assist` ends the pass with the outcome `mode_changed`. A switch or a spend that cannot be read ends the calls as `off` or `over_cap`, and a mode that cannot be read fails the pass as `error`: none of the three sends anything.

A proposal is eligible when it is pending, may be sent, and has no stored opinion on its content at the guide's current revision. The step reads the ids, keys and content hashes of the newest `LOOM_MEMORY_PROPOSALS_SCAN_CAP` such proposals with no value, compares them with the opinions in the namespace's last 100 pass rows and its last 100 [request](#a-request-for-opinions) rows, and then reads the text of at most 20 of them. It takes the newest first, and after them the ones a pass of those rows took up and stored no opinion on (`unanswered` in [the pass row](#the-pass-row)). A proposal is therefore asked about once for each content and guide revision, the ones a pass does not reach wait for the next, and one that gets no answer on any pass keeps no other proposal from its turn.

Each call:

- is made for `(org, namespace, loom-curator, -, -)` under the operation `worker.curator`, at the stage `curator_advice`, with the namespace's capture consent. Its cost is the namespace's spend, recorded whether the call answers or fails;
- runs alone and with no tool, for at most 60 output tokens and 15 s. The step asks once a pass for each proposal. The model client's own retries (`LOOM_LLM_RETRY_ATTEMPTS`) and its fallback model (`LOOM_LLM_FALLBACK_MODEL`) run inside the 15 s, so one question can be several requests to the provider;
- starts only in the first 60 s of the pass's 120 s.

The model answers one JSON object, `{"verdict": ..., "reason": ...}`, with a `verdict` of `fits`, `does_not_fit` or `unclear` and a `reason` of `in_scope`, `outside_scope`, `not_durable`, `sensitive` or `unclear`. Any other answer is `invalid_output` and stores no opinion, and neither does a call that raised (`model_error`) or ran out of time (`timeout`). A call the inference gateway refuses for the curator's identity is one that raised. The worker notes each as a failure of the pass's leg, and the pass row lists the proposal under `unanswered`.

Three calls in a row that raised or ran out of time end the model work as `unavailable`. An answer outside the sets comes from a provider that is up, so it starts that count again and the step goes on to the next proposal.

### The question walk

After the model step, a pass in `assist` mode takes up to 20 questions and decides, for each, whether a shared document could answer it: a document written for no one user (`user_id` is `-`). The questions are, in this order, at most 10 of the namespace's [open missing-knowledge reports](#a-report-as-a-question), oldest filed first, then the most asked gaps of its latest [gap build](knowledge-gaps.md#grouping), as many as are left of the 20. The walk decides by code alone: it asks no chat model and writes no fact. A question gets one code, that of the first step that ends it:

| Step | Code                      | When                                                                                                                                                                                                                                                   |
| ---- | ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 1    | `gap_ineligible`          | The gap may no longer be drafted from: the asker floor changed, the gap left the latest build, or fewer than `LOOM_KNOWLEDGE_GAPS_MIN_ASKERS` people still asked any of its questions. A rule that cannot be read ends the question the same way.      |
| 1    | `older_misses`            | In a namespace with an active mirrored document source: enough people asked one of the gap's questions, and fewer than `LOOM_KNOWLEDGE_GAPS_MIN_ASKERS` of them through a search recorded under [the mirror rule](#questions-in-a-mirrored-namespace). |
| 1    | `erasure`                 | An erasure that may have deleted a question was open when the gaps were built or has finished since. A ledger that cannot be read counts as one.                                                                                                       |
| 2    | `definition_draft_exists` | A [definition draft](definition-drafts.md) claims the gap.                                                                                                                                                                                             |
| 3    | `already_drafted`         | A candidate of source kind `curator_draft` claims the gap, in any status, or the namespace holds a fact under [the gap's draft key](#the-draft-key), deleted or not.                                                                                   |
| 3    | `drafted_other_wording`   | A candidate of that kind claims another wording the gap groups.                                                                                                                                                                                        |
|      | `sensitive_report`        | For a report: its whole text reads as `high` ([sensitivity](security.md#sensitivity)). It is decided before any step, and its text is sent nowhere.                                                                                                    |
| 4    | `no_evidence`             | No passage of the namespace's shared documents answers the question.                                                                                                                                                                                   |
| 4    | `sensitive_passage`       | Every passage that answers it reads as `high` ([sensitivity](security.md#sensitivity)).                                                                                                                                                                |
|      | `draftable`               | No step ended it.                                                                                                                                                                                                                                      |

Step 1 is the check `knowledge.gaps.draft` makes, through the one function both call ([knowledge gaps](knowledge-gaps.md#the-list-and-the-dashboard)). Steps 1 and 2 are a gap's: a report skips them, and in step 3 a report is `already_drafted` or goes on.

Step 4 searches the namespace's documents with the question: the vector, BM25 and exact-key legs, fused, over the chunks of shared documents. It takes the 4 passages that rank first and keeps those that answer the question, by the rule that keeps a search from being recorded as a miss: a passage as close as a hit that answers a query, or an exact-key match. A document written for one user is never read. A namespace with no shared document gets no search, and each question that reaches the step is `no_evidence`.

No step runs for a gap, and every gap is counted under the reason, in a namespace where one of these holds, the first that does. Neither stops a report:

| Code          | When                                                       |
| ------------- | ---------------------------------------------------------- |
| `gaps_off`    | `LOOM_KNOWLEDGE_GAPS_ENABLED` is off.                      |
| `capture_off` | The namespace's capture level is `off`, or cannot be read. |

The search embeds the question: the walk sends the question's text to the deployment's embedder, as the gap build did when it grouped the question, and sends a chat model nothing. The embedding is a call made for the org, recorded as the namespace's spend under the operation `worker.curator`. A walk that has a report to decide, or a gap in a namespace where neither of the two reasons above holds, therefore reads the org's model switch and the curator's share of the namespace's daily cost cap once, before its first question. While the calls are off, the share is spent or either cannot be read, it decides no question and the row holds no `questions`. The embedder refuses a call for an org whose calls were switched off after that read, which fails the walk.

A namespace with no open report and no gap build, or with a build that holds no gap, counts 0 for `draftable`, and in a namespace with no open report one of the two reasons above counts every gap, whatever the switch and the share are. A pass in `findings` mode never walks, and reads no report.

The walk reads the mode and the pass's 120 s before each question. A mode that is no longer `assist` ends the pass as `mode_changed` and the time as `time_bound`, and the row keeps the questions decided until then. A walk that fails is a failed leg of the worker: the pass keeps its counts and opinions, and its row holds no `questions`.

#### A report as a question

A missing-knowledge report with no target, in the state `open` or `taken`, is a question: its `problem` is what a person could not find ([knowledge reports](knowledge-reports.md)). A report that names a target, or one in `needs_evidence`, `resolved` or `dismissed`, is none. A report needs no gap build, no recorded miss and no kept query text, so a namespace on a deployment without `LOOM_KNOWLEDGE_GAPS_ENABLED`, or with its capture level `off`, still gets its reports answered.

- **The window.** One statement reads at most 10 of the namespace's open reports and returns them oldest filed first. Which 10 is decided by a hash of the report's id and the UTC date of the pass, so a namespace with more than 10 open reports gets another 10 the next day, and every pass of one day reads the same 10. A read that fails is a failed leg of the worker, and the walk goes on with the gaps.
- **The places.** A report takes one of the 20 places whatever its code is, and the gaps get the places the reports left: at least 10.
- **The text.** The walk reads the whole `problem` for sensitivity: one that reads as `high` is `sensitive_report`, and neither the embedder nor a model is sent it. Any other is cut to its first 600 characters, and the cut text is what the search embeds and what the draft step shows the model, inside the fence a gap's question is shown in.
- **The claim.** A report is `already_drafted` when a candidate of source kind `curator_draft` names it, in any status, or the namespace holds a fact under [the report's draft key](#the-draft-key), deleted or not. No asker is counted for a report: one person's report is enough.
- **The stops.** The org's model switch, the curator's share of the cap, the pass's 120 s, the mode and a namespace with no shared document end a report as they end a gap. A mirrored document source changes nothing for a report: step 4 searches the namespace's own shared documents.

A report is filed in the namespace that should hold the knowledge: the walk reads the reports of the namespace it runs in and searches that namespace's shared documents alone.

#### Questions in a mirrored namespace

A search that read a per-reader mirror records no miss, and every miss carries the mark of that rule (`recorded_rule` is 1 in `loom.search_misses`, [knowledge gaps](knowledge-gaps.md#recording-misses)). A marked miss does not depend on what a mirror held for its asker, so the walk may count it in any namespace. A miss without the mark was written by a build that does not state the rule.

The walk reads once, before its first gap, whether the namespace has an active mirrored document source. In a namespace that has one, step 1 counts a person only through a marked miss:

- a question that at least `LOOM_KNOWLEDGE_GAPS_MIN_ASKERS` people asked through marked misses goes on to step 2, whatever its unmarked misses are;
- a gap with a question that enough people asked, and none that enough people asked through marked misses, is `older_misses`. Each pass decides it again, and an unmarked miss leaves the count 7 days after it was recorded.

A namespace without a mirrored source counts every asker. A registration that cannot be read counts as a mirrored source, and the worker notes a failed leg. Step 8 of [the draft step](#the-draft-step) counts the same way.

So in a namespace with a mirrored source, the searches below decide what is drafted. A question asked only through the second row is never recorded and never drafted.

| A question asked through                                                  | Records a miss | Can lead to a draft |
| ------------------------------------------------------------------------- | -------------- | ------------------- |
| `memory.search` over HTTP, an SDK or the CLI                              | Yes            | Yes                 |
| the MCP search tool (`search.query`), `knowledge.search` or the assistant | No             | No                  |

`curator.status` says so: `mirrored_source` is true for such a namespace, or one whose registration cannot be read (named in `degraded` as `curator.status: prerequisite_unread`), and `mirrored_source_note` holds the two sentences the command line and the **Curator** tab print, empty for any other namespace. While the mode is `assist`, `loom curator status` prints them after the questions line and the tab's **Drafted answers** card under its drafts, each followed by "Waiting for 2 questions recorded before this rule to expire." when the newest pass counted questions as `older_misses`.

Step 4 searches the namespace's own shared documents. A mirrored copy is stored in the source's mirror under an access list, so the walk never reads one and no draft cites one.

#### The draft key

The draft key of a gap is `curator/gap/<k>`, where `k` is the first 12 hex digits of a hash of the gap's id, keyed with the deployment's root secret under a label of its own. A gap's id is derived from its question, and a key must not reveal the question. The draft key of a report is `curator/report/<k>`, with `k` the first 12 hex digits of a hash of the report's id, keyed the same way under another label: the key of an accepted fact is served to every reader of the namespace, and must not name a report that only its reporter and the namespace's administrators read. The walk reads the key under the curator's namespace-wide identity `(org, namespace, loom-curator, -, -)`, the one [a promotion writes](#the-fact), as of every write that landed.

### The draft step

After the walk, a pass in `assist` mode drafts an answer to the questions the walk counted as `draftable`, in the walk's order: the reports, then the gaps, the most asked first. A draft is a [review candidate](#drafted-answers) that only the namespace's administrators read. It is no fact: a person makes it one by accepting it. The step goes on with each question from where the walk left it, and the first step that ends the question gives it its code:

| Step | Code                                                                | When                                                                                                                                                              |
| ---- | ------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 5    | `unchanged`                                                         | The material a call would be shown was shown before, and the question was decided on it. No call is made.                                                         |
| 6    | `model_error`, `timeout`                                            | The call raised, or ran out of its 30 s.                                                                                                                          |
| 6    | `answer_none`                                                       | The model answered that the passages do not state the answer.                                                                                                     |
| 6    | `invalid_output`                                                    | The answer is not one JSON object in the required form.                                                                                                           |
| 6    | `unquoted_link`                                                     | The drafted answer holds a link that no quote holds.                                                                                                              |
| 6    | `sensitive_value`                                                   | The drafted answer reads as `medium` or `high` ([sensitivity](security.md#sensitivity)).                                                                          |
| 7    | `quote_not_found`                                                   | A quote does not stand in the passage it names, or not in the cited revision of the document.                                                                     |
| 8    | `gap_ineligible`, `older_misses`, `erasure`                         | The gap may no longer be drafted from, read again as in step 1.                                                                                                   |
| 8    | `erasure`, `report_closed`                                          | For a report, read again: it is gone, or it is no longer open (it was resolved, dismissed, sent back for evidence or given a target).                             |
| 9    | `duplicate_of_fact`                                                 | A row of the namespace already states the answer.                                                                                                                 |
| 9    | `blacklisted`, `key_holds_fact`, `pinned_conflict`, `write_refused` | `memory.set` would refuse the answer: a blacklisted value, a live row under [the draft key](#the-draft-key), a conflict with a pinned fact, or any other refusal. |
| 10   | `already_drafted`                                                   | Another writer drafted the question since the walk.                                                                                                               |
| 10   | `store_busy`                                                        | The candidate's claim or the org's writer lease (under Postgres, an erasure's batch) held the write past its wait, or a read of steps 7 to 10 failed.             |
| 10   | `drafted`                                                           | One `pending` candidate was written.                                                                                                                              |

**The material** a call is shown is passages of one revision of one document: the passage the walk ranked first, and the others the walk kept of the same revision of its document. None reads as `high`. A document that records no revision cannot be cited, and its question is `no_evidence`.

**The call** sends the model the question (a gap's in its most asked wording, a report's first 600 characters) and each passage under its number, each inside a fence with a nonce made for the prompt, as [the model step](#the-model-step) fences what it sends. It is made for `(org, namespace, loom-curator, -, -)` under the operation `worker.curator`, at the stage `curator_answer`, with the namespace's capture consent, alone and with no tool, for at most 900 output tokens and 30 s. Its cost is the namespace's spend, recorded whether the call answers or fails.

**The answer** is one JSON object, `{"answer": ..., "value": ..., "quotes": [{"passage": ..., "text": ...}]}`. `answer` is `fact` or `none`. `value` is the answer in at most 600 characters. `quotes` holds 1 to 5 quotes of 20 to 300 characters, each with the number of the passage it is copied from. A link in the value must be a whole link of a quote, written the same way: the start of a quoted link, a quoted link in another case and a quoted link with more written after it are each `unquoted_link`. A link of the value runs to the next space. A link of a quote is read two ways: to the next space, and to the first quotation mark, backtick, angle bracket or closing round or square bracket. Each reading is a link of the quote, so a quote holds a link it writes inside brackets or a code span, and a link with one of those marks before its end. Of such a link the part before the mark is a link of the quote too, and the value may write it. At the end of a link, those marks, the punctuation of a sentence, `*` and `~` are not part of it: a link in bold or struck text is the link written plain. The value and each quote are also read with compatibility forms folded and the characters that may draw as nothing removed, which are Unicode's default ignorable code points and its format category (a fullwidth letter, colon or solidus reads as the plain one, and a zero-width character, a bidirectional mark, a soft hyphen, a variation selector, a combining grapheme joiner or a Hangul filler as nothing), and a link in either reading of the value must be a link in either reading of a quote: `https://` written with one of those inside it is a link of the value, and such a character outside a link refuses nothing. An address written without `http://` or `https://` in either reading, such as one with look-alike letters of another script that the fold does not map, is text an administrator reads, not a link the check compares.

**The citation check** (step 7) compares each quote with the passage it names, and then with the cited revision of the document through the function `knowledge.citations.check` runs. The candidate's `evidence` keeps where each quote stands and the hash of the text it stands in, and no quote's text.

**The dry run** (step 9) sends `memory.set` the write a promotion would send ([the fact](#the-fact)) with `dry_run` set, so it writes nothing. A row that already states the answer, a refusal, or an answer the write path reads as `high` ends the question. The dry run embeds the drafted answer: a call made for the org, recorded as the namespace's spend.

**The write** (step 10) reads and inserts under the candidate's review claim, the one a review holds, and the insert holds the org's lease that serializes private candidate writes with an erasure. The candidate's id is derived from the gap or the report, so a question has one candidate, and two writers of one question leave one row. Its `proposed_at` is the start of the pass: an erasure of the namespace that was unfinished at any time since then refuses the write, the question is `erasure`, and the step drafts nothing more in the namespace in that pass. The step writes no `redraft_of`.

The step makes no call, and leaves every question `draftable`, unless the model step ended `ok` or `not_called`, the namespace's name is not reserved, the deployment has a model provider, and every live replica has the migration that adds `evidence` ([rolling upgrades](rolling-upgrades.md#the-rules), rule 104). A fleet that cannot be read is not ready. While 20 drafts wait for review in the namespace, each of those questions is `draft_cap`.

Before every call the step reads again:

- the pass's time: no call starts with less than 30 s of the 120 s left, and the questions not reached are `time_bound`;
- the namespace's mode: one that is no longer `assist` ends the pass as `mode_changed`;
- the org's model switch: calls that are off, or a switch that cannot be read, end the model work as `off`;
- the curator's share of the namespace's daily cost cap: a spent share ends the model work as `over_cap`, and the questions not reached are `over_cap`;
- the drafts that wait for review: at 20, the questions not reached are `draft_cap`.

One that cannot be read sends nothing. A pass makes at most 5 calls, for reports and gaps together: the questions past them stay `draftable`, and a later pass takes them up.

**What a pass remembers.** A question the step decided on its material is not asked again on the same material. The pass row keeps, under `shown` of its `questions`, 12 hex digits of a keyed hash of the gap or the report, the document, its revision, each passage shown and the prompt's version, for a question that ended `drafted`, `unchanged`, `answer_none`, `invalid_output`, `unquoted_link`, `sensitive_value`, `quote_not_found`, `duplicate_of_fact`, `blacklisted`, `key_holds_fact`, `pinned_conflict`, `write_refused` or `already_drafted`. The step reads the `shown` of the namespace's last 30 pass rows, and a question whose material is among them is `unchanged`. A passage that changed, a new revision, another document ranked first or a new prompt gives another hash, and the question is asked again. A code of a failure or of a bound (`model_error`, `timeout`, `store_busy`, `time_bound`, `over_cap`, `draft_cap`, `erasure`, `gap_ineligible`, `older_misses`, `report_closed`, `sensitive_report`) is not remembered: the next pass takes the question up again. A report that ended `report_closed` is read again only once it is open again.

**What a steered model can do.** A question, a report and a passage are text other people wrote, and each may be written to steer the model. The model's answer reaches one place: the text of a candidate that only the namespace's administrators read. A steered model can word that answer within its 600 characters, choose the quotes among the passages it was shown, or answer `none`. It cannot:

- write a fact: the curator's modules name no operation's handler but `memory.set`'s and call it only as a dry run, which `tests/unit/test_curator_modules.py` checks;
- cite text the document does not hold, or add a link no quote holds;
- read or name another namespace, a document written for one user, or a passage it was not shown;
- show the draft to a caller who is not an administrator of the namespace, or accept it: an acceptance needs a signed-in person who administers the namespace and the hash of the text that person was served;
- make more than 5 calls a pass, or spend past the curator's share of the cap.

**The limit of the citation check.** The check proves that each quote stands in the cited document. It does not prove that the answer follows from the quotes. A document written to mislead can therefore get a false statement drafted beside true quotes. The draft is a candidate for that reason: an administrator reads it against the document it cites, and it is no fact until that person accepts it.

### Prepared corrections

After the draft step, a pass in `assist` mode prepares a correction for a reported fact that a shared document contradicts. A prepared correction is a [correction](corrections.md) the curator opened and closed with a plan of one change: the fact's text as the document states it. It changes nothing. The plan awaits review where every plan does, and a person accepts or rejects it ([accepting a plan](corrections.md#accepting-a-plan)).

**Which facts.** The step reads the namespace's first 20 reported targets once, with the read the `flagged` section uses, and takes the memory rows among them, each with its newest open `incorrect` or `outdated` report, the oldest report first. A pass opens at most 2 corrections. A fact the step passes over opens none and uses neither of the two, so a fact it cannot correct does not hold back the ones behind it. A fact the pass did not reach is counted `waiting`, and a later pass takes it up.

For each fact, in order, the first step that ends it gives it its code:

| Step | Code                                                 | When                                                                                                                                                                                                        |
| ---- | ---------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1    | `report_closed`                                      | The report is no longer open, or the fact is gone or not served.                                                                                                                                            |
| 1    | `private_scope`                                      | The fact belongs to one user or one session. The row is not read.                                                                                                                                           |
| 1    | `type_not_supported`                                 | The fact is a definition or a procedure.                                                                                                                                                                    |
| 1    | `too_long`                                           | The fact's text is longer than 2,000 characters.                                                                                                                                                            |
| 2    | `sensitive`                                          | The fact is marked `high`, or its text or the report's words read as `high`. Nothing of either is sent to the embedder or to a model.                                                                       |
| 3    | `in_progress`, `awaiting_review`, `unchanged`        | The newest correction the curator opened on the report and the fact decides, by the table below.                                                                                                            |
| 4    | `waiting`                                            | The org's model switch is off, the mode is no longer `assist`, or the curator's share of the cap is spent. The step ends, and the facts behind are `waiting` too.                                           |
| 4    | `time_bound`                                         | Less than 30 s of the pass's 120 s are left. The step ends.                                                                                                                                                 |
| 5    | `over_cap`                                           | What the curator's share of the namespace's daily cost cap leaves is 0 or cannot be read. The step ends.                                                                                                    |
| 5    | `attempts_exhausted`                                 | The report and the fact have had 20 corrections.                                                                                                                                                            |
| 5    | `in_progress`                                        | Another run opened the correction first.                                                                                                                                                                    |
| 6    | `evidence_unavailable`                               | No shared document of the namespace covers the fact. The correction is closed with that result, and no model is called.                                                                                     |
| 7    | `model_error`, `timeout`                             | The call raised, or ran out of its 30 s.                                                                                                                                                                    |
| 7    | `invalid_output`, `unquoted_link`, `sensitive_value` | The answer is not one JSON object in the required form, the proposed text holds a link no quote holds, or the proposed text reads as `high`.                                                                |
| 7    | `no_correction_needed`                               | The model answered that no passage contradicts the fact, or proposed the fact's own text. The correction is closed with that result.                                                                        |
| 7    | `budget_exhausted`                                   | The call's cost passed the correction's spend limit, and the stage's write closed the correction.                                                                                                           |
| 8    | `quote_not_found`                                    | A quote is not in the passage it names, or does not read `found` in the cited revision of the document.                                                                                                     |
| 9    | `prepared`                                           | The correction is closed `awaiting_review` with its plan.                                                                                                                                                   |
| 9    | The reason of a refusal                              | The checks of the plan refused it, as when the fact changed since the step read it (`target_changed`). The correction is cancelled with that reason, and with `plan_refused` for a refusal that names none. |
| Any  | `store_busy`                                         | A read or a write failed. The fact ends for this pass.                                                                                                                                                      |

A pass whose read of the reported targets failed counts one `unreadable` and takes up no fact.

**What the newest correction decides.** Step 3 reads, in one statement, the newest correction the opener `process:curator` holds on the report and the fact:

| The newest correction                                                                            | The step                                                                                                                                                  |
| ------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| None                                                                                             | Opens one.                                                                                                                                                |
| Open, written to in the last 900 s                                                               | Leaves it to the run that holds it: `in_progress`.                                                                                                        |
| Open, idle for longer                                                                            | Cancels it as `interrupted`, then opens the next attempt.                                                                                                 |
| Its plan awaits review or is applied in part                                                     | Leaves it alone: `awaiting_review`.                                                                                                                       |
| Its plan went stale                                                                              | Opens the next attempt.                                                                                                                                   |
| Closed `evidence_unavailable`                                                                    | Searches first, and opens the next attempt only when a passage is found. Otherwise the fact is `evidence_unavailable` again, and no correction is opened. |
| Cancelled with `timeout`, `model_error`, `over_cap`, `time_bound`, `store_busy` or `interrupted` | Opens the next attempt: the try did not finish.                                                                                                           |
| Any other closed or cancelled one                                                                | `unchanged` while the report and the fact are at the revisions the correction recorded at its open. A new version of either opens the next attempt.       |

**The stages.** A correction is opened on `report:<id>` and `memory:<id>`, with an idle limit of 900 s and a spend limit of 1 USD, or what the curator's share of the namespace's daily cost cap leaves when that is less ([cost and the spend limit](corrections.md#cost-and-the-spend-limit)). It names the pass's row as its `run_id`. Stage `evidence` searches the namespace's shared documents with the first 600 characters of the report's words and of the fact, keeps the passages of one revision of one document, 4 at the most and none that reads as `high`, and records that revision as inspected. A namespace that holds no shared document is not searched, so nothing of the report or the fact is sent to the embedder. The step reads whether it holds one once a pass, and a read that fails prepares nothing in that pass. Stage `draft` is one call of 1,500 output tokens and 30 s. The largest answer the form allows is about 920 tokens at four characters a token. An answer in a script that takes more tokens than that can be cut short, and it then reads as `invalid_output`. The call shows the model the fact, the report's words and the passages, each inside a fence, and asks for one JSON object: `revise` with a text of at most 2,000 characters and 1 to 5 quotes of the passages, or `none`. The stage stores the call's cost as the server metered it, whatever the answer was.

**The checks.** A plan is submitted only when each quote stands in the passage it names and reads `found` in the cited revision of the document ([checking a quote](../features/knowledge.md#checking-a-quote)), and each link in the proposed text stands in a quote. The plan holds one `revise` item on the fact at the version and the content hash the step read, with the citations, the report as its support and the report as the one it resolves. The close then runs the checks every plan gets ([checks at submission](corrections.md#checks-at-submission)): the fact is still at that version, and a dry run of the write takes the text.

**What is tried again.** `waiting`, `time_bound`, `over_cap`, `store_busy`, `model_error`, `timeout` and a correction cancelled as `interrupted` are tried again by the next pass. `evidence_unavailable` is tried again once a search finds a passage. A decided result is tried again only when the report or the fact has a new version: `no_correction_needed`, `invalid_output`, `unquoted_link`, `sensitive_value`, `quote_not_found`, `budget_exhausted`, a refused plan, and a plan a person rejected or applied. A report and a fact have at most 20 attempts.

**A fact reported twice.** The step takes the newest open `incorrect` or `outdated` report on a fact, the one the `flagged` section names. A fact reported again while a plan for an earlier report awaits review gets a second plan, for the newer report. Once a person accepts one, the other names a version the fact no longer has: its accept is refused and stores the plan `stale` ([the order of an accept](corrections.md#the-order-of-an-accept)), and a later pass prepares a plan for the newer report on the fact as it then reads.

**What a steered model can do.** The fact, the report's words and the passages are text other people wrote, and each may be written to steer the model. The model's answer reaches one place: the proposed text of a plan that awaits review. A steered model can word that text within its 2,000 characters, choose the quotes among the passages it was shown, or answer `none`. It cannot change a fact, close a report or accept the plan. The curator's modules call the correction functions that open a correction, record a stage, close it and cancel it, and never the module that applies a plan, which `tests/unit/test_curator_modules.py` checks. An acceptance needs a signed-in person who administers the namespace. The citation check proves that each quote stands in the document, and not that the proposed text follows from the quotes: the reviewer reads the plan against the document it cites.

#### Where a correction shows

`curator.status` lists the reported fact in its [`flagged`](#flagged) section, and the finding's `correction` is the newest correction on the fact's newest open report, whoever opened it: the curator's, or one an agent opened on the same report. A report that two corrections name shows the one that changed last. The Curator tab says where that correction stands in one line under the finding's title, by the first row that matches:

| The correction                                   | The line                                                                                                      | Links to the correction |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------- | ----------------------- |
| `plan_state` `awaiting_review`, `partly_applied` | "Correction prepared"                                                                                         | Yes                     |
| `plan_state` `stale`                             | "The source changed; the next pass prepares it again."                                                        | Yes                     |
| `plan_state` `rejected`                          | "A prepared correction was rejected."                                                                         | Yes                     |
| `plan_state` `applied`                           | "A correction was accepted; the report is still open."                                                        | Yes                     |
| `state` `open`                                   | "A correction is being prepared."                                                                             | Yes                     |
| `result` `evidence_unavailable`                  | "No shared document covers this; add one and the next pass tries again."                                      | No                      |
| `result` `no_correction_needed`                  | "The curator found nothing to correct." with `by_curator`, else "A correction pass found nothing to correct." | Yes                     |
| `result` `budget_exhausted`                      | "The correction stopped at its spending limit."                                                               | Yes                     |
| Any other closed or cancelled correction         | "The last try did not finish."                                                                                | Yes                     |

The row for `evidence_unavailable` carries no link: the correction holds no plan to review, and what changes the result is a shared document on the subject. The two lines that name the next pass end before that clause, "The source changed." and "No shared document covers this; add one.", when the answer's `mode` is not `assist`: no pass prepares a correction there. `loom curator status` prints the correction after the finding's write, as `correction <correction_id>` and in brackets the `plan_state`, else the `result`, else the `state`. When the corrections could not be read the tab says so under the table, and the command prints `prepared corrections: not read` under the `flagged` line.

The counts of the last pass's correction step ([the pass row](#the-pass-row)) are printed by both: the **Scheduled pass** card's "Corrections:" line, and the command's `corrections:` line under the last pass.

### The pass row

A pass is a row of `loom.agent_runs`, whose key is `(org, namespace, run_id)`:

| Column                              | Value                                                                                                                                                                           |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run_id`                            | `cur-` and the pass's start as ten digits of epoch seconds, so a namespace's passes sort by time.                                                                               |
| `agent`, `user_id`, `session_id`    | `loom-curator`, `-`, `-`.                                                                                                                                                       |
| `environment`, `goal`               | `worker`, `Curator pass (scheduled)`.                                                                                                                                           |
| `memories_used`, `memories_written` | Empty.                                                                                                                                                                          |
| `metadata`                          | `mode`, `outcome`, `counts` by section, `unavailable` by section, `duration_ms`, `findings_stored`, and in `assist` mode the keys below. Under 6,000 characters at the largest. |
| `version`                           | 4 × 10^18 plus the server's nanosecond clock.                                                                                                                                   |

`counts` holds one number a section: the pending proposals, the findings a list section holds (at most 20), and 1 for a `primer` over a startup budget. A section that cannot be computed has its code in `unavailable` and no count. The metadata of a pass in `findings` mode holds no key, no value, no memory id, no question and no count of the namespace's open reports, because `run.get` and `run.list` serve the row to every viewer of the namespace, while the findings themselves and the open reports need the admin role.

`findings_stored` is true on the row a pass closed after it stored [the finding counts](#the-finding-counts); a row a later tick closed as `abandoned` says false. The metadata holds none of those counts: they include worklist kinds only an admin lists.

A pass in `assist` mode adds what [the model step](#the-model-step) did:

| Key              | Value                                                                                                                                                                                                                                                                                                                                                                                       |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `prompt_version` | The version of the prompt the step asks with (`PROMPT_VERSION` in `server/memory/domain/curator_prompts.py`).                                                                                                                                                                                                                                                                               |
| `model`          | How the model work ended: a code of the model step's table.                                                                                                                                                                                                                                                                                                                                 |
| `llm_calls`      | The calls the model step, [the draft step](#the-draft-step) and the correction step made, failed ones included.                                                                                                                                                                                                                                                                             |
| `spend_usd`      | What they cost.                                                                                                                                                                                                                                                                                                                                                                             |
| `opinions`       | One entry an answer, at most 20: `memory_id`, `hash_prefix`, `verdict`, `reason` and `guide_revision`.                                                                                                                                                                                                                                                                                      |
| `questions`      | What [the question walk](#the-question-walk) decided: `counts`, a number for each code that holds a question and for `draftable` always, `by_hash`, each question's code under 12 hex digits of a hash of its gap's or its report's id, and `shown`, under the same hash the 12 hex digits that name the material the draft step decided the question on. Absent when the walk did not run. |
| `unanswered`     | One entry a proposal the step took up and stored no opinion on: `memory_id`, `hash_prefix` and `guide_revision`. Its call failed, its answer was outside the sets, or its text reads as `high` and was not sent.                                                                                                                                                                            |
| `corrections`    | What the correction step did ([prepared corrections](#prepared-corrections)): `counts`, the number of reported facts under each code they ended with. Absent when the step took up no fact.                                                                                                                                                                                                 |

An opinion holds no key, no value and no word the model wrote: the two codes come from closed sets. An `unanswered` entry holds the same id, hash prefix and revision and no reason. `hash_prefix` is the first 16 hex digits of a hash of the proposal's content hash, keyed with the deployment's root secret. Every viewer of the namespace can read the row, and the row outlives the proposal. A reader without the key cannot test a guessed value against the prefix, as they could against a prefix of the plain content hash. A deployment that rotates the root secret asks about each pending proposal once more.

A proposal a pass took up is in `opinions` or in `unanswered`, 20 in all at the most, and an opinion is the longer entry. The largest row, with 20 opinions and 20 questions that each hold a `shown` entry, stays under the 6,000 characters.

`questions` holds no question, no gap id, no report's id or text, no draft key, no passage, no document's address and no word of a drafted answer. A `shown` entry is a hash keyed with the deployment's root secret under a label of its own, so a reader of the row can test no guessed passage against it. The hash that names a question is keyed with the deployment's root secret under a label of its own, apart from the draft key's: a gap's id is derived from its question, so a reader of the row could test a guessed question against a plain id, and cannot against the hash. A report's hash has a label of its own too, and the row outlives the report: after the reporter's erasure it holds a hash and a code that name no one.

`corrections` holds codes and numbers: no key, no memory id, no report's id, no correction's id and no word of a fact, a report or a proposed text. A correction is read with `knowledge.corrections.list` and `knowledge.corrections.get`, which serve it to the namespace's admins.

Every read of pass rows is one statement (`pass_rows` in `server/tasks/store/runs.py`): the rows of the namespace whose `run_id` lies between `cur-<lower bound>` and the end of the `cur-` prefix, at a `version` of 4 × 10^18 or more, newest first. A request path writes the nanosecond clock as its version, which is below that floor. A row a caller opened under a pass-shaped id on a build that did not reserve the shape is therefore never read as a pass, however far ahead its id is dated.

### An abandoned pass

A worker that dies in a pass leaves the row `active`, and its lease lapses 120 s after the last renewal. A tick treats a namespace whose newest pass is `active` and started more than 240 s ago as due. Under the namespace's lease, which a live pass would hold, it closes that row as `failed` with the outcome `abandoned` and runs the pass again in the same turn. An `active` pass younger than 240 s is left alone.

The read under the lease is not bound to the last two cadences. A pass can die before a longer time without a tick over its namespace, because the switch or the mode was off or the namespace was restricted and not served. Its row is older than the dueness read looks back, and the first pass after that time closes it the same way.

A namespace whose newest pass is closed as `abandoned` is due whatever the row's age. That is the state a tick leaves when it closes the dead row and fails before it writes the row of the pass that follows, and the next tick runs that pass.

A pass the supervisor stops, or one that loses its lease, writes nothing more. Its row is closed the same way.

### A request for opinions

A request asks for the model's opinion on chosen pending proposals without waiting for the next pass. It is a row of the run ledger, which the worker serves at its next tick under the lease, the gates and the cost cap of a pass. The model calls are the worker's and never an API call's: twenty calls of 15 s outlast a call, and a restarted replica would lose them.

The row is a row of `loom.agent_runs` under an id range of its own:

| Column                              | Value                                                                         |
| ----------------------------------- | ----------------------------------------------------------------------------- |
| `run_id`                            | `curq-` and the second the request was filed, as ten digits of epoch seconds. |
| `agent`, `user_id`, `session_id`    | `loom-curator`, `-`, `-`.                                                     |
| `environment`, `goal`               | `worker`, `Curator opinions (on demand)`.                                     |
| `started_at`                        | The second the request was filed.                                             |
| `memories_used`, `memories_written` | Empty.                                                                        |
| `metadata`                          | The keys below, by the row's version. Under 6,000 characters at the largest.  |
| `version`                           | 4 × 10^18 plus the server's nanosecond clock, as a pass row's.                |

A request has two or three versions of its row:

| Version | `status`                | `metadata`                                                                                                                                                                                                     |
| ------- | ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Filed   | `active`                | `asked`, the number of proposals; `ids`, at most 20 entries of `memory_id` and `hash_prefix`, the keyed prefix of the proposal's content hash when the request was filed; `taken_s`, 0; `outcome`, empty.      |
| Taken   | `active`                | The same, with `taken_s` the epoch second a worker took the request.                                                                                                                                           |
| Closed  | `completed` or `failed` | `asked`, `taken_s`, `outcome`, `priced`, and the keys of the model step as [a pass row](#the-pass-row) holds them: `prompt_version`, `model`, `llm_calls`, `spend_usd`, `opinions` and `unanswered`. No `ids`. |

No version holds a key or a value. `priced` is false when a call's model has no price, and `spend_usd` is then not what the calls cost. The closed row drops the id list and keeps the count, so the largest row is one of 20 opinions, as a pass row's.

The state of a request is derived on every read from the row's status and two times, and stored nowhere:

| State          | When                                                                                                                                   |
| -------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `queued`       | The row is `active`, no worker took it, and it was filed at most 1,200 s ago.                                                          |
| `expired`      | The row is `active`, no worker took it, and it was filed more than 1,200 s ago; or a worker closed it as that.                         |
| `running`      | The row is `active` and a worker took it at most 240 s ago.                                                                            |
| `abandoned`    | The row is `active` and a worker took it more than 240 s ago; or the row is closed as that, or `failed` with no outcome of this table. |
| `done`         | The row is closed after its model step, or `completed` with no outcome of this table.                                                  |
| `mode_changed` | The namespace's mode was no longer `assist` when a worker took the request, or before a call.                                          |

Only `queued` and `running` are open. The 1,200 s are the worker's tick and the supervisor's bound on a tick, so a request filed just after a tick started is still `queued` when the next tick reaches it. The 240 s are those of [an abandoned pass](#an-abandoned-pass). A row that no worker closes reads the same as one a worker closed: closing an expired or abandoned row is housekeeping. A tick reads the requests filed in the last day, so an `active` row older than that stays unclosed and reads `expired` or `abandoned`.

A tick serves requests before its passes. For the namespaces whose mode is not `off`, it reads the newest 5 request rows of each that were filed in the last day, 200 namespaces a statement. For each namespace with an `active` row, the one whose oldest such request was filed first going first:

1. It reads how the namespace may be read, as a pass does. A namespace whose classification cannot be read, or a restricted one that is not served, is left alone, and its request reads `expired` in time.
2. It takes the namespace's lease. A busy lease leaves the row for the holder or for the next tick.
3. Under the lease it reads the namespace's mode and its newest 5 request rows of the last day again, as of every write that landed.
4. It closes each `active` row that reads `expired` or `abandoned` as `failed` with that outcome, and makes no call. It leaves a row that reads `running` alone: its taker may be alive.
5. Of the `queued` rows it takes the oldest. In a namespace whose mode is no longer `assist` it closes the row as `completed` with the outcome `mode_changed`, and makes no call.
6. It writes the taken version, writes the audit row of a restricted namespace, and runs [the model step](#the-model-step) for the proposals the row names. A proposal is asked about when it is still a pending proposal a model may be sent, its content still has the hash prefix the row holds, and no opinion on that content at the guide's current revision is stored. The proposals are asked in the row's order, and the step holds a pass's bound itself, whatever the row names: it takes the first 20 distinct ids. The gates, the fence, the 2,000 characters, the 15 s a call and the three failures that end the work are the pass's, and no call starts 60 s after the take.
7. It closes the row as `completed` with the outcome `done`, or `mode_changed` when the mode left `assist` before a call, with the opinions, the unanswered proposals, the calls and the spend. When an erasure reached the namespace since the request was filed, the row is closed with no opinion and no unanswered proposal.

A model step that raises closes the row as `failed` with the outcome `abandoned`; the failure is noted and the tick goes on. A worker the supervisor stops, or one that loses its lease, writes nothing more: the row stays `active` and taken, reads `running`, then `abandoned`, and a later tick closes it. No opinion is stored before the closing write, so a stopped request stores none. Two workers that tick at once serve a request once: the lease lets one in, and the read under it sees the taken version.

An opinion a request stored is served by [`opinions`](#opinions) and not asked again by a pass. The calls are made for `(org, namespace, loom-curator, -, -)` and recorded under the operation `worker.curator`, so the curator's share of the cost cap covers requests and passes together. A tick that spent its starting time on requests starts fewer passes, and a namespace that is due stays due.

The scheduled cadence never reads a request. `curq-` sorts past the end of the `cur-` prefix, where the one statement that reads passes stops, so the due rule, the id of the next pass and `last_pass` are the same with and without requests. Every read of a request is one statement (`request_rows` in `server/tasks/store/runs.py`): the rows of the request range at a `version` of 4 × 10^18 or more, the newest of each namespace, from the second its reader names. The worker names a day before the tick, so what a tick reads does not grow with the requests the ledger keeps; `curator.status` and the opinions' read name none. A row a caller holds under a request-shaped id is below that floor and is never read as a request. `run.begin` gives a caller that supplies such an id another one, `run.complete` and `run.grade` answer as for a missing run, and `run.get`, `run.reliance` and `run.list` do not serve the row. `run.retract_credit` reads such an id as one with no row, and a reference to a run under such an id, in a report, a suite's origin or a skill's evidence, reads as a reference to no run ([ids the server reserves](../features/runs.md#ids-the-server-reserves)).

The row is a run of the namespace, deleted with the namespace's runs as a pass row is. It names only proposals filed under no user and no session.

### Filing a request

`curator.opinions_request` files the request. It is an experimental operation for a namespace admin whose token reads the whole namespace; a token narrowed to a user or a session is refused by the transport, as for `curator.status`. It takes `memory_ids`, 1 to 20 ids as `memory.proposals` lists them, and `dry_run`, true by default. The operation calls no model, and with `dry_run` true it stores nothing: it answers the plan, and the same call with `dry_run` false files it. A filed request cannot be withdrawn; the namespace's mode or cost cap stops it before its next call, and one no worker took in 1,200 s is never run.

The handler reads, in this order:

1. The prerequisites of a pass and of its opinions ([what the curator needs](#what-the-curator-needs)), side by side, with one difference: `mode` is met only by `assist`. The first that is not met, in the order of the list, refuses the call with 409 `PRECONDITION_FAILED`, whose detail holds `gate`, `title` and `changed_by` of that entry. One that cannot be read is not met.
2. The namespace's newest request row. One that reads `queued` or `running` refuses the call with 409 `PRECONDITION_FAILED`, whose detail holds its `request_id` and `state`: a namespace has one open request. A closed, `expired` or `abandoned` request blocks nothing, and the handler closes no row.
3. The chosen rows, by id inside the namespace, in one statement that names no value column. Then, for the rows a model may be sent, the stored opinions of the lookback through the function the model step's selection uses, beside their texts cut to 2,000 characters in the statement.

Each id is answered once, in the order sent, under `asked` with its key or under `passed_over` with a code and its title. The first code that holds is the one served:

| `code`        | When                                                                                                                                                              |
| ------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `not_pending` | No pending proposal of the namespace has the id: it is missing, decided, deleted, of another namespace, rewritten since it was read, or no UUID. No key is named. |
| `sensitive`   | The row is marked `high`, or its text reads as sensitive by the check the model step makes.                                                                       |
| `scoped`      | The proposal is filed under a user or a session.                                                                                                                  |
| `no_text`     | The proposal's value is empty: there is nothing to ask about.                                                                                                     |
| `has_opinion` | An opinion on this content at the guide's current revision is stored.                                                                                             |

A passed-over id costs nothing. An id of another namespace, a missing one and a malformed one answer the same, so the answer confirms nothing about a row outside the namespace. An id that is no UUID is not bound.

`estimate` holds `calls`, the number of proposals asked about, and `usd`. For each call the input is the characters of the system text and of the prompt the worker would send, at four characters a token, and the output is the whole output limit of the call, so the estimate leans high. The price is the deployment's model's in the price table; for a model the table does not hold `usd` is null and `priced` is false. The estimate is not compared with what is left of the curator's share of the cap: the worker reads the cap before each call and stops there. `starts_within_s` is 300, the worker's tick.

With `dry_run` false and nothing to ask the call answers `state: "nothing_to_ask"` and writes nothing. Otherwise it takes the namespace's lease without waiting, for at most 30 s. A lease a pass or the worker holds answers 503 `OVERLOADED` with `retry_after_s` 5. Under the lease it reads the mode and the newest request row again, as of every write that landed, and refuses as above when either changed, so two filings at once leave one row. It then writes the filed version of the row under an id a second later than the newest request's at the least, and answers `state: "queued"` with the row's id as `request_id`. The plan and the filed request can differ, because each call plans again: a proposal decided in between is passed over, and one whose opinion a newer guide revision no longer covers is asked about. A caller that files only the ids its plan answered under `asked` asks about no proposal the plan passed over, as the dashboard's dialog does. The call answers what it filed.

A filed request leaves one row of the audit log, `curator.opinions_request`, with the caller as actor and a subject of the request's id, `asked`, `passed_over`, `estimate_calls`, `estimate_usd` and `priced`: counts, and no id of a proposal. A plan leaves none.

On the dashboard, the Proposals tab's selection bar offers "Get opinions…", a proposal's review offers "Get an opinion", and the tab shows the state of the namespace's newest request ([dashboard](../features/dashboard.md#the-review-queue)). From a terminal, `loom curator opinions` names the proposals by key and files the request with `--apply` ([what a namespace needs from a person](../guides/without-the-dashboard.md#what-a-namespace-needs-from-a-person)).

### Bounds of the pass

| Bound                                             | Value                                                                                                                                                                                                                                                                                                                        |
| ------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Namespaces a tick selects                         | 5,000. A deployment with more notes a failed leg on every tick, and the namespaces past the bound get no pass. On a cell, a suspended org's namespaces are left out of the read and take no slot; a deleted org's rows still take slots until `loom org erase` removes them.                                                 |
| Pass rows the dueness reads                       | Two cadences back, 200 namespaces a statement, 4 rows a namespace. A read that fills is repeated a namespace at a time.                                                                                                                                                                                                      |
| Time a pass has                                   | 120 s, checked before each step.                                                                                                                                                                                                                                                                                             |
| Time a tick starts passes for                     | 720 s. The supervisor cuts a tick at 900 s, which leaves the last pass its 120 s.                                                                                                                                                                                                                                            |
| Passes at once                                    | One a namespace, by the lease, and one after another inside a tick.                                                                                                                                                                                                                                                          |
| Finding reports a pass                            | Three, side by side, none started after 30 s of the pass.                                                                                                                                                                                                                                                                    |
| One finding report                                | 10 s, so the reports end 40 s into the pass at the latest, before the model step's own start bound.                                                                                                                                                                                                                          |
| Model calls a pass                                | 20, one at a time, none started after 60 s of the pass. Three in a row that raised or ran out of time end them.                                                                                                                                                                                                              |
| One model call                                    | 60 output tokens, a proposal text of 2,000 characters, and 15 s for the client's retries and fallback model together.                                                                                                                                                                                                        |
| Questions a pass decides                          | 20: at most 10 open missing-knowledge reports, then the most asked gaps, with 4 passages a question; none is started after the pass's 120 s.                                                                                                                                                                                 |
| Model spend in a namespace                        | `LOOM_CURATOR_CAP_SHARE` of its daily cost cap, read before every call of the model step and of the draft step: at most one call, and the embedding of one drafted answer, past the share. The walk reads it once, before its first question: at most the embeddings of 20 questions past the share.                         |
| Opinions the step compares                        | The namespace's last 100 pass rows and, in a range and a statement of their own, its last 100 request rows, and `LOOM_MEMORY_PROPOSALS_SCAN_CAP` pending proposals without their value. The step reads both ranges as of every write that landed, so the pass of a tick sees the opinions a request of the same tick stored. |
| Request rows a tick reads                         | The newest 5 of each namespace that were filed in the last day, 200 namespaces a statement, and those of one namespace again under its lease.                                                                                                                                                                                |
| Requests a tick serves                            | One a namespace, none started after the tick's 720 s.                                                                                                                                                                                                                                                                        |
| Time a request waits for a worker                 | 1,200 s: the worker's tick of 300 s and the supervisor's bound of 900 s on a tick. Past it the request reads `expired`.                                                                                                                                                                                                      |
| Model calls a request                             | 20, the proposals it names, one at a time, none started after 60 s from the take, under the bounds of a pass's model step.                                                                                                                                                                                                   |
| Drafting calls a pass                             | 5, one at a time, none started with less than 30 s of the pass's 120 s left.                                                                                                                                                                                                                                                 |
| One drafting call                                 | 900 output tokens, the passages of one revision of one document, 4 at the most, and 30 s for the client's retries and fallback model together.                                                                                                                                                                               |
| A drafted answer                                  | 600 characters, resting on 1 to 5 quotes of 20 to 300 characters each.                                                                                                                                                                                                                                                       |
| Drafts that wait for review                       | 20 a namespace. No call is made at 20, which one statement that counts at most 21 rows reads before the step and before every call.                                                                                                                                                                                          |
| Material the draft step compares                  | The `shown` entries of the namespace's last 30 pass rows.                                                                                                                                                                                                                                                                    |
| Reported facts the correction step walks          | The namespace's first 20 reported targets, the memory rows among them.                                                                                                                                                                                                                                                       |
| Corrections a pass opens                          | 2, none with less than 30 s of the pass's 120 s left.                                                                                                                                                                                                                                                                        |
| One correction call                               | 1,500 output tokens, a fact of 2,000 characters, the first 600 characters of the report's words in the search, the passages of one revision of one document, 4 at the most, and 30 s for the client's retries and fallback model together.                                                                                   |
| A proposed correction                             | 2,000 characters, resting on 1 to 5 quotes of 20 to 300 characters each.                                                                                                                                                                                                                                                     |
| A prepared correction's limits                    | An idle limit of 900 s, and a spend limit of 1 USD or what the curator's share of the cap leaves when that is less. 20 attempts for one report and fact.                                                                                                                                                                     |
| Wait for a candidate's claim and the writer lease | 2 s each, inside the pass's 120 s.                                                                                                                                                                                                                                                                                           |

### Limits of the pass

- A count is cut at 20 for a list section: a pass says that a section has findings, and `curator.status` lists them.
- The counts include a fact that changed between the section's read and the report's citation read, which `curator.status` leaves out of its list.
- A pass reads with no caller, so its `stale` count includes a link into any repository of the org, where `curator.status` lists only those its caller may read.
- Cadence is one setting for the deployment. No namespace has a schedule of its own, and no operation starts a pass on demand. Opinions on chosen proposals can be asked for with `curator.opinions_request` ([filing a request](#filing-a-request)).
- Pass rows follow the run ledger's retention.
- A stored finding count is the number its op answers at default inputs: a worklist kind's count is cut where the op's is, and a day whose pass ran on a build without the table has no row.
- A namespace with no daily cost cap, of its own or the deployment's, has no share to spend: its model calls are bound by the 20 a pass and the cadence.
- An opinion older than the namespace's last 100 passes, or one a request stored that is older than its last 100 requests, is asked again and no longer served.
- A request's row is not served by `run.get`, `run.reliance` and `run.list`: its state is on `curator.status`, which a namespace's administrators read.
- A request is not cancelled by an operation. It ends before a call when the namespace's mode leaves `assist`, the org's model calls are switched off or the curator's share of the cost cap is spent.
- A proposal past the newest `LOOM_MEMORY_PROPOSALS_SCAN_CAP` pending ones gets no opinion until the queue shortens.
- A proposal whose call fails or answers outside the sets is not asked about again in the pass. Later passes ask again, after the proposals no pass took up. One that never gets an answer therefore costs a call in every pass that has a place left for it.
- The model reads the first 2,000 characters of a proposal, and the guide whole.
- A question's code is that of one pass: the next pass decides it again. What is stored for a question is its code and, once the draft step decided it, the hash of the material it was decided on.
- The citation check does not prove that a drafted answer follows from its quotes ([the draft step](#the-draft-step)): the review is the control for that.
- An answer is drafted from one document. A question whose answer is spread over several documents gets `answer_none`, or an answer from the one ranked first.
- A question decided on some material is asked about it again once that entry is older than the namespace's last 30 pass rows.
- The walk reads the latest gap build, which the gap worker makes once a day. A question first asked after that build is not decided until the next.
- A namespace with more than 10 open missing-knowledge reports has each read on the days its hash puts it among the 10. A report can wait several days for its first read, and a pass does not prefer a report no pass has read.
- A report's draft answers the report's first 600 characters. What a reporter wrote after them is read for sensitivity alone.

## Whether the pass runs

Every answer of `curator.status` holds seven fields besides its sections, whatever `sections` asks for: `mode`, `state`, `next_due_at`, `last_pass`, [`setup`](#what-the-curator-needs), `mirrored_source` and `mirrored_source_note`. They say whether the scheduled pass runs in the namespace, when the next pass is due, how the newest one ended, what the curator needs there and [which searches its question walk counts](#questions-in-a-mirrored-namespace). They are computed on the call and stored nowhere.

`mode` is the word the namespace's registry row holds, as a pass reads it: `off` for a namespace that set none, is not active or is not of kind `memory`.

`state` is the first row of this table that holds:

| `state`          | When                                                                                                           | What the surfaces say                                                                          |
| ---------------- | -------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| `off`            | The mode is `off`.                                                                                             | No scheduled pass reads the namespace. The findings are computed on every call in either mode. |
| `deployment_off` | The mode is on, and `LOOM_CURATOR_ENABLED` is off or a live replica is below the migration that adds the mode. | An operator has not turned the curator on for this deployment.                                 |
| `waiting`        | The namespace has no pass.                                                                                     | The first pass is due at `next_due_at`.                                                        |
| `overdue`        | `next_due_at` is more than 600 s in the past.                                                                  | The worker is behind or stopped.                                                               |
| `failed`         | The newest pass's `status` is `failed`.                                                                        | The last pass failed, with its `outcome`.                                                      |
| `ok`             | None of the above.                                                                                             | When the next pass is due, and how the last one ended.                                         |

- A mode this build does not know, which a later build stored, is on: the pass runs it as `findings`.
- 600 s is two ticks of the worker, so one slow tick is not reported.
- A fleet that cannot be read counts as below the migration: the state is `deployment_off`, never `ok`.
- `overdue` is decided before `failed`: once a pass is late, that none followed says more than how the last one ended.
- A pass that is still running is the namespace's pass: the state is `ok` until the pass after it is late.
- The state does not read the namespace's classification. A restricted namespace whose passes are skipped while `LOOM_RESTRICTED_SERVE` is false reads `waiting`, or `overdue` once its newest pass is a cadence old.

`next_due_at` is the newest pass's start plus `LOOM_CURATOR_CADENCE_SECONDS`, or the time of the call for a namespace with no pass. It is `null` when the state is `off` or `deployment_off`, where no pass will run. The next tick runs [an abandoned pass](#an-abandoned-pass) again, and the pass of a namespace set to `assist` whose newest pass ran in another mode, before the time this field names.

`last_pass` is the namespace's newest pass, whatever the mode is now, or `null` for a namespace with none:

| Field                                           | From                                                                                                                                                                                                                                                                                                                               |
| ----------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run_id`, `started_at`, `status`, `duration_ms` | The pass row's own columns, as `run.list` serves them. `duration_ms` is the time from the pass's start to the write that closed its row, 0 while it runs.                                                                                                                                                                          |
| `outcome`, `mode`, `counts`                     | The row's `metadata`: how the pass ended, the mode it ran in and what it counted by section.                                                                                                                                                                                                                                       |
| `model`, `llm_calls`, `spend_usd`               | The row's `metadata`: how [the model step](#the-model-step) ended, the calls it made and what they cost. `not_called`, 0 and 0 for a pass in another mode.                                                                                                                                                                         |
| `questions`                                     | The row's `metadata`: one entry for each code of [the question walk](#the-question-walk) that holds a question, and for `draftable` always, with `code`, `title` and `count`, `draftable` first. Empty for a pass whose walk did not run.                                                                                          |
| `corrections`                                   | The row's `metadata`: one entry for each code the correction step counted a reported fact under ([prepared corrections](#prepared-corrections)), with `code`, `title` and `count`. A code with no title of its own, the reason of a cancel or of a refused plan, is its own title. Empty for a pass that took up no reported fact. |

A row whose metadata is not a JSON object answers with the row's columns, an empty `outcome` and `mode` and no count, and so does a value of another type for its field. Neither fails the call.

The state costs two reads, the registry row and the namespace's newest pass row, beside the reads of [`setup`](#what-the-curator-needs), whose `deployment_on` and `fleet_ready` entries decide `deployment_off`. The pass row is read through [the statement every read of a pass uses](#the-pass-row), so a caller's row under a pass-shaped id is never the last pass.

| Surface      | What it shows                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Command line | `loom curator status` prints the state line first, then one line for each unmet entry of `setup` the namespace's mode needs, then the last pass, the model line and the questions line of a pass in `assist` mode, the [mirrored-source lines](#questions-in-a-mirrored-namespace) and the budget line of a namespace in `assist` mode, then the findings and one line an opinion: the verdict's title, the reason's title and the proposal's key. When an opinion is withheld it then prints `needs a new opinion:` with the count of `proposals.opinion_withheld`, and one line an entry: its title and the proposal's key. A list of findings or opinions as long as `limit` has a line before its first entry that says how many entries are shown and that there may be more, and a list of reported documents that long has that line after its last entry; when the answer holds the `proposals` section, an opinion list says instead how many of its total it shows, and prints no such line when it shows them all. Then come the [stewardship](#stewardship) lines: the items that wait by state, the reminder's inbox and the newest reminder with its posting time, its task id and the `loom tasks` commands that read it and, while it waits, close it. Under the proposals line it prints what was accepted and rejected in the last 7 and the last 30 days and the decisions against the model's opinion, and under the drafts line the drafts accepted, rejected and rewritten in the last 30 days. A draft's line starts with its id. `--section` and `--limit` send `sections` and `limit`. |
| Dashboard    | The **Scheduled pass** card of the **Curator** tab, above the findings, with the unmet entries under the state ([the dashboard tab](#the-dashboard-tab)).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |

A server on a build without these fields sends none of them. The command line and the tab then show the findings alone, and an answer without `setup` or `budget` lists no entry and no amount.

## What the curator needs

`setup` lists every prerequisite of the curator in the namespace, each once, with whether it is met now. It is computed on every call, in every mode, so an admin reads why no pass ran or no opinion was given, and what is still missing before a mode is set.

| Field        | Meaning                                                                                                                                                                                                                                                                      |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `code`       | The prerequisite, from the table below.                                                                                                                                                                                                                                      |
| `title`      | What it is, in words.                                                                                                                                                                                                                                                        |
| `needed_for` | `pass` for one the scheduled pass needs, `opinions` for one the model step needs besides, `drafts` for one a question needs to be counted as `draftable` or to be drafted, `repeated_questions` for one only a repeated question needs: a report is drafted from without it. |
| `met`        | Whether it holds now. One that cannot be read is not met.                                                                                                                                                                                                                    |
| `changed_by` | Who can change it: `operator`, `org_admin` or `namespace_admin`.                                                                                                                                                                                                             |

| `code`             | Needed for           | Who changes it    | Met when                                                                                                                 |
| ------------------ | -------------------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `deployment_on`    | `pass`               | `operator`        | `LOOM_CURATOR_ENABLED` is set.                                                                                           |
| `fleet_ready`      | `pass`               | `operator`        | Every live replica has the migration that adds the mode.                                                                 |
| `mode`             | `pass`               | `namespace_admin` | The namespace's mode is not `off`.                                                                                       |
| `restricted_serve` | `pass`               | `operator`        | The namespace is not restricted, or `LOOM_RESTRICTED_SERVE` is set.                                                      |
| `provider`         | `opinions`           | `operator`        | The deployment has a model provider.                                                                                     |
| `model_on`         | `opinions`           | `org_admin`       | The org's model calls are switched on.                                                                                   |
| `under_cap`        | `opinions`           | `namespace_admin` | The curator's share of the namespace's daily cost cap is unspent, and so is the cap. A namespace without a cap meets it. |
| `guide`            | `opinions`           | `namespace_admin` | The namespace has a guide.                                                                                               |
| `gaps_on`          | `repeated_questions` | `operator`        | `LOOM_KNOWLEDGE_GAPS_ENABLED` is set.                                                                                    |
| `capture_on`       | `repeated_questions` | `namespace_admin` | The namespace's capture level is not `off`.                                                                              |
| `shared_documents` | `drafts`             | `namespace_admin` | The namespace holds a current document written for no one user (`user_id` is `-`).                                       |
| `under_draft_cap`  | `drafts`             | `namespace_admin` | Fewer than 20 drafted answers wait for review in the namespace.                                                          |

Each entry is the answer of one function of `server/memory/app/curator_gates.py`, and the worker's tick, the pass, the model step, the question walk and the draft step call the same function before they act. The list is therefore what the worker reads, not a second account of it. The `deployment_on` entry is whether the worker supervisor starts the worker: whether its row of the worker registry is enabled, which the deployment's switch decides.

- A guide that cannot be read leaves its entry unmet and fails nothing else when no section asked for reads the guide as well: the other entries, the state and the sections still answer, and the answer names the entry in `degraded` (`curator.status: prerequisite_unread`, with its code). `primer` reads the guide, and so do `proposals` and `opinions` in a namespace in `assist` mode with a pending proposal a model may be sent: a call that asks for one of them fails. A registry row that cannot be read fails the call, because the state reads it too. Any other read that fails leaves its entry unmet and names nothing in `degraded`.
- An entry is about now. How a pass that ran earlier ended is in `last_pass`, whose `model` holds `no_provider`, `off` or `over_cap` for a model step one of these stopped, and `not_called` for a namespace without a guide.
- The model step has two conditions that are not entries: a mode of `assist`, which the `mode` field says, and a namespace whose name is not reserved, which no setting changes.
- A mirrored document source is no entry, because it stops no question: it decides which searches the walk counts, and the answer says it in `mirrored_source` ([questions in a mirrored namespace](#questions-in-a-mirrored-namespace)).
- [The question walk](#the-question-walk) needs `model_on` and `under_cap` besides its `drafts` entries, and `gaps_on` and `capture_on` for a gap alone, because its search embeds the question. [The draft step](#the-draft-step) needs `provider`, `model_on` and `under_cap` besides, and every live replica at the migration that adds `evidence`, which is no entry: it holds once an upgrade is finished. An entry needed for `drafts` or `repeated_questions` stops no pass and no opinion.
- The command line and the **Curator** tab list an unmet entry only where the stored mode needs it: none while the mode is `off`, the `pass` entries in any other mode, and the `opinions`, `drafts` and `repeated_questions` entries in `assist`, the last worded as needed for a draft from a repeated question. The settings dialog, where an admin is choosing `assist`, lists every unmet entry but `mode`.

## Drafted answers

A draft is an answer the curator wrote, from one shared document, to a question several people asked or to an open missing-knowledge report. Until a person accepts it or rewrites it, it is text nobody has reviewed, so only the namespace's administrators read it. It is stored as a candidate of the [learnings review queue](../features/memory/procedures-and-learnings.md#learnings-review-queue) with `source_kind` `curator_draft`, and never as a memory row: no memory read, search or count holds it, and `memory.proposals` does not list it, because the proposal policy, the advice and the suite checks judge proposals and a draft is judged on the document it cites. This section describes the candidate, its review and the fact it becomes. [The draft step](#the-draft-step) of a pass writes it. An open draft is listed on [the namespace's worklist](../features/namespaces-and-sharing.md#drafted-answers-in-the-worklist) to its administrators, without its text.

In a namespace with a mirrored document source, a draft of a repeated question answers one people asked through `memory.search` over HTTP, an SDK or the CLI. A question asked through the MCP search tool, `knowledge.search` or the assistant read the mirror, records no miss and is never drafted ([questions in a mirrored namespace](#questions-in-a-mirrored-namespace)).

### The candidate

| Column               | Holds                                                                                                                                                                                                 |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory_key`         | The key the fact is written under, `curator/gap/<k>` or `curator/report/<k>`.                                                                                                                         |
| `proposed_value`     | The drafted answer.                                                                                                                                                                                   |
| `source_resource_id` | The gap the draft answers, or `report:` and the id of the report it answers.                                                                                                                          |
| `evidence`           | A pointer as JSON, never a quote or a passage: the `kind`, `key`, `version` and `sha256` of the shared document the draft cites, the keys to `recheck`, and the `run_id` of the pass that drafted it. |

`learnings.list` lists a draft only to a caller with the admin role on the namespace. For every other caller the row is absent from the list and from the counts of `learnings.quality`, and `memory.lineage` names no such candidate. The filter is part of each statement, so it applies before a limit or a count. An administrator's entry carries `content_sha256`, the server's hash of the drafted answer, and `evidence`, the pointer. No column of a report's draft holds a word of the report: the draft names it by id, and the report stays in `loom.knowledge_reports`, served as [a report is](knowledge-reports.md). An administrator whose grant is revoked stops reading drafts when the replica's grant cache refreshes, as for every read that needs the admin role.

### The review

`learnings.review` decides a draft. The operation needs the admin role, and a draft answers 404 `RESOURCE_NOT_FOUND` to a caller the namespace does not admit as an administrator, as a candidate that does not exist does.

| Decision  | Who                                                                          | What it needs                                                                                                                                                                                             |
| --------- | ---------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `promote` | A person who administers the namespace, signed in under their own name.      | `approved_sha256` equal to the `content_sha256` the list served. An empty or different hash answers 409 `PRECONDITION_FAILED`, which does not return the stored hash. `destination` is `memory` or unset. |
| `reject`  | Any caller with the admin role on the namespace, a service account included. | Nothing: `approved_sha256` is ignored.                                                                                                                                                                    |
| `rewrite` | A person who administers the namespace, signed in under their own name.      | `value`, the reviewer's own text of the fact: not blank and at most 2,000 characters. `approved_sha256` and `destination` as for `promote`: the hash is of the draft the reviewer read. No `reason`.      |

- A service account that promotes or rewrites is refused with 403 `AUTH_INSUFFICIENT`.
- A rewrite stores `value` as the reviewer's fact ([the fact](#the-fact)) and closes the draft, whose text is never served. A `value` that is the draft's own text answers 422 `VALIDATION_FAILED` with `reason: "same_as_draft"`, whatever state the draft is in: accept the draft. A `value` sent with `promote` or `reject`, a `reason` sent with `rewrite`, and a `rewrite` of a candidate that is not a draft answer 422 `VALIDATION_FAILED`.
- One review of a draft runs at a time: a second answers 503 `OVERLOADED` while the first holds the draft's claim.
- A draft is decided once ([one decision](#one-decision)). Its `promoted` or `rejected` row is what records that the question was drafted: the draft step drafts no question that has a candidate, in any status.
- Each of these refusals is raised before the write: it stores no memory row and no decision row.

The answer names what was decided as `decision`: `promoted`, `rejected` or `rewritten`. A rewrite's answer also carries `memory_id`, the id of the fact it stored. Both have a default on the wire: `decision` is empty only in the answer of a build without it, and `new_status` then says what was stored. `learnings.list` serves both on each entry: `decision` is empty while the candidate waits, and `memory_id` is set for a rewritten draft alone.

The answer of a promotion or a rewrite of a draft that answers a report names the report as `report_id`: the id the candidate stores, on the first decision and on every repeat. It is empty for a draft of a repeated question and for a rejection. The review reads no report and resolves none, so the id is served also when the report is closed or gone. Resolving the report is a second call under the reviewer's token, `knowledge.reports.update` with `action: "resolve"`, `resolution_kind: "memory"`, `resolution_key` the draft's `memory_key` and `resolution_agent` the draft's `agent`, which is [a resolve by reference](knowledge-reports.md#resolving-a-report-with-no-target): the server reads the fact at that key, refuses one that is not served to the whole namespace as accepted, and stores the revision it read. Each of the two calls is audited as its own operation and is repeated by itself.

### One decision

A rewritten draft is stored as a `rejected` row whose `decision_reason` is `rewritten:` and the id of the reviewer's fact, with the reviewer as `decided_by`. The queue has no fourth status, so a rewritten draft is filtered and counted with the rejected ones, and its question is not drafted again. Only a rewrite writes that reason: a `reason` that begins with `rewritten:` answers 422 `VALIDATION_FAILED` on every decision of every candidate.

| The draft is | `promote`                              | `reject`                               | `rewrite`                                                                                                             |
| ------------ | -------------------------------------- | -------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Pending      | Stores the draft's text.               | Stores no fact.                        | Stores the reviewer's text.                                                                                           |
| Promoted     | Answers `promoted` and writes nothing. | 409 `PRECONDITION_FAILED`              | 409 `PRECONDITION_FAILED`                                                                                             |
| Rejected     | 409 `PRECONDITION_FAILED`              | Answers `rejected` and writes nothing. | 409 `PRECONDITION_FAILED`                                                                                             |
| Rewritten    | 409 `PRECONDITION_FAILED`              | 409 `PRECONDITION_FAILED`              | Answers `rewritten` and the fact's id when `value` is the text that fact still holds, else 409 `PRECONDITION_FAILED`. |

A promotion and a rewrite of one draft sent together leave one fact: one of them holds the draft's claim, and the other answers 503 `OVERLOADED` or, once the first is recorded, 409.

### The review in the dashboard

The **Learnings** tab of the **Review queue** reads the [`drafts`](#drafts) section for a caller with the admin role: one call beside the list's, with `sections: ["drafts"]` and the `candidate_ids` of the drafts it lists.

- A draft's row opens with its key, the badge **Curator draft** and the question on one line, or "The question is no longer kept". A report's draft reads "Answers a missing-knowledge report" there.
- The key opens the review in the row: the question, the drafted answer, the passage under "Quote found in the document" with each quote marked, the document, its revision, who wrote it and when. All of it is drawn as plain text: no markup is rendered and no link is followed.
- A `not_in_cited_revision` verdict and an `unchecked` one with the reason `missing` read "The evidence is gone" and tell the reviewer to reject. `superseded` reads that the document changed since the draft. Any other `unchecked` shows the check's reason code.
- The review of a report's draft shows the report in place of the question, under "Answers a report": its text, who filed it, its state and a link that opens it in the **Reports** tab. The page reads it with `knowledge.reports.get` when the review opens, and draws it as plain text. A report that no longer exists reads "The report is gone", and a read that fails says so with **Retry**.
- **Accept** sends the `content_sha256` the list served as `approved_sha256`. It is unavailable when the section's hash differs from the list's, which means the text changed between the two reads, for a caller who is not signed in as a person, and for a report's draft while the report's words are not shown: a reviewer accepts an answer only beside what it answers.
- **Reject** needs a reason, which the review records. The field says that a rejection cannot be undone, and no second dialog asks.
- **Rewrite** opens the field **Your text**, filled with the drafted answer, with **Save rewrite** and **Cancel** in place of the three decisions. **Save rewrite** sends the text as `value` with the `content_sha256` the list served. It is unavailable, with the reason, while the text is blank, is the draft's own text or is longer than 2,000 characters, and wherever **Accept** is. A refusal keeps the field open with the text in it.
- A rewritten draft is listed under **Rejected or rewritten** as "Rewritten" with who decided it and **Open the fact**, which reads the fact by the `memory_id` the list served and opens it in the inspector. A fact that is deleted since reads "The fact is no longer stored."
- While the report a draft answers reads `open` or `taken`, the review shows the tick **Resolve the report with this fact**, on at first. With the tick on, **Accept** and **Save rewrite** send the review and, once it succeeded, the resolve, with the version of the report the review read as `expected_version` and no `resolution_revision`. The report is the one the reviewed draft names, so the resolve is sent also when the review's answer carries no `report_id`. A report in any other state, one that is gone and one that was not read get no tick, and **Accept** then sends the review alone. Neither decision is available from a press until its calls have ended and, once the decision is written, until the list has been read again: a second press would repeat the resolve at the version read before the first. An acceptance that sent the resolve reads the report again, so a draft the list still holds is reviewed beside the report as it is, with no tick once the report is resolved.
- When both calls succeed the page says "The draft is accepted and the report is resolved.", or "The draft is rewritten and the report is resolved." after a rewrite, whose notices say "rewritten" where an acceptance's say "accepted". When the review fails, nothing else is sent. When the resolve fails, the draft stays accepted and a notice at the top of the tab says "The draft is accepted. The report is still open:" with the reason, a link that opens the report and **Try again**. The reason is the dashboard's words for the refusal's `reason` code, the server's message for a refusal with no code the page knows, the server's message with its retry line for an answer that says to retry later, "The report changed since it was read." for a version conflict, and "The report is gone." for a report that no longer exists, which offers no further try. **Try again** reads the report first: one that reads `open` or `taken` is resolved at the version just read, and one in another state is named, with no further try. The page holds the notice and stores nothing: the notice is there again when the tab is opened after another one, and after a reload the report is resolved from the **Reports** tab.
- A draft the section did not list is drawn as any other candidate, with no review to open, and so is every draft while the call runs, when it fails and against a server on a build without the section. **Promote** on such a row is unavailable, with the reason that the draft's evidence has not been read: an acceptance sends the hash of the text read in the review. **Reject** stays.

### The fact

A promotion writes the draft through `memory.set` as the curator's namespace-wide row and then records the decision:

| Field                   | Value                                                                                  |
| ----------------------- | -------------------------------------------------------------------------------------- |
| Identity                | `(org, namespace, loom-curator, -, -)` under the draft's `memory_key`, type `semantic` |
| `actor`                 | The reviewer, from the review's token: accepting the draft is the reviewer's write.    |
| `source_class`          | `derived`                                                                              |
| `source_trace`          | `curator:<candidate_id>`                                                               |
| `source_resource_id`    | The `key` of the cited document.                                                       |
| `grounding`, `evidence` | `cited` and the reference to the cited document. No `memory.set` body sets either.     |
| Precondition            | `if_match_sha256: absent`: the write lands only where no live row holds the key.       |

The reference is the draft's pointer in the shape every `cited` row stores, `{"citations": [reference]}`: the document's `kind`, `namespace`, `key` and `version`, the hash of the text the quotes stand in (`sha256`), the hash the document's row stored (`doc_sha256`), where each quote stands (`recheck`) and `missed`, which is 0. It holds no quoted text, and the pass that drafted the answer stays on the candidate. A draft made by a build that stored no `doc_sha256` becomes a `cited` fact whose reference has none: the [`stale` section](#a-cited-document) does not judge it.

A rewrite writes the same row with two differences: the value is the reviewer's `value`, and `source_class` is `asserted`, because the text is a person's own statement and not one derived from the draft. The identity, the key, the trace, the cited document and the precondition are the draft's, so the fact goes [stale with its document](#a-cited-document) and a redaction of it blanks the draft, as for an accepted one. The decision row is written after the fact, with the fact's id in its reason.

A `memory.bulk_set` entry sets `grounding` and `evidence` on the row it writes, so neither column proves that a review accepted a row.

A refusal of the write, of a promotion or of a rewrite, leaves the draft pending and records no decision:

| The write is refused by                                                                                                                                 | The review answers                                 |
| ------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------- |
| A row now under the key                                                                                                                                 | 409 `PRECONDITION_FAILED`                          |
| A row under the key that is locked `read_only` and holds another text                                                                                   | 423 `LOCKED`                                       |
| A blacklisted value                                                                                                                                     | 422 `BLACKLISTED`                                  |
| A conflict with a pinned fact                                                                                                                           | 409 `PINNED_CONFLICT`                              |
| A text that is, or contains, a value deleted from a namespace-wide row (`user_id` `-`) of the namespace, or a value an erasure of the namespace removed | 422 `VALIDATION_FAILED` with `reason: "forgotten"` |
| A text that a row of the namespace already states                                                                                                       | 409 `PRECONDITION_FAILED`                          |

Deleting an accepted fact makes its text a deleted value ([refusal](../features/memory/conflicts-and-refusal.md#refusal-the-blacklist)), so a later draft that restates it is refused: reject that draft.

`memory.set` merges a text that a row already states into that row and stores nothing under the draft's key. The review's answer names that row's key when the reviewer may read it. The merge itself is recorded: it adds one `conflict.merge` count to `loom.memory_drops`, and under the `auto_reinforce` [conflict policy](../features/memory/conflicts-and-refusal.md#namespace-conflict-policy), the default, it records one `evidence` usage event on that row when the reviewer may read it. A repeat of the promotion records both again.

None of these refusals keeps the lease that serializes the private candidate writes of the org, so the next review, redaction or erasure proceeds at once. A review that stopped after the write and before the decision row completes on a repeat: a live row of the curator that carries the draft's trace and content hash is taken as written, and the repeat records the decision without a second write. A rewrite that stopped there completes on a repeated `rewrite` with any text a rewrite takes: the draft closes on the fact the first write stored, whose id and text the answer's `memory_id` names, and no second version is written. Over a stopped promotion's fact a `rewrite` answers 409 `PRECONDITION_FAILED`: send `promote` to close the draft. Rejecting a draft writes no memory.

### Redaction and erasure

Redacting a version of the fact a draft became blanks that draft's candidate: its `proposed_value`, `rationale`, `decision_reason` and `evidence` in every version. The candidate is the one the row's `source_trace` names, read by id, whatever key the fact holds by then. A blanked draft answers `learnings.review` as a missing candidate does. A namespace erasure deletes every row of the namespace in `loom.learnings_queue`, drafts of every status included, in its `learnings_queue.delete` step. A candidate row of a private kind is written under the lease that step takes, so a write and the deletion never overlap. Under the Postgres authority the write holds the org's definition lock shared and each batch of the step `pg_learnings.delete` holds it alone, so they never overlap either. A draft the first boot under the Postgres authority copied from ClickHouse still has its rows there: a redaction blanks those before the Postgres row, so a failed blank leaves the Postgres text, by which the redaction's retry finds the draft again.

A report's draft leaves with its report. A user erasure deletes the reports the user filed, and its `learnings_queue.delete` step, which runs after, takes every draft whose report no longer exists: one that waits is deleted, and a decided one keeps its decision and loses its `proposed_value`. The residue census counts a report's draft that still holds text without its report, so a draft a pass stored while the erasure ran reopens the step. The draft step reads the report again before it stores a draft (step 8), and stores none for a report that is gone. The reporter's words are in the report alone: the pass row holds a keyed hash and a code. A fact a person accepted from the draft stays, as that person's write.

### Rolling back

A build without drafts lists a `curator_draft` candidate, with its text, to every viewer of the namespace. So `learnings.review` of a draft answers 503 `OVERLOADED` until every live replica has the migration that adds `evidence` ([rolling upgrades](rolling-upgrades.md), rule 104), and a rollback below this build is not supported while a `curator_draft` row of any status exists. Rejecting the drafts does not make a rollback safe: a rejection keeps the draft's text on its status row. Before a rollback:

1. Set `curator_mode` to `off` in every namespace, and let the reviews in flight end.
2. Delete the drafts, and check that none is left:

   ```sql
   ALTER TABLE loom.learnings_queue DELETE WHERE source_kind = 'curator_draft' SETTINGS mutations_sync = 2;
   SELECT count() FROM loom.learnings_queue WHERE source_kind = 'curator_draft';
   ```

3. Roll back.

A fact a draft became is an ordinary memory row. It stays, and the older build serves it as it serves any fact.

A build without the `rewrite` decision answers it 422 `VALIDATION_FAILED` and writes nothing. It reads a rewritten draft as a rejected one, with the `rewritten:` reason as its text: it refuses to promote it, and a repeated rejection changes nothing. Its answers carry no `decision` and no `memory_id`. It stores a `reason` that begins with `rewritten:` as any other reason, so while such a build serves, an administrator's rejection can make a draft read as rewritten. A build with the [`drafts`](#drafts) counts then counts that draft under `rewritten_30d` and not under `rejected_30d`. The count names no fact, and the fact such a reason names is opened under the caller's own token, so nothing is disclosed. The reviewer's fact is served by both builds.

## Source entry points

- `server/memory/api/ops_curator.py` (`curator_status`), `server/memory/api/models_curator.py`: the operation and its wire models.
- `server/memory/app/curator_status.py` (`handle_curator_status`): the sections and the findings.
- `server/memory/store/curator.py`: the statements of the sections, and `SCAN_CAP`.
- `server/memory/store/receipt_reads.py` (`broad_readers`, `BREADTH_MAX_ROWS`, `BREADTH_MAX_SECONDS`) and `server/memory/app/receipt_reads.py` (`broad_readers`): the breadth read of the `pin` section, its bounds and its window. `server/memory/app/served_reads.py` (`RECALL_OPS`): the operations it counts.
- `server/memory/store/reads.py` (`statuses_by_ids`): the current status of each id with a harm report.
- `server/knowledge/app/report_counts.py` (`open_report_counts`, `reported_targets`): the open reports of the `flagged` section. `server/memory/app/curator_status.py` (`_reported`) and `server/memory/store/curator.py` (`rows_by_identity`): the facts they name. `server/memory/domain/curator.py` (`PROBLEM_REPORTED`): the code.
- `server/knowledge/app/corrections.py` (`newest_for_reports`) and `server/knowledge/store/corrections.py` (`newest_by_reports`): the newest correction on each listed report. `server/memory/app/curator_status.py` (`_corrections`): when the read is made and what a failed one serves.
- `server/memory/domain/curator.py`: the section names, the codes and their titles, the thresholds of the pin findings (`PIN_MIN_DAYS`, `PIN_WINDOW_DAYS`, `PIN_MIN_READERS`, `UNPIN_UNUSED_DAYS`), the code and title of a pin section that counted no readers (`BREADTH_UNREAD`) and the order pins over the budget are lifted in (`over_budget`).
- `server/memory/domain/context_layout.py`: the startup budgets, the token estimate (`tokens_of`) and the guide's item in the startup context (`guide_item`).
- `server/identity/app/namespace_guide.py` (`current_guide`): the guide the primer measures.
- `server/memory/app/code_link_reads.py` (`stale_links`): the stale link read.
- `server/memory/app/curator_citing.py` (`stale_citing`), `server/memory/store/curator.py` (`citing_rows`, `cited_evidence`), `server/knowledge/app/document_state.py` (`head_states`) and `server/memory/domain/curator.py` (`citation_state`): the facts whose cited document changed or is gone, and the rule.
- `server/memory/app/finding_evidence.py` (`revisions_for`): the live revision and served hash of each fact a list shows.
- `server/memory/app/curator_gates.py` (`GATES`, `setup`), `server/memory/domain/curator.py` (`SETUP`, `curator_cap`): the read of each prerequisite, the entries and the curator's share of the cap.
- `server/observability/budget.py` (`budget_snapshot`, `namespace_over_cap`): the cap and the spend the `budget` section and the `under_cap` entry read.
- `sdk/python/loom/cli_curator.py`: the commands.
- `frontend/src/views/admin/Curator.tsx`, `frontend/src/api/curator.ts`: the dashboard tab and its client. `frontend/src/views/Runs.tsx`: the Runs page the tab's **Pass history** opens.
- `frontend/src/components/CuratorSetup.tsx`: the unmet entries and the allowance, as the tab and the settings dialog word them. `frontend/src/flows/NamespaceCuratorControl.tsx`: the mode control of the settings dialog and its note. `frontend/src/views/admin/Proposals.tsx` (`ProposalOpinion`, `ProposalFacts`): the opinion on a proposal's row and in its review.
- `server/identity/app/namespace.py` (`registry_row`, `refuse_curator_mode`): the mode on the registry row and its refusals.
- `server/knowledge/app/sources.py` (`is_personal_namespace`): the rule for a person's own namespace.
- `server/memory/domain/curator.py` (`Mode`, `stored_mode`, `CURATOR_MODE_MIGRATION`): the modes, the read of a stored one, and the number of the migration that adds the column.
- `server/memory/workers/curator.py` (`run_pass`): the tick and the pass.
- `server/memory/app/curator_status.py` (`count_sections`): what a pass stores of each section.
- `server/memory/app/finding_counts.py` (`reports`, `fold`): the three reports of a pass and what is kept of their answers. `server/memory/domain/finding_counts.py` (`Counts`): the counts of one pass. `server/memory/store/finding_counts.py` (`store`): the insert into `loom.namespace_finding_counts`.
- `server/memory/app/curator_gates.py` (`counts_ready`), `server/memory/domain/curator.py` (`FINDING_COUNTS_MIGRATION`, `FINDINGS_START_SECONDS`, `REPORT_SECONDS`): the fleet gate of the finding counts, the number of the migration that adds their table, and the bounds of the reports.
- `server/memory/domain/curator.py` (`run_state`, `pass_facts`, `OVERDUE_SECONDS`) and `server/memory/app/curator_status.py` (`_running`): the state, the time the next pass is due and the last pass.
- `server/memory/store/curator.py` (`opted_in`, `pass_mode`): the namespaces a pass may read, and one namespace's mode.
- `server/tasks/app/run.py` (`open_pass`, `close_pass`, `pass_rows`) and `server/tasks/store/runs.py` (`pass_rows`): the pass row and the one statement that reads it.
- `server/tasks/domain/session_runs.py` (`PASS_VERSION_BASE`, `pass_run_id`): the version floor and the id.
- `server/memory/workers/curator.py` (`_serve_requests`, `_request`, `_taken_request`): the requests a tick serves, what it does with a namespace's open ones, and the model step of the one it takes.
- `server/tasks/app/run.py` (`open_request`, `take_request`, `close_request`, `request_rows`) and `server/tasks/store/runs.py` (`request_rows`, `NOT_A_REQUEST`, `NOT_A_CURATOR_ROW`): the request row, the one statement that reads it, and the predicates that keep it out of `run.list` and both of the worker's rows out of the reads that count an agent's work.
- `server/tasks/domain/session_runs.py` (`request_run_id`, `is_request_run_id`, `is_curator_run_id`): the request's id and the shapes no caller's run takes.
- `server/memory/domain/curator.py` (`request_state`, `request_facts`, `request_open_metadata`, `REQUEST_QUEUED_SECONDS`, `REQUEST_LOOKBACK_ROWS`, `REQUEST_ROWS_A_TICK`, `REQUEST_TICK_BACK_SECONDS`, `REQUEST_MODEL_TITLES`): the states of a request, what its row's metadata holds, its bounds and the words for a stop code.
- `server/memory/app/curator_status.py` (`newest_request`): the `request` of the `opinions` section.
- `server/memory/app/curator_requests.py` (`handle_curator_opinions_request`), `server/memory/app/curator_gates.py` (`first_unmet`), `server/memory/store/curator.py` (`chosen_rows`), `server/memory/app/curator_opinions.py` (`opinion_keys`) and `server/memory/domain/curator.py` (`PASSED_OVER_TITLES`, `REQUEST_STARTS_WITHIN_SECONDS`): the plan of a request, its refusals, the chosen rows, the stored opinions it reads and the words for a passed-over id.
- `server/memory/domain/curator.py` (`PASS_STEPS`, the `OUTCOME_` codes, `PASS_SECONDS`, `PASS_ABANDONED_SECONDS`, `TICK_START_SECONDS`): the steps, the outcomes and the bounds.
- `server/identity/app/restricted_access.py` (`note_worker_access`): the audit row of a pass over a restricted namespace.
- `server/memory/app/curator_opinions.py` (`run_step`, `current_opinions`, `hash_prefix`): the model step, the opinions `curator.status` serves or withholds and the keyed prefix.
- `server/memory/store/curator.py` (`proposal_decisions`, `decisions_by_people`), `server/memory/app/curator_opinions.py` (`read_lookback`, `overridden`) and `server/memory/domain/curator.py` (`OVERRIDDEN_BY`, `OVERRIDE_DECISION_ROWS`): the decision counts, the decisions of people, the stored opinions with the time they are whole from, the count of decisions against an opinion, the verdict each decision goes against and the bound of the decision rows.
- `server/memory/app/curator_questions.py` (`walk`, `draft_key`, `question_hash`): the question walk, the draft key and the hash a pass row names a question with.
- `server/memory/app/curator_drafts.py` (`run_step`, `material_hash`, `candidate`, `write`): the draft step, the hash a pass row names a question's material with, the candidate and its write. `server/memory/app/definition_queue.py` (`persist`): the write under the org's lease. `server/memory/store/learnings.py` (`open_curator_drafts`): the count of the drafts that wait.
- `server/knowledge/app/gap_drafts.py` (`eligibility`, `most_asked`): the check a gap draft and the walk share, and the gaps a walk decides.
- `server/knowledge/app/knowledge_search.py` (`shared_passages`), `server/knowledge/app/search.py` (`shared_only`): the search of the namespace's shared documents.
- `server/memory/domain/curator.py` (the `QUESTION_` codes, `QUESTION_TITLES`, `QUESTIONS_A_PASS`, `PASSAGES_A_QUESTION`, `DRAFT_KEY_PREFIX`): the codes of the walk with their titles, its bounds, and the key prefix of a drafted answer.
- `server/memory/domain/curator_prompts.py` (`PROMPT_VERSION`, `OPINION_SYSTEM`, `opinion_user`, `parse_opinion`): the prompt, the two sets of codes with their titles, the titles of a withheld opinion (`WITHHELD_TITLES`), and the parse of an answer. `DRAFT_PROMPT_VERSION`, `DRAFT_SYSTEM`, `draft_user` and `parse_draft` of the same module: the draft step's prompt and the parse of a drafted answer.
- `server/memory/store/curator.py` (`opinion_rows`, `opinion_texts`): the proposals a model may be sent, and their cut text.
- `server/memory/domain/definitions.py` (`CURATOR_DRAFT_KIND`, `PRIVATE_CANDIDATE_KINDS`, `CURATOR_DRAFT_MIGRATION`): the kind of a draft, the candidates only an administrator reads, and the number of the migration that adds `evidence`.
- `server/memory/app/curator_draft_review.py` (`require_acceptance`, `fact`, `written`, `report_of`): who may accept a draft, the fact an acceptance writes, the repeat that finds it written, and the report an accepted draft names. `server/memory/app/learnings.py` (`handle_learnings_review`): the review.
- `server/memory/app/curator_draft_status.py` (`drafts`, `evidence`): the `drafts` section and what it says of a draft's quotes. `server/memory/store/learnings.py` (`pending_curator_drafts`, `curator_draft_decisions`): the drafts that wait, and the counts of the decided ones. `server/knowledge/app/gap_drafts.py` (`kept_questions`): the questions still kept. `server/knowledge/domain/citations.py` (`joined_passages`): the excerpts as one passage.
- `server/memory/app/definition_review.py` (`redact_candidates`): the candidate a redaction blanks.
- `server/memory/domain/curator.py` (the `MODEL_` codes, `OPINIONS_A_PASS`, `OPINION_START_SECONDS`, `OPINION_LOOKBACK_ROWS`, `OPINION_TEXT_MAX`, `OPINION_CALL_SECONDS`, `OPINION_FAILURES_STOP`): the gates' codes and the bounds of the model step.
- `server/memory/domain/curator.py` (`DRAFT_CALLS_A_PASS`, `DRAFT_OPEN_MAX`, `DRAFT_CALL_SECONDS`, `DRAFT_LOOKBACK_ROWS`, `DRAFT_DECIDED`): the bounds of the draft step and the codes a pass row remembers.
- `server/memory/app/curator_corrections.py` (`run_step`): the correction step. `server/knowledge/app/corrections.py` (`open_correction`, `checkpoint_correction`, `close_correction`, `cancel_correction`, `newest_attempt`): the correction functions it calls. `server/knowledge/app/report_questions.py` (`report_words`): the words of the open reports. `server/memory/app/curator_gates.py` (`cap_left`): what the curator's share of the cap leaves.
- `server/memory/domain/curator.py` (the `CORRECTION_` codes, `CORRECTION_TITLES`, `CORRECTION_SCAN`, `CORRECTIONS_A_PASS`, `CORRECTION_MAX_USD`, `CORRECTION_IDLE_SECONDS`, `correction_facts`): the codes of the correction step with their titles, its bounds and the read of its counts. `server/memory/domain/curator_prompts.py` (`CORRECTION_SYSTEM`, `correction_user`, `parse_correction`): its prompt and the parse of an answer. `server/memory/domain/provenance.py` (`CURATOR_ACTOR`): the opener.
- `tests/unit/test_curator_modules.py`: the check that the curator's modules name no operation's handler but `memory.set`'s, called as a dry run, and the handlers of the two reports a pass counts, which write nothing, and that they call no correction function but the open, the stage, the close, the cancel and two reads, and never the module that applies a plan.

## Invariants

- The operation writes no row and calls no model.
- A statement reads one namespace, and no answer holds a value: a value is read only to hash it or to measure its length.
- A list is whole or absent: a section that could be cut answers `too_large`. Two sections say what they leave out and keep the rest: `pin`, whose readers could not be counted, says so in `partial` and lists the facts of the day rule, and `stale`, whose citing facts were not all judged, says so in `citing_unavailable` and lists its stale links and tagged facts.
- A reported fact is the accepted row at the agent, user, session and key its report names, in the namespace the call reads. What the answer holds of a report is its id and counts: no problem, correction or reason, and no address of a mirrored copy. A pass row holds nothing of a report.
- Open reports that were not read are said as `unreadable`, never as 0.
- `readers` and `sessions` are counts for every caller: no field, line or log names a reader, a token or a session. An erased reader's receipts leave the record by its erasure step, and the next answer counts without them.
- A write named in `apply` that changes or re-writes a fact's content carries the content hash a read of the fact served when the report ran, and a fact with no such hash names no such write.
- The findings name Reinforce (`memory.pin`) and its reversal (`memory.unpin`) for a person to run. The operation performs neither.
- A pin candidate is a served fact: a proposal that was not accepted is never one.
- A scheduled pass performs no belief-revision verb: it writes its own run row, an audit row for a restricted namespace, one row of finding counts, the cost events of its model calls and of its searches, and in `assist` mode one `pending` review candidate for each answer it drafts and the correction records of the plans it prepares. It writes nothing else, and it calls `memory.set` only as a dry run.
- A chat model is sent only the guide, pending proposals of the shared scope that are not `high`, the questions people keep asking, the first 600 characters of open missing-knowledge reports that do not read as `high`, the passages of shared documents that answer them, and for a [prepared correction](#prepared-corrections) a reported fact of the shared scope, the words of its report and the passages of a shared document on the subject. Each is sent inside a fence, and only while the org's model switch is on, the namespace's mode is `assist` and the curator's share of the cap is unspent. Each of the three is read before every call, and one that cannot be read sends nothing.
- A pass sends the embedder only the text of each repeated question its walk searches with, which the gap build sent it before, the first 600 characters of each open missing-knowledge report it searches with, none of a report that reads as `high`, the text of each answer it drafted, the first 600 characters of the words of a report and of the fact it names that a [prepared correction](#prepared-corrections) searches with, and the text of each correction it prepared. The walk reads the org's model switch and the curator's share of the cap once, before its first question, and the mode before each question: one that cannot be read sends nothing.
- An opinion is a verdict and a reason from closed sets. It changes no advice, no count and no decision, and no code reads it but `curator.status`.
- An opinion is served only on the content and the guide revision the model read: one on other text or under another revision is withheld with which of the two changed, and serves no verdict. A stored opinion holds no value and no plain content hash.
- An opinion is readable by whoever can read the proposal: the pass row that stores it is a run every viewer of the namespace may read, and the Runs page shows its metadata. The **Proposals** tab shows it to administrators because `curator.status` is an ADMIN op. An opinion a request stored is in a row no run operation serves, and is read through `curator.status` alone.
- The count of decisions against an opinion is a number and a time. It names no decision, opinion, person or proposal, and it changes no advice and no decision.
- A request for opinions is served by the worker alone, under the namespace's lease. It sends a model only what a pass sends, about the proposals its row names, under the gates of a pass, each read before every call. Whatever ids a row holds, the read by id answers only pending proposals of the shared scope of the row's own namespace that are not `high`.
- A request's row is the worker's own. No caller opens, closes, grades, lists or reads a run under its id, or learns from another operation that a row holds it, a row under such an id below the version floor is never read as a request, and no read of passes takes one. Its state and its opinions are served by `curator.status`, for its own namespace.
- A prepared correction changes no fact, no report and no document. Its plan is published only by a person who administers the namespace and accepts it, and the curator calls no function that applies a plan.
- A model and the embedder are sent a reported fact and the words of its report only when the fact is of the shared scope, neither is marked or reads as `high`, the org's model switch is on, the namespace's mode is `assist` and the curator's share of the cap is unspent. A pass row holds a count per code of the correction step and nothing of a fact, a report or a plan.
- A draft is read by the namespace's administrators only, in every status, and answers as a missing candidate to everyone else.
- A draft becomes a fact only when a person who administers the namespace accepts the hash of the text they were served. The fact's `actor` is that reviewer, and its `source_class` is `derived`. The curator performs no belief-revision verb: the promotion is the reviewer's Expand.
- A draft's `evidence` holds a pointer and no text of the document it cites.
- A draft is written only when each of its quotes stands in the cited revision of a shared document, `memory.set` would take it as a fact, every live replica keeps it from everyone but the namespace's administrators, and fewer than 20 drafts wait in the namespace. One question has one candidate.
- What a model wrote for a draft reaches one place: the text of a candidate an administrator reads. A pass row holds a code and a keyed hash for a question, and no word of the answer.
- A prerequisite is read by one function, which the worker, the model step, the question walk and `curator.status` all call, and one that cannot be read is not met.
- The question walk searches only documents written for no one user, and what it stores of a question is a code under a keyed hash: no question, no gap id, no draft key and no passage.
- In a namespace with a mirrored document source, a draft rests only on misses recorded under the mirror rule. A miss without the mark, and a registration that cannot be read, count against the question, never for it.
- A pass reads one namespace, and its row carries the identity `(org, namespace, loom-curator, -, -)`.
- The finding counts of a pass are one row of the namespace the pass holds its lease for, keyed by the day the pass started. The row holds codes, kind names, numbers and severities, and nothing of a finding. A rule that did not run has no count, and a pass that an erasure reached, or that ran on a fleet below the table's migration, stores no row.
- A pass does not run when the fleet is not at the mode's migration, the classification cannot be read or the lease is held, and it keeps no count when the erasure ledger cannot be read.
- What is due and who runs it live in ClickHouse: the run ledger and the lease.
- The state is computed on read and stored nowhere, and it reads `ok` only when the switch is set and the fleet was read at the mode's migration.

## Related

- [Writing memory](../features/memory/writing.md#facts-that-need-a-second-look)
- [Graded runs](../features/runs.md#graded-runs): `run.grade` and `memories_used`.
- [Operations reference](../reference/operations/curator.md#curatorstatus)
