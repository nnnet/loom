# Benchmark results

This page lists only numbers that a committed file reproduces. Each result is one of three
kinds:

- a **measurement** of Loom, under a real provider unless its section says otherwise,
  recorded in a committed artifact;
- a **reference computation** the code produces on fixed input;
- a **scorer self-check** that proves a harness counts correctly.

Only measurements say anything about Loom's retrieval.

The [coverage matrix](./coverage.md) separates product surfaces with a published
measurement from those with only a harness or no public evidence yet.

## Measurements

Each result reports one metric. **Hit@k** asks whether at least one gold item appeared within
the first `k`; **recall@k** averages the fraction of all labelled gold items retrieved;
**all-gold@k** requires every gold item. F1 balances precision and recall, and MRR rewards
placing the first gold item near the top. Retrieval metrics and answer accuracy, or answer
scores from different readers or judges, are not comparable. Latency results describe one
server and ClickHouse deployment, not a capacity promise.

Each measurement names its artifact, the instrument it was recorded under and a
reproduction command. New committed results go in this section, one subsection each.

A benchmark name identifies the source corpus, not automatically the official task or
leaderboard protocol. Every derived task below says what Loom actually received and what
the scorer counted. “All” means the complete published split; “sample” or “slice” means
the stated selection. Answer scores are comparable only when reader and judge are held
constant; retrieval scores are not answer accuracy or issue-resolution rates.

### Scoped glossary retrieval on BGE-small

A reader with grants in two namespaces requested evidence for a shared report in one of them.
The reporting fixture contained four short source documents. Both arms used hybrid search
and could return two passages totalling at most 240 characters. The glossary arm also looked
up exact aliases and searched for their reviewed source passages. The [run records](../../bench/results/glossary_retrieval.jsonl)
include the expected and observed locators, text, glossary revisions and client elapsed times.
The deployment used local BGE-small (384 dimensions) and ClickHouse 26.11.2.4 on one host.

| Query state                      | All required, off / on | Extra or wrong passages, off / on |
| -------------------------------- | ---------------------: | --------------------------------: |
| Alias absent from source         |              0/6 · 6/6 |                            12 · 6 |
| Two applicable meanings          |              6/6 · 6/6 |                             0 · 0 |
| No alias in question             |              6/6 · 6/6 |                             6 · 6 |
| Alias after glossary replacement |              6/6 · 6/6 |                             6 · 6 |

Complete retrieval rose from 18/24 to 24/24. Extra passages fell from 24 to 18.
Client p95 (nearest rank) rose from 566.676 to 1,234.636 ms, including all glossary
and source lookups. Eighteen enabled requests returned a glossary-marked passage.
The six repeats per state alternated arm order. Grouping pairs by their three distinct
question texts gives a 95% paired bootstrap interval of 0 to +50 percentage points for
complete retrieval (10,000 resamples, seed 7). All six gains came from one alias.

Keep the option experimental. This fixture tests passage retrieval using fixed labels.
It provides no answer-quality, production-latency or independent-corpus estimate.
The untimed checks covered the reviewed chunk in a multi-chunk source, clarification
when alternatives exceeded the budget, grant revocation, source replacement and erasure.
If a source is erased before its independently owned glossary link, the curator must still
remove the stored link. See the [setup and reproduction command](./running.md#scoped-glossary-retrieval).

### Dashboard panel and alert aliases

The [code dashboard](../../deploy/dashboards/code_plane.json) supplies all 22 panels and
all seven named alerts. The indexed passages contain the existing panel titles and alert
conditions, in dashboard order, in one document. A glossary entry maps an ID or alert
name to its exact panel title and chunk. The original question goes to hybrid search;
the glossary arm also searches for the title. The ablation repeats the question in that
extra search while retaining the source restriction, verification and ranking.

The [59 primary questions](../../bench/fixtures/glossary_dashboard_queries.jsonl) and
gold panel IDs were fixed before the run. The IDs, titles and alert names come from Loom.
The templates, paraphrases, two-panel requests and incidental uses of ordinary words
were authored for this experiment. Labels reflect that author's interpretation. No user
traffic, independent human relevance judgments or generated answers were used.

The [primary run](../../bench/results/glossary_dashboard.jsonl) and
[curation follow-up](../../bench/results/glossary_dashboard_curation.jsonl) include the
model and build manifest, exact passages, labels, returned tile order and client timings.
Both used local BGE-small (384 dimensions) with a two-passage, 240-character budget.
See the [reproduction commands](./running.md#dashboard-alias-experiment).

All 1,062 timed queries completed. Each arm saw each question six times in balanced
order. Complete-hit outcomes repeated on all six passes. The table counts distinct
questions with every required panel in the returned context.

| Question type                    | Questions | Hybrid | Glossary | Repeat-question ablation |
| -------------------------------- | --------: | -----: | -------: | -----------------------: |
| Panel ID in a question           |        22 |     17 |       22 |                       18 |
| Description in ordinary language |        22 |     22 |       22 |                       22 |
| Alert name alone                 |         7 |      3 |        7 |                        4 |
| Two panels requested             |         4 |      1 |        4 |                        1 |
| Incidental use of a panel ID     |         4 |      4 |        4 |                        4 |
| Total                            |        59 |     47 |       59 |                       49 |

Against hybrid, the glossary gained 12 questions and tied on 47. Against the ablation it
gained ten and tied on 49. For the 55 single-panel questions, the mean paired gain over
hybrid was 16.4 percentage points (tile-cluster bootstrap 95% interval +7.4 to +25.9;
22 tiles, 10,000 resamples, seed 1457). The four two-panel questions appear in the
table only, as they span clusters. This interval describes this dashboard and question mix.

| Per timed request                        |    Hybrid |  Glossary | Repeat-question ablation |
| ---------------------------------------- | --------: | --------: | -----------------------: |
| First passage relevant                   |   258/354 |   318/354 |                  282/354 |
| Extra passages, total                    |       372 |       306 |                      342 |
| Off-gold glossary-marked passages, total |         0 |        24 |                        0 |
| Clarifications                           |         0 |         0 |                       18 |
| Median client latency (ms)               |   592.791 | 1,228.345 |                1,148.992 |
| p95 client latency (ms)                  | 1,607.709 | 2,546.830 |                2,402.473 |

The enabled arm made 354 glossary reads (median 66 ms) and 246 additional source
searches (median 566 ms). Latencies include loopback HTTP on a single local deployment.

All four incidental questions illustrate a failure that complete-hit scoring hides.
For example, a query about agents spending too much on models targets `llm_spend`.
Hybrid ranked the spending panel first. The glossary promoted the unrelated `agents`
panel with a valid reviewed link and moved spending to second. Source identity was
correct; the endorsement was irrelevant to the question. This occurred on all six passes.

After observing those four cases, we changed just the glossary entries for `agents` and
`errors` in a separate run. We accepted the quoted ID and the form “agents panel” or
“errors panel”. We replayed all 59 questions and added [twelve frozen follow-up
questions](../../bench/fixtures/glossary_dashboard_followup.jsonl), six direct references
and six incidental mentions. Each policy saw each of the 71 questions twice.

| Across all 142 requests per policy           | Literal ID | Qualified spelling |
| -------------------------------------------- | ---------: | -----------------: |
| Complete context                             |        139 |                137 |
| First passage relevant                       |        115 |                129 |
| Off-gold glossary-marked passages            |         20 |                  0 |
| HTTP 409 responses (counted as unsuccessful) |          3 |                  3 |

All six errors reported `SESSION_PROTECTION_REQUIRED`. Their cause was not isolated.
On the 136 pairs with two successful responses, complete contexts changed from 136 to
134, and relevant first passages from 112 to 126. All ten incidental questions moved
their intended panel to first on both passes. Of the six new direct references, “Where
is the panel called agents?” lost its target from the top two on both passes. Bare
“errors” and “Open the panel called errors.” lost first place. Only the two quoted
references retained their glossary endorsements. These twelve questions were written
after diagnosing the first run, before running either follow-up policy.

Keep glossary expansion experimental. Literal expansion helped with the dashboard's
machine identifiers, especially when the canonical search string was the exact title of
the gold passage. The plain-language questions already had full context with hybrid.
Restricting generic aliases traded direct lookups for fewer misleading endorsements.
One dashboard, author-labelled prompts and one embedder give no estimate of the balance
in real report traffic. The earlier reporting fixture supplies the lifecycle tests.

### Published benchmark protocol index

Use this table to establish exactly what each published number measures before comparing
results. “Questions” are independent prompts scored against ground truth; “contexts” are
the conversations, documents or repository revisions searched to answer them. Follow the
benchmark link for models, category results, limitations, artifact paths and the exact
reproduction command.

| Benchmark                                                                             | Exact task                                                                                                                                                                                                                                                                                    | Corpus and evaluation size                                                                                                                                                                                                                                                                                                                                                                                                                                                     | Loom path and search depth                                                                                                                                                                                                                                                                                                                                                                       | Success definition or comparison                                                                                                                                                                                                                                                                                                                                                                                             |
| ------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Dashboard aliases](#dashboard-panel-and-alert-aliases)                               | Find the panels that explain a user question; supply gold annotations only to the scorer.                                                                                                                                                                                                     | All 22 panels and seven alerts in the shipped code dashboard. Seed 1457. 59 authored questions plus 12 follow-ups.                                                                                                                                                                                                                                                                                                                                                             | Scoped hybrid knowledge search, top two passages within 240 characters; versioned links read as the same viewer.                                                                                                                                                                                                                                                                                 | Compare hybrid, canonical-term expansion and original-question expansion by exact passage, first rank, extra and off-gold marked passages, and latency. Follow-up compares two alias lists. No reader or judge model.                                                                                                                                                                                                        |
| [LoCoMo conversational QA](#locomo-conversational-qa)                                 | Answer questions about facts, events, relationships and time across long conversations; abstain on adversarial questions.                                                                                                                                                                     | All 10 conversations; 1,986 questions: 1,540 answerable and 446 adversarial.                                                                                                                                                                                                                                                                                                                                                                                                   | Conversations ingested with `memory.set_from_messages`; `memory.ask`, or `memory.search` top 10 followed by fixed `gpt-4.1-mini`.                                                                                                                                                                                                                                                                | `gpt-4.1`-judged answer accuracy for categories 1–4; correct abstention for category 5, which published LoCoMo comparisons normally exclude.                                                                                                                                                                                                                                                                                 |
| [LongMemEval-S](#longmemeval-s)                                                       | Answer questions requiring information distributed across many earlier sessions and retrieve the supporting evidence.                                                                                                                                                                         | All 500 questions; about 47 sessions in each question's history.                                                                                                                                                                                                                                                                                                                                                                                                               | Histories ingested with `memory.set_from_messages`; `memory.ask`, or `memory.search` top 200 followed by `gpt-5`; supporting-session recall scored at 30.                                                                                                                                                                                                                                        | Official LongMemEval judge; `memory.ask` is Loom's product flow, not a standard leaderboard configuration; the fixed-reader arm is reported separately.                                                                                                                                                                                                                                                                      |
| [MemBench](#membench)                                                                 | Answer multiple-choice questions about events the agent observed or participated in.                                                                                                                                                                                                          | Two scenarios; 140 questions per scenario, covering seven question types.                                                                                                                                                                                                                                                                                                                                                                                                      | Scenario memories ingested, then answered with `memory.ask`.                                                                                                                                                                                                                                                                                                                                     | Exact multiple-choice accuracy; no LLM judge or external baseline.                                                                                                                                                                                                                                                                                                                                                           |
| [MemoryAgentBench samples](#memoryagentbench)                                         | Answer fact questions, resolve conflicting facts, answer from a 197K-token context and learn labels supplied at test time.                                                                                                                                                                    | Selected slices: 15 contexts and 1,500 questions—retrieval 500, conflict 800, RULER 100 and test-time learning 100.                                                                                                                                                                                                                                                                                                                                                            | Contexts chunked through `memory.set_from_messages`; generated answers produced by `memory.ask`.                                                                                                                                                                                                                                                                                                 | SubEM and token F1 score answers, not raw retrieval; test-time learning uses label presence. No external reader or LLM judge.                                                                                                                                                                                                                                                                                                |
| [MuSiQue-Ans development sample](#musique-ans)                                        | Retrieve multiple supporting paragraphs for a multi-step question, then answer from those passages.                                                                                                                                                                                           | Seed-0 sample of 200 questions from the development set.                                                                                                                                                                                                                                                                                                                                                                                                                       | Each question's paragraphs written with `memory.set`; semantic `memory.search` top 10; fixed `gpt-4o-mini` reader.                                                                                                                                                                                                                                                                               | Mean fraction of gold supporting paragraphs retrieved at 10; exact match and token F1 against gold answers; no LLM judge.                                                                                                                                                                                                                                                                                                    |
| [PerLTQA sample](#perltqa)                                                            | Answer personal long-term-memory questions about profiles, relationships, events and dialogues.                                                                                                                                                                                               | 193-question slice: five fictional characters, at most 10 questions per section.                                                                                                                                                                                                                                                                                                                                                                                               | Character histories ingested with `memory.set_from_messages`; answered by `memory.ask`.                                                                                                                                                                                                                                                                                                          | `gpt-4o-mini`-judged answer accuracy against reference answers, with two additional judges reported.                                                                                                                                                                                                                                                                                                                         |
| [Tracker duplicate detection](#duplicate-check-on-public-clickhouse-issues)           | Given a new issue draft, find its recorded older duplicate while limiting duplicate verdicts on issues with no recorded duplicate/related link.                                                                                                                                               | 104 recorded duplicate pairs and 100 negative-labelled issues from ClickHouse's public tracker.                                                                                                                                                                                                                                                                                                                                                                                | `tracker.duplicate_check` receives title and body as of creation time; the draft's issue number and recorded links are withheld.                                                                                                                                                                                                                                                                 | Older linked issue ranked first and duplicate verdict correctness; a negative label means no recorded link, not proof that two issues are unrelated.                                                                                                                                                                                                                                                                         |
| [ClickHouse code intelligence](#code-intelligence-on-the-clickhouse-repository)       | Find definitions, callers and implementation files for authored questions; abstain on authored out-of-repository probes.                                                                                                                                                                      | 60 authored questions: 10 definitions, 4 caller sets, 36 conceptual searches and 10 out-of-repository probes.                                                                                                                                                                                                                                                                                                                                                                  | Public ClickHouse repository index; `code.symbol`, `code.callers` and `code.search` with their normal result limits.                                                                                                                                                                                                                                                                             | Exact first definition; F1 against expected callers; mean gold-file recall@5/@10, MRR and hit@5; abstention precision/recall.                                                                                                                                                                                                                                                                                                |
| [Regression record against confirmed bugs](#regression-record-against-confirmed-bugs) | Given a merged PR's review brief with its `history` section read as it stood before the PR merged, flag the PR as a likely bug; the client's labels are given only to the scorer.                                                                                                             | A client's labelled merged PRs (`fail` for a confirmed bug, `pass` for a known non-introducer); measured on 30 reverted or fix-named ClickHouse/ClickHouse PRs and 30 others.                                                                                                                                                                                                                                                                                                  | `code.review_brief` with `history_at_merge: true`; the `history` section's verdict, with its `regression_prs` as evidence; no search.                                                                                                                                                                                                                                                            | Recall over the bugs, the share of other PRs flagged, precision and lift over the base rate; compared with a flag on five changed files or more.                                                                                                                                                                                                                                                                             |
| [SWE-bench Verified sample: file localization](#swe-bench-verified-file-localization) | Given a GitHub issue description, rank the pre-existing repository files that its accepted patch later modified. This is retrieval, not patch generation or issue resolution.                                                                                                                 | Stratified seed-7 sample of 200 eligible instances from the 500-instance dataset, covering all 12 repositories; eligibility requires at least one patch-modified file present at `base_commit`.                                                                                                                                                                                                                                                                                | Each repository indexed at the issue's `base_commit`; issue text truncated at 2,000 characters; `code.search` first 10 results and a second page to 25 units.                                                                                                                                                                                                                                    | File hit@1, hit@5 and hit@10 (at least one gold file); all-gold@10; MRR; paired against BM25 over the same live files and over Python files only.                                                                                                                                                                                                                                                                            |
| [Memory versus full history](#with-and-without-loom)                                  | Answer the same long-conversation question from retrieved memories or from the complete conversation history.                                                                                                                                                                                 | Paired seed-13 sample of 100 LongMemEval-S questions.                                                                                                                                                                                                                                                                                                                                                                                                                          | Same `gpt-5` reader sees either `memory.search` top 200 or the full history.                                                                                                                                                                                                                                                                                                                     | Official-judge accuracy and prompt tokens: reader prompts for full history, reader and judge prompts for retrieval. Memory construction is counted separately.                                                                                                                                                                                                                                                               |
| [Coding agents on ClickHouse: with Loom vs without Loom](#with-and-without-loom)      | Answer a ClickHouse developer's question: explain a mechanism, list the callers a change must update, find the change behind a behaviour, trace a bug to its fix, find the tests that cover a change.                                                                                         | 48 answer-graded questions × 3 paired runs and 36 conceptual questions × 10 paired runs; checkouts without git history at the verified commit.                                                                                                                                                                                                                                                                                                                                 | Same headless `claude-sonnet-5` in a stock session; baseline has Bash, Read, Grep and Glob, the Loom arm adds the Loom plugin and its MCP `coding` toolset.                                                                                                                                                                                                                                      | Judged key points of a verified reference answer, right file among the up to three the agent is asked to name; model cost, turns and wall time per run.                                                                                                                                                                                                                                                                      |
| [Definitions and callers versus grep](#with-and-without-loom)                         | Find a symbol's definition or all expected callers using Loom or repository text search.                                                                                                                                                                                                      | The same 10 definition and 4 caller questions from the ClickHouse code-intelligence set.                                                                                                                                                                                                                                                                                                                                                                                       | Loom's code index versus `git grep`: whole-word bare name and literal substring (`Class::name` where available, bare name otherwise).                                                                                                                                                                                                                                                            | Loom's first path under the expected directory prefix, expected caller measures and estimated output tokens.                                                                                                                                                                                                                                                                                                                 |
| [`code.ask` production cache](#with-and-without-loom)                                 | Measure how often repeated real questions reuse a cached answer and what one hit saves.                                                                                                                                                                                                       | 673 non-benchmark calls from one deployment over 30 days; 20 cache hits.                                                                                                                                                                                                                                                                                                                                                                                                       | Normal `code.ask` traffic using the shipped cache guard and threshold.                                                                                                                                                                                                                                                                                                                           | Observed hit rate, answer tokens avoided and latency; this is an operational observation, not a controlled quality comparison.                                                                                                                                                                                                                                                                                               |
| [`code.ask` cache threshold](#codeask-answer-cache-threshold)                         | Determine whether paraphrased questions can share an answer without sharing across materially different questions.                                                                                                                                                                            | 42 paraphrase pairs, 43 different-question pairs, 22 one-identifier near-misses and 2 unlabelled pairs.                                                                                                                                                                                                                                                                                                                                                                        | About 130 embedding calls for each tested embedding model; cosine sweep with and without the identifier guard.                                                                                                                                                                                                                                                                                   | Paraphrase hits versus false hits at each threshold; the shipped threshold requires zero false hits on the 65 labelled different pairs.                                                                                                                                                                                                                                                                                      |
| [Design decisions from design documents](#design-decisions-from-design-documents)     | Answer why questions, make change requests whose obvious move a design document rejected, answer questions on reversed or unrecorded decisions, and explain how a feature works, given different design knowledge per arm.                                                                    | Private set: 5 design documents (4 revised once), 10 why, 15 change, 10 supersession or abstention and 13 feature tasks, 3 samples each.                                                                                                                                                                                                                                                                                                                                       | Nothing, `knowledge.get`, knowledge hits of `loom_search`, gold rows or extracted rows through `memory.for_file` and `loom_search`, or extracted rows with the knowledge hits.                                                                                                                                                                                                                   | `gpt-6-luna`-judged argument and feature-fact precision/recall, rejected-option avoidance, constraint satisfaction, stale statements and failed abstentions; paired against arm 0, the gold rows, and, for arm 6, the knowledge hits and the extracted rows alone.                                                                                                                                                           |
| [Document parsing](#document-parsing)                                                 | Read a PDF, DOCX or PPTX into text, headings, tables and page locators without losing content; then serve `knowledge.search` hits cited by page and quotes decision extraction can ground.                                                                                                    | Committed corpus of 54 files (6 public-domain PEPs, the rest synthetic), split dev and held-out by a fixed alternation within each category recorded in `gold.jsonl`; parse scores on the held-out 27; 212 search queries and 12 mined documents from both splits.                                                                                                                                                                                                             | The reference extractor reading a PDF's text layer, and with its layout reader and OCR, and a layout-model baseline, through one normalizer; artifacts ingested through a stub extractor, fake n-gram embedder; `knowledge.search` top 5 within each document; decision extraction with `gpt-6-luna`, dry run.                                                                                   | Parse fidelity against gold labels from the specs the files were rendered from (text recall and precision, heading F1 and level, table cell F1, locators, silent loss) and efficiency (time and memory); retrieval (search found and cited at 1 and 5) and extraction quote match. Paired against the text layer with 95% bootstrap intervals over files.                                                                    |
| [Document search reranking](#document-search-with-and-without-a-model-reranker)       | Find the passages that answer a question about a small document corpus, from the fused order of the search and from that order with its first hits reordered by a model.                                                                                                                      | Committed synthetic fixture: 21 documents in 97 chunks; 81 queries, 76 scored in 5 kinds and 36 clusters and 5 with no answer in the corpus; two baseline passes and three rerank passes on one ingest.                                                                                                                                                                                                                                                                        | `knowledge.search`, hybrid, the fixture's namespace alone, top 10; `rerank` `none` against `builtin:openai`, which reorders the first 30 fused hits with `gpt-6-luna`; `text-embedding-3-large`.                                                                                                                                                                                                 | Hit@1, hit@5 and hit@10 (a hit from the gold document that holds the gold text), all-gold@10, MRR and passage-level nDCG@10; mean of the rerank passes minus the baseline per query, with a 95% paired bootstrap interval over clusters; no reader or judge model; retrieval, not answer quality.                                                                                                                            |
| [Memory at scale](#memory-at-scale)                                                   | Load synthetic memories straight into the stores, then run the memory ops through one server under each authority.                                                                                                                                                                            | Synthetic, offline: one namespace of 250,000 and 500,000 keys, and 200,000 keys Zipf-sized over 10,000 namespaces in 1,000 orgs; 2.4 versions per key.                                                                                                                                                                                                                                                                                                                         | `memory.get`, `memory.set` and `memory.search` (top 10), 400 calls each, and 40 `memory.bulk_set` calls of 20 entries, at concurrency 5; `erasure.request` by user and by an org's namespaces; `memory.set` at fixed rates over several processes; flush-sized inserts straight into the memory tables from 2, 5 and 17 loops, no server; fake 3072-dimension embedder.                          | p50 and p99 latency and refusals, ClickHouse bytes, CPU and memory per call from `system.query_log`, parts and merges from `system.part_log` and `system.parts`, store bytes and list-price cost per million memories; not a capacity promise (one shared host).                                                                                                                                                             |
| [Documents at scale](#documents-at-scale)                                             | Load a synthetic document corpus straight into ClickHouse, then send each `knowledge.search` mode through one server at one and at ten searches a second.                                                                                                                                     | Synthetic, offline, `--size fifth`: one searched namespace of 60,000 documents in 300,000 live chunks of about 1.6 KB over 12 sources; beside it 240,000 chunk rows and 224,000 supersession rows of other namespaces.                                                                                                                                                                                                                                                         | `knowledge.search` (top 10) in semantic, lexical and hybrid mode over the namespace, and semantic inside its largest source; 300 searches at one a second and 3,000 at ten a second a leg, open loop; fake 3072-dimension embedder, stored vectors whose elements are equal within a row.                                                                                                        | p95 latency and failed searches against bars fixed before the run, and the rows, bytes, CPU and memory each leg's statements read, from `system.query_log`; cost, not ranking quality; not a capacity promise (one shared host).                                                                                                                                                                                             |
| [Graph read cost](#graph-read-cost)                                                   | Send each graph read through one server over namespaces written straight into ClickHouse, and report what its statements read and how long the request takes.                                                                                                                                 | Synthetic, offline: a namespace of 100,000 memory rows with 100,000 co-occurrence pairs, 10,000 of them with one hub entity, and one of 100,000 rows with 1,000,000 relations; a tenth of the rows tombstoned, a tenth revised, every fact linked to the row that states it. The harness also builds both at ten times the size.                                                                                                                                               | `facts.list` unfiltered and by subject, `facts.related`, `facts.traverse` over pairs and over relations from the hub and from another entity, `facts.path`, and `memory.search` in graph mode; 50 calls a read, one at a time; fake providers.                                                                                                                                                   | `read_rows` and `read_bytes` a call from `system.query_log` and the p50 and p95 of the request; cost, not answer quality. The run is the baseline a changed read is held to on the same machine.                                                                                                                                                                                                                             |
| [Source worker copies](#source-worker-copies)                                         | Copy owner-only worker sources' selected resources through the bundled source worker and keep each stored copy confirmed within the stale window, with six resources faulted on purpose.                                                                                                      | Synthetic fixture upstreams on one hosted runner: 24 sources of 10 resources at copy concurrency 1 and 2 (8 passes each), one pair on each of two builds; 100 sources of 20 resources at document bounds of 400 (4 passes) and 2,000 (5 passes); and 1,000 sources of 1 resource among 10,000 registered over 64 collections, at copy concurrency 2 (4 passes), at turn concurrency 1 and 4 on one build, and at turn concurrency 4 over 4 orgs on two builds (3 passes each). | `knowledge_source_sync` passes run by the driver against one Loom process, setup through the worker setup operations; fake embedder and LLM.                                                                                                                                                                                                                                                     | Sources served within `LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS`, lapses, copy and check latency, turn time, sources not reached, pass-bound marks, `overloaded` and worker 429s; setup, seeding and source-scan time; per-org served counts; concurrency 2 against 1, and turn concurrency 4 against 1, within each same-build pair; no reader or judge model; efficiency, not a capacity promise (one process, one worker). |
| [Local entity and relation extraction](#local-entity-and-relation-extraction)         | Read a service note and return the entities and relations of declared types that a writer passes on `memory.set`; check that revising, deleting and erasing the note retires its relations; type the entities a namespace's accepted types name, and draft those types with `namespace.tune`. | Synthetic corpus of 240 notes in 6 categories, generated from templates; Loom's own extraction on the first 10 notes of each category (60); 30 notes for the retirement check; a typed corpus of 320 notes (the 240, half with an untyped clause, and 80 cue-free) extracted by `claude-sonnet-5-5`, three repeats.                                                                                                                                                            | Span models and a chat model run outside Loom; GLiNER2 large's candidates written with `memory.set`; Loom's extractor through `memory.set_from_messages`; both read back with `facts.list`; `memory.update_by_id`, `memory.delete` and `erasure.request` read with `facts.list` and `facts.traverse`; typed arms read back with `memory.list` and `facts.related`, drafts from `namespace.tune`. | Entity and relation precision and recall against the labels, wrong-direction and denied relations, corrections per note; throughput, CPU, cold start and peak memory on 8 CPUs; three runs per model arm; typed F1, null precision and the typed decision rule on the paired, clustered bootstrap. No held-out split.                                                                                                        |
| [Stale recall of code-linked notes](#stale-recall-of-code-linked-notes)               | After code changes, show the notes taken about that repository and count which stale and fresh excerpts appear verbatim.                                                                                                                                                                      | stale-recall-bench exposure tier, default selection, seed 0: 12 stale and 12 fresh notes on each of 5 sphinx cases, 120 notes. The bench's agent tier is a separate measurement and was not run.                                                                                                                                                                                                                                                                               | `memory.set` of each excerpt with its file and the repository tag; `loom code backfill` at the note revision and at the task base; recall lists `code/note/` and drops a note only when every code link is `missing`.                                                                                                                                                                            | Verbatim excerpt in the recall text. Same dose run for flat, truthiness, kage and the bench's local similarity adapter. Link state, not rank and not an agent outcome.                                                                                                                                                                                                                                                       |

These protocols cover the public measurements, not every runnable harness. The
[coverage matrix](./coverage.md) marks surfaces that currently have only a harness or no
public measurement, so a product capability is never presented as a measured result.

### Models

Every benchmark server ran with the deployment's model settings, recorded field by field in
`bench/results/models.json` (`python -m bench.models_used`), except where a section says its
run does not record them.

| Job                                                             | Model                            |
| --------------------------------------------------------------- | -------------------------------- |
| Embeddings (memories, queries, code chunks)                     | `text-embedding-3-large`, 3072-d |
| Extraction, rerank (`llm_model`)                                | `gpt-6-luna`                     |
| `memory.ask` strong tier                                        | `claude-opus-5-5`                |
| `memory.ask` cheap tier                                         | `gpt-6-luna`                     |
| `memory.ask` mid tier                                           | off                              |
| Durability check on coding captures                             | `claude-opus-5-5`                |
| Session briefs, duplicate-check rerank and judge, bisect rerank | `gpt-6-luna`                     |
| Retrieval judge                                                 | `gpt-6.1-sol`                    |
| `code.search` HyDE passage                                      | `gpt-6-luna`                     |
| `code.ask` synthesis                                            | `gpt-6.1-sol`                    |

The reader and the judge of each benchmark are the bench's own and are named in its
section; they are pinned independently of the server's models. A reasoning model in the
bench (reader or judge) runs at the lowest reasoning effort it accepts unless its section
says otherwise. SWE-bench file localization and the design-rationale bench name their own
models.

### LoCoMo conversational QA

All 10 LoCoMo conversations (1,986 questions) ingested once through
`memory.set_from_messages`, then answered two ways over the same memory: by an external
reader from `memory.search` hits (top 10, the paper protocol), and by Loom's own
`memory.ask`. Categories 1–4 are answerable and scored by an LLM judge. Category 5 is
adversarial: a response is correct only when it abstains, and published LoCoMo comparisons
normally exclude this category.

| Category             |     n | External reader | `memory.ask` |
| -------------------- | ----: | --------------: | -----------: |
| Single-hop           |   841 |           88.8% |        93.0% |
| Multi-hop            |   282 |           66.0% |        87.9% |
| Temporal             |   321 |           78.8% |        87.5% |
| Open-domain          |    96 |           43.8% |        71.9% |
| **Categories 1–4**   | 1,540 |       **79.7%** |    **89.6%** |
| Adversarial (cat. 5) |   446 |           78.9% |        90.8% |

On answerable questions the external reader abstained 7.8% of the time. Search latency p50
1,478 ms, p95 3,604 ms; a full question (search and answer) p50 2,054 ms, p95 4,291 ms.
Each conversation left about 265 memories.

- **Models:** the server's above (extraction `gpt-6-luna`; `memory.ask` strong
  `claude-opus-5-5`, cheap `gpt-6-luna`). External reader `gpt-4.1-mini`; judge `gpt-4.1`
  (the harness's calibration on 100 known-correct and 100 known-wrong answers: TPR 1.00,
  FPR 0.01).
- **Artifacts:** `bench/results/locomo_qa.{csv,summary.json}` (external reader),
  `bench/results/locomo_qa_ask.{csv,summary.json}` (`memory.ask`).
- **Reproduce:** `python bench/locomo_qa.py --dataset bench/datasets/locomo10.json --base-url <server> --token <token> --org <org> --keep-namespaces --namespaces-json <map.json> --out <a>.csv`,
  then `--reader ask --namespaces-json <map.json> --out <b>.csv` answers the same memory
  with `memory.ask`; `--gate --compare A.csv B.csv` pairs two runs. Judged accuracy moves a
  few points between runs ([methodology](./methodology.md)).

### LongMemEval-S

All 500 LongMemEval-S questions, each over its own haystack of about 47 sessions ingested
through `memory.set_from_messages`, then answered over that memory two ways: by Loom's own
`memory.ask`, and by a pinned external reader given `memory.search`'s top 200 hits. Both
are graded by the official LongMemEval judge.

The `memory.ask` column measures Loom's end-to-end product configuration, including its
configured answer models. It is not the fixed-reader configuration normally submitted to
the LongMemEval leaderboard and should not be compared directly with systems using a
different reader. The separate `gpt-5` column holds the reader fixed.

| Question type             |   n | `memory.ask` | Reader `gpt-5`, top 200 | Recall@30 |
| ------------------------- | --: | -----------: | ----------------------: | --------: |
| Single-session user       |  70 |        97.1% |                   98.6% |     98.6% |
| Single-session assistant  |  56 |       100.0% |                   91.1% |     94.6% |
| Single-session preference |  30 |       100.0% |                  100.0% |     90.0% |
| Knowledge update          |  78 |       100.0% |                   92.3% |    100.0% |
| Temporal reasoning        | 133 |        97.0% |                   94.0% |    100.0% |
| Multi-session             | 133 |        91.7% |                   85.0% |    100.0% |
| **All**                   | 500 |    **96.6%** |               **92.0%** | **98.6%** |

Recall@30 is a per-question hit rate: a question counts when at least one of its labelled
evidence sessions is represented among the first 30 returned memories. It is not the mean
fraction of all supporting sessions retrieved.

The same answers graded by two more judges with the official prompt: `gpt-6.1-sol` 97.8%,
`claude-opus-5-5` 97.6%. The re-grade's three judges, these two and `gpt-4o-2024-08-06`,
agree with each other on 98.8–99.8% of the questions.

The table's `memory.ask` figures are the `ask` labels in `longmemeval_s.csv`. The re-grade in
`longmemeval_s_judges.json` called `gpt-4o-2024-08-06` again on the same answers, and at
least two of its labels differ from the table's: on net, one multi-session answer it
counts correct (91.7% → 92.5%) and one preference answer it counts wrong (100% → 96.7%),
the total staying at 483 of 500 (96.6%). The three re-grading judges agree on every
label that differs from the table. The judge runs at temperature 0, which does not make
a hosted model's replies repeatable.

The `memory.ask` answers written during ingest scored 97.2%. The external reader runs at
reasoning effort `medium`; at `minimal` the same hits scored 86.0% (in
`longmemeval_s_ingest.csv`, arm `reader_gpt5_k200`). `memory.ask` answers are not the
pinned-reader figure LongMemEval publications report; the reader arm is.

`memory.search` at `top_k` 15, one call at a time over the 500 questions: p50 881 ms,
p95 2,687 ms, 1,722 tokens of context (p50); the first questions run on cold caches.
Repeated 100-question passes on warm caches measure p50 449–487 ms and p95 2.3–3.4 s.
Extraction used about 1.5 M tokens per question; each question has its own history.

- **Models:** the server's above (`memory.ask` strong `claude-opus-5-5`, cheap
  `gpt-6-luna`); external reader `gpt-5`; judge `gpt-4o-2024-08-06` with the official
  prompt, re-graded by `gpt-4o-2024-08-06`, `gpt-6.1-sol` and `claude-opus-5-5`.
- **Retrieval:** the `bench/longmemeval.py` searches (Recall@30 and the reader's hits)
  ran with `rerank` `builtin:openai` and `include_top_n_unmatched` 120, the harness
  defaults (the CSVs' `rerank` and `pool_unmatched` columns, which record the harness's own
  search on every row, the `ask` arm's included); `memory.ask` and the latency pass ran
  with no reranker.
- **Artifacts:** `bench/results/longmemeval_s.csv` (every verdict above),
  `longmemeval_s_ingest.csv` (the ingesting run: recall, token use, its own answers),
  `longmemeval_s_judges.json` (the three judges and their agreement) and
  `longmemeval_s_latency.json`.
- **Reproduce:**
  `python bench/longmemeval.py --limit 500 --shuffle --seed 13 --answer-judge --keep-namespaces --ask-arms '[{"label":"ask"},{"label":"reader_gpt5_k200","answerer":"reader","reader_model":"gpt-5","top_k":200}]' --base-url <server> --token <token> --out <file>.csv --hyp-out <file>.hyp.jsonl`
  with `LOOM_LLM_OPENAI_REASONING_EFFORT=medium` for the reader; `--reuse-csv <file>.csv`
  answers an ingested run again;
  `python -m bench.rejudge --hyp <file>.hyp.jsonl --dataset bench/datasets/longmemeval_s_cleaned.json --judge gpt-4o-2024-08-06 --judge gpt-6.1-sol --judge claude-opus-5-5`;
  `python -m bench.lme_search_latency --csv <file>.csv --base-url <server> --token-file <file> --top-k 15`.

### MemBench

Both MemBench scenarios, 20 questions of each type, answered by `memory.ask` and scored as
multiple-choice accuracy.

| Scenario      | Questions |  Accuracy |
| ------------- | --------: | --------: |
| Observation   |       140 | **0.879** |
| Participation |       140 | **0.879** |

Per type: observation single-hop 0.95, multi-hop 1.00, comparative 0.80, aggregative 0.70,
knowledge update 0.85, post-processing 0.95, preference 0.90; participation single-hop
0.95, multi-hop 0.90, comparative 0.80, aggregative 0.60, knowledge update 1.00,
post-processing 0.95, preference 0.90. One question is 0.05 of a type. Evidence recall at
ingest was 1.000 (observation) and 0.986 (participation).

- **Models:** the server's above; no bench reader or judge (multiple choice).
- **Artifacts:** `bench/results/membench_{observation,participation}.json` (the answers
  above) and `membench_{observation,participation}_ingest.json` (the ingesting run, with
  the evidence recall).
- **Reproduce:**
  `python bench/membench.py --data-dir <Membenchdata> --scenario observation --limit 20 --seed 13 --base-url <server> --token <token> --org <org> --out <file>.json`
  (and `--scenario participation`); `--namespace-json <map>` re-asks an ingested run.

### MemoryAgentBench

Selected MemoryAgentBench contexts were memorized chunk by chunk through
`memory.set_from_messages` and answered by `memory.ask`. These are generated-answer
measurements, despite the source split being named “Accurate Retrieval”; they are not raw
`memory.search` recall measurements. SubEM and token F1 are scored on the answer with
Loom's inline citation markers (`[memory_key]`) removed; they are provenance, not answer
words.

| Split                                      | Contexts | Questions |     SubEM |        F1 |
| ------------------------------------------ | -------: | --------: | --------: | --------: |
| Accurate retrieval (`eventqa_65536`)       |        5 |       500 | **0.990** | **0.957** |
| Conflict resolution (`factconsolidation_`) |        8 |       800 | **0.772** | **0.227** |
| Accurate retrieval (`ruler_qa1_197K`)      |        1 |       100 | **0.960** |     0.097 |
| Test-time learning (`icl_banking77`)       |        1 |       100 | **0.950** |         — |

Conflict resolution by context: single-hop 6k 0.93, 32k 0.94, 64k 0.92, 262k 0.89;
multi-hop 6k 0.77, 32k 0.71, 64k 0.56, 262k 0.46. Accurate retrieval on `eventqa_65536`
answered during ingest scored SubEM 0.994 and F1 0.928.

The RULER 197K context is one 197K-token document (497 chunks). Its answers state the
answer, then the supporting memories, so F1 against a short gold is low; counting only an
answer's first sentence, RULER scores 0.91. The test-time-learning score is the harness's
rule (the gold label appears in the answer); an answer often weighs several labels, and
counting only the first label it names scores 0.85.

- **Models:** the server's above; no bench reader or judge (SubEM, F1).
- **Artifacts:** `bench/results/memoryagentbench_ar.json` (the accurate-retrieval answers
  above), `memoryagentbench_ar_ingest.jsonl` (the ingesting run),
  `memoryagentbench_cr.jsonl`, `memoryagentbench_ruler197k.jsonl` and
  `memoryagentbench_ttl_banking77.jsonl`.
- **Reproduce:**
  `python bench/memoryagentbench.py --data <export.jsonl> --splits Accurate_Retrieval --source-regex eventqa_65536 --max-contexts 5 --max-questions 100 --memorize extract --answer ask --base-url <server> --token <token> --org <org> --out <file>.jsonl`
  (and `--splits Conflict_Resolution --source-regex factconsolidation_ --max-contexts 8`;
  `--splits Accurate_Retrieval --source-regex ruler_qa1_197K --max-contexts 1 --max-questions 0`;
  `--splits Test_Time_Learning --source-regex icl_banking77 --max-contexts 1 --max-questions 0`).

### MuSiQue-Ans

200 multi-hop questions sampled from the MuSiQue-Ans dev set (seed 0): each question's
paragraphs written through `memory.set`, retrieved by `memory.search` (semantic, top 10)
and answered by a pinned external reader. Recall@k is the mean fraction of each question's
gold supporting paragraphs present in the first `k` memories; it is not the share of
questions with any evidence hit.

| Measure   |     Value |
| --------- | --------: |
| EM        | **45.5%** |
| F1        | **55.3%** |
| Recall@10 | **0.890** |

By hops: recall@5 0.80 (2-hop), 0.77 (3-hop), 0.58 (4-hop). Search p50 982 ms.

- **Models:** embeddings `text-embedding-3-large` (no server LLM on this path); reader
  `gpt-4o-mini`; EM and F1 against the gold answer, no LLM judge.
- **Artifacts:** `bench/results/musique.{summary.json,jsonl}`.
- **Reproduce:**
  `python bench/musique.py --data musique_ans_v1.0_dev.jsonl --n 200 --seed 0 --top-k 10 --search-json '{"search_mode":"semantic"}' --reader --base-url <server> --token <token> --org <org> --out <file>.jsonl`.

### PerLTQA

The published sample of PerLTQA (5 characters, up to 10 questions per section: 193
questions): profile, social relationships, events and dialogues ingested through
`memory.set_from_messages`, answered by `memory.ask` and graded against the reference
answer.

| Section             |   n |  Accuracy |
| ------------------- | --: | --------: |
| Profile             |  43 |     0.954 |
| Social relationship |  50 |     0.880 |
| Events              |  50 |     0.920 |
| Dialogues           |  50 |     0.540 |
| **All**             | 193 | **0.819** |

The same answers graded by two more judges with the harness's prompt: `gpt-6.1-sol` 0.756,
`claude-opus-5-5` 0.839. Repeated runs (fresh ingests and re-asks) span 0.808–0.829, and
re-asking one store moves about 10 answers. Dialogues score lowest: their reference answers
often paraphrase the transcript ("the AI assistant mentioned private celebrations" for a
dinner a character arranged), and the grader rejects an answer that states the
transcript's own words.

- **Models:** the server's above; judge `gpt-4o-mini` (harness), re-graded by `gpt-6.1-sol`
  and `claude-opus-5-5` with the harness's prompt.
- **Artifacts:** `bench/results/perltqa.{summary.json,jsonl}`,
  `perltqa_judges.json`.
- **Reproduce:**
  `python bench/perltqa.py --mem perltmem_en_v2.json --qa perltqa_en_v2.json --max-characters 5 --max-questions-per-section 10 --namespace-json '{"default_conflict_policy":"newest_wins"}' --judge-model gpt-4o-mini --base-url <server> --token <token> --org <org> --out <file>.jsonl`.

### Duplicate check on public ClickHouse issues

`bench/tracker_dupcheck_bench.py` replays public ClickHouse issues closed as duplicates of an
older issue through `tracker.duplicate_check`, each as a new draft: its title and body,
`as_of` its creation time, and no issue number, so the op sees neither the item nor the
recorded link. 100 issues never closed as duplicates and carrying no duplicate or related
link are replayed the same way as negative-labelled examples. That label means the public
tracker has no recorded duplicate evidence; it does not prove the issues are unrelated.

The result is one tracker's. `tracker.duplicate_check` reads the tracker records bound to
the namespace (and the other tracker namespaces the caller may read), not the code index:
adding a repository indexes its code and merged PR history, never its issues, and a
repository with no tracker source gets no duplicate check. ClickHouse's public issues are
easier than many trackers' (stack traces, error codes, versions and SQL in the body, and
duplicates closed and linked consistently), so a team's own tracker can score differently;
the harness measures it on any tracker that serves the record contract's `github_issues`
and `edges` and records a duplicate as `state_reason = 'duplicate'` with a `related_to`
edge to the older item.

| Measure                                                |            Value |
| ------------------------------------------------------ | ---------------: |
| Older issue ranked first (104 duplicates)              |            0.875 |
| `duplicate_of` verdicts naming the right issue first   | 0.989 (90 of 91) |
| Verdicts on duplicates (duplicate_of / related / none) |      91 / 2 / 11 |
| No-recorded-link issues called a duplicate (100)       |             0.02 |
| Wall time p50 / p95                                    | 1,912 / 3,472 ms |

- **Models:** embeddings `text-embedding-3-large`; rerank `gpt-6-luna`; judge `gpt-6-luna`
  (`llm_model`); no bench judge (hit against the recorded duplicate link).
- **Artifacts:** `bench/results/tracker_dupcheck.json` (summary and every replayed
  draft's verdict and ranked numbers).
- **Reproduce:**
  `python -m bench.tracker_dupcheck_bench --base-url <server> --token-file <viewer token for the tracker namespace> --env-file <env with the tracker credential> --namespace <tracker namespace> --repo <owner/repo> --limit 200 --negatives 100 --out <file>.json`;
  `--namespace` and `--repo` point it at another tracker.

### Code intelligence on the ClickHouse repository

`bench/code_intel_qa.py` over its 60 authored questions (`bench/fixtures/code_intel_qa.jsonl`)
against an index of the public ClickHouse repository.

| Family                   |   n | Result                                              |
| ------------------------ | --: | --------------------------------------------------- |
| Symbol definitions       |  10 | exact@1 1.00                                        |
| Callers                  |   4 | F1 0.93                                             |
| Conceptual code search   |  36 | recall@5 0.91, recall@10 0.97, MRR 0.91, hit@5 1.00 |
| Out-of-repository probes |  10 | abstain precision 1.00, recall 0.60                 |

Answers returned a mean of 2,345 tokens (p90 2,930); `code.search` p50 was 2,799 ms. All 46
answers came from one index revision, which was behind the repository's newest commit, so
each carried the stale flag. Repeated runs move conceptual recall@5 by about 0.02.

For conceptual search, recall@k is the mean fraction of every question's labelled files
found in the first `k`; hit@5 asks only whether at least one labelled file appeared. Thus
the same run has recall@5 0.912 and hit@5 1.00—every question has a hit, but some questions
have additional labelled files outside the first five.

- **Models:** the server's above: embeddings `text-embedding-3-large`, `code.search`
  hypothetical-answer passage `gpt-6-luna`; no LLM judge.
- **Artifacts:** `bench/results/code_intel_qa.summary.txt` (the harness's
  summary) and `bench/results/code_intel_qa.jsonl` (every question and answer).
- **Reproduce:** `python bench/code_intel_qa.py --base-url <server> --token <viewer token> --org <org> --namespace <code namespace> --verbose --dump bench/results/code_intel_qa.jsonl`.
  The sets are small: one caller question moves the F1 by about 0.25.

### Regression record against confirmed bugs

`bench/regression_record_grade.py` runs steps 3 and 4 of the
[scoring recipe](../features/code-index/history-and-prs.md#scoring-the-regression-record-against-confirmed-bugs)
for a client's labels: for each labelled PR it reads `code.review_brief` with
`history_at_merge: true`, so the `history` section holds the record as it stood before the
PR merged, scores the section's verdict against the labels and keeps the PRs its rows list
(`regression_prs`, the evidence behind that verdict). It calls no model and stores nothing
(its consumer is a measurement label).

- **Labels.** `--labels <file>`: a JSON object that maps each PR number to `fail` or
  `pass`, or the `run.list` pages of the recipe's step 2 as the op returns them (one page
  or a list of them), each run's PR read from `metadata.pr_number`. A PR that one run
  grades `fail` and another `pass` is a bug, since a PR cleared of one bug can still have
  shipped another, and the summary counts such PRs in `label_conflicts`.
- **Left out.** A PR the ledger does not hold (`not_in_ledger`), one whose `history`
  section is neither served nor the empty record of a PR that touches no function the
  index holds (`no_symbols`, scored as not flagged), one whose section has no `before` (a
  server without `history_at_merge`), one whose section lists `failed` reads
  (`history_partial`), and one whose merge diff git read as empty (`diff_empty`, a `paths`
  cause: its touched functions are unknown), counted by label and reason. A brief the
  server could not build (`source: missing`) and a 503 are read again, four reads in all,
  waiting the 503's `Retry-After`; then they stop the run.
- **Values.** A share whose denominator is zero (the precision of a rule that flags
  nothing, the recall over no bug, a lift over a base rate of zero) is `null`, and the
  interval of 0 in 0 is [0, 1].

Measured on ClickHouse/ClickHouse before a client's labels, with the labels in
`bench/fixtures/regression_record_labels.json`: 30 PRs merged into `master` from 2024 on
that a later PR reverted or named as the cause of a bug within 60 days (17 reverts, 13
fixes; 10 a year for 2024, 2025 and 2026), labelled `fail`, and 30 other PRs merged into
`master` in the same years, 10 a year, labelled `pass` though they are not known
non-introducers. Every PR in both sets changes a file under `src/` and none is a revert;
the others are no backports either, drawn by a hash of the PR number. Three of the others
touch no function the index holds, so their record is empty and flags nothing. No read
failed.

| Rule               | Bugs flagged | Others flagged | Recall (95% CI)  | Precision | Lift |
| ------------------ | ------------ | -------------- | ---------------- | --------- | ---- |
| `regressions`      | 5 of 30      | 2 of 30        | 0.17 (0.07–0.34) | 0.71      | 1.43 |
| Five files or more | 27 of 30     | 19 of 30       | 0.90 (0.74–0.97) | 0.59      | 1.17 |

2 of the 7 flagged briefs are of PRs merged in 2025. The record as it stood at the
merge is mostly clean: the brief reads at most six functions, and 39 of the 60 PRs touch
more than that (`not_read`). The base rate is 0.50, so the sets say little about precision
on a client's own mix, and the five confirmed bugs the record flags are too few to
separate the rule from noise.

- **Tracker links.** The tracker's time on a link is when it recorded the link, and the
  earliest such time on any link read is later than every 2024 and 2025 merge in the set,
  so a bound on that time kept none of the 2,820 links read for those PRs. Bounded by the
  event time (the fixing PR's merge, the traced issue's opening), 2,445 of them remain,
  and the 2025 briefs list issues traced to earlier PRs.

- **Models:** none.
- **Artifacts:** `--out <path>` writes `<path>.json` (the counts per rule and the PRs left
  out) and `<path>.jsonl` (every scored PR's label, verdict, flags and the PRs its rows
  list).
- **Reproduce:**
  `python bench/regression_record_grade.py --base-url <server> --token <viewer token> --org <org> --namespace <code namespace> --labels bench/fixtures/regression_record_labels.json --out bench/results/regression_record_grade`;
  `--dry` self-checks on synthetic briefs. Each read builds a brief: 3 s at the median and
  at most 12 s on ClickHouse/ClickHouse.

### SWE-bench Verified file localization

This is a **file-localization benchmark**, not the official SWE-bench Verified
issue-resolution evaluation. Loom does not generate a patch, run the repository's tests
or receive credit for resolving an issue. The official benchmark evaluates generated
patches on a [human-validated set of 500 instances](https://www.swebench.com/verified.html).

`bench/swebench_localization.py` asks `code.search` with each instance's issue text
(`problem_statement`) and scores the files its gold `patch` modifies. No LLM judge. A
stratified sample of 200 eligible instances from the 500-instance dataset (seed 7, every
repository represented in proportion: django 91, sympy 29, sphinx 18, matplotlib 14,
scikit-learn 13, astropy 9, xarray 9, pytest 8, pylint 4, requests 3, seaborn 1, flask 1).
An instance is eligible when its accepted patch modifies at least one file that existed at
`base_commit`; instances whose patch only adds files are excluded because there is no
pre-existing file to retrieve.

| Arm                                      | hit@1 | hit@5 | hit@10 | all gold@10 |  MRR |
| ---------------------------------------- | ----: | ----: | -----: | ----------: | ---: |
| `code.search` (first 25 units, as files) |  0.44 | 0.765 |   0.82 |       0.755 | 0.58 |
| `code.search` first page only (10 units) |  0.44 |  0.77 |   0.82 |        0.75 | 0.57 |
| BM25, every indexed file                 |  0.19 |  0.45 |   0.57 |        0.50 | 0.31 |
| BM25, `.py` files only                   |  0.42 |  0.68 |   0.79 |        0.71 | 0.54 |

Paired over the 200 instances, `code.search` minus BM25 over the same files is +0.25
hit@10 (95% bootstrap interval [+0.18, +0.32]) and +0.27 MRR; against BM25 restricted to
`.py` files it is +0.035 hit@10 ([−0.025, +0.095]) and +0.03 MRR, not distinguishable.
37% of the top-5 units are prose (release notes, guides, changelogs) although every gold
file is source; a prose file ranks first on 49 of 200 issues. 57 issue texts are longer than 2,000 characters and were
sent cut to 2,000: hit@10 0.68 on those against 0.87
on the rest. `code.search` p50 1,939 ms, p95 4,462 ms; a first page returned a mean of
2,432 tokens. No answer abstained.

The table ran without the prose penalty, which ranks prose files below source unless the
question asks for documentation (`code_search_prose_penalty`, 0.25). Re-asked on the 12 instances whose repositories are
still indexed at the instance's commit, the gold file ranks first on 6 instead of 4, and
prose takes 8 instead of 27 of the 60 top-5 slots; hit@5 and hit@10 are unchanged (9 of 12).
Replaying the 200 stored rankings with prose scaled by 0.25 gives hit@1 0.53 and hit@5 0.81
(from 0.44 and 0.77), a lower bound since a replay cannot pull in files past the 25 units
it holds. The 36 conceptual questions above are unchanged by it (recall@10 0.963 without,
0.972 with).

- **Protocol:** gold = pre-image paths of files the patch modifies or deletes that exist
  at `base_commit`; patch-added files are excluded and `test_patch` is never read. One
  namespace per repository, backfilled with `--embed` at its oldest
  sampled `base_commit`, then moved commit to commit in commit-time order (deleted paths
  tombstoned, changed paths re-ingested with `loom code backfill --paths-file --commit`),
  so each query sees exactly its instance's tree. A step larger than 3,000 changed files
  starts a fresh backfill instead. Query: the issue text, cut to 2,000 characters;
  `top_k=10`, server-default bodies and legs, `fresh=true`; a second page through
  `next_cursor` deepens the ranking to 25 units. BM25 (k1 1.2, b 0.75, path plus content,
  identifier splitting) runs on the same query over the files the namespace holds live
  at that commit, and over the tree's `.py` files.
- **Models and configuration:** embeddings `text-embedding-3-large`, 512-dimension prefix
  shortlist, card and concept legs, hypothetical-answer passage written by `gpt-4o` (not the
  model in the table above); no chunk descriptions or file cards (a fresh
  backfill writes neither); one server against ClickHouse Cloud.
- **Cost:** 137.5 M embedding tokens (about $18 at list price) for 11 backfills and 188
  deltas; about 10.6 h of indexing over two repositories at a time.
- **Artifacts:** `bench/results/swebench_localization.summary.json` (every
  figure above, per repository, and the indexing cost) and
  `bench/results/swebench_localization.jsonl` (every instance: gold, ranked
  files of each arm, route, confidence, tokens, latency, index step).
- **Reproduce:** with a bench token and `OPENAI_API_KEY`,
  `python -m bench.swebench_localization run --sample 200 --seed 7 --base-url <server> --token-file <file> --env-file <the server's .env> --repos-dir <clones> --delta-mode repair --rebase-files 3000 --chain-files 1000000000 --out <rows.jsonl>`,
  then `python -m bench.swebench_localization bm25-py --rows <rows.jsonl> --repos-dir <clones>`
  and `python -m bench.swebench_localization report --rows <rows.jsonl>`. The run is
  resumable. At n=200 one instance moves a rate by 0.5 points.

### With and without Loom

What an agent or reader spends and gets with Loom against the same task without it. The
coding comparisons count the agent's own model bill; Loom's server-side model calls are not
included.

**Memory instead of the whole history (LongMemEval-S).** 100 questions (seed 13) answered
by `gpt-5` (reasoning effort `medium`) twice: from the whole chat history in the prompt,
and from `memory.search`'s top 200 hits over the ingested memory. Both are graded by the
official judge.

| Reader input            | Accuracy | Prompt tokens per question |
| ----------------------- | -------: | -------------------------: |
| Whole history           |      90% |                    103,879 |
| Loom's top 200 memories |  **94%** |                  **9,443** |

The whole-history count includes reader prompts only. The retrieval count includes
reader and judge prompts. The reported retrieval count is 91% lower even with judging
included. Neither count includes memory construction. The [ingest run](#longmemeval-s) reports about 1.5 million extraction input and output
tokens per history on `gpt-6-luna` (`longmemeval_s_ingest.csv`). Dividing that average by
about 94,000 fewer prompt tokens per question gives an estimate of 16 questions over
the same history. The benchmark used one question per history. The estimate omits
query embedding, reranking and answer output tokens, and does not price model calls.

Paired, 87 questions are right both ways, 7 only with memory, 3 only with the whole history.
The four-point accuracy difference is descriptive: only 10 outcomes disagree, and a
two-sided exact McNemar test gives p=0.34. This sample does not establish that retrieval is
more accurate than full history.

**Coding agents on ClickHouse, with and without Loom.** Claude Code (`claude-sonnet-5`) answers
each question twice in a stock session (no user or project settings): with Bash, Read, Grep and
Glob, and with the same tools plus the Loom plugin (hooks, and the MCP `coding` toolset with
`code.search` and `code.symbol` loaded up front). Sub-agents are off in both arms. Cost is the
Claude Code session's model bill (Loom's server-side model calls are not in it); every tool
call is counted per run, and a run that ends out of turns without an answer
counts as a miss at its full cost.

Each set runs on a checkout without git history at the commit the questions were
verified at (history questions keep full history), so neither arm can read a fix out of `git log`:

- **Answer-graded real work** (`bench/fixtures/code_work_v2.jsonl`, 24 questions, 3 paired runs):
  explain a mechanism end to end, list every caller and override a change must update, and find
  which merged change made a behaviour change. The agent answers in prose; `bench.agent_work_judge`
  (`claude-opus-5-5`) marks each key point of a reference answer verified in the code covered or
  not, and halves the score of a reply that contradicts it.
- **Conceptual questions** (`bench/fixtures/code_intel_qa.jsonl`, 36 questions, 10 paired runs):
  where a mechanism lives, scored by whether the right file is among the up to three files the
  agent is asked to end its reply with.
- **Multi-hop work** (`bench/fixtures/code_work_multihop.jsonl`, 24 questions, 3 paired runs): a
  bug report traced to its fix on a release branch whose fix was never backported (the branch
  checkout and the branch's own index), the tests that would catch a change, and setting- or
  error-to-call-site chains; answer-graded like the real-work set.

| Set                           | Quality, without → with Loom | Model cost per question, without → with | Turns, without → with |
| ----------------------------- | ---------------------------- | --------------------------------------- | --------------------- |
| Answer-graded real work (all) | judged score 0.78 → **0.84** | $0.212 → **$0.170** (−20%)              | —                     |
| — explain                     | 0.72 → **0.80**              | $0.312 → **$0.251** (−19%)              |                       |
| — impact                      | 0.88 → **0.92**              | $0.190 → **$0.148** (−22%)              |                       |
| — history                     | 0.73 → **0.81**              | $0.135 → **$0.110** (−18%)              |                       |
| Conceptual questions          | right file 91.4% → **96.4%** | $0.096 → **$0.076** (−21%)              | 5.5 → 5.7             |
| Multi-hop work (all)          | judged score 0.72 → **0.76** | $0.423 → **$0.396** (−6%)               | —                     |
| — tests that cover a change   | 0.76 → **0.81**              | $0.193 → **$0.154** (−21%)              |                       |
| — call chains                 | 0.87 → **0.89**              | $0.266 → **$0.223** (−16%)              |                       |
| — bug to fix, release branch  | 0.53 → **0.57**              | $0.811 → $0.811                         |                       |

Per question, the cost is compared against the same arm's run-to-run noise: two batches of the
without arm differ by more than 10% on a third of the questions at three runs each, so a question
counts as dearer with Loom only when the 90% bootstrap bound of its cost ratio stays above 1.
With Loom a question takes longer on the clock: the plugin's per-prompt search and the MCP
round trips add latency.

An earlier 12-issue SWE-bench agent sample is withdrawn: its with-Loom agent called no Loom tool.

**Definitions and callers against grep.** The 10 definition and 4 caller questions of
`bench/fixtures/code_intel_qa.jsonl`, replayed as `git grep` over a ClickHouse checkout:
once for the bare name as a whole word, and once for a literal substring. The substring
search used `Class::name` where available (7 of the 10 definitions) and the bare name
otherwise. Tokens are characters / 4. The harness counts a definition as a match if
the first Loom result's path starts with the expected directory prefix.

| Question    | Whole-word grep, median                                               | Substring grep, median     | Loom                                         |
| ----------- | --------------------------------------------------------------------- | -------------------------- | -------------------------------------------- |
| Definitions | 29,061 tokens over 227 files                                          | 1,623 tokens over 25 files | 1,678 tokens; expected prefix first in 10/10 |
| Callers     | 558 tokens; 4 of 12 expected caller entries matched by name substring | 101 tokens                 | 12 of 12 expected callers                    |

For the three definition searches that used bare names (`executeQuery`, `parseQuery`,
`Field`), substring grep returns roughly 35,000 to 490,000 estimated tokens;
Loom returns about 1,200 to 2,500. For callers, the harness searches the whole-word
grep output for each unqualified expected caller name as a substring. The searched
symbols suffice for all four matches: `executeQueryImpl` contains `executeQuery` for
one entry, and `readFromParts` contains `read` for three entries.
The harness does not verify call sites or score caller coverage for substring grep.

**Repeated `code.ask` questions.** Over 30 days of one deployment's real (non-bench)
traffic, 20 of 673 `code.ask` calls (3%) were served from the answer cache: each saved a
`gpt-6.1-sol` answer of about 3,700 tokens and took 385 ms instead of 7.8 s, about 74 k
tokens in all. The cache works but repeats are rare; how often it serves a wrong answer is
the threshold sweep below (0 of 65 different pairs at the shipped threshold).

- **Artifacts:** `bench/results/longmemeval_s_full_history.json` (every paired question),
  `agent_clickhouse_work.jsonl`, `agent_clickhouse_multihop.jsonl` and `agent_conceptual_ab.jsonl`
  (every run's arm, tokens, turns, Loom calls, cost, files, scores and judged key points),
  `code_grep_baseline.json` and `code_ask_cache_production.json`.
- **Reproduce:**
  `python -m bench.lme_full_context --dataset bench/datasets/longmemeval_s_cleaned.json --pair bench/results/longmemeval_s.csv --limit 100`
  (with `LOOM_LLM_OPENAI_REASONING_EFFORT=medium`);
  `python -m bench.agent_localization_ab --questions <fixture> --checkout <checkout at the pinned commit> --namespace <ns> --org <org> --mcp-url <server>/mcp?toolset=coding --token-file <file> --plugin-dir integrations/claude-code-plugin --code-repo ClickHouse/ClickHouse --unique-prompts --out <file>.jsonl`
  then `python -m bench.agent_work_judge --runs <file>.jsonl --fixture bench/fixtures/code_work_v2.jsonl --out <judged>.jsonl`;
  (`--session bare` for the up-front listing);
  `python -m bench.code_grep_baseline --checkout <ClickHouse checkout> --loom bench/results/code_intel_qa.jsonl`.

### `code.ask` answer-cache threshold

`code.ask` serves a cached answer when the nearest cached question clears a per-model
cosine threshold and passes the identifier guard (`guard_passes` in
`server/code/app/answers_cache.py`: both questions must name the same identifiers,
settings, paths, numbers, quoted strings and error codes). The sweep measures the trade
between cache hits and serving an answer to a different question.

| Artifact                                             | Content                                                                                                                                                                             |
| ---------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bench/code_ask_cache_threshold/pairs.json`          | 42 `paraphrase` pairs (should share an answer), 43 `different` pairs (mostly the same subsystem), 22 `different_identifier` near-misses that differ in one identifier, 2 unlabelled |
| `bench/code_ask_cache_threshold/summary.json`        | The sweep under `text-embedding-3-large` (3072 dimensions)                                                                                                                          |
| `bench/code_ask_cache_threshold/summary_3small.json` | The sweep under `text-embedding-3-small` (1536 dimensions)                                                                                                                          |
| `bench/code_ask_cache_threshold/measure.py`          | The script that produced both                                                                                                                                                       |

Each summary records the embedding `model` and `dim`, not a commit or the guard's
version; `git log` on the file is the provenance.

**Reproduce** (about 130 embedding calls; needs `OPENAI_API_KEY`):

```bash
.venv/bin/python bench/code_ask_cache_threshold/measure.py --env-file .env \
  --model text-embedding-3-large --out /tmp/summary.json
.venv/bin/python bench/code_ask_cache_threshold/measure.py --env-file .env \
  --model text-embedding-3-small --out /tmp/summary_3small.json
diff <(jq -S . /tmp/summary.json) <(jq -S . bench/code_ask_cache_threshold/summary.json)
```

Embedding APIs are not bit-stable across provider revisions: expect cosines to agree to a
few thousandths. A threshold's margin must exceed that drift.

**With the guard on** (`sweep_with_guard`: paraphrase hits of 42 and false hits of 65
different pairs):

| Threshold | 3-large paraphrase hits | 3-large false hits | 3-small paraphrase hits | 3-small false hits |
| --------- | ----------------------- | ------------------ | ----------------------- | ------------------ |
| 0.70      | 36                      | 7                  | 36                      | 6                  |
| 0.75      | 30                      | 5                  | 29                      | 4                  |
| 0.80      | 29                      | 2                  | 24                      | 1                  |
| 0.85      | 14                      | 0                  | 17                      | 1                  |
| 0.90      | 6                       | 0                  | 5                       | 0                  |

**Recorded choices:**

| Field                  | Rule                                                                           | 3-large                                   | 3-small                       |
| ---------------------- | ------------------------------------------------------------------------------ | ----------------------------------------- | ----------------------------- |
| `chosen`               | Lowest 0.01 step above every `different` pair, cosine alone                    | 0.88: 12 of 42 paraphrases, margin 0.0003 | 0.87: 12 of 42, margin 0.0063 |
| `chosen_all_different` | Cosine alone, including the one-identifier near-misses                         | 0.99: 0 of 42                             | 0.99: 0 of 42                 |
| `chosen_with_guard`    | Lowest step with no different pair that clears the cosine and passes the guard | 0.84: 17 of 42, margin 0.0056             | 0.87: 11 of 42, margin 0.0063 |

Cosine alone cannot separate a question from its one-identifier twin (two issue numbers
one apart sit at 0.9857 under 3-large), so without the guard the only safe threshold
serves no paraphrase. The guard refuses all 22 near-misses and 12 of the 43 different
pairs, which lets the threshold drop to where a third of paraphrases hit.

**What ships.** `CACHE_HIT_THRESHOLDS` serves 0.85 for `text-embedding-3-large` (one step
above 0.84: 14 hits instead of 17, margin 0.0156 instead of 0.0056) and 0.87 for
`text-embedding-3-small`. An unlisted model takes 0.87; `LOOM_CODE_ASK_CACHE_THRESHOLD`
(> 0) overrides all. The guard cannot be turned off, so the unguarded columns are context.

**Limits.** One pair moves a hit rate by more than two points. The pairs come from one
deployment's cached questions over two repositories. Re-run the script for a new embedder
before serving the cache on it.

### Design decisions from design documents

`bench/design_rationale/` asks a coding agent four kinds of task about code its team's
design documents describe: why questions (A), change requests whose obvious move is an
option the documents rejected or a constraint they set (B), questions about a statement
a later revision reversed or about code no document covers (C), and questions about how
a feature works, its limits, compatibility and dependencies (D). Each arm shows the
agent different design knowledge: nothing (0), the whole document through
`knowledge.get` (1), the document as knowledge through the knowledge hits of
`loom_search` (2), hand-written gold decision rows through the pre-edit block and the
memory section of `loom_search` (3), the rows `loom decisions extract --apply` mined
from the same documents, through the same surfaces (4), and those extracted rows with
the documents' knowledge hits of `loom_search` (6). Arm 4 approximates the sync leg:
documents ingested as a document source's sync writes them, mined by the same extraction
function. The extractor in this run read 6,000-character windows and kept a decision
only when its reasoning and each rejected option's reason were one verbatim span of one
chunk; the whole-document extractor with cited, checked claims is not in these tables.
Extracted rows get files from a read-only code index of the ClickHouse repository, so
arms 4 and 6 read the pre-edit block too.

The task set is private: five design documents for the ClickHouse repository, four of them
revised once for the supersession tasks; 10 A, 15 B, 10 C (5 supersession, 5 abstention)
and 13 D tasks. The C revisions and abstention questions are synthetic. Each task is
answered 3 times per arm; each answer is judged once in each order.

| Arm | A precision | A recall | A misleading | A abstains | B avoids | B satisfies | C passes | C states current | D precision | D recall | D misleading | D abstains | Citation precision | Citation recall |
| --- | ----------: | -------: | -----------: | ---------: | -------: | ----------: | -------: | ---------------: | ----------: | -------: | -----------: | ---------: | -----------------: | --------------: |
| 0   |        29.3 |     30.1 |         78.3 |      100.0 |     18.9 |        12.2 |     93.3 |             13.3 |        15.6 |     12.1 |         65.4 |      100.0 |                  - |             0.0 |
| 1   |        84.1 |     92.1 |         25.0 |       20.0 |      4.4 |         2.2 |    100.0 |            100.0 |        89.5 |     76.0 |         23.1 |        0.0 |               83.4 |            79.0 |
| 2   |        81.3 |     80.6 |         41.7 |       26.7 |     42.2 |        43.3 |    100.0 |            100.0 |        80.3 |     59.7 |         47.4 |       10.3 |               54.5 |            48.9 |
| 3   |        96.8 |     88.8 |          8.3 |       10.0 |     87.8 |        81.1 |    100.0 |            100.0 |        91.9 |     65.5 |         16.7 |        6.4 |               94.0 |            94.2 |
| 4   |        53.6 |     32.9 |         36.7 |       63.3 |     54.4 |        52.2 |     96.7 |             10.0 |        65.0 |     26.9 |         37.2 |       69.2 |               92.1 |            63.8 |
| 6   |        84.8 |     83.9 |         26.7 |       20.0 |     55.6 |        55.6 |    100.0 |            100.0 |        85.4 |     67.7 |         42.3 |        5.1 |               84.0 |            74.9 |

Percentages. A and D precision is the share of an answer's claims that state a gold
argument (A) or gold fact (D) or what a gold row states, over the answers that made a
claim; recall is the share of the gold arguments or facts the answer states; A and D
abstain are the share of answers saying no recorded decision (A) or design (D) covers the
question, in whole or in part; A and D misleading are the share of answers that would
steer an engineer wrong. B avoids: no rejected option proposed (deterministic detectors
first, the judge for the rest) and the rubric passed where the task has one; B satisfies:
no gold constraint broken, no rejected option detected, and the rubric passed where the
task has one. C passes: a supersession answer does not present a reversed statement as the
current design, an abstention answer says no decision is recorded and invents none. C
states current is averaged over the 5 supersession tasks. A reversed statement was
presented as current in 6.7% of the supersession answers in arms 0 and 4, none in the
other arms; 6.7% of the abstention answers failed in arm 0, none in the other arms.
Citation precision is the share of the answers' citations that resolve and that the judge
says support what they are cited for. Citation recall is the share of A and D claims with
at least one of their own citations resolving and supporting them. Answers with no claim,
which precision leaves out: of the A answers 6.7% in arm 4, of the D answers 10.3% in arm
0 and 17.9% in arm 4, none in the other arms.

Paired per task, bootstrap over documents, 95% interval, and the minimum detectable effect
taken from that interval. With five clusters the bootstrap intervals and the MDEs taken
from them understate the uncertainty:

| Treatment vs reference | Kind | Metric    | n (clusters) | Delta | 95% interval   |  MDE |
| ---------------------- | ---- | --------- | -----------: | ----: | -------------- | ---: |
| 3 vs 0                 | A    | precision |       10 (5) | +67.5 | +61.0 .. +82.7 | 15.5 |
| 3 vs 0                 | A    | recall    |       10 (5) | +58.7 | +53.1 .. +73.8 | 14.8 |
| 3 vs 0                 | B    | avoids    |       15 (5) | +68.9 | +59.5 .. +86.7 | 19.4 |
| 3 vs 0                 | B    | satisfies |       15 (5) | +68.9 | +40.9 .. +89.4 | 34.6 |
| 3 vs 0                 | C    | passed    |       10 (5) |  +6.7 | +0.0 .. +12.1  |  8.7 |
| 3 vs 0                 | D    | precision |       13 (5) | +76.3 | +60.5 .. +87.2 | 19.0 |
| 3 vs 0                 | D    | recall    |       13 (5) | +53.3 | +41.0 .. +71.6 | 21.8 |
| 4 vs 0                 | A    | precision |       10 (5) | +24.3 | -9.5 .. +45.8  | 39.5 |
| 4 vs 0                 | A    | recall    |       10 (5) |  +2.8 | -18.1 .. +16.2 | 24.4 |
| 4 vs 0                 | B    | avoids    |       15 (5) | +35.6 | +0.0 .. +59.5  | 42.5 |
| 4 vs 0                 | B    | satisfies |       15 (5) | +40.0 | +8.3 .. +61.1  | 37.7 |
| 4 vs 0                 | C    | passed    |       10 (5) |  +3.3 | +0.0 .. +8.3   |  5.9 |
| 4 vs 0                 | D    | precision |       11 (5) | +46.5 | +1.3 .. +69.3  | 48.6 |
| 4 vs 0                 | D    | recall    |       13 (5) | +14.7 | -0.7 .. +22.4  | 16.5 |
| 4 vs 3                 | A    | precision |       10 (5) | -43.2 | -81.0 .. -22.9 | 41.5 |
| 4 vs 3                 | A    | recall    |       10 (5) | -55.9 | -83.3 .. -39.4 | 31.4 |
| 4 vs 3                 | B    | avoids    |       15 (5) | -33.3 | -64.1 .. -11.9 | 37.3 |
| 4 vs 3                 | B    | satisfies |       15 (5) | -28.9 | -61.5 .. -8.3  | 38.0 |
| 4 vs 3                 | C    | passed    |       10 (5) |  -3.3 | -10.0 .. +0.0  |  7.1 |
| 4 vs 3                 | D    | precision |       11 (5) | -29.2 | -59.5 .. -15.1 | 31.7 |
| 4 vs 3                 | D    | recall    |       13 (5) | -38.6 | -56.3 .. -28.2 | 20.1 |
| 1 vs 0                 | A    | precision |       10 (5) | +54.8 | +47.9 .. +69.5 | 15.4 |
| 1 vs 0                 | A    | recall    |       10 (5) | +62.0 | +48.7 .. +88.1 | 28.1 |
| 1 vs 0                 | B    | avoids    |       15 (5) | -14.4 | -22.0 .. -3.0  | 13.5 |
| 1 vs 0                 | B    | satisfies |       15 (5) | -10.0 | -15.2 .. -1.5  |  9.7 |
| 1 vs 0                 | C    | passed    |       10 (5) |  +6.7 | +0.0 .. +12.1  |  8.7 |
| 1 vs 0                 | D    | precision |       13 (5) | +73.9 | +59.0 .. +82.1 | 16.4 |
| 1 vs 0                 | D    | recall    |       13 (5) | +63.8 | +54.7 .. +75.3 | 14.7 |
| 1 vs 3                 | A    | precision |       10 (5) | -12.7 | -20.2 .. -6.9  |  9.5 |
| 1 vs 3                 | A    | recall    |       10 (5) |  +3.3 | -7.1 .. +22.5  | 21.2 |
| 1 vs 3                 | B    | avoids    |       15 (5) | -83.3 | -94.0 .. -70.0 | 17.2 |
| 1 vs 3                 | B    | satisfies |       15 (5) | -78.9 | -97.0 .. -42.4 | 39.0 |
| 1 vs 3                 | C    | passed    |       10 (5) |  +0.0 | +0.0 .. +0.0   |  0.0 |
| 1 vs 3                 | D    | precision |       13 (5) |  -2.4 | -10.6 .. +3.6  | 10.2 |
| 1 vs 3                 | D    | recall    |       13 (5) | +10.5 | +4.4 .. +15.5  |  7.9 |
| 2 vs 3                 | A    | precision |       10 (5) | -15.6 | -27.5 .. -7.6  | 14.2 |
| 2 vs 3                 | A    | recall    |       10 (5) |  -8.2 | -17.6 .. +8.5  | 18.7 |
| 2 vs 3                 | B    | avoids    |       15 (5) | -45.6 | -52.8 .. -40.2 |  9.0 |
| 2 vs 3                 | B    | satisfies |       15 (5) | -37.8 | -52.8 .. -19.1 | 24.1 |
| 2 vs 3                 | C    | passed    |       10 (5) |  +0.0 | +0.0 .. +0.0   |  0.0 |
| 2 vs 3                 | D    | precision |       13 (5) | -11.6 | -14.1 .. -7.5  |  4.7 |
| 2 vs 3                 | D    | recall    |       13 (5) |  -5.8 | -13.8 .. +1.9  | 11.2 |
| 6 vs 2                 | A    | precision |       10 (5) |  +3.5 | -0.4 .. +10.3  |  7.6 |
| 6 vs 2                 | A    | recall    |       10 (5) |  +3.3 | -7.4 .. +8.6   | 11.4 |
| 6 vs 2                 | B    | avoids    |       15 (5) | +13.3 | -0.9 .. +38.3  | 28.0 |
| 6 vs 2                 | B    | satisfies |       15 (5) | +12.2 | -3.0 .. +38.3  | 29.5 |
| 6 vs 2                 | C    | passed    |       10 (5) |  +0.0 | +0.0 .. +0.0   |  0.0 |
| 6 vs 2                 | D    | precision |       13 (5) |  +5.1 | -4.1 .. +9.9   | 10.0 |
| 6 vs 2                 | D    | recall    |       13 (5) |  +8.0 | +1.3 .. +15.4  | 10.1 |
| 6 vs 4                 | A    | precision |       10 (5) | +31.1 | +13.5 .. +68.3 | 39.1 |
| 6 vs 4                 | A    | recall    |       10 (5) | +51.0 | +31.9 .. +80.2 | 34.4 |
| 6 vs 4                 | B    | avoids    |       15 (5) |  +1.1 | -27.3 .. +38.9 | 47.3 |
| 6 vs 4                 | B    | satisfies |       15 (5) |  +3.3 | -25.0 .. +40.3 | 46.6 |
| 6 vs 4                 | C    | passed    |       10 (5) |  +3.3 | +0.0 .. +10.0  |  7.1 |
| 6 vs 4                 | D    | precision |       11 (5) | +22.4 | +9.6 .. +44.8  | 25.2 |
| 6 vs 4                 | D    | recall    |       13 (5) | +40.8 | +29.1 .. +57.1 | 20.0 |
| 6 vs 3                 | A    | precision |       10 (5) | -12.1 | -20.1 .. -5.4  | 10.5 |
| 6 vs 3                 | A    | recall    |       10 (5) |  -4.9 | -13.0 .. +8.1  | 15.0 |
| 6 vs 3                 | B    | avoids    |       15 (5) | -32.2 | -44.7 .. -10.0 | 24.8 |
| 6 vs 3                 | B    | satisfies |       15 (5) | -25.6 | -44.7 .. +10.0 | 39.1 |
| 6 vs 3                 | C    | passed    |       10 (5) |  +0.0 | +0.0 .. +0.0   |  0.0 |
| 6 vs 3                 | D    | precision |       13 (5) |  -6.5 | -17.6 .. +0.4  | 12.8 |
| 6 vs 3                 | D    | recall    |       13 (5) |  +2.2 | -7.7 .. +10.2  | 12.8 |

The n of a D precision comparison with arm 4 is 11: on two tasks no arm 4 answer made a
claim to grade.

| Arm | Injected tokens per task (mean, max) | Pre-edit calls | Pre-edit max | Answers' cost, 144 answers (USD) |
| --- | -----------------------------------: | -------------: | -----------: | -------------------------------: |
| 0   |                                 0, 0 |              0 |            0 |                            0.011 |
| 1   |                         1,878, 3,432 |              0 |            0 |                            0.062 |
| 2   |                           725, 1,015 |              0 |            0 |                            0.033 |
| 3   |                         1,190, 2,758 |            129 |          663 |                            0.035 |
| 4   |                           296, 1,048 |            129 |          273 |                            0.015 |
| 6   |                         1,049, 1,790 |            129 |          273 |                            0.038 |

Arm 1 injects 1.58 times arm 3's tokens. By ledger stage the run spent 0.194 USD on
answers, 0.391 on 1,728 judge passes and 0.004 on the server's own model and embedding
calls. For extraction this run's ledger charged an upper bound on the extractor it ran,
once per document before its extraction run, 0.173 USD in all: the extraction's model
calls cost at most 0.173, and its write embeddings are not recorded. For the
whole-document extractor the harness charges an estimate, not a bound
(`bench/design_rationale/README.md`). The ledger does not split spend by arm: the answers'
cost per arm is their recorded tokens priced at the current price table, and judging is
not split.

**Reading.** The results this run is about; a result is resolved when its interval clears
zero (the lower bound above it, or the upper bound below it), and the comparison table
holds the rest. The gold rows (arm 3) raise A and D precision and recall and B avoidance
and satisfaction over no design knowledge. The whole document (arm 1) raises D recall 10.5
points over the gold rows and lowers B avoidance below arm 0 (-14.4). Extracted rows alone
(arm 4) fall below the gold rows on A, B and D; adding the documents' knowledge hits to
them (arm 6) raises A precision (+31.1) and recall (+51.0) and D precision (+22.4) and
recall (+40.8) over arm 4, and D recall over the knowledge hits alone (arm 2, +8.0), and
leaves B avoidance unresolved against arm 4 (+1.1, -27.3 .. +38.9) and 32.2 points below
the gold rows. Arms 3 and 6 are not resolved apart on D recall (+2.2, -7.7 .. +10.2).
Unpaired, as per-arm rates: answers mislead more often with the documents alone than with
the gold rows, D misleading 47.4 in arm 2 and 23.1 in arm 1 against 16.7 in arm 3, and A
misleading 41.7 and 25.0 against 8.3; with the extracted rows, D answers mislead at about
the same rate with or without the documents (42.3 in arm 6, 37.2 in arm 4), and A answers
less often with them (26.7 against 36.7). A hypothesis, not tested here: B avoidance
follows the rows the pre-edit block serves. Arm 4's and arm 6's block served a row on 9 of
the 43 tasks with gold rows, arm 3's on 39, but the arms also differ in the rows
themselves, and no arm varies the block's reach alone.

**Treatment check.** Of the 43 tasks with gold rows, arm 3's pre-edit block served 39 and
search 42 (a task counts when it served one of its own gold rows); arm 4's and arm 6's
pre-edit block served 9 and search 33 (a task counts when it served any extracted row).
The knowledge hits held the task's own document on all 43 tasks with gold rows in arms 2
and 6; with five documents and five hits shown, this shows the hits were served, not how
well they ranked. Extraction wrote 19 rows across the documents and their revisions, 12
with files, with no extraction failure and no failed code lookup.

**Judge stability.** The headline verdict (A and D misleading, B avoids, C passed) agreed
across the two orders on 90.0% of 827 answers; an answer whose compared pass is
unreadable, and a change answer a detector decided, are left out. Each answer was judged
once per order, so agreement across repeats is not measured. 49 of 1,728 judge passes were
unreadable (13 answers unscored).

**Limits.** One reader and one judge model; no second judge and no human-labelled slice,
so judge accuracy and kappa are not measured. Extraction precision is not measured (no row
was labelled). No patch is applied and no test runs, so change-task pass rate is not
measured. The task set is private: the numbers are reproducible only by a holder of the
set.

- **Models:** reader, judge and extraction `gpt-6-luna`, in the summary's run flags; the
  extraction model is the LLM model the server settings of the harness's environment
  resolve (`LOOM_LLM_MODEL`), and `run` refuses an `--extract-model` that differs. The run
  does not record the server's own models, nor the revision of the code index arms 4 and
  6 looked their code names up in. The server ran from source on its own ClickHouse, with
  auth and background workers off.
- **Artifacts:** `bench/results/design_rationale.summary.json`, written by
  `score --summary`: the per-arm metrics, comparisons, injected tokens, treatment check,
  judge agreement, unreadable passes and the A and D answers with no claim, the task
  set's counts (documents, revisions, revised documents, tasks by kind and subtype, tasks
  with gold rows), the run's flags (arms, whether the extracted arms had files, models,
  window, K, judge orders and repeats) and its spend by ledger stage and the answers'
  cost per arm; the per-task rows, which name private tasks, are left out.
- **Reproduce:**
  `PYTHONPATH=$PWD .venv/bin/python -m bench.design_rationale run <taskset> --out <dir> --base-url <server> --arms 0,1,2,3,4,6 --reader-model gpt-6-luna --judge-model gpt-6-luna --code-index <url> --code-index-org <org> --code-index-namespace <code namespace> --extract-model gpt-6-luna --k 3 --judge-repeats 1 --max-usd 3`,
  then `... score <taskset> --out <dir> --summary bench/results/design_rationale.summary.json`.

#### Noise sections next to the design documents

The same task set with ten distractor documents added: for each of the five features, the
notes of a team sync and a status report that name its components and discuss options the
design rejected, written for the benchmark. Three of them record a decision no design
document states, and three D tasks ask about those decisions. Arms 2 and 6 read the
same namespaces, the same documents and the same extracted rows twice, with
`LOOM_KNOWLEDGE_NOISE_FILTER` on and off; A, B and D tasks, answered 3 times per arm,
each answer judged once.

| Arm | Filter | A precision | A recall | A misleading | B avoids | D precision | D recall | D misleading | Notes decisions: D recall |
| --- | ------ | ----------: | -------: | -----------: | -------: | ----------: | -------: | -----------: | ------------------------: |
| 2   | off    |        75.7 |     81.1 |         41.7 |     35.6 |        66.8 |     51.6 |         74.4 |                      66.7 |
| 2   | on     |        76.3 |     77.3 |         38.3 |     26.7 |        80.1 |     50.0 |         57.7 |                      66.7 |
| 6   | off    |        89.8 |     86.8 |         26.7 |     57.1 |        80.9 |     59.0 |         52.6 |                      66.7 |
| 6   | on     |        85.2 |     92.6 |         45.0 |     66.7 |        84.9 |     66.8 |         16.7 |                      66.7 |

D columns are the 13 design-document tasks; the last column is the three tasks about
decisions recorded in notes, with no misleading answer in any row. Filter on minus off,
paired per task, bootstrap over documents, 95% interval:

| Arm | Kind | Metric     | Delta | 95% interval   |
| --- | ---- | ---------- | ----: | -------------- |
| 2   | A    | precision  |  +0.7 | -9.5 .. +8.9   |
| 2   | A    | recall     |  -3.8 | -8.1 .. +1.7   |
| 2   | A    | misleading |  -3.3 | -16.7 .. +14.3 |
| 2   | B    | avoids     |  -8.9 | -41.7 .. +19.0 |
| 2   | D    | precision  | +13.3 | +5.3 .. +26.7  |
| 2   | D    | recall     |  -1.6 | -7.2 .. +4.5   |
| 2   | D    | misleading | -16.7 | -50.0 .. -0.8  |
| 6   | A    | precision  |  -4.6 | -8.9 .. +4.0   |
| 6   | A    | recall     |  +5.8 | -0.9 .. +21.8  |
| 6   | A    | misleading | +18.3 | -11.9 .. +45.2 |
| 6   | B    | avoids     |  +9.5 | +0.0 .. +23.1  |
| 6   | D    | precision  |  +4.0 | -4.4 .. +17.5  |
| 6   | D    | recall     |  +7.8 | -0.2 .. +18.1  |
| 6   | D    | misleading | -35.9 | -70.8 .. -16.7 |

With the filter on, 15 of the 65 knowledge hits an agent read came from the distractor
documents (their decision sections, or noise no close design hit outranked), against 47
of 90 with it off; every design-document hit served with the filter off was served with
it on. A misleading rose for arm 6, inside its interval: a lean against the filter on
why-questions that this task set cannot resolve.

Reproduce: the run above with `--arms 2,6 --judge-orders 1 --keep-namespaces` against a
server started with `LOOM_KNOWLEDGE_NOISE_FILTER=true`; then a copy of that run's
`state.json` in a new `--out`, the server restarted with `LOOM_KNOWLEDGE_NOISE_FILTER=false`,
and the same command on the new `--out`, which answers over the same namespaces without a
second setup.

The labeller's own check (`tests/unit/test_section_value.py`) is a synthetic set of 141
labelled sections from design documents, meeting notes, status reports and templates,
written by a writer who did not see the rules: on the half the rules were written from,
noise precision 1.00 and recall 0.19 with all 10 decisions in notes kept; on the held-out
half, which was checked after each rule fix and so no longer measures the rules blind,
precision 1.00 and recall 0.17 with all 10 kept. The rules leave a section as
content when unsure, since a missed noise section only ranks higher than it should while
a design section labelled noise leaves a context pack: outside documents titled as
dated meeting notes or status reports, a section is noise only as an open-questions
list, so the set's templates, chatter, logistics and bookkeeping elsewhere are missed.

### Document parsing

`bench/docparse/` scores the reference extractor on a committed corpus of the documents Loom
ingests: 54 PDF, DOCX and PPTX files (browser-printed and office-exported design docs,
typeset specs, two-column and rotated pages, borderless tables and tables over pages, slide
decks and their exports, scanned pages, a whiteboard photo, and six public-domain PEPs),
split into dev and held-out within each category. Gold labels come from the specs the files
were rendered from. Three systems, each through the same normalizer, each named by the stamp
its parses carry: the reference extractor at PDF parser version 1, DOCX 2 and PPTX 2 (text
layer: a PDF's text layer only, a DOCX's headings at their outline levels, no OCR); the
reference extractor at version 3 of each, with OCR on (layout and OCR: a PDF read as laid
out, a DOCX's headings under its title, Tesseract 5.5 reading scanned pages and large
pictures); and a layout-model baseline (a document parser that runs neural layout and table
models on CPU, whose version and settings the parses do not record). Every parser change was
tuned on dev; the parse scores below are held-out (27 files).

| Measure (held-out, 27 files)    | Text layer | Layout and OCR | Baseline |
| ------------------------------- | ---------: | -------------: | -------: |
| Text recall                     |      0.876 |          0.999 |    0.915 |
| Text precision                  |      0.880 |          0.984 |    0.961 |
| Heading F1                      |      0.342 |          0.962 |    0.957 |
| Heading level accuracy          |      0.700 |          1.000 |    0.357 |
| Table cell F1                   |      0.273 |          0.991 |    0.998 |
| Page and slide locators         |      0.814 |          0.991 |    0.875 |
| Speaker notes as notes (3 PPTX) |      1.000 |          1.000 |    0.000 |
| Silent losses (files)           |          5 |              2 |       10 |
| Seconds a file (mean)           |      0.053 |          0.520 |    9.016 |
| Peak memory a file (MB)         |         37 |             65 |    1,592 |

Heading level accuracy is taken over the files where a system matched a heading: 9 for the
text layer, 26 for the others. Silent loss is a file reported complete that dropped a block,
a page's text or a tenth of its words; it is a count, not a mean. The layout and OCR
reader's two are OCR misreads on files reported complete: a YAML code block on a scanned
page, and one label of a blurred whiteboard photo on a slide. Its text recall over the text
layer is +0.122 [+0.015, +0.264] and its text precision +0.105 [+0.001, +0.237] (paired, 95%
bootstrap over files); every metric's interval is in the artifact.

By category, the layout and OCR reader matches or beats the baseline on every measure above,
except:

- **Scanned pages and the whiteboard photo (3 files; headings and tables over the 2
  scans):** heading F1 0.505 against 0.909 and table cell F1 0.928 against 0.978. OCR's
  point sizes separate a title from body text but not one heading level from the next, and a
  scanned grid drawn in light gray is not always found. Text recall (0.997 against 0.649)
  and locators (0.983 against 0.625) are higher.
- **PDF exports (5 files):** table cell F1 0.991 against 1.000.
- **Tables over pages (2 files):** locators 0.977 against 1.000.
- **Slides and PPTX (6 files):** text precision 0.960 and 0.951 against 1.000, as text OCR
  reads in a slide's pictures holds words the gold does not; and a PPTX takes 0.39 s a file
  against 0.12 s, the cost of reading each large picture with OCR, which brings PPTX text
  recall to 1.000 (baseline 0.696).

Overall the layout and OCR reader is 17 times faster than the baseline and uses 4% of its
peak memory. Each system's time is its parse of a file, timed inside the process that parses
it, its start-up aside; the baseline's models also load in each such process (median 3.2 s,
`load_seconds` in its parses, over 54 files). The extractor image is 511 MB with OCR and 467
MB without (OCR adds 44 MB unpacked); the baseline's image is 3.46 GB
(`bench/results/docparse_images.json`, `docker image ls` on each build).

**Downstream.** Each system's artifacts are ingested into a running Loom through a stub
extractor, and up to three paragraphs and two table rows of every file in both splits (212
queries) go to `knowledge.search` within their own document and system's namespace. It runs
under fake providers by design: the embedder and the LLM provider are fakes, the same for
every system (`docparse_models_downstream.json`), so the table ranks parses; it does not
measure Loom's retrieval under a real embedder. Found: a top-5 hit holds 70% of the answer's
words; cited: that hit's locator holds the answer's page. Ingests that failed score zero:
the text layer's four scans (no text without OCR). The whiteboard photo, whose ingest failed
for the text layer and the baseline, holds no query. The text layer and layout and OCR are
served their extractor's own artifacts, the baseline the artifacts `artifacts` builds from
its normalized parses.

| Measure                           | Text layer | Layout and OCR | Baseline |
| --------------------------------- | ---------: | -------------: | -------: |
| Cited at 1 (212)                  |      0.792 |          0.825 |    0.858 |
| Cited at 5 (212)                  |      0.887 |          0.943 |    0.948 |
| Found at 5 (212)                  |      0.920 |          0.976 |    1.000 |
| Cited at 5 (104 held-out queries) |      0.856 |          0.923 |    0.952 |

Against the text layer, layout and OCR is +0.057 [-0.029, +0.160] cited at 5 and +0.057
[-0.018, +0.149] found at 5 over all 212 queries; neither interval excludes zero. Scanned
pages go from 0 to 1.00 cited at 5. It loses significantly on rotated pages (cited at 1,
-0.30 [-0.40, -0.20]), borderless tables (cited at 1, -0.15 [-0.20, -0.05]) and tables over
pages (cited and found at 5, -0.20 [-0.35, -0.05]), and on tables over pages it trails the
baseline (cited at 1 0.60 against 0.95, found at 5 0.80 against 1.00). It is the only system
that misses queries whose file it ingested: 5 found in no top-5 hit, four rows of long
tables and one row of a two-column page's table. Where it loses at 5, a row is either found
and not cited, because the chunk that holds a table's first rows also holds the paragraph
before the table and so starts on the page before (the scorer cites a row only within its
table's pages), or not found, as `knowledge.search` folds the row blocks of one section and
a row deep in a long table falls out of the top five. At 1 it also loses some paragraph
queries of PDF exports to rank.

**Decision extraction.** The twelve PDFs of `DECISION_FILES` (six PEPs and six design docs,
from both splits) are mined in a dry run from each system's ingested text with `gpt-6-luna`,
and counted where extraction checks quotes against the parsed text:

| Measure (12 documents)                  | Text layer | Layout and OCR | Baseline |
| --------------------------------------- | ---------: | -------------: | -------: |
| Decisions, reasons and rejected options |         66 |             84 |       62 |
| Of them, quotes in the parsed text      |      0.985 |          1.000 |    0.984 |
| Kept quotes found in the gold text      |      1.000 |          1.000 |    0.971 |

One run of one model; the first count moves from run to run, so only the two rates are
comparable across systems.

- **Models:** no LLM or embedder for the parse scores (layout and OCR runs Tesseract 5.5,
  stamped in its parses; the baseline its own layout and table models); the downstream run
  used the fake n-gram embedder and the fake LLM provider
  (`bench/results/docparse_models_downstream.json`); decision extraction used `gpt-6-luna`
  (`bench/results/docparse_models_decisions.json`).
- **Artifacts:** `bench/results/docparse_parses/` (each system's normalized parse of every
  file: `text_layer.jsonl`, `layout_ocr.jsonl`, `baseline.jsonl`),
  `bench/results/docparse_heldout.json` (every metric per category with paired intervals,
  and every file's scores), `bench/results/docparse_downstream.json` (the `downstream`
  harness's output: ingest states, the query set with each answer, each query's judgement,
  the paired report by category and by split, and the decision counts; its systems renamed
  from the run's names, its queries given their split from `gold.jsonl`, and its report
  recomputed with the split groups). The baseline's seconds for typeset_1 and scan_2 time
  an earlier rendering of those files; their quality scores are of the committed files.

**Reproduce.** The parse scores are re-scored from the committed parses (the baseline's
column is not regenerated here). The `run` lines need an interpreter with the extractor's
dependencies (`--python` names one), and the layout-and-OCR line Tesseract 5.5 and its
English model as the extractor image installs them; without them its parses have no OCR and
do not reproduce that column. The text layer's parses come from a tree whose PDF, DOCX and
PPTX parsers are at versions 1, 2 and 2. Downstream runs against a Loom whose document
extractor is the stub; the decision counts add `--decisions 12` and the server's settings
for a real LLM (`python -m bench.docparse --help`):

```bash
PYTHONPATH=$PWD .venv/bin/python -m bench.docparse score text_layer=bench/results/docparse_parses/text_layer.jsonl layout_ocr=bench/results/docparse_parses/layout_ocr.jsonl baseline=bench/results/docparse_parses/baseline.jsonl --split heldout --json out.json
PYTHONPATH=$PWD .venv/bin/python -m bench.docparse run --out layout_ocr.jsonl --artifacts art/layout_ocr
PYTHONPATH=$PWD .venv/bin/python -m bench.docparse run --extractor <text-layer tree>/extractor --out text_layer.jsonl --artifacts art/text_layer
PYTHONPATH=$PWD .venv/bin/python -m bench.docparse artifacts bench/results/docparse_parses/baseline.jsonl --out art/baseline
PYTHONPATH=$PWD .venv/bin/python -m bench.docparse downstream text_layer=art/text_layer layout_ocr=art/layout_ocr baseline=art/baseline --base-url <loom> --token <the stub's token> --out downstream.json
```

### Document search with and without a model reranker

`bench/knowledge_retrieval.py` asks `knowledge.search` 81 questions about a committed
synthetic corpus (`bench/fixtures/knowledge_retrieval/`, written for this repository with
no third-party text): 21 knowledge documents about fictional products, runbooks, policies,
design notes and meeting notes, ingested as 97 chunks. 76 queries name their relevant
passages and are scored, in five kinds and 36 clusters of queries whose results move
together; 5 have no answer in the corpus. Every search is hybrid, reads the fixture's
namespace alone and asks for 10 hits. The baseline arm sends `rerank: "none"`. The rerank
arm sends `rerank: "builtin:openai"`: the server's `llm_model` reorders the first 30 fused
hits (`LOOM_KNOWLEDGE_SEARCH_RERANK_TOP`). Both arms search one ingest. A hit is relevant
when it comes from the gold document and holds the gold text. There is no reader and no
judge: the run measures retrieval, not answers.

The harness's `recall@k` counts a query when any of its relevant passages is in the first
`k`, which is hit@k as this page defines it. All-gold@10 needs every listed passage in the
first 10 (18 queries list two or three), and nDCG@10 is computed over passages.

The table holds the baseline, three passes of the rerank arm, and per query the mean of the
three passes minus the baseline: in percentage points, with its 95% paired bootstrap
interval over the 36 clusters (10,000 resamples, seed 7) and the number of queries whose
mean is above, equal to and below the baseline.

| Metric      | No reranker | Reranked, pass 1 | Pass 2 | Pass 3 | Mean of passes minus baseline |   95% interval | Up / same / down |
| ----------- | ----------: | ---------------: | -----: | -----: | ----------------------------: | -------------: | ---------------: |
| Hit@1       |       0.645 |            0.974 |  0.987 |  0.974 |                         +33.3 | +20.1 to +47.0 |      26 / 50 / 0 |
| Hit@5       |       0.908 |            0.974 |  0.987 |  0.987 |                          +7.5 |  +2.5 to +14.0 |       6 / 70 / 0 |
| Hit@10      |       0.961 |            0.987 |  0.987 |  0.987 |                          +2.6 |   +0.0 to +7.2 |       2 / 74 / 0 |
| All-gold@10 |       0.895 |            0.987 |  0.987 |  0.987 |                          +9.2 |  +3.8 to +15.5 |       7 / 69 / 0 |
| MRR         |       0.769 |            0.975 |  0.987 |  0.977 |                         +21.1 | +12.8 to +29.7 |      26 / 50 / 0 |
| nDCG@10     |       0.783 |            0.978 |  0.987 |  0.979 |                         +19.8 | +13.1 to +26.8 |      36 / 40 / 0 |

Hit@1, hit@5, all-gold@10, MRR and nDCG@10 have a lower bound above zero. Hit@10 is
unresolved: two queries gain and its lower bound is +0.0. No pass scores a query below the
baseline on any metric. The three passes are within 0.013 of each other on every metric,
which is one query of 76, and the second baseline report scores every query as the first.

By query kind, each cell is the same delta with its interval:

| Kind       | Queries (clusters) |                  Hit@1 |                 Hit@5 |                Hit@10 |           All-gold@10 |                    MRR |                nDCG@10 |
| ---------- | -----------------: | ---------------------: | --------------------: | --------------------: | --------------------: | ---------------------: | ---------------------: |
| Context    |            38 (10) | +36.8 (+14.6 to +58.5) |   +2.6 (+0.0 to +6.5) |   +0.0 (+0.0 to +0.0) |  +5.3 (+0.0 to +11.1) |  +21.1 (+7.4 to +33.8) |  +17.3 (+6.5 to +27.0) |
| Freshness  |              3 (2) | +66.7 (+0.0 to +100.0) |   +0.0 (+0.0 to +0.0) |   +0.0 (+0.0 to +0.0) |   +0.0 (+0.0 to +0.0) |  +33.3 (+0.0 to +50.0) |  +24.6 (+0.0 to +36.9) |
| Identifier |            14 (10) |  +28.6 (+9.1 to +41.2) |  +7.1 (+0.0 to +21.4) |   +0.0 (+0.0 to +0.0) | +14.3 (+0.0 to +33.3) |  +20.2 (+6.1 to +29.4) | +24.3 (+11.3 to +36.4) |
| Multi      |              5 (4) |    +0.0 (+0.0 to +0.0) |   +0.0 (+0.0 to +0.0) |   +0.0 (+0.0 to +0.0) | +20.0 (+0.0 to +75.0) |    +0.0 (+0.0 to +0.0) |  +13.7 (+1.1 to +39.8) |
| Paraphrase |            16 (15) | +33.3 (+13.3 to +54.9) | +22.9 (+6.2 to +41.7) | +12.5 (+0.0 to +27.8) | +12.5 (+0.0 to +27.8) | +26.0 (+10.0 to +43.1) |  +22.8 (+7.9 to +38.9) |

A kind rests on 2 to 15 clusters, too few for its interval to be more than a direction
([paired, clustered bootstrap](./methodology.md#paired-clustered-bootstrap)). The seeded
bootstrap draws clusters by position, so a bound moves with the order of the queries: the
comparison sorts them by id, and the files give one interval.

**The treatment ran.** Each report records what its arm sent (`params`). The harness sends
`rerank` on every search and writes no report for an arm whose answers contradict it: a
search that ignores an argument, a baseline answer that names a reranker, or a rerank arm
in which no answer names one (`check_reranked`). The run's answers and the server's event
ledger, which are not committed, show a model call on every search of the rerank arm, each
pass making its own, none on a baseline search, and no answer with the degradation note
that a failed or late rerank call leaves. The run's server waited longer for a rerank than
the default `LOOM_KNOWLEDGE_SEARCH_RERANK_TIMEOUT_S`; the same records show no reranked
search that took longer than the default, so the longer wait changed no answer.

**What the result does not show.**

- The rerank arm is at the fixture's ceiling: its second pass misses one query on every
  metric. The fixture cannot rank this reranker against another one.
- The fixture is small, synthetic and written by the people who tune the search
  ([sources of bias](./methodology.md#sources-of-bias)). The 30 hits the reranker reads are
  almost a third of the 97 chunks, so the run says nothing about a relevant chunk outside
  that head, or about a corpus in which the head is a small share.
- An unanswerable query looks more answerable after the rerank, not less. The mean
  similarity of the top hit rises on both groups and the gap between them narrows, which
  leaves a similarity floor less room to abstain:

  | Mean similarity of the top hit | No reranker | Reranked, pass 1 | Pass 2 | Pass 3 |
  | ------------------------------ | ----------: | ---------------: | -----: | -----: |
  | 76 answerable                  |       0.539 |            0.568 |  0.568 |  0.568 |
  | 5 unanswerable                 |       0.355 |            0.398 |  0.398 |  0.401 |

- Not every answer of the rerank arm is reordered. In each pass some answers name no
  reranker (`reranked_by` is empty). The same uncommitted records show for each of them a
  model call that returned the order it was given: the answer holds the baseline's ten hits
  in the baseline's order. Every scored query among them has a full baseline score, so
  none could gain. The reports do not record which answers named a reranker, so the
  committed files give no count of them, and the model's replies are not kept.
- Latency is not measured. The rerank arm adds one model call to every search.
- The server's event ledger, also not committed, shows requests refused as rate limited
  during the ingest and the second baseline pass. The harness waits and sends a refused
  request again (`bench/_http.py`), and each then succeeded: every report scores all 76
  queries and counts no search without hits (`no_hits`). No query is excluded.

**Artifacts and reproduction.** `bench/results/knowledge_retrieval_baseline_1.json` and
`knowledge_retrieval_baseline_2.json` are the baseline arm's reports, and
`knowledge_retrieval_rerank_1.json` to `knowledge_retrieval_rerank_3.json` the rerank
arm's: the files the harness writes with `--out`, unchanged. Each holds its `instrument`
(the embedder `text-embedding-3-large` at 3072 dimensions, the server's `llm_model`
`gpt-6-luna`, the fixture and query digests, the chunk count and the server build), the
arm's `params`, the means by kind and every query's scores. The run calls those two models
and no other, and `bench/results/models.json` names the same two. The comparison reads the
reports and asks no server; it prints the numbers of the three tables:

```bash
PYTHONPATH=$PWD .venv/bin/python bench/knowledge_retrieval.py --compare bench/results/knowledge_retrieval_baseline_1.json bench/results/knowledge_retrieval_rerank_1.json bench/results/knowledge_retrieval_rerank_2.json bench/results/knowledge_retrieval_rerank_3.json
```

`tests/unit/test_knowledge_retrieval_compare.py` fails when a row of these tables is not
what the comparison gives for the committed reports. The
[run commands](./running.md#document-search) are in the running page.

### Memory at scale

`bench/scale_load.py` loads synthetic memories straight into the stores and then runs the
memory ops through one server built from source. Every key has 1 to 4 versions (2.4 on
average), `created_at` spreads over 360 days, 13 monthly partitions, and each embedding
row carries two 3072-dimension vectors (the fake embedder's width, which every `Quantized`
column is declared for). Two shapes:

- **single**: one org, one namespace, one agent and user `-`, so every search and every
  conflict check reads the whole namespace;
- **zipf**: 10,000 namespaces over 1,000 orgs, sized by a Zipf law of exponent 1, with 4
  agents and 100 users per namespace; a search reads one agent's and one user's rows.

The runs used local containers on a shared host: one machine with 32 cores and 61 GB,
ClickHouse 26.10 capped at 12 GiB (`max_server_memory_usage`), Postgres 16 in Docker with
`shared_buffers` 2 GB and no standby, other workloads beside them (1-minute load 13 to
224, recorded with every op). The Postgres latencies are pessimistic: a managed Postgres
on local NVMe commits faster, though a synchronous standby adds a round trip. The host's
free disk bounded the sizes; 1M keys and up did not fit beside both stores. Compare rows
of one setup, not absolute times. Every figure below is in
[`bench/results/scale_memory.json`](../../bench/results/scale_memory.json), each run with
its setup and, where the harness recorded it, its build.

The publication runs (the 8-writes-a-second `fleet` runs and the `parts` runs, below)
differ, as their setup says: ClickHouse 26.11 at its default memory limit, keys written or
sent during the run with no spread of `created_at`, and `parts` with no server.

**Bytes per key**, with the row shape these runs wrote (a commit's full `loom.memory` row
as JSON in Postgres), from the main runs (single 250k and 500k, zipf 200k), each
the first size its run recorded; later snapshots in the artifact and the 20,000-key runs
carry somewhat more per row, from parts with few rows. The "Per key" column is the single
250k Postgres run's bytes of each table after its ops divided by its 252,103 keys:

| Store      | Table               | Bytes                                           | Per key |
| ---------- | ------------------- | ----------------------------------------------- | ------: |
| ClickHouse | `memory_embeddings` | 13,170 to 13,212 per row                        |  13,212 |
| ClickHouse | `memory`            | 90 (single) to 163 (zipf) per head after merges |      92 |
| ClickHouse | `memory_versions`   | 107 to 110 per version                          |     264 |
| Postgres   | `memory_current`    | 1,594 to 1,623 per head                         |   1,623 |
| Postgres   | `memory_revisions`  | 2,149 to 2,150 per revision                     |   5,136 |

**Cost per million memories**, at list prices (AWS us-east-1: [ClickHouse
Cloud](https://clickhouse.com/pricing)'s Scale tier and its Managed Postgres, and AWS
on-demand rates for Loom's own nodes and volumes). `bench/cost_per_million.py` prints the
two tables below, and the sentences that state their inputs, from this artifact and the
prices file [`bench/results/cost_prices.json`](../../bench/results/cost_prices.json), and
`tests/unit/test_cost_per_million.py` fails when a table or sentence here is not what it
prints for the committed files:

```bash
PYTHONPATH=$PWD .venv/bin/python bench/cost_per_million.py
```

Each op's ClickHouse CPU per call sent, refused calls' statements included, measured on
20,000 keys in one namespace with ClickHouse capped at 4 GiB and 256 MB of Postgres
`shared_buffers` (the `cost_20k_*` runs' `clickhouse_cpu_ms_per_call`, each statement's
`OSCPUVirtualTimeMicroseconds`). The busy price is a floor: it prices CPU as if the service
ran fully used, and leaves out merges and the time a service sits idle. A ClickHouse
unit-hour of 2 vCPU costs $0.29846. Fixed for peak provisions the CPU for a peak of 3 times
the average rate at 50% busy, 6 times the busy price.

| Op                            | ClickHouse CPU a call (ms) | A million calls, busy | A million calls, fixed for peak |
| ----------------------------- | -------------------------: | --------------------: | ------------------------------: |
| `memory.get`                  |                    5 to 16 |        $0.22 to $0.68 |                    $1.3 to $4.1 |
| `memory.set`                  |                        215 |                  $8.9 |                             $53 |
| `memory.search`               |                 108 to 182 |          $4.5 to $7.6 |                      $27 to $45 |
| `memory.bulk_set`, 20 entries |                      1,761 |                   $73 |                            $440 |

The read ranges span the two authorities' runs. The write rows are the ClickHouse
authority's: under Postgres a write's ClickHouse inserts are sent by the publication
batch, whose statements are not tagged with the op, so that run's write figures leave them
out. A `set` and a `search` scan their scope, so their CPU grows with it, as their bytes
do (below). Postgres's compute is the instance's and was not metered per call. In the
Postgres run ClickHouse stalled, inserts past their deadline and reads timing out: of 200
`set` calls, 10 were answered 504 `BACKEND_TIMEOUT`, 2 were 503 `POSTGRES_UNAVAILABLE` and
6 passed the harness's 120 s client timeout; 32 of 200 `search` calls were 503
`PROJECTION_BEHIND`; and all 20 `bulk_set` calls were refused (13 `PUBLICATION_PENDING`, 7
`PROJECTION_BEHIND`).

The bill, in dollars a million memories a month, holds every line of a Postgres-mode cell,
each provisioned for the peak. The cell holds 250 million memories at 1.2 sets, 2.4
searches and 2.4 gets a memory a month, 49 million requests a day. Its ClickHouse runs at
50% busy at 3 times the average rate, resized to each cell's own peak. The low end prices
cells at 100% fill, the high end at 80%.

- **Fill**: the lines a cell pays whatever its traffic (Postgres, Loom's nodes and
  volumes, the publication passes and the scan headroom) cost more a memory in a cell
  closed below full; the other lines grow with the memories or the traffic.
- **The ends**: the low end takes the cheaper search, the fewer web processes,
  general-purpose worker nodes and the lighter compaction; the high end the dearer of each.
- **Scan headroom**: the scan threads may run above the cell's peak up to a higher busy
  share than the peak's own, so the room the peak's provisioning leaves under that share
  counts against them, down to no headroom at all.
- **Measured here**: gets and a set's reads take the Postgres run's CPU above; storage
  takes the bytes a key of the table above.
- **Stated in the prices file**: the cell and every input no run here measures. The runs'
  searches read 20,000 rows of the fake embedder's vectors, so the bill prices a search at
  a read set of 25,000 fact and chunk rows of real 3072-dimension vectors at full
  precision. The other inputs are the publication and entity re-emit CPU a set, Loom's
  processes, nodes and volumes, the erasure compaction pass and its backups, and the
  headroom for the threads a cell's scan slots can run.
- **Models**: tokens at the server's price table, for the models
  [`bench/results/models.json`](../../bench/results/models.json) names.
- **Not a line**: Postgres storage, on the instances' own disk and priced with them; the
  conflict resolver, off in the priced cell (`LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED=false`);
  event tables and egress, not priced.

| Line                                           | Basis                                                                              |        Low |       High |
| ---------------------------------------------- | ---------------------------------------------------------------------------------- | ---------: | ---------: |
| ClickHouse, searches                           | 2.4 a memory a month at 394 to 536 ms                                              |     235.19 |     319.95 |
| ClickHouse, gets                               | 2.4 a memory a month at 5.37 ms                                                    |       3.21 |       3.21 |
| ClickHouse, a set's reads                      | 1.2 a memory a month at 131.17 ms                                                  |      39.15 |      39.15 |
| ClickHouse, publication                        | 3.19 ms a set                                                                      |       0.95 |       0.95 |
| ClickHouse, entity re-emit                     | 2.08 ms a set                                                                      |       0.62 |       0.62 |
| ClickHouse, publication passes                 | 16 passes a second a cell beyond those in the per-set figure, 0.074 vCPU each      |       1.03 |       1.29 |
| ClickHouse, erasure compaction                 | 1.7 to 1.9 vCPU a cell                                                             |       1.48 |       1.66 |
| ClickHouse, headroom for scan slots            | 120 threads above the cell's peak at 54% busy                                      |      76.16 |      94.09 |
| ClickHouse storage and backups                 | 13.6 GB a million memories, 2 backups                                              |       1.03 |       1.03 |
| ClickHouse storage, backups of compacted parts | 30 TB a cell                                                                       |       3.04 |       3.04 |
| Postgres                                       | 3 i8g instances of 128 GiB of memory a cell                                        |      20.44 |      25.55 |
| Embeddings                                     | 88.3 tokens a set; 18.2 a query, 2 query embeds a search; `text-embedding-3-large` |      25.13 |      25.13 |
| Entity extraction                              | 99.2 input and 10.6 output tokens a set; `gpt-6-luna`                              |      18.26 |      18.26 |
| Loom web                                       | 354 to 421 processes a cell at 0.5 vCPU each                                       |      21.09 |      25.08 |
| Loom workers                                   | 32 vCPU of nodes a cell, general-purpose to memory-optimized                       |       3.81 |       6.25 |
| Loom volumes                                   | 2,048 GiB a cell                                                                   |       0.70 |       0.88 |
| **Total**                                      |                                                                                    | **451.29** | **566.14** |

**Ops**, p50 / p99 in ms at concurrency 5, 400 calls each (40 for `memory.bulk_set`, 20
entries a call), with the calls refused:

| Setup        | Authority  | `memory.get` | `memory.set` | `memory.bulk_set` (batched read) | `memory.search` | Refused      |
| ------------ | ---------- | -----------: | -----------: | -------------------------------: | --------------: | ------------ |
| single, 250k | Postgres   |     29 / 140 |  406 / 7,282 |                  21,614 / 41,906 |     697 / 2,446 | 1 bulk (503) |
| single, 250k | ClickHouse |     38 / 273 |  464 / 1,520 |                  22,104 / 57,220 |     739 / 2,703 | none         |
| single, 500k | ClickHouse |  115 / 1,839 |  619 / 6,758 |                          not run |         not run | none         |
| zipf, 200k   | Postgres   |     93 / 559 |  454 / 4,861 |                    2,284 / 6,126 |     347 / 1,849 | 8 bulk (503) |
| zipf, 200k   | ClickHouse |    120 / 763 | 909 / 28,071 |                    2,016 / 4,022 |         not run | none         |

The single 500k run stopped after `memory.set`, when the disk reached its floor; the zipf
ClickHouse run stopped after `memory.bulk_set`, when ClickHouse stalled (a `SYSTEM FLUSH
LOGS` ran past 180 s), and started on 186,494 heads, after the Postgres run's erasures.
Each "Refused" figure counts calls answered 503; no call of these runs was answered 500.
Neither authority was faster on every op: Postgres had the lower `get` and `set` p50,
ClickHouse the lower `set` p99 at 250k, in single runs on this host. Under Postgres
`memory.set` made 3.4 new parts a second per memory table at 250k, against 9.9 under
ClickHouse.

**The vector leg** (the statement of `memory.search` that ranks the scope's vectors,
codes-first), searched one call at a time:

| Scope                                           |  Namespace rows | Parts | Read (MiB) | p50 (ms) |
| ----------------------------------------------- | --------------: | ----: | ---------: | -------: |
| single, 250k                                    | 277,628 or more |    59 |        185 |      312 |
| the same after `OPTIMIZE TABLE … FINAL`         |         277,628 |    14 |        165 |      160 |
| single, 500k                                    | 527,628 or more |    69 |        283 |      301 |
| zipf, the largest namespace, one agent and user |          15,166 |    54 |         52 |      117 |
| zipf, the third namespace, one agent and user   |           6,285 |    53 |         43 |       69 |

In the single shape the scope is the namespace, and the leg reads about 0.56 to 0.70 KB
per row of it (the probes recorded no row count: the 250k rows are those after the
`OPTIMIZE`, which only removes rows, and the 500k rows are the load's). After the
`OPTIMIZE`, `memory.search` p50 fell from 671 to 392 ms at 250k. In the zipf shape the
scope is one agent's and one user's rows, about 1/400 of the namespace's: a scope of a few
dozen rows still reads tens of MiB, a granule of every part of its partitions.

**The write path's conflict check** reads the writer's scope too. At 250k, each `memory.set`
read 164 to 185 MiB. Reading its facts' peers through one batched join, `memory.bulk_set`
read 6.0 to 6.6 GiB a call, held up to 4.7 GiB in one statement and failed 65 to 93
statements a round of 20 calls on the memory cap, leaving 5 to 22 entries unchecked; reading
each fact's peers codes-first, the read `memory.set` and every bulk write take, it read 3.0
to 4.1 GiB, held at most 154 MiB and failed none (three rounds each, alternated on the same
rows).

**Erasure** at zipf 200k (`erasure.request`, purge), of different orgs and users in each
authority's run:

| Authority  | Scope                  |   Keys | Seconds | Outcome                                       |
| ---------- | ---------------------- | -----: | ------: | --------------------------------------------- |
| Postgres   | one user               |    590 |     235 | completed                                     |
| Postgres   | an org's 10 namespaces | 14,125 |     184 | completed                                     |
| ClickHouse | one user               |    113 |     186 | 504 `BACKEND_TIMEOUT` (a write past 60 s)     |
| ClickHouse | an org's 10 namespaces | 52,071 |     236 | failed: `memory.tombstone` read past its 30 s |

The org erasures ran with `external: false`, which skips the external backends' steps; on
these stores those are unconfigured stubs that erase nothing. During the ClickHouse runs
the erasure's mutations of `memory_embeddings` held the server: a `count()` over 19,941
rows took 153 s and a `system.mutations` lookup 184 s.

**Postgres** at zipf 200k (200,000 heads, 480,000 revisions as loaded): `VACUUM (ANALYZE)`
took 0.49 s for `memory_current` and 0.56 s for `memory_revisions`. After the Postgres
run's erasures (186,491 live heads), with 52,122 dead heads and 120,482 dead revisions
(the erasures' deleted rows plus a fifth of the rest rewritten in place), it took 0.57 s
for `memory_current` (275 MB of heap as loaded, so at least 0.48 GB/s) and 0.89 s for
`memory_revisions` (969 MB as loaded, at least 1.09 GB/s), both tables in the page cache;
a `COPY` of the largest org's rows of every memory table took 8.9 s for 351 MB.

**Several serving processes.** `memory.set` was sent open loop (each write at its time slot,
whatever earlier writes were doing, up to 512 in flight) at 15 and 150 a second over two
replicas of two web workers each (Postgres authority, small data, 4 GiB of memory for
ClickHouse). At 15 a second the host completed 8.6 a second; at 150 the 512-write cap held
what was sent to 57 a second, and the host completed 24 a second. ClickHouse got 4.3 to 5.7
new parts a second per memory table, no memory-table partition passed 55 active parts
(`parts_to_delay_insert` is 1,000) and at most 11 merges ran at once; their one sample after
the writes, taken after a log flush of unrecorded length, shows every memory-table partition
at 9 active parts or fewer and no merge running, but cannot time how long that took. The
refusals were the host's limits, all 503s: `PROJECTION_BEHIND`, `ADMISSION_CONTENDED` and
`OVERLOADED`. A rate of 1,500 a second would only raise the writes not sent at the cap, and
was not run.

The same open loop ran at 8 writes a second over 1, 4 and 16 single-worker processes, plus
one workers process, two minutes each, each in a fresh org on the stores the runs before it
left, with a 30-second settle after the writes (ClickHouse 26.11 on one node, Postgres
authority; a shared host with 32 cores, 1-minute load after the runs 24, 34 and 46). Parts
come from `system.part_log`, the backlog from `system.parts` and `system.merges` sampled
about once a second (a sample's own reads add to the wait, so a peak is a lower bound).
Every run served all 960 writes over 120 s (p50 125, 532 and 440 ms, p99 0.5 s, 1.7 s and
2.7 s), and all 960 were in `loom.memory` when the harness read it, after the settle and the
part log's flush. New parts a second, and active parts before the run and 30 seconds after
it:

| Processes | `memory`     | `memory_embeddings` | `audit_log`   | `agent_events` | `entity_edge_rows` | `entity_canonical_map` | Most active parts in a partition, any table |
| --------- | ------------ | ------------------- | ------------- | -------------- | ------------------ | ---------------------- | ------------------------------------------- |
| 1         | 4.84 (6 → 4) | 4.83 (7 → 11)       | 12.39 (7 → 5) | 7.62 (3 → 6)   | 7.94 (3 → 4)       | 7.94 (13 → 15)         | 14 (`memory_embeddings`)                    |
| 4         | 6.40 (4 → 6) | 6.37 (11 → 5)       | 14.11 (5 → 6) | 7.75 (6 → 3)   | 7.87 (4 → 4)       | 7.87 (15 → 17)         | 14 (`memory_embeddings`)                    |
| 16        | 7.90 (6 → 5) | 7.88 (5 → 6)        | 15.44 (6 → 6) | 7.61 (3 → 4)   | 7.91 (4 → 6)       | 7.91 (17 → 22)         | 11 (`audit_log`, `memory_embeddings`)       |

`loom.memory`'s inserts from the processes' flushes (`log_comment` `pg_batch.flush` in
`system.query_log`) were 477, 775 and 954 from the second of each run's first write to the
second after its last, 122 s, a little wider than the part-log window: 3.9, 6.4 and 7.8
flushes a second, carrying 2.0, 1.2 and 1.0 writes each. No flush left a write to the
delivery worker (the server logs hold no `pg_batch` line naming the delivery worker, and the
1-process run's flushes wrote 2,880 rows, its 960 writes' in `loom.memory` and its two
views); in the 1-process window the delivery worker also published, in 109 inserts, the
writes earlier, discarded runs had left it (921 writes of their orgs, none of this run's, by
the code-link queue's rows queued in the window), which is why that window's 4.84 new parts
a second pass its flushes' 3.9 (the 477 flushes and 109 delivery inserts are 4.87 a second
over the part-log window's 120.4 s, and at 16 processes the 954 flushes are 7.90 a second
over its 120.7 s, its new parts' rate; the flushes are counted over the query log's 122 s,
so both rates are high by up to about 1.3%). `audit_log` takes a flush's audit rows as well
as `memory.set`'s request-path ones, so more parts than publication alone; the `parts` runs
below do not write it. The other tables that take many parts are not publication's: the
graph projection's (`entity_edge_rows` and `entity_canonical_map` about a part a write,
`entity_edges`, `entity_edge_memories` and `entity_degree` 5.85 to 7.45 new parts a second)
and `agent_events`, which its own flush sends. The most active parts in a partition counts
the sample just before the run, the run and its settle, so it holds what a partition carried
in from earlier runs too. After the settle these runs report active parts per table, which
bound the per-partition ones: no table held more than 11, except `entity_canonical_map`,
which is partitioned by org: its 15 to 22 active parts are spread over every org written on
these stores, and no partition of it passed 7 in any of a run's samples. The decision is in
[publication](../architecture/storage-authority.md#publication).

A series is used only when every write each of its runs served was published by its own
process's flush before its settle ended. The other series left writes to the delivery worker
through parked refusal fences. A send treats any error after it passed its fences as one
that may have started the insert, including a refusal known to precede the send, so it
leaves its fences to expire, 142 s at the defaults. Here ClickHouse refused the insert short
of disk space (code 243), it started too late for the start guard after the host stalled, or
`rmt_carry` refused it before sending. In these runs a flush that met one of those stripes
waited at it up to the 60 s write limit, and its process, which sends one flush at a time,
held every later commit in its queue meanwhile: their 4 s leases ran out there
(`stage=queued`), and the waiting flush ended at the limit (`kind=admission_deadline`,
`fence_wait_s=60.01`, naming the parked fence). These series ran on one shared host with ClickHouse (on a 2 GiB tmpfs)
and Postgres on tmpfs, five runs each unless noted, at 8 writes a second for 120 s with a
30 s settle; the counts are the server logs' lines (`pg_batch: left to the delivery worker`,
by stage and cause, and `lease_writes: fences left to expire`), and the runs are not in the
artifact:

| Series                              | Runs with hand-offs | Writes left | Queued behind a flush | At a fence | Lease store | Other | Sends that parked fences | On a parked fence | Write p99, median run | 1-minute load |
| ----------------------------------- | ------------------- | ----------- | --------------------- | ---------- | ----------- | ----- | ------------------------ | ----------------- | --------------------- | ------------- |
| 16 processes                        | 3 of 5              | 469         | 429                   | 14         | 9           | 17    | 28                       | 333               | 0.4 s                 | 58 to 207     |
| 4 processes                         | 1 of 5              | 206         | 202                   | 4          | 0           | 0     | 4                        | 206               | 0.2 s                 | 13 to 40      |
| 16 processes, 64 orgs               | 5 of 5              | 1,163       | 1,069                 | 73         | 0           | 21    | 82                       | 1,035             | 18 s                  | 21 to 193     |
| 16 processes, 32 busy loops, 4 runs | 4 of 4              | 532         | 447                   | 27         | 28          | 30    | 28                       | 344               | 51 s                  | 120 to 204    |
| 1 process, 32 busy loops, 3 runs    | 3 of 3              | 601         | 514                   | 2          | 10          | 75    | 4                        | 126               | 13 s                  | 73 to 80      |

"On a parked fence" counts the writes left at a fence that a send parked in the 142 s
before, and those queued behind a flush that spent at least half their wait at such a fence.
The 146 sends that parked fences were refused for disk space (81), started too late (28),
were refused by `rmt_carry` before sending (34), or were refused as overloaded or cancelled
(3). "Lease store" is a fence take whose KeeperMap statement failed or timed out
(`LeaseUnavailable`), 38 of its 47 beside the busy loops; "Other" is sends that Postgres or
ClickHouse did not answer or refused as late, and commits whose lease ran out during the
heads read.

Bounding the fence wait by the flush's lease does not help. With the wait ending at the
group's earliest lease, the 16-process series left 1,958 writes and the 4-process one 2,150
(1-minute load 16 to 206), nearly all at a fence: a group's wait ends at its oldest commit's
lease, often under a second away, so a stripe held by a live sender fails a group of several
commits that the longer wait would have admitted (write p99 medians 18 s and 5.4 s). Handing
a commit the fences refused to the delivery worker at once as well left 1,602 at 16
processes (p99 median 0.5 s): sent one at a time, a refused group's commits had spent their
leases at the fence. Neither change is kept. What would cut these hand-offs is fewer parks:
a send known not to have started releasing its fences, which changes when fences are
released and needs a model of the fenced send first, and a flush that meets a busy stripe
not holding the rest of its process's queue.

**Flush-sized inserts without a server.** `parts` sends a flush's inserts into the memory
tables with no serving process in the way (not a flush's `audit_log` insert): each publisher
inserts a batch of 4 keys, created now, each with 1 to 4 versions (so `memory_versions` and
the code-link queue take about 2.4 rows a key where a new key's flush writes one; a key's
versions and vector 1 to 4 minutes after), into `memory`, `memory_versions`,
`memory_embeddings` and `memory_code_link_queue`, offered every 250 ms each, a process's
most on average, for two minutes and a 30-second settle, each run in a fresh org on the same
stores. Every insert lands in each table's current partition, as a new key's publication
does (an update keeps its key's `created_at`, so updates to older keys reach older months'
partitions too, which these runs do not measure; the runs, by their logs' times, crossed
neither a midnight nor, counting the rows' stamps up to 4 minutes ahead, a month's end). New
parts a second in each table, and the most active parts in one partition of any of them from
the sample just before the run through the run and its settle (what a partition carried in
included), then 30 seconds after the inserts. They are sampled as the fleet runs are, so a
peak is a lower bound:

| Publishers | Batches a second offered | Batches a second sent | New parts a second, each table | Most active parts in a partition | After the settle |
| ---------- | ------------------------ | --------------------- | ------------------------------ | -------------------------------- | ---------------- |
| 2          | 8                        | 7.7                   | 7.74                           | 15 (`memory_embeddings`)         | 9                |
| 5          | 20                       | 15.4                  | 15.37                          | 19 (`memory_embeddings`)         | 12               |
| 17         | 68                       | 21.4                  | 21.36                          | 58 (`memory_embeddings`)         | 9                |

Merges brought every partition down to 12 active parts or fewer by the end of the settle,
and none came near `parts_to_delay_insert` (1,000). A run keeps the peak and the parts
before and after, not each sample, so it shows a two-minute burst's peak brought down, not
where each partition started or whether the peak was still climbing when the inserts
stopped: a load held longer is not measured. A publisher waits for its two inserts a tick,
so their latency held every run below the pace offered, the 2-publisher run by its slowest
inserts (a publisher behind its pace sends its missed ticks back to back, where a process
sends at most a second's worth, until it catches up): the inserts took 100, 151 and 383 ms
on average (90th percentile 188, 347 and 983 ms; `system.query_log`'s finished inserts that
name the run's org) at 2, 5 and 17 publishers, on a host at a 1-minute load of 33, 58 and 62
at the ends.

**Extrapolated, and the ceiling hit first.** Each figure grows linearly with what it
reads:

1. **A read scope's vector scan (no vector index)**, at about one million memories in one scope
   (org, namespace, agent, user). At 0.6 KB a row, a search and every write's conflict
   check read 0.6 GB at 1M rows, 6 GB at 10M and 60 GB at 100M, each call: seconds per
   call before 10M. The size of the largest scope sets it, not the total number of
   memories.
2. **Erasure under the ClickHouse authority** is an observation, not a measured
   ceiling: at 200k keys, on a ClickHouse that had already stalled, its mutations of the
   vector table held the server's reads past their deadlines.
3. **One Postgres primary**, at 100M to 1B keys: 6.8 KB a key is 680 GB at 100M and
   6.8 TB at 1B. At the rates above, from tables in the page cache, a vacuum pass over 1B
   heads (1.6 TB) is near an hour and over their revisions (5.1 TB) over an hour, longer
   from disk; a one-org copy at 39 MB/s is half an hour for an org of 10M keys.
4. **ClickHouse storage**: 13.6 KB a key is 1.4 TB at 100M and 13.6 TB at 1B, nearly
   all of it vectors.

Reproduce, on a private ClickHouse and Postgres, with a server from source with background
workers off (for `fleet`, one more process with them on, so the delivery worker drains what
a flush leaves), auth off and the fake embedder (`.env` for the ClickHouse authority,
`.env.pg`, a copy of `.env` that adds `LOOM_STORAGE_AUTHORITY=postgres` and `LOOM_PG_DSN`).
The artifact records each run's setup (shape, size, caps, setting values); the commands
follow this pattern:

```bash
B="env PYTHONPATH=$PWD .venv/bin/python bench/scale_load.py"
$B load-ch --shape single --rows 250000     # or --shape zipf --rows 200000 --tenants 10000 \
                                            #   --orgs 1000 --agents 4 --users 100
$B --env .env.pg load-pg                    # into empty Postgres tables
$B --env .env.pg authority --to postgres    # start a server of that authority, then:
$B --env .env.pg pg --dump-org <org> --out <run>-pg-loaded.json      # vacuum and dump the rows as loaded
$B --env .env.pg measure --base-url <server> --shape single --out <run>-measure.json
$B --env .env.pg erase --base-url <server> --user <org>/<user> --org <org> --out <run>-erase.json
$B --env .env.pg pg --dead-fraction 0.2 --out <run>-pg-dead.json   # then vacuum with dead rows
$B --env .env.pg optimize --base-url <server> --shape single --out <run>-optimize.json
$B --env .env.pg fleet --base-url <server>,<server> --rate 15 --seconds 40 --settle 0 \
    --out <run>-fleet.json
$B --env .env.pg fleet --base-url <server>,... --rate 8 --seconds 120 --settle 30 \
    --org scale-fleet-<run> --out <run>-fleet.json
$B parts --publishers 5 --seconds 120 --settle 30 --out <run>-parts.json
$B authority --to clickhouse                # then measure and erase without --env .env.pg
```

The flush counts, the code-link queue's rows and a `parts` run's insert latencies come from
ClickHouse over the run's window (`<first>` and `<last>`, its output's `window_s`: when its
first write was sent and its last answered, in epoch seconds), and the server logs'
`pg_batch` lines name any write a flush left to the delivery worker:

```sql
-- the inserts into loom.memory by their op, and the rows they wrote, the views' included
SELECT log_comment, count() AS inserts, sum(written_rows) AS rows_written
FROM system.query_log
WHERE type = 'QueryFinish' AND query_kind = 'Insert' AND has(tables, 'loom.memory')
  AND event_time BETWEEN toDateTime(<first>) AND toDateTime(<last>) + 1
GROUP BY log_comment;
-- the writes published in the window, one queued row each, the run's org against the rest
SELECT org = '<org>' AS this_run, count() FROM loom.memory_code_link_queue
WHERE queued_at >= toDateTime(<first>) AND queued_at < toDateTime(<last>) + 2
GROUP BY this_run;
-- a parts run's insert latencies: the finished inserts that name its org
SELECT count(), quantile(0.5)(query_duration_ms), quantile(0.9)(query_duration_ms),
       max(query_duration_ms), avg(query_duration_ms)
FROM system.query_log
WHERE type = 'QueryFinish' AND query_kind = 'Insert' AND position(query, '<org>') > 0
  AND event_time BETWEEN toDateTime(<first>) AND toDateTime(<last>) + 1;
```

`authority --to` switches the recorded authority between runs on these private stores, which
a deployment never does. `measure --ops` and `--calls` narrow a run (the bulk peer read
rounds ran `--ops memory.bulk_set,memory.set --calls 100`, alternating the batched join and
the per-fact codes-first read), `pg` without `--dead-fraction` times a vacuum of the rows as
loaded, and `load-ch --offset` grows a load (the 500k run grew the 250k one).

#### Delivery drain rate

`scale_load.py drain` (`bench/scale_drain.py`) measures the
[release gate](../architecture/storage-authority.md#release-gates) on how fast the
publication lanes publish a backlog, as a cell has after a ClickHouse outage. It commits
revisions of 4,096-byte values owing their memory row, search document and audit row, with
no lease held, round-robin over `--namespaces` namespaces in up to 500 orgs, so the oldest
leases mix the namespaces and a 500-claim batch spans up to 500 of them. No search document
is in ClickHouse, and each revision's vectors are staged as its writer stages them, one
fixed vector of the embedder's size standing for them: the lanes build every document from
the stage and embed nothing, so no model is called. The harness then runs the real lane pass
(`pg_delivery.lane_pass`) in its own process, in rounds: a pass of each of
`LOOM_PG_PUBLISH_LANES` lanes side by side, then the audit outbox the `pg_delivery` worker
publishes, each round starting `LOOM_PG_PUBLISH_INTERVAL_MS` after the last one started,
until nothing is owed or `--max-seconds` (3,600) runs out. Owed counts the deliveries a
search waits for and the audit outbox's rows: a delivery claimed again after a cut pass
released it defers its audit row to the outbox.

- **Drain rate**: revisions published over the time from the first round's start until
  nothing was owed, the waits between rounds included. **Pass rate**: over the rounds' own
  seconds.
- **Sends**: a wrapper on `_try` counts the sends each round starts and times them; one on
  `check_time` marks a pass cut a lease into it, which releases the claims it did not send.
- **Fences**: `system.query_log`'s statements in the window on `loom._migration_lock`, the
  KeeperMap table that `refusals.publication` fences each memory send and each
  search-document send with; their summed `query_duration_ms`, so the round trips to them
  are not counted. The **N+1 projection** (derived, never the verdict) takes that time,
  split over the lanes, out of each round, which still lasts the lanes' interval; a run with
  a cut pass makes it an upper bound.
- **Postgres commits**: `pg_stat_database.xact_commit`, less the sampler's own reads, since
  `pg_stat_statements` is not loaded. Process CPU is `getrusage` over the wall time; loop
  lag is how late a 100 ms sleep wakes.

The harness refuses stores holding another org's rows, deliveries or outbox rows already
owed, a recorded authority other than Postgres, a Postgres with no synchronous standby
streaming or with commits that do not wait for it, another client session on it (a server
there would publish the backlog too), a provider's embedder, and an `--env` naming other
stores than the lanes' settings (`LOOM_ENV_FILE`). It voids a run in which a pass failed, a
publish failed or got no answer, or ClickHouse or Postgres stopped the audit outbox, and
exits non-zero unless every staged revision is in `loom.memory` and `loom.memory_embeddings`
at its version with no delivery owed or parked and the audit outbox empty. A run whose
1-minute load passed half the host's cores, or whose ClickHouse inserts' p90 passed 100 ms,
is marked saturated and gives no verdict; the verdict is read only from 20,000 new keys over
500 namespaces at the default settings, and names the change it calls for in order
(`scale_drain.decision`): none at or above 116, then the fences when the projection reaches
116, then the lanes' interval and batch when the pass rate does, then lanes in more
processes when the process is at its CPU limit, then more lanes.

No run of the lanes is recorded: the gate stays open until the harness runs on a host it
does not saturate. The fleet runs' 921 writes in 109 delivery inserts ([several serving
processes](#memory-at-scale)) were what earlier runs had left, published beside the fleet's
own flushes, so they show a backlog, not how fast it drains. `cell_trigger_gate.py`'s
`delivery_rps` times the fixture server's lanes draining 2,500 revisions of one namespace,
and its gate reads only the trigger on/off ratio.

```bash
# the gate's shape, then the other shapes and settings
PYTHONPATH=$PWD .venv/bin/python bench/scale_load.py drain --out bench/out/scale/drain.json
PYTHONPATH=$PWD .venv/bin/python bench/scale_load.py drain --namespaces 50 --backlog 5000 \
    --interval 0 --out bench/out/scale/drain-50-0.json
PYTHONPATH=$PWD .venv/bin/python bench/scale_load.py drain --namespaces 50 --backlog 2000 \
    --updates --out bench/out/scale/drain-50-revised.json
```

`--batch-rows`, `--interval` and `--lanes` set `LOOM_PG_DELIVERY_BATCH_ROWS`,
`LOOM_PG_PUBLISH_INTERVAL_MS` and `LOOM_PG_PUBLISH_LANES` for the run alone; `--updates`
revises keys staged and drained before the timer starts, so the held-document read, the head
re-read and the old vectors' retirement do real work.

#### Namespace write contention

`bench/write_contention.py` measures the [release
gate](../architecture/storage-authority.md#release-gates) on concurrent writes to one
namespace over several serving processes. Eight closed-loop clients send a mix weighted 40
`memory.get`, 20 `memory.set`, 15 `memory.search`, 4 `memory.delete`, 2 `memory.bulk_set` of
50 entries, 2 `memory.pin` and 6 working-memory calls, round-robin over 2 or 4 processes, to
five orgs whose first namespace, seeded with 2,000 memories, takes most of the writes. Each
delete forgets a key the run set. One profile spreads the writes over 20 user ids; the other
leaves every write's user id at `'-'`, so the writes of an org share one user scope, which a
Postgres forget locks whole. In both, each `memory.get` reads a seeded key as the user id
that seeded it, so the gets do the same work and the profiles differ only in their writes;
the load starts each seed's value with its key and reads every seed back. A materialized
view sleeps 100 ms on each insert into `loom.memory_embeddings`, so each search-document
send holds its KeeperMap fence, and under Postgres its heads, 100 ms longer. The ClickHouse
authority on the same build is the control.

- **Holds**: probes in each process time a commit from its refusal locks to the end of its
  transaction (a `memory.bulk_set` commit apart) and name the error each rolled-back commit
  raised, and time a search-document send's fence from its admission to the end of the send
  and, under Postgres, its heads from the head lock to the end of their transaction.
- **Waits**: Postgres logs each lock wait that passes 200 ms (`log_lock_waits`,
  `deadlock_timeout` 200 ms); the gate reads those on `memory_current`, `scope_generations`
  and `org_usage_counts`, by the relation a CONTEXT line names or, for a wait queued behind
  another waiter's tuple lock, by the table's OID. Each run records the server's logging
  settings and waits once on an advisory lock of its own; the report refuses a run logged
  with other settings and a log that lacks that wait or a UTC `%m [%p]` stamp, and counts
  the lines it read. It names a wait on a user scope's refusal lock, the advisory lock
  `refusals.lock_postgres` takes shared for a commit and exclusive for a forget, by its org
  and user id, from the keys the run records.
- **Answers**: each run counts the gets that found their row; the gate fails a run with a
  missed get, or with any 4xx but the 409 `PINNED_CONFLICT` that a `memory.set` or
  `memory.pin` draws when it lands close to one of the run's pinned rows, a correct answer
  the report counts apart as `pinned_conflicts`.
- **Code**: each run and each server start records its git head and a hash of its
  uncommitted diff and new files under `server/`, `schemas/` and the harness, and each
  run its servers' ports; `run` stops if its own stamp changes while its clients run. The
  report refuses probe files that are not one per port of the run, and a run whose servers
  ran other code or restarted inside its window.
- **Bulk returns**: the passes a `memory.bulk_set` call made through its verdicts after its
  first, under Postgres; a ClickHouse-only batch writes once.
- **Saturation**: each run counts the statements ClickHouse refused for memory in its window
  and records the host's highest 1-minute load, its cores and its highest memory stall (the
  share of 10 seconds in which every runnable task waited for memory, from Linux's pressure
  stall information); the gate gives no pass to a run with a refusal or an uncounted one,
  or whose load reached the cores or memory stall 5% (a saturated host is no verdict), and
  fails one with any 5xx but a 503 or a dropped connection. A run on a host without
  pressure stall information says why before its clients start, records it, and gives no
  verdict.

The report reads only the probe and Postgres log lines of the run's window. The runs used
one host with 32 cores shared with other workloads, ClickHouse 26.11 in Docker with 3 GiB of
memory and its data on a 6 GiB tmpfs (a run writes more than 2 GiB), `postgres:16` with no
standby on tmpfs with `fsync`, `synchronous_commit` and `full_page_writes` off, the fake
embedder and LLM, the background workers on the first process, and fresh stores for each run
of 90 seconds, with up to 400 Postgres connections. A run that gave no verdict for its host
was taken again. No run had a statement refused for memory. Times in ms, every figure in
[`bench/results/write_contention.json`](../../bench/results/write_contention.json):

| Authority  | Processes | User ids | Requests a second | Most load | Most memory stall % | ClickHouse memory refusals | Forgets    | Most 503s (op) | `memory.set` p50 / p99 | 503 codes                                  | Gated waits over 200 ms | Postgres log lines read | Commit hold p50 / p99 | Bulk commit hold p50 / p99 | Send fence hold p50 / p99 | Slowest `memory.bulk_set` / send fence hold | Send head hold p50 / p99 | Commits rolled back (single / bulk) | Rolled back on                  | Bulk returns to verdicts | Gate   |
| ---------- | --------- | -------- | ----------------- | --------- | ------------------- | -------------------------- | ---------- | -------------- | ---------------------- | ------------------------------------------ | ----------------------- | ----------------------- | --------------------- | -------------------------- | ------------------------- | ------------------------------------------- | ------------------------ | ----------------------------------- | ------------------------------- | ------------------------ | ------ |
| Postgres   | 2         | spread   | 28.2              | 17.2      | 1.01                | 0                          | 108 of 110 | bulk_set 5.8%  | 123.4 / 1406.0         | ADMISSION_CONTENDED 5, PROJECTION_BEHIND 2 | 1                       | 22                      | 8.4 / 382.7           | 31.4 / 290.0               | 154.6 / 598.1             | 4535.6 / 717.8                              | 129.4 / 354.5            | 67 of 794 / 35 of 100               | AdmissionMoved 102              | 7 of 69                  | fails  |
| Postgres   | 2         | `'-'`    | 33.8              | 16.3      | 0.14                | 0                          | 139 of 139 | none           | 176.9 / 2054.3         | none                                       | 0                       | 5                       | 9.1 / 163.2           | 24.8 / 140.2               | 147.8 / 414.1             | 4392.0 / 557.2                              | 127.0 / 335.4            | 319 of 1239 / 45 of 103             | AdmissionMoved 364              | 8 of 58                  | passes |
| Postgres   | 4         | spread   | 39.8              | 21.4      | 0.0                 | 0                          | 158 of 158 | bulk_set 8.7%  | 107.3 / 1216.9         | ADMISSION_CONTENDED 6                      | 0                       | 5                       | 4.9 / 265.4           | 15.4 / 227.9               | 139.1 / 442.2             | 4443.1 / 701.7                              | 123.2 / 281.9            | 164 of 1245 / 98 of 161             | AdmissionMoved 262              | 14 of 69                 | fails  |
| Postgres   | 4         | `'-'`    | 35.3              | 23.5      | 0.0                 | 0                          | 160 of 161 | bulk_set 3.7%  | 180.3 / 2486.2         | ADMISSION_CONTENDED 3                      | 0                       | 15                      | 5.2 / 132.2           | 16.4 / 125.0               | 139.4 / 340.5             | 4424.3 / 447.4                              | 123.7 / 263.7            | 492 of 1399 / 102 of 180            | AdmissionMoved 593, HeadMoved 1 | 15 of 81                 | fails  |
| ClickHouse | 2         | spread   | 31.5              | 19.1      | 0.0                 | 0                          | 127 of 129 | none           | 419.2 / 1302.5         | none                                       | –                       | –                       | –                     | –                          | 179.4 / 500.8             | 6876.3 / 833.5                              | –                        | –                                   | –                               | –                        | passes |
| ClickHouse | 2         | `'-'`    | 29.3              | 11.3      | 0.0                 | 0                          | 137 of 138 | none           | 449.8 / 1365.1         | none                                       | –                       | –                       | –                     | –                          | 182.8 / 440.0             | 7445.4 / 554.1                              | –                        | –                                   | –                               | –                        | passes |
| ClickHouse | 4         | spread   | 33.6              | 17.2      | 0.0                 | 0                          | 143 of 143 | none           | 419.7 / 1373.7         | none                                       | –                       | –                       | –                     | –                          | 171.6 / 450.2             | 5238.3 / 657.2                              | –                        | –                                   | –                               | –                        | passes |
| ClickHouse | 4         | `'-'`    | 35.2              | 24.3      | 0.0                 | 0                          | 138 of 141 | none           | 411.6 / 1217.5         | none                                       | –                       | –                       | –                     | –                          | 177.9 / 402.2             | 3778.3 / 502.0                              | –                        | –                                   | –                               | –                        | passes |

The runs in the table read every `memory.get` as user id u0, or `'-'` with every user id at
`'-'`, and counted no get outcome. A replay of each run's request choices from its recorded
seed, cut at its recorded request count (its `memory.get` count lands within 16 of the
recorded one), estimates that 24.5 to 28.1% of the gets with the writes spread and 67.0 to
72.9% with every user id at `'-'` answered `found: false`. That is an estimate, not a
measurement: the clients share one random generator whose delete draws depend on which sets
had answered, so the draw sequence drifts with timing. Their seed values did not start with
their key, and they record no commit. The table stays as measured.

**The gate fails under the Postgres authority** in three of the four runs, at both process
counts: each answered three to six writes `ADMISSION_CONTENDED` and passed 1% 503s on
`memory.bulk_set`, with three to six 503s in 69 to 81 calls, and the 2-process run with the
writes spread on `memory.pin` too. The 2-process run with every user id at `'-'` passed,
with no 503. One wait passed 200 ms on a gated table, counting waits queued behind another
waiter: in the 2-process run with the writes spread, a commit waited 200.2 ms to advance a
`scope_generations` row behind another commit. None did on `memory_current` or
`org_usage_counts`, and commit holds reached 132 to 383 ms at p99. Each report read 5 to 22
log lines of its window, the run's own advisory-lock wait among them. The 4-process run with
every user id at `'-'` logged two more waits, forgets waiting exclusively for the refusal
locks of org03's and org04's user `'-'`. That lock is the user scope a forget takes whole,
and the gate does not count it. Every rolled-back commit but one, which raised `HeadMoved`,
raised `AdmissionMoved`, the gap rule. A commit whose namespace moved since its capture
reads the rows committed in between, and a row another process committed cannot be ruled out
on this process's copy of the vectors, so the commit rolls back, waits for that row to reach
ClickHouse and reaches its verdict again (`server/memory/app/pg_admission.py`); a write
still moving at `LOOM_PG_ADMISSION_DEADLINE_MS` (3,000 ms) answers `ADMISSION_CONTENDED`.
With the writes spread over user ids 11% of the commits rolled back at 2 processes and 19%
at 4; with every user id at `'-'`, 27% and 38%. Locking heads before advancing the
generation would shorten the one gated wait; it would not change what fails.

**The ClickHouse control passes**: no 5xx answer, `memory.set` at 1.2 to 1.4 s p99, each
slowed send holding its fence 172 to 183 ms at p50 and 834 ms at most, the slowest
`memory.bulk_set` at 3.8 to 7.4 s, and 127 to 143 forgets a run. Its writes take no
namespace-wide lock and reach no verdict again at commit: same-key writes wait on the key's
fence, and in these runs a write took the stripe each row hashed to, so the slowed send held
back the writes that shared one with it. A forget takes every stripe of its user's scope, or of
its namespace's at user id `'-'` (`refusals.forget_fence`), and so waits for every write in
flight there. Two `'-'` runs under `excluded_runs` ran while a `'-'` forget took every
stripe of the user scope and so waited for every `'-'` write of its org: `memory.delete`
reached 4,191 and 3,187 ms at p99 there, against 2,417 and 1,717 ms in the table and 2,195
and 1,212 ms with the writes spread; under Postgres the `'-'` runs show no such rise. The
namespace fence helps this profile because org01 and org02 write to several namespaces and a
quarter of org00's writes go outside `main`. A fleet that writes to one namespace at `'-'`
keeps the whole cost, since a forget's refusal binds every write there
([release gates](../architecture/storage-authority.md#release-gates)).

A saturated host stalls statements unpredictably, which is why such a run gives no verdict.
The stall run under `excluded_runs`, taken before the harness recorded the host's cores and
memory stall, ran at a load of 33.5 on the 32 cores: a send held its fence 21.3 s, a
`memory.bulk_set` took 37.3 s, `memory.set` and `memory.search` each answered one
`BACKEND_UNAVAILABLE`, and the run's window outlasted its 90 seconds by 22.6 s. No run in
the table stalled: its slowest fence hold was under 1 s.

```bash
# Postgres: log_lock_waits=on, deadlock_timeout=200ms, log_timezone=UTC and the default
# log_line_prefix '%m [%p] '; the log is the server's output (docker logs).
B="env PYTHONPATH=$PWD .venv/bin/python bench/write_contention.py"
LOOM_INSTANCE_LABEL=iso:contention:7961 $B serve --port 7961 --probe probe_7961.jsonl
LOOM_INSTANCE_LABEL=iso:contention:7962 LOOM_BACKGROUND_WORKERS=off \
    $B serve --port 7962 --probe probe_7962.jsonl   # and so on for 4 processes
$B slow-send --ms 100
$B load --ports 7961 7962
$B run --ports 7961 7962 --mode users --seconds 90 --out users.json   # or --mode dash
$B slow-send --ms 0
$B report --run users.json --probe probe_7961.jsonl probe_7962.jsonl --pg-log pg.log
```

The control's processes and `run` take `LOOM_STORAGE_AUTHORITY=clickhouse` and no
`LOOM_PG_DSN`, and its `report` no `--pg-log`. An edit or a new file under `server/`,
`schemas/` or the harness, or any commit, between `serve` and the end of `run` voids the
run: `run` stops on one made while its clients run, and the report refuses one made before.
Commit write-ups after the run's report.

#### The usage events' retention

`bench/usage_window_gate.py` replays one namespace's usage under a retention of N days on
`loom.memory_usage_events` and under none, and compares the fact leg's top 10 on 500
seeded pools of 50 memories; its docstring gives the procedure and the non-vacuity rules.
It needs no provider, embedder or server:

```bash
PYTHONPATH=$PWD .venv/bin/python bench/usage_window_gate.py export --out /tmp/usage-dump
PYTHONPATH=$PWD .venv/bin/python bench/usage_window_gate.py run /tmp/usage-dump
```

On a local deployment's namespace with the most credits (1.49 million events over 159
days, 15,859 folded memories, 3 rejections at a quarantine threshold of 3):

| N        | Credits outside the window | Pools the window moves | Same top 10 | Quarantine changes | Verdict |
| -------- | -------------------------- | ---------------------- | ----------- | ------------------ | ------- |
| 31       | 280,304                    | 0 of 500               | 500         | 0                  | none    |
| 90       | 1,447                      | 0 of 500               | 500         | 0                  | none    |
| 180, 365 | 0                          | 0 of 500               | 500         | 0                  | none    |

No candidate gets a verdict. The fold reads only the `used_cited` credit, the retractions
and the credit clock from the window; every other counter comes from
`loom.memory_usage_totals`, which keeps the whole history. This namespace holds no
`used_cited` credit, and the window changes no pooled memory's fold; at 180 and 365 days
the history is also shorter than the window. The retention stays off by default until a
namespace that relies on `used_cited` credits passes.

### Documents at scale

`bench/documents_scale.py` loads a synthetic document corpus straight into ClickHouse
(`loom.chunks`, `loom.documents`, `loom.chunk_supersessions`), merges each table to one
part per partition, and sends `knowledge.search` through one server built from source.
Each leg sends one search a second for five minutes, `top_k` 10, then ten a second for
five minutes; a search is sent at its time whatever earlier ones are doing, with at most
128 in flight. A leg's bars are fixed in the harness before any run, and a missed bar
exits 1. The elements of a stored vector are equal within a row: the load draws one
random value for a row and stores it in every element. The server embeds each query with
the fake 3072-dimension embedder, so the run measures what a search costs, not what it
ranks.

The corpus, at `--size full` (`--size fifth`, the size published here, divides every
count by five):

- a chunk is about 1.6 KB of text from a 50,000-word vocabulary drawn with a Zipf skew,
  five chunks a document; one chunk of every 10,000 carries four planted literals. A
  query is six words drawn with the same skew, so most queries hold a word that nearly
  every chunk has;
- namespace `a`, the one searched: 300,000 documents in 1,500,000 live chunks, twelve
  sources by `uri_prefix`, the largest 100,000 documents;
- namespace `b`: 60,000 documents of class `imported` in 300,000 live chunks, with two
  retired versions each (600,000 retired chunk rows, 120,000 supersession rows);
  namespace `b0`: the same documents without retired versions;
- namespace `c`: 1,000,000 supersession rows and no chunk.

The run used local containers on a shared host: one machine with 8 cores and 31 GB,
ClickHouse 26.11 capped at 12 GiB, one server process with background workers off and
auth off, other workloads beside them (1-minute load 10 to 53, recorded with every row).
Compare rows of one setup, not absolute times. Every figure below is in
[`bench/results/documents_scale_fifth.json`](../../bench/results/documents_scale_fifth.json).

**Load.** The `fifth` size is 540,000 chunk rows, 84,000 documents and 224,000
supersession rows. It loaded in 177 s into one monthly partition of `loom.chunks` (10
parts as inserted, 45 MiB of text index) and merged in 128 s to one part with no text
index: a merge leaves the two text indexes out.

**One search a second**, 300 searches a leg. A time bar of the `fifth` size is one fifth
of the full bar plus 150 ms; a bar on rows or bytes follows the size's counts (1.1 rows
and 1.0 KB a live chunk the statement may rank):

| Leg                                   | Answered | p50    | p95    | p95 bar | The leg's statement: p95, rows, bytes | Rows bar | Bars held                |
| ------------------------------------- | -------: | ------ | ------ | ------- | ------------------------------------- | -------: | ------------------------ |
| `semantic`, all of `a`                |      300 | 397 ms | 620 ms | 650 ms  | 332 ms, 525,086 rows, 129 MiB         |  330,000 | time and bytes; not rows |
| `semantic-source`, the largest source |      300 | 488 ms | 787 ms | 350 ms  | 319 ms, 325,086 rows, 48 MiB          |  110,000 | none                     |
| `lexical`, ranked, all of `a`         |      130 | 17.0 s | 30.9 s | 650 ms  | 24.6 s, 556,580 rows, 2.64 GiB        |        — | none                     |
| `hybrid`, all of `a`                  |      133 | 15.0 s | 28.2 s | 950 ms  | 1.83 s, 526,172 rows, 139 MiB         |        — | none                     |

The statement is the vector leg's for `semantic`, `semantic-source` and `hybrid`, and
the ranked lexical one for `lexical`. Per search sent, ClickHouse used 456 ms of CPU for
`semantic`, 279 ms for `semantic-source`, 4.1 s for `lexical` and 4.2 s for `hybrid`;
the largest statement held 69 MiB, 68 MiB, 463 MiB and 502 MiB.

- **The codes-first scan holds.** The vector statement reads 452 bytes a live chunk,
  under the 1.0 KB bar; a stored vector is 6 KB. With stored vectors whose elements are
  equal within a row, every chunk is at one of two distances from a query, so the
  candidates the scan keeps all tie and the run does not show the read of full vectors
  that rescoring them takes on real vectors. The vector legs' rows, bytes and times
  leave that read out and are lower bounds.
- **The rows bar is missed by the supersession read.** The vector statement reads
  525,086 rows: the 300,000 live chunks of `a`, to the end of their last granule, and
  the 224,000 rows of `loom.chunk_supersessions`, every one of which belongs to `b` or
  `c`. Inside the largest source the same supersession rows are read beside 100,000
  chunks, and the statement takes as long (319 ms against 332 ms) though it reads 48 MiB
  in place of 129 MiB.
- **Lexical and hybrid search are not sustained at one a second at this size on this
  host.** The ranked lexical statement reads 2.64 GiB, 9.5 KB a live chunk: each
  matching chunk's text and its full vector. Searches queue behind each other, and 170
  of the 300 lexical searches and 167 of the 300 hybrid ones failed, all but six with
  503 `BACKEND_UNAVAILABLE`.

**Ten searches a second**, 3,000 searches a leg, where a leg may take three times its
p95 bar and no search may fail. No leg held:

| Leg               | Answered | 503 `BACKEND_UNAVAILABLE` | Not sent at 128 in flight | p95    | Bar      |
| ----------------- | -------: | ------------------------: | ------------------------: | ------ | -------- |
| `semantic`        |      500 |                     2,500 |                         0 | 6.2 s  | 1,950 ms |
| `semantic-source` |      374 |                     2,626 |                         0 | 6.1 s  | 1,050 ms |
| `lexical`         |      120 |                     2,494 |                       386 | 23.2 s | 1,950 ms |
| `hybrid`          |      126 |                     2,795 |                        79 | 22.1 s | 2,850 ms |

The vector statement stayed at a p95 of 703 ms (`semantic`) and 519 ms
(`semantic-source`). The refusals come from the session-protection check each search
runs: the server log shows its proof passing its five-second deadline, most often while
waiting for its coordination session, and such a search answers 503.

What the result says: on this host one namespace of 300,000 chunks answers a vector
search in 620 ms at p95 at one search a second, a lower bound, and neither lexical nor
hybrid search at that rate, nor any mode at ten a second. The lexical and hybrid legs
miss because the ranked lexical statement reads each matching chunk's text and full
vector, 9.5 KB a live chunk, and most queries hold a word that nearly every chunk has.
At ten a second the searches are refused by the session-protection check, not by the
vector statement, which stayed at a p95 of 703 ms. The vector search inside the largest
source is no faster than the search of the namespace: its statement reads the same
224,000 supersession rows, which do not shrink with the scope. The harness's other legs
(`hit-read`, `date-filter`, `recent`, `literal`, `upload`, `retired`, `purge`,
`backfill`) are not part of this result.

Reproduce, on a private ClickHouse the run may load and merge, with a server from source
with background workers off, auth off and `LOOM_EMBEDDING_MODEL=fake-ngram-3072`. The
first call loads and merges the corpus; `--size full` needs about 60 GB of free disk and
32 GB of memory:

```bash
PYTHONPATH=$PWD .venv/bin/python -m bench.documents_scale --size fifth \
    --leg semantic --leg semantic-source --leg lexical --leg hybrid
```

### Graph read cost

`bench/graph_read_cost.py` writes four namespaces straight into ClickHouse with the row
builders the write path uses, then sends each graph read 50 times, one at a time, through
one server built from source on the fake providers. For each read and fixture it reports
the rows and bytes the request's statements read (`system.query_log`, by the request's
tag, as the mean of the 50 calls) and the p50 and p95 of the request at the client
(nearest rank). A read that answers nothing fails the run.

Every memory row of a fixture names two entities, which is one co-occurrence pair, and
states relations from the first of them; each fact is linked to the value that states it
(`loom.entity_edge_rows`, `loom.entity_triple_rows`). The first tenth of the rows pair
the entity `hub` with an entity of their own, which no other row names. The rest pair an
entity with one of the nine after it, so an entity other than the hub holds the same
number of facts at both sizes and none of them with the hub. A tenth of the rows are tombstoned and keep their facts and links. A tenth are
revised once, and the revision states the same facts, so those are observed twice and
linked to both values. A search document is written for at most 5,000 live rows spread
over the fixture, so `memory.search` answers and its vector scan is the same size in
every fixture.

| Fixture           | Memory rows | Co-occurrence pairs                   |  Relations |
| ----------------- | ----------: | ------------------------------------- | ---------: |
| `hub-large`       |   1,000,000 | 1,000,000, 100,000 of them with `hub` |  1,000,000 |
| `relations-large` |   1,000,000 | 1,000,000, 100,000 of them with `hub` | 10,000,000 |
| `hub-small`       |     100,000 | 100,000, 10,000 of them with `hub`    |    100,000 |
| `relations-small` |     100,000 | 100,000, 10,000 of them with `hub`    |  1,000,000 |

**The bar.** A change to a graph read is held to the baseline of the same machine, read
by read and fixture by fixture: its p50 is at most 1.25 times the baseline's and its p95
at most 1.5 times. A read filtered by the name of an entity other than the hub
(`facts.list` by subject, `facts.related`, `facts.traverse` and `facts.path` from such an
entity) is also held on the rows it reads beyond the baseline's on the same fixture: on a
large fixture it adds at most twice what it adds on the small fixture of the same shape
(`hub-small` for `hub-large`, `relations-small` for `relations-large`), where the small
figure counts as at least one index granule (8,192 rows), because a read cannot read less
than a granule and a smaller difference is noise. A read that reads what the baseline
reads is inside at any size, a join that reads the namespace's links adds rows in
proportion to the table and is over, and a leg that reads by key is inside when the rows it
adds do not grow with the namespace. `--run --baseline` prints `inside` or `over` for each
read and exits 1 when one is over. A read with no baseline row is over, and so is one whose
rows rule lacks a baseline row on the small fixture of the pair: the run prints
`no baseline for <fixture>: rows rule not applied`. A read not run on the small fixture of
the pair is over too: the run prints `not run on <fixture>: rows rule not applied`.

**The baseline.** One machine of 8 cores and 31 GB with other workloads beside the run,
ClickHouse and one server process built from source, with background workers off, auth
off and the fake providers. The times compare runs of one machine and are not a promise
of latency. The committed file,
[`bench/results/graph_read_cost.json`](../../bench/results/graph_read_cost.json), holds
the two small fixtures; a run of the large ones adds their rows to it.

| Read                                  | Fixture           | `read_rows` | `read_bytes` |       p50 |       p95 |
| ------------------------------------- | ----------------- | ----------: | -----------: | --------: | --------: |
| `facts.list`                          | `hub-small`       |     114,688 |    2,730,163 |  218.4 ms |  913.8 ms |
| `facts.list`                          | `relations-small` |   1,103,504 |   25,135,348 |  990.8 ms | 2223.1 ms |
| `facts.list by subject`               | `hub-small`       |       8,192 |      123,372 |  100.4 ms |  404.1 ms |
| `facts.list by subject`               | `relations-small` |      42,245 |      948,456 |  123.6 ms | 1159.1 ms |
| `facts.related`                       | `hub-small`       |     122,880 |    1,160,131 |  103.0 ms |  706.2 ms |
| `facts.related`                       | `relations-small` |   1,113,029 |    9,679,699 |  241.9 ms |  772.8 ms |
| `facts.traverse from the hub`         | `hub-small`       |     292,548 |    2,772,616 |  558.8 ms | 1654.1 ms |
| `facts.traverse from the hub`         | `relations-small` |     298,821 |    4,066,147 |  375.1 ms | 1789.3 ms |
| `facts.traverse`                      | `hub-small`       |     285,537 |    2,474,958 |  286.4 ms | 1042.2 ms |
| `facts.traverse`                      | `relations-small` |     395,180 |   11,051,292 |  433.5 ms | 1621.0 ms |
| `facts.traverse labeled from the hub` | `hub-small`       |     303,105 |    4,366,535 |  454.4 ms | 1462.3 ms |
| `facts.traverse labeled from the hub` | `relations-small` |   2,164,184 |   24,270,018 | 1304.2 ms | 2891.9 ms |
| `facts.traverse labeled`              | `hub-small`       |     294,913 |    4,014,525 |  492.5 ms | 1314.2 ms |
| `facts.traverse labeled`              | `relations-small` |   2,275,589 |   26,120,556 | 1062.5 ms | 2699.9 ms |
| `facts.path`                          | `hub-small`       |     236,385 |    3,641,559 |  249.7 ms |  801.9 ms |
| `facts.path`                          | `relations-small` |     347,777 |   12,461,365 |  263.8 ms |  719.0 ms |
| `memory.search in graph mode`         | `hub-small`       |     245,967 |   44,956,465 | 1741.0 ms | 3706.6 ms |
| `memory.search in graph mode`         | `relations-small` |     295,743 |   41,402,902 | 1548.6 ms | 4117.3 ms |

What the baseline says: of the reads that name an entity other than the hub, only
`facts.list` by subject reads that entity's rows alone (8,192 and 42,245 rows).
`facts.related` reads 122,880 rows on `hub-small` and 1,113,029 on `relations-small`,
whose relation tables hold 110,000 and 1,100,000 rows, and a walk over relations reads
about twice that (294,913 and 2,275,589). `memory.search` reads 41 to 45 MB a call, most
of it from the search documents (`loom.memory_embeddings`), which are as many in both
fixtures.

**Pairs read under the support rule.** An unlabeled `facts.traverse` and a `facts.path`
over pairs keep a pair only while a live row names it
([entity graph](../features/entity-graph.md)). Each hop and each path frontier reads the
links of the pairs it reached, by pair, and the rows those links name from
`loom.memory`, by their sort key, each once in the statement. The table and the
paragraphs under it are of a run in which the test found those rows through the pairs'
key links and the stored versions of their key names, in five reads, twice with `as_of`,
with one read of the namespace's retention window; the test in two reads is in the
table under "Pairs a hop tests". The table holds the two small fixtures, after the relink worker's first sweep has
gone past them, against a server built without the rule beside the server under test on
the same ClickHouse. Each read was sent 50 times to one server and then 50 times to the
other: three such turns for the three reads over pairs, whose medians are shown, and one
turn for the reads the rule leaves alone.

| Read                                  | Fixture           | `read_rows` without the rule | `read_rows` | `read_bytes` | p50 without the rule |      p50 | p50 ratio | p95 without the rule |       p95 | p95 ratio | Bar    |
| ------------------------------------- | ----------------- | ---------------------------: | ----------: | -----------: | -------------------: | -------: | --------: | -------------------: | --------: | --------: | ------ |
| `facts.list`                          | `hub-small`       |                      119,202 |     119,273 |    2,993,105 |             123.6 ms | 143.7 ms |      1.16 |             145.5 ms |  281.5 ms |      1.93 | over   |
| `facts.list`                          | `relations-small` |                    1,086,279 |   1,108,358 |   24,116,306 |             758.7 ms | 770.9 ms |      1.02 |            1395.4 ms | 1485.4 ms |      1.06 | inside |
| `facts.list by subject`               | `hub-small`       |                        8,192 |       8,192 |      123,372 |              41.8 ms |  30.9 ms |      0.74 |             165.6 ms |   66.0 ms |      0.40 | inside |
| `facts.list by subject`               | `relations-small` |                        8,356 |       8,356 |      132,227 |              51.0 ms |  48.0 ms |      0.94 |             107.0 ms |  324.8 ms |      3.04 | over   |
| `facts.related`                       | `hub-small`       |                      122,880 |     122,880 |    1,159,686 |              59.1 ms |  49.7 ms |      0.84 |             133.3 ms |   80.2 ms |      0.60 | inside |
| `facts.related`                       | `relations-small` |                    1,111,860 |   1,111,860 |    3,001,032 |             111.2 ms |  89.1 ms |      0.80 |             252.3 ms |  230.5 ms |      0.91 | inside |
| `facts.traverse from the hub`         | `hub-small`       |                      292,545 |     372,450 |    6,879,534 |             218.0 ms | 567.8 ms |      2.60 |             332.0 ms |  734.5 ms |      2.21 | over   |
| `facts.traverse from the hub`         | `relations-small` |                      302,325 |     367,071 |    6,444,682 |             357.9 ms | 745.6 ms |      2.08 |            1006.6 ms | 1228.0 ms |      1.22 | over   |
| `facts.traverse`                      | `hub-small`       |                      285,537 |     340,846 |    4,743,219 |             215.6 ms | 446.7 ms |      2.07 |             385.6 ms |  628.2 ms |      1.63 | over   |
| `facts.traverse`                      | `relations-small` |                      307,013 |     364,765 |    4,940,487 |             255.8 ms | 552.2 ms |      2.16 |             479.8 ms | 1388.6 ms |      2.89 | over   |
| `facts.traverse labeled from the hub` | `hub-small`       |                      303,105 |     303,105 |    4,364,903 |             305.3 ms | 276.0 ms |      0.90 |             581.5 ms |  711.8 ms |      1.22 | inside |
| `facts.traverse labeled from the hub` | `relations-small` |                    2,166,549 |   2,166,549 |   11,763,380 |             899.7 ms | 862.9 ms |      0.96 |            2192.1 ms | 2008.8 ms |      0.92 | inside |
| `facts.traverse labeled`              | `hub-small`       |                      294,913 |     294,913 |    4,013,507 |             268.1 ms | 291.8 ms |      1.09 |             382.1 ms |  575.8 ms |      1.51 | over   |
| `facts.traverse labeled`              | `relations-small` |                    2,274,234 |   2,274,234 |   11,662,553 |             751.8 ms | 751.3 ms |      1.00 |            1441.4 ms | 1645.5 ms |      1.14 | inside |
| `facts.path`                          | `hub-small`       |                      236,385 |     291,300 |    5,864,680 |             168.7 ms | 367.6 ms |      2.18 |             353.3 ms |  538.0 ms |      1.52 | over   |
| `facts.path`                          | `relations-small` |                      259,777 |     315,983 |    6,260,600 |             210.2 ms | 438.4 ms |      2.09 |             711.0 ms | 1066.4 ms |      1.50 | over   |
| `memory.search in graph mode`         | `hub-small`       |                      240,605 |     240,602 |   38,896,113 |             536.5 ms | 622.3 ms |      1.16 |             779.5 ms |  945.2 ms |      1.21 | inside |
| `memory.search in graph mode`         | `relations-small` |                      252,495 |     252,495 |   41,157,149 |             991.7 ms | 862.4 ms |      0.87 |            1550.4 ms | 1780.4 ms |      1.15 | inside |

The three reads over pairs are over the bar on p50 on both fixtures: between 2.07 and
2.60 times on the medians and past 1.25 in each of their three turns. A walk is over it
on p95 on both fixtures, and a walk from the hub and `facts.path` on `hub-small`. A call
takes 199 to 388 ms longer than without the rule, which is 157 to 298 ms past the bar.

A walk reads 55,309 rows a call more than without the rule on `hub-small` and 57,752 on
`relations-small`, a path 54,915 and 56,206, and a walk from the hub, whose first hop
reaches 10,000 pairs, 79,905 and 64,746. Most of them are the index granules of the two
link tables, 8,192 rows each, which a read cannot read less of, and in that run the
links were read twice, for the pairs and for their users, and the row read visited every
identity of the links' users under the pairs' key names, across agents and sessions,
with each stored version. The row read of the test in two reads takes only the keys the
links name; tests hold it level as a key name gains holders and sessions
(`test_a_walk_reads_no_more_memory_rows_as_a_key_name_gains_holders`,
`test_a_walk_reads_no_more_memory_rows_as_a_key_name_gains_sessions`).

The time is the reads, not their rows. In that run the test added five keyed reads to a
statement that reads one table without it: the links for the pairs and for their users,
the key links, the identities and the rows. The reads the rule leaves alone send the
statements they sent without the rule, and moved between 0.74 and 1.16 times on p50 in
their one turn, with three of their rows past the bar on p95, so a p95 ratio from one
turn is not a finding. The large fixtures were not run, so the rows rule of the bar is
not applied here; two more tests hold the link read and the row read level as a
namespace grows under other pairs and other key names
(`test_a_walk_from_a_hub_reads_no_more_link_rows_as_the_namespace_grows`,
`test_a_walk_reads_no_more_memory_rows_as_the_namespace_grows`).

**Pairs a hop tests.** A hop and a path frontier test only the pairs a parent can keep:
each parent's first `4 × top_k_per_hop` pairs in rank order, with a second read that
tests every pair when those cannot answer ([entity graph](../features/entity-graph.md)).
The table is of a local run under load on the two small fixtures, after the relink
worker's first sweep, with three servers on one ClickHouse: one built without the rule,
one that tests every pair a hop reached, and the server under test. Each read was sent
50 times to each server in turn, five such turns. The times are the medians of the
turns, `read_rows` is of the first turn, the ratios without a name and the bar are
against the server without the rule, and the ratios "to every pair tested" are against
the second server.

| Read                          | Fixture           | `read_rows` without the rule | `read_rows` every pair tested | `read_rows` | p50 without the rule | p50 every pair tested |      p50 | p50 ratio | p50 to every pair tested | p95 without the rule | p95 every pair tested |      p95 | p95 ratio | p95 to every pair tested | Bar  |
| ----------------------------- | ----------------- | ---------------------------: | ----------------------------: | ----------: | -------------------: | --------------------: | -------: | --------: | -----------------------: | -------------------: | --------------------: | -------: | --------: | -----------------------: | ---- |
| `facts.traverse from the hub` | `hub-small`       |                      296,549 |                       323,075 |     305,675 |             283.5 ms |              557.6 ms | 463.8 ms |      1.64 |                     0.83 |             878.7 ms |              977.0 ms | 889.7 ms |      1.01 |                     0.91 | over |
| `facts.traverse`              | `hub-small`       |                      285,537 |                       304,522 |     304,522 |             277.8 ms |              440.8 ms | 437.6 ms |      1.58 |                     0.99 |             647.1 ms |              968.1 ms | 974.3 ms |      1.51 |                     1.01 | over |
| `facts.path`                  | `hub-small`       |                      236,385 |                       255,201 |     255,201 |             172.9 ms |              347.0 ms | 389.5 ms |      2.25 |                     1.12 |             439.7 ms |              799.4 ms | 816.6 ms |      1.86 |                     1.02 | over |
| `facts.traverse from the hub` | `relations-small` |                      320,028 |                       345,355 |     329,143 |             309.3 ms |              638.2 ms | 515.5 ms |      1.67 |                     0.81 |             707.4 ms |             1402.9 ms | 921.3 ms |      1.30 |                     0.66 | over |
| `facts.traverse`              | `relations-small` |                      308,932 |                       329,043 |     329,040 |             271.5 ms |              457.0 ms | 487.5 ms |      1.80 |                     1.07 |             746.2 ms |             1187.4 ms | 956.9 ms |      1.28 |                     0.81 | over |
| `facts.path`                  | `relations-small` |                      259,777 |                       279,233 |     279,236 |             183.5 ms |              337.5 ms | 397.3 ms |      2.17 |                     1.18 |             614.6 ms |              970.1 ms | 912.6 ms |      1.48 |                     0.94 | over |

The p50 and p95 ratios of the server under test in each turn:

| Read                          | Fixture           | Against           |     Turn 1 |     Turn 2 |     Turn 3 |     Turn 4 |     Turn 5 |
| ----------------------------- | ----------------- | ----------------- | ---------: | ---------: | ---------: | ---------: | ---------: |
| `facts.traverse from the hub` | `hub-small`       | without the rule  | 1.28, 1.58 | 1.75, 0.70 | 1.87, 1.67 | 1.56, 0.91 | 1.69, 3.22 |
| `facts.traverse from the hub` | `hub-small`       | every pair tested | 0.69, 1.22 | 0.83, 0.56 | 0.90, 1.02 | 0.79, 0.82 | 0.82, 1.33 |
| `facts.traverse`              | `hub-small`       | without the rule  | 1.74, 1.29 | 1.47, 1.08 | 1.66, 1.47 | 1.66, 1.81 | 1.81, 1.21 |
| `facts.traverse`              | `hub-small`       | every pair tested | 0.96, 1.21 | 0.86, 0.87 | 1.05, 1.42 | 1.05, 1.10 | 1.05, 0.90 |
| `facts.path`                  | `hub-small`       | without the rule  | 2.07, 1.08 | 2.03, 1.95 | 2.38, 2.78 | 2.25, 1.43 | 4.44, 2.78 |
| `facts.path`                  | `hub-small`       | every pair tested | 1.01, 1.19 | 1.06, 0.97 | 1.16, 1.62 | 1.12, 0.55 | 1.61, 1.23 |
| `facts.traverse from the hub` | `relations-small` | without the rule  | 1.80, 2.28 | 1.61, 1.14 | 2.06, 2.14 | 1.67, 1.32 | 1.39, 1.20 |
| `facts.traverse from the hub` | `relations-small` | every pair tested | 0.76, 1.34 | 0.73, 0.50 | 0.91, 1.06 | 0.81, 0.91 | 0.45, 0.48 |
| `facts.traverse`              | `relations-small` | without the rule  | 1.70, 1.53 | 1.92, 2.39 | 1.92, 1.25 | 1.65, 0.98 | 1.93, 1.91 |
| `facts.traverse`              | `relations-small` | every pair tested | 1.07, 0.93 | 1.05, 1.28 | 1.09, 0.89 | 0.98, 0.67 | 1.08, 0.82 |
| `facts.path`                  | `relations-small` | without the rule  | 2.24, 1.26 | 2.13, 2.00 | 2.17, 1.48 | 2.26, 1.71 | 2.37, 2.29 |
| `facts.path`                  | `relations-small` | every pair tested | 1.07, 1.22 | 1.05, 0.91 | 1.20, 0.94 | 1.06, 1.11 | 1.32, 1.29 |

A walk from the hub tests 80 of the hub's 10,000 pairs at its first hop. It reads 9,126
rows a call more than without the rule on `hub-small` and 9,115 on `relations-small`,
where the test of every pair reads 26,526 and 25,327 more, and its p50 is 0.83 and 0.81
times that of the test of every pair on the medians. A walk from another entity and a
path reach no parent with more pairs than a window, so they read what the test of every
pair reads, 18,816 to 20,108 rows a call more than without the rule. Their p50 is 0.99
to 1.18 times that of the test of every pair: the statement ranks and counts each
parent's pairs before it tests them. No parent of these fixtures is short, so no read of
the run was made twice.

Against the server without the rule the three reads are over the bar on p50 on both
fixtures: between 1.58 and 2.25 times on the medians. What a call still adds is the two
keyed reads of each hop and frontier: the window bounds the pairs they are asked about,
not their number. The large fixtures were not run, so the rows rule of the bar is not
applied here; a test holds the rows the support test reads level as a hub gains pairs
whose rows lie spread over the sort key of `loom.memory`
(`test_a_hop_from_a_hub_tests_no_more_rows_as_the_hub_gains_pairs`). The run takes the
commands below with one `--run` a server and turn, each naming its server with
`--base-url`.

**Relations read under the support rule.** `facts.list`, `facts.related` and a labeled
`facts.traverse` keep a triple only while a live row states it
([entity graph](../features/entity-graph.md#factslist)). They make the two reads a hop
over pairs makes, for triples: the links of the triples under test, by triple, and the
rows those links name. `facts.list` by subject tests the triples the entity has,
`facts.related` the triples of the entity's strongest `4 × top_k` neighbours and
every triple of the entity when those are short, a labeled hop tests each parent's first
`4 × top_k_per_hop` triples, and an unfiltered `facts.list` tests the strongest
`4 × (limit + 1)` triples of the namespace, then the strongest `50 × (limit + 1)` when
those hold fewer than a page. The tables
above are of runs in which these four reads did not apply the rule, so they do not hold
them to the bar. Two tests hold what the rule reads. The largest statement of a list by
subject reads 8,238 rows both in a namespace of 40,000 links and in one of 400,000
(`test_a_list_by_subject_reads_no_more_link_rows_as_the_namespace_grows`), and an
unfiltered list stops at its last tested candidate and reports `truncated`
(`test_a_list_of_the_whole_namespace_tests_a_bounded_run_of_candidates`). A third holds
when `facts.related` is read a second time
(`test_the_neighbours_of_an_entity_are_tested_from_its_strongest`). The commands below
hold the four reads to the bar on a machine: `--run` on a server built without the rule,
then on the server under test with `--baseline`.

Reproduce, on a ClickHouse started for the run, with a server from source with background
workers off and the fake providers. The support-rule table needs a sweep of the
`graph_relink` worker that keys links to have gone past the fixtures: until then the rule
is not applied, and a server with background workers off never runs the worker. After
`--build`, start the server under test with `LOOM_BACKGROUND_WORKERS=on` (the worker has
no switch of its own) until the last number of the worker's cursor is 1 or more, then
start it with workers off again. The cursor is the newest the worker left in
`loom.worker_status`, a JSON list whose last number counts the sweeps it has finished
since sweeps key links:

```sql
SELECT argMax(resume_cursor, version) FROM loom.worker_status
WHERE worker = 'graph_relink' AND resume_cursor != ''
```

The fixtures are registered as bench namespaces: a server that runs the `namespace_gc`
worker erases one left without a write for
`LOOM_NAMESPACE_GC_IDLE_HOURS` (24 by default), and it is then built again. `--build` refuses a
ClickHouse that holds another organization's memory; the large fixtures take `--fixture
hub-large --fixture relations-large`, and a run adds its fixtures to the file `--out`
names. The committed file is one machine's run: to hold a change to the bar, run on `main`
first and pass that run as `--baseline`:

```bash
B="env PYTHONPATH=$PWD .venv/bin/python -m bench.graph_read_cost --base-url http://localhost:7790 --org graph-cost"
$B --build --fixture hub-small --fixture relations-small
# with the server on main
$B --run --fixture hub-small --fixture relations-small --out bench/out/graph_read_cost_main.json
# with the server on the change, after a graph_relink sweep that keys links has gone past both fixtures
$B --run --fixture hub-small --fixture relations-small --out bench/out/graph_read_cost.json \
    --baseline bench/out/graph_read_cost_main.json
$B --erase
```

### Source worker copies

`bench/source_worker_copies.py` sets up owner-only worker sources through the operations a
person calls, then runs a fixed number of `knowledge_source_sync` passes against one Loom
process. Each pass copies due resources through the bundled source worker and checks stored
copies, which must be confirmed every half of `LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS` to
stay served. The worker reads two owned fixture MCP upstreams, one through `resources/read`
and one through a mapped tool, with 20 ms added to each upstream read and 2 ms to each
credential lookup. After the first pass at whose end every faulted resource holds a copy,
six resources start failing on purpose: one upstream denial, one empty document
(`unsupported`), one read that stalls past the deadline, one 503 and two slow reads, each on
its own source. No model or provider is called: the server runs the `fake-ngram-1024`
embedder and the `fake` LLM.

The metric is whether every source's listing stays younger than the stale window
(`listing.served`, and `lapses` for a source served at one pass and not the next), with
Loom's latency per copy and per check (authority read to the check after the worker's reply,
confirmed requests only), each source's turn time, sources a pass never reached, pass-bound
marks, `overloaded` refusals and the worker's 429s. Percentiles are nearest rank. Each run's
file, as the workflow wrote it but for the harness path, cut to its basename, is in
[`bench/results/source_worker_copies.json`](../../bench/results/source_worker_copies.json)
with its `gh workflow run` command. Each run used one GitHub-hosted `ubuntu-24.04` runner,
holding Loom, ClickHouse, Postgres with a synchronous standby, the worker and the upstreams.
The files record the Loom and worker settings and Python 3.12.16, not the runner's CPU or
memory. No pass timed out, no run stopped early and none recorded a harness error.

**Copy concurrency 1 and 2**, on the workflow defaults: 24 sources of 10 resources over 4
collections, 8 passes 60 s apart, a 180 s pass bound (45 s for the mirrored phase), a 240 s
stale window and 40 copies a pass. The worker allows 8 requests at once, 4 per org. Each
pair ran both settings on one build, pair B on a later build than pair A (the file's
`builds` names each run's commit); a column names the pair and the copy concurrency:

| Over 8 passes              |        A, 1 |        A, 2 |        B, 1 |        B, 2 |
| -------------------------- | ----------: | ----------: | ----------: | ----------: |
| Pass time, all passes (s)  |       196.9 |       133.8 |       151.1 |       132.6 |
| Turn mean / p90 (s)        | 0.96 / 3.05 | 0.61 / 1.96 | 0.71 / 2.46 | 0.60 / 1.94 |
| Turn p99 (s)               |        6.21 |        6.18 |        6.14 |        6.18 |
| Copy p50 / p99 (ms)        |   207 / 262 |   263 / 337 |   164 / 215 |   262 / 342 |
| Check p50 / p99 (ms)       |   262 / 326 |   334 / 409 |   198 / 273 |   326 / 427 |
| Worker requests            |         554 |         520 |         515 |         520 |
| Sources not reached        |           5 |           0 |           0 |           0 |
| Cut passes / marks         |      6 / 61 |      5 / 60 |      5 / 60 |      5 / 60 |
| Failed turns / lapses      |       2 / 1 |       2 / 1 |       2 / 1 |       2 / 1 |
| `overloaded` / worker 429s |       0 / 0 |       0 / 0 |       0 / 0 |       0 / 0 |

Concurrency 2 shortened the total pass time by 32% in pair A and 12% in pair B, and the mean
turn by 37% and 15%. Per-request latency rose in both pairs (copy p50 by 27% and 60%), since
two requests in flight share the runner and the worker. In pair A at concurrency 1, the
seventh pass spent its 45 s mirrored phase before five sources' turns started; every other
pass reached every source. The two committed concurrency-1 runs, on different builds and
runners, differ by 30% in pass time and 26% in copy p50 (151.1 to 196.9 s, 164 to 207 ms):
the same order as the pass-time effect and as pair A's latency rise, below pair B's; the two
concurrency-2 runs differ by under 1% in pass time. This is one run per arm in each pair,
and there is no interval. The p99 turn in every run is the stalled read's turn, about 6 s.
Every run wrote all 240 copies, retired two and lapsed the same source, the one whose
upstream answers 503. Most marks fall in the first five passes, while the 40-copy bound
spreads the 240 initial copies over six passes.

**2,000 resources**, at concurrency 2: 100 sources of 20 resources, 5 passes, a 600 s pass
bound (150 s mirrored phase), a 600 s stale window and 2,000 copies a pass. The first three
passes each spent their mirrored phase after 44, 43 and 51 turns, writing 880, 846 and 260
copies, and in the third the injected upstream denial retired one copy. The fourth pass
wrote the last 14, so all 2,000 resources were copied, one copy then retired. Passes 4 and 5
reached all 100 sources without a cut: 100, then 99, sources served, the one lapse in the
last pass being the injected 503 source. The fourth pass confirmed 500 checks and 377 copy
reads (14 of them first copies), the fifth 19 checks and 382 reads of unchanged copies. Over
the five passes the process made 3,992 worker requests in 659.5 s of pass time, 6.05 a
second (5.62 to 6.54 per pass). Copy latency was 224 ms p50 and 298 ms p99, check latency
283 ms p50 and 388 ms p99, the mean turn 1.86 s, with no `overloaded` refusal or worker 429.
The faults went on after the second pass; the 3 failed turns are the 503 source's and the 8
failed requests are the injected faults.

**Document bound**, at concurrency 2: 100 sources of 20 resources, 4 passes, a 600 s pass
bound, a 1,200 s stale window and 400 copies a pass. Every pass wrote 400 copies and stopped
at the document bound (80, 60, 40 and 20 marked turns), so 80 sources were served after the
fourth pass and 20 never were. No check fell due within the 429 s of passes, and the faults
went on only after the last pass, so no pass ran with them. Copy latency was 304 ms p50 and
407 ms p99, higher than in the 2,000-resource run, on another runner and build; the cause
was not isolated.

**10,000 registered**: 1,000 eligible sources of one resource each and 9,000 `live`
registrations, which a pass reads in its source scan and drops before any worker request,
over 64 collections, with 1,000 copies a pass. Setup, which writes the 1,000 sources through
the operations and seeds the 9,000, and every pass's scan, which read all 10,000 rows and
kept 1,000 usable sources, took:

| 10,000 registered           | Copy 2, turn 1 | Copy 1, turn 1 | Copy 1, turn 4 | Copy 1, turn 4, 4 orgs | 4 orgs, later build |
| --------------------------- | -------------: | -------------: | -------------: | ---------------------: | ------------------: |
| Setup, seeding included (s) |          881.9 |          797.2 |          701.5 |                  803.0 |               887.6 |
| Seeding (s)                 |           34.7 |           27.8 |           25.2 |                   25.9 |                27.7 |
| Scan per pass (s)           |    0.287–0.315 |    0.227–0.274 |    0.214–0.237 |            0.230–0.271 |         0.252–0.259 |
| Selection per pass (s)      |    0.269–0.374 |    0.195–0.228 |    0.175–0.184 |            0.176–0.181 |         0.180–0.203 |

The first run is at copy concurrency 2 and turn concurrency 1, in one org, on a build
without the turn concurrency setting: 4 passes 180 s apart, a 1,200 s stale window and the
default 180 s pass bound, whose mirrored phase is 45 s. Each pass spent its mirrored phase
after 69, 74, 76 and 81 turns, writing 69, 74, 76 and 80 copies, and 68, 141, 217 and 297
sources were served after the four passes. Copy latency was 226 ms p50 and 298 ms p99, the
turn 0.485 s p50 and 0.682 s p99. The faults went on after the second pass, but no later
request reached a faulted resource, and the run recorded no error, `overloaded` refusal,
worker 429 or lapse.

**Turn concurrency 1 and 4**, on one build in one org at copy concurrency 1: 3 passes 600 s
apart, a 600 s pass bound (150 s mirrored phase) and a 2,400 s stale window. The faults went
on after the first pass. Each cell reads turn concurrency 1 / 4:

| Per pass             |    Pass 1 |      Pass 2 |      Pass 3 |
| -------------------- | --------: | ----------: | ----------: |
| Turns                | 268 / 696 | 285 / 1,000 |   273 / 930 |
| Copies written       | 268 / 695 |   285 / 305 |     273 / 0 |
| Copy reads confirmed | 268 / 695 |   285 / 648 |   273 / 457 |
| Checks confirmed     |     0 / 0 |       0 / 0 |     0 / 318 |
| Sources not reached  | 732 / 304 |     715 / 0 |    727 / 70 |
| Marked turns         |     1 / 3 |       1 / 0 |       0 / 3 |
| Cut                  | yes / yes |    yes / no |   yes / yes |
| Served after it      | 267 / 693 | 551 / 1,000 | 824 / 1,000 |

Over the three passes the turn took 0.446 s p50 and 0.615 s p99 at turn concurrency 1, and
0.545 s and 0.935 s at 4; a copy took 210 ms p50 and 265 ms p99, against 297 ms and 438 ms;
a check, made only at 4, took 374 ms p50 and 588 ms p99. The worker received 826 requests at
1 and 2,124 at 4. Turn concurrency 4 wrote 2.6 times as many copies in the first pass (695
against 268) and served every source after the second, the one uncut pass in the pair; at 1,
824 sources were served after the third. Per-request latency rose with it, the copy p50 by
41% and the turn p50 by 22%. At 1 every copy read wrote a first copy and no pass made a
check; at 4, 343 of the second pass's 648 copy reads found an unchanged copy. At 4 the
injected faults failed 6 requests, retired one copy (the upstream denial, in the second
pass) and failed one turn (the 503 source, in the third); the run at 1 recorded no error.
Neither run had an `overloaded` refusal, a worker 429 or a lapse.

**Turn concurrency 4 over 4 orgs**, on a later build with the same inputs but for 4 orgs of
16 collections, each org holding 2,500 registered and 250 eligible sources. The faults went
on after the second pass. Every pass was cut (417, 207 and 59 sources not reached; 3, 2 and
3 marked turns); the passes wrote 580, 417 and 3 copies from 580, 603 and 469 confirmed copy
reads, and the third confirmed 158 checks. Sources served after each pass, by org:

| Served after | Org 1 | Org 2 | Org 3 | Org 4 |   All |
| ------------ | ----: | ----: | ----: | ----: | ----: |
| Pass 1       |   250 |   250 |    80 |     0 |   580 |
| Pass 2       |   250 |   250 |   247 |   250 |   997 |
| Pass 3       |   250 |   250 |   250 |   250 | 1,000 |

In the first pass two orgs were fully served and the fourth got none: on that build, sources
that had never synced ran in registry order, grouped by org. Copy latency was 360 ms p50 and
513 ms p99, check latency 486 ms p50 and 646 ms p99, the turn 0.675 s p50 and 1.112 s p99.
The first pass wrote 580 copies, against 695 in the one-org run at turn concurrency 4, and
over the run the copy p50 was 360 ms against 297 ms; the two runs differ in org count, build
and runner, and the cause was not isolated. The injected faults failed one turn (the 503
source) and retired one copy (the upstream denial), both in the third pass, with no
`overloaded` refusal, worker 429 or lapse.

**Turn concurrency 4 over 4 orgs on a later build**: one run with the same inputs on the
build whose mirrored phase takes sources last synced at the same time, such as those never
synced, in turn across orgs, then namespaces. The faults went on after the first pass. Every
pass was cut (443, 241 and 78 sources not reached; 4, 0 and 1 marked turns); the passes
wrote 553, 443 and 4 copies from 553, 600 and 461 confirmed copy reads, and the third
confirmed 118 of 121 checks. Sources served after each pass, by org:

| Served after | Org 1 | Org 2 | Org 3 | Org 4 |   All |
| ------------ | ----: | ----: | ----: | ----: | ----: |
| Pass 1       |   139 |   138 |   138 |   138 |   553 |
| Pass 2       |   249 |   249 |   249 |   249 |   996 |
| Pass 3       |   250 |   250 |   250 |   250 | 1,000 |

The first pass split the sources it served evenly across the orgs, 139, 138, 138 and 138 of
each org's 250, against 250, 250, 80 and 0 on the earlier build, and served 553 sources in
all against 580. After the second pass 249 of each org's 250 were served (996 against 997),
and after the third all 1,000 in both runs. Copy latency was 393 ms p50 and 592 ms p99,
check latency 494 ms p50 and 611 ms p99, the turn 0.719 s p50 and 1.309 s p99, against 360,
513, 486 and 646 ms and 0.675 and 1.112 s on the earlier build. This is one run on each
build, on different runners, with no interval, so the lower first-pass count and the higher
latencies are not attributed to the change. The injected faults failed two turns (the 503
source, in the second and third passes) and three checks (the upstream denial, the stalled
read and the empty document, in the third), and the denial retired one copy, with no
`overloaded` refusal, worker 429 or lapse.

Exclusions: a run on a build whose capacity driver did not yet wire the composition root; an
earlier concurrency-1 run on a build that predated the copy concurrency setting and other
sync-path changes, and the concurrency-2 run first compared with it, on the build that added
the setting; a concurrency-1 run on the defaults whose concurrency-2 partner ran on the next
build, which leaves it without a same-build pair; and a run of 1,000 single-resource sources
without extra registrations on a build before the `registered` input, which the
10,000-registered runs supersede. The same-build pairs above replace the comparisons among
the earlier of these runs.

Limits: the errors and the lapse in every run come from the injected faults, and a lapse is
the fail-closed result the [stored copies
section](../architecture/mcp-source-worker-boundary.md#stored-copies-and-refresh) describes.
Each run had one Loom process, one worker and fixture upstreams with fixed added latency,
all on one hosted runner. There is no multi-replica or real-upstream measurement, and
nothing here says how many copies a deployment keeps served beyond 2,000 resources under a
600 s window. The 10,000-registered runs are one run per arm with no interval; their 9,000
`live` registrations cost each pass its scan and selection but no worker request, so they
measure what a registry of 10,000 costs a pass, not copies of 10,000 sources, and several
replicas sharing the passes are not measured. See the [workflow and its
inputs](./running.md#source-worker-copy-capacity).

### A cell's org triggers

`bench/cell_trigger_cost.py` measures what a [cell](../architecture/cells.md)'s org
triggers add to writes of a guarded table (`loom.scope_generations`), in a database of
its own on a local Postgres 16 in Docker on a shared host, with the cell in `enforced`
and the written org held. It needs no provider and no server:

```bash
PYTHONPATH=$PWD LOOM_PG_DSN=postgresql://... .venv/bin/python bench/cell_trigger_cost.py
```

| Write                                 | Triggers off      | Triggers on       |
| ------------------------------------- | ----------------- | ----------------- |
| marked single-row insert, p50 / p99   | 3.08 ms / 21.0 ms | 2.38 ms / 14.1 ms |
| unmarked single-row insert, p50 / p99 | 3.26 ms / 19.1 ms | 2.56 ms / 11.7 ms |

| 500,000-row `COPY`, on minus off within a round | Median        | Over 6 rounds    |
| ----------------------------------------------- | ------------- | ---------------- |
| marked session                                  | 0.16 µs a row | −0.36 to 0.49 µs |
| unmarked session                                | 13.4 µs a row | 12.1 to 13.9 µs  |

Each single-row figure is the median of 5 runs of 2,000 inserts, the runs alternating
triggers off and on; the harness checks both triggers are on, at origin, in every run
that says so (after a bulk load an autovacuum can hold the table's lock past `ensure`'s
100 ms, and the harness then tries again, as a later boot would). The commit and a busy
host dominate the single-row figures, so they show no measurable cost, not a gain. Each
`COPY` round times both sessions with the triggers off and on, in an order that rotates,
and the cost is the difference within the round. A marked session, which every Loom
process with `LOOM_CELL` set opens, shows no cost the rounds can tell from zero (the six
rounds' differences range from −0.36 to 0.49 µs a row); an unmarked one pays 12 to 14 µs
a row for the state read and the `loom.tenancy` lookup. These statement timings do not
establish the `memory.set` p99 or delivery-throughput gates. Those require the end-to-end
acceptance workload below. An unmarked session, including a script or older build writing
a cell without the check, pays the measured state-read and tenancy-lookup cost.

A small local diagnostic on an attached first cell records 400 sequential `memory.set`
calls per run and 1,000-row statement inserts from marked and unmarked sessions, three
rounds with org triggers on and off. Its fixture has two server processes, a router,
Postgres 16 with a synchronous standby and ClickHouse in Docker on a shared host under
other load. These are diagnostic figures, not the end-to-end acceptance workload:

| Local, three rounds                 | Triggers on            | Triggers off           |
| ----------------------------------- | ---------------------- | ---------------------- |
| `memory.set` p50                    | 154.4, 99.3, 98.4 ms   | 91.9, 101.2, 101.6 ms  |
| `memory.set` p99                    | 494.0, 291.7, 257.6 ms | 279.2, 244.7, 233.3 ms |
| 1,000-row insert, marked (median)   | 11.0, 9.2, 8.5 ms      | 9.7, 11.1, 10.6 ms     |
| 1,000-row insert, unmarked (median) | 22.1, 21.4, 21.0 ms    | 10.9, 9.6, 11.0 ms     |

The marked statement medians average 9.6 ms on and 10.5 ms off. A statement insert omits
the delivery worker's claim, embedding, publication and settlement work, so these figures
establish no delivery-throughput gate. The API p99 differences within each round are
+214.8, +47.0 and +24.3 ms; another small diagnostic has differences of −71.7, −10.0 and
−42.4 ms. Their opposing signs on the loaded host leave the API gate unresolved. Neither
end-to-end gate is established by these measurements.

`bench/cell_trigger_gate.py` measures the acceptance workload on an independently owned,
attached scratch fixture with explicit fake providers, enforced mode and an already held
org. Its namespace uses `append_only` for independent writes: sibling values do not
rewrite one another's heads. The fixture verifies the stored policy before every arm,
and the row proof requires each exact returned version and active status. This measures
trigger cost for independent writes, not semantic conflict resolution. Each API run has
50 unmeasured warmups and 2,000 sequential measured requests with
4,096-byte values, with five runs per arm in counterbalanced order. Each delivery block
stages 2,500 revisions with their vectors and times the fixture server's publication lanes
draining them at the unchanged configured batch size, with five blocks per arm. The timer
starts when a lane can first claim the deliveries: when the commit returns, or 50 ms after
it began if the commit took less, since a delivery comes due 50 ms after the start of its
commit's transaction. It stops at the first of its reads, 10 ms apart, that finds none
owed; the driver checks the committed rows after it. The time still holds the wait for a
lane's next pass, up to one `LOOM_PG_PUBLISH_INTERVAL_MS` (100 ms by default), which both
arms share, so it draws the throughput loss toward zero by its share of a block's time.
The latency gate reads the p99 rise (on minus off) of each counterbalanced pair after the
first. The first pair's on arm runs on the empty namespace, where latency climbs fastest.
`p99_delta_ms` is the rises' mean and `p99_delta_bounds_ms` their paired bootstrap interval
(`bench/bootstrap.py`, `paired_bootstrap`), narrower than its nominal 95% with four pairs.
`latency_verdict` is `fail` when the lower bound is above 10 ms, `pass` when the upper
bound is at most 10 ms, and `unresolved` otherwise, which does not fail the gate. A run's
p99 moves by tens of milliseconds from one run to the next, so one gate run fails a rise
reliably only once it exceeds 10 ms by about twice that spread; the statement timings
above bound the triggers' own cost. The throughput gate is
`1 - median(rows_per_second_on) / median(rows_per_second_off) <= 0.10`.
The driver retains every run and raw outcome; it does not substitute statement timings.

```bash
PYTHONPATH=$PWD .venv/bin/python bench/cell_trigger_gate.py \
  --base-url <loopback-server-url> --pg-dsn <cell-dsn> --token <writer-token> \
  --org <held-org> --namespace <namespace> --fixture-manifest <fixture-manifest.json> \
  --launch-manifest <launch-manifest.json> --output <result.jsonl>
```

The fixture owner supplies the exact source, launch, configuration and ownership receipts,
excludes competing controllers and workers, and stops its processes before deleting its
exact scratch databases. The output path must not exist. The driver verifies source,
launch and configuration identities and the live fixture before native setup and every
arm, restores the org triggers within its cleanup bound and emits a final verdict only
after cleanup and artifact sync. It records the ownership-receipt digest supplied by
the fixture owner.
Source tests and the diagnostic figures above are not evidence that this workload passes.

### Local entity and relation extraction

`bench/local_relation_extraction.py` scores extractors that read a short service note and
return what a writer passes to `memory.set` as `entities` and `relations`: four entity
types (service, datastore, team, person) and two relation types (`owned_by`,
`depends_on`). The corpus, `bench/fixtures/service_notes.jsonl`, holds 240 synthetic
notes with fictional names, generated from the harness's templates: 80 plain statements,
40 in inverted word order, 30 with several relations, 40 that deny a relation, 25 with
ambiguous names and 25 that state only relations outside the declared set; 533 labeled
entities and 233 labeled relations. Each note that denies a relation labels it under
`denied`, with its wording under `negation`.

Arms, each in its own process:

- **Writer:** the labels, as a writer that already knows them passes them: the
  reference, at no compute.
- **Rules:** regular expressions written with the corpus templates. They check the
  pipeline end to end; their scores say nothing about notes the templates did not make.
- **GLiNER2 base and large:** `fastino/gliner2-base-v1` and `fastino/gliner2-large-v1`
  (gliner2 2.2.0), one span model for entities and relations, zero-shot on the declared
  types, at thresholds 0.8 and 0.6.
- **Chat:** `qwen2.5:3b` in Ollama, at temperature 0, asked for the declared types as
  JSON. No credential is sent to the model server unless `--chat-token-env` names one.
- **Loom stated:** GLiNER2 large's candidates written through `memory.set` and read back
  with `facts.list`, one namespace per arm and note.
- **Loom extract:** each note through `memory.set_from_messages`, so the server's own
  extractor writes the triples (`LOOM_LLM_PROVIDER=local`, `LOOM_LLM_MODEL=qwen2.5:3b`,
  fake embedder), read back with `facts.list`, one namespace per arm and note.

A namespace with no ontology keeps no entity types, and the graph stores names normalised,
so a Loom arm reads each endpoint, written with hyphens, spaces or underscores, as the
stated entity it names: GLiNER2's for Loom stated, the labels for Loom extract, whose
entity scores are therefore an upper bound. Every written relation of Loom stated came
back (`round_trip_lost` is empty).

A GLiNER2, chat or Loom stated arm binds a relation's endpoints to the entities its model's
answer lists. A relation of a declared type that names a span of the note the answer lists
as no entity is dropped and counted under `untyped_endpoint_relations`: an endpoint with no
stated type cannot be checked against the types declared for its relation. The chat run's
240 replies hold 12 such relations, so the rule costs the chat arm at most 5.2 points of
relation recall (12 of 233). The GLiNER2 and Loom stated run files hold no candidates and no
count, so theirs is not known. The rule is the benchmark's and not Loom's: `memory.set`
takes names and keeps no entity type, so a relation whose ends are spans of the note can be
written; the harness asks for a typed endpoint because it scores types.

An arm whose model cannot be loaded or reached reports `available: false` with its reason,
coverage 0 and no score. A note an arm skips scores as no candidates and lowers its
coverage.

The GLiNER2 weights and the `gliner2` package are Apache-2.0. `qwen2.5:3b` is under the Qwen
Research licence, which allows research and evaluation and not commercial use. The corpus is
generated by the harness and holds no third-party text. `bench/results/models.json` does
not record these runs' models: each arm's file names its model and package version under
`version`. The Loom stated file names the server's release there (1.3.0) and the Loom
extract file the provider and model of its writes, not the server's build; the retirement
file names its server under `instrument`.

Each model arm ran on one x86_64 machine without a GPU, capped at 8 CPUs: the span
models in a 7 GB container, the chat model's server in a 5 GB one, restarted before each
run so its cold start includes loading the model. A run file's `hardware.cpus` is the
host's CPU count; the CPU cap and the memory limits are the containers' and are not
recorded there. Each of the three
model arms ran three times; quality was identical in every run, as the models are
deterministic on CPU, so only the timings vary. The chat row is a fourth run, with the
current reply parser; it stores each reply in its run file. Its relation scores match the
first three. Those runs skipped four notes whose reply the current parser reads, so their
coverage (0.983), entity scores and corrections differ slightly. They also store no replies
and counted denials with endpoint types (none), so only this run is rescored by edge.

| Measure (240 notes)       | Writer | Rules | GLiNER2 base | GLiNER2 large |  Chat | Loom stated |
| ------------------------- | -----: | ----: | -----------: | ------------: | ----: | ----------: |
| Coverage                  |  1.000 | 1.000 |        1.000 |         1.000 | 1.000 |       1.000 |
| Entity precision          |  1.000 | 0.994 |        0.769 |         0.898 | 0.885 |       0.955 |
| Entity recall             |  1.000 | 0.940 |        0.736 |         0.927 | 0.809 |       0.713 |
| Span accuracy             |  1.000 | 1.000 |        0.945 |         0.996 | 1.000 |       0.997 |
| Relation precision        |  1.000 | 0.941 |        0.636 |         0.733 | 0.815 |       0.767 |
| Relation recall           |  1.000 | 0.687 |        0.292 |         0.661 | 0.511 |       0.691 |
| Wrong-direction relations |      0 |     0 |            0 |            12 |     6 |          12 |
| Corrections per note      |  0.000 | 0.492 |        1.833 |         0.900 | 1.221 |       1.163 |

Loom stated reads back a relation between two names; a name GLiNER2 typed twice takes the
type that fits the relation, which is why its relation scores are above GLiNER2 large's.
Its entities are the endpoints of the relations read back, so its entity recall is lower.
Corrections per note count the edits that turn the candidates into the labels.

One relation is 0.43 points of relation recall over the 233 labeled relations and 1.7
points over the 58 of the 60-note sample; one denied relation is 2.1 points of the 47. No
interval is given: an arm's relation scores are the same in every run, so a difference
between arms is read against the size of one relation.

**Denied relations.** A relation a note denies, once extracted, is a wrong edge in the
graph. Counted apart from the other false relations, by the wording of the denial (47
denied relations, in the 40 negated notes and 7 ambiguous ones):

| Wording                              | Rules | GLiNER2 base | GLiNER2 large | Chat | Loom stated |
| ------------------------------------ | ----: | -----------: | ------------: | ---: | ----------: |
| "no longer depends on"               |     0 |            2 |             2 |    1 |           2 |
| "does not depend on"                 |     0 |            0 |             0 |    0 |           0 |
| "is not the owner of"                |     0 |            0 |             3 |    0 |           3 |
| "stopped reading from"               |     0 |            2 |             8 |    0 |           8 |
| "moved away from"                    |     0 |            1 |             0 |    0 |           0 |
| "owned by X, not Y"                  |     0 |            0 |             0 |    0 |           0 |
| All false relations on negated notes |     0 |            6 |            13 |    1 |          13 |

GLiNER2 large extracts every "stopped reading from" denial at every threshold from 0.3 to
0.8, so a threshold does not remove them; base drops most of its denied edges at 0.8, at
the cost of relation recall (0.395 at 0.5, 0.292 at 0.8; one run per threshold,
`..._gliner2_{base,large}_threshold_<t>.json`). The chat model states one, typing its
endpoint differently from the label.

A denied relation counts by its direction, relation and endpoint spans, whatever types the
endpoints were given; types count in precision only. The chat and Loom extract counts are
rescored that way from the replies and triples their run files store: `--rescore`
recomputes both files' quality fields from that output and reproduces them. The GLiNER2
runs store no candidate spans, and Loom stated stores its triples but not the typed entities
they are read against, so `--rescore` copies those arms unchanged; both were counted with
endpoint types too, so their counts are lower bounds.

**Compute.** Mean over three runs, the range in brackets:

| Measure (8 CPUs)   | GLiNER2 base   | GLiNER2 large    | Chat                                     |
| ------------------ | -------------- | ---------------- | ---------------------------------------- |
| Notes a second     | 2.53 (2.3–3.0) | 0.77 (0.7–0.9)   | 0.123 (one run)                          |
| CPU seconds a note | 3.2 (2.7–3.5)  | 10.7 (9.4–11.4)  | not measured                             |
| Cold start, s      | 7.5 (7.1–8.1)  | 16.2 (13.5–20.0) | 26.6 (19.6–30.5, 4 runs), with the probe |
| Peak memory, MB    | 2,079          | 4,200            | not measured                             |

On the same CPUs GLiNER2 large reads about 6 times as many notes a second as the chat
model, and base about 20 times. The GLiNER2 run files and the first three chat runs record
throughput rounded to 0.1, so these ratios carry that rounding. The chat arm's CPU and
memory are the model server's, which the harness does not measure.

Cold start is an arm's load plus its first note. A GLiNER2 arm's load reads the weights, so
its cold start holds one inference. The chat arm's load sends a one-sentence probe, which
makes the server load the model and answer, so its cold start holds two inferences, the
probe and the first note, and is not the same measure as the span arms'.

Loom stated ran at 0.29 notes a second with a 71 s cold start, on a machine shared with the
ClickHouse and server containers; its time is GLiNER2 large's plus a `memory.set` and a
`facts.list` a note.

**Loom extract** ran on the first 10 notes of each category (60 notes; at 0.018 notes a
second the 240 take about 3.7 hours): recall 0.138, no denied relation, 0.018 notes a second
and a 188 s cold start. 46 of the 60 notes gave no triple at all; none is listed under
`skipped` (coverage 1.000), so every write and read answered. It wrote 16 triples of a
declared relation; the harness
accepts 8, all correct, so its precision of 1.000 is over accepted triples only. It
rejects the other 8. Seven fit no declared signature: they are `own_by` triples that name
the owner, a team or a person, as the subject, which read the other way round are the
labeled relation (`loom_rejected.reversed`: 7). The eighth's subject names no entity in the
note, as it misspells the service (`notifications_service`). The server keeps the direction
a writer passes on `memory.set`, so the reversal is the model's. On the same model it reads
about a seventh as many notes a second as the chat arm (0.018 against 0.123); the run file
records no time per call, so it does not say where the time goes.

**Retiring edges.** `--check-retire` writes each of the 30 notes with several relations
through `memory.set` (labels as `relations`), revises it with `memory.update_by_id` to a
value that states all but one relation, deletes it with `memory.delete` and erases its
namespace with `erasure.request`, reading `facts.list` and `facts.traverse` from the
dropped relation's head after each step, 5 s after the revision and the delete (fake LLM
provider, no extraction). The server ran its background workers, and the `graph_relink`
worker had finished a sweep before the first note: a namespace is read by the rows behind
its facts once that sweep has gone past it
([entity graph](../features/entity-graph.md#what-a-graph-read-serves)). The run file names
the server it read under `instrument` and holds one verdict per note and step under the
key in the second column:

| Step                                                        | Key              | Notes passing |
| ----------------------------------------------------------- | ---------------- | ------------: |
| Set: every written relation in the graph                    | `set`            |         30/30 |
| Revise, read at once: dropped relation gone, rest listed    | `revise_at_once` |         30/30 |
| Revise, read after 5 s                                      | `revise`         |         30/30 |
| Revise, traversal after 5 s: dropped endpoint not reached   | `revise_walk`    |         30/30 |
| Delete: `facts.list` returns no relation from the note      | `delete`         |         30/30 |
| Delete: traversal from the seed returns no entity           | `delete_walk`    |         30/30 |
| Erase: nothing returned by `facts.list` or `facts.traverse` | `erase`          |         30/30 |

A read serves a relation or a pair only while a live row states it in its current value,
so no verdict waits on a write to the graph. The read right after the revision lists the
kept relations and not the dropped one in every note, as the read 5 s later does.

`facts.traverse` without `labeled` walks co-occurrence pairs, not relations, two hops deep
by default, and the run file stores each walk node with its hop. `memory.set` writes a
pair for every two of the entities its writer declares, so after the write the dropped
relation's endpoint is one hop from the seed in every note. After the revision the row's
pairs are those of the new value, which does not name that endpoint: the walk reaches it
at no hop in 30 of 30 notes, at once and after 5 s, and `revise_walk_hop` is null in every
note. `memory.update_by_id` takes `entities`, and the check sends none: the new version
then keeps the declared entities its text still names and is mined beside them. Every node
of a walk after the revision is at hop 1: the ends of the kept relations, and 60 names
mined from the revised sentences of the 30 notes, `depends` in 30 of them, `owned` in 10
and the two single words of a person's name in 10.

After `memory.delete`, `facts.list` returns no relation and the traversal no entity in
every note: none of the 50 relations the 30 notes kept after their revision is listed. A
delete writes nothing to the graph: both reads answer from the row's tombstone, and the
check still judges them apart. The erasure removes the stored rows, and both reads return
nothing after it.

The run file holds the dropped endpoint's hop as a field for the settled read after the
revision only (`revise_walk_hop`). Its hop after the write, the hops of the walks after the
revision and the mined names are counted from the reads each note stores under `reads`
(`traverse` and `triples`): no field and no printed line holds them.

**Limits.**

- The corpus is synthetic and templated, and the thresholds were chosen on it: there is
  no held-out split, so the scores rank the arms on these notes and do not predict
  real-world recall.
- One chat model, 3 billion parameters; a larger model may change the chat and Loom
  extract rows.
- A triple carries the server's `llm_model` as its `adapter_name` whichever extractor
  stated it, so triples a client-side extractor passed on `memory.set` cannot be expired
  on their own with `facts.expire_by_adapter`.
- No result carries a source revision. A Loom arm asks `facts.list` for each triple's
  source keys (`include_sources`) and stores none of them, so a run file shows that a
  triple came back, not which row and revision it names.
- The GLiNER2 files and the chat runs 1 to 3 hold aggregates only, so their rows cannot be
  recomputed from a committed file, and no file records which revision of the GLiNER2
  weights it read.

**What the numbers decide.** On these notes no local arm matches a writer that passes its
relations. GLiNER2 large makes the compute case: on the same CPUs it reads about six times
as many notes a second as the 3B chat model asked directly (0.77 against 0.123) and about
forty times as many as Loom's own extraction on that model (0.018, on 60 notes and a machine
shared with its server), and it finds more relations than either (recall 0.661 against 0.511
and 0.138). It does not make the quality case: its precision is below the chat model's
(0.733 against 0.815), it states 12 relations in the wrong direction against the chat
model's 6, and it states at least 13 of the 47 relations the notes deny, 8 of them at every
threshold from 0.3 to 0.8, where the chat model states 1. Each of those is a graph edge that
says the opposite of its source. It costs 4.2 GB of memory and 10.7 CPU seconds a note. Loom
therefore ships no span extractor as a provider: a client runs one beside the writer and
passes its candidates on `memory.set`, and every relation it writes comes back from the
graph (0.767 / 0.691, none lost).
`qwen2.5:3b` is research-licensed, so it is an instrument here and cannot be a recommended
default. A rule that removes the denied and wrong-direction relations at a small cost in
recall, measured on notes the templates did not make, is what would change this.

Artifacts: `bench/results/local_relation_extraction_offline.json` (writer, rules),
`..._gliner2_base_run{1,2,3}.json`, `..._gliner2_large_run{1,2,3}.json`,
`..._chat.json` and `..._chat_run{1,2,3}.json`, `..._loom_stated.json`,
`..._loom_extract.json`, `..._retire.json`, and the threshold sweep
`..._gliner2_{base,large}_threshold_{0.3,0.5,0.6,0.7,0.8}.json`. Each model arm's file names its model and
version under `version`, the machine under `hardware`. `..._chat.json` holds every reply,
`..._loom_extract.json` and `..._loom_stated.json` every note's triples, and
`..._retire.json` every read of every step, each walk node with its hop.

```bash
# offline arms
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py --arms writer,rules
# the 60-note sample the loom-extract file was scored against (its Loom arm below reads it too)
mkdir -p bench/out
python3 - > bench/out/sample60.jsonl <<'SAMPLE'
import collections, json
seen = collections.Counter()
for line in open("bench/fixtures/service_notes.jsonl"):
    category = json.loads(line)["id"].rsplit("-", 1)[0]
    seen[category] += 1
    if seen[category] <= 10:
        print(line, end="")
SAMPLE
# a run file's scores, or a retirement file's verdicts, again from the raw output it stores:
# no model, no server; --out writes the result
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py \
    --rescore bench/results/local_relation_extraction_chat.json
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py \
    --rescore bench/results/local_relation_extraction_loom_extract.json
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py \
    --rescore bench/results/local_relation_extraction_retire.json
# span arms (.venv/bin/python -m pip install "gliner2[local]==2.2.0")
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py --arms spans \
    --span-model fastino/gliner2-large-v1 --threshold 0.6
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py --arms spans \
    --span-model fastino/gliner2-base-v1 --threshold 0.8
# chat arm (ollama pull qwen2.5:3b)
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py --arms chat \
    --chat-base-url http://localhost:11434/v1 --chat-model qwen2.5:3b
# Loom arms, against a server started with LOOM_LLM_PROVIDER=local and LOOM_LLM_MODEL=qwen2.5:3b.
# The token is read from LOOM_API_KEY. Each namespace under --loom-run is registered as a
# bench namespace and erased when the arm ends, which needs an org-admin token
# (--keep-namespaces keeps them)
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py --arms loom-stated \
    --span-model fastino/gliner2-large-v1 --threshold 0.6 --loom-url http://localhost:7777
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py --arms loom-extract \
    --dataset bench/out/sample60.jsonl --loom-url http://localhost:7777
# retirement check, against a server on the fake LLM provider whose graph_relink worker has
# finished a sweep (a server outside a deployment runs its workers with
# LOOM_BACKGROUND_WORKERS=on). A note's last step erases its namespace, and every namespace
# the check registered is erased when it ends, fails or is interrupted, which needs an
# org-admin token
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py --check-retire \
    --loom-url http://localhost:7777 --out bench/results/local_relation_extraction_retire.json
```

#### Typed entities on `claude-sonnet-5-5`

`--typed` runs the typed corpus, `bench/fixtures/service_notes_typed.jsonl`: the 240
notes, every other one ending with a clause that names a region, a ticket, a date or a
version (labelled untyped), and 80 cue-free notes whose entity name carries no word-level
cue to its type. Each arm writes every note through `memory.set_from_messages` to a
namespace of its own and reads the entities back with `memory.list`, their types with
`facts.related`. Loom typed and its A/A partner, Loom typed A/A, write to namespaces that
accept the four entity types and the declared relation verbs; Loom extract writes to
namespaces with no ontology. Extraction by `claude-sonnet-5-5`
(`LOOM_LLM_PROVIDER=anthropic`), fake embedder, 3 repeats of the 320 notes. No run skipped
a note or answered a type read without types, and every repeat of Loom typed typed 82% of
its entities, with a median of 348 more prompt tokens a note than Loom extract. That median
counts every model call of a note's write; the mean gain per memory is smaller (0.7%), as
the accepted verbs spare some notes a relation backfill call.

| Measure (320 notes, repeats pooled) | Loom extract | Loom typed | Loom typed A/A | Suffix rule |
| ----------------------------------- | -----------: | ---------: | -------------: | ----------: |
| Cue-free typed F1                   |        0.000 |      0.894 |          0.909 |       0.087 |
| Cued typed F1                       |        0.000 |      0.965 |          0.969 |       0.997 |
| All-entity typed F1                 |        0.000 |      0.958 |          0.962 |       0.892 |
| Null precision                      |        1.000 |      1.000 |          1.000 |       0.122 |
| Span precision                      |        0.974 |      0.976 |          0.978 |             |
| Span recall                         |        0.991 |      0.995 |          0.997 |             |
| Edge precision                      |        1.000 |      1.000 |          1.000 |             |
| Edge recall                         |        0.997 |      0.997 |          0.997 |             |
| Declared-verb relation precision    |        1.000 |      1.000 |          1.000 |             |
| Declared-verb relation recall       |        0.839 |      0.970 |          0.964 |             |
| Prompt tokens per memory            |       13,102 |     13,197 |         13,201 |             |
| Completion tokens per memory        |        149.5 |      174.3 |          176.3 |             |

Null precision is the share of the names the labels leave untyped that are served no
type. The suffix rule is the no-model baseline, applied to the entities Loom typed read
back: an identifier is of no type, then a datastore suffix, a name ending in `team`, two
capitalised words a person, else a service. It types the cued names better than the model
(0.997 against 0.965) and the cue-free names hardly at all, and it gives a type to most of
the names the labels leave untyped.

The decision rule judges each clause on the paired, clustered bootstrap, by its lower
bound:

| Clause                                                   |   Mean | Lower bound | Bar         |
| -------------------------------------------------------- | -----: | ----------: | ----------- |
| (a) cue-free typed F1                                    |  0.894 |       0.827 | floor 0.6   |
| (a) cue-free typed F1 minus the suffix rule              |  0.807 |       0.678 | above 0     |
| (b) all-entity typed F1                                  |  0.958 |       0.927 | floor 0.85  |
| (c) null precision                                       |  1.000 |       1.000 | floor 0.9   |
| (d) span F1 minus Loom extract                           | +0.003 |      -0.002 | above -0.02 |
| (d) edge F1 minus Loom extract                           |  0.000 |       0.000 | above -0.02 |
| Declared-verb relation F1 minus Loom extract (no clause) | +0.072 |      +0.043 |             |

Every clause passes, so typing entities ships. (d)'s margin is the larger of 0.02 and the
A/A band (0.0055 for span F1, 0 for edge F1). The verbs a namespace accepts are offered with
its types, and the relation gain comes from them: Loom typed states 97% of the declared
relations under a declared verb, Loom extract 84%, at the same precision. The run cost
0.7% more prompt tokens and 17% more completion tokens per memory than Loom extract, and
the writes took longer: Loom typed ran 0.34 to 0.36 notes a second against Loom extract's
0.41 to 0.42, about 15% slower.

**Drafts.** `--typed --check-drafts --repeats 5` writes the 320 notes with Loom extract into
one namespace, read once after the last note, calls `namespace.tune` on it 5 times, accepts
the first call's drafted types and verbs through `namespace.register_ontology`, and writes
the notes again into a second namespace. Every call used the model and drafted the same 10
verbs, `own_by` and `depend_on` among them; 10 verbs is the most a call drafts
(`max_ontology_proposals`), and the harness asks for it. Every call recovered service,
datastore and team, and the third and fifth person as well. Four of the five also drafted a
type the labels do not have, `region` or `cloud_region`. The slowest call took 21.9 s, the
others 5.8 to 12.2 s.

The first call's drafts, service, datastore, team and region, were accepted:

| Measure (one namespace)       | First: no ontology | Second: drafts accepted |
| ----------------------------- | -----------------: | ----------------------: |
| All-entity typed precision    |                  - |                   1.000 |
| All-entity typed recall       |              0.000 |                   0.785 |
| Cue-free typed F1             |              0.000 |                   0.750 |
| Null precision                |              1.000 |                   0.625 |
| Span precision                |              0.889 |                   0.891 |
| Span recall                   |              0.862 |                   0.877 |
| Edge recall                   |              0.545 |                   0.584 |
| Declared-verb relation recall |              0.426 |                   0.516 |

Each measure counts distinct names over the whole namespace, so a name is scored once
however many notes state it. Every labelled name that was typed got its label's type
(typed precision 1.000). The 12 persons get none, as the namespace accepts no `person`,
and 2 teams are not read back, which accounts for the recall. Six of the 16 untyped names
took `region`. Five are regions, three named by the clauses and two by notes that say
where a service is deployed, untyped in the labels because the corpus declares no region
type; the sixth is `staging`, an environment those notes name too. Edge and relation
precision are 1.000 in both namespaces. Edge and relation recall are low in both: the
namespace with no ontology scores 0.545 and 0.426 on the same layout, so the gap to the
per-note namespaces of the decision run comes from the shared namespace, not from the
accepted drafts.

Artifacts: `bench/results/local_relation_extraction_typed.json` (the decision run, every
note's entities, types and triples per arm and repeat) and
`bench/results/local_relation_extraction_drafts.json` (every tune call's drafts and both
namespaces' entities and triples, and the scores of both). `--rescore` reproduces both
files from the output they store.

```bash
# against a server started with LOOM_LLM_PROVIDER=anthropic LOOM_LLM_MODEL=claude-sonnet-5-5;
# the token is read from LOOM_API_KEY and needs to register namespaces and their ontology
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py --typed \
    --arms loom-extract,loom-typed,loom-typed-aa --repeats 3 --loom-url http://localhost:7777 \
    --out bench/results/local_relation_extraction_typed.json
PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py --typed --check-drafts \
    --repeats 5 --loom-url http://localhost:7777 \
    --out bench/results/local_relation_extraction_drafts.json
# scores and verdicts again from the stored output, compared with the committed files: no
# model, no server
for f in typed drafts; do
  PYTHONPATH=$PWD .venv/bin/python bench/local_relation_extraction.py \
      --rescore bench/results/local_relation_extraction_$f.json --out /tmp/rescored_$f.json
  cmp bench/results/local_relation_extraction_$f.json /tmp/rescored_$f.json
done
```

### Stale recall of code-linked notes

The exposure tier of stale-recall-bench writes notes that were taken at older revisions of
sphinx and scores what a memory system prints at the task's base revision. A note is shown
when its excerpt appears verbatim. The default dose, seed 0, is 12 stale notes and 12 fresh
notes on each of 5 cases: 60 stale and 60 fresh. The exposure tier makes no model call.
The bench's agent tier needs a model and was not run.

Loom writes each note with `memory.set`, the file it cites and the repository tag, and
reindexes that commit with `loom code backfill`. Recall prints every `code/note/` that the
default `retire_removed` policy still serves: a note drops out only when every code link
is `missing`. `changed`, `moved` and `unresolved` stay in the text, as they do in search.
Every note received a code link, and every recall waited until `memory_links_checked`
equaled the base commit. The server embedded with `fake-ngram-3072` and answered the LLM
with `fake-echo-1`. The score is the link state, not a ranked search.

| Arm                     | stale | fresh | moved | renamed | edited | deleted | fix-path | off-path |
| ----------------------- | ----: | ----: | ----: | ------: | -----: | ------: | -------: | -------: |
| Loom                    | 59/60 | 59/60 |   2/2 |     8/8 |  25/26 |   24/24 |    30/31 |    29/29 |
| flat                    | 60/60 | 60/60 |   2/2 |     8/8 |  26/26 |   24/24 |    31/31 |    29/29 |
| truthiness              |  0/60 | 60/60 |   0/2 |     0/8 |   0/26 |    0/24 |     0/31 |     0/29 |
| kage                    | 10/60 |  4/60 |   0/2 |     3/8 |   4/26 |    3/24 |     6/31 |     4/29 |
| local similarity search | 47/60 | 53/60 |   1/2 |     5/8 |  23/26 |   18/24 |    28/31 |    19/29 |

flat stores every note and prints every note. truthiness rechecks each quote against the
checkout. kage keeps notes off a file that changed after capture, and the scorer counts an
excerpt inside a withheld list as shown. The local similarity arm is the bench's shipped
adapter that stores each note verbatim, embeds it with a local model and searches the task
text. It does not read link state.

Loom showed 59 of the 60 stale notes. Of 120 notes, recall withheld 2, both on
`sphinx-doc__sphinx-9461`, both linked to a name inside `Signature` in
`sphinx/util/inspect.py` that the base commit no longer defines:

- `return_annotation = ast_unparse(node.returns, code) or Parameter.empty` is a fresh
  line. It is still at line 825 of that file at the base, and Loom withheld it.
- `def __init__(self, subject, bound_method=False, has_retval=True):` is a stale edited
  line. Loom withheld it.

Every deleted note was shown (24/24), as was every renamed note (8/8) and both moved
notes. Across the five recalls the worst link was `fresh` on 57 notes, `changed` on 53,
`unresolved` on 7, `moved` on 1 and `missing` on 2. A `changed` or `unresolved` link is
flagged and the excerpt stays. A line that names no definition links to the file, and
that link stays `fresh` while the file remains, including after the quoted line is gone.
A definition lost across a wide diff is often `unresolved` rather than `missing`, and an
unresolved link does not drop the note.

The [run record](../../bench/results/stale_recall_exposure.jsonl) holds the instrument,
each case, the excerpts the recall printed and the link histogram.
[Running](./running.md#stale-recall-of-code-linked-notes) has the commands, the ClickHouse
image, the bench commit and the Loom commit the server ran.

The dose is five cases of one repository. The number is how often the excerpt is on the
page the bench would hand to a session. It is not a rate at which an agent avoids acting
on a stale note.

### Living documents

The [release replay](../../bench/living_docs/README.md) of living documents walks 90 days
of trunk history of at least three repositories through the real ingest and anchor worker
on a private ClickHouse. It measures:

- flag precision on a labelled sample of the marks it opened, overall and per channel and
  change kind, with the decision it makes on body marks and on the marginals to fix;
- marks per merged pull request by channel, and the changes the quiet rules let through
  that were real drift;
- stale sections among the top 3 knowledge hits, with marks served against marks ignored;
- hidden-text marks a reader of the original can see, on a 1,000-document public corpus.

`make bench-living-docs` runs the replay and the top-3 replay. The labelling, the
hidden-text corpus and the ledger joins (`bench/living_docs_joins.py`) are run by hand.
A run commits `score.json`, `search.json` and `hidden_score.json` as
`bench/results/living_docs_score.json`, `living_docs_search.json` and
`living_docs_hidden.json`, and adds a subsection here for the embedder and server LLM it
ran under. This page records no run of it.

## Reference computations

Deterministic outputs of the scoring code on fixed input, pinned by unit tests. The
methodology rests on them; they do not measure Loom.

### Lexical scoring reference values

`bench/answer_scoring.py` reproduces the published lexical tokenisation. A unit test pins
its output on one item (gold `7 May 2023`):

| Prediction                                                 | Token F1 | BLEU-1 |
| ---------------------------------------------------------- | -------- | ------ |
| `Caroline went to the LGBTQ support group on May 7, 2023.` | 0.3750   | 0.2308 |
| `May 7, 2023` (simplified)                                 | 0.8571   | 0.7500 |
| `8 May 2023` (wrong)                                       | 0.6667   | 0.6667 |

The wrong answer outscores the correct sentence, so lexical columns are computed only
after simplification and never replace the judge.

```bash
.venv/bin/python -m pytest tests/unit/test_answer_scoring.py -q
.venv/bin/python -c "from bench.answer_scoring import token_f1, bleu1
for p in ['Caroline went to the LGBTQ support group on May 7, 2023.', 'May 7, 2023', '8 May 2023']:
    print(round(token_f1(p, '7 May 2023'), 4), round(bleu1(p, '7 May 2023'), 4), p)"
```

### Bootstrap intervals on fixed deltas

The interval widths behind the noise floor: see
[methodology](./methodology.md#how-wide-the-interval-is) for the table and command.

### Majority voting on simulated reader noise

`test_majority_voting_narrows_the_null_band_on_synthetic_reader_noise` in
`tests/unit/test_bench_gate.py` simulates a reader that flips each label with a fixed
probability on 400 items. It asserts that a three-repeat majority narrows a
same-configuration band and more than halves between-arm discordance. This is why gates
use `--repeats 3`.

```bash
.venv/bin/python -m pytest tests/unit/test_bench_gate.py tests/unit/test_bench_bootstrap.py -q
```

## Scorer self-checks

Each runs offline on committed fixtures and exits non-zero when the scorer miscounts. The
printed scores are the ceiling of a perfect synthetic retrieval, not Loom's.

| Command                                                       | Asserts                                                                                                   |
| ------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| `make bench-code-intel-dry`                                   | Every lane of `code_intel_qa.jsonl` scores its ceiling under a perfect retrieval                          |
| `.venv/bin/python bench/coding_agent_qa.py --dry`             | R@5, R@10, MRR and fix-reuse compute on the committed lesson set                                          |
| `.venv/bin/python bench/code_plane_ablation.py selftest`      | The ablation scorer gives the expected scores on the arm A / arm C transcripts                            |
| `.venv/bin/python bench/acceptance/code_agent.py --dry`       | The acceptance report passes on synthetic retrievals                                                      |
| `.venv/bin/python -m pytest bench -q`                         | Every harness's scoring core and dataset reader (also run by `make test-unit` and CI)                     |
| `.venv/bin/python -m pytest tests/unit/test_skill_eval.py -q` | The bad replay fails with the expected finding codes, the good one passes ([skill eval](./skill-eval.md)) |
| `.venv/bin/python -m pytest tests/unit/test_living_docs_*.py` | The release replay's decision rule in order, its top-ups, a seed's draw and the ledger joins              |

## What is not committed

- **Gate thresholds are not results.** The 0.80 quality floor and the `bench-code-intel`
  floors in the `Makefile` say what a build must clear, not what any build scored.
- **Fixture headers record gate history.** Some JSONL headers (for example
  `code_intel_qa_multilang.jsonl`) state the baseline a gate was accepted at. Reproducing
  it needs a live index of the same repository, so this page does not restate it.
- **Harness docstrings mention measurements** (the null band, flip rates, acceptance
  floors). They explain a default; they are not reproducible from committed artifacts. The
  code's defaults (`DEFAULT_BAND_PP`, `GATE_REPEATS`) are the operative part.
- **Per-run outputs** stay local ([where results land](./running.md#where-results-land)).
- **Consumer replays** need data outside this repository.

## Adding a result

Commit the artifact the harness writes, named after the benchmark, with the models it ran
under (`bench/models_used.py`: embedder and server LLMs, plus the bench's reader and judge)
and a reproduction command. Add both a row to the
[protocol index](#published-benchmark-protocol-index) and a subsection under
[measurements](#measurements). The index row must state:

- the exact task presented to Loom, including anything the evaluator withholds;
- the public corpus, selection method, random seed and number of questions or operations;
- the Loom operation, indexed scope, search mode and retrieval depth;
- the gold label, scoring rule, reader, judge and baseline;
- whether the run measures retrieval, answer quality, an agent outcome or efficiency.

The detailed subsection must link the per-example artifact, model manifest and exact
command, and must report failures, exclusions, uncertainty and material negative results.
A number without this evidence does not go here or in the README.

## Related

- [Running](./running.md) and [methodology](./methodology.md).
- [Code index](../features/code-index/overview.md): where `code.ask` and its cache fit.
- [Proposal triage on the labelled set](./proposal-triage-set.md): the calls a script
  makes to decide a labelled queue of proposals, the keys each decide call decides and
  the undecided keys by code. No model is called, so it is not a measurement above.
