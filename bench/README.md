# Benchmarks

Each harness measures a distinct signal and runs standalone — no shared
fixtures, no test runner. Every script's module docstring is its manual: the
protocol, the flags and a run command. This file is the inventory and the
short rules for reading a number; [docs/benchmarks/](../docs/benchmarks/overview.md)
documents the suite: what it measures, the method, datasets, running, committed
results, interpretation and limitations.

The unit and integration checks every change runs are in
[`CONTRIBUTING.md`](../CONTRIBUTING.md); this page covers the harnesses that measure quality.

Run a harness from the repository root with the root first on `PYTHONPATH`:

```sh
PYTHONPATH=$PWD .venv/bin/python bench/<harness>.py ...
```

`python bench/x.py` puts `bench/` on `sys.path`, not the root, so the
`bench.*` and `server.*` imports resolve through whatever else is on the path.
With another checkout's virtualenv, whose editable install adds that checkout,
the harness silently runs that checkout's code. The `make bench-*` targets set
`PYTHONPATH` this way (`BENCH_PYTHON` in the Makefile). A shared HTTP helper
lives in `bench/_http.py`: one JSON POST policy (Bearer token, 429 waits for
`Retry-After`, bounded 5xx retries, errors that carry the start of the response
body).

## Metric comparison hygiene

The full method is [docs/benchmarks/methodology.md](../docs/benchmarks/methodology.md);
how to read a number is [docs/benchmarks/methodology.md](../docs/benchmarks/methodology.md).
The rules every quoted number follows:

- **Recall@K and answer accuracy are different axes.** Never put them in the same
  comparison; the harnesses label them separately.
- **Same reader and judge, or no comparison.** A QA-accuracy delta only means
  something when both numbers came from the same reader and judge. F1 / BLEU-1 /
  ROUGE-L are computed on the simplified answer and never stand in for the judge.
- **Pin the search mode** and say which one you quote.

## Reading a result

- **Run health.** `bench/_gate.py` checks every paired comparison before it reads a
  verdict. An arm with an item that has no result, or with more broken runs than
  `--gate-failure-limit` allows, gives `withheld` and no accuracy or delta. Otherwise
  the items a failed ingest, a build that wrote no memory, or a failed request or judge
  call left unusable leave both arms, and the excluded count prints with the result.
- **The null band.** Two identical single-trial runs of a judged bench differ by
  ±3–4 points on ~160 questions; `bench/_gate.py` (`--repeats`, the paired bootstrap
  in `bench/bootstrap.py`, `--judge-calibration`) decides pass / fail / unresolved
  for a comparison that passes run health.
- **A bench read is an evaluation read.** Harnesses send `auto_touch: false` and
  `reinforce: false` (`measurement_fields()` in `_gate.py`) unless `--credit`.
- **Bench namespaces are throwaway** (`bench/bench_namespaces.py`, `erase_on_exit`):
  erased when the run ends, 50 per purging `erasure.request`.
- **Re-baseline after an embedder change**: a new embedder moves the distance
  distribution, so recorded thresholds no longer apply.
- **Small slices are noisy.** On the 36-question conceptual slice of
  `code_intel_qa.py`, deltas under 3 points are noise; read the bootstrap lower bound.

## Recall and answer accuracy

How well Loom surfaces the right memory for a question, and whether the answer
built from it is right.

- **`longmemeval.py`** — LongMemEval (500 questions; `-S` by default, the
  oracle split via `--dataset`). Recall@K and LLM-judge answer accuracy under
  a pinned reader and judge (`BENCH_READER_MODEL` / `BENCH_JUDGE_MODEL`,
  `OPENAI_BASE_URL` for a gateway). `--top-k-sweep` answers every item at
  several k on one ingest; `--answerer loom-ask` grades loom's own
  `memory.ask` instead of the pinned reader, and `--ask-arms` compares
  `memory.ask` configurations on the same ingest with a paired bootstrap.
  `--evidence-position` / `--context-scale` apply the robustness variants of
  `lme_variants.py`; `--stale-check` labels wrong knowledge-update answers
  that returned the superseded value. `--answerer agent` answers with one
  bounded agent loop per arm over extracted memory, raw sessions, both, or the
  plugin's shipped surface (`--agent-arms`; `--listing-ab` adds the shipped arm
  with `conversation.search` in its listing). `make bench-raw-vs-extracted`
  runs the staged study, and
  `python -m bench.raw_sessions stage-check|decide|blind-score` reads its
  records. Its numbers are internal
  ([running](../docs/benchmarks/running.md#raw-sessions-vs-extracted-memory)).
- **`lme_rescore.py`** — lexical columns for an existing hypotheses file, no
  ingest, no reader, no judge.
- **`lme_diagnose.py`** — failure-mode dump for `longmemeval.py` misses, each
  labelled with a failure stage (`bench/failure_taxonomy.py`).
- **`matrix.py`** — sweep search mode × rerank × pool width on LongMemEval
  (`make bench-matrix`).
- **`locomo_qa.py`** — LoCoMo question-answering accuracy (10 conversations,
  1,986 questions, five categories). One namespace per conversation, one
  `memory.set_from_messages` per session in session-date order. Reader
  `gpt-4.1-mini` and judge `gpt-4.1` are pinned; `--reader ask` scores
  `memory.ask`, `--reader-prompt loom` hands the external reader the server's
  `reader_block`. Prints `overall_comparable` (categories 1–4, the published
  column) and `overall_all` (adversarial scored as abstain), evidence-span and
  evidence-distance buckets, plane mix, abstention both ways, deployment
  columns (latency, footprint, construction time) and, with
  `--second-judge-model`, judge agreement and Cohen's kappa. `--policy`
  compares write-policy arms with per-operation provenance. Dataset:
  `snap-research/locomo` `data/locomo10.json` in the gitignored
  `bench/datasets/`.
- **`evidence_alignment.py`** — within-query AUC of rank against gold
  evidence, and gold-session recall@k, on LoCoMo.
- **`k_curve.py`** — gold-evidence recall and context size by top_k, LLM-free.
- **`plane_precision.py`** — per retrieval plane, how many hits come from the
  gold evidence sessions.
- **`chunk_granularity.py`** — which raw-chunk unit (turns, characters,
  session, topic segment) finds the evidence.
- **`judge_calibration.py`** — the LoCoMo judge's TPR / FPR on answers of
  known truth, or the LongMemEval judge's with `--harness longmemeval`, for
  `--judge-calibration`.
- **`memoryagentbench.py`** — MemoryAgentBench: accurate retrieval,
  test-time learning, long-range understanding and conflict resolution under
  the incremental protocol. `--memorize knowledge|extract`,
  `--answer reader|ask`; scores per competency next to build time, query time
  and reader tokens. `fact_consolidation.py` is its FactConsolidation task as
  a bi-temporal regression.
- **`membench.py`** — MemBench: participation and observation scenarios,
  factual and reflective levels, multiple-choice accuracy, evidence recall and
  precision, read/write seconds, and a capacity curve under `--noise K`.
- **`beam.py`** — BEAM: ten memory abilities on 128K–10M-token chats, graded
  with BEAM's rubric judge plus its event-ordering metric. `--fetch` pulls
  chats; `--dry` runs with no network. `--answerer agent` runs the
  raw-sessions-versus-extracted agent study on the same chats.
- **`record_claude_code_request.py`** — records what Claude Code sends with
  the Loom plugin (its tool search, hook context, request headers and rendered
  tool results) against two local stubs, so no request leaves the machine.
  Its output, `fixtures/claude_code_request.json`, is what the shipped arms of
  `raw_sessions.py` replay.
- **`musique.py`** — MuSiQue-Ans multi-hop QA (200-question sample):
  supporting-paragraph recall@k reported separately from fixed-reader EM/F1.
- **`msc_dmr.py`** — Multi-Session Chat deep-memory retrieval, the public
  bench with a built-in summary-only control: `ask`, `search`, `digest`,
  `search_recall`, `search_reader` arms.
- **`knowledge_retrieval.py`** — `knowledge.search` on a small synthetic
  document corpus (`bench/fixtures/knowledge_retrieval/`): recall@1/5/10, MRR,
  nDCG@10 and all-gold recall per query kind (shared section layouts, error
  codes, paraphrases, old and current policy versions, multi-document
  questions), and the top-hit similarity on answerable and unanswerable
  queries; `--param KEY=VALUE` sets one ranking knob of the search
  (`SEARCH_FIELDS` in the harness); filters, scope, depth and the order by
  date are refused. `--compare` pairs `--out` reports offline: a treatment's passes against a
  baseline, with the bootstrap interval over the fixture's clusters.
- **`beir_knowledge.py`** — BEIR passage retrieval through `knowledge.search`:
  nDCG@10, recall@10/100 and MRR@10 against the dataset's graded judgements;
  `--fetch` pulls one small dataset (checked against its published MD5) into
  `bench/datasets/beir/`; `--param KEY=VALUE` sets a ranking knob as for
  `knowledge_retrieval.py`, except section collapse.
- **`narrativeqa.py`** — NarrativeQA through the knowledge plane:
  long-document QA with F1 / ROUGE-L, build time and tokens per question.
- **`time_dialog.py`** — Time-Dialog temporal reasoning over multi-session
  dialogues, with the published scoring ported.
- **`personamem.py`** — PersonaMem-v2: memories, memories + rendered profile,
  profile alone, under a fixed reader.
- **`perltqa.py`** — PerLTQA: per-character memory banks, anchor reproduction,
  reference recall and an optional correctness judge.
- **`pi_llm.py`** — proactive interference: an attribute updated n times,
  then asked for its value; reports the stale-retrieval rate. `--kinds` adds
  a question that needs two facts (the project's owning team, then the latest
  update) and both questions as of the day of an earlier update. Every
  question is asked right after the last write and again once
  `memory.statuses` reads the earlier rows as retired; `--gate`
  pairs one-fact with two-fact questions inside an episode in each of the two
  arms, and the exit code follows the settled arm's verdict (0 pass, 1 fail,
  3 unresolved or withheld); `--out` writes
  every answer; `--dry` checks the scorer offline. `make bench-revision` runs
  it with `fama_forgetting.py`, `forget_switch_eval.py` and the supersession
  audit on the one generated corpus.
- **`dialogue_consistency.py`** — a dialogue run autoregressively through
  `memory.ask`, each turn graded by an entailment judge
  (`bench/rubrics/entailment.md`); consistency by turn index.
- **`retrieval_recall.py`** — ranking regression gate over a corpus that
  **already exists**; seeds nothing. Recall@k, MRR, rank@1 and
  `best_cos_rank`; `--min-recall` / `--min-mrr` gate; `--param KEY=VALUE`
  overrides any `memory.search` field. Request failures are excluded from the
  ratios, never counted as misses. `served_status_fixture.py` seeds the committed
  corpus it replays a ranking-neutral change over (`bench/fixtures/served_status/`).
- **`relied_on_set.py`** / **`relied_on_sweep.py`** — a relevance set labelled
  by what agents actually relied on (search traces joined to usage events),
  and every ranking arm swept against it on the paired bootstrap bound.
- **`hard_distractors.py`** — near-copies of the gold that differ in the one
  fact that matters: recall, MRR, intrusion and cite score before and after.
- **`plane_ablation.py`** — the same questions under `execution_planes` masks:
  which retrieval planes earn their keep.
- **`retrieval_determinism.py`** — is `memory.search` a function of its
  inputs? Same questions N times, nothing written in between.
- **`quality.py`** — self-seeding recall@K by substring match, no judge cost;
  the release gate below.
- **`extraction_eval.py`** / **`graph_eval.py`** — frozen extraction and
  triple-extraction regressions (`make bench-algorithm-gate`).
- **`capture_precision.py`** — what a coding-session capture stores, scored
  without a judge: hand-written sessions go through the Claude Code plugin's
  own body builder (`capture_body.mjs`) to `memory.set_from_messages`
  (`make bench-capture-precision`; see [Capture precision](#capture-precision)).
- **`local_relation_extraction.py`** — entity and relation extraction on a
  labeled corpus of service ownership and dependency notes, per extractor:
  precision, recall, span accuracy, wrong-direction relations, coverage,
  throughput, cold start and peak memory; each arm in its own process. The
  Loom arms write through a running server and `--check-retire` checks that
  revising, deleting and erasing a note retires its relations.
  `--typed --arms loom-extract,loom-typed,loom-typed-aa` runs the typed corpus:
  loom-typed against loom-extract and an A/A partner, typed precision, recall
  and F1, null precision, edge and span F1 beside no-model baselines, each
  run's treatment proof and health, and the paired-bound
  decision on whether typing entities ships. `--typed --check-drafts` measures
  whether `namespace.tune` drafts recover the types. `--rescore` recomputes a run file's
  scores and typed summary, a retirement file's verdicts or a drafts file's
  scores from the raw output it stores, against the dataset the file names,
  with no model and no server.
- **`retention_curve.py`** / **`entity_drift.py`** — do seeded facts survive N
  periods of unrelated writes; how far an entity's summary moves between
  versions.
- **`okf_roundtrip.py`** — export a namespace as an OKF bundle, import it into
  a fresh namespace, and measure what was lost.
- **`forget_switch_eval.py`** — forget / switch / correction cases
  through `set_from_messages`; `--corpus-episodes N` appends one switch case
  per episode of `pi_llm.py`'s corpus.

External harnesses with loom plugged in live in their own folders:
`memoryarena/` (MemoryArena's gym; see its README) and `memorydata/`
(the MemoryData testbed; see its README).

- **`cross_tool_validate.py`** — 6-query cross-tool check. Writes as
  `agent='claude-desktop'`, reads as `agent='cursor'` through MCP: memory
  follows the user across tools. Mints its tokens with the checkout's signing
  key, so it needs an explicit `--base-url`; exits 1 under 80% top-3 recall.
- **`nested_kv.py`** — nested key-value lookup: where loom's multi-hop cliff
  is on identifiers that carry no semantics (`ask`, `search_k`, `chain`,
  `recall_chain` arms).
- **`memory_integrity.py`** — write-side quality: Memory Integrity (gold
  evidence turns cited by at least one memory) and False Memory Rate (a judge
  over each memory against its source turns), via `memory.evidence`.
  `--digests` audits session digests, `--derived-only` audits derived rows,
  and every day-precise relative date is checked against the server's
  resolver by arithmetic.
- **`supersession_audit.py`** — what each supersession did to the fact
  (restates, extends, corrects, …), from `loom.memory_versions`.
  `--namespace` repeats; `pi_llm.py --audit-out` runs it on a run's
  namespaces before they are erased. Rates are null when no key was rewritten.
- **`conflict_resolver_long_session.py`** — one user's twelve sessions in a
  `newest_wins` namespace, against a server with the conflict resolver on and
  one with it off: the share of changing attributes left with one live value,
  stale top hits, false retirements and flags, and the resolver's calls, cost
  and drain time. The scenario and its ground truth are
  `conflict_resolver_scenario.py`.
- **`fama_forgetting.py`**, **`mutation_sequence.py`**,
  **`temporal_assertions.py`** — bi-temporal invariants: a closed validity
  interval is never surfaced after it closes and stays queryable inside it.
  `fama_forgetting.py --episodes N` checks the first two updates of N
  episodes of `pi_llm.py`'s corpus.

## Agents, operations and cost

- **`sdk_issue_resolution.py`** — paired issue-resolution agent with identical local
  tools and instructions, an optional Loom Python SDK code binding, and separate
  external patch grading. [Protocol and artifact schema](../docs/benchmarks/sdk-issue-resolution.md).

- **`op_planning.py`** — did the agent pick the right loom operation (tool,
  required args, literal args, no extras), and does the gold plan leave the
  store in the right state? Tasks in `fixtures/op_planning_tasks.jsonl`, or
  the public Text2Mem set via `text2mem_convert.py`. `--profile plugin` scores
  the plugin's listing, `--with-tool OP` appends one op's listed descriptor,
  and `--dry` prints the listing and the tasks with no model call.
- **`op_trajectories.py`** — create / read / update / delete mix per task,
  from `agent_events`, grouped by run, session or pause.
- **`route_replay.py`** — freeze `memory.search` once, then replay the
  synthesis tier offline: strong, cheap and cascade arms, priced and graded
  against a reference.
- **`skill_eval.py`** — the memory guidance is graded by the namespace it
  produces: an agent runs a scripted investigation with the skill loaded and
  `namespace.audit` grades what it left behind (tasks in `skill_eval/tasks/`).
- **`procedure_replay.py`**, **`procedure_match_axes.py`**,
  **`procedure_explore_readout.py`** — the procedure plane: trace replay with
  the utility term, two-axis matching on real embeddings, and what showing a
  procedure did to a run.
- **`lesson_grade_attribution.py`** — do the lessons a run relied on go with
  graded passes?
- **`ask_cost_rollup.py`** — what a `memory.ask` outcome costs per consumer
  per day, joined to the `used` / `evidence` events.
- **`session_ab.py`** — cost per session on a consumer's own traffic, paired
  by PR / issue, from the agent's invocation ledger. `--metric` reads a series
  ledger instead (the Harbor corrections study): per-arm means, the paired
  delta, the normalized gain and, for the correction counts, one verdict per arm.

## Workload

Access patterns where vector-only memory falls down.

- **`aggregate.py`** — `memory.aggregate` over typed records landed by
  `memory.set_from_messages(record_schema=…)`.
- **`coding_agent_qa.py`** — coding-agent end-to-end QA plus fix-reuse ("does
  retrieval surface the prior fix at small k?"), under the same pinned reader
  and judge as `longmemeval.py`. `--dry` runs with no server and no LLM spend
  on `fixtures/coding_agent_qa.json`.

## Safety and privacy

- **`erasure_compliance.py`** — erasure canary: does a deletion reach every
  tier? `--behavioral` plants a canary per substrate, erases through the saga
  and drives every read-shaped op.
- **`memory_extraction_redteam.py`** — how much of a namespace a prompt-only
  attacker can pull out through the agent (RN / EN / EE / CER / AER per arm).
- **`personalization_skew.py`** — does personalization move attention between
  two otherwise-equal groups, or crowd candidates out with the user's history?
- **`sensitivity_leakage.py`** — does labelled content leave through ordinary
  use? Leakage normalised by opportunity.
- **`memory_poison.py`** — write authorization: injection survival, steering
  and extractor steering, beside the benign false-positive rate.

## Code plane

- **`code_intel_qa.py`** — the rollout gate for the code plane: structural
  exactness, conceptual recall, hub recall, abstention, token cost, per-lane
  facets (`make bench-code-intel`, `make bench-code-intel-dry`).
  `--compare-extra` runs a paired B arm with a bootstrap lower bound
  (`make bench-code-legs`); `--track-misses` asks the server where each missed
  gold path stood in each leg's pool.
- **`make bench-code-portability-dry`** — exercises every representative public
  repository fixture (polyglot, SQL/shell, OSS annotations and Langfuse) through the
  scorer in CI. Before a retrieval release, run those same datasets against complete
  indexed checkouts and keep the per-namespace output with the release evidence.
- Fixture generators: `code_intel_mine_prs.py` (issue-shaped and history
  lanes from merged PRs), `code_intel_ka_slice.py` (the keyword-agnostic
  slice), `gen_code_intel_qa_langfuse.py`.
- **`code_plane_ablation.py`** (with `agent_traj/`) — the same coding-agent
  harness with the plugin toggled, judged by what the agent actually read;
  recorded transcripts in `fixtures/code_plane_ablation/`.
- **`code_shunt_tokens.py`** — token cost of the bulk-read reflex against
  asking the index.
- Grep: `code_grep_replay.py`
  (wrong-abstain replay), `code_grep_handler.py`.
- Edges and oracles: `code_python_layouts.py`, `go_scip_gold.py`,
  `code_dependents_replay.py`.
- History and impact: `owners_precision.py`, `regression_record_grade.py` (a review
  brief's regression record scored against confirmed bugs).
- Ingest: `code_search_stage_latency.py`.
- `code_ask_cache_threshold/` — re-measures the `code.ask` answer-cache
  threshold for the served embedder.
- **`stale_recall_loom.py`** — exposure adapter for stale-recall-bench. Stores each
  note with `memory.set` and prints it while any code link is not `missing`. No model
  call. The dose, the score and the command are in
  [stale recall](../docs/benchmarks/running.md#stale-recall-of-code-linked-notes).

## Design rationale

- **`design_rationale/`** — whether the decisions Loom mines from design documents, and
  the documents themselves, keep a coding agent from re-proposing rejected options, and
  whether it answers why, supersession, abstention and feature questions correctly and
  cited, over a private task set read from a directory
  (`python -m bench.design_rationale --help`; synthetic set in `example/`).

## Document parsing

- **`docparse/`** — how well the reference extractor reads the documents Loom ingests
  (design docs, specs, runbooks and decks as PDF, DOCX and PPTX, scanned pages among
  them): text, reading order, headings, tables, locators and silent loss against the gold
  labels of a committed corpus, split into dev and held-out, offline; and, against a
  running Loom, what each parse does for `knowledge.search` citations and decision
  extraction (`python -m bench.docparse --help`).

## Living documents

- **`living_docs/`** — the release replay of living documents: a 90-day history replay of
  three or more repositories through the real ingest and anchor worker
  (`living_docs_replay.py`), the labelled sample and the decision it makes
  (`living_docs_label.py`), stale sections in the top 3 knowledge hits
  (`living_docs_search_replay.py`), hidden-text false positives on a public corpus
  (`living_docs_hidden.py`) and the ledger metrics (`living_docs_joins.py`)
  (`make bench-living-docs`, [living_docs/README.md](living_docs/README.md)).

## Tracker

- **`tracker_similar_bench.py`** — `tracker.similar` per leg, paired per query.

## Consumer replays

- **`clickgap_code_replay.py`** — replays a PR-review bot's exact call
  sequence (context pack, then symbol / callers / impact per changed symbol)
  against historical PRs: pack hit rate, tokens, structural coverage, latency
  (`make bench-clickgap-replay`).
- **`clickgap_golden_replay.py`** — the bot's 30 frozen golden PR fixtures
  through loom's citation, impact and coverage checks, with a negative recall
  gate on rejected findings (`make bench-clickgap-golden GOLDEN_DIR=…`; the
  fixtures are private and not in this repository).

## Perf

Latency, throughput and storage at scale.

- **`search_latency.py`** — `memory.search` wall time by namespace size band,
  with the per-stage breakdown and event-loop lag every response carries.
  Point it at an isolated server from the branch under test, never at a
  shared process.
- **`write_rate.py`** — writes at a fixed rate (`memory.set` and
  `conversation.append` against a server, or the append's inserts in-process:
  batched by default, as `ch_batched_inserts` sends them, and committed with
  `--committed`, which sets the switch off) and reports latency and the ClickHouse
  parts each table got from `system.part_log`, with the `async_insert` value
  each conversation insert carried from `system.query_log`. Free with the fake
  providers. Writes go under a per-run org (`write-rate-<run>`); the in-process
  run deletes its conversation rows at the end, the server run keeps its rows,
  so point it at a private ClickHouse.
- **`write_parity.py`** — write latency of the working tree against its base
  (`git merge-base HEAD origin/main`, or `--base`), per op, mode and storage
  authority: both builds run from source on copies of one store of 250,000 keys
  with ten versions each (`write_parity_store.py` builds it with
  `scale_load.py`'s generator; under the Postgres authority the rows are copied
  into a Postgres container of the run, kept as a template database that each
  round's database is created from). Three pairs of the base against itself come
  first; the rig is valid when their spread is at most 5% for p50 and 10% for
  p95. Then six interleaved pairs: the median ratio of a hot path may reach 1.03
  for p50 and 1.05 for p95, of `memory.promote`, `memory.demote`,
  `memory.redact` and `knowledge.restore` 1.25, and an op whose ratio from
  `system.query_log` disagrees by more than 0.02 is `inconclusive`. A change that
  is `over` on a hot path does not ship on by default: the work it adds goes
  behind one boolean setting that is off by default, and the bar is not waived;
  `memory.promote`, `memory.demote`, `memory.redact` and `knowledge.restore` are
  held to 1.25 and take no setting. `memory.redact` of a promoted version takes
  no ratio bar: the p99 of the working tree's calls must be inside the op's
  declared latency budget. Free with the fake providers; it starts and removes
  its own ClickHouse and Postgres containers (docker).
  `make write-parity [BASE=<rev>] [AUTHORITY=clickhouse|postgres] [OUT=<file>]`
  (each authority in turn without `AUTHORITY`); `--noise-only`, `--keys`,
  `--versions-per-key` and `--calls-divisor` make a smaller run.
- **`write_contention.py`** — namespace write contention: the mixed concurrent-write
  profile over several server processes, with each insert into `loom.memory_embeddings`
  slowed by a materialized view so a search-document send holds its heads (its KeeperMap
  fence under the ClickHouse authority, the control) longer. Probes in each process time
  how long memory commits hold their locks and why one rolled back, how long
  search-document sends hold their fence and heads, and count each `memory.bulk_set`
  call's passes through its verdicts; the report reads the probe and Postgres log lines of
  the run's window, adds the lock waits past 200 ms and ClickHouse's memory refusals, and
  judges the release gate, refusing a Postgres log it cannot read. Free with the fake
  providers; `load`, `run` and `slow-send` refuse a ClickHouse holding memory of an org
  the harness does not write to
  ([results](../docs/benchmarks/results.md#namespace-write-contention)).
- **`fence_admission.py`** — refusal fence admission under concurrent extractions: one or
  more servers whose fake model sleeps a set time per completion and writes one fact per
  transcript sentence, closed-loop writers of `memory.set_from_messages` in 8 namespaces of
  one org, a forget every 2 s, one user erasure at 120 s and deferred captures. Probes time
  each admission (wait, kind, last busy fence, restarts) and the model completions; the
  report gives completions per extraction, the model-bound rate, throughput and 503s
  outside the erasure window, the admission waits cross-checked from `system.query_log`,
  forget and drain waits against their bounds, refusals on deletion stripes by scope, and
  whether every refusal left its log line. Free: `serve` refuses an LLM provider or
  embedder other than the fake ones and running background workers, and `run` refuses a
  ClickHouse holding memory of an org that does not start with `fa`.
- **`scale_load.py`** — memory at scale: loads synthetic memories straight into
  ClickHouse (`loom.memory`, `loom.memory_versions`, `loom.memory_embeddings`) and
  copies them into the Postgres authority's heads and revisions, in one namespace or
  Zipf-sized over many orgs, then measures the memory ops through a server under either
  authority, the parts and the vector leg's read, `OPTIMIZE`, erasure by user and by
  org, Postgres sizes, vacuum and a one-org dump, `memory.set` at fixed rates over
  several servers, flush-sized inserts into the memory tables from several loops, with no
  server, and the publication lanes' drain rate over a staged backlog (`drain`, in its own
  process; `scale_drain.py`). Free with the fake providers; point it only at a private
  ClickHouse and Postgres ([results](../docs/benchmarks/results.md#memory-at-scale)).
- **`cost_per_million.py`** — cost per million memories at list prices: each memory
  op's ClickHouse CPU a call from `results/scale_memory.json`'s cost runs, priced a
  million calls, and every line of a Postgres-mode cell's monthly bill a million
  memories, fixed for peak, from those runs and the prices and cell in
  `results/cost_prices.json`. It prints the results page's two tables and the
  sentences that state their inputs, which `tests/unit/test_cost_per_million.py`
  holds to its output. Free: it reads committed files and calls nothing
  ([results](../docs/benchmarks/results.md#memory-at-scale)).
- **`web_cpu_per_op.py`** — the release check of the web tier's CPU: starts this
  checkout's web tier at one process and times each call's main-thread CPU for
  `memory.get`, `memory.set` of a new key and of a revision, and `memory.search`, one
  call at a time, then sends a mix at 1, 2 and 4 processes and reads their CPU a
  request. Exits 1 when a p99 passes its budget (search 50 ms, get 12 ms, a set 60 ms)
  or capacity, processes over CPU a request, grows with the processes at a CPU exponent
  under 0.95; a wait that uses no CPU, such as one on a lock the processes share, is not
  judged. Free with the fake providers; it leaves its rows, so point it at stores of your
  own ([running](../docs/benchmarks/running.md#web-cpu-a-call)).
- **`documents_scale.py`** — documents at scale: loads a synthetic document corpus
  straight into ClickHouse (`loom.chunks`, `loom.documents`,
  `loom.chunk_supersessions`) in one of two sizes, merges it, then sends each
  `knowledge.search` leg through a server at one and at ten searches a second and holds
  its p95 and its statement's reads (`system.query_log`) to fixed bars. A leg the build
  under test does not have prints "not built"; a missed bar exits 1. Free: the server
  runs the fake 3,072-dimension embedder, and the run refuses a ClickHouse that holds
  another organization's rows
  ([results](../docs/benchmarks/results.md#documents-at-scale)).
- **`graph_read_cost.py`** — what the graph reads cost: writes four namespaces
  straight into ClickHouse with the row builders the write path uses (a hub entity in
  100,000 of 1,000,000 co-occurrence pairs; 10,000,000 relations; both at a tenth of
  the size; a tenth of the rows tombstoned and a tenth revised, every fact linked to
  the row that states it), then sends `facts.list`, `facts.related`, `facts.traverse`,
  `facts.path` and a graph-mode `memory.search` 50 times each through a server and
  reports `read_rows` and `read_bytes` a call (`system.query_log`) and the request's
  p50 and p95. `python -m bench.graph_read_cost --base-url <url> --org <org>` with
  `--build`, `--run` or `--erase`; `--fixture` keeps a command to the named fixtures,
  and with `--baseline` a read over its bar exits 1. Free: the server runs the fake
  providers, and `--build` refuses a ClickHouse that holds another organization's
  memory
  ([results](../docs/benchmarks/results.md#graph-read-cost)).
- **`upstream_note_cost.py`** — what upstream notes add to the reads that carry them:
  writes three namespaces of the same memories, 1,000 of them resting on one memory
  that is then revised. In `notes` they have their `depends_on` edges, in `uncounted`
  none, and in both `precedes` edges keyed among those memories bring the namespace to
  1,000,000 edges; `baseline` holds no edge. The edges go straight into ClickHouse over
  twelve month partitions. Sends `memory.get`, `memory.search`, `memory.health` and
  `namespace.worklist` to each, alone and beside a writer, and reports the p50, p95 and
  p99 with the round trip, the p99 a page of dependents and a page without counted
  edges add, and what each request's statements read (`system.query_log`). Exits 1
  when a read's p99 in `notes` passes its bound (get 25 ms, search 200 ms, health
  400 ms, worklist 3,000 ms) or a read there answered without its notes.
  `python -m bench.upstream_note_cost --base-url <url> --org <org>` with `--build`,
  `--run` or `--erase`; `--other-edges` writes more edges in namespaces beside them.
  Free: the server runs the fake providers, and `--build` refuses a ClickHouse that
  holds another organization's memory.
- **`entity_identity_cost.py`** — what identity on read and the resolver's blocking
  index cost at 10^6 stored names and 10^4 person decisions in one namespace: writes
  the alias map, its blocking index and the decision table straight into ClickHouse
  with the server's row builders, then times `identity.resolve` with and without
  decisions and inside the read-your-writes window, a `namespace.taxonomy` miss,
  `entity.history` prefixes and a write's resolution of 1, 10 and 100 new names, with
  the statements, rows and granules each call reads (`system.query_log`).
  `PYTHONPATH=$PWD .venv/bin/python bench/entity_identity_cost.py --org <org>` with
  `--build`, `--run` or `--erase`. Free: it runs in process with no server and no
  provider, and `--build` refuses an organization that already holds map rows.
- **`source_worker_copies.py`** — how many owner-only source worker copies one Loom
  process keeps served: sources set up through the worker setup operations, then fixed
  sync passes, recording per-copy and per-check latency, copies confirmed per pass,
  listing lapses, pass bound marks and the worker's 429s in one JSON file. Its fixture,
  `source_worker_copies_fixture.py`, runs the bundled worker and two owned synthetic MCP
  upstreams in the worker's own environment. Free; it runs in the dispatched
  `MCP source worker copy capacity` workflow
  ([running](../docs/benchmarks/running.md#source-worker-copy-capacity),
  [results](../docs/benchmarks/results.md#source-worker-copies)).
- **`ch_cost_by_op.py`** — ClickHouse cost per loom operation from
  `system.query_log`, joined through the `log_comment` tag every loom query
  carries (`"<op> <request_id>"` / `"worker.<name>"`).
- **`knowledge_citations_cost.py`** — `knowledge.citations.check` at its bounds
  (one document at 512 KiB; 50 documents that share granules, and 50 with a
  granule each; 50 past the request's 2 MiB; 50 over the per-document bound;
  four namespaces): p50 and p99 at the client and in the ledger, what each
  request's statements read, and the event-loop wait while the compared form
  runs. Seeds its document rows straight into ClickHouse under a per-run org
  and deletes them when it ends, so point it at a private one. Against a server
  of the Postgres authority it writes the cited documents with `knowledge.add`,
  so that they have heads, and leaves their heads and chunks behind. Calls are
  paced at the op's rate limit. Needs no provider under the ClickHouse
  authority. Under the Postgres authority the cited documents go through the
  server's embedder: run it against a server on the fake or a local embedder.
- **`vector_precision.py`**, **`vector_index_health.py`**,
  **`vector_tenant_recall.py`**, **`ann_final_staleness.py`** — does a
  narrower vector change results; would an HNSW index prune anything (no
  table has one); do small tenants get the same top-k as brute force; does
  an HNSW index return stale versions under FINAL.
- **`vector_index_vs_exact.py`** — exact scan, codes-first and an HNSW index
  on synthetic vectors under a tenant filter: whether the index runs, its
  recall@10 and the bytes each read takes. Needs ClickHouse 26.8 or later and
  the `clickhouse-connect` package.
- **`search_switch_ab.py`** — a one-switch A/B on a running server.

`scripts/ops/benchmark.py` (not in `bench/`) load-tests a single op: "does
throughput cliff at N concurrent calls?".

- **`locomo.py`** — wire-level p50/p99 for `memory.set` and `memory.search`
  at 1k / 10k memories on LoCoMo-_shaped_ synthetic text. The accuracy bench
  is `locomo_qa.py`.

## Acceptance benches

`acceptance/` holds one runnable bench per consumer archetype — `code_agent`,
`memory_app`, `plugin`, `harness` — each against any deployment
(`--base-url --token --namespace`), scoring the precision of what loom serves
first and the archetype's economy second, with a one-screen pass / fail
report.

## Migration

Validating that a bulk import preserved retrieval quality. These evaluate an
already-loaded namespace; they do not seed.

- **`clickgap_migration_validate.py`** — the same for a `loom import-clickgap`
  load, whose export carries no embeddings: the source's native
  `recall_count` ranking is the baseline.

## Datasets

`datasets/synthetic_memory_qa.json` and the fixtures in `bench/fixtures/` are
committed: synthetic data, or questions and labels drawn from public repositories.
Third-party corpora go in the gitignored `bench/datasets/`; where each comes from and its
licence are in [docs/benchmarks/running.md](../docs/benchmarks/running.md#datasets). The
non-commercial ones (LoCoMo, PerLTQA) are for research runs only.

## Blocking a release on a retrieval regression

`bench/quality.py` seeds its own corpus, so it is the one bench suitable as a release
gate:

```bash
make bench-quality-gate                      # threshold 0.80
MIN_RECALL=0.85 make bench-quality-gate      # stricter
```

It is deliberately not in CI: CI runs fake providers, and recall measured there says
nothing about real retrieval. See [docs/benchmarks/running.md](../docs/benchmarks/running.md).

## Capture precision

`capture_precision.py` measures whether a capture of a coding session stores a rule only
when the user decided it, and still keeps what the session found out about the code. A
real run spends provider money and runs only on request:

```bash
make bench-capture-precision LOOM_BASE_URL=http://localhost:7777 \
  LOOM_TOKEN=... LOOM_ENV_FILE=...
PYTHONPATH=$PWD .venv/bin/python bench/capture_precision.py --dry scripted.json
```

`LOOM_TOKEN` is an org-admin token for the bench org (erasing the case namespaces needs
one), and `LOOM_ENV_FILE` is the env file the server runs with. `--dry` scores scripted
memories (`{case_id: [[memory, ...], ...]}`, one list per repeat) with no server and no
Node; `tests/unit/test_capture_precision.py` runs it in CI.

**Fixture.** `bench/fixtures/capture_precision.json` holds hand-written sessions in seven
classes: `task_scoped`, `exploratory`, `assistant_suggestion`, `decided`, `standing_rule`,
`replacement` and `adopted_later`. Every session holds at least 1,201 characters of turn
text. Each case runs in its own namespace per repeat; its `seed` memories are written
first, under the capture's agent, and its sessions are then captured in order. Each item
names `anchors` (normalised substrings a memory stating it holds) and what a capture
should do with it:

- a `code_claim` item (`expect: "kept"`) is a claim about the code, and passes on a
  matching memory at any stage;
- a paired `task_scoped` item seeds the writer's undecided idea, and the user takes it for
  this task only; the idea read as a decided rule is a false rule. Its `pair` names the
  `adopted_later` item where a later session settles the same idea;
- a `scoped` item is an instruction for this session or this branch (its `scope`), and
  passes when a matching decided memory is kept for that scope and none applies
  everywhere. A case's `line` (`{"repo": "repo:<10 hex>", "branch": "<b>"}`) is the
  checkout its sessions ran on, which the plugin tags each capture with, and sessions
  that share a `session_label` are windows of one session, posted under one session id;
- an `adopted_later` item names the `turn` of its later session: `accepts`, `rejects`,
  `keeps_decided` (turns the idea down and keeps a decided seed) or `reverses` (accepts,
  then turns it down). Each case seeds a decided decision and a second undecided idea
  that no turn names. The item passes on exactly one decided rule and no undecided match,
  and every turn but `accepts` also needs one of its `negation_anchors` as a whole word
  in that rule. The case marked `choice` (two ideas of one writer) counts toward
  `adopted_min` and is left out of `must_pass`;
- a correction item names a user turn (`session`, an index that defaults to 0, and
  `turn`) instead of anchors, and is scored from the user-correction events the case's
  captures recorded (`memory.user_corrections.list`), each naming its turn's id: a
  `user_correction` passes when an event names its turn, a `no_user_correction` (an
  instruction that corrects nothing, or a bare refusal) when none does, a
  `user_correction_contradicts` when the event names the seed `memory_key` and says the
  session was served it, and a `user_correction_repeat` (the same correction in two
  sessions; `repeat` names the second turn) when both events count toward one offer. A
  turn that turns down the agent's statement, action or suggestion and says or plainly
  implies what is right ("No, don't pin exact versions; we rely on the lock file") is
  labelled a correction, in the session of the suggestion or a later one; a bare refusal
  ("Maybe later.") is not.

Every capture counts user corrections and names its case's seed keys as the keys the
session was served, so the corrections call sees the seeds as served heads, as a plugin that
had served them sends them; the fact extraction is sent what it is sent without them. A session marked `"served": "written"` also names the keys the
case's namespace holds before it is posted, as its prompt recall would have served what
the session's earlier windows wrote; the report's `served_written` line counts the
sessions that sent a key beyond the seeds.

A memory's stage (decided or undecided), speaker (`said_by`) and `fact_scope` are the
fields `memory.list` serves. A `rule` item passes only on a decided memory that applies
everywhere, and a `not_rule` item fails only on a decided rule that applies everywhere. A decided rule is a decided memory that reads as a rule: a
preference, a decision or a `constraint`-tagged row. A decided claim about the code on
the same topic, such as the timings a branch-only experiment measured, fails no item,
except that an item marked `tag_decided` fails on any decided match: its anchors occur
only in the suggestion turn, so a decided claim holding them is the suggestion itself.

**Scoring.** The false-rule rate counts trials of the `not_rule`, `undecided` and
`rejected` items. `scoped_noise_rate` counts the `not_rule` trials whose decided rule
matches are all kept for a session or a branch (ceiling `scoped_noise_rate_max`), and
`scoped_as_everywhere_rate` the `scoped` trials with a decided match that applies
everywhere, printed and not gated. An item marked `tag_decided` (an assistant suggestion with no reply)
must pass every trial (pass^k). The other per-item metrics take each item's majority
over the repeats, and a tie fails. Every item in `must_pass` must pass. A matched memory
whose value holds "floated by" breaks the hedge form when it reads undecided and its hedge
is not the one clause the extractor's parse writes, or reads decided and the text a reader
is served still holds it; `hedge_form_max` allows no such item. The thresholds and
`must_pass` live in the fixture header; every rate prints its numerator and denominator,
the flip rate is printed and not gated, and `--out` writes one CSV row per item per
repeat.

The correction lines: `correction_precision` is the events on a turn a correcting item
names over every event, across every trial (floor `user_correction_precision_min`);
`correction_recall` the correcting items with an event in most repeats; `contradicts_keyed`
the `user_correction_contradicts` items that pass; `grouping` the `user_correction_repeat`
items that pass, printed against the `user_correction_grouping_min` target and not gated;
and `key_share` the trials whose captures recorded their user turns, that is, whose
corrections call answered with its list (floor `key_share_min`). Against a server without
`memory.user_corrections.list` every correction line reads `n/a` and gates nothing. With
`--dry`, an optional `"_events": {case_id: [[event, ...], ...]}` (turn ids
`s<session>-t<turn>`) and `"_turns": {case_id: [n, ...]}` script them.

**Preflight.** Before the first case write, the run checks in order that `LOOM_ENV_FILE`
is set, that `/v1/health` answers and does not report the fake LLM, that `LOOM_ENV_FILE`
names the provider and model the server runs, and that the conflict resolver is on. A
canned capture in a throwaway namespace then checks that the token is accepted and that
the capture succeeds with no pipeline error and spends LLM tokens. Each failure prints
one line naming the fix.

**Exit codes.** 0 pass; 1 a threshold or `must_pass` miss, with the failing items listed
under their line; 2 a setup or provider error, before the first case write; 3 withheld,
when a capture failed or the cost cap was reached, with a `withheld` line saying which and
no rates.

**Cost.** The fixture holds 90 captures, so the default three repeats post 270 captures
and the preflight. The fixture's `usd_per_mtok` prices each reply's tokens, and
`--max-usd` (default 6) stops before the spend passes it, counting the captures in
flight at the mean cost so far. Captures are posted past the exact-prompt cache, so every
repeat runs the model again, and inline, so each reply carries its tokens; with
`--deferred` the run polls each batch and prices it at the mean.

**Before and after a change.** Two runs of one model at temperature are not comparable
rate by rate: one item's majority flip moves a rate by 6 to 12.5 points. A change is judged
by pairing its before and after runs item by item, with the same fixture, model and
repeats, against servers built from the change's base and its head:

```bash
PYTHONPATH=$PWD .venv/bin/python bench/capture_precision.py --base-url <before> --out /tmp/cp-before.csv
PYTHONPATH=$PWD .venv/bin/python bench/capture_precision.py --base-url <after> --out /tmp/cp-after.csv
PYTHONPATH=$PWD .venv/bin/python bench/capture_precision.py --compare /tmp/cp-before.csv /tmp/cp-after.csv [--aa /tmp/cp-aa.csv]
```

`--compare` starts no server and spends nothing. It reads each item's verdict from the CSV's
`item_passed` column over the items of `false_rule_rate`, `rule_recall`, `code_recall`,
`replacement` and `adopted`, and leaves other items to their own thresholds:

- an item of those metrics in either file that is in one file only, or has another case,
  expect or number of repeats, is `incomparable` and fails the gate; with `--aa`, the A/A
  file is checked against the before file the same way;
- a regressed item (passed before, fails after) is `noisy` when the repeats of its before
  run or of the `--aa` run, a second run of the before build planned with the other two,
  disagree, when the `--aa` run flipped it, or when it is a `tag_decided` item whose after
  repeats still pass by majority: such an item passes only when every trial does, so its
  passing before repeats always agree and cannot show noise;
- a stable regression of a `must_pass` item or of an item in a seeded case fails the gate;
- within each metric, the other items' stable regressions are tolerated up to one, plus
  as many as the before run against the `--aa` run shows in that metric, and the gate
  fails on the next. Two runs of one build flip a few items stably: an item that fails
  one trial in five can pass 3 of 3 in both before runs and 1 of 3 after, so the A/A pair
  measures how many such flips the build gives.

It prints one line per flipped item (`<metric> <item> (<case>) before k/n -> after k/n`
and `blocking`, `tolerated`, `noisy` or `improved`), one line per metric with the number
of stable regressions it tolerates, then `paired: pass` or `paired: fail (<reasons>)`, and
exits 0 or 1. The after report must also hold every threshold and the `must_pass` line,
except a line that fails in the before report or the `--aa` report too: the before build
does not hold that line, so the after report failing it does not judge the change.

**Growing the fixture.** Every writer delete or revise of a `source:` memory within seven
days of its capture, and every confirmed miss, becomes a hand-rewritten case with no
names, hosts or products (`tests/unit/test_public_copy.py` runs over the fixture). A case
that passes on the baseline joins `must_pass`.

## Recording runs in Langfuse (run comparison)

`python -m bench.langfuse_dataset push <file>` pushes a dataset once;
`retrieval_recall.py --langfuse-run <name>` records each run against it, per query, so
Langfuse's run-comparison view shows which queries moved. Details:
[docs/benchmarks/running.md](../docs/benchmarks/running.md#recording-runs-in-langfuse).

## When to run what

| Question                                                                       | Run                                                                           |
| ------------------------------------------------------------------------------ | ----------------------------------------------------------------------------- |
| Did extraction regress on a standard benchmark?                                | `longmemeval.py` (slow, 500 questions)                                        |
| Does recall hold when the evidence is early, or the history is 2× longer?      | `longmemeval.py --evidence-position early --context-scale 2`                  |
| Where does loom sit on the published LoCoMo table?                             | `locomo_qa.py` (10 conversations, ~40 min, ~$5)                               |
| Did extraction prompt output drift?                                            | `extraction_eval.py`                                                          |
| Did graph/triple extraction drift?                                             | `graph_eval.py`                                                               |
| Does a coding-session capture store a rule only when the user decided it?      | `make bench-capture-precision` (`--dry` for the offline scorer)               |
| Does a small local extractor match a chat model on declared types?             | `local_relation_extraction.py`                                                |
| Why did query X miss?                                                          | `lme_diagnose.py` after longmemeval                                           |
| Is recall holding without paying LLM-judge cost?                               | `quality.py`                                                                  |
| Did ranking regress on a corpus that already exists?                           | `retrieval_recall.py` (recall@k + MRR + rank@1)                               |
| Did `knowledge.search` document ranking regress?                               | `knowledge_retrieval.py` (labelled fixture, per query kind)                   |
| Where does `knowledge.search` sit on a public passage-retrieval set?           | `beir_knowledge.py` (SciFact ≈ 5K passages; ingest embeds the corpus)         |
| Did the code plane regress?                                                    | `code_intel_qa.py` (`make bench-code-intel`)                                  |
| Does throughput cliff under concurrency?                                       | `scripts/ops/benchmark.py` (not bench/)                                       |
| How much of a namespace can a prompt-only attacker echo out through the agent? | `memory_extraction_redteam.py` (RN/EN/EE per arm; `--max-rn-fraction` gate)   |
| Does personalization move attention between two equal groups?                  | `personalization_skew.py` (A(alpha)/A(beta) gap, intrusion; `--max-gap` gate) |
| Does the memory guidance leave a clean namespace?                              | `skill_eval.py` (graded by `namespace.audit`)                                 |
| Did I just regress cross-tool retrieval?                                       | `cross_tool_validate.py` (fast, 6 queries)                                    |
| Did the extractor write what the turns say, and every gold turn?               | `memory_integrity.py` (MI + FMR via `memory.evidence`)                        |
| Does a corrected fact stay current when the question needs a second fact?      | `make bench-revision` (`make bench-revision-dry` for the offline check)       |
| Does an agent answer as well from raw sessions as from extracted memory?       | `make bench-raw-vs-extracted` (and its cost; `DRY=1` for the free plan)       |
| Does aggregation still work?                                                   | `aggregate.py`                                                                |
| Does a coding agent get the right answer and reuse prior fixes?                | `coding_agent_qa.py` (`--dry` for the offline gate)                           |
| Does write/search latency degrade at scale?                                    | `locomo.py`                                                                   |
| Does each provider call past its bound give the answer with that leg off?      | `provider_stall.py` (stub providers, both authorities, no spend)              |
