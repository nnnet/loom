# Running the benchmarks

Run every command from the repository root with the checkout's interpreter and the root
first on `PYTHONPATH`:

```bash
PYTHONPATH=$PWD .venv/bin/python bench/<harness>.py ...
```

`python bench/x.py` puts `bench/` on `sys.path`, not the root. With another checkout's
virtualenv on the path, the harness silently runs that checkout's code. The `make bench-*`
targets set `PYTHONPATH` this way (`BENCH_PYTHON` in the `Makefile`), and the commands
below assume it is exported. `python bench/<name>.py --help` lists a harness's flags.

## Stale recall of code-linked notes

The exposure tier of [stale-recall-bench](https://github.com/alchimestre/stale-recall-bench)
checks out each note's revision, asks the adapter to store it, then checks out the task
base and scores the text the adapter prints. A note is shown when its excerpt appears
verbatim. The tier makes no model call. The adapter is `bench/stale_recall_loom.py`: it
writes each note with `memory.set` and the repository tag, reindexes that commit with
`loom code backfill --no-fetch`, and prints the notes whose code links are not all
`missing`.

The bench's own clone is blobless. The code index needs a full bare mirror of
`https://github.com/sphinx-doc/sphinx.git`, and `git_remote` must be that URL so the
repository tag matches the one the adapter writes. Every note path in the corpus is under
`sphinx/`, and the index prefix is that directory. Leave code ingest off: a refresh would
fetch the remote and walk forward to its tip. The link worker has to be on. The bench
kills an adapter call after 120 seconds, and `code.index_status` can serve a head for
`code_status_ttl_s` after the backfill writes it, so this run sets that TTL to 1 second.

The commands below are the run that produced the
[measured results](./results.md#stale-recall-of-code-linked-notes). ClickHouse was
`clickhouse/clickhouse-server@sha256:87d1e66deb68b6a080a8e3821dae3e536dfe2b5c84cb0b8015c8a95f65c790d8`
(server 26.11.14.9). The bench commit was `604f422ee6d84000735f69393114612e2a5406ec`
(bun 1.4.4). The server's build commit was `0c882608e747d59afc4e6a093247d13033ad64cc`.

```bash
git clone --bare https://github.com/sphinx-doc/sphinx.git /tmp/sphinx.git
git clone https://github.com/alchimestre/stale-recall-bench.git /tmp/stale-recall-bench
git -C /tmp/stale-recall-bench checkout 604f422ee6d84000735f69393114612e2a5406ec
( cd /tmp/stale-recall-bench && bun install )
export LOOM_REPO="$PWD"
export LOOM_CH_CONTAINER=ch-stale-recall LOOM_CH_HOST_PORT=18123 LOOM_CH_NATIVE_HOST_PORT=19000
export LOOM_CLICKHOUSE_IMAGE=clickhouse/clickhouse-server@sha256:87d1e66deb68b6a080a8e3821dae3e536dfe2b5c84cb0b8015c8a95f65c790d8
bash dev/ci_start_clickhouse.sh
export LOOM_CH_HOST=127.0.0.1 LOOM_CH_PORT=18123 LOOM_CH_USER=loom LOOM_CH_PASSWORD=loomdev
export LOOM_AUTH_REQUIRED=false LOOM_JWT_SECRET="$(openssl rand -hex 32)"
export LOOM_EMBEDDING_MODEL=fake-ngram-3072 LOOM_EMBEDDING_DIM=3072 LOOM_LLM_PROVIDER=fake
export LOOM_BACKGROUND_WORKERS=on LOOM_CODE_INGEST_ENABLED=false
export LOOM_MEMORY_CODE_LINKS_ENABLED=true
export LOOM_MEMORY_CODE_LINKS_INTERVAL_SECONDS=5 LOOM_MEMORY_CODE_LINKS_SETTLE_SECONDS=10
export LOOM_CODE_STATUS_TTL_S=1
export LOOM_CODE_REPOS_JSON='[{"org":"bench","namespace":"code-sphinx","repo":"sphinx-doc/sphinx","git_dir":"/tmp/sphinx.git","git_remote":"https://github.com/sphinx-doc/sphinx.git","git_branch":"master","path_prefixes":"sphinx/","public":true,"org_readable":true}]'
export LOOM_INSTANCE_LABEL=iso:stale-recall LOOM_BUILD_COMMIT="$(git rev-parse HEAD)"
export LOOM_BASE_URL=http://127.0.0.1:7790
.venv/bin/python -m uvicorn server.main:app --host 127.0.0.1 --port 7790 --loop asyncio &
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true; docker rm -f -v "$LOOM_CH_CONTAINER" >/dev/null' EXIT
until curl -fsS http://127.0.0.1:7790/v1/health/ready >/dev/null; do
  kill -0 "$server_pid" || exit 1
  sleep 2
done
export LOOM_ORG=bench LOOM_CODE_NAMESPACE=code-sphinx
export LOOM_REPO_REMOTE=https://github.com/sphinx-doc/sphinx.git
export LOOM_BIN="$PWD/.venv/bin/loom"
export LOOM_STALE_RECALL_STATUS_WAIT=5 LOOM_STALE_RECALL_LINK_TIMEOUT=45
cd /tmp/stale-recall-bench
bun run exposure "$LOOM_REPO/bench/stale_recall_loom.py"
bun run exposure adapters/flat.ts adapters/truthiness.ts adapters/kage.ts
```

`$LOOM_REPO` is this checkout. Set `LOOM_STALE_RECALL_OUT` to a path outside the bench's
state directory to keep the adapter's per-call link counts; the bench deletes that
directory when the case ends. The adapter exits when an ingest links fewer notes than it
wrote, or a recall's link check has not reached the base commit, so that run is not scored.

The same `bun run exposure` command runs the bench's local similarity adapter. That
adapter's name is a product name this repository does not carry; the
[result table](./results.md#stale-recall-of-code-linked-notes) records what it scored.

Copying `bench/stale_recall_loom.py` into the bench's `adapters/` directory is the
upstream adapter. It needs a running Loom, `LOOM_BASE_URL`, a code index of the task
repository and the link worker. Nothing in the bench's protocol changes. This repository
does not open that change.

## Scoped glossary retrieval

The glossary experiment reads reviewed aliases in a single collection. Each link names a
source URI, document revision and chunk index. Both arms call `knowledge.search` in hybrid
mode. An exact alias match adds a search for its canonical term under the same reader and
namespace. The glossary arm marks only the reviewed source chunk. When an ambiguous term
cannot fit all its supported alternatives, or a reviewed alternative cannot be verified,
the result requests clarification before returning evidence.

Use a disposable, authenticated deployment. The script uses the operator CLI in the same
checkout to mint expiring fixture credentials. The CLI needs the server's signing secret and
access to its ClickHouse. The experiment uses a local CPU embedder and makes no LLM calls.
The following Linux commands run from the repository root in a clean checkout, with the
listed loopback ports free. Keep the environment in the same shell.

```bash
uv sync --frozen --python 3.12 --extra local-embedder
export LOOM_CH_CONTAINER=ch-glossary LOOM_CH_HOST_PORT=18123 LOOM_CH_NATIVE_HOST_PORT=19000
export LOOM_CLICKHOUSE_IMAGE=clickhouse/clickhouse-server@sha256:7175c09031a599d17b43046abe3c79a70bd4263f77e4a8991286b4fc4886b1b0
bash dev/ci_start_clickhouse.sh
export LOOM_CH_HOST=127.0.0.1 LOOM_CH_PORT=18123 LOOM_CH_USER=loom LOOM_CH_PASSWORD=loomdev
export LOOM_AUTH_REQUIRED=true LOOM_JWT_SECRET="$(openssl rand -hex 32)"
export LOOM_EMBEDDING_MODEL=local:bge-small LOOM_EMBEDDING_DIM=384 LOOM_LLM_PROVIDER=fake
export LOOM_LOCAL_EMBEDDING_MODEL_DIR="$PWD/.venv/models" LOOM_BACKGROUND_WORKERS=off
export LOOM_INSTANCE_LABEL=iso:glossary LOOM_BUILD_COMMIT="$(git rev-parse HEAD)"
.venv/bin/python -m server.embedding.local_models fetch bge-small
.venv/bin/python -m uvicorn server.main:app --host 127.0.0.1 --port 7790 --loop asyncio &
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true; docker rm -f -v "$LOOM_CH_CONTAINER" >/dev/null' EXIT
until curl -fsS http://127.0.0.1:7790/v1/health/ready >/dev/null; do
  kill -0 "$server_pid" || exit 1
  sleep 2
done
.venv/bin/python -m bench.glossary_retrieval --base-url http://127.0.0.1:7790 \
    --repeats 6 --out /tmp/glossary_retrieval.jsonl
```

The first JSONL record contains the instrument, budgets, lifecycle checks and arm summaries.
Each following record contains one timed query, the expected and returned passages, and
any clarification. An empty response or clarification counts as an incomplete hit.
The scorer matches namespace, URI, revision, chunk index and text. It rejects a citation
outside the audience or an invalid glossary marker. The run creates a fresh org and
erases its two fixture namespaces on exit.

The checks also exercise a multi-chunk source, three meanings under a two-passage budget,
collection grant revocation and two independent erasure owners. The curator owns the
glossary and is the only writer to it. It removes _all_ links to a retiring URI and
can repeat that step if interrupted. If the source disappears first, retrieval rechecks the
authorized live evidence on every request; the curator still has to remove the stored
link. This protocol relies on the operator supplying the retired URI. It does not install
an automatic erasure callback or coordinate concurrent glossary editors.

See the [measured results](./results.md#scoped-glossary-retrieval-on-bge-small).

### Dashboard alias experiment

With the same server and CLI environment still running, execute these commands in order.
Each run creates and erases its own reporting namespace. Use fresh output paths.

```bash
.venv/bin/python -m bench.glossary_dashboard --base-url http://127.0.0.1:7790 \
    --out /tmp/glossary_dashboard.jsonl
.venv/bin/python -m bench.glossary_dashboard --base-url http://127.0.0.1:7790 \
    --curation-check --out /tmp/glossary_dashboard_curation.jsonl
```

The first command indexes the 22 titles and available alert conditions from the shipped
[dashboard](../../deploy/dashboards/code_plane.json) as separate chunks in one source.
It uses the tile IDs and alert names as aliases for those titles. All arms share the
same reader, source version, depth of two and 240-character context budget. The ablation
repeats the original question in the source-restricted search. It keeps every other
glossary step. Each question sees all six arm orders across six passes; pass `r` shuffles
questions with seed `1457 + r`, starting at zero.

The second command changes only the reviewed spellings of the two IDs `agents` and
`errors` and adds twelve questions. It compares the literal and qualified lists in
four blocks (literal, qualified, qualified, literal). Every request reads the active
list. The output header maps tile IDs to the exact source chunks and includes the query
labels. Subsequent rows preserve hit order, glossary markers, clarification, timed
operations and errors. To score first-passage accuracy, check whether the first tile is
in the question's gold set. To count misleading endorsements, count marked hits whose
tile is outside that set. The runner checks the observed scope, revision, chunk and text
before recording a tile ID.

For example, this recounts top-two success, first-passage relevance, and misleading
endorsements from an archive. Set the path to the follow-up to score the two policies.

```python
from collections import Counter, defaultdict
import json
from pathlib import Path

path = Path("/tmp/glossary_dashboard.jsonl")
header, *rows = map(json.loads, path.read_text().splitlines())
counts = defaultdict(Counter)
for row in rows:
    tally = counts[row["arm"]]
    tally["requests"] += 1
    if "error" in row:
        tally["errors"] += 1
        continue
    gold = set(header["queries"][row["question"]]["gold"])
    hits = row["hits"]
    tally["full"] += not row["clarification"] and gold <= {h["tile"] for h in hits}
    tally["first"] += bool(hits) and hits[0]["tile"] in gold
    tally["wrong_mark"] += sum(
        h["glossary_revision"] is not None and h["tile"] not in gold for h in hits
    )
for arm, tally in counts.items():
    print(arm, dict(tally))
```

## 1. Prepare a server with real providers

A bench on fake providers measures nothing
([why](./methodology.md#fake-providers-make-scores-meaningless)). The stock `.env` pins
fakes, so swap the provider block first:

```bash
# .env — the provider block the published results ran under
LOOM_EMBEDDING_MODEL=text-embedding-3-large
LOOM_EMBEDDING_DIM=3072
LOOM_LLM_PROVIDER=openai
LOOM_LLM_MODEL=gpt-4o-mini
OPENAI_API_KEY=sk-...
LOOM_REQUIRE_REAL_PROVIDERS=true   # a fake or key-less provider makes /v1/health "degraded"
```

Start it (`make server` runs `:7777` from source; `make dev` builds the compose stack) and
check what it resolved:

```bash
loom doctor                                  # llm_provider WARNs when the provider's key is missing
curl -s localhost:7777/v1/health | jq '{status, embedding_model, llm_model, llm_provider, build_commit}'
```

Run latency benches against an isolated server started from the branch under test, never
a shared one: its queue depth is part of what they measure. No harness records hardware.
For latency numbers, write down the host, the ClickHouse deployment (OSS single node or
Cloud) and `build_commit` yourself.

## 2. Mint a token that outlives the run

A token that expires mid-run turns later calls into errors, which show up as 429s on the
shared limiter rather than a clear failure. Long runs take hours, so mint with days of
lifetime and the bench traffic class:

```bash
export LOOM_BASE_URL=http://localhost:7777
export LOOM_API_KEY="$(loom mint-token --subject bench --org dev --namespaces '*' \
  --roles writer --traffic-class bench --ttl-days 3)"
```

`--traffic-class bench` puts requests in the bench rate bucket
(`LOOM_RATELIMIT_CLASS_FRACTIONS`, half the base cap by default). Erasing the run's
namespaces needs an org-admin role; with a writer token the harness logs the
`loom namespaces-gc` command, and the `namespace_gc` worker purges idle bench namespaces
anyway. Probe the token first:

```bash
curl -s -H "Authorization: Bearer $LOOM_API_KEY" -X POST "$LOOM_BASE_URL/v1/memory.search" \
  -d '{"org":"dev","namespace":"bench-probe","agent":"bench","query":"probe"}' | jq .abstain
```

Judged benches also need `OPENAI_API_KEY` in the bench process for the pinned reader and
judge. `OPENAI_BASE_URL` points them at a compatible gateway; `BENCH_READER_MODEL` /
`BENCH_JUDGE_MODEL` override them and mark the run non-comparable.

## 3. Run a target

### Offline (no server, no spend)

```bash
make test-unit                      # includes `pytest bench -q`: every harness's scoring core
make bench-code-intel-dry           # code_intel_qa scorer on a perfect synthetic retrieval
make bench-revision-dry             # pi_llm scorer, gate and artifact writer on two scripted readers
python bench/coding_agent_qa.py --dry
python bench/code_plane_ablation.py selftest
python bench/acceptance/code_agent.py --dry
```

These prove the scorers, not Loom. They exit non-zero when a self-check fails.

### Release and regression gates

| Command                                       | Runs                                                                 | Output                                                                                                                              | Exit 1 when                                                                                                                          |
| --------------------------------------------- | -------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `make bench-quality-gate`                     | `quality.py --top-k 10 --min-recall 0.80`                            | `/tmp/loom_quality_gate_<ts>.csv` and a `.meta.json` (instrument, recall, MRR, precision@10, rank@1)                                | recall@10 < `MIN_RECALL` (0.80), or no questions                                                                                     |
| `MIN_RECALL=0.85 make bench-quality-gate`     | the same, stricter                                                   | as above                                                                                                                            |                                                                                                                                      |
| `make bench-algorithm-gate`                   | `extraction_eval.py` then `graph_eval.py` on the regression fixtures | `/tmp/loom_extraction_gate_<ts>.csv`, `/tmp/loom_graph_gate_<ts>.csv`                                                               | a harness fails                                                                                                                      |
| `make bench-capture-precision`                | `capture_precision.py`, three repeats, real LLM provider             | `/tmp/loom_capture_precision_<ts>.csv` (one row per item per repeat, with the item's verdict in `item_passed`); the rates on stdout | a threshold or `must_pass` miss                                                                                                      |
| `capture_precision.py --compare BEFORE AFTER` | the paired item gate over two runs' CSVs, no server or provider      | one line per flipped item and per metric, then `paired: pass` or `paired: fail (...)`                                               | a stable regression the gate blocks, or an item the runs do not pair (in one run only, or with another case, expect or repeat count) |
| `make bench-quick`                            | `longmemeval.py --limit 30 --shuffle --answer-judge --concurrency 1` | `/tmp/bench_quick_<ts>.csv`; per-category recall@30 and judged accuracy on stdout                                                   | a harness fails                                                                                                                      |
| `make bench-quick LIMIT=100`                  | a tighter interval                                                   | as above                                                                                                                            |                                                                                                                                      |
| `bench/web_cpu_per_op.py`                     | each op's main-thread CPU, then a mix at 1, 2 and 4 processes        | a JSON report on stdout and in `--out`                                                                                              | a p99 over its budget, or an exponent under 0.95                                                                                     |

A direct `quality.py` run does not gate (`--min-recall` defaults to 0); the Makefile sets
the floor. A change judged by capture precision runs the bench before and after it and
compares the two CSVs with `--compare` ([capture precision](../../bench/README.md#capture-precision)).

`make bench-quick` reads the S split (`bench/datasets/longmemeval_s_cleaned.json`, about
47 sessions per item: 30 items ingest about 1,400 sessions, one extraction call each). The
oracle split is the cheap smoke run and is not comparable to S:

```bash
.venv/bin/python bench/longmemeval.py --dataset bench/datasets/longmemeval_oracle.json \
  --limit 30 --answer-judge --out /tmp/lme_oracle.csv
```

Run `make bench-quick` before changing the `LOOM_LLM_MODEL` or `LOOM_EMBEDDING_MODEL`
default, or making another LLM provider the default.

### Replaying a ranking-neutral change

A change that claims not to move ranking replays `memory.search` on main and on the
change over the served-status fixture, `bench/fixtures/served_status/`: a committed corpus
of active rows, run restatements, moved keys, orphaned duplicates, conflicted pairs, keys
superseded from a second session and proposals, with stale mirror rows among the
duplicates. Both builds run the `local` embedder, so no step calls a provider. Run the
procedure once with `LOOM_STORAGE_AUTHORITY=postgres` and once on the ClickHouse
authority. The servers keep `memory_conflict_resolver_enabled` off, its default.

`bench/served_status_fixture.py` keeps each copy's state in the file `--state` names.
`seed` needs `LOOM_CH_*` for the store the server writes to: no op writes a stale mirror,
so it inserts one. It exits 1, and erases the copy, when a status, the restamp, the
`memory.dedup_collapse` counts, a moved key's seated canonical or an orphan's drop is not
what the corpus expects.

```bash
SSF="env PYTHONPATH=$PWD .venv/bin/python bench/served_status_fixture.py"
RR="env PYTHONPATH=$PWD .venv/bin/python bench/retrieval_recall.py"
$SSF seed --org bench --state m1.json
$RR --dataset bench/fixtures/served_status/queries.json \
  --org bench --namespace "$(jq -r .namespace m1.json)" \
  --param reinforcement_weight=0 --param auto_touch=false --out m1-queries-default.csv
$SSF verify --state m1.json
```

1. On main, seed copies `m1` and `m2`.
2. Run `retrieval_recall.py` on each copy over `queries.json` and `replay_only.json`, with
   three parameter sets: the defaults, `--param include_duplicates=true`, and
   `--param include_superseded=true --param include_proposed=true`. Every run passes
   `--param reinforcement_weight=0 --param auto_touch=false`, so no search moves a later
   one. Then `verify` each copy: a status or dedup count that moved voids the run.
3. For each file and parameter set,
   `$SSF compare m1-X.csv m2-X.csv --write-stable stable-X.json` keeps the queries whose
   returned keys agree. Ties sort arbitrarily, so only those are held.
4. On the change's build, seed copy `p`, make the same runs and `verify` it.
5. The replay gate: `$SSF compare m1-X.csv p-X.csv --only-stable stable-X.json` exits 0
   for every file and parameter set.
6. The recall gate: `$SSF recall m1-queries-default.csv p-queries-default.csv` exits 1
   when recall, MRR or rank@1 falls, or when either run has an errored query.
   `replay_only.json` holds the queries with no served answer, so it is never scored.
7. Mode parity, for a change to either authority's branch of the search path or to the
   Postgres authority's publication, and for a release candidate: on the change's build,
   seed copy `ch` on a ClickHouse-authority server and copy `pg` on a Postgres-authority
   server, make the same runs, and check that each command exits 0 for every file and
   parameter set:

   ```bash
   $SSF compare ch-X.csv pg-X.csv --only-stable stable-X.json
   $SSF recall ch-queries-default.csv pg-queries-default.csv
   $SSF recall pg-queries-default.csv ch-queries-default.csv
   ```

   ClickHouse ranks under both authorities, so the lists are the same. Both servers run with
   `LOOM_BACKGROUND_WORKERS=off`; a 2 GiB ClickHouse then holds the fixture.

8. `$SSF erase --state` each copy.

### Stalling the providers

A change to a provider-bound path (a provider call's bound, the fallback after it, a
provider client, or a leg that calls a provider) checks the degraded-answer contract with
`bench/provider_stall.py` under each storage authority, and so does a release candidate. The
harness serves a stub LLM, embedder and rerank endpoint, and has each call stall or fail on
command. Through each one, the server must stop waiting on the call at its bound, name the
dropped leg in `degraded` and serve the list the same request serves with that leg answering
nothing; an op that cannot answer refuses with a 5xx whose `category` is `dependency` and
writes nothing. The stub times each stalled call until the server hangs up, so the wait it
checks is the call's, whatever else the request spends. No provider is paid.

Start the server with auth off on stores of its own, pointing at the stub's port:

```bash
export LOOM_AUTH_REQUIRED=false LOOM_BACKGROUND_WORKERS=off LOOM_ADAPTIVE_THRESHOLDS=false
export LOOM_MEMORY_ASK_RECENCY_WEIGHT=0
export LOOM_LLM_PROVIDER=local LOOM_LOCAL_LLM_BASE_URL=http://127.0.0.1:17998/v1
export LOOM_LLM_MODEL=stub
export LOOM_EMBEDDING_PROVIDER=compatible LOOM_EMBEDDING_BASE_URL=http://127.0.0.1:17998/v1
export LOOM_EMBEDDING_MODEL=stub-trigram LOOM_EMBEDDING_DIM=1024 LOOM_EMBEDDING_API_KEY=stub
export LOOM_RERANK_ENDPOINTS_JSON='{"stub": "http://127.0.0.1:17998/rerank"}'
export LOOM_BUILD_COMMIT=$(git rev-parse --short HEAD)
```

```bash
PS="env PYTHONPATH=$PWD .venv/bin/python bench/provider_stall.py"
$PS run --base-url http://127.0.0.1:7790 --port 17998 --out stall-ch.json
# the same against a server with LOOM_STORAGE_AUTHORITY=postgres
$PS run --base-url http://127.0.0.1:7790 --port 17998 --out stall-pg.json
$PS compare stall-ch.json stall-pg.json
```

`run` writes its corpus into a fresh org and exits 1 when a row does not hold. A request the
store refuses (503 `BACKEND_UNAVAILABLE`) is resent, at most twice. `run` refuses a server
whose `/v1/health` reports the fake embedder, an LLM provider other than `local`, adaptive
thresholds on or no `build_commit`, and names the setting to fix. Gates calibrated on the
stub's vectors mark distinct corpus facts as duplicates, and a calibration probe is an embed
that a row could stall. `run` also refuses a `--stall-s` (30 s) that does not pass every
selected row's bound plus `--slack-s` (1 s, what a wait may pass its bound by): the stub
would fail the call before the server's bound ran out. `compare` refuses two runs of one
authority or of two builds, and exits 1 when the two authorities served a different list for
any request. The ask's recency rerank is off: it ranks rows by the second each was written,
which differs from run to run. The bounds are the catalog defaults:

| Call                                        | Bound             | Op          | The answer                                                              |
| ------------------------------------------- | ----------------- | ----------- | ----------------------------------------------------------------------- |
| HyDE, stalled                               | 6 s               | search      | `memory.search: hyde_dropped`; the list of `hyde=false`                 |
| Query triples, `search_mode=graph`, stalled | 3 s               | search, ask | `llm: query_entities_dropped`; the list with no triples                 |
| Verb synonyms, stalled                      | 3 s               | search      | `llm: verb_synonyms_dropped`; the list with the verb alone              |
| Intent call on a count question, stalled    | 6 s               | search      | `llm: derived_intent_dropped`; the list with no aggregate               |
| Judge, `recipe=quality`, stalled            | 6 s               | search      | `llm: judge_skipped`; the list when the judge says answered             |
| Every LLM call, `recipe=quality`, stalled   | 6 s               | search      | HyDE spends the wait, the budget refuses the judge: `hyde_dropped`      |
| Side embeds of a set question, stalled      | 2.5 s a try, two  | search, ask | `embedder: sub_query_dropped`; the list when the phrases find nothing   |
| Named rerank, stalled                       | 8 s               | search      | `rerank: input_order_kept`; the list of a reranker that keeps the order |
| Query embed, stalled                        | 2.5 s a try, two  | search, ask | 503 `EMBED_TIMEOUT`                                                     |
| Knowledge read's query embed, stalled       | 2.5 s a try, two  | ask         | `memory.ask: knowledge_dropped`; the list when the read finds nothing   |
| Synthesis, failing                          | four tries        | ask         | 5xx of category `dependency`                                            |
| Embedder, failing or stalled                | 20 s a try, three | set         | 5xx of category `dependency`, and no row                                |

The every-LLM-call row fails when any call other than HyDE's is stalled too: the waits would
add up past the budget. Under `memory.ask`, the knowledge read embeds the question too, each
try held to the search's bound. Sent with its `observation_date`, a question with a date
word ("yesterday") is embedded by the memory search with the date resolved, so only the
knowledge read waits on the stalled call (`ask_knowledge_embed`). The synthesis
call has no bound below the LLM client's request timeout, so the harness fails it at once
instead of stalling it. The judge runs only while the search's wall budget affords its
round: on a host slow enough to spend that budget, its row reports the call as never
reached.

### Sweeps and A/B

```bash
make bench-matrix                               # search_mode × rerank × pool_unmatched on LongMemEval
BENCH_N=3 make bench-matrix                     # smoke: 3 items per config
.venv/bin/python bench/longmemeval.py --limit 100 --answer-judge --repeats 3 --gate \
  --answerer loom-ask --ask-arms '<JSON list of memory.ask overrides>'   # paired arms, one ingest
.venv/bin/python bench/locomo_qa.py --dataset bench/datasets/locomo10.json \
  --out bench/locomo_qa.csv                     # all 10 conversations; real provider calls
.venv/bin/python bench/judge_calibration.py --dataset bench/datasets/locomo10.json \
  --n 100 --judge-model gpt-4.1 --out bench/judge_calibration.json
```

`make bench-matrix` writes `bench/MATRIX_RESULTS.md` and per-config CSVs under
`bench/matrix_runs/`. Neither is gitignored; keep them out of a commit. Pass the
calibration JSON to any gated bench with `--judge-calibration`.

A paired comparison checks [run health](./methodology.md#run-health) first and prints it
with or without `--gate`: the excluded count, or `withheld` and no accuracy when an arm
has an item with no result or more broken runs than `--gate-failure-limit` allows.
`--gate` adds the statistical verdict block.

### Document search

`knowledge_retrieval.py` scores `knowledge.search` on the committed fixture
(`bench/fixtures/knowledge_retrieval/`). To compare two arms, ingest once into a namespace
you name, search it once per arm and pass, and compare the reports:

```bash
.venv/bin/python bench/knowledge_retrieval.py --org dev \
  --namespace knowledge-retrieval-eval --phase ingest
.venv/bin/python bench/knowledge_retrieval.py --org dev \
  --namespace knowledge-retrieval-eval --phase search --out /tmp/kr_baseline.json
.venv/bin/python bench/knowledge_retrieval.py --org dev \
  --namespace knowledge-retrieval-eval --phase search \
  --param rerank=builtin:openai --out /tmp/kr_rerank_1.json
.venv/bin/python bench/knowledge_retrieval.py \
  --compare /tmp/kr_baseline.json /tmp/kr_rerank_1.json
```

An arm that names no reranker sends `rerank: "none"`, whatever the deployment default, and
an arm whose answers contradict what it sent fails. A reranked search calls the server's
`llm_model` once. The named namespace is kept: the ingest prints the `loom namespaces-gc`
command that erases it.

`--compare` reads reports and asks no server. The first report is the baseline and each
other one a pass of the treatment. It prints every report's metrics, overall and by query
kind, and with a treatment the mean of the treatments minus the baseline per query, with
its paired bootstrap interval over the fixture's clusters
([the bootstrap](./methodology.md#paired-clustered-bootstrap)). One report prints its
metrics and no interval. Reports that differ in corpus, query set, chunk count or embedder
are refused. The committed reports and their comparison are in
[results](./results.md#document-search-with-and-without-a-model-reranker).

### Corrections and time

`make bench-revision` runs four harnesses on one generated corpus: the episodes of
`pi_llm.py`, in which a team owns a coined project and the project's module is updated
`depth` times. Committed code rebuilds the corpus, so it needs no download. The legs run
in one shell: a leg that exits non-zero does not stop the next. The target's last line
prints each leg's exit code, and the target exits non-zero if any of them is not 0.

```bash
make bench-revision-dry          # offline: the flags, the scorer, the gate and the JSONL writer
make bench-revision EPISODES=5   # a short run that shows what ran, before the full one
make bench-revision              # 100 episodes at depths 1, 2, 5 and 10, three asks per question
```

| Variable   | Default                        | Sets                                                       |
| ---------- | ------------------------------ | ---------------------------------------------------------- |
| `EPISODES` | `100`                          | episodes per depth in `pi_llm.py`; cases in the other legs |
| `DEPTHS`   | `1,2,5,10`                     | updates per episode in `pi_llm.py`                         |
| `REPEATS`  | `3`                            | asks per question; runs of `forget_switch_eval.py`         |
| `ORG`      | `dev`                          | the org the bench namespaces are minted in                 |
| `OUT`      | `/tmp/loom_revision_<unix ts>` | the directory the artifacts land in                        |

| Leg                                                                                                     | Needs                                                                                                                | Writes                                                                                                                                                                                                                                                       |
| ------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `python -m bench.models_used`                                                                           | the server's `.env` at the repository root                                                                           | `models.json`: every model the server runs with                                                                                                                                                                                                              |
| `pi_llm.py` with the four `--kinds`, `--gate` and `--gate-min-delta -4`                                 | `LOOM_BASE_URL`, an org-admin `LOOM_API_KEY` (the erasure), and the server's embedder, extraction LLM and ask models | `pi_llm.jsonl`: a header (flags, instrument, the gates, `arms`, `settle`, the `entity_followed` shares, `treatment`), then one line per namespace, arm and question with every repeat's answer and label, the store it was asked on and the episode's writes |
| `supersession_audit.audit`, which `pi_llm.py --audit-out` calls on its namespaces before it erases them | the server's `.env` (it reads ClickHouse) and `OPENAI_API_KEY` for its judge                                         | `supersession_audit.json`                                                                                                                                                                                                                                    |
| `fama_forgetting.py --episodes`                                                                         | `LOOM_BASE_URL` and `LOOM_API_KEY`; no LLM                                                                           | `fama_forgetting.csv`                                                                                                                                                                                                                                        |
| `forget_switch_eval.py --corpus-episodes`                                                               | the server's `.env`: the extraction LLM and a ClickHouse connection                                                  | `forget_switch_eval.json`: one result per case and run, with the extraction's `tokens_in` and `tokens_out`                                                                                                                                                   |

At the defaults `pi_llm.py` writes 400 namespaces with 2,200 `memory.set_from_messages`
calls and sends 8,400 `memory.ask` calls, each question once in each of two arms, and at
least 2,000 `memory.statuses` reads: two in each round of a namespace and one poll, plus
one poll per 5 s a namespace stays unsettled. `forget_switch_eval.py` makes 435 extraction
calls, and the audit one judge call per rewritten version of a key (1,400 when every
update rewrites one key). The audit runs after the last depth's settled round, on
namespaces the run erases when it ends, so `pi_llm.py --audit-out` checks `OPENAI_API_KEY`
and the ClickHouse connection before its first write and exits 2 without either.

`pi_llm.py` asks each episode's questions twice on one ingest, in two arms. The conflict
resolver judges a write after the write is answered, and a row it has not judged is still
served. An ask sent right after the last write therefore reads a store the resolver may
not have reached. Reading one's own write at once is a real case, so it stays measured as
the `at_once` arm, beside a `settled` arm asked after the store was polled. Each depth
runs in three phases:

| Phase | Does                                                                                                                                                                                           |
| ----- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1     | per episode, in one slot: `namespace.register`, the writes, then the `at_once` round of questions                                                                                              |
| 2     | settle: one `memory.statuses` read per namespace, over the ids its update writes returned, repeated every 5 s until the namespace is settled or 600 s have passed since the depth's last write |
| 3     | per episode, in one slot: the `settled` round of the same questions                                                                                                                            |

A namespace is settled when every row an update write returned, except the rows of the
newest update, has the status `superseded` or `deleted`. The newest update's rows are
counted by status and not required to be `active`. The harness reads `memory.statuses`, a
viewer read by id in the run's own namespaces that is marked experimental; it waits for
the store, changes nothing in it and resolves no conflict. A waiting episode holds no
slot, so the two rounds of a depth are apart by its settle time and not by a queue.

A round reads the statuses just before and just after its asks, and each of its lines
keeps what the read before it said:

| Field     | Holds                                                                                                                                                                                                                                                                                                              |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `arm`     | `at_once` or `settled`                                                                                                                                                                                                                                                                                             |
| `settled` | whether that read found the namespace settled. Never set from a timer; null when the read got no answer or the writes returned no id                                                                                                                                                                               |
| `store`   | `earlier` and `newest`: the earlier update rows and the newest update's rows, counted by status, with `absent` for an id the reply left out; `wrong_retirements`: the `superseded` rows retired behind a row that is no later update of the episode; `reads_agree`: whether the read after the round said the same |

That recorded state is the run's proof that supersession was in effect when a question was
asked: the reply's own supersession counts are not. A namespace not settled at the timeout
is asked anyway: its lines carry `settled: false` with the state read, and the table
reports the arm over all its rows and over its settled rows. A status read with no answer
is read again and never reads as settled. An episode at depth 1 has no earlier update, so
it is settled at its first read.

Inside a round the order of the questions alternates by episode, the same in both rounds:
the two-fact question goes before its one-fact twin on odd episodes, and the as-of pair
before the pair asked today on episodes 2, 3, 6, 7 and so on. A fixed order would ask each
kind on a store of its own age, and a pair's delta would hold that wait beside the second
fact.

`pi_llm.py` runs `--concurrency` episodes at once (4 by default), and an episode sends
one request at a time: its `namespace.register`, then its writes, then its asks. A poll
takes a slot too, so the run has no more requests in flight than that limit, registration
included. An episode whose
registration is not confirmed sends no write, because the server registers a namespace on
its first write with its own defaults and not the settings the run registers. Each of its
questions is a broken run of both arms: the question's lines in `pi_llm.jsonl` carry
`"error": {"status": 0, "code": "namespace_not_registered"}`, each arm's gate counts it
under that code, and the namespace is still erased when the run ends.

`pi_llm.py` sends its requests under the
[HTTP policy](./methodology.md#http-policy) of `bench/_http.py`:

| Call                                                                        | A 5xx                                                              |
| --------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| `memory.set_from_messages`                                                  | is the answer: the write is sent once                              |
| `namespace.register`, `memory.ask`, `memory.statuses` and `erasure.request` | is resent after 0.5, 1 and 2 s, until four requests have been sent |

The write is not idempotent: each call runs extraction and writes versions, and a 5xx may
follow the write, so a second request could store an episode's session twice. A 429 on any
call waits out `Retry-After`. No other refusal is resent. A transport error is not resent
either: the shared helper propagates it, and a write that timed out may have landed. The
harness sends no session-protection header: a write the server refuses with
`SESSION_PROTECTION_REQUIRED` is not sent again, and its episode is a broken run under
that code.

A refused write ends its episode, and each of the episode's questions is a broken run. A
refused ask is a failed repeat, and a question with no answered repeat is a broken run.
The `error` of the row or the repeat names the refusal:

| Refusal                   | `error`                                                                                          |
| ------------------------- | ------------------------------------------------------------------------------------------------ |
| a response with a detail  | `{"status": 503, "code": "OVERLOADED", "retryable": true}`, read from the response's JSON detail |
| a response with no detail | `{"status": 502, "code": "", "retryable": null}`                                                 |
| a transport error         | `{"status": 0, "code": "NETWORK"}`                                                               |

The gate counts a broken run under its `code`, or under `request_error` when the answer
carried none.

`pi_llm.py` asks four kinds of question on one ingest: the project's module today
(`current`); the module of "the project owned by team …" (`current_2hop`), which never
names the project and so needs the ownership fact and the latest update; and both again
as of the day of a middle update (`asof`, `asof_2hop`, sent with `as_of`). The two
questions of a pair share one sentence and differ only in the subject:

| Kind           | Question                                                                                                         |
| -------------- | ---------------------------------------------------------------------------------------------------------------- |
| `current`      | What is the current module of `<entity>`? Give the current module only.                                          |
| `current_2hop` | What is the current module of the project owned by team `<owner>`? Give the current module only.                 |
| `asof`         | What was the module of `<entity>` on `<day>`? Give the module assigned on `<day>` only.                          |
| `asof_2hop`    | What was the module of the project owned by team `<owner>` on `<day>`? Give the module assigned on `<day>` only. |

An answer is scored by token match, and an item keeps the majority of its repeats'
labels, so an abstention is wrong. In each arm the gate pairs each one-fact question with
the two-fact question of the same episode, depth and time and resamples whole episodes
([the verdict](./methodology.md#the-verdict)). A question whose requests failed, or whose
episode's namespace was not registered, is a broken run of its side and leaves the pair.
A gate reads `withheld`, with no accuracy or delta, when a planned question has no row
or a side's share of broken runs is above `--gate-failure-limit`. Otherwise it reads
`pass` when the lower bound of two-fact minus one-fact accuracy is above -4 points, `fail`
when the upper bound is below it, and `unresolved` when the interval straddles it; an
unresolved run needs more episodes, not more repeats.

Under `--gate` the run makes three comparisons, and one of them gates:

| Comparison                                       | Role        | Printed and recorded as                                                                                                   |
| ------------------------------------------------ | ----------- | ------------------------------------------------------------------------------------------------------------------------- |
| two-fact minus one-fact, `settled` arm, all rows | gating      | the verdict the exit code follows; `gate` in the header                                                                   |
| two-fact minus one-fact, `at_once` arm           | descriptive | its verdict block with the arm's stale rate and the store its rows read; `gate_at_once`; sets no exit code                |
| `settled` minus `at_once`, the same questions    | descriptive | the delta and its interval over every question of the run, resampling whole episodes; `settled_minus_at_once`; no verdict |

The gating arm is fixed in the harness: the run prints it before its first write and
records it as `gating_arm`. The header's `arms` holds, per arm, its answered `rows`, its
`stale_rate_pct`, the rows asked on a settled store (`settled_rows`, `settled_pct`) and
the statuses its namespaces read before their round. `settle` holds `poll_s` and
`timeout_s`, per depth the `namespaces` polled, the rounds of `polls`, the `seconds` from
the depth's last write to the end of its polls and the namespaces `timed_out`, and the
run's `wrong_retirements`.

The exit code of `pi_llm.py` follows the settled arm's gate, so a caller reads the gating
comparison from it:

| Exit | The run                                                                                                              |
| ---- | -------------------------------------------------------------------------------------------------------------------- |
| 0    | that gate reads `pass`, or the run makes no comparison: no `--gate`, or `--kinds` that pair no question              |
| 1    | that gate reads `fail`, or every episode errored                                                                     |
| 2    | sent no write: no token, an unhealthy server, or `--audit-out` without `OPENAI_API_KEY` or the ClickHouse connection |
| 3    | that gate reads `unresolved` or `withheld`: the run could not say                                                    |

A run that exits 1 or 3 for its gate names the verdict on stderr. `--dry` exits 1 when its
self-check fails, and by the table otherwise. In `make bench-revision` a gate that did not
pass is a leg that did not pass: the last line reads `pi_llm=1` or `pi_llm=3` and the
target exits non-zero.

Each repeat keeps fields of the reply as the server gives them. A 0 in either
supersession count is no evidence that the filter ran, or that it did not; the line's
`store` says which rows were retired when the question was asked:

| Field                                                           | Shows                                                                                                                                                                                                                                                          |
| --------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `entity_followed`                                               | non-empty: the ask followed a bridge entity into one more retrieval                                                                                                                                                                                            |
| `superseded_dropped`                                            | the rows taken out of the pool the synthesis reads: superseded rows the retrieval returned, and the earlier row of two active rows that state one attribute twice. A default search returns no superseded row, so 0 does not show whether a row was superseded |
| `stale_sentences_masked`                                        | above 0: a chunk or summary restated a superseded row and the sentence was masked. 0 does not show that nothing was superseded                                                                                                                                 |
| `decomposed_parts`                                              | the sub-questions retrieved on their own: 0 unless the request asks for decomposition, and the harness does not                                                                                                                                                |
| `depth`, `deep_fired`, `deep_reason`, `deep_keys`, `deep_chars` | whether the raw source turns behind the selected facts were read (`depth` is `raw`), why, of which keys and how many characters of them                                                                                                                        |
| `pool_facts`, `pool_chunks`, `prompt_blocks`                    | the rows the synthesis saw, and the estimated tokens of each block of its prompt                                                                                                                                                                               |
| `when_evidence_turns`                                           | above 0: a second synthesis read that many dated raw turns                                                                                                                                                                                                     |

A question's line also carries `writes`, the answered writes of its episode, the same on
each of the episode's lines in both arms: the `memory_key`, `version` and `memory_id` of each fact a
write stored, and the reply's `llm_cache_hits`, `llm_cache_misses`, `tokens_in` and
`tokens_out`. A hit is an extraction completion the server replayed from its exact-prompt
cache, and a miss one the model made. An as-of question needs a middle update, so depth 1
has none, and an episode with no question at its depth writes nothing.

The header's `treatment` records what the run measured, from the replies and the health
endpoint alone:

| Key                | Holds                                                                                                                                                                                                                                                                                      |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `rows`             | the questions `planned` and `answered`, and the `broken` ones counted by receipt; a question counts once in each arm                                                                                                                                                                       |
| `asks`             | per arm and kind, the answered `asks` and the share, in percent, with a non-empty `entity_followed`, with `depth` `raw` and with `when_evidence_turns` above 0. A share is over the asks whose reply carried its field, and null when none did                                             |
| `extraction_cache` | the answered `writes`, the `hits` and `misses` of their extraction completions, and `replayed_pct`, the share that were hits. A count is over the writes whose reply carried it, and null when none did; `replayed_pct` is null when a count is, or when the server reported no completion |
| `server_drops`     | the `events` block of `GET /v1/health?include=events`, read when the run ends: the telemetry rows the answering process dropped. A request whose ledger row was dropped was served, and no other record tells the two apart                                                                |

The counters are the totals of the process that answered, since it started. On a server
with one process they bound the run's drops from above; with several web workers or
replicas they are the answering process's alone and bound nothing. A server that does not
answer that read leaves `server_drops` null and a warning on stderr; the verdict and the
exit code do not change.

The run's namespaces are registered as bench, and the server caches extraction completions
for that traffic class. An episode's first sessions hold the same text at every depth, so
the server can replay their extraction at a deeper depth. A replay stays inside one
episode, the unit the gate resamples, so the default leaves the cache to that policy.
`--no-llm-cache` sends `llm_cache: false` on every write: each extraction is then a model
call, the server counts neither a hit nor a miss, and `replayed_pct` is null.

A non-empty `entity_followed` means the ask followed a bridge entity into one more
retrieval. `memory.ask` does that only for a question it reads as a chain: a wh-word
followed by at least two of the link words `of`, `for`, `by`, `from`, `whose`, `whom`,
`where`, `which`, `that` and `with`. The question a pair shares holds one (`of`), the
two-fact subject adds the second (`by`) and the instruction after it holds none. An empty
`entity_followed` on a two-fact question means the hop did not run: a correct answer
there does not show that the hop works. The harness sends no field that forces the hop,
so the wording decides, as for any caller. The ask path does not read every two-fact
phrasing as a chain: "What module is the project owned by team X currently assigned to?"
has one link word and gets no second hop.

The table `pi_llm.py` prints per depth, arm and kind has two denominators. An arm's lines
print as its round of the depth finishes. `answered` reads
`17/20` when 17 of a kind's 20 planned questions got an answer. `accuracy` and the other
rates are over the answered questions, so they do not fall when requests fail;
`acc_planned` is the accuracy over the planned ones, where a question with no answer is
wrong. Compare runs on `acc_planned` when their `answered` counts differ. `settled` reads
`18/20` when a read found the namespace settled before 18 of the 20 answered questions
were asked, and `acc_settled` is the accuracy over those: it prints `-` when there is
none.

The table reports the second hop in three columns, counted over answered asks, so a
question's repeats count apart:

| Column       | Reads                                                        |
| ------------ | ------------------------------------------------------------ |
| `hop_share`  | the share of asks with a non-empty `entity_followed`         |
| `acc_hop`    | the share of those asks whose answer holds the gold value    |
| `acc_no_hop` | the same share over the asks with an empty `entity_followed` |

`acc_hop` and `acc_no_hop` print `-` when every ask of the kind is on one side, as in a
run of one-fact kinds, whose `hop_share` is 0. The header of `pi_llm.jsonl` records each
depth, arm and kind's `asks` and its share as `hop_share_pct`, in percent, under
`entity_followed`, beside a `note` that names the phrasing the ask path reads. The
scripted readers of `--dry` name no `entity_followed`, so every `hop_share` of a dry run
is 0. A dry run asks both rounds on a scripted store whose earlier rows read `superseded`
at the first poll, so every line of it carries `settled: true`.

The audit pairs versions of one key, across sessions: a value retired behind another key
is not a pair. A stored row is one session's row of a key, and a change of its status
(flagged, retired, returned to active) writes a version with the same text. A version
with the text of the previous version of its own stored row is a re-version: nothing
replaced anything. A session that writes its own row again with the text it already
holds, after another session wrote the key, is also a re-version (`superseded>active`
when its row had been retired) and is not rated as a return to the earlier value. A
re-version is found against its own row, not its neighbour, because a row retired by a
later session's write gets its retired version after that write. The record counts
re-versions under `reversions`, by status move (`active>conflicted`, or `none` when the
status did not change); they are never sent to the judge, are neither side of a rated
pair and are in neither rate. `rated_pairs` counts the pairs of the
other versions, in order: those between two stored rows and a row's own versions when
the text changed. `--sample` draws from the rated pairs, `sampled` counts the ones
drawn, and `false_supersession_rate` and `omission_rate` are over the ones of them that
got a label; every re-version is counted. A pair of two stored rows with the same text
is labelled `restates` without a judge call. Both rates are null when no pair was
labelled, as in a namespace whose keys were each written once.

### Code index

The code benches need a server that indexes the fixture's repository (ClickHouse/ClickHouse
for the default fixture) and a real embedder. Org and namespace come from
`LOOM_CODE_ORG` / `LOOM_CODE_NAMESPACE` or `--org` / `--namespace`.

```bash
export LOOM_CODE_ORG=dev LOOM_CODE_NAMESPACE=<code namespace>
make bench-code-intel        # floors: symbol exact 0.95, callers F1 0.85, recall@5 0.75,
                             # abstain precision and recall 0.8, mean tokens 4000
make bench-code-legs         # lexical / lexical+expand / vector arms, each paired, with --track-misses
.venv/bin/python bench/code_intel_qa.py --dataset bench/fixtures/code_intel_qa_multilang.jsonl --verbose
```

Each floor has a variable (`MIN_SYMBOL_EXACT`, `MIN_CALLERS_F1`, `MIN_RECALL5`,
`MIN_ABSTAIN_PRECISION`, `MIN_ABSTAIN_RECALL`, `MAX_MEAN_TOKENS`). `--dump <file>` appends
one JSON line per (question, arm) so a paired run can be re-read without re-asking. On a
fresh index, run once without floors and correct stale gold
([ground truth](./methodology.md#ground-truth)).

```bash
.venv/bin/python bench/code_ask_cache_threshold/measure.py --env-file .env \
  --out bench/code_ask_cache_threshold/summary.json          # a few cents of embeddings
.venv/bin/python bench/code_shunt_tokens.py --base-url "$LOOM_BASE_URL" --token "$LOOM_API_KEY" \
  --git-dir <bare mirror> --prs 30 [--outline]
```

Benches that read ClickHouse directly (`code_grep_handler.py`, `code_grep_replay.py`,
`code_search_stage_latency.py` live mode, `code_plane_ablation.py`'s reader) load an env
file only when `--env-file` or `LOOM_ENV_FILE` names one, so a bare run never picks up a
deployment's `.env` credentials. `code_plane_ablation.py` has `mine`, `run` (`--driver dry`
spends nothing), `score` and `selftest` subcommands.

### Consumer replays

```bash
make bench-clickgap-replay REPLAY_DATA=/path/prs.jsonl     # floors MIN_PACK_HIT, MIN_SYMBOL_COVERAGE, MAX_MEAN_TOKENS
make bench-clickgap-golden GOLDEN_DIR=/path/tests/golden LOOM_API_KEY_FILE=/path/token \
  [GOLDEN_OUT=out.jsonl GOLDEN_MD=out.md]
```

Both need that consumer's data, which is not in this repository.

### Load and latency

```bash
make bench OP=memory.set C=10 D=30                    # scripts/ops/benchmark.py: p50/p95/p99, RPS, error codes
make bench OP=memory.search C=5 D=60                  # point --namespace at one a memory.set run filled
.venv/bin/python scripts/ops/benchmark.py --op memory.set --json > result.json
.venv/bin/python bench/search_latency.py --namespaces ns1,ns2 --queries queries.txt --warm 1
.venv/bin/python bench/locomo.py --base-url "$LOOM_BASE_URL" --corpus-sizes 1000,10000 \
  --concurrency 8 --search-queries 100 --out /tmp/locomo_latency.csv
```

`memory.set` and `knowledge.add` load runs write into a fresh `bench-…` namespace and leave
the rows. `scripts/ops/benchmark.py` records the base URL, build commit, schema version
and assigned traffic class; exit 0 means at least one call succeeded.

### Web CPU a call

A web process's main thread runs its event loop, so the CPU one call takes there sets how
many processes a deployment needs and how long that call holds the loop from the others.
`bench/web_cpu_per_op.py` is the release check of that CPU, a step of [cutting the
release](../development/release-process.md#cutting-the-release): run it on the release's
build, once on ClickHouse alone and once under the Postgres authority. It starts this
checkout's web tier itself (`scripts/serve.sh` with background workers off, on `--port`) and
one process that runs the background workers on the next port, each labelled
`bench:web-cpu:<port>`, against the stores the environment names, so export the server's
environment first, with the fake providers. A single Postgres of your own has no synchronous
standby, so the second run sets `LOOM_PG_DURABILITY=local`:

```bash
export LOOM_EMBEDDING_MODEL=fake-ngram-3072 LOOM_EMBEDDING_DIM=3072 LOOM_LLM_PROVIDER=fake
PYTHONPATH=$PWD .venv/bin/python bench/web_cpu_per_op.py --out /tmp/web_cpu.json
LOOM_STORAGE_AUTHORITY=postgres LOOM_PG_DSN=postgresql://... LOOM_PG_DURABILITY=local \
  PYTHONPATH=$PWD .venv/bin/python bench/web_cpu_per_op.py --out /tmp/web_cpu_pg.json
```

Before the first stage it refuses a port where something already listens, and it waits until
each web process has answered `/v1/health` as ready. At one web process it sends 300 calls
(`--calls`) of each op one at a time. A call's main-thread CPU is the time the process's
main thread ran from that call's send to the next one's
(`/proc/<pid>/task/<pid>/schedstat`), less the thread's idle rate; the last call's window
closes a second after its answer. The p99 of each op must stay inside its budget:

| Call                            | Main-thread CPU p99 |
| ------------------------------- | ------------------- |
| `memory.search`                 | 50 ms               |
| `memory.get` of a stored key    | 12 ms               |
| `memory.set` of a new key       | 60 ms               |
| `memory.set` that revises a key | 60 ms               |

Then it sends a mix at 1, 2 and 4 web processes: get 0.4, search 0.4 and set 0.2, 0.6 of the
sets on a new key, dealt from shuffled decks of 25 in those exact shares. Each count sends
whole decks, open loop at 9 requests a second a process (`--rate`), which holds a process
about a third busy, for about 30 seconds (`--seconds`; 11 decks a process at the defaults),
so its ops hold the exact shares and its CPU a request does not move with which ones came
up. It reads the web processes' CPU a request (utime+stime from `/proc/<pid>/stat`, less
their idle rate). A count's capacity is its processes over its CPU a request, and the CPU
exponent, the least-squares slope of ln(capacity) over ln(processes), must be at least 0.95:
processes that add to each other's CPU a request, contending for something they share, pull
it below 1. The exponent reads CPU, not answers a second, so neither the stores' latency nor
the run's length moves it. A wait that uses no CPU, such as one on a lock the processes
share, does not move it either, and the check does not judge such a wait. It shows in the
mix's latency p50 and p99 at each count, which the report holds unjudged: they also move
with the stores' latency at four times the rate and with the host's load.

It exits 1 when a p99 passes its budget or the CPU exponent is below 0.95, and 2 when a
server did not start or a measured call was not answered 200, since a rate-limited or failed
call makes the run no verdict. Arguments that would measure nothing, or round to no whole
deck a process, are refused with 2. The verdict reads the figures before the JSON report
rounds them to four places, as the failure lines print them. The report also holds the
storage authority, embedder and LLM provider the servers name on `/v1/health`, CPU a call
over all the web processes, each op's latency, answers a second at each count, the build
commit and the host's 1-minute load at the end of each measure. Set aside a measure whose
load reached the host's cores: it measures the host. The run writes into fresh
`cpu-<run>-<n>` namespaces of `--org` and leaves the rows, so point it at stores of your
own. With `LOOM_AUTH_REQUIRED=true`, `--token` (default `LOOM_API_KEY`) must be a writer on
`--org`'s namespaces, minted without `--traffic-class bench`: the bench class's half-size
rate buckets refuse the mix sooner.

### Source worker copy capacity

The `MCP source worker copy capacity` workflow
(`.github/workflows/mcp-source-worker-capacity.yml`) measures how many owner-only worker
copies one Loom process keeps served, the bound the [stored copies
section](../architecture/mcp-source-worker-boundary.md#stored-copies-and-refresh)
describes. It runs only when dispatched, on one GitHub-hosted runner, and calls no model,
provider or external service. It starts ClickHouse and Postgres, Loom from the checkout
with `LOOM_KNOWLEDGE_SOURCE_WORKER_COPIES_ENABLED` on and its own sync worker off, and
`bench/source_worker_copies_fixture.py`: the bundled source worker's read and enrollment
service behind an mTLS listener, an in-memory credential store in place of the KV
backend, and two owned MCP SDK upstreams, one read with `resources/read` and one through a
mapped tool. `bench/source_worker_copies.py` then sets up the sources through the
operations a person would call (collection, grant, profile approval, account enrollment,
preview and registration), with a test client that declares session protection, and runs a
fixed number of sync passes in its own process.

The `orgs` input (1 to 16, default 1) spreads the run over that many orgs, all served by the
one worker: each of its two profiles permits every org, and the routes file provisions both
profiles for each org, so the worker's `concurrent_per_org` limits each org's reads apart
from the others'. The driver sets up each org as its own administrator would, with
`collections` collections and an owner for each, and source `i` lives in org `i % orgs`.
Within its org a source takes the collection, mode and profile that source `i // orgs` of a
one-org run would. The driver's check of the copy and turn concurrencies against
`concurrent_per_org` holds for each org, since their product bounds a pass's requests over
all the orgs together.

The `registered` input adds that many registrations beyond `sources`, so a run can hold more
registered sources than it copies. Each is the row `knowledge.source.worker_register`
writes, built with the same encoder and written with the same store call after the same
selection check, without the preview proof and the operation's other checks (the driver's
own quota check stands in for the quota one), so thousands fit a run's setup time. Extra
registration `j` lives in org `j % orgs` and collection `(j // orgs) % collections`, under
that collection's owner, and copies the worker, profile, account and generations of the
source registered there first, so it needs at least one source for each collection of each
org. Each is a `live` registration: active and counted against its collection's source
quotas, but one the sync keeps no copy of, so a pass reads it in its source scan and drops
it before any lease, state read or worker request. A person can register a live source
through the same operations; no operation pauses a worker registration. The `sources`
registrations go through the full setup and are the eligible ones. The driver refuses a run
that would put a collection past the lesser of
`LOOM_KNOWLEDGE_CONNECTED_SOURCES_MAX_PER_NAMESPACE` and
`LOOM_KNOWLEDGE_CONNECTED_SOURCES_MAX_PER_PERSON` (2,000 in the workflow), so a large
`registered` needs enough `collections` and `orgs` together.

Dispatch it from the Actions tab, or with
`gh workflow run mcp-source-worker-capacity.yml -f sources=200 -f resources=20`. The
inputs set the number of sources, resources per source, orgs, collections in each org and
passes, the time between passes, `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS`,
`LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS`,
`LOOM_KNOWLEDGE_SOURCE_MIRROR_DOCUMENTS_PER_PASS`, the refresh interval of the
`selected_refresh` sources, the upstream and credential latencies, the worker's read
limits, `LOOM_KNOWLEDGE_SOURCE_WORKER_COPY_CONCURRENCY` (default 2) and
`LOOM_KNOWLEDGE_SOURCE_WORKER_TURN_CONCURRENCY` (default 1), whose product the workflow's
default `worker_concurrent_per_org` of 4 leaves room for (the driver refuses a product above
the worker's `concurrent_per_org` and records both in `environment.loom`), and the faults
(resources whose upstream denies the read, returns an empty document, stalls past the read
deadline, answers 503 or answers slowly). The faults go on after the first pass at whose
end every faulted resource holds a stored copy, so each one reaches a copy the sync keeps;
`run.faults_on_after_pass` names that pass, or is `null` when they never went on. The
defaults shorten the stale window and the pass bound so a run reaches both within its time
limit. The measuring step has 75 minutes, of which `setup_allowance` (900 seconds by
default) is kept for setup and seeding together, so the driver refuses a run whose passes
times the time between passes plus `setup_allowance` exceeds 4,500 seconds, and one whose
`setup_allowance` plus `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS` exceeds 4,410 seconds
(the step less a minute for the last write and 30 seconds for the first pass to start), so
that setup leaves room for a pass: at most 4,230 seconds at the least pass bound of 180.
Setup that runs past its allowance, or past the time that leaves that room, stops the run as
a harness error. A pass that runs past `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS` is
cancelled and recorded as timed out, and no pass starts when one more such bound would end
past the step, less a minute for the last write; `run.stopped` reads `setup_time` or
`step_time` when the run stopped early and `run.passes_run` how many passes ran. The
workflow also sets `LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS` to 60, its least value: the
server's own sync is off, but a turn reads the setting to decide when a copy that keeps
answering `unsupported` is retired.

The run uploads `source-worker-copies.json` (schema `loom.bench.source_worker_copies.v1`)
with the server, fixture and ClickHouse logs. The driver writes the file before setup, after
setup and after every pass, each time replacing it whole, so a run stopped by the step's
limit keeps what it finished. `setup` counts what the registry holds once seeding ends, read
as a pass reads it: `registered`, every active registration; `eligible`, those the sync
copies; `ineligible`, the extra ones, in `ineligible_mode` (`live`); and `seeding_seconds`,
the time to write and count them. Its `seconds` covers setup and seeding together, so
`seeding_seconds` is a part of it. `by_org` holds each org's `registered` and `eligible`
counts. The driver refuses a run whose counts in any org are not the planned ones. Each pass
carries:

- `scan`: the pass's read of every active source (`seconds`, and the `rows` it read) and
  its choice of the sources it syncs from them (`select_seconds`, and the `usable` sources
  it kept), which is what the registrations no pass serves cost it.
- `errors`: the pass's failed source turns, which a fault can cause and the pass records
  in its own result. They are figures, not harness errors.
- `timed_out`: the pass ran past its bound and was cancelled; its `errors` reads 0, and the
  sources after the cancelled turn count as not reached. `faults_on`: the faults applied
  during the pass.
- `copies` and `checks`: the worker requests the sync made, each timed in Loom from its
  authority read to the check after the reply, with latency percentiles over the
  confirmed ones and a count per outcome: `confirmed`, `denied_upstream`, `denied`,
  `unsupported`, `timeout`, `overloaded`, `unavailable`, `reconnect`, or
  `raised:<ExceptionName>` for a request that raised.
- `confirmed`: worker requests answered with content or with a confirmed access check,
  whether or not the content was then stored.
- `written`: copies whose text was stored (an unchanged digest writes nothing);
  `retired`: copies removed.
- `turn_seconds`: percentiles of the time each source's turn took. A turn that raised
  counts with the status `raised:<ExceptionName>` in `turn_statuses`.
- `pass_bound_marks`: turns that reached a pass bound. A turn is marked when the pass's
  time is spent, and stops there, or when the pass's document bound is spent while a copy
  is due, and goes on checking its stored copies. `sources_not_reached`: sources whose
  turn never started: the mirrored phase's time ran out first, another copy held the
  source's lease (which `errors` does not count), taking the lease failed (which it does),
  or the pass timed out. `cut`: a pass with a source not reached or a marked turn.
- `listing`: sources whose recorded listing is younger than the stale window at the end of
  the pass (`served`), older (`unserved`) or never recorded (`never`); `lapses` counts
  sources served at the previous pass and not at this one. `by_org` holds the `served`,
  `unserved` and `never` counts of each org's sources.
- `overloaded` and `worker.status_429`: refusals for lack of a slot, as Loom saw them and
  as the worker answered them, with the worker's own request counts and durations by
  route. A timed-out pass's last worker request may count in the next pass's `worker`
  figures, since the worker records it when its own handler returns.

`totals` sums the counts over the passes (`confirmed`, `errors`, `written`, `retired`,
`overloaded`, `worker_429`, `pass_bound_marks`, `passes_cut`, `sources_not_reached`,
`lapses` and the `outcomes` of every request), with percentiles over every pass for
`copy_latency_ms`, `check_latency_ms`, `turn_seconds`, `worker_latency_ms`, `scan_seconds`
and `select_seconds`. `run` counts the timed-out passes in `timed_out_passes` and names the
pass after which the faults went on in `faults_on_after_pass`.

The driver exits 1 only for a harness error, which `harness_errors` names; the figures
never fail the run. Its unit tests are in `tests/unit/test_bench_source_worker_copies.py`.
The committed runs are in [results](./results.md#source-worker-copies).

### Raw sessions vs extracted memory

`make bench-raw-vs-extracted` asks whether an agent answers as well from the recorded
sessions as from extracted memory, and at what cost
([method and decision rows](./methodology.md#raw-sessions-vs-extracted-memory)). It runs
three stages in order, a 30-question pilot, LongMemEval-S and BEAM, and each stage refuses
to start unless the stage before it ended healthy.

**Before you start.** The study spends real provider money and runs for days, so each
paid stage needs the owner's yes. Its numbers are internal and never go to
[results](./results.md).

**The server.** Start it with an env file and point the bench at the same file with
`export LOOM_ENV_FILE=<that file>`. Set `LOOM_RETENTION_CONVERSATIONS_DAYS=0` there, and
no org retention for the bench org. Check the model roles:

```bash
PYTHONPATH=$PWD .venv/bin/python -m bench.models_used --check-model claude-sonnet-5-5
```

On violations, append the pins, restart the server and check again. A later line wins in
the env file; a variable set in the server's own environment beats the file, so unset it
there:

```bash
PYTHONPATH=$PWD .venv/bin/python -m bench.models_used --pin-model claude-sonnet-5-5 >> "$LOOM_ENV_FILE"
```

**The token.** The name before `*` is the token's default namespace, and nothing is ever
written there. `ANTHROPIC_API_KEY` is the third variable the stages read:

```bash
export LOOM_API_KEY=$(loom mint-token --subject bench-raw-vs-extracted --org dev \
  --namespaces 'bench-raw-vs-extracted-home,*' --roles admin \
  --consumer eval-raw-vs-extracted --traffic-class bench --ttl-days 7)
```

The run erases each namespace it wrote with an `erasure.request` of its own (scope
`namespace`), which admin on that namespace may request: that is why the token carries
`--roles admin`. The preflight erases its probe namespace the same way before any paid
call, and a token that cannot is refused with the mint command above.

The shipped arms open their MCP sessions on a token of the item's own. MCP drops a
`namespace` argument on `loom_search`, which searches the token's default namespace, so
on the bench token it would search the empty namespace before `*`. Before an item's loops
the run mints a writer token on the item's namespace alone with
`/v1/me/service_accounts.create` (a lifetime of one day) and revokes it once they end.
The plugin's hooks run on the same token, as a plugin user's hooks share their MCP
credential: the bench token reads every item namespace the run registered, so a prompt
with a history cue would recall other items' turns. The server makes only a memory
namespace a token's default, so a run with a shipped arm registers its namespaces with
kind `memory`, not `bench`, and the idle-namespace gc leaves them; the run still erases
each one. The preflight mints a token for the probe namespace and refuses the run when
its MCP instructions say it has no default namespace or `loom_search` over MCP does not
search that namespace.

A `memory.search` that names `as_of` or `known_as_of` is sent without the `legs` the
harness forces on every other one: the server refuses `legs` beside a time field, and a
read at another time ranks with its own two legs. A refusal that names a forced field
counts against the harness in the arm's proof, not against the model.

**The data.** LongMemEval-S reads `bench/datasets/longmemeval_s_cleaned.json`
([datasets](#third-party-datasets)). BEAM reads its chats from `<OUT>/beam-data`, so a
resume finds them again. Pull them once, without a server and without spend:

```bash
PYTHONPATH=$PWD .venv/bin/python bench/beam.py --data-dir /tmp/loom_raw_vs_extracted/beam-data \
  --fetch "100K:$(seq -s, 1 20);500K:$(seq -s, 1 35)" --dry
```

**Load on the server.** The harness waits up to 600 seconds for an extraction, import,
erasure or other call of its own (`LOOM_CALL_TIMEOUT_S` in `bench/raw_sessions.py`); the
agent loops' tool calls keep 60 seconds. An extraction makes more than one model call on
the server, and a call the harness gave up on still runs and is still paid for. An
extraction is sent once; a 5xx comes back after the server paid for the model, so the item
breaks instead of paying twice. The extraction and import calls of all items together stay
at half the server's ClickHouse connection pool (`LOOM_CH_POOL_MAXSIZE` in the env file,
32 of the default 64), which leaves the rest to the loops' searches and the server's own
workers. The dry run and each stage's first lines print the bound.

**The estimate.** The dry run prices an item's extraction per write body. Each model call
reads the extraction prompt (`EXTRACTION_PROMPT_TOKENS`) besides the body's text
(`EXTRACTION_IN_PER_CHAR` input tokens a character) and writes `EXTRACTION_OUT_PER_CHAR`
output tokens a character, with `EXTRACTION_CACHED_SHARE` of the input read from the
prompt cache. The low end takes the larger cached share and the smaller output, the high
end the other two. The constants come from a run's server-recorded tokens and cost per
item set against the items' characters; recalibrate them the same way when the extraction
prompt or model changes. Loops, judges and embeddings add their planning figures.

**The runbook.** Each step prints the next one.

1. `make bench-raw-vs-extracted DRY=1` writes the four plans offline (`plan-pilot.json`,
   `plan-lme.json`, `plan-beam-500k.json` and `plan-beam-100k.json`, each with its
   `.ids`) and prints each stage's estimate, ETA and cap. Set `ORG` or `MODEL` here when
   they are not `dev` and `claude-sonnet-5-5`; the stage lines below take them from the
   plans.
2. `make bench-raw-vs-extracted STAGE=pilot` runs the 30-question pilot.
3. `make bench-raw-vs-extracted STAGE=lme` runs all of LongMemEval-S. It refuses unless
   the pilot record reads healthy, with one line per failed condition.
4. `make bench-raw-vs-extracted STAGE=beam` runs BEAM 500K, then BEAM 100K. It
   refuses unless the `lme` record is healthy, and exits 0 with `BEAM skipped` when the
   `lme` results already decide. The 100K run starts only when the 500K record reads
   healthy (a 500K run that exits 0 can still fail an arm's proof). Once the 500K run has a
   record, the 100K run starts or continues only with `STAGE=beam RESUME=1`; a plain
   `STAGE=beam` then runs nothing and prints that command.
5. Print the matched decision rows ("Gap widens with scale" needs both BEAM records). When
   BEAM was skipped, pass the `lme` record alone:

   ```bash
   PYTHONPATH=$PWD .venv/bin/python -m bench.raw_sessions decide \
     /tmp/loom_raw_vs_extracted/lme/record.json \
     --beam-500k /tmp/loom_raw_vs_extracted/beam-500k/record.json \
     --beam-100k /tmp/loom_raw_vs_extracted/beam-100k/record.json
   ```

   "Listing wins" also reads two op planning runs: pass the `--out` file of
   `bench/op_planning.py plan --toolset coding --profile plugin` as `--op-planning`, and
   the same run's with `--with-tool conversation.search` as `--op-planning-listed`.

`OUT` (default `/tmp/loom_raw_vs_extracted`) and `LOOM_BASE_URL` apply to every line.
`MODEL` and `ORG` are set with `DRY=1` and go into the plans; a `STAGE` line takes them
from its plan, and set again they must match it.

**The cap.** Without `MAX_SPEND_USD`, each run's cap is its own plan's high estimate,
which the dry run prints; the BEAM 100K run's cap is its plan's high estimate plus what the
500K run spent. `MAX_SPEND_USD=<dollars>` sets one cap for the `STAGE` run, never with
`DRY=1`. In the `beam` stage it covers both runs, so leave room for the 100K plan's high
estimate. A cap that cuts the `full_context` reference short withholds only that
descriptive row: the stage exits 0 and the next stage may start.

**After an interruption.** Resume a killed stage with `make bench-raw-vs-extracted
STAGE=<stage> RESUME=1` and the same `OUT` and `LOOM_BASE_URL`, from the same checkout;
the model and the org come from the stage's plan. The stage's first lines print the exact
command, and `<OUT>/<stage folder>/run.json` keeps it.

- The cap of a run that started comes from its `run.json`. `MAX_SPEND_USD` on a resume
  may lower it, never raise it. The BEAM 500K resume command of a stage started with
  `MAX_SPEND_USD` carries that cap, so the 100K run the resume starts counts against it
  too.
- The spend so far comes from the folder's `spend.jsonl`. Work the interruption cut short
  (the items in flight, an unfinished judge calibration, `full_context` rows) was paid for
  but left no figure, so the resume counts it at its reserved high figure and runs it
  again. Its first line says so before it spends anything: `resume: counted $<x> at
reserved high figures for work the interruption cut short (…); it runs again, the items
in new namespaces | $<spent> spent, $<left> left of $<cap> for <n> items still to run
(high estimate $<h>)`. The counted figure is in the record's `spend.own_usd`, so the
  BEAM 100K run's cap includes it.
- `STAGE=beam RESUME=1` picks the BEAM run that has no record. It also starts a 100K run
  that was refused before it began (server down, model policy, token), which wrote no
  `run.json` and so printed no resume command. That run has no `run.json` to keep a cap,
  so pass the `MAX_SPEND_USD` the stage started with; the command a refused `STAGE=beam`
  prints carries it. Without it, the 100K run's cap is its own plan's high estimate on top
  of the 500K spend.
- Running the stage again without `RESUME=1` into the same folder is refused, because only
  its resume erases the interrupted run's namespaces.

**Running a stage again.** A stage that finished, healthy or not, never runs again in its
folder, and a new `OUT` does not work either: it has no plans and no earlier records. Move
the stage's folder aside and run the same `STAGE` line. The refusal prints the exact `mv`:

```bash
mv /tmp/loom_raw_vs_extracted/pilot /tmp/loom_raw_vs_extracted/pilot.1
make bench-raw-vs-extracted STAGE=pilot
```

The plans and the other stages' folders stay where they are, and the next stage's entry
check reads the new record.

- For `beam`, move `beam-500k` and `beam-100k` together to run both again. When
  `beam-100k` holds no `run.json`, move `beam-500k` alone; when it holds an interrupted
  run, erase what that run left first, as below. To run only the 100K run again, move
  `beam-100k` aside and run `STAGE=beam RESUME=1`, which starts it on the healthy 500K
  record.
- A stage the spend cap stopped runs again the same way with a higher `MAX_SPEND_USD`,
  from its first item.
- To drop an interrupted run instead of resuming it, for example because its checkout is
  gone, erase what it left, then move the folder aside. Its namespaces are those of the
  `reserve` lines in its `spend.jsonl` that no `items.jsonl` row names:
  `loom namespaces-gc --org <org> --include-registered --idle-hours 0 --erase --namespace
<ns> …` (a server command).
- If the code changed, write new plans with `DRY=1` before the `STAGE` line. Earlier
  records keep reading healthy, since each is checked against the plan copy in its own
  folder.

**While it runs.** A heartbeat line every 60 seconds (`--heartbeat S`) shows ingest
progress (BEAM: the chat and its group count; LongMemEval: sessions extracted and imports
per second), items done and spend against the cap. A BEAM chat can ingest for hours with
only the group count moving, so read the heartbeat before killing anything.

**Reading the report.** Each run prints its report at the end and writes it to
`report.txt` beside `record.json`. Its first line names the set, n, the repeats, the model,
the stage, the plan and the org; then comes one row per arm:

| Column or line                | Meaning                                                                                                                                                                             | Read by                                                                                                        |
| ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `acc` / `score`               | Majority-label accuracy over repeats; BEAM prints the mean rubric score                                                                                                             | Every QA row, through the gate line                                                                            |
| `abst`                        | Accuracy on abstention questions                                                                                                                                                    | The per-type expectations                                                                                      |
| `calls`, `turns`              | Mean Loom calls and model turns per loop                                                                                                                                            | None                                                                                                           |
| `in_tok`, `cached`, `out_tok` | Mean loop input tokens (cache reads included), of which cache reads, and output tokens                                                                                              | "Raw is as good and cheaper" and "Raw is as good but dearer or slower", through the cost line                  |
| `build_tok`                   | Construction tokens per question                                                                                                                                                    | The same two rows                                                                                              |
| `primer+hook*`                | Tokens the hooks added in the first session of a namespace                                                                                                                          | None in QA                                                                                                     |
| `p50s`, `p95s`                | Question wall time on the tail items                                                                                                                                                | "Raw is as good but dearer or slower" (p95 more than twice extracted's)                                        |
| decomposition                 | survived: gold kept at build; evidence touched: gold reached the model; first search gold: the first search held gold; correct given reached: accuracy where gold reached the model | "Raw clearly worse" routing candidates; the `evidence by kind` split prints under "Raw is as good and cheaper" |
| cost per question             | Tokens (what "cheaper" reads), modelled and observed dollars, accuracy points per modelled dollar, and the share of items where a server model ran on reads                         | "Raw is as good and cheaper", "Raw is as good but dearer or slower"                                            |
| hook, delivery                | Hook sizes and times; how turns reached the shipped model; how often its first turn called Loom unprompted                                                                          | "Surface loses the value" reads the shipped gate beside them                                                   |
| gate, mean over repeats       | The planned verdict on majority labels, and the same on mean scores for a second look                                                                                               | Every QA row                                                                                                   |
| store changed                 | Items whose memory moved while loops ran, and the gate without them                                                                                                                 | A large gap means the gate is not trustworthy                                                                  |
| both − single                 | The two gates "Both clearly best" needs                                                                                                                                             | "Both clearly best"                                                                                            |
| descriptive, listing          | `shipped − both`, `full_context`, the A/A pair, and the listing comparison                                                                                                          | "Surface loses the value", "Listing wins"                                                                      |
| re-judge                      | How often a second judging flips a label, beside loop flips                                                                                                                         | Noise context for every row                                                                                    |
| latency                       | Tail items with no ingest in flight, and all items under ingest load                                                                                                                | "Raw is as good but dearer or slower" reads the tail                                                           |
| break-even Q, price only      | Questions per namespace at which two arms cost the same; the cheaper-model line is a price, with quality not measured                                                               | "Raw is as good and cheaper" (Q ≤ 10)                                                                          |
| spend, next                   | Spend against the cap and its source, what was withheld, the resumes, and the next command                                                                                          | None                                                                                                           |

A cost cell reads `incomplete` when more than 5% of the items' construction cost did not
settle: the cost is unknown, not zero. Below that, the cells leave those items out and say
how many. An arm whose treatment proof failed prints `withheld: proof_failed …` in place of
its numbers. BEAM prints `score` for `acc`, a `per ability` line for `per type`, and the
sign-flip p and t interval on its gate line; at 100K the gate line starts `descriptive`.
The pilot adds its proof, ingest and cache lines and the folder of the transcripts it kept.

**Exit codes.** The harness's 3 and `stage-check`'s 3 both mean "do not go on", and each
prints its name first on every line it writes (`stage-check: …`, `withheld: …`).

| Command                                                     | 0                                                       | 2                                                                                                                             | 3                                                                                                                                       | 4                                          |
| ----------------------------------------------------------- | ------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------ |
| `longmemeval.py` / `beam.py --answerer agent`               | Ran, with any verdict; a capped `full_context` included | Refused before any item write: preflight, the plan or a missing plan file, flags, an `--out` that holds a run, a resume check | Withheld: the cap stopped it at the calibration or before every gate item ran, the gate was withheld, or the observed-model guard fired | —                                          |
| `python -m bench.raw_sessions stage-check`                  | Healthy                                                 | A missing or unreadable record (the line names the stage to run or finish)                                                    | Not healthy (the lines say why)                                                                                                         | Healthy, BEAM skipped (`lme` records only) |
| `python -m bench.raw_sessions decide`                       | Printed                                                 | An unreadable record, a record in the wrong slot or under other decision rows, mismatched op-planning runs                    | —                                                                                                                                       | —                                          |
| `python -m bench.raw_sessions blind-score`                  | Printed                                                 | Unreadable input                                                                                                              | —                                                                                                                                       | —                                          |
| `python -m bench.models_used --check-model` / `--pin-model` | No violation / printed                                  | Violations printed / an unknown model                                                                                         | —                                                                                                                                       | —                                          |

The harness exits 1 on its own error. `make bench-raw-vs-extracted` exits 0 when the
stage ran or BEAM was skipped, and with make's own 2 on any refusal or failure; its last
line, which ends `Error <n>`, carries the stage's code. That code is
2 for bad variables (no `STAGE`, or `MAX_SPEND_USD` or `RESUME` with `DRY=1`), `RESUME=1`
with nothing to resume, a plain `STAGE=beam` after a finished 500K run, or a 2 from the
harness or `stage-check`, and 3 for their 3.

**Blind grading.** Each LongMemEval-S run (pilot and `lme`) writes `blind_pairs.csv`,
pairs of answers without their arms, and `blind_key.json` beside it; BEAM's rubric scores
are not exported for blind grading. A person grades the pairs in a CSV with the columns
`pair_id`, `answer_1_correct` and `answer_2_correct`, each `yes` or `no` (or `1` or `0`;
any other cell, a blank one included, is refused), and `blind-score` prints how often they
agree with the judge, per arm:

```bash
PYTHONPATH=$PWD .venv/bin/python -m bench.raw_sessions blind-score \
  <OUT>/<stage folder>/blind_pairs.csv <OUT>/<stage folder>/blind_key.json graded.csv
```

### The corrections study (Harbor)

The study spends real provider money and runs for days, so each paid stage needs the
owner's yes; its numbers are internal and never go to [results](./results.md). The host
needs Docker and the Harbor launcher's setup
([example](../../examples/software_factory/README.md)). The study needs a profile with a
conventions file. Only flask has one
([its conventions](../../examples/software_factory/evals/flask/README.md#conventions));
`corrections plan` and the launch refuse any other profile before Docker with
`launch: evals/<eval>/conventions.json not found; the corrections study needs a
profile with conventions (flask has one)`. The corrections decision rows
need two repositories. Until a second profile exists the study is descriptive: it
informs no default, and `corrections report` prints `single repository: descriptive
only; a second repository profile is needed before any decision row` in place of the
decision rows.

1. Print the pilot's attempts and spend. With the suite lock's pinned dataset, the plan
   also reads the reference patches and prints each convention's applicable tasks and
   the exact qualification attempts; it refuses a replacement pair they cannot test:

   ```bash
   curl -L -o tasks.parquet https://huggingface.co/datasets/princeton-nlp/SWE-bench/resolve/e48e2bd1e9fecd5bbd641e9414ac59da9f2e69f6/data/test-00000-of-00001.parquet
   PYTHONPATH=$PWD .venv/bin/python -m examples.software_factory.harbor.corrections plan \
     --eval flask --repeats 1 --max-spend-usd 300 --dataset tasks.parquet
   ```

2. Run qualification and one series per arm. Qualification prints each dropped
   convention with its reason and `replacement pairs qualified: <n>`. Every flask
   convention is in a pair, so for flask n = 0 means nothing qualified and the launch
   stops at qualify with `qualify: no convention qualified`. The launch prints the
   failure rate per arm and the relaunch command:

   ```bash
   ANTHROPIC_API_KEY=… python3 -m examples.software_factory run --eval flask \
     --study corrections --repeats 1 --max-spend-usd 300 --output ./corr-flask-1
   ```

3. Run the relaunch it printed. After a pilot failure rate of 3% it asks for 6
   repeats, and the cap is the five remaining repeats at the high figure:

   ```bash
   python3 -m examples.software_factory run --eval flask --study corrections \
     --repeats 6 --repeats-from 1 --qualified-from ./corr-flask-1 \
     --max-spend-usd 580 --output ./corr-flask-1-r1
   ```

4. A second repository needs its own profile with a `conventions.json`; until one
   exists, skip this step. With one, steps 1–3 for it run as a second launch beside
   flask's.
5. Print the verdicts per Loom arm (with a second repository, list its outputs too and
   the decision rows print), and one metric's table:

   ```bash
   PYTHONPATH=$PWD .venv/bin/python -m examples.software_factory.harbor.corrections \
     report ./corr-flask-1 ./corr-flask-1-r1
   cat ./corr-flask-*/ledger.jsonl > all.jsonl
   PYTHONPATH=$PWD .venv/bin/python bench/session_ab.py all.jsonl \
     --metric repeat_corrections --baseline no-loom
   ```

A stop keeps whole finished repeats only and prints the relaunch command; a corrections
launch never resumes. The [Harbor report guide](../../examples/software_factory/harbor/README.md#corrections-study)
describes the ledger, the failures and what a stop keeps.

### Everything else

Every other harness is `python bench/<name>.py --base-url … --token …` plus its dataset
flag. [`bench/README.md`](../../bench/README.md) lists them by area with a "when to run
what" table.

## Run an agent as a command

A harness that measures what an agent does runs the agent as a command
(`bench/agent_command.py`). The command reads one JSON document, the request, on standard
input and writes one JSON document, the reply, on standard output. Any program that does
both can be the agent under test: the contract names no agent product and no provider, and
`task` and `answer` belong to the harness.

### The request

`build_request(task, endpoint, budget)` builds it and raises `ValueError` for a missing
required key or a budget out of range.

| Field      | Value                                                                                                                                                                                                                                                                                                                                                                                                                          |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `contract` | The integer 1.                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `task`     | The harness's object, passed through. The knowledge outcome evaluation sends `case_id`, `arm`, `request`, `scope`, `asks` (each `{"id", "line"}`) and, for an arm that retrieves nothing, `context`.                                                                                                                                                                                                                           |
| `endpoint` | The access the task has; absent for a task with none. `base_url`, `org` and `run_id` are required strings. Optional: `namespace` (the namespace of the run and of a memory read), `namespaces` (the document collections), `ops` (the operations the task may call, in order), `fields` (a map from operation name to the request fields to send with it), `agent` (the `agent` value of a call that takes one) and `mcp_url`. |
| `budget`   | `max_seconds` (a number above 0) and `max_calls` (an integer, 0 or more).                                                                                                                                                                                                                                                                                                                                                      |

### The reply

`parse_reply(text)` validates it and raises `ReplyError` naming the defect. The whole
output is this one document, surrounding whitespace aside.

| Field           | Value                                                                                                                                                                                                                                           |
| --------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `contract`      | Required: 1. Another number is refused.                                                                                                                                                                                                         |
| `answer`        | Required: the harness's object. The knowledge outcome evaluation reads `action`, `parts` (a map from part id to text or null) and `text`.                                                                                                       |
| `relied_on`     | A list of `{"kind", "namespace", "key"}`: what the agent says it relied on. Empty when absent.                                                                                                                                                  |
| `models`        | Required: the names of the models the command used; empty for a scripted command.                                                                                                                                                               |
| `configuration` | A flat map whose values are numbers, booleans or strings of at most 200 characters, at most 4 KiB as JSON. A harness prints it in its report. Empty when absent.                                                                                |
| `usage`         | Required: `calls`, `input_tokens` and `output_tokens` (integers, 0 or more) and an optional `by_model` map from model name to `{"input_tokens", "output_tokens"}`. `calls` is the agent's own count: a harness cannot count a child's requests. |

`bench/fixtures/agent_command/request.json` and `reply.json` hold one sample of each
document, with made-up names. An implementation of the contract tests against these two
files.

### The command's environment

`child_environment(parent, held_tokens, agent_token, base_url, org)` builds it from the
harness's own:

- every variable whose name starts `LOOM_` is left out, and so is every variable whose
  value is or holds a token the harness holds;
- `LOOM_API_KEY` is the agent's own token, with `LOOM_BASE_URL` and `LOOM_ORG`, so the
  command reads what that token reads and nothing the harness's token adds;
- a task with no endpoint gets no `LOOM_API_KEY`, and `LOOM_BASE_URL` is
  `http://127.0.0.1:9`, an address that refuses connections;
- every other variable, such as the provider key of the agent, reaches the command.

A token is never in an argument or a document: `run_command` refuses a command line or a
request that holds one before the command starts.

### Outcomes

`run_command(cmd, request, env, max_seconds, secrets=...)` splits the command line without
a shell, runs it in a process group of its own, writes the request to its standard input
and answers one of three outcomes:

| Outcome       | When                                                                                                                      | Reads as                         |
| ------------- | ------------------------------------------------------------------------------------------------------------------------- | -------------------------------- |
| `reply`       | The command exits with status 0 and its output is a reply.                                                                | The task's answer                |
| `agent_error` | A non-zero exit, no output, an output `parse_reply` refuses, or more than 1 MiB of output, at which the command is ended. | A broken run, not a wrong answer |
| `over_budget` | No reply within `max_seconds`: the process group gets the termination signal and, 2 seconds later, the kill signal.       | A failed task, not a broken run  |

A reply is complete when the command's first process has exited and its standard output
and standard error have ended. A command whose first process exits while a process it
started still holds either open is not complete: the task runs until `max_seconds` and is
`over_budget`, so a command ends what it started before it exits. Whatever the outcome,
the process group is killed before the call returns, so no process of the group outlives
it; a process that left the group is not ended. The result names the program (the base
name of the first argument, never the arguments), the seconds the run took and, for the
two failures, why: the detail ends with the last 2,000 characters of standard error, with
every token replaced by `***`. Process groups and signals are POSIX: the module runs on
Linux and macOS.

### The run label

A command's reads are HTTP requests that carry the header `X-Loom-Run-Id` with
`endpoint.run_id`, so what it was served can be read from the run afterwards
(`run.reliance`). A read over MCP is filed under the MCP session's run and leaves nothing
under this one: a command whose reads must count for the task reads over HTTP.

### The shipped agent

`bench/knowledge_outcomes_agent.py` implements the contract with a rule and no model, and
is the example of one:

```bash
PYTHONPATH=$PWD .venv/bin/python -m bench.knowledge_outcomes_agent \
  < bench/fixtures/agent_command/request.json
```

As a command it takes its token from `LOOM_API_KEY` and posts to `endpoint.base_url`;
`run_agent(request, post, token)` is the same agent in process.

- It makes one call of each operation in `endpoint.ops`, in order, with the task's
  `request` as `query`: `memory.search` on `endpoint.namespace` for `endpoint.agent` (else
  every agent), and `knowledge.search` on the first of `endpoint.namespaces` (else
  `endpoint.namespace`) with the rest as `namespaces`. Both send `namespace_scope: "this"`
  and then the fields `endpoint.fields` names for the operation, which win. Every call
  carries the run label. Another operation name is an error: the command exits non-zero.
- It stops before the call that would pass `budget.max_calls`, and says so:
  `configuration.stopped` is `max_calls`.
- It reads the served items in served order, memory hits (`content_excerpt`) before
  document hits (`content`). A text that parses as a JSON object gives one candidate per
  top-level key with a string or number value, and each of its string values is read as
  lines; any other text is read as lines. A line `label: value`, with a leading list mark
  dropped and split at the first colon, is a candidate. Labels and part ids are compared
  folded: lower case, `_` and `-` as spaces, every run of spaces one.
- The value of a part is the first candidate whose label is the part's `id`; a part with
  no candidate is abstained (null). `action` is `answer` when every part has a value,
  `abstain` when none has and `answer_part` otherwise, and `relied_on` names the items a
  value came from.
- With no `endpoint` it makes no call and abstains on every part.

The tests are in `tests/unit/test_bench_agent_command.py`.

## Datasets

The repository commits only data written for it: one synthetic memory QA set, fixtures
under `bench/fixtures/`, the skill-eval tasks and replays, the judge rubric and the
`code.ask` cache pairs. **Nothing third-party is committed.** `bench/datasets/` has its
own `.gitignore` that keeps only `synthetic_memory_qa.json`; downloads go there or
wherever `--dataset` / `--data` / `--data-dir` points. `tests/unit/test_public_copy.py`
skips paths with a `datasets` segment.

### In-house datasets and fixtures

| File                                                                             | Items                                                                           | Read by                                                                 | Provenance                                                                                                |
| -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------- | ----------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| `bench/datasets/synthetic_memory_qa.json`                                        | 5 conversations, 15 questions                                                   | `quality.py`, `make bench-quality-gate`                                 | Invented conversations; no third-party text, no real person                                               |
| `bench/fixtures/extraction_regressions.json`                                     | 19 cases (`id`, `messages`, `expected`)                                         | `extraction_eval.py`, `make bench-algorithm-gate`                       | Hand-written regressions; a `_note` names the failure class                                               |
| `bench/fixtures/graph_regressions.json`                                          | 2 cases (`messages`, `expected_triples`, `as_of`)                               | `graph_eval.py`, `make bench-algorithm-gate`                            | Hand-written                                                                                              |
| `bench/fixtures/capture_precision.json`                                          | 70 cases in 7 classes, 90 sessions, 102 labelled items                          | `capture_precision.py`, `make bench-capture-precision`                  | Hand-written coding sessions; fictional code, no real person                                              |
| `bench/fixtures/service_notes.jsonl`                                             | 240 notes in 6 categories (`text`, `entities`, `relations`, `denied`)           | `local_relation_extraction.py`                                          | Synthetic: generated from the harness's templates (`--write-fixture`); fictional names                    |
| `bench/fixtures/service_notes_typed.jsonl`                                       | 320 notes: the 240, half with an `untyped` clause, and 80 `cue_free`            | `local_relation_extraction.py --typed`                                  | Synthetic: generated from the harness's templates (`--write-fixture --typed`); fictional names            |
| `bench/fixtures/knowledge_retrieval/`                                            | 21 documents, 81 queries (76 in 5 kinds, 5 unanswerable)                        | `knowledge_retrieval.py`                                                | Synthetic: fictional products, runbooks, policies and notes                                               |
| `bench/fixtures/served_status/`                                                  | 280 write steps, 46 labelled queries, 12 replay-only queries                    | `served_status_fixture.py`, `retrieval_recall.py`                       | Synthetic: fictional places; every status a search serves or hides                                        |
| `bench/fixtures/agent_command/`                                                  | 1 request, 1 reply                                                              | `tests/unit/test_bench_agent_command.py`                                | Hand-written samples of the [agent command contract](#run-an-agent-as-a-command); made-up names           |
| `bench/fixtures/coding_agent_qa.json`                                            | 13 lessons, 16 questions                                                        | `coding_agent_qa.py`                                                    | Generic coding lessons                                                                                    |
| `bench/fixtures/dialogue_consistency_smoke.json`                                 | 7 dialogues                                                                     | `dialogue_consistency.py --dataset smoke`                               | Synthetic; a lost fact shows as a contradiction                                                           |
| `bench/fixtures/op_planning_tasks.jsonl`                                         | 50 tasks, 8 about earlier work (retired: `op_planning_tasks_retired.jsonl`)     | `op_planning.py`                                                        | Hand-written tasks with a gold plan and store assertions                                                  |
| `bench/fixtures/claude_code_request.json`                                        | 1 Claude Code session (4 requests, hooks' calls, environment), a hook preview   | `raw_sessions.py` (shipped arms), `test_bench_agent_arms.py`            | Recorded by `record_claude_code_request.py`; Claude Code's own prompt as sizes                            |
| `bench/fixtures/code_intel_qa.jsonl`                                             | 60 questions: 10 `symbol_def`, 4 `callers`, 36 `conceptual`, 10 `abstain_probe` | `code_intel_qa.py`, `make bench-code-intel`, `acceptance/code_agent.py` | Over the ClickHouse repository; structural gold grep-verified, conceptual gold checked on an index        |
| `bench/fixtures/code_intel_qa_multilang.jsonl`                                   | 27 questions                                                                    | `code_intel_qa.py --dataset …`                                          | Python / shell / SQL / CI lanes over ClickHouse's `tests/` and `ci/`                                      |
| `bench/fixtures/code_intel_qa_sqlsh.jsonl`                                       | 45 questions (mostly `test_set`)                                                | `code_intel_qa.py --dataset …`                                          | SQL and shell test lanes                                                                                  |
| `bench/fixtures/code_intel_qa_langfuse.jsonl`                                    | 341 questions                                                                   | `code_intel_qa.py --dataset …`                                          | Generated by `gen_code_intel_qa_langfuse.py` over a TypeScript monorepo                                   |
| `bench/fixtures/code_intel_hub.jsonl`                                            | 20 hub questions                                                                | `code_intel_qa.py`                                                      | Top-5 symbols by non-test call sites; regenerate when the index moves                                     |
| `bench/fixtures/code_intel_mined_issue.jsonl`, `code_intel_mined_pr_title.jsonl` | 687 and 300 rows                                                                | `code_intel_qa.py`                                                      | Mined from merged PRs by `code_intel_mine_prs.py`; upper-bound lanes                                      |
| `bench/fixtures/code_intel_mined_issue_ka.jsonl`                                 | 14 rows                                                                         | `code_intel_qa.py`                                                      | The keyword-agnostic slice (`code_intel_ka_slice.py`)                                                     |
| `bench/fixtures/code_intel_history.jsonl`                                        | 105 rows                                                                        | `code_intel_qa.py`                                                      | "What fixed issue N" questions mined from merged PRs                                                      |
| `bench/fixtures/code_intel_oss.jsonl`                                            | 304 rows                                                                        | `code_intel_qa.py`                                                      | An MIT-licensed third-party code-search corpus at a pinned revision; model-authored gold                  |
| `bench/fixtures/code_calibration_probes.jsonl`                                   | 20 query / positive pairs                                                       | code calibration fallback (`server/code/app/admin.py`)                  | Over the ClickHouse repository                                                                            |
| `bench/fixtures/code_plane_ablation/`                                            | 2 tasks, arm A and arm C transcripts                                            | `code_plane_ablation.py selftest`, `acceptance/plugin.py`               | Synthetic transcripts that prove the scorer                                                               |
| `bench/acceptance/fixtures/shunt_decisions.json`                                 | 10 cases                                                                        | `acceptance/plugin.py`                                                  | Read / Grep decisions the plugin's code shunt must make                                                   |
| `bench/code_ask_cache_threshold/pairs.json`                                      | 42 paraphrase, 43 different, 22 different-identifier pairs                      | `code_ask_cache_threshold/measure.py`                                   | Written from a live `code.ask` cache's questions ([results](./results.md#codeask-answer-cache-threshold)) |
| `bench/skill_eval/tasks/*.md`, `replays/*.jsonl`                                 | 3 briefs, 2 recorded agents                                                     | `skill_eval.py`                                                         | See [skill eval](./skill-eval.md)                                                                         |

Each JSONL fixture opens with `//` lines stating its provenance, how its gold was built and
whether it is an upper bound. Read the header before quoting a number. `--dataset` picks
the file and each row's optional `namespace` routes it.

### Third-party datasets

Third-party corpora go in `bench/datasets/` and are never committed. The licences are the
ones each dataset states upstream. Only BEIR's archives are pinned (by MD5); for the rest,
record the revision you ran beside any number. LoCoMo, PerLTQA and BEIR's SciFact are
non-commercial: research runs only.

| Dataset                    | Harness                                                                                                               | How to obtain                                                                                                                                                     | Licence (upstream)         |
| -------------------------- | --------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------- |
| LongMemEval (S and oracle) | `longmemeval.py`, `lme_*.py`, `matrix.py`, `dialogue_consistency.py`                                                  | `longmemeval_s_cleaned.json` / `longmemeval_oracle.json` from the Hugging Face dataset `xiaowu0162/longmemeval-cleaned`; a missing file prints the `curl` command | MIT                        |
| LoCoMo                     | `locomo_qa.py`, `judge_calibration.py`, `k_curve.py`, `evidence_alignment.py`, `acceptance/harness.py`, `memorydata/` | `data/locomo10.json` from the `snap-research/locomo` repository                                                                                                   | CC BY-NC 4.0, research use |
| MemoryAgentBench           | `memoryagentbench.py`                                                                                                 | Export the Hugging Face dataset `ai-hyz/MemoryAgentBench` to JSONL (the docstring has the loop) or pass a parquet file                                            | MIT                        |
| MemBench                   | `membench.py`                                                                                                         | The released archive, unpacked so `--data-dir` holds `Categorical data/` and `NoiseData/`                                                                         | not recorded               |
| BEAM                       | `beam.py`                                                                                                             | `--fetch <scale>:<ids>` pulls chats from the benchmark's GitHub raw endpoint                                                                                      | not recorded               |
| MuSiQue-Ans dev            | `musique.py`                                                                                                          | `musique_ans_v1.0_dev.jsonl` from the MuSiQue release                                                                                                             | CC BY 4.0                  |
| MSC self-instruct          | `msc_dmr.py`                                                                                                          | `msc_self_instruct.jsonl`, the Hugging Face dataset `MSC-Self-Instruct`                                                                                           | Apache-2.0                 |
| BEIR (small datasets)      | `beir_knowledge.py`                                                                                                   | `--fetch <dataset>` checks one release archive's MD5 and keeps its corpus, queries and test qrels                                                                 | per dataset, upstream      |
| NarrativeQA                | `narrativeqa.py`                                                                                                      | `--fetch N --data <file>` reads the test split through the Hugging Face datasets server                                                                           | Apache-2.0                 |
| PersonaMem-v2              | `personamem.py`                                                                                                       | Filled on first use into `--dataset-dir` (default `bench/datasets/personamem`)                                                                                    | CC BY 4.0                  |
| PerLTQA                    | `perltqa.py`                                                                                                          | `Dataset/en_v2/perltmem_en_v2.json` and `perltqa_en_v2.json` from the PerLTQA repository                                                                          | CC BY-NC 4.0, research use |
| Time-Dialog                | `time_dialog.py`                                                                                                      | `--data` and `--windows` files from the Memory-T1 repository                                                                                                      | MIT                        |
| Text2Mem                   | `text2mem_convert.py` → `op_planning.py`                                                                              | Convert `bench/data/benchmark/benchmark.jsonl` from the Text2Mem repository into `bench/datasets/op_planning_text2mem_en.jsonl`                                   | MIT                        |
| MemoryArena gym            | `bench/memoryarena/`                                                                                                  | Clone the gym and copy Loom's memory system in ([README](../../bench/memoryarena/README.md))                                                                      | not recorded               |
| MemoryData testbed         | `bench/memorydata/`                                                                                                   | Clone the testbed and add the adapter ([README](../../bench/memorydata/README.md))                                                                                | not recorded               |

`pi_llm.py`, `nested_kv.py`, `locomo.py` (LoCoMo-shaped turns for latency) and
`hard_distractors.py` generate their own corpus. `fama_forgetting.py --episodes` and
`forget_switch_eval.py --corpus-episodes` build their cases from `pi_llm.py`'s episodes.

### Deployment data

These read data that belongs to a deployment and never enters the repository:

- `retrieval_recall.py`, `plane_ablation.py`, `hard_distractors.py`: a hand-labelled
  `--dataset` over an existing corpus; they seed nothing.
- `relied_on_set.py`: `loom.search_trace_log` and `loom.memory_usage_events`, written to
  `bench/datasets/relied_on/`.
- `tracker_similar_bench.py`: gold from the tracker source through Loom's read-only client
  (`--env-file` names the credentials).
- `clickgap_code_replay.py`, `clickgap_golden_replay.py`, `clickgap_migration_validate.py`:
  one consumer's PRs, golden fixtures or import.
- `search_latency.py --from-trace`, `ask_cost_rollup.py`, `session_ab.py`,
  `op_trajectories.py`, `ch_cost_by_op.py`: the deployment's traces, ledger and
  `system.query_log`.

### Slices

| Slice                     | Defined by                                                                                                                               |
| ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| LongMemEval S vs oracle   | `--dataset`. Oracle (about 2 sessions per item) has near-zero retrieval pressure; S (about 47) is the default. Not comparable either way |
| LongMemEval by type       | `--question-type`, `--question-ids`                                                                                                      |
| LongMemEval robustness    | `--evidence-position`, `--context-scale` (variants built by `lme_variants.py`)                                                           |
| LoCoMo comparable         | Categories 1–4 (`overall_comparable`)                                                                                                    |
| LoCoMo acceptance presets | `acceptance/harness.py --slice conv26-30` (first conversation, first 30 questions) or `stratified-100` (first 10 of each conversation)   |
| Code conceptual slice     | The 36 `conceptual` rows of `code_intel_qa.jsonl`                                                                                        |
| Code keyword-agnostic     | Rows whose query shares no lexeme with any gold chunk (`code_intel_ka_slice.py`)                                                         |
| Code lanes                | `lane` on each row; filter with `--lane`                                                                                                 |
| MemoryAgentBench splits   | `--splits`                                                                                                                               |
| MuSiQue sample            | `--n` questions (default 200), deterministic under `--seed` (default 0)                                                                  |

## Where results land

| Harness                               | Default output                                                        |
| ------------------------------------- | --------------------------------------------------------------------- |
| Make targets                          | `/tmp/<name>_<unix ts>.csv` as listed above, or stdout                |
| `make bench-revision`                 | `OUT` (default `/tmp/loom_revision_<unix ts>/`), one file per leg     |
| `quality.py`                          | `--out` (default `bench/quality.csv`) plus `<out>.meta.json`          |
| `extraction_eval.py`, `graph_eval.py` | `--out` (default `bench/extraction_eval.csv`, `bench/graph_eval.csv`) |
| `matrix.py`                           | `bench/MATRIX_RESULTS.md`, `bench/matrix_runs/<config>.csv`           |
| `skill_eval.py`                       | `bench/out/skill_eval_<task>_<runner>_<ts>.json`                      |
| Most others                           | `--out` path, CSV or JSONL; a JSON summary on stdout                  |

`bench/out/`, `bench/*.csv`, `bench/longmemeval_*.json` and `bench/official/` are
gitignored. To keep a result, commit it with its instrument ([results](./results.md)) or
record it in Langfuse.

## Recording runs in Langfuse

`bench/langfuse_dataset.py` pushes a labelled retrieval set once, and
`retrieval_recall.py --langfuse-run <name>` records each run against it:

```bash
export LOOM_LANGFUSE_ADMIN_TOKEN='pk-lf-...:sk-lf-...'
# once per dataset: idempotent, item ids derive from the query text
.venv/bin/python -m bench.langfuse_dataset push /path/to/retrieval_qa.json
# per run
.venv/bin/python bench/retrieval_recall.py --dataset /path/to/retrieval_qa.json --top-k 10 \
  --namespace-scope this --langfuse-run "$(git rev-parse --short HEAD)"
```

Each query links to its trace (`X-Trace-Id`) and carries `bench_recall`,
`bench_reciprocal_rank` and `bench_top_similarity`; aggregate recall and MRR go on the run
metadata. The run is recorded before the pass/fail gate, so a failing run is still there
to open. `--langfuse-results out.json` writes the payload to a file.

## Re-baselining after an embedder change

A new embedder moves the whole cosine distribution, so every threshold and baseline
measured under the old one stops applying.

1. Re-embed: `loom reembed` (`--dry-run` first).
2. Recalibrate: with `LOOM_ADAPTIVE_THRESHOLDS` on (the default) the boot probe
   re-derives the search gates; `loom recalibrate` re-probes now. With it off you own the
   scalar gates.
3. Re-run and re-record the gates: `make bench-quality-gate` (set `MIN_RECALL` to the new
   value), `make bench-quick`, and `make bench-code-intel`.
4. Re-measure the `code.ask` cache threshold with
   `bench/code_ask_cache_threshold/measure.py --model <name>` and add it to
   `CACHE_HIT_THRESHOLDS` in `server/code/app/answers_entry.py`. An unlisted model takes the
   strictest measured value; `LOOM_CODE_ASK_CACHE_THRESHOLD` overrides all.

Editing `synthetic_memory_qa.json` also moves the quality baseline and needs the same
re-record.

## Related

- [Methodology](./methodology.md).
- [Configuration reference](../reference/configuration.md) for the provider settings.
- [Tokens and grants](../guides/tokens-and-grants.md) for `loom mint-token`.
- [Langfuse integration](../features/integrations/langfuse.md).
