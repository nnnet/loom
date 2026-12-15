# Testing

Which suite a test belongs in, what each suite needs to run, how tests skip when their environment is missing, which gates CI enforces, and how to regenerate what they pin.

## The suites

| Suite                                           | Path                                                                 | Needs                                                                         | Run locally                                                    | In CI                                                          |
| ----------------------------------------------- | -------------------------------------------------------------------- | ----------------------------------------------------------------------------- | -------------------------------------------------------------- | -------------------------------------------------------------- |
| Unit                                            | `tests/unit/`                                                        | no external services; optional ClickHouse binary                              | `make test-unit` (also runs `pytest bench -q`)                 | `unit` in parts, random order; `unit-coverage`, coverage ≥ 40% |
| Bench harnesses                                 | `bench/` (its `test_*` files)                                        | nothing external                                                              | `pytest bench -q`                                              | `unit-coverage`                                                |
| Integration                                     | `tests/integration/`                                                 | a migrated ClickHouse and a running server                                    | `make test-integration` with `LOOM_BASE_URL`                   | `integration`                                                  |
| Analyzer corpus                                 | `tests/analyzer/`                                                    | a migrated ClickHouse (no server)                                             | `pytest tests/analyzer -q`                                     | `integration`                                                  |
| Code lanes corpus                               | `tests/code_lanes/`, gated by `tests/unit/test_code_lanes_corpus.py` | nothing external                                                              | `python -m tests.code_lanes.corpus`                            | `unit`                                                         |
| Dashboard                                       | `frontend/src/**/*.test.tsx`                                         | Node                                                                          | `npm --prefix frontend run test` (vitest, with axe)            | `frontend-vitest`                                              |
| Dashboard end to end                            | `frontend/e2e/*.spec.ts`                                             | Node, Chromium (`npx playwright install chromium`)                            | `npm --prefix frontend run e2e`                                | `frontend-e2e`                                                 |
| Plugin hooks                                    | `integrations/*/tests/*.test.mjs`                                    | Node                                                                          | `node --test integrations/claude-code-plugin/tests/*.test.mjs` | `agent-plugins`                                                |
| Python SDK adapters whose framework is an extra | `sdk/python/tests/`                                                  | `uv`; installs each adapter extra in its own venv under `.venv-sdk-adapters/` | `make test-sdk-adapters`                                       | `sdk-python-adapters`                                          |
| TypeScript SDK                                  | `sdk/typescript/`                                                    | Node                                                                          | `npm --prefix sdk/typescript run check`                        | `sdk-typescript`                                               |
| Rust SDK                                        | `sdk/rust/`                                                          | Rust and Cargo                                                                | `cargo test --manifest-path sdk/rust/Cargo.toml`               | `sdk-rust`, Rust 1.85.1 and stable                             |
| Go SDK                                          | `sdk/go/`                                                            | Go                                                                            | `cd sdk/go && go test ./...`                                   | `native SDK packages`: build, vet and race tests               |
| .NET SDK                                        | `sdk/dotnet/`                                                        | .NET LTS SDK                                                                  | `cd sdk/dotnet && DOTNET_ROLL_FORWARD=Major dotnet test`       | `native SDK packages`: tests and installed package             |
| Java SDK core                                   | `sdk/java/`                                                          | Java and Maven                                                                | `mvn -f sdk/java verify`                                       | `native SDK packages`: tests and jar consumer                  |
| Ruby SDK                                        | `sdk/ruby/`                                                          | Ruby and Bundler                                                              | `cd sdk/ruby && bundle install && bundle exec rake test`       | `native SDK packages`: tests and installed gem                 |
| Benchmarks and gates                            | `bench/*.py`, `make bench-*`                                         | a server with **real** providers                                              | [running benchmarks](../benchmarks/running.md)                 | never (the CI embedder is fake)                                |

**Why benchmarks stay out of CI.** CI runs with `LOOM_EMBEDDING_MODEL=fake-ngram-1024`
and `LOOM_LLM_PROVIDER=fake`, so a recall number there measures nothing about real
retrieval, and a green quality gate on fake embeddings is worse than no gate. Running
them in CI would need a paid provider secret in the repository. The gates
(`make bench-quick`, `bench-quality-gate`, `bench-code-intel`) are run by hand against a
deployment with real providers, before changing an extraction prompt, the default model
or the embedder.

## Unit tests

- **No database server.** Unit tests stub the client. The optional SQL tests use
  `clickhouse-local` and skip without its binary. Use the release that
  `dev/clickhouse_release.sh` resolves, as CI does; another release can have different
  codecs or query behavior. Server, replica and transport behavior belongs in the
  integration suite.
- **Random order, in parallel.** CI runs the suite with `-n auto -p randomly` on one
  worker process per core and prints the seed first, so a test must pass after any other
  and beside any other. [`tests/README.md`](../../tests/README.md#rules-every-test-keeps)
  has the rules and how to reproduce a failure from the seed and the log.
- **Async tests sleep with `await asyncio.sleep(...)`**, never `time.sleep`.
- **Wall-clock dates.** A fixture with a fixed date that a staleness check compares to
  `now()` passes until the date ages past the threshold. Pin the clock through the code's
  time seam instead of hard-coding a date the check reads against the wall clock.

A function that reads the document tables is listed in
`tests/unit/test_document_store_readers.py`, which walks every module of the server
outside the store packages for calls into the document stores. A new reader is listed
there as applying the bound on the copies of an assigned source nobody verified
([copies of a connection nobody verified](../architecture/document-sources.md#copies-of-a-connection-nobody-verified)),
or as exempt with one of the reasons the test names. A new store function is listed as
one that reads the tables or one that does not.

Keep CI's system tools beside the locked Python environment. Release-script tests, for
example, call `jq`. Record missing tools or an unsupported platform separately from a
failure introduced by the diff.

### CI failure locations

Python CI jobs that load the worker-status plugin annotate failed test modules. The
[`tests/_failure_annotations.py`](../../tests/_failure_annotations.py) (`emit_failed_module`)
includes the module path and an optional source line, without test names or captured values. Repeated failures
from the same module share one annotation.

Use the location to choose a module, then follow the
[failure reproduction instructions](../../tests/README.md#rules-every-test-keeps).
Annotations are bounded and require pytest to report a failed test. Collection errors
or a worker that exits before reporting a failure may have no module annotation;
inspect the job's startup and exit status in that case.

### Generated memory-domain checks

`tests/unit/test_memory_domain_generated.py` uses the dev-only Hypothesis dependency
for bounded checks over the real rollback and provenance helpers. Timestamp properties
compare integer nanoseconds with a separate calendar-based oracle, including dates
before the epoch, datetime boundaries, naive UTC and equivalent offset representations.
The lifecycle state machine compares plans with versioned snapshots through writes,
tombstones, hard-erased heads and rollbacks. Repeated keys vary agent, user and session
identity. Caller declarations can lower provenance but cannot claim a server class.

The generated examples are deterministic, the example database is disabled and failures
print a minimized example with a replay blob. The lifecycle run has 35 examples of at
most 25 steps; other properties have at most 60 examples. These checks require no service,
provider, network call or account. Run only this module with the locked dev environment:

```bash
uv run --extra dev python -m unittest tests.unit.test_memory_domain_generated
```

Keep the failing example as an explicit regression. To replay a reported blob during a
repair, use Hypothesis's printed `@reproduce_failure` decorator with the same locked
Hypothesis version. The state machine receives already scoped rows: it tests identity
preservation and erased-head safety, not transport authorization or database isolation.
Those contracts still require the existing integration suites.

### Native worker diagnostics

The third unit part requests native worker diagnostics for local workers. Their interpreter,
arguments, environment, parallelism, random seed, coverage and timeout settings stay
the same. The launcher preserves normal exit codes and terminal signals separately.
A bounded anonymous channel carries the terminal result independently of artifact
storage; a failed diagnostic file write does not replace that result.
GDB is a CI test tool; it is not a server dependency. The controlled transport check is
`python -m tests.unit.test_native_worker --mechanism`.

`-p tests._worker_status --native-worker-signatures` opts into this collection on Linux
with GDB, a zero core-size limit and no piped core-dump handler. On the disposable
GitHub-hosted Linux VM, the third unit part selects a nonpiped core pattern after
checking the runner identity and absence of a job container. Each diagnostic command
also restricts its own soft core-size limit to zero. Local and self-hosted runners
receive no policy setup. A piped handler, unreadable core configuration, missing
prerequisites or a tracing refusal stop startup. No tracing policy or capability
changes are made. Each helper sets its own parent-death signal so
forced launcher termination also stops its debugger and worker. Registrations never
authorize controller signals to another process.

A piped-handler refusal records a bounded kernel identity in the job log. The pytest
wrapper also writes that record beside its worker status artifact. Custom kernel
release suffixes are hashed. This metadata identifies a candidate build; it does not
prove its dump behavior or authorize diagnostic execution.

Session artifacts under `.pytest_cache/worker-status/` contain bounded native
PCs, symbols, module identities and offsets for up to eight threads and 24 frames per
thread. Up to eight observed fatal-signal stops are retained. A stop may be handled by
the worker; the separate terminal result records whether it eventually exited or died
from a signal. A bounded fault-thread summary also appears in the job log. Missing
symbols or mappings remain unresolved. CI retains these sanitized records in its
existing test artifacts. Raw debugger output is discarded; core dumps,
arguments, locals, environment values and memory bytes are not collected.

## Integration tests

The integration suite runs against a live server, the way CI's `integration` job does:

```bash
uv pip install --python .venv/bin/python --no-deps -e ./source_worker   # a test imports it
bash dev/ci_start_clickhouse.sh                      # or the dev stack's ClickHouse
make migrate
LOOM_INSTANCE_LABEL=dev:$USER:tests LOOM_BACKGROUND_WORKERS=off make server &
LOOM_BASE_URL=http://localhost:7777 make test-integration
```

- `tests/conftest.py` loads the repository's `.env` into the test process (filling only
  missing variables), so the tests and the server pick the same providers: rows written
  under one embedder are invisible to reads under another.
- Each test gets a wildcard-org writer token in `LOOM_API_KEY` unless you exported one
  (the `agent` fixture uses it), and the `mint_test_token` fixture mints a token for a
  test's own org. Both sign with the test process's `LOOM_JWT_SECRET`, which must match
  the server's.
- Run the server with `LOOM_BACKGROUND_WORKERS=off`: tests that exercise a worker call its
  `run_pass` in-process against their own namespace, and a live supervisor's workers have
  no namespace filter and would drain those tests' rows. A worker whose pass takes one item
  of a queue every tenant shares, such as `knowledge_ingest`, is exercised by running the
  test's own item as a pass runs one (`ingest_run.take_and_run`).
- `tests/integration/test_write_statement_shapes.py` compares the ClickHouse statements
  of the memory and knowledge writes it lists (`WRITES`), and of the reads it sends with
  no time field (`READS`), with the files under `tests/snapshots/mode_shapes/`, one
  folder for each storage authority: after a change to one of those statements, run
  `make write-shapes` against a server from the changed tree under each authority, and
  commit the rewritten files with the change. Start that server from the virtualenv that
  `uv sync --locked` builds: clickhouse-connect renders some inserts itself, and another
  version of it renders those inserts differently. Against a server that lists no code
  repository (`code.repos`), each case and `make write-shapes` fail with one message and
  write no file: `memory.search` reads a hit's code links only where a repository is
  configured. CI's servers have one through `LOOM_CODE_ORG`, `LOOM_CODE_NAMESPACE` and
  `LOOM_CODE_REPO` (`.github/workflows/ci.yml`); start the server with the same three.
  Under the Postgres authority, start it with `LOOM_CH_LOG_COMMENT_SEQ_SITE=true` too:
  the test then checks each KeeperMap statement, FINAL read and sequential read against
  the entries of `tests/mode_shapes.py`, and a change that takes one off a request path
  deletes its entry
  ([no impact between modes](../architecture/storage-authority.md#no-impact-between-modes)).
- `tests/integration/test_document_object_store_live.py` also needs an S3-compatible store
  in `LOOM_TEST_S3_ENDPOINT` (CI runs a local one, see `.github/workflows/ci.yml`) and
  skips without it.
- The publishing tests in `tests/integration/test_knowledge_ingest_live.py` run their own
  job, which sends originals to a document extractor: they need one routed for SQL and TOML
  (`LOOM_DOCUMENT_EXTRACTOR_URL` or `LOOM_DOCUMENT_EXTRACTORS_JSON`, with its token; see
  the [configuration reference](../reference/configuration.md)), and skip without one.
  `tests/integration/test_knowledge_inspect_ingest.py` also asserts, through
  `knowledge.inspect`, that the server has one configured, so give the server the same
  settings. CI starts the reference extractor before each part's server
  (`.github/workflows/ci.yml`; [running it](../../extractor/README.md)).
- `tests/integration/test_assigned_source_turn.py` imports the source worker package and
  fails at collection without it, so that a missing install is never a skip; a collection
  error ends the session before any test runs. The first command above installs the
  package beside the server, as CI's job does, and editable, so that the test runs the
  code under `source_worker/` as it is. `uv sync` removes the install: run the command
  again after one.
- `tests/integration/test_pg_authority.py` needs a server of the Postgres authority: start
  Postgres with `dev/ci_start_postgres.sh`, run `make migrate`, and set
  `LOOM_STORAGE_AUTHORITY=postgres` and
  `LOOM_PG_DSN=postgres://loom:loomdev@localhost:5432/loom` (the script's database;
  `LOOM_PG_HOST_PORT` moves the port) for both the server and pytest, since its tests also
  run the authority's code in the test process. A Postgres started with
  `LOOM_PG_STANDBY=0` (no synchronous standby) needs `LOOM_PG_STANDBY=0` in pytest's
  environment too, so the standby health test skips. Export `LOOM_PG_DSN` for pytest, not
  only in `.env`: the fixtures read the environment. A run whose settings say
  `LOOM_STORAGE_AUTHORITY=postgres` and whose environment has no `LOOM_PG_DSN` stops at
  start with an error that says so. A server given a longer
  `LOOM_PG_PUBLISH_LEASE_SECONDS`, `LOOM_PG_DELIVERY_LEASE_SECONDS` or
  `LOOM_CH_TIMEOUT_WRITE_S` needs it in pytest's environment too: the raw-HTTP `call`
  fixtures that redact derive their timeout from them
  (`tests/integration/_publisher_wait.py`); the tests that redact through an SDK keep the
  SDK's own timeout for the call.
  Against a ClickHouse-authority server all but the tests that use the API alone skip.
  Two tests read the six reports of a namespace (`namespace.audit`, `namespace.validate`,
  `namespace.worklist`, `namespace.inventory`, `namespace.tune`, `curator.status`) across
  an authority failover. The session cut
  (`test_reports_answer_or_refuse_while_the_authoritys_sessions_are_cut_and_recover`)
  is in this file and runs under both profiles of CI's Postgres job: it ends every
  client session of the test database but its own, so it needs a database no other test
  run uses at the same time. The lost revisions
  (`test_no_report_names_a_revision_the_authority_lost_before_or_after_the_reconcile`
  and the test of the reads beside it) are in `tests/integration/test_restore_reconcile.py`,
  because they run `loom reconcile`, which acts on the whole deployment: CI runs that
  file and `tests/integration/test_worker_restore_reconcile.py` (the drills over worker
  sources) apart from the rest, in file order (`pytest -p no:randomly`), as the last
  step of each storage part, over that part's database.
- `tests/integration/test_pg_clickhouse_live_ch.py` reads the
  [SQL surface](../reference/sql-surface.md) from a Postgres with `pg_clickhouse`: start
  one with `dev/ci_start_pg_clickhouse.sh` (host network, port 5433, so a Linux Docker host:
  the container reaches the ClickHouse published on 127.0.0.1; `LOOM_PGCH_POSTGRES` and
  `LOOM_PGCH_VERSION` pick the image), and set
  `LOOM_PGCH_DSN=postgres://app:appdev@127.0.0.1:5433/app` beside the `LOOM_CH_*` of that
  ClickHouse. It skips without them. Remove the container afterwards
  (`docker rm -f -v loom-pgch`, or your `LOOM_PGCH_CONTAINER`).
- `tests/integration/test_assistant_history.py` asks the assistant a question, so it runs
  only with `LOOM_TEST_ASSISTANT_OFFLINE=1` in pytest's environment: the caller's
  statement that the server answers with its offline provider, which calls no model.
  Start that server with `LOOM_AUTH_REQUIRED=true`, `LOOM_ASSISTANT_ENABLED=true` and
  `LOOM_ASSISTANT_PROVIDER=fake`. Without the switch the test skips; with it, a server
  that answers with another model fails the test. CI's isolation gates part runs it
  against its auth-on server, which runs the assistant on its offline provider.
- `tests/integration/test_cross_principal_leakage.py` keeps a core list of reads it must
  exercise with a well-formed body. Among them are `namespace.inventory`,
  `namespace.audit`, `mentor.brief`, `curator.status` and `facts.path`, each with a
  positive control: the seeded namespace's administrator reads the canary through the body
  the suite sends as another tenant.
- CI sets `LOOM_LATENCY_BUDGET_MULTIPLIER=10`: shared runners are noisy enough that the
  default per-op budgets fire violations.
- Tests that depend on self-signup skip in CI, which has no `LOOM_SELF_SIGNUP=open`; prefer
  minted tokens.
- **Tiers.** `tests/integration/conftest.py` registers four markers a quick local pass can
  deselect (`-m "not slow and not destructive"`); CI runs the whole directory, in parts
  (below). `slow` spends wall clock on purpose (lease lapses, retry exhaustion),
  `destructive` stops merges, runs `OPTIMIZE` or deletes whole scopes, `provider` needs a
  real embedder or LLM and skips on the fakes, `recovery` drives a failure and the path
  back from it.
- **The oldest release.** The parts run on the release `latest` names. The
  `integration-oldest` job starts the newest patch release of the oldest minor Loom runs
  on ([ClickHouse requirements](../operations/deployment.md#clickhouse-requirements)),
  migrates it from empty, boots the server with a numbered part's settings and runs
  `pytest tests/integration -m oldest_clickhouse`. It starts no reference extractor,
  end-user issuer or S3 store, so a marked file needs none of them.
  `bash dev/clickhouse_release.sh oldest` prints that image; it reads the minor from
  `MIN_VERSION` in `server/core/schema/preflight.py`. Mark a file
  `pytestmark = pytest.mark.oldest_clickhouse` when it asserts something ClickHouse
  answers differently by release: what a projection or an index holds after a delete or
  a merge, a statement, setting or grant an older release refuses, a plan, a measured
  read. A file that only names a release in a comment is not marked, and a marked file
  still runs in its part. To reproduce a failure, start that image with
  `LOOM_CLICKHOUSE_IMAGE` set for `dev/ci_start_clickhouse.sh`, migrate it and run the
  marked cases against a server on it. The job does not run `make schema-check`:
  `schemas/schema.sql` is dumped on the release `latest` names, and the oldest release
  lacks a table setting and a codec that dump names, so its own dump differs.
- **Parts.** `LOOM_TEST_SHARD=k/n` collects only the test files of the k-th of n parts. A
  part holds whole files, so a module fixture is built in one part only. Files are dealt
  by the seconds `tests/shard_weights.json` records for each, and a file it does not list
  by its count of test functions times the recorded seconds per test function, or one
  second each when nothing is recorded for the suite (`tests/_shards.py`). The committed
  weights list unit and integration files, so a file added since the last refresh is the
  one dealt by its test count. CI splits the suite into eight parts, each on its own stack,
  beside the isolation gates part; a failure in part k reproduces with
  `LOOM_TEST_SHARD=k/8 make test-integration`. The Postgres storage profile runs in four
  parts the same way, dealt by `tests/shard_weights_postgres.json`
  (`LOOM_TEST_SHARD_WEIGHTS` names it), since its files take other seconds under the
  Postgres authority than in the integration parts. A part splits the files pytest is
  given, so a failure in storage part k reproduces with the storage step's file list and
  `LOOM_TEST_SHARD=k/4 LOOM_TEST_SHARD_WEIGHTS=tests/shard_weights_postgres.json`.
- **Weights.** Each unit part, each numbered integration part and each Postgres storage
  part uploads its JUnit report, also when a test failed. The `shard-weights` job merges
  the unit and integration reports into `tests/shard_weights.json`
  (`python -m tests._shards <junit xml>...`) and the Postgres 18 storage parts' reports
  into `tests/shard_weights_postgres.json` (the same command with
  `LOOM_TEST_SHARD_WEIGHTS=tests/shard_weights_postgres.json`), and uploads both files as
  the `shard-weights` artifact: the seconds of every file a report names, the committed
  seconds of a file no report names (so a merge without a part's report keeps that part's
  files' weights), and no entry for a file that no longer exists. The job runs after a failed part and
  does not run in a cancelled run. To refresh the weights, download the `shard-weights`
  artifact of a run on `main`, or on the branch that adds the files, in which every part
  finished and commit its files under `tests/`. When no recent run finished every
  integration part, merge run by run. For each run, oldest first, run the command over
  the `junit-integration-k` reports of the parts that finished, so each file takes the
  seconds of the newest run that measured it. A part cancelled at its limit can leave a
  report that stops inside a file. Then run it over the newest run's `junit-unit-k`
  reports, in its `coverage-unit-k` artifacts.
- **Failure diagnostics.** A failing test's report carries its last 25 Loom requests
  (method, URL, status, `X-Request-Id`, latency) with JWTs, bearer tokens and secrets
  redacted, so the matching server log line can be found by request id.
- **Cleanup.** `unique_org(label)` (`tests/integration/_resources.py`) mints
  `it-<label>-<8 hex>`. At session end every row of every minted org is deleted from each
  table with an `org` column and the residue is counted; residue fails the run.
  `LOOM_IT_KEEP_ROWS=1` keeps the rows for debugging. A test that writes a source
  registry row for a source worker names its org to the `worker_source_org` fixture, which
  deletes those rows when the test ends: after a ClickHouse restore `loom reconcile`
  removes a registration whose account Postgres does not hold and refuses a worker row no
  account can vouch for, and the restore drills run before the purge. A connected source
  row a test writes
  by hand carries a connection id of its own, minted as an account's is
  (`connected_accounts._next_connection`): the reconcile's connected-account cleanup stops
  on any other.

### Against Loom Lite

`make test-integration-lite` runs the suite against [Loom Lite](../architecture/loom-lite.md)
from source, with the chdb-core release Lite pins installed (`server.core.chdb.MIN_CHDB_CORE`;
a build of it before it is on PyPI). `ARGS` replaces the pytest arguments:

```bash
make test-integration-lite
make test-integration-lite ARGS="tests/integration/test_memory_get.py -q"
```

chDB lets one process open a data directory, so the test process cannot open the Lite
server's store beside it. `tests/integration/_lite_server.py` runs, in one process, the
Lite app (`LOOM_STORAGE=chdb`, uvicorn on `127.0.0.1`) and a ClickHouse HTTP endpoint
over the same engine, and points the tests' `LOOM_CH_*` at that endpoint. The tests'
own reads, purges and in-process handlers then reach Lite's store with no fixture
changed; requests to the server go through Lite's own chDB transport. The endpoint:

- listens on `127.0.0.1` alone and takes one login, the random password the run made;
  another user, a role or a bearer token is refused with `AUTHENTICATION_FAILED`, as Lite
  refuses a statement sent with another user's login;
- runs each request on a fresh connection to the engine and drops the settings Lite's chDB
  client drops (sessions, query ids, compression flags), so it does no better than Lite;
- loads external data as temporary tables, as `server.core.chdb.AsyncChdbClient` does;
- starts each connection with a server's `session_timezone = 'UTC'` and
  `mutations_sync = 0`, and keeps the statements that stand in for the request's
  settings and external data out of `system.query_log`.

The run starts the reference extractor, gives both processes the integration job's
environment (fake providers, `LOOM_BACKGROUND_WORKERS=off`, the assistant off, sign-up
off) and sets `LOOM_IT_LITE=1` in pytest's. Under it a test marked `lite_differs(reason)`
skips with that reason: it needs what Lite does not have by design (an analyst or reader
ClickHouse user, `EXECUTE AS`, a second writer process killed mid-insert, replicas, an
asynchronous insert queue). Postgres-authority tests skip: the harness gives pytest no
`LOOM_PG_*` or `LOOM_ROUTER_PG_*` variable, no storage authority and no dotenv or settings
file. While the installed chdb-core reports a zero `serverUUID()`, the harness passes that
one preflight check in its own process and the session-protection proof reads no latch
there. A second Loom process on the store gets no such pass, and its proof refuses: the
run then also sets `LOOM_IT_LITE_ZERO_SERVER_UUID=1`, and a test marked
`lite_zero_server_uuid`, one that starts such a process, skips. `--keep` (`python -m
tests.integration._lite_server --keep ...`) keeps the directory with `server.log`,
`extractor.log` and the data. The `lite` workflow runs it as `pytest integration on Lite`
on a manual dispatch only; it is not a required check.

## Concurrent write regressions

Pause a writer after its head read and after its final admission check. Complete a
competing write from a second client before releasing each pause. Read the winning row
back and compare every field, including its version. Keep an unchanged-head case beside
each contended case, and run the interleaving against a private migrated database.

Include competing rows with different content at the same numeric version. A matching
version alone does not prove that the head is unchanged.

Admission tests cover the derived effects too. A definite refusal before a memory send
leaves its search documents and existing search data unchanged. Test known commits and
uncertain sends separately: privacy cleanup and lease retention depend on whether a send
may have committed. Preserve the original backend exception, including cancellation.

Pause fence release after the database acknowledges a write, then cancel the caller or
fail the release. Verify that every owed audit receipt, announcement and privacy cleanup
still completes: a release failure cannot undo the committed row.

Exercise the largest supported batch with nonzero control store latency and a small
connection pool. Check acquisition and release under partial failure and cancellation.
Every acquired holder must be released or retained for the documented uncertain-send
bound. Include restore batches, whose supported size can exceed a single request batch.
Use the clock seam for deadline cases.

Prefer stateless fast paths over retaining private derived strings. If an optimization
needs a process cache, bound its size and retention. Test erasure across replicas as well
as warm-cache results, including private text retained in cache keys.

Cover the documented [rolling-upgrade overlap](../architecture/rolling-upgrades.md) as
well as writers that all use the same protocol. Record which interleavings a protocol
protects and the operator steps required to reach that guarantee.

## Worker progress regressions

Use consecutive passes in the same process for boundary events and late usage. These
cases exercise the process watermark. Also test restarts and handovers: begin with fresh
worker process state and resume through the supervisor and persisted
`loom.worker_status`. Check the saved cursor after a partial pass and after a completed
scan to exercise the supervisor's persistence rules.

Include these boundaries:

- More identities sharing one timestamp than fit in a batch, including a pass stopped
  by its time budget.
- An event that becomes visible in the boundary second after the totals read, for both
  short and full batches.
- A completed scan followed by late usage or a stale winning version behind its former
  cursor.
- The longest supported identity through the persisted cursor's size limit.
- Totals beyond a destination counter's integer range. Reconciliation and writes must
  compare the same capped target, so a saturated counter cannot starve later work.

Absolute counter targets must remain idempotent when a boundary is folded again.

## Framework adapters

The SDK adapters whose framework is an SDK extra keep their framework out of `uv.lock`, so
`make test-sdk-adapters` installs each in a venv of its own under `.venv-sdk-adapters/`
(two frameworks may pin one package incompatibly) for their unit tests
(`sdk/python/tests/test_<module>.py`); `make test-sdk-adapter-<extra>` runs one. Their
integration tests (`tests/integration/test_sdk_<framework>_*.py`) skip without the
framework; to run them, install the extra's requirements into `.venv`
(`uv pip install --python .venv/bin/python -r <(python scripts/gates/sdk_extra_requirements.py langchain)`)
and run them against a server as in [integration tests](#integration-tests). `uv sync`
removes the framework again.

`sdk-python-adapters` runs that target twice. Python 3.12 installs the newest release
each extra allows. Python 3.11 installs every direct requirement, including the extra,
at its lower bound. A Haystack release inside `haystack-ai>=3.5,<4` is installed on
the next run. The extras are not in `uv.lock`.

## How tests skip

A test whose environment is missing skips with a reason; it never fails for a missing
variable. Use `os.environ.get(...) or pytest.skip(...)`, never `os.environ[...]`. The
shared fixtures follow the rule: `control_plane_url` skips without `LOOM_BASE_URL`. A
set `LOOM_BASE_URL` that does not answer 200 on `/v1/health` is a broken server, not a
missing one, and fails the test with the URL and the error.
`require_real_embedder` skips a search-quality test on a server running the fake embedder.
The analyzer suite (`migrated_ch`) skips, with the address and the fix in the reason, when
no ClickHouse answers at `LOOM_CH_*` or the target is behind on migrations, and fails
under `CI`, where the job starts one and runs migrations first.

## The analyzer statement corpus

Loom's ClickHouse statements are Python strings built by many builders under many flags.
Unit stubs accept any string, so an alias that shadows a filtered column, a CTE read
without its `WITH`, an outer alias used inside a subquery, or a parameter type the driver
cannot bind reaches a server as a leg that fails open: missing rows, not an error.
`tests/analyzer/` drives every builder across its axes, deduplicates the statements by
shape, and runs each through `EXPLAIN QUERY TREE` against the migrated, empty tables,
which rejects all of those in milliseconds. `shapes.txt` is the committed review surface:
a pull request that changes a statement's shape shows the new head in its diff.

```bash
pytest tests/analyzer -q                              # what CI runs
python -m tests.analyzer.corpus --write               # regenerate shapes.txt (review the diff)
python -m tests.analyzer.corpus --case erasure --errors
```

The [analyzer README](../../tests/analyzer/README.md) covers the case format, the
migrated-target requirement and importing production shapes captured with
`LOOM_CH_CAPTURE_STATEMENTS`.

### SQL write assertions

Real-row tests check values as well as statement resolution. Compare the complete
winning row through the production identity predicate and `FINAL`. An isolated fixture
can also read a full `FINAL` snapshot and select its row in Python.

If a filtered read disagrees with that snapshot, compare its `PREWHERE` plan on the same
ClickHouse release before changing the writer. A key-only filter can take a different
patch part read path from the production full identity predicate. Keep the complete
field comparison, and verify that the original write bug still fails under the chosen
readback.

## CI gates

Most gates are unit tests, so `make test-unit` runs them; the rest are `make lint` steps.
Each names what to run when it fails.

| Gate                            | Where                                                                                         | Fails when                                                                                                                                                                                                                                                                   |
| ------------------------------- | --------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Public copy                     | `tests/unit/test_public_copy.py`                                                              | the tree names an adjacent product, a person, an internal host or namespace, cites a paper or a design record; public pages name a competitor                                                                                                                                |
| Doc links                       | `tests/unit/test_doc_links.py`                                                                | a relative link or `#anchor` in the root Markdown, `docs/` or the integration READMEs does not resolve                                                                                                                                                                       |
| Settings reference              | `tests/unit/test_settings_reference.py`, `settings_reference.py --check`                      | the generated configuration reference differs from the settings sources, or a field has no row                                                                                                                                                                               |
| Docs reference                  | `tests/unit/test_docs_reference.py`, `docs_reference.py --check` (`make lint`)                | a generated region under `docs/reference/` is stale, or an op or renderer has no row                                                                                                                                                                                         |
| Stock env matches docs          | `tests/unit/test_stock_env_matches_docs.py`                                                   | the quickstart's stated stock `.env` values drift from `.env.example`, or a documented compose command lacks `--env-file .env`                                                                                                                                               |
| Function length                 | `scripts/gates/function_length_gate.py` (lint)                                                | a file gains an oversized function, or a listed function grows past its baseline                                                                                                                                                                                             |
| mypy ratchet                    | `scripts/gates/mypy_gate.py` (`make typecheck`)                                               | any file has more strict-mypy errors than `scripts/gates/mypy_baseline.json`                                                                                                                                                                                                 |
| Secrets                         | `scripts/gates/check_no_secrets.py` (lint), `tests/unit/test_no_secrets_guard.py`             | a tracked file carries a credential-shaped value                                                                                                                                                                                                                             |
| Dashboard accessibility         | `biome lint frontend/src` (`make lint`, CI job `format`)                                      | a dashboard `.tsx` adds an accessibility violation                                                                                                                                                                                                                           |
| Cross-principal leakage         | `tests/integration/test_cross_principal_leakage.py`                                           | a read op, driven as another tenant, returns a canary nonce or a 500, or a core read is not exercised, or a read op the gate refuses a token scoped to namespaces is not listed by name; bodies come from each op's input model, so a new read op is probed the day it lands |
| Worker registry snapshot        | `tests/unit/test_worker_registry_snapshot.py`, `snapshots/worker_registry.json`               | the enabled worker set, order, cadence or deadline changes under the `defaults`, `all_on`, `production` or `postgres_cell` profile                                                                                                                                           |
| Worker registry parity          | `tests/unit/test_worker_registry_parity.py`                                                   | the workers `/v1/admin/workers.status` lists and the ones the supervisor runs in the ClickHouse and Postgres cell modes together differ                                                                                                                                      |
| Migrations additive             | `tests/unit/test_migrations_additive.py`                                                      | a migration drops or renames a table or column, or exchanges tables outside a declared rebuild                                                                                                                                                                               |
| Migration numbers               | `tests/unit/test_migration_numeric_order.py`                                                  | two migration files share a number                                                                                                                                                                                                                                           |
| Schema check                    | `schema-check` job: strict dry run, then `make schema-check`                                  | the ledger holds a file the repository lacks, or `schemas/schema.sql` differs from a replay of every migration                                                                                                                                                               |
| CLI surface snapshot            | `tests/unit/test_cli_surface_snapshot.py`, `snapshots/cli_tree.json`, `cli_help.json`         | any `loom` parser, argument, default or `--help` text changes                                                                                                                                                                                                                |
| Op reach census                 | `tests/unit/test_op_reach_census.py`, `op_reach_census.py --check`                            | an op has no reach path other than raw HTTP and is not experimental, an op has neither a dashboard call site nor an entry in `server/operations/dashboard.py`, or `reach_manifest.py` is stale                                                                               |
| Op surfaces                     | `tests/unit/test_op_surfaces.py`                                                              | an op's MCP routing, its hidden-op refusal or its entry in `server/operations/dashboard.py` disagrees with its reach                                                                                                                                                         |
| MCP listing budget              | `tests/unit/test_mcp_listing_budget.py`                                                       | the default `tools/list` grows past its token ceiling or points a model at a tool it cannot call                                                                                                                                                                             |
| Settings access                 | `tests/unit/test_settings_attribute_access.py`                                                | code reads a setting with `getattr(settings, "<field>", default)`                                                                                                                                                                                                            |
| Generated SDK and plugin copies | `sdk_py_gen.py`, `sdk_ts_gen.py`, `agent_plugin_sync.py`, `served_skills.py` `--check` (lint) | a generated file differs from its source ([code generation](./code-generation.md))                                                                                                                                                                                           |
| Formatting                      | `format` job, plus `ruff format --check` in `lint` (`make format-check` locally)              | ruff, Biome, Prettier, Taplo or shfmt would change a file                                                                                                                                                                                                                    |

To regenerate a snapshot for an intended change:

```bash
LOOM_UPDATE_CLI_SNAPSHOT=1 python -m pytest tests/unit/test_cli_surface_snapshot.py
LOOM_UPDATE_WORKER_SNAPSHOT=1 python -m pytest tests/unit/test_worker_registry_snapshot.py
python scripts/gates/function_length_gate.py --update   # only ever lowers the baselines
python scripts/gates/mypy_gate.py --update
```

A ratchet baseline never rises: `--update` writes only lower counts, so debt cannot move
between files.

## The CI workflow

`.github/workflows/ci.yml` runs on every pull request into `main` or a `release/X.Y` line
and on pushes to either, with Python 3.12 (`sdk-python-package` adds other versions) and
Node 22. A newer push to a pull request cancels that pull request's running workflow; every
push to `main` or a release line runs to completion in its own concurrency group, so a
failure on one merge commit is never hidden by the next. Every action is pinned to a full
commit SHA (its version in a comment), and the workflow grants its jobs read-only
repository access (`permissions: contents: read`).

| Job                    | Runs                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `clickhouse`           | resolves the ClickHouse release `dev/clickhouse_release.sh` names, so `unit`, `schema-check` and `integration` test the same one, and the newest patch release of the oldest minor Loom runs on, for `integration-oldest`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `lint`                 | `ruff check`, `ruff format --check`, the `--check` of `sdk_py_gen.py`, `sdk_py_client_gen.py`, `sdk_py_admin_gen.py`, `agent_plugin_sync.py`, `standalone_skills.py`, `served_skills.py`, `settings_reference.py`, `settings_schema.py`, `docs_reference.py` and `op_reach_census.py`, `mypy --strict` on the SDK, the mypy ratchet, the function-length and secret gates                                                                                                                                                                                                                                                                                                                                                                                                            |
| `unit`                 | `pytest tests/unit` in six parts (`LOOM_TEST_SHARD`), each on its own runner, in random order on every core with coverage                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `unit-coverage`        | the parts' coverage combined (floor 40%) and the per-module floors, then `pytest bench` and the generic integration sample (`integrations/generic/test.sh`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `sandbox`              | the hostile repository-job sandbox suite under real bubblewrap, where a skip fails (`LOOM_TEST_REQUIRE_SANDBOX=1`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `schema-check`         | a fresh ClickHouse (`dev/ci_start_clickhouse.sh`), every migration, the strict dry run, `make schema-check`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `ts-typecheck`         | the dashboard build (`tsc -b` + Vite) and its bundle budget (`npm run budget`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `format`               | Biome, Prettier, Taplo and shfmt checks at pinned versions, and Biome's accessibility lint on `frontend/src`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `helm`                 | `helm lint --strict` and kubeconform on every overlay, kubeconform on `deploy/okf-sync/cronjob.yaml`, the values the chart must refuse, and `scripts/gates/helm_extractor_isolation.py`, `helm_metadata_egress.py`, `helm_assistant_isolation.py` and `helm_secret_name.py`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `agent-plugins`        | `node --test` for the plugin hooks and the grep shim, the Cursor hook sample (`integrations/cursor/test.sh`), a parse check of every hook, library and `bin/` helper script of both plugins and the shim, and a check that the grep shim's entry points are executable                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `frontend-vitest`      | vitest (unit, component, axe), in parts on separate runners                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `frontend-e2e`         | Playwright, in parts on separate runners                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `integration`          | parts, each with its own ClickHouse, migrations, reference extractor and booted server (fake providers, workers off): the numbered parts split `pytest tests/integration` (`LOOM_TEST_SHARD`), the isolation gates part the provider staging tests, the auth-on gates (a second server, with the assistant on its offline provider), the usage meter's cases (a third, enforcing the history policy) and `pytest tests/analyzer`                                                                                                                                                                                                                                                                                                                                                     |
| `integration-oldest`   | a ClickHouse of the oldest release Loom runs on, migrated from empty, a booted server in the posture of a numbered `integration` part, and `pytest tests/integration -m oldest_clickhouse`: the cases whose behaviour depends on the ClickHouse release                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `shard-weights`        | after the `unit`, `integration` and `integration-postgres` jobs, also when one failed, and not in a cancelled run: merges the unit and integration parts' JUnit reports into `tests/shard_weights.json` and the Postgres 18 storage parts' into `tests/shard_weights_postgres.json`, and uploads both as the `shard-weights` artifact, the seconds per test file, to commit when the parts drift apart                                                                                                                                                                                                                                                                                                                                                                               |
| `integration-postgres` | separate storage and authenticated-isolation profiles on Postgres 16 and 18 with a synchronous standby and `LOOM_STORAGE_AUTHORITY=postgres`. Storage covers memory, knowledge, idempotency, erasure, restored ids and durability in four parts (`LOOM_TEST_SHARD`, dealt by `tests/shard_weights_postgres.json`), each followed by the whole-database restore drills over its own database; the first part also runs the durability drills on private physical standbys. Isolation covers the auth-on gates. Every integration test that needs a Postgres runs in one of the job's pytest steps, and `tests/unit/test_storage_profile_census.py` fails when one is left out. Each job uses its own stores and keeps the 90-minute job limit ([Postgres](../operations/postgres.md)) |
| `tenant-isolation`     | `tests/integration/test_cross_principal_leakage.py` and `test_read_scope_isolation.py`, whole, against a server that requires auth, one check per mode: `tenant isolation (clickhouse)`, `(postgres-16)` and `(postgres-18)`, with integration-postgres's standby and pool caps, and `tenant isolation (chdb)` on Loom Lite (`tests/integration/_lite_server.py --auth`), which runs nothing until the chdb-core release Lite pins is on PyPI and the pull request that turns it on removes the `CHDB_CHECK` switch. No other job runs the two files, and `tests/unit/test_isolation_gate_census.py` fails when one does, when a check narrows them or runs with auth off, or when either file writes a store with its own SQL or inserts a memory row itself                        |
| `mixed-version`        | `scripts/gates/mixed_version.py`, twice: builds N-1 and N side by side on one ClickHouse. First N-1 is `HEAD~1` (on a pull request the first parent of its merge commit, the branch it targets as the merge was made; on a push the previous commit) and boots first. Then N-1 is a published release that starts on the schema N created (`--schema-from-head`): it serves beside N; creating its own schema, and N migrating it, are not checked                                                                                                                                                                                                                                                                                                                                   |
| `sdk-typescript`       | `sdk_ts_gen.py --check`, `npm run check` (lint, types, version, README examples, tests), `npm run check:dist`, then `npm run test:dist` and the Anthropic 1.11 band on Node 22.13.0                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `sdk-rust`             | dependency resolution with Rust-version fallback, `cargo fmt --check`, `cargo test --locked` (response, HTTP contract and documentation tests), `cargo clippy --locked --all-targets -- -D warnings`, `cargo doc --locked --no-deps` with warnings refused, `cargo package --locked` and packaged license verification; Rust 1.85.1 and stable                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `sdk-python-adapters`  | `make test-sdk-adapters`: for each adapter whose framework is an SDK extra, in a venv of its own with that framework, outside `uv.lock`, its tests and `mypy --strict` on its module and on the adapters that need no extra (`__init__.py`, `langgraph.py`, `strands.py`); on Python 3.12 at the newest release each extra allows, and on Python 3.11 with every direct requirement (the SDK's own, the extra's, pytest) at its lower bound                                                                                                                                                                                                                                                                                                                                          |
| `sdk-python-package`   | builds the SDK wheel with uv, installs it into a clean venv and runs `scripts/gates/sdk_wheel_smoke.py`, on Python 3.11, 3.12 and 3.14, plus 3.11 and 3.14 with every declared dependency at its lower bound                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |

`.github/workflows/plugin-platforms.yml` runs when a change touches `integrations/`, a
plugin marketplace, `.gitattributes` or the workflow itself: the plugin and grep-shim
suites on Linux (x86_64, arm64, Alpine), macOS (Apple silicon, Intel), Windows (x86_64,
arm64) and WSL 2 (Ubuntu, Node 18), then real Claude Code and Codex sessions with the
plugin installed from the checkout (`tests/e2e/agent-session.mjs` under the Claude Code
plugin: a local fake answers both the model API and Loom), also with the Claude Code
session's token only in `LOOM_API_KEY`, with `node` off the
agent's `PATH` on the Ubuntu and macOS runners, with no `node` at all (every hook fails
without blocking the turn) on the Ubuntu, macOS and Windows runners, and without Git Bash
on Windows.

`.github/workflows/codeql.yml` runs CodeQL on pull requests into `main` or a `release/X.Y`
line, on pushes to them, weekly and on demand: one `codeql (<language>)` check each for
Python, JavaScript/TypeScript and the workflows. Its findings are code scanning alerts
(the repository's Security tab), triaged by a maintainer; the checks block no merge. The
paths it leaves out, and why, are in the workflow's header.

`.github/workflows/scorecard.yml` runs the OpenSSF Scorecard checks on pushes to `main`,
weekly and on demand. It publishes the score the README badge shows and adds the findings
to code scanning; it does not run on pull requests and blocks no merge.

`npm --prefix docs run build` builds the documentation site from the
`docs/` package. The deployment configuration publishes the result at
`https://loom.clickhouse.com/docs/`.

Retarget a stacked pull request to `main` or a `release/X.Y` line before pushing its next
real change or required rebase. Editing the base alone does not trigger the default
`pull_request` activities: `opened`, `synchronize` or `reopened`. A merge conflict prevents
those PR checks from starting. Inspect mergeability when no checks follow a push.

## SDK transport properties

The TypeScript SDK suite includes `sdk/typescript/src/transport.property.test.ts`, which
uses `fast-check` to exercise the transport's origin binding, credential handling,
request-ID header boundary and caller cancellation around a shared provider token through
public requests. The suite runs a fixed number of trials per property (set in the test
file), bounds generated strings and uses mocked fetch and token providers. A failure is
shrunk to a minimal counterexample, and its seed and path replay it (below). It needs no
server, live credential or network access. Run it with:

```bash
npm --prefix sdk/typescript test -- src/transport.property.test.ts
```

The default seed is fixed for reproducible CI. Set `LOOM_FUZZ_SEED` to explore another seed.
On a failure, copy the reported seed and shrink path into `LOOM_FUZZ_SEED` and
`LOOM_FUZZ_PATH`, then select that property with Vitest's `-t` option to replay its
counterexample.

## Related

- [Local development](./local-development.md), [code generation](./code-generation.md),
  [migrations](./migrations.md)
- [Benchmarks methodology](../benchmarks/methodology.md)

## Native SDK package checks

The `native SDK packages` workflow runs the Go, Java core, .NET and Ruby SDK suites
on pull requests, main pushes and a weekly schedule. Each job requires executed tests
and writes their count to its summary. The Go job builds, vets and runs the HTTP tests
with the race detector. The other jobs build their package and load or compile an
independent consumer outside the source tree. Java adapter modules have their own
requirements and are not part of the core job.

Compiler and linter diagnostics follow each SDK's configuration:

| SDK       | Warning checks                                                                                                    | Configuration                                                                                                                                              |
| --------- | ----------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Go        | The native SDK workflow runs `go vet ./...`.                                                                      | [Native SDK workflow](../../.github/workflows/sdk-native.yml)                                                                                              |
| Java core | Compiler arguments enable `-Xlint:all` and `-Werror`.                                                             | [Compiler configuration](../../sdk/java/pom.xml)                                                                                                           |
| .NET      | Both projects enable `Nullable` and `TreatWarningsAsErrors`.                                                      | [Library](../../sdk/dotnet/src/ClickHouse.Loom/ClickHouse.Loom.csproj), [tests](../../sdk/dotnet/tests/ClickHouse.Loom.Tests/ClickHouse.Loom.Tests.csproj) |
| Ruby      | The native SDK workflow runs `bundle exec rake test`; the default `Rake::TestTask` settings enable Ruby warnings. | [Test task](../../sdk/ruby/Rakefile)                                                                                                                       |

Fix diagnostics in the affected component. Review its enabled checks and any scoped
exceptions when investigating warnings. The Python type-checking ratchet is described
in [CI gates](#ci-gates).

The Go job also runs the pinned vulnerability analyzer on production packages under
the selected Linux toolchain. Before scanning the SDK, it requires detection of a
known vulnerable call and its absence after that dependency is fixed in a temporary
control module. No control program is executed or added to the SDK dependencies.
The scan covers known reachable calls for that build; reflection, other build tags
and other supported Go versions need separate qualification.

The .NET job builds the unchanged target assembly and runs it on the supported LTS
runtime with explicit major-version roll-forward. Its isolated installation verifies
the selected SDK and runtime, without using preinstalled runner versions. This does not qualify the older
runtime or change the package target. Toolchains are selected in the workflow;
checks do not certify every SDK's declared minimum version or a published registry
package. Tests use their existing handler fakes or owned loopback servers. They need
no running Loom, database, provider credentials or paid service.

Pull requests have read-only tokens. A separate trusted-main job can create a failure
task for each SDK and append a comment when its success/failure state changes. A new
run alone does not add a comment. It executes no checked-out project code, publishes
no raw failure text and links to the native logs. Closed decisions and human-edited
bodies remain intact. Keep the task identity in its title or body; removing both
markers removes its association with the check. Security-sensitive reports use
[the private reporting route](../../SECURITY.md).

The publisher permits forty API calls, ten issue pages and fewer than a hundred
comments per task, with a five-minute job limit. It refuses exhausted pagination or
comment history instead of guessing a prior state. At most four tasks or status
comments can be written in one run. These bounds can defer diagnosis until the
publisher's own error is resolved; a successful SDK check does not close an issue
automatically.

## Workflow audit reporting

The workflow security findings workflow runs a bounded audit on pull requests, main
and release-branch pushes, and a weekly schedule. Pull-request jobs have read-only
contents access. Findings appear in the job summary and the escaped report log.

The scanner is pinned with a verified archive checksum. It checks workflow and
dependency-update configuration with the auditor persona, strict collection, no
configuration overrides and no ignored findings. Its offline mode disables scanner
network-context lookups; the job itself runs on GitHub. That mode does not establish
remote action identity, branch protection or every repository security setting.

The audit is report only. Findings do not make its exit status fail; scanner, collection
and reporting errors do. A green audit is not evidence that the repository has no
vulnerabilities. Ordinary repository checks still gate each change.

### Automatic maintenance tasks

Trusted main pushes and the weekly schedule automatically reconcile maintenance issues.
No manual triage or dispatch is required. The job uses its own trusted checkout and a
fresh scan. It publishes only when the audited commit is still the default-branch head. Its token
has contents read and issues write permissions. Pull-request jobs receive no issue
write permission.

Only low or informational observations from these maintenance rules can become public
issues:

| Rule                       | Task                                                          |
| -------------------------- | ------------------------------------------------------------- |
| `anonymous-definition`     | Name workflow and job definitions to clarify audit locations. |
| `superfluous-actions`      | Review an action that duplicates a runner tool.               |
| `undocumented-permissions` | Explain why an explicit permission is needed.                 |

Other rules and higher severity observations remain in the complete audit and are sent
by a separate trusted job to the existing code scanning view. That job has contents
read and security-events write permissions, without issue write access. The public
issue selector is not a scanner ignore or a claim that other findings are harmless.
Security-sensitive reports follow [the security policy](../../SECURITY.md); automation does not
send emails, publish exploit payloads or promise a bounty.

Issue snapshots include up to a hundred recent comment timeline entries per task. The
reporter reduces the page or comment window when the response exceeds its byte limit. It
defers a task if its last automated status is outside that window. If an edit removes
the only saved status, the reporter waits until a scan confirms the finding is absent.
Status follows comment creation time, with its full numeric identifier breaking ties;
a human edit to an older status cannot make it the latest automated state. Each task has a stable rule-and-path fingerprint. Line shifts, commit hashes and new
run links do not create another task or status comment. A changed observation count
or determination adds one status comment; absence and later reappearance also update
the latest status. Titles and issue bodies are never rewritten, issues are never
closed or reopened automatically, and an existing closed decision is preserved.
The complete identity fingerprint is retained in the title and body, including when a
finding disappears. Keep one marker when editing a managed task.
Removing both markers removes its association with the audit.

Publication uses one trusted concurrency group without canceling a running trusted
workflow. A newer pending main run can replace an older pending run; the remaining run
reconciles its complete current report. Each execution permits at most ten issue or
comment writes and forty API calls. The client stops starting requests after three
minutes; individual socket operations have ten-second timeouts, and each job has a
five-minute limit. Responses are bounded. Deferred work is counted in the job summary
and reconsidered automatically on the next trusted run. API refusals and incomplete
pagination fail the job; there is no retry or alternate credential.

### Audit qualification

Focused controls use an in-memory API to check deduplication, status transitions,
human edits, closed decisions, sensitive metadata exclusion, failure propagation,
write deferral and the trusted event/permission boundaries. They do not prove a live
token grant or native scheduler execution. The first merged trusted run must verify
actual issue and code scanning publication. Standard public runners and public-repository
code scanning use GitHub's included services; this workflow adds no app, account,
paid runner or provider.
