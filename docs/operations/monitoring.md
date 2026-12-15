# Monitoring

This page says what to watch. Loom reports on itself through four surfaces:

| Surface                         | Scope                                      |
| ------------------------------- | ------------------------------------------ |
| `/v1/health`, `loom doctor`     | one process                                |
| `ops.health`                    | deeper checks against ClickHouse           |
| OpenTelemetry metrics and spans | written to the same ClickHouse, or to OTLP |
| `loom.agent_events`             | the request ledger, one row per operation  |

Metric names and labels are catalogued in
[telemetry](../features/observability/telemetry.md).

## Running operator commands

Operator commands are `loom` subcommands. Run them inside a container, which has the
deployment's environment:

```bash
docker exec loom-server loom doctor            # web container
docker exec loom-workers loom code stats       # workers container (split deployments)
```

From a checkout, `pip install -e .` installs the same CLI; it reads `LOOM_*` from the
environment and `.env`. `loom <command> --help` documents every flag, and the
[CLI reference](../reference/cli.md) lists them all.

Org-wide views (cost across namespaces, `ops.health`) need `ORG_ADMIN` or
`PLATFORM_ADMIN`, which `LOOM_PLATFORM_ADMINS`, `LOOM_OIDC_PLATFORM_ADMIN_GROUP`, a bot
registered `--platform-admin` and `loom mint-token --platform-admin` confer
([roles](../concepts/identities-and-namespaces.md#roles)). The deployment-wide `/v1/admin/*`
routes need `PLATFORM_ADMIN`; `token.mint`, `namespace.adopt` and `claim_release` need
`ORG_ADMIN` in the org they act on. A namespace `admin` reaches none of them.

## Health checks

```mermaid
flowchart TD
  H["/v1/health (any process, no token)"] -->|"HTTP 200/503"| L["liveness: ClickHouse answers SELECT 1"]
  H -->|"body: status, problems, schema.pending"| R[readiness]
  D["loom doctor (CLI)"] -->|"same problems list"| R
  O["ops.health (ORG_ADMIN)"] --> X["ClickHouse parts, workers, stubs, contracts"]
```

### /v1/health

```bash
curl -s http://localhost:7777/v1/health | jq '{status, version, ch_ok, build_commit, schema, problems}'
curl -s 'http://localhost:7777/v1/health?include=workers' | jq '.workers_leader'
```

- **The HTTP status depends on ClickHouse only:** 200 when `SELECT 1` answers, 503 when
  it does not (`ch_error` names the error's kind; the text is in the server log). Use it
  as the liveness probe. A probe
  that reads only the status code (the image's healthcheck, a load balancer) then sees
  an outage instead of a 200 whose body it never parses.
- **`status`** is `degraded` when ClickHouse is down or any entry in `problems` has
  severity `error` other than `code_tier_failing`, which is about a repository's index,
  not the deployment; otherwise `ok`. A readiness check should also require
  `schema.pending` to be empty (the zero-downtime pair's swap does exactly this).
- **`problems`** is a list of `{code, severity, message, fix, source}`, worst first. The
  same list is printed by `loom doctor` and shown as the dashboard banner. `loom doctor`
  names each entry it lists in `code_tier_failing`, up to five (`code.repos` names the
  rest); a platform admin's token names each listed entry that is not restricted
  ([when a tier fails](./code-index-operations.md#when-a-tier-fails)).

| Problem code                              | Severity                                                                                            | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ----------------------------------------- | --------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `fake_embedder`, `fake_llm`               | warn (error with `LOOM_REQUIRE_REAL_PROVIDERS=true`)                                                | a fake provider is configured                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `embedder_key_missing`, `llm_key_missing` | warn (same)                                                                                         | a real provider is configured without its key; the process runs on the fake client                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `embedding_dim_mismatch`                  | error                                                                                               | the embedder returns a different width from `LOOM_EMBEDDING_DIM`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `coded_width_mismatch`                    | error                                                                                               | a coded vector column's width differs from what its writes carry; those writes fail                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `provider_failing:<name>`                 | error                                                                                               | the last call to that provider failed; clears on the next success                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `model_configuration_refused`             | error                                                                                               | the dashboard's saved model configuration fails the gateway check and is not applied; every data-plane request answers 503 `GATEWAY_REQUIRED` and the server is not ready until it is replaced                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `jwt_secret_empty`                        | error                                                                                               | tokens cannot be signed                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `dev_jwt_secret`                          | warn                                                                                                | the checked-in dev secret with auth on                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `config_drift`                            | error                                                                                               | this process's root secret or MUST_MATCH settings differ from the deployment's published configuration: it is not ready ([running N replicas](replicas.md))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `revocation_not_loaded`                   | error                                                                                               | auth on and this process never read `loom.revoked_tokens`: every bearer gets 503                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `revocation_stale`                        | warn                                                                                                | the revocation snapshot is older than max(300 s, 10 × `LOOM_JWT_REVOCATION_CACHE_TTL_SECONDS`): a token revoked since then still authenticates here                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `revocation_too_stale`                    | error                                                                                               | the snapshot is older than `LOOM_JWT_REVOCATION_MAX_STALE_SECONDS` (600 s): every bearer gets 503 until a refresh lands                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `pending_migrations`                      | error                                                                                               | the schema lacks migrations this build expects                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `instance_label_missing`                  | warn                                                                                                | a process outside the compose files has no `LOOM_INSTANCE_LABEL`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `workers_lease_absent`                    | warn, or info                                                                                       | warn: no process holds a live workers lease (a process with `LOOM_BACKGROUND_WORKERS=on` takes none, so this shows beside one; during a handover or a cold start it can show for one beat); info: this process runs no workers and has no recent lease read                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `workers_lease_unreachable`               | warn                                                                                                | this process could not ask ClickHouse for the workers lease; if every process says so, nothing runs the workers                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `workers_lease_given_up`                  | warn                                                                                                | this process released the workers lease and stopped contending (it is draining, or its workers child kept failing to start); another process takes them                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `otel_erasure_index`                      | warn                                                                                                | ClickStack metrics tables lack the index erasure needs ([maintenance](./maintenance.md#clickstack-erasure-index))                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `code_tier_failing`                       | warn (error when also `LOOM_CODE_TIER_FAILING_ERROR_LAG_COMMITS` behind; the fetch tier stays warn) | a code-index tier failed `LOOM_CODE_TIER_FAILING_WARN_PASSES` passes in a row or for `LOOM_CODE_TIER_FAILING_WARN_HOURS`; the fix names what its error kind needs ([when a tier fails](./code-index-operations.md#when-a-tier-fails)). It never degrades `status`; `loom.health.problems` carries it like any problem, so an alert on `severity="error"` there must exclude `code="code_tier_failing"`.                                                                                                                                                                                                                                                                                                                                                         |
| `code_repos_untriggered`                  | error                                                                                               | a repository is configured and nothing indexes it after a push: `LOOM_CODE_INGEST_ENABLED` is false, the worker ledger holds no `code_ingest` pass from the last day and `code.refresh` was never called for it. The message carries a count, no repository name ([trigger-only deployments](../features/code-index/freshness.md#trigger-only-deployments))                                                                                                                                                                                                                                                                                                                                                                                                     |
| `memory_links_behind`                     | warn                                                                                                | the [memory links](../concepts/memory.md#memories-linked-to-code) of that many repositories stayed at an older commit than the indexed head for longer than a link pass may take (its interval plus its deadline), as this process saw: memories linked there read their state as of that commit. A count, never which repository. Not reported with the link worker off, nor by `loom doctor`.                                                                                                                                                                                                                                                                                                                                                                 |
| `document_anchors_behind`                 | warn                                                                                                | the document anchors of that many repositories stayed at an older commit than the indexed head for longer than an anchor pass may take (its interval, its deadline and the 600 s the gate may wait for repository documents), as this process saw: sections there may be stale and not yet marked. A count, never which repository. Not reported with the anchor worker off.                                                                                                                                                                                                                                                                                                                                                                                    |
| `extractor_hidden_text_missing`           | warn                                                                                                | an extractor route that takes DOCX, HTML or PDF does not declare `hidden_text` in `GET /v1/capabilities`, named by its setting (never its URL) with those formats: the documents it extracts are not checked for hidden text, and text hidden in them reaches agents. Read from a snapshot a background loop refreshes; a service that did not answer is not reported. Not reported by `loom doctor`.                                                                                                                                                                                                                                                                                                                                                           |
| `audit_writes_dropped`                    | warn                                                                                                | this process could not write that many [audit rows](../features/observability/audit.md#limits-and-failure-modes): each operation succeeded and its row may be missing. The message names the total and up to five event types with their counts, never a tenant. The count is the answering process's own (`instance` names it) and stays until it restarts. It never degrades `status`. `loom doctor` on the host is another process and does not report it; `loom doctor --client` prints it from the server's answer. Workers in a child process (`LOOM_WORKERS_PROCESS=child`, the default) answer no `/v1/health`: that process's problem shows only as its `loom.health.problems` series (1 while open) and its count as its `loom.audit.dropped` series. |
| `out_of_date_checks_<cause>`              | info                                                                                                | out-of-date checks do not run, or run for merged PRs only, for that many repositories whose memories name a PR or issue, for one cause: `forge_unsupported`, `pr_history_off`, `link_worker_off`, `awaiting_first_index`, `forge_merged_only`, `no_github_token`, `added_without_token` or `issue_sync_off`. The fix names the setting the operator sets, or says there is nothing to do. A count, never which repository or forge host. A coverage switch left off is a configuration choice, so the problem never degrades `status` and the dashboard shows no banner for it. A repository not indexed on this Loom raises none: on a shared Loom that is the normal state of most repositories the coding plugins tag.                                       |

Other body fields: `providers` (per-provider call state), `fake_embedding`, `fake_llm`,
`providers_degraded`, `embedding_dim_mismatch`, `adaptive_thresholds` (the similarity
gates derived from the embedder, with `calibration_hash` — equal on every replica serving
the same gates — and `source`: `shared` or this replica's own `probe`), `ratelimit.backend` (`shared` or
`per-process`), and `mode` (`ch`, plus `langfuse` and `clickstack` when
configured). `?include=` accepts the subsystems [the HTTP
reference](../reference/http-api.md) lists (`capacity` answers only an unscoped platform
admin); each subsystem is reported on its own and only ClickHouse decides the HTTP status.

### loom doctor

`loom doctor` runs its checks (`python_version`, `settings_load`, `jwt_secret`,
`clickhouse_reachable`, `otel_erasure_index`, `llm_provider`), then prints the
`problems` list as `problem:<code>` lines. Every check is reported before it exits; the
exit code is 1 when any line is `FAIL`. `--json` prints `{ok, checks, problems}`. With
`LOOM_CELL` set and ClickHouse reachable it also runs the [cell](../architecture/cells.md) checks
(`cell_state`, `cell_marker`, `cell_marker_everywhere`, `cell_triggers`), graded `WARN`
at most, and `cell_deployment`, `FAIL` when the deployment check refuses
(`LOOM_STORAGE_AUTHORITY` not `postgres`, no `LOOM_PG_DSN`, another recorded authority or
deployment, or ClickHouse access denied). With code intelligence on and ClickHouse
reachable it also reads the failing code-index tiers, and grades with the deployment's
runtime overrides; `problem:code_tier_failing` is at most `WARN`, as it never degrades
`status`. The same read finds why out-of-date checks do not run for some repositories:
each `problem:out_of_date_checks_<cause>` is a `PASS` line whose detail starts
`(optional)`, names up to five of the repositories and the forge hosts, and gives the fix
as `set <setting>`. With ClickHouse reachable it prints the `session_search` checks of
[`ops.health`](#opshealth): a `WARN` line for each gap in past-session search, with its
fix, or one `PASS` line. A probe that cannot read the parts is a `WARN` line too.

`--client` also checks this machine as a coding-agent client: the server URL and token
the hooks would use (`--server-url`, `--token` override them), whether the token is
accepted and can write its namespace, the Claude Code or Codex wiring, and capture jobs
that never reached the server. It prints each `warn` problem of that server's
`/v1/health`, and a `code_tier_failing` of either severity, as a `client:server:<code>`
line graded `WARN` with its fix, and does not repeat a code the host's own list prints as
`WARN` or `FAIL`. `loom report` prints the doctor output for a bug
report's Environment field ([filing an issue](../../CONTRIBUTING.md#filing-an-issue)).

### ops.health

`POST /v1/ops.health` (`ORG_ADMIN`) runs deeper checks against ClickHouse. Each check
returns `status` (`ok`, `warn` or `fail`), `detail` and `repair`. A failed probe's
`detail` names the error's kind (a Loom error's code and message), and each worker's
`last_error_kind` the error's class; the error's text is in the server log and in
`/v1/admin/workers.status`. `/v1/health?include=workers` cuts its worker rows the same
way when the in-process supervisor runs the workers: no `last_error`, outcome numbers
and flags only.

| Check                    | Looks at                                                              |
| ------------------------ | --------------------------------------------------------------------- |
| `clickhouse_parts`       | active parts per table, and merges that failed in the last 15 minutes |
| `workers`                | recent worker pass failures                                           |
| `embedding_stubs`        | memory embedding rows still waiting for a vector                      |
| `schema_contracts`       | high-risk tables and columns against the schema dump                  |
| `memory_schema_contract` | the persisted `loom.memory` columns against the schema dump           |
| `op_mix`                 | the recent operation mix in `loom.agent_events`                       |
| `procedure_plane`        | `loom.procedure_runs` and the procedure keys recorded on the ledger   |
| `session_search`         | past-session search: extraction worker, embedder, unindexed old parts |

### ops.incidents

`POST /v1/ops.incidents` (any `viewer`; over MCP through `loom_op`) answers whether Loom
is degraded now, for a client that polls it rather than reading one answer's
[`degraded`](../reference/http-api.md#degraded-answers). `status` is `degraded` when it
lists an incident. Each incident is `{kind, subject, severity, detail, age_s}`, errors
first, at most 20:

| `kind`      | Listed when                                                                                                                                                                                                                                                         | Severity                       |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------ |
| `readiness` | a readiness check of this process fails, except `draining`: a process shutting down still answers what it started, and every deploy drains one; `clickhouse` also when this server's own `SELECT 1` failed within the last 5 s, since that check only gates startup | error when required, else warn |
| `provider`  | a provider's last call failed within `LOOM_OPS_INCIDENTS_WINDOW_MINUTES` (15); a later success clears it                                                                                                                                                            | warn                           |
| `worker`    | an enabled worker's last 3 or more passes failed in a row, the last within 6 hours, in this deployment's processes (`loom.worker_status` rows unlabelled or whose label's first `:` segment is `deploy`; an isolated or a bench server reads only its own label's)  | warn                           |
| `requests`  | at least `LOOM_OPS_INCIDENTS_ERROR_SHARE` (0.1) of one SLO class's calls, other than `ops.incidents`' own, in the org the call acts in failed on the server over the window, counted once the class has `LOOM_OPS_INCIDENTS_MIN_REQUESTS` (20)                      | error                          |

Request counts come from `loom_telemetry.sli_minute`, which trails the calls by about two
minutes and keeps no namespace or user. They leave out `ops.incidents`' own calls, so a
client polling it through an outage does not dilute the failures it asks about. They are
read for the org the call acts in, and only by a caller that reads that org whole, as the
org-wide rollups have it: a platform admin, or an org admin of the org whose claim is
`*`, reading whole namespaces, with no restricted namespace of the org hidden from it. The
counts include calls to collections the caller cannot read: they name no collection. A
member's token, an admin narrowed to some namespaces or pinned to one user, a delegated
token (never an org admin) and a `*` token that names no org read none. The other kinds
are deployment state, the same for every org: a readiness or provider incident names the
check or provider and an error's kind, as `/v1/health` does, and a worker incident names
a worker of any of the deployment's processes with its streak and error kind, where
`/v1/health?include=workers` shows only the answering process's workers. In each
process, each of its ClickHouse reads runs at most once every 5 seconds (the ping, the
worker streaks, and the request counts per org), and the failing sources once a minute per
org and collection reach, since a source's sync state changes once a pass and each read
parses every one of the org's. A person's own collection holds no source and is left out
of the reach, so org admins with the same grants share a read. That holds however many
clients poll during an outage, and each read is cut at `LOOM_READINESS_CHECK_TIMEOUT_S`.
A read that failed is named in the response's `degraded` while its failure is cached, as
long as an answer would be, and the other reads still answer.
The caller's collection reach, which the failing sources need, comes from the grant
cache every call uses and is cut at the same bound. It is resolved before the sources'
statement starts, so while both are slow an answer can wait for two bounds.

Every answer says in `requests` whether the org's call counts were read, since `ok`
covers the org's calls only when they were: `read`; `not_permitted` when the call names
no single org or the caller does not read the org whole; `unread` when the counts, the
restricted set or a restricted namespace's grant could not be read.

`sources` lists the org's own
[document sources](../features/knowledge.md#syncing-a-source) whose last sync turn
failed: `failing`, how many, and `sample`, at most 5 of them (`{namespace, name,
status}`), the latest failure first, with `status` `failed`, `rate_limited` or
`credential_invalid`. It counts only the sources every reader of their namespace sees,
never a mirrored or a person's connected one. It is read under the same rule as the
request counts, and `sources.read` answers in the same words; it is also `unread` when
the caller's collection grants could not be read within
`LOOM_READINESS_CHECK_TIMEOUT_S`. It leaves out the collections the caller holds no
grant for, since an org admin reaches a collection only through a grant (a platform
admin reads every one). A failing document source is never
an incident and never by itself makes `status` `degraded`: a revoked credential is its
org's to rotate, and `status` stays Loom's own health. The `knowledge_source_sync`
worker becomes a `worker` incident after 3 failed passes in a row, like any worker. A
pass fails when it fails outright (its source list or registry unread, or past its
deadline), or when a leg of it fails for most of the orgs it serves, as
[source failures and the worker's health](../features/knowledge.md#source-failures-and-the-workers-health)
describes.

On a ClickHouse-only deployment, a server or Lite, the answer also carries `objectives` when
`requests` is `read`, judged by the chart's burn-rate thresholds and windows for the org:
`server_faults` once the org has calls in the last 6 hours, then `latency` for each SLO
class with `ok` calls in them. Each row gives the `calls` the objective counted in the last
hour (every call, or the class's `ok` calls), how many of them `missed` it (failed on the
server, or ran past their op's budget), `burn` (their share over the 0.1% or 1% the
[objective](#request-objectives) allows) and `state`, `fast_burn`, `slow_burn` or `within`.
The same statement reads the failures and the objectives, so a poll reads the rollup once. A
burn is no incident and never makes `status` `degraded`: a client that wants to act on it
reads `state`. Under the Postgres authority `objectives` is null, and the chart's rules
([alerts](alerts.md)) hold the objectives: the rollup is sorted by SLO class and minute
before org, so each org's poll would read every org's rows of 6 hours.

### Smoke test

After a deploy, write and read one memory end to end:

```bash
export LOOM_API_KEY=$(docker exec loom-server loom mint-token --subject smoke --org dev --namespaces smoke --roles writer --ttl-days 1)
curl -s -XPOST http://localhost:7777/v1/memory.set -H "Authorization: Bearer $LOOM_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"org":"dev","namespace":"smoke","agent":"smoke","memory_key":"k","value":"deploy smoke test"}'
curl -s -XPOST http://localhost:7777/v1/memory.search -H "Authorization: Bearer $LOOM_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"org":"dev","namespace":"smoke","agent":"smoke","query":"smoke test"}' | jq '.results[0].content_excerpt'
```

If the search abstains, check `loom.embed.pending` and the `providers` block of
`/v1/health`: a row waiting for its vector is stored but not yet searchable. The gauge reads
the backlog the last finished [census walk](#integrity-invariants) found, so it may not show
the smoke test's row yet; the last `embedding_worker` pass in `/v1/admin/workers.status`
shows what the embedder did just now.

## Worker status

Background work runs in supervised loops declared in `server/workers/registry.py`
(`_WORKERS`). The supervisor retries a failed pass with backoff, cancels a pass that
exceeds its deadline (by default min(4 × interval, 900 s), floored at 60 s), and logs
`<worker>: DEGRADED` once a worker has failed three consecutive passes. Each worker is
switched by one `LOOM_*_ENABLED` flag; the [workers reference](../reference/workers.md)
lists every worker, its flag, default and cadence.

```bash
curl -s -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:7777/v1/admin/workers.status | jq
loom workers status            # each worker's state, last pass and what it counted
loom workers status --failing  # the degraded and stalled workers alone
```

Many "it never happened" reports are a worker that has not run: embedding a new row,
extracting a deferred batch, indexing a commit.

- `/v1/admin/workers.status` lists every registered worker, disabled ones included, with
  its interval and last pass. It merges this process's registry with `loom.worker_status`
  (kept 30 days), so a web-only container shows the passes the workers container ran.
  It admits a platform admin's token alone, and the dashboard's **Health** view shows the
  same to a platform admin. Each row carries `state`: `healthy`, `degraded`, `stalled`,
  `disabled` or `waiting`
  ([when each holds](../reference/workers.md#seeing-what-the-workers-did)).
  `loom workers status --failing` prints the degraded and stalled workers, and any worker
  the server answered no state for.
- `/v1/health?include=workers` → `workers_leader.reason` says whether this process holds
  the deployment's workers lease (`workers_supervisor` in ClickHouse).
- Metrics: `loom.worker.consecutive_failures{worker}` and
  `loom.worker.partial_failures{worker}`. A pass that finished with a failed leg counts
  toward both: for `memory_code_links`, a repository whose links could not be made or
  rechecked, so they stay at the commit last checked.
- `ops.projection_failures.list` (`ORG_ADMIN`) lists secondary projections that failed
  and wait for the `projection_repair` worker; `ops.projection_failures.retry` retries
  one.
- A worker's ClickHouse statements carry `log_comment = 'worker.<name>'`
  ([query attribution](#logs-traces-and-query-attribution)).

## What to alert on

Thresholds below are starting points. Each row of the table below is a rule the Helm chart
ships, and the [alerts](alerts.md) page holds its runbook; the request objectives, the
pipeline and the retention sweeps have their rows in their sections below. The signals no
chart rule reads are in [Watch](#watch), each with the reason.

| Signal                                                                                                                         | Alert when                                                                                                                                                                                                                                                                                                                                                    | Means                                                                                                                                                                                                                                                                                                                                                     | First step                                                                                                                                                                                                                                                              |
| ------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.request.errors{loom.error_code="BACKEND_UNAVAILABLE"}` share by pod                                                      | above 0.2, at least 5 in 10 minutes and four times the other pods' share, for 10 minutes ([`LoomInstanceBackendUnavailable`](alerts.md#loominstancebackendunavailable))                                                                                                                                                                                       | one pod's own path to ClickHouse is broken (its node, its DNS), not ClickHouse                                                                                                                                                                                                                                                                            | that pod's log and `GET /v1/health` on it                                                                                                                                                                                                                               |
| `loom.sli.rollup_missed_rows`                                                                                                  | above its low of the last 30 minutes ([`LoomSliRollupMissedRows`](alerts.md#loomslirollupmissedrows))                                                                                                                                                                                                                                                         | ledger request rows committed after the SLI rollup's mark passed them: `sli_minute` never counts them, so `ops.incidents` and the SLO dashboards undercount                                                                                                                                                                                               | the slow ledger inserts in `system.query_log`; a refold drops history older than 31 days ([runbook](alerts.md#loomslirollupmissedrows))                                                                                                                                 |
| `loom.ch.pool.waiters` with `loom.ch.pool.overloaded_total` rising                                                             | above 0 for 10 minutes ([`LoomClickHousePoolSaturated`](alerts.md#loomclickhousepoolsaturated))                                                                                                                                                                                                                                                               | a process runs out of ClickHouse connections and refuses statements with 503 `OVERLOADED`                                                                                                                                                                                                                                                                 | per-process series (the `service.instance.id` resource attribute)                                                                                                                                                                                                       |
| `sum(loom.search.pool_slots_held)` over `loom.search.pool_slots`                                                               | at or above 0.8 for 5 minutes, under the Postgres authority ([`LoomSearchScanPoolHeld`](alerts.md#loomsearchscanpoolheld))                                                                                                                                                                                                                                    | orgs searching past their own scan slots hold most of the cell's pool; another such org's searches wait for a slot or answer 429 `RATE_LIMITED`                                                                                                                                                                                                           | `holder_org` of the pool's held rows in `loom.org_scan_slots` ([cell administration](./cell-administration.md#size-a-cells-search-scan-slots))                                                                                                                          |
| no `loom.process.open_fds` point from the release                                                                              | none in 10 minutes, for 15 minutes ([`LoomTelemetryAbsent`](alerts.md#loomtelemetryabsent))                                                                                                                                                                                                                                                                   | no process of the release exports metrics: its pods are down, or their export fails                                                                                                                                                                                                                                                                       | the pods' state and their log for the OTLP exporter's errors                                                                                                                                                                                                            |
| `loom.process.open_fds / loom.process.fd_limit`                                                                                | above 0.5 for 10 minutes ([`LoomFileDescriptorsHigh`](alerts.md#loomfiledescriptorshigh))                                                                                                                                                                                                                                                                     | a descriptor leak or too many connections                                                                                                                                                                                                                                                                                                                 | per-process series (the `service.instance.id` resource attribute)                                                                                                                                                                                                       |
| `loom.worker.consecutive_failures`                                                                                             | ≥ 3 ([`LoomWorkerFailing`](alerts.md#loomworkerfailing))                                                                                                                                                                                                                                                                                                      | a worker failing in a loop                                                                                                                                                                                                                                                                                                                                | [troubleshooting](./troubleshooting.md#a-worker-fails-every-pass)                                                                                                                                                                                                       |
| `loom.worker.passes{outcome="failure"}`                                                                                        | at least 5 in 30 minutes and over half the worker's passes, without three in a row ([`LoomWorkerFailingOften`](alerts.md#loomworkerfailingoften))                                                                                                                                                                                                             | a worker failing intermittently, whose streak keeps resetting                                                                                                                                                                                                                                                                                             | [troubleshooting](./troubleshooting.md#a-worker-fails-every-pass)                                                                                                                                                                                                       |
| `loom.pg.pool.in_use / loom.pg.pool.max`                                                                                       | at or above 0.9 for 10 minutes, with `postgres.host` set ([`LoomPostgresPoolSaturated`](alerts.md#loompostgrespoolsaturated))                                                                                                                                                                                                                                 | a process nears its Postgres pool; requests that find no connection wait, then answer 503 `OVERLOADED`                                                                                                                                                                                                                                                    | the [connection budget](postgres.md#connection-budget)                                                                                                                                                                                                                  |
| `loom.pg.overloaded_total` rate, `kind` other than `proof`                                                                     | above 0 for 5 minutes ([`LoomPostgresOverloaded`](alerts.md#loompostgresoverloaded))                                                                                                                                                                                                                                                                          | a request (503 `OVERLOADED`) or a task waited out its bound for a Postgres connection or session                                                                                                                                                                                                                                                          | `loom.pg.pool.waiters`, and `loom.pg.dedicated.in_use` less `loom.pg.dedicated.idle_locks` by `class` (a new short session takes an idle lock session's place at once); the [connection budget](postgres.md#connection-budget)                                          |
| `loom.code.tiers_behind / loom.code.tiers_measured`, by `tier`                                                                 | above 0.05 for 30 minutes, with at least 5 entries behind in at least 3 orgs ([`LoomCodeTiersBehind`](alerts.md#loomcodetiersbehind))                                                                                                                                                                                                                         | a tier trails the branches it follows by more than `LOOM_CODE_STALE_AFTER_COMMITS` on many entries, with no failure recorded: its worker stopped or falls behind its entries                                                                                                                                                                              | the tier's worker in `/v1/admin/workers.status`; `code.status` gives one entry's lag ([code index operations](./code-index-operations.md#failure-model))                                                                                                                |
| `loom.code.tiers_unmeasured / loom.code.tier_entries`, by `tier`                                                               | above 0.05 for 30 minutes, with at least 5 entries in at least 3 orgs ([`LoomCodeTierLagsUnmeasured`](alerts.md#loomcodetierlagsunmeasured))                                                                                                                                                                                                                  | the ingest pass has not fetched those entries within two of its passes, so their lag is not known: it falls behind its entries, their fetches fail, or nothing runs it                                                                                                                                                                                    | the `code_ingest` worker in `/v1/admin/workers.status`                                                                                                                                                                                                                  |
| `loom.code.tier_sweep_seconds{scope="active"}`, by `tier`, the most of any process                                             | above 3.5 hours for 8 hours ([`LoomCodeTierSweepHigh`](alerts.md#loomcodetiersweephigh))                                                                                                                                                                                                                                                                      | one process's entries wait that long between runs of the tier                                                                                                                                                                                                                                                                                             | in Postgres mode, more workers pods ([entry shards](code-index-operations.md#entry-shards))                                                                                                                                                                             |
| `loom.code.mirror_bytes{heir="all"}` plus the most one other pod hands it (`heir`), over `loom.code.mirror_disk_bytes`, by pod | above 0.8 for 30 minutes ([`LoomCodeMirrorClaimFilling`](alerts.md#loomcodemirrorclaimfilling))                                                                                                                                                                                                                                                               | a workers pod's disk would fill once a peer is lost and its entries move                                                                                                                                                                                                                                                                                  | the pod's claim ([the workers' claims](kubernetes.md#the-workers-claims))                                                                                                                                                                                               |
| `loom.code.tiers_failing{owner=~"operator\|shared"}` over `loom.code.tier_entries`, by `tier`                                  | above 0.05 ([`LoomCodeTiersFailing`](alerts.md#loomcodetiersfailing)), or 0.02 more than an hour ago ([`LoomCodeTiersFailingRose`](alerts.md#loomcodetiersfailingrose)), for 15 minutes, with at least 5 failing entries in at least 3 orgs; `severity="error"` above 0.02 pages ([`LoomCodeTiersFailingFarBehind`](alerts.md#loomcodetiersfailingfarbehind)) | many entries fail a tier, past its `LOOM_CODE_TIER_FAILING_*` thresholds, for a cause the operator owns (`disk`, `egress`, `git_lock`, `permission`) or one either side may own (`credential`: a git proxy's or a repository's token; `network`, `timeout`, `harness`, `unknown`); a `tenant` kind (its own build, pins or submodules) alerts no operator | the code plane dashboard's failing-tiers tile by kind and owner, then the `fix` of `code_tier_failing` in `/v1/health` ([when a tier fails](./code-index-operations.md#when-a-tier-fails))                                                                              |
| `loom.code.entries_with_stale_files` over the ingest tier's `loom.code.tier_entries`                                           | above 0.05, at least 5 entries, for 3 hours ([`LoomCodeContentDrift`](alerts.md#loomcodecontentdrift))                                                                                                                                                                                                                                                        | content drifts faster than the hourly reconcile heals it: positional answers are wrong for those files                                                                                                                                                                                                                                                    | the code plane dashboard's stale-files tile; `loom code reconcile --namespace NS` lists an entry's stale paths                                                                                                                                                          |
| `loom.memory.code_link_repos_behind`                                                                                           | rose in an hour by 0.02 of `loom.memory.code_link_repos`, at least 5, for 15 minutes ([`LoomMemoryCodeLinksBehindRose`](alerts.md#loommemorycodelinksbehindrose))                                                                                                                                                                                             | repositories' memory links are not following their index: reads serve an older commit's link states                                                                                                                                                                                                                                                       | `loom.worker.partial_failures{worker="memory_code_links"}` and the worker's last passes: a failed leg names the repository, `skipped` one whose mirror the worker's host lacks, and a pass cut at its deadline needs a longer `LOOM_MEMORY_CODE_LINKS_MAX_PASS_SECONDS` |
| `loom.vector_index.failed_builds_total{reason="cache_too_small"}`                                                              | any increase in an hour ([`LoomVectorIndexCacheTooSmall`](alerts.md#loomvectorindexcachetoosmall))                                                                                                                                                                                                                                                            | a vector index build found the ready graphs would not fit ClickHouse's vector index cache; a document namespace's searches scan                                                                                                                                                                                                                           | `vector_similarity_index_cache_size` on each replica against the graphs' bytes                                                                                                                                                                                          |
| `loom.vector_index.document_cache_misses / loom.vector_index.document_reads`, by `replica`                                     | above `alerts.prometheusRule.documentIndexCacheMissesPerRead` (0.5) with at least 20 reads, for 30 minutes ([`LoomDocumentIndexCacheMisses`](alerts.md#loomdocumentindexcachemisses))                                                                                                                                                                         | a ClickHouse replica's document searches load index graphs its vector index cache does not hold                                                                                                                                                                                                                                                           | that replica's `VectorSimilarityIndexCacheBytes` against its cache size                                                                                                                                                                                                 |
| `loom.audit.verify_lag_seconds`                                                                                                | above 14400 for 30 minutes ([`LoomAuditVerifyBehind`](alerts.md#loomauditverifybehind))                                                                                                                                                                                                                                                                       | closed audit windows wait to be verified                                                                                                                                                                                                                                                                                                                  | [below](#audit-verifier-behind)                                                                                                                                                                                                                                         |
| `loom.integrity.orphan_vectors`, `live_ns_unregistered`, `live_rows_unregistered`, `dim0_with_vector` or `high_with_embedding` | above 0 ([`LoomIntegrityInvariantBroken`](alerts.md#loomintegrityinvariantbroken))                                                                                                                                                                                                                                                                            | a defect that already happened and will not drain ([below](#integrity-invariants))                                                                                                                                                                                                                                                                        | the repair column                                                                                                                                                                                                                                                       |
| `loom.auth.trusts_surging`                                                                                                     | above 0 ([`LoomAgentTrustSurging`](alerts.md#loomagenttrustsurging))                                                                                                                                                                                                                                                                                          | a trust made `LOOM_OTEL_TRUST_SURGE_AGENTS` (50) agents or more in the last `LOOM_OTEL_TRUST_SURGE_WINDOW_S` (600 s), faster than a fleet grows: a leaked issuer key or a runaway control plane                                                                                                                                                           | name the trust with the [drill-down query](#agent-trusts-surging), compare its `auth.agent_provisioned` audit rows (`audit.list` in its org) with the agents its control plane started; if they differ, `loom bot disable --name <trust>` and rotate the issuer's key   |
| `loom.signup.orgs_created`                                                                                                     | an hourly increase above `alerts.prometheusRule.signupOrgsPerHour` (500) ([`LoomSignupFlood`](alerts.md#loomsignupflood))                                                                                                                                                                                                                                     | self-service sign-ups create orgs faster than any real onboarding: a scripted sign-up across many mailboxes and domains                                                                                                                                                                                                                                   | set `LOOM_SELF_SIGNUP_NEW_ORG=false` (a runtime override), which stops new sign-ups at once and leaves every existing org serving; list the new orgs with `org.list(origin="self_service")`                                                                             |
| `loom.signin.jit_orgs_created`                                                                                                 | an hourly increase above `alerts.prometheusRule.jitOrgsPerHour` (500) ([`LoomJitOrgFlood`](alerts.md#loomjitorgflood))                                                                                                                                                                                                                                        | platform sign-ins create personal orgs faster than any real onboarding: scripted sign-ins with many verified addresses                                                                                                                                                                                                                                    | set `LOOM_OIDC_JIT_ORG_MODE=fixed` and restart the first cell, which stops new personal orgs and leaves every existing org serving; list the new orgs with `org.list(origin="jit")`                                                                                     |
| `time() - loom.retention.restamp_oldest_change_time_seconds`                                                                   | above 172800 for 30 minutes ([`LoomRetentionRestampBehind`](alerts.md#loomretentionrestampbehind))                                                                                                                                                                                                                                                            | a retention change is not on the rows written before it                                                                                                                                                                                                                                                                                                   | [below](#retention-restamp-behind)                                                                                                                                                                                                                                      |
| `loom.retention.hold_unapplied_namespaces`                                                                                     | above 0 for 10 minutes ([`LoomRetentionHoldUnapplied`](alerts.md#loomretentionholdunapplied))                                                                                                                                                                                                                                                                 | a lengthened retention is missing from a table's TTL                                                                                                                                                                                                                                                                                                      | [below](#retention-restamp-behind)                                                                                                                                                                                                                                      |
| `loom.retention.ttl_unapplied`                                                                                                 | above 0 for 30 minutes ([`LoomRetentionTtlUnapplied`](alerts.md#loomretentionttlunapplied))                                                                                                                                                                                                                                                                   | a table's planned retention TTL cannot be installed                                                                                                                                                                                                                                                                                                       | [below](#retention-restamp-behind)                                                                                                                                                                                                                                      |
| `loom.knowledge.purge.lag_s`                                                                                                   | above 21600 for 30 minutes ([`LoomDocumentPurgeBehind`](alerts.md#loomdocumentpurgebehind))                                                                                                                                                                                                                                                                   | a document removed for privacy has waited more than 6 hours for its purge                                                                                                                                                                                                                                                                                 | [decision lineage](../architecture/decision-lineage.md#purge)                                                                                                                                                                                                           |
| `loom.knowledge.purge.lag_s`                                                                                                   | above 43200 for 30 minutes ([`LoomDocumentPurgeStalled`](alerts.md#loomdocumentpurgestalled))                                                                                                                                                                                                                                                                 | half of the 24 hours a privacy removal's copies may outlive it is gone                                                                                                                                                                                                                                                                                    | [decision lineage](../architecture/decision-lineage.md#purge)                                                                                                                                                                                                           |
| `loom.erasure.compaction_overdue_seconds`                                                                                      | above 7200 (two hours past the compaction interval) for 30 minutes ([`LoomErasureCompactionBehind`](alerts.md#loomerasurecompactionbehind))                                                                                                                                                                                                                   | a table's mask keeps failing, so masked rows, erased ones among them, stay in its parts                                                                                                                                                                                                                                                                   | the `erasure_reclaim` passes in `workers.status`                                                                                                                                                                                                                        |
| `loom.meter.unlanded_s`                                                                                                        | above 600 for 5 minutes ([`LoomMeterUnlanded`](alerts.md#loommeterunlanded))                                                                                                                                                                                                                                                                                  | a process's meter flushes keep failing; it holds the totals and loses them if it stops                                                                                                                                                                                                                                                                    | [billing](billing.md#what-can-be-lost)                                                                                                                                                                                                                                  |
| `loom.meter.lost_total`                                                                                                        | any increase in 15 minutes ([`LoomMeterLost`](alerts.md#loommeterlost))                                                                                                                                                                                                                                                                                       | metered requests or model spend never reached `loom.usage_meter`                                                                                                                                                                                                                                                                                          | [billing](billing.md#what-can-be-lost)                                                                                                                                                                                                                                  |
| `loom.meter.unattributed_cost_nano_usd{reason="no_org"}`                                                                       | any increase in 30 minutes ([`LoomMeterNoOrgSpend`](alerts.md#loommeternoorgspend))                                                                                                                                                                                                                                                                           | a model call named no org, so its spend is billed to nobody                                                                                                                                                                                                                                                                                               | [billing](billing.md#what-can-be-lost)                                                                                                                                                                                                                                  |
| `loom.meter.unmetered_requests{reason="no_admission"}`                                                                         | any increase in 15 minutes ([`LoomMeterUnadmittedRequests`](alerts.md#loommeterunadmittedrequests))                                                                                                                                                                                                                                                           | a route answered ok without the op gate's admission, so the meter bills none of it                                                                                                                                                                                                                                                                        | [billing](billing.md#what-can-be-lost)                                                                                                                                                                                                                                  |

With HyperDX, an empty result is read as 0, so a minimum-sample guard must return a
value inside the healthy range rather than no rows.

The code rules count entries, never which entry, and take the max over replicas; their
ratios and floors are the Helm chart's `alerts.prometheusRule.codeTier*` and
`codeLinksBehindRiseRatio` values, and the floor of orgs is lowered to the orgs running
the tier when fewer do.

Signals that say what to scale (web replicas, provider quota, workers container, or
ClickHouse) are in [failure and recovery](../architecture/failure-and-recovery.md).

### Watch

The signals the docs ask you to watch that no chart rule reads, each with the reason.

| Signal                                                                   | Watch for                                                                                                                       | Means                                                                                                                               | First step                                                                                                                                                                                                                                                                                                         | Why no chart rule                                                                                                                                                                                                                                                                       |
| ------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `/v1/health` HTTP status                                                 | 503                                                                                                                             | ClickHouse unreachable from this process                                                                                            | [troubleshooting](./troubleshooting.md#every-operation-fails-and-v1health-returns-503)                                                                                                                                                                                                                             | a probe's answer, not a series Loom exports: the kubelet's readiness probe or a blackbox probe acts on it                                                                                                                                                                               |
| `/v1/health` `status`                                                    | `degraded` for 5 minutes                                                                                                        | an `error` problem other than `code_tier_failing`                                                                                   | read `problems[].fix`                                                                                                                                                                                                                                                                                              | a probe's answer, not a series Loom exports: the kubelet's readiness probe or a blackbox probe acts on it                                                                                                                                                                               |
| `loom.search.top_similarity` mean                                        | below your baseline for 30 minutes                                                                                              | retrieval got worse without failing (embedder change, fake fallback)                                                                | [troubleshooting](./troubleshooting.md#search-returns-arbitrary-results-or-extraction-writes-nothing)                                                                                                                                                                                                              | no fixed threshold: the baseline depends on the embedder                                                                                                                                                                                                                                |
| `loom.search.top_similarity` mean of `code.search`, at least 20 searches | below 0.30 for 30 minutes (the code plane dashboard's `code retrieval quality collapse` alert)                                  | most code searches abstain or return noise                                                                                          | [troubleshooting](./troubleshooting.md#search-returns-arbitrary-results-or-extraction-writes-nothing)                                                                                                                                                                                                              | the chart's rules select by no op, and the mean depends on the code embedder                                                                                                                                                                                                            |
| `loom.embed.pending`                                                     | a count that grows from one finished [census walk](#integrity-invariants) to the next                                           | memories not yet searchable; embedder throughput or quota                                                                           | the embedder's live call state in `/v1/health` → `providers`: a failing or throttled embedder builds a backlog now                                                                                                                                                                                                 | the count sums the census walk's slices, read hours apart on a large deployment, and holds until the next walk ends, so it is no backlog at one moment: a rule on it would fire after a backlog drained and miss one that built since                                                   |
| `loom.host.disk.free_bytes / loom.host.disk.total_bytes`                 | below 0.10                                                                                                                      | the disk under `var/` filling (repository repacks, logs, blobs); at zero every write on the host fails                              | one series per process (`loom.disk.path`)                                                                                                                                                                                                                                                                          | on the chart's default `emptyDir` cache a web pod's ratio reads the node's disk, and the kubelet evicts the pod at `cache.sizeLimit`, which the ratio never sees                                                                                                                        |
| `loom.langfuse.breaker`                                                  | = 2                                                                                                                             | score posts to Langfuse fail; scores are dropped                                                                                    | Langfuse reachability for `POST /api/public/scores`                                                                                                                                                                                                                                                                | a process leaves 2 only on its next score post, so one that served no search since Langfuse came back still reads 2                                                                                                                                                                     |
| `loom.integrity.divergent_entities`                                      | a count that grows from one finished [census walk](#integrity-invariants) to the next                                           | memories whose entities differ between `loom.memory` and `loom.memory_embeddings`: which reader you are decides what you see        | the `entity_extractor` worker's `healed_divergent` pass outcome or its log, which counts the mirror rows each heal re-emitted or says `divergence heal failed`; a count that grows while heals run is a write path that misses the mirror                                                                          | a write copies the entities onto the search documents it can see, and the extractor's heal copies the rest every `LOOM_ENTITY_HEAL_INTERVAL_SECONDS` (900 s), 200 a pass, so ordinary writes read above 0 until it runs, and a slice that read them holds the count for up to two walks |
| `loom.integrity.tombstone_status_drift`                                  | a rise that the expiry sweep's tombstones, `memory.clear` and the tombstones of summaries whose sources are gone do not explain | tombstoned rows whose `status` says otherwise: dead to every read, miscounted by what groups by status                              | the `memory_expiry_sweep` worker's `memory.sweep_expired` rows in `loom.agent_events` (`kind = 'worker'`, `args['tombstoned']`); `loom integrity-repair` lists the rows                                                                                                                                            | ordinary data reads above 0 and no repair clears it: the expiry sweep's tombstone, `memory.clear` and the tombstone of a summary whose sources are gone keep the row's status                                                                                                           |
| `loom.integrity.active_past_valid_to`                                    | a rise the writes that state a `valid_to` do not explain                                                                        | active rows past their own `valid_to`: search leaves them out, and `memory.list` still lists them                                   | `loom integrity-repair` lists the rows                                                                                                                                                                                                                                                                             | ordinary data reads above 0 and no repair clears it: callers and the extractor set `valid_to` (a foresight row gets its window's end), and nothing retires a row when it passes                                                                                                         |
| `loom.integrity.orphan_graph_namespaces`                                 | a rise that deleted, cleared or expired memories and deleted documents do not explain                                           | namespaces holding entity edges with no live memory and no live knowledge chunk                                                     | `loom erasure-re-verify --org ORG` names a failed erasure saga, and `--resume` finishes it; `--orphan-graph` lists the namespaces, those ordinary deletes emptied included                                                                                                                                         | ordinary data reads above 0 and no repair clears it: `memory.delete`, `memory.clear`, the expiry sweep and document deletes keep the entity edges, for `as_of` reads and `memory.restore`, so a namespace whose memories and documents are all gone counts until it is erased           |
| `clickhouse_parts` in `ops.health`, or error 252                         | `fail`                                                                                                                          | merges failing                                                                                                                      | [troubleshooting](./troubleshooting.md#writes-fail-with-too_many_parts-or-merges-are-failing)                                                                                                                                                                                                                      | an `ops.health` check, with no metric                                                                                                                                                                                                                                                   |
| `loom.audit.checkpoint_lag_windows`                                      | growing                                                                                                                         | the audit checkpoint chain is behind                                                                                                | the `audit_verifier` worker's passes                                                                                                                                                                                                                                                                               | the sealer is a leg of the `audit_verifier` worker: a failing seal counts toward its failure streak ([`LoomWorkerFailing`](alerts.md#loomworkerfailing)), and a stopped worker fires [`LoomAuditVerifyBehind`](alerts.md#loomauditverifybehind)                                         |
| `loom.org_usage.recount_drift`, `loom.org_usage.recount_timeouts`        | any increase                                                                                                                    | an org's usage counters were off (a commit skipped its count), or an org is too large to recount in time                            | [below](#org-usage-recount-drift-or-timeouts)                                                                                                                                                                                                                                                                      | a weekly check under the Postgres authority: the recount has corrected a drift when it counts it, and a timeout leaves the org's counters standing until a recount run off-peak                                                                                                         |
| `loom.auth.trusts_at_cap`                                                | any increase                                                                                                                    | a trust has made its `--max-agents`, counted over its live agents (a released one gives its place back): its new agents are refused | name the trust with the [drill-down query](#agent-trusts-surging); if it is also surging, follow [`LoomAgentTrustSurging`](alerts.md#loomagenttrustsurging); otherwise raise it: `loom bot create --replace` with the trust's flags and a larger `--max-agents` (it ends the agents' tokens; each exchanges again) | the cap at work, as a 429 is a rate limit's: raising it is a capacity call, and `LoomAgentTrustSurging` reads the surge that makes it a fault                                                                                                                                           |
| `loom.auth.agents_provisioned{outcome=at_cap}`                           | increase above 0 over 10 minutes                                                                                                | new agents of a trust are refused                                                                                                   | as for `loom.auth.trusts_at_cap`                                                                                                                                                                                                                                                                                   | as for `loom.auth.trusts_at_cap`                                                                                                                                                                                                                                                        |
| the analytics export CronJob's last successful run                       | more than a day old                                                                                                             | the daily export stopped; a failed run shows as a failed Job                                                                        | [analytics export](analytics-export.md)                                                                                                                                                                                                                                                                            | a Kubernetes series (kube-state-metrics), not one Loom exports                                                                                                                                                                                                                          |

### Agent trusts surging

`LoomAgentTrustSurging` fires on `loom.auth.trusts_surging`, and `loom.auth.trusts_at_cap`
is a [Watch](#watch) row. The trust gauges are deployment totals. A platform admin names
the trusts behind them by running the statement they come from, grouped by trust, against
the deployment's ClickHouse:

```sql
SELECT t.org, t.name, t.max_agents,
       countIf(n.namespace != '') AS made,
       countIf(n.namespace != '' AND n.created_at >= now() - INTERVAL 600 SECOND) AS recent
FROM (
    SELECT org, name, max_agents, concat('machine:', name) AS mark
    FROM loom.machine_identities FINAL
    WHERE active = 1 AND agent_claim != ''
) AS t
LEFT JOIN (
    SELECT org, namespace, mark, created_at
    FROM loom.namespaces FINAL
    ARRAY JOIN tags AS mark
    WHERE startsWith(mark, 'machine:') AND active = 1
) AS n ON n.org = t.org AND n.mark = t.mark
GROUP BY t.org, t.name, t.max_agents
ORDER BY recent DESC, made DESC
LIMIT 20;
```

A trust whose `recent` reaches `LOOM_OTEL_TRUST_SURGE_AGENTS` is surging; one whose `made`
reaches `max_agents` is at its cap.

### Audit verifier behind

`loom.audit.verify_lag_seconds` counts from the start of the oldest audit window the
verifier has yet to verify, read from its progress row, so every process reports it. A
healthy deployment stays below the window, its grace and an interval (2 hours 10 minutes
by default). Above four hours, `LoomAuditVerifyBehind` fires:

1. In `/v1/admin/workers.status`, `audit_verifier`'s last pass. No recent pass: the
   worker is off, failing or not holding the lease
   ([troubleshooting](./troubleshooting.md#a-worker-fails-every-pass)). A partial pass
   names its failed step: `audit hold read` (Postgres); `audit progress read`,
   `audit progress write` or `audit tamper write` (ClickHouse); `audit progress decode`
   (the progress row does not decode, and the walk started again at the last closed
   window); `checkpoints` (the checkpoint leg, which never stops the walk).
2. `pending_windows` and `lag_seconds` on the pass, which only a pass that wrote its
   progress reports: a pass that verifies
   `LOOM_AUDIT_VERIFY_MAX_ROWS_PER_PASS` rows and reports `behind` is catching up, a
   pass a minute; raise the setting if it never closes the gap.
3. Under the Postgres authority, a lag that stays at one row's age is a delivery or an
   outbox row Postgres still owes: `loom.pg.*` backlog gauges and `parked_deliveries` in
   `/v1/health?include=postgres` name it. The verifier waits for that row; once it is
   published or parked, the lag falls.

### Retention restamp behind

Under the Postgres memory authority the lease holder's `retention_restamp` worker reports,
per table, `loom.retention.restamp_oldest_change_time_seconds`, when the oldest retention
change the table has not restamped was made (0 with none), and the
`retention_reconcile` pass reports `loom.retention.hold_unapplied_namespaces`, the
lengthened namespaces and org defaults the table's installed TTL lacks. A ClickHouse-only
deployment reports neither. In both modes the pass reports `loom.retention.ttl_unapplied`,
1 for a table whose planned TTL it could not install. `LoomRetentionRestampBehind` fires
when a change is two days old, `LoomRetentionHoldUnapplied` when an entry stays out of
the TTL for two passes, `LoomRetentionTtlUnapplied` when a table's TTL stays out for 30
minutes:

1. In `/v1/admin/workers.status`, the last passes of `retention_restamp`,
   `retention_backfill` and `retention_reconcile`. `waiting` means a live process runs an
   older build; a failing pass names the table and the ClickHouse error.
2. `loom.retention.backfill_pending_tables` above 0: a table still has the clause that
   names each namespace, and nothing is restamped there yet.
3. `restamp_running` or `folding` on the pass outcome for days: a restamp mutation or a
   recalculation does not finish; `system.mutations` for the table names it and its
   `latest_fail_reason`.
4. A hold or a TTL that is not applied: the reconcile pass logs the ALTER ClickHouse
   refused. On a ClickHouse-only deployment a clause past `max_query_size` means too
   many namespaces set their own `retention_days` or `warm_days`: clear the ones that
   no longer need it, or raise `max_query_size` on the server.
   `loom.retention.hold_entries` past 2,000 of a kind keeps that table on the clause
   that names each namespace until its restamps empty the list.

### Org usage recount drift or timeouts

Under the Postgres authority each commit keeps its org's usage counters, and the
`org_usage_recount` worker counts every org's live heads once a week to check them
([org quotas](../architecture/org-quotas.md#usage)). Both counters are
[Watch](#watch) rows, with no chart rule.

1. `loom.org_usage.recount_drift` rose: a commit changed heads without its count, the
   worker's log names the org. The recount has corrected it. After a rollback every org
   counted before the older build last ran is counted afresh, which reports no drift, so
   a rise is a defect to report.
2. `loom.org_usage.recount_timeouts` rose: the org's count did not finish within
   `LOOM_ORG_USAGE_RECOUNT_TIMEOUT_S`. Its counters stand, and an org never counted is not
   checked against its limit until it is. Run `loom org-usage recount --org <org>`
   off-peak; while it runs its snapshot shows as a `backend` holder of the Postgres vacuum
   horizon.

### Server-fault SLO

`loom.requests` counts the ledger rows `loom_telemetry.sli_minute` counts, by
`loom.operation`, `loom.transport`, `loom.slo_class`, `loom.status_class` (`ok`, `client`,
`server`) and `loom.over_budget`; a failure's code is on `loom.request.errors`. Two kinds of
refusal write no ledger row and are added from their own counters: a bearer refused because
the revocation list is not loaded (`loom.auth.refusals{reason="unavailable"}`) and a 503 a
process answers before any route runs (`loom.process.refusals`). The share of requests that
failed on the server, over 10 minutes, in the names an OTLP-to-Prometheus export gives:

```promql
(
  (sum(rate(loom_requests_total{loom_status_class="server"}[10m])) or vector(0))
  + (sum(rate(loom_auth_refusals_total{
        reason="unavailable", loom_surface="op", loom_transport=~"http|mcp"}[10m])) or vector(0))
  + (sum(rate(loom_process_refusals_total{
        loom_surface="op", loom_error_code!="PROCESS_STOPPING"}[10m])) or vector(0))
)
/
(
  (sum(rate(loom_requests_total{loom_status_class=~".+"}[10m])) or vector(0))
  + (sum(rate(loom_auth_refusals_total{
        reason="unavailable", loom_surface="op", loom_transport=~"http|mcp"}[10m])) or vector(0))
  + (sum(rate(loom_process_refusals_total{
        loom_surface="op", loom_error_code!="PROCESS_STOPPING"}[10m])) or vector(0))
)
```

- Each term carries `or vector(0)`: a counter exports only the attribute sets it has
  ticked, so with every request refused for its token there is no
  `loom_status_class="server"` series, and without the fallback the ratio would be empty
  exactly while every request fails. With no traffic at all the ratio is NaN, which no
  `>` comparison fires on.
- The refusal terms count only `loom.surface="op"`: a request whose verified twin writes
  a counted row. A refused MCP POST counts once per `tools/call` it carries. A refused
  `tools/call` naming no registered tool, or one that would have run in a mirror
  namespace, counts though a verified one writes no counted row; and a process refusal
  counts every MCP POST, initialize and `tools/list` included, since the body is not read.
  Both biases read toward a fault, and only while the revocation list is unloaded or the
  process refuses everything. The other refusal reasons (`missing`, `malformed`,
  `expired`, `revoked`, `invalid`) are the caller's and stay out of both terms.
- Process refusals: `AUTH_UNAVAILABLE` (a cell whose rows do not let it serve, or a process
  its cell state gates), `CONFIG_DRIFT`, `MODEL_CHANGE_IN_PROGRESS` and `GATEWAY_REQUIRED`
  are server faults; for a planned model change silence both server-fault burns,
  `alertname=~"LoomServerFault(Fast|Slow)Burn"`. `PROCESS_STOPPING` is the drain of every
  rolling restart and is left out by name, so a code added later counts as a fault until
  this page says otherwise.
- Refusals without a ledger row have no SLO class, so per-class panels leave them out.
- Latency panels read `loom_request_duration_milliseconds` at `loom_status_class="ok"`:
  every refusal made before dispatch is recorded too, at 0 ms.
- During a rolling upgrade, the build before this one exports `loom.requests` with
  `success` and no `loom.status_class`, refusals without `loom.surface`, and no
  `loom.process.refusals`. The selectors above match none of its series, so the ratio
  reads the upgraded replicas alone; total-traffic panels that sum without a status class
  add both builds.

### Request objectives

Two objectives over 30 days read `loom.requests`:

- **Latency:** 99% of each SLO class's `ok` requests finish within their op's latency
  budget. A budget is a p99, so a class whose budgets hold has 1% of its requests over
  them. `loom.over_budget` is `true` on an `ok` request whose `latency_ms` passed its
  `budget_ms`, the requests `sli_minute` counts `slow`, and `false` on every other request.
- **Server faults:** 99.9% of requests do not fail on the server, by the
  [server-fault ratio](#server-fault-slo).

The chart's `objectives` group alerts when an objective's error budget, the 1% or 0.1% it
leaves, burns too fast over a long window and a short one:

| Alert                                                              | Windows                | Burn rate | Spends        | Severity |
| ------------------------------------------------------------------ | ---------------------- | --------- | ------------- | -------- |
| [`LoomLatencyBudgetFastBurn`](alerts.md#loomlatencybudgetfastburn) | 1 hour and 5 minutes   | 14.4      | 2% in 1 hour  | warning  |
| [`LoomLatencyBudgetSlowBurn`](alerts.md#loomlatencybudgetslowburn) | 6 hours and 30 minutes | 6         | 5% in 6 hours | warning  |
| [`LoomServerFaultFastBurn`](alerts.md#loomserverfaultfastburn)     | 1 hour and 5 minutes   | 14.4      | 2% in 1 hour  | critical |
| [`LoomServerFaultSlowBurn`](alerts.md#loomserverfaultslowburn)     | 6 hours and 30 minutes | 6         | 5% in 6 hours | warning  |

- The short window ends an alert within minutes of the burn stopping.
- A latency burn needs at least 20 `ok` requests of its class in the long window, and a
  fault burn at least 5 faults, so one slow request or one fault on a quiet deployment
  fires nothing.
- The latency fast burn is a warning, not a page: no production deployment has confirmed
  the op budgets.
- The latency ratio reads `loom_over_budget="true"` over every `ok` request, so a series
  without the attribute can only lower it.

A ClickHouse-only deployment without Prometheus, Lite included, reads both objectives'
states for its org from [`ops.incidents`](#opsincidents)' `objectives`, by the same
thresholds and windows over `sli_minute`. They are the org's alone and leave out
`ops.incidents`' own polls, and the server-fault share leaves out the two refusals
`sli_minute` holds no row for, which the ratio above adds.

### Pipeline SLOs

Under the Postgres authority a write answers at its commit and becomes searchable once its
memory row and search document are in ClickHouse
([storage authority](../architecture/storage-authority.md#publication)). A search that
finds earlier writes not yet there waits for them, up to `LOOM_PG_PROJECTION_WAIT_MS`
(default 2000 ms), and answers 503 `PROJECTION_BEHIND` past it.

| Objective                                   | Target                                                                                                            | Signal                                                                              |
| ------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| A read waits for earlier writes             | p99 below half `LOOM_PG_PROJECTION_WAIT_MS`, and none ending in `deadline` outside an outage (the op answers 503) | `loom.pg.search_wait_ms` by `outcome`                                               |
| A write is in ClickHouse                    | p99 below half `LOOM_PG_PROJECTION_WAIT_MS`, so a read's wait has the other half                                  | `loom.pg.projection_lag_ms{path="flush"}`                                           |
| Nothing waits past a stopped writer's lease | oldest pending below twice `LOOM_PG_REQUEST_LEASE_SECONDS` plus `LOOM_PG_DELIVERY_IDLE_INTERVAL_SECONDS`          | `loom.pg.oldest_pending_age_s{source="memory"}`                                     |
| No lag errors outside an outage             | 0                                                                                                                 | `loom.request.errors{loom.error_code="PROJECTION_BEHIND" or "PUBLICATION_PENDING"}` |
| Nothing ClickHouse keeps refusing           | 0 outside a restore reconcile's hold                                                                              | `loom.pg.backlog{state="parked"}`                                                   |

A search's worst wait under a writer that stopped before publishing is its lease
(`LOOM_PG_REQUEST_LEASE_SECONDS`): a waiting search publishes an expired delivery itself.
That is above the default wait, so it shows as `outcome="deadline"`, not as a latency.
Readiness does not depend on any of these: every replica reads the same Postgres, so a
lag-driven readiness check would take every replica out of rotation at once.

Every process that runs the delivery workers exports the whole deployment's backlog, and
several may at once, so read the backlog gauges with `max`, not `sum`. The backlog read also
counts the owed deliveries sent alone (`loom.pg.isolated_deliveries`). Every process that
runs publication lanes exports its own reading of the cell's lane slots, from its check each
second (`loom.pg.publish_lane_unheld_s`, how long a slot has had no live row), and of the
unconfirmed markers, from its lanes' sweep: read those with `max` too.

Alerts:

| Signal                                            | Alert when                                                                                                     | Means                                                                                                                                                                     | First step                                                                                       |
| ------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| `loom.pg.search_wait_ms{outcome="deadline"}` rate | above 0 for 5 minutes ([`LoomSearchWaitDeadline`](alerts.md#loomsearchwaitdeadline))                           | a read waited out the deadline: the op answers 503 `PROJECTION_BEHIND`, a report reads on                                                                                 | ClickHouse reachability, then `loom.pg.backlog` and the `pg_delivery` worker's passes            |
| `loom.pg.oldest_pending_age_s{source="memory"}`   | above 2 s (`deliveryOldestPendingSeconds`) for a minute ([`LoomDeliveryBehind`](alerts.md#loomdeliverybehind)) | writes are not reaching ClickHouse: it refuses or does not answer the inserts, or no publication lane runs                                                                | ClickHouse's health, then `GET /v1/health?include=postgres` → `postgres.backlog`                 |
| `loom.pg.backlog{state="parked"}`                 | above 0 for 5 minutes ([`LoomDeliveryParked`](alerts.md#loomdeliveryparked))                                   | a delivery ClickHouse kept refusing, or one a restore reconcile holds (its `last_error` says which)                                                                       | the delivery's `last_error` ([storage authority](../architecture/storage-authority.md#delivery)) |
| `loom.pg.isolated_deliveries`                     | above 100 for 5 minutes ([`LoomDeliveriesIsolated`](alerts.md#loomdeliveriesisolated))                         | owed deliveries are sent alone: ClickHouse fails some rows while others land                                                                                              | the oldest isolated deliveries' `last_error`                                                     |
| `loom.pg.publish_lane_unheld_s`                   | above 20 s, twice the slot TTL ([`LoomPublishLaneUnheld`](alerts.md#loompublishlaneunheld))                    | a publication lane slot has no holder: fewer lanes than `LOOM_PG_PUBLISH_LANES` publish                                                                                   | the `slots not checked` warning in the logs, then the presence and slot rows in `loom.leases`    |
| `loom.pg.unconfirmed_oldest_age_s`                | above 60 s ([`LoomUnconfirmedMarkersOld`](alerts.md#loomunconfirmedmarkersold))                                | a replica has not shown a published row for a minute: searches in its namespace wait, then answer 503                                                                     | the oldest markers in `loom.memory_unconfirmed`, then the replicas' replication queues           |
| no `loom.pg.backlog` point from any process       | for 3 export periods ([`LoomBacklogNotRead`](alerts.md#loombacklognotread))                                    | the reading stopped: the backlog read fails, no delivery pass starts, or the time between two passes' starts (a pass and the interval after it) passes two export periods | the `backlog not read` warning in the `pg_delivery` and `knowledge_pg_delivery` workers' logs    |

### Retention sweeps

Under the Postgres authority the `pg_retention_sweep` and `knowledge_pg_retention_sweep`
workers delete expired idempotency keys, deletion evidence, settled deliveries and
ingestion jobs ([storage authority](../architecture/storage-authority.md#retention-sweeps)),
and read the swept tables' vacuum statistics first in each pass. A pass's row in
`loom.worker_status` carries the rows each sweep deleted (`expired_keys`,
`expired_evidence`, `swept_settled`, `expired_jobs`), `rescans_failed` and
`sweep_seconds`, the time its batches ran.

| Gauge                                            | Reads                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.pg.sweep_backlog_age_s{table}`             | seconds since the first row the sweep would delete from its cursor became deletable; 0 for none. Rows below the cursor show once a rescan reaches them                                                                                                                                                                                                                                                                                                                                                                                                  |
| `loom.pg.sweep_rescan_age_s{table}`              | seconds since the sweep last completed a walk from the head of its index, read from its stored cursor, so a restart keeps it; no point before the first                                                                                                                                                                                                                                                                                                                                                                                                 |
| `loom.pg.table.dead_tuples{table}`               | `n_dead_tup` of a swept table; it restarts at 0 with the statistics (a failover, a crash restart)                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `loom.pg.table.dead_tuple_ratio{table}`          | dead rows over `pg_class.reltuples`, which a failover keeps; no point before the table's first vacuum or analyse                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `loom.pg.table.vacuum_age_seconds{table}`        | seconds since the table's last vacuum; no point with none on record                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `loom.pg.table.xid_age{table}`                   | `age(relfrozenxid)` of a swept table                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `loom.pg.database.xid_age`, `mxid_age`           | `age(datfrozenxid)` and `mxid_age(datminmxid)` of the database: its oldest table sets them, `memory_revisions` included. Postgres stops taking writes near 2^31                                                                                                                                                                                                                                                                                                                                                                                         |
| `loom.pg.database.oldest_xmin_age{holder}`       | transaction ids since the oldest one each holder keeps vacuum's horizon at, 0 for none: `backend` (a session's snapshot or open transaction in this database, or a physical walsender's, which carries a standby's feedback), `replication_slot` (a slot's `xmin`) and `prepared_xact`. A running lazy VACUUM and a logical walsender show a `backend_xmin` and are not counted                                                                                                                                                                         |
| `loom.pg.database.oldest_snapshot_age_s{holder}` | seconds the oldest snapshot each holder of `oldest_xmin_age` keeps the horizon at has been held, 0 for none: `backend` (a session's open transaction in this database, from its `xact_start`, which another role's session shows only to a role with `pg_read_all_stats`; or a standby's feedback), `replication_slot` (a slot's `xmin`) and `prepared_xact` (from its prepare). A standby's or a slot's `xmin` is timed from the first read that found it behind every running transaction; Postgres keeps no time for it, so a new reader starts at 0 |
| `loom.pg.database.catalog_xmin_age`              | transaction ids since the oldest `catalog_xmin` of a replication slot: a lagging logical slot. It holds back vacuum of the system catalogs, not of Loom's tables, and so has no alert of its own; the `datfrozenxid` it holds back shows in `xid_age`                                                                                                                                                                                                                                                                                                   |
| `loom.pg.sweep_reading_age_s{table}`             | seconds since the table's backlog was last read                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `loom.pg.stats_reading_age_s{worker}`            | seconds since the worker last read the vacuum statistics                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |

The gauges above the last two are dropped two export periods after their reading, so a
process that lost the workers lease stops exporting them. The two reading ages are
exported however old: a process whose readings stopped exports a growing age. Several
processes may export at once; read the gauges with `max` and the reading ages with `min`.

Between two passes' readings are at most a pass deadline plus the idle interval (70 s at
the defaults), so every alert on a cut gauge reads it through `max_over_time` over 5
minutes. The window must stay longer than the pass deadline (four
`LOOM_PG_DELIVERY_INTERVAL_SECONDS`, at least 60 s) plus
`LOOM_PG_DELIVERY_IDLE_INTERVAL_SECONDS` when those change.

| Signal                                                            | Alert when                                                                                                                            | Means                                                                                                                                               | First step                                                                                                                                            |
| ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.pg.sweep_backlog_age_s` by `table`                          | above 900 s for 15 minutes ([`LoomSweepBehind`](alerts.md#loomsweepbehind))                                                           | the sweep is behind: caught up it reads about 0, and at most a pass and an interval                                                                 | the runbook below                                                                                                                                     |
| `loom.pg.sweep_rescan_age_s` by `table`                           | above `2 × LOOM_PG_SWEEP_RESCAN_SECONDS` ([`LoomSweepRescanStale`](alerts.md#loomsweeprescanstale))                                   | rows below the cursor have gone uncollected that long: rescans fail, usually under a held horizon                                                   | `rescans_failed` and the noted failures on the worker's passes, then the horizon alert                                                                |
| `loom.pg.table.dead_tuples` and `dead_tuple_ratio` by `table`     | above 10,000 and above 0.2 for 30 minutes ([`LoomTableBloat`](alerts.md#loomtablebloat))                                              | vacuum is not keeping up with the table                                                                                                             | `pg_stat_progress_vacuum`, the horizon alert, then the autovacuum cost parameters ([Postgres operations](./postgres.md#vacuum-and-wraparound))        |
| `loom.pg.database.xid_age`, `mxid_age` or `loom.pg.table.xid_age` | above 1,000,000,000 ([`LoomTransactionIdWraparound`](alerts.md#loomtransactionidwraparound))                                          | freezing is falling behind toward the 2^31 limit at which Postgres stops taking writes                                                              | [Postgres operations](./postgres.md#vacuum-and-wraparound)                                                                                            |
| `loom.pg.database.oldest_xmin_age` by `holder`                    | above 10,000,000 for 5 minutes ([`LoomXminHorizonHeld`](alerts.md#loomxminhorizonheld))                                               | something holds the horizon: vacuum removes no dead row in any table of the database while it does                                                  | by `holder`: `pg_stat_activity` (`backend_xmin`, `xact_start`, `state`), `pg_replication_slots` (`xmin`, `active`) or `pg_prepared_xacts`             |
| `loom.pg.database.oldest_snapshot_age_s` by `holder`              | above 60 s ([`LoomSnapshotHeld`](alerts.md#loomsnapshotheld))                                                                         | a session, a prepared transaction, a slot or a standby has held a snapshot a minute: the delivery queues' dead rows stay and the lanes' claims slow | by `holder`: the oldest `xact_start` in `pg_stat_activity` or `backend_xmin` in `pg_stat_replication`, `pg_replication_slots`, or `pg_prepared_xacts` |
| `loom.pg.sync_standbys_dropped`                                   | above 0 ([`LoomSyncStandbysDropped`](alerts.md#loomsyncstandbysdropped))                                                              | `synchronous_standby_names` is empty under `LOOM_PG_DURABILITY=synchronous`: the primary alone acknowledges commits                                 | the HA manager's standbys; until restored, a failover follows the [failover runbook](backup-and-recovery.md#after-a-postgres-failover)                |
| `loom.pg.journal_ahead_s`, or no point for 6 hours                | below 42 hours for 5 minutes, none added for 6 hours or more ([`LoomJournalPartitionRefused`](alerts.md#loomjournalpartitionrefused)) | the journal partition worker's DDL is refused pass after pass, its reads fail, or it does not run                                                   | the worker's status, then its `a lock was not taken` warning and the lock or the snapshot its DDL waits for                                           |
| `loom.pg.journal_ahead_s`                                         | below 24 hours for 5 minutes ([`LoomJournalPartitionsShort`](alerts.md#loomjournalpartitionsshort))                                   | the partition worker is not adding partitions; a commit whose hour has none fails                                                                   | the `pg_journal_partitions` worker's status                                                                                                           |
| `loom.pg.journal_past_horizon_s`                                  | above 2 hours for 5 minutes ([`LoomJournalPastHorizon`](alerts.md#loomjournalpasthorizon))                                            | the partition worker has not dropped a partition past the horizon                                                                                   | the `pg_journal_partitions` worker's status, then the partition's rows                                                                                |
| `min` by `table` of `loom.pg.sweep_reading_age_s`, or no point    | above `2 × LOOM_PG_SWEEP_RESCAN_SECONDS` ([`LoomSweepReadingsStopped`](alerts.md#loomsweepreadingsstopped))                           | sweep readings stopped: the longest a table goes unread on purpose is a failed rescan's interval                                                    | the `backlog of ... not read` warning in the retention workers' logs, then their status                                                               |
| `min` by `worker` of `loom.pg.stats_reading_age_s`, or no point   | above 5 minutes ([`LoomPostgresStatsReadingsStopped`](alerts.md#loompostgresstatsreadingsstopped))                                    | statistics readings stopped: the read fails, or no retention pass starts                                                                            | the `vacuum statistics not read` warning in the retention workers' logs, then their status                                                            |

Rows that read "no point" do so only under the Postgres authority, where the workers run.

Four more rules read readings outside the retention pass, each with `max` of its last point:
`loom.pg.sync_standbys_dropped`, from every process's lane check each second, and the memory
journal's partition worker's `loom.pg.journal_ahead_s` (two rules) and
`loom.pg.journal_past_horizon_s`, from each of its passes every 10 seconds, as its adds left
the partitions. A caught-up journal holds the current hour and the 48 after it, so
`journal_ahead_s` reads between 48 and 49 hours, and with no partition added it falls a
second each second: below 42 hours, none has been added for at least 6 hours. A worker that
stops or cannot read its partitions exports no point, which the first of the two rules also
fires on once none has come for 6 hours.

Runbook for a sweep that stays behind. Read the worker's recent passes in
`loom.worker_status`. A pass that ends behind ran its batches for half its pass
deadline (`sweep_seconds` about 30 at the defaults); the cell's ceiling for that table
is its rows over `sweep_seconds` in such a pass (`expired_keys / sweep_seconds` for
idempotency keys). Passes that do not end behind while the age grows are failing:
the worker's failure streak and `last_error`, or the rescan alert. Passes that end behind
while the age keeps growing over an hour mean the cell's traffic is past one sweeper,
which the design has no setting to raise: close the cell to new orgs with
`loom cell limit --cell <cell> --closed` so the next org is placed elsewhere, and move an
org whose own rate is the cause to another cell.

### Integrity invariants

Each of these gauges should read 0 forever, except five, and `LoomIntegrityInvariantBroken`
fires when any other reads above 0. `loom.integrity.graph_facts_unlinked` is what the last
`graph_relink` pass linked and keyed, and reads 0 on the pass after. The links a pass left
without a key (their memory is gone or stored under another user, or a `high` memory does
not name the pair) are a line of the worker's log and no count of the gauge.
`divergent_entities` counts memories whose search documents a write could not see yet when
it copied their entities, and the `entity_extractor` worker's heal copies them every
`LOOM_ENTITY_HEAL_INTERVAL_SECONDS` (900 s). `tombstone_status_drift`,
`active_past_valid_to` and `orphan_graph_namespaces` read above 0 on ordinary data, and
nothing repairs them: the expiry sweep's tombstone, `memory.clear` and the tombstone of a
summary whose sources are gone keep a row's status, nothing retires a row when its own
`valid_to` passes, and deleted memories and documents keep their entity edges, so a
namespace whose memories and documents are all gone counts as an orphan graph until it is
erased. These four are [Watch](#watch) rows.

The process holding the workers lease reads them in a walk over every org, one step every
`LOOM_OTEL_INVARIANTS_STEP_S` (30 s): a step reads one slice of `LOOM_REPAIR_SLICE_ROWS`
memory keys (50,000) of one org, and the namespace counts of the namespaces whose last key
the slice holds. Every memory statement fixes the org and bounds its key range, so a step
reads the same memory rows in a deployment of any size, and a walk takes one step per slice:
some 40 hours for 250 million memory rows. A step reads entity edges, chunks and retired
ingestions only in the namespaces between its slice's first and last namespace that hold no
memory row, and in those the slice ends with no live memory; a step inside one large
namespace reads none of them. In each of those namespaces it reads all the edges and chunks,
so the step whose slice spans a knowledge collection, which holds no memory, reads the whole
collection's edges and chunk liveness columns, and a walk reads each collection once. A new
walk starts once `LOOM_OTEL_INVARIANTS_PROBE_S` (3600 s) has passed since the last one
started, so a small deployment walks once an hour.

Each gauge reads the greater of the last finished walk's count and the count of the walk in
progress, so a breach shows on the step that finds it, and a repaired one leaves the gauge
within two walks of the repair. `loom.embed.pending` is a backlog that drains, and it reads
the last finished walk's count. `loom.integrity.census_walk_seconds` is how long the last
walk took, which bounds how late a breach shows: within two walks, and the wait between
them, of the write that made it. Until the first walk finishes, a gauge reads only a count
above 0. The walk's place and counts are kept in `loom.worker_status` under
`integrity_census` after every step (`/v1/admin/workers.status` lists it), so a restart, a
deploy or a lease move goes on where it stopped. The census levels,
`loom.ch.mutations_pending` and `graph_facts_unlinked`, are read whole every
`LOOM_OTEL_INVARIANTS_PROBE_S`.

No gauge counts entity vectors whose memory row is gone: no slice of the memory key holds an
entity vector's memory. The `orphan_vector_reconcile` worker removes the entity vectors of
every orphaned vector it repairs, and `loom erasure-re-verify --org ORG --orphan-graph` ends
with their count over the deployment.

| Metric                                                          | A non-zero value means                                                                                                                                                              | Repair                                                                          |
| --------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| `loom.integrity.divergent_entities`                             | entities differ between `loom.memory` and `loom.memory_embeddings` for a memory                                                                                                     | the `entity_extractor` worker's heal, every `LOOM_ENTITY_HEAL_INTERVAL_SECONDS` |
| `loom.integrity.orphan_vectors`                                 | embedded vectors whose memory row is gone                                                                                                                                           | `orphan_vector_reconcile` worker                                                |
| `loom.integrity.orphan_graph_namespaces`                        | namespaces with entity edges but no live memory or knowledge                                                                                                                        | none: `loom erasure-re-verify --org ORG --orphan-graph` lists them              |
| `loom.integrity.live_ns_unregistered`, `live_rows_unregistered` | live memory in namespaces with no `loom.namespaces` row                                                                                                                             | register the namespace, or `loom namespaces-adopt`                              |
| `loom.integrity.dim0_with_vector`                               | rows with a vector but `embedding_dim = 0`, invisible to search                                                                                                                     | `loom integrity-repair --apply`                                                 |
| `loom.integrity.tombstone_status_drift`                         | rows with `tombstoned_at` set and another status                                                                                                                                    | none: `loom integrity-repair` lists the rows                                    |
| `loom.integrity.active_past_valid_to`                           | active rows past their own `valid_to`                                                                                                                                               | none: `loom integrity-repair` lists the rows                                    |
| `loom.integrity.high_with_embedding`                            | high-sensitivity rows that still have a live embedding row                                                                                                                          | `loom sensitivity-sweep --apply`                                                |
| `loom.integrity.graph_facts_unlinked`                           | graph facts the last `graph_relink` pass found with no row link at their memory's current value, and linked, plus the row links it found without their memory's sort key, and keyed | none: the next pass reads 0                                                     |

The repair commands are described in [maintenance](./maintenance.md#backfills-and-repairs).

## Metrics

Loom exports OpenTelemetry metrics every `LOOM_OTEL_METRICS_EXPORT_INTERVAL_S` seconds
(default 60). With `LOOM_OTEL_EXPORTER=ch` (the default when no OTLP endpoint is set)
they are written straight into `default.otel_metrics_sum`,
`default.otel_metrics_histogram` and `default.otel_metrics_gauge` on the same ClickHouse
service (in `LOOM_CLICKSTACK_DATABASE` when it is set, here and below), the tables
ClickStack/HyperDX reads; set `LOOM_OTEL_EXPORTER_OTLP_ENDPOINT` to
ship to a collector instead. Counters and histograms are cumulative unless
`LOOM_OTEL_METRICS_DELTA_TEMPORALITY=true`. The boot log confirms the exporter:

```text
OTel metrics initialized — emitting every 60s (cumulative temporality, gauge heartbeat …s) to default.otel_metrics_{sum,histogram,gauge}
```

Labels come from a closed set (operation, worker, bounded enums); no metric carries an org,
namespace, trust, consumer, process id, key, user id, session id or query text
(`tests/unit/test_domain_metrics.py` enforces it). One namespace's figures are on its spans
and in `loom.agent_events`. The full catalogue, grouped by requests and cost, retrieval
quality, memory writes, backlogs, integrity and the code index, is in
[telemetry](../features/observability/telemetry.md).

Starting queries:

```sql
-- mean top similarity across the deployment, from each series' latest cumulative point
SELECT round(sum(s) / greatest(sum(c), 1), 3) AS mean_top_similarity
FROM (
    SELECT anyLast(Sum) AS s, anyLast(Count) AS c
    FROM default.otel_metrics_histogram
    WHERE MetricName = 'loom.search.top_similarity' AND TimeUnix > now() - INTERVAL 1 HOUR
    GROUP BY ResourceAttributes['service.instance.id'], Attributes
);

-- mean top similarity of one namespace's searches in the last hour, from their spans
SELECT round(avg(toFloat64OrZero(SpanAttributes['loom.search.top_similarity'])), 3)
       AS mean_top_similarity
FROM default.otel_traces
WHERE Timestamp > now() - INTERVAL 1 HOUR
  AND SpanAttributes['loom.namespace'] = 'my-namespace'
  AND SpanAttributes['loom.search.top_similarity'] != '';

-- every gauge's latest value
SELECT MetricName, anyLast(Value) AS latest
FROM default.otel_metrics_gauge
WHERE TimeUnix > now() - INTERVAL 5 MINUTE
GROUP BY MetricName ORDER BY MetricName;
```

The first query reads cumulative histograms, so it is a lifetime mean; for a
windowed mean, difference each point against the previous point of its series (the
correction in `deploy/hyperdx_dashboards.md`, "The cumulative-counter correction").

## Dashboards

[`deploy/hyperdx_dashboards.md`](../../deploy/hyperdx_dashboards.md) is the ClickStack
and HyperDX setup guide and SQL panel cookbook; the ClickStack integration itself is
described in [ClickStack](../features/integrations/clickstack.md).

- **No collector.** Loom writes OTel rows directly into `default.otel_*` on its own
  ClickHouse, so a hosted ClickStack needs only its sources pointed at the existing
  tables (`deploy/clickstack_sources.sh` scripts that). Where no HyperDX install created
  them, apply `schemas/otel/clickstack_otel_tables.sql` once by hand; every statement is
  `IF NOT EXISTS`.
- **Two traps the panels avoid.** The HTTP request span is a separate root, and
  provider spans also carry `loom.operation`. Filter request panels on
  `SpanAttributes['loom.call.root'] = 'true'` so only exported call attempts count.
  Cumulative metrics need a per-series delta: `sum(Value)` over a window sums running
  totals.
- **The code index board.** [`deploy/dashboards/code_plane.json`](../../deploy/dashboards/code_plane.json)
  is the source of truth for the "Loom — Code Plane" dashboard: every tile with its
  source and SQL, and the tiles that carry an `alert` block with threshold and reason, each
  a chart rule or a [Watch](#watch) row.
  Provision from the JSON rather than editing tiles in the UI, so the next rebuild
  matches.
- If panels stay empty, check `docker logs loom-server 2>&1 | grep -i otel`. Spans are
  flushed every few seconds; metrics once per export interval. A missing table shows as
  `default.otel_traces does not exist … Self-disabling span export`.

## Logs, traces and query attribution

- **Logs.** `docker logs loom-server` and `docker logs loom-workers`.
  `LOOM_LOG_FORMAT=json` for a log pipeline, `LOOM_LOG_LEVEL` for verbosity. The boot log
  names the resolved providers and each applied migration; the supervisor logs every
  failed pass and the `DEGRADED` line.
- **The ledger.** `loom.agent_events` has one row per operation: `operation`, identity
  columns, `request_id`, `trace_id`, `latency_ms`, `success`, `error_code`, tokens,
  `upstream_cost_usd`, `model`, `consumer`, `traffic_class`, `build_commit`, `instance`
  and `instance_label`. `loom.audit_log` records who changed what, with a per-row content
  hash ([audit](../features/observability/audit.md)).
- **Traces.** Spans go to `default.otel_traces` (or the OTLP endpoint), tagged
  `loom.org`, `loom.namespace`, `loom.agent`, `loom.operation`, `loom.request_id` and
  `enduser.id`. With Langfuse configured the span tree also goes to Langfuse
  ([Langfuse](../features/integrations/langfuse.md)). Every HTTP response carries
  `X-Request-Id` (the client's, when it sends one of 1 to 64 letters, digits, `.`, `_` or `-`)
  and `X-Trace-Id`.
- **Every ClickHouse query is attributed** in its `log_comment` setting:

| `log_comment`                  | Issued by                                                         |
| ------------------------------ | ----------------------------------------------------------------- |
| `<operation> <request_id>`     | a request (HTTP or MCP)                                           |
| `worker.<name>`                | a worker pass                                                     |
| `cli.<command>[.<subcommand>]` | a `loom` command (not `loom serve`)                               |
| `untagged:<module>.<function>` | anything else; a background loop should call `set_query_tag(...)` |

With `LOOM_CH_LOG_COMMENT_STATEMENT_DIGEST=true` a statement digest follows the tag, so
match with a trailing `%`. Under the Postgres authority a read counted on an org's scan slot
ends its `log_comment` with `scan_slot` ([search cost per
tenant](../architecture/failure-and-recovery.md#search-cost-per-tenant)).

```sql
-- which operations cost ClickHouse the most in the last hour
SELECT splitByChar(' ', log_comment)[1] AS source,
       count() AS queries, sum(read_bytes) AS bytes, sum(query_duration_ms) AS ms
FROM system.query_log
WHERE type = 'QueryFinish' AND event_time > now() - INTERVAL 1 HOUR AND log_comment != ''
GROUP BY source ORDER BY ms DESC LIMIT 20;

-- one request end to end
SELECT * FROM loom.agent_events WHERE request_id = '<id>';
```

`LOOM_INSTANCE_LABEL` (required outside the compose files) keeps a laptop or test
server's rows separable from the deployment's own in both queries. After a colour swap,
`loom deploy-delta` compares the ledger and the statement shapes on each side of the swap.
It reads `--window-min` minutes on each side (default 60), so run it once that window has
passed, and keep your own read-back traffic out of it: requests right after a swap run on
cold caches and inflate the after-side latency.

## Rate limits and traffic classes

Every request draws from token buckets keyed by operation class: one per namespace, one
per org (three times the namespace size) and one per credential within the org
(`LOOM_RATELIMIT_SUBJECT_FRACTION` of the org's)
([rate limits](../architecture/failure-and-recovery.md#rate-limits)). Over the limit, the
response is 429 `RATE_LIMITED` with `Retry-After` and `X-RateLimit-*` headers.

| Class                       | Operations                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | Per-namespace burst / sustained |
| --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------- |
| `memory`                    | `memory.*`, `conversation.*` (except the exact-key reads and `memory.import`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | 100 / 17 per second             |
| `memory.read`               | exact-key reads: `memory.get`, `memory.bulk_get`, `memory.history`, `working_memory.get`, …                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | 300 / 50 per second             |
| `memory.import`             | `memory.import`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | 10 / 2 per second               |
| `knowledge.search`          | `knowledge.search`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | 20 / 3 per second               |
| `knowledge.query`           | `knowledge.query`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | 20 / 3 per second               |
| `knowledge.read`            | the other `read_only` `knowledge.*` ops, `knowledge.inspect`, `knowledge.schema_checks.list`, `knowledge.grep` and `knowledge.citations.check` aside (`knowledge.get`, `knowledge.list`, …), the writer reads `knowledge.corrections.get`, `knowledge.corrections.list` and `knowledge.source.worker_resources`, and the admin reads `knowledge.suites.get`, `knowledge.suites.list`, `knowledge.suites.results`, `knowledge.gaps.list`, `knowledge.query_history.list`, `knowledge.source.worker_profiles`, `knowledge.source.push_status` and `knowledge.source.worker_assign_preview` | 50 / 10 per second              |
| `knowledge.citations.check` | `knowledge.citations.check`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | 10 / 1 per second               |
| `knowledge.add`             | every other `knowledge.*` op, `knowledge.inspect`, `knowledge.schema_checks.list`, `knowledge.grep`, `knowledge.synthesize` and `knowledge.dedup_list` included                                                                                                                                                                                                                                                                                                                                                                                                                          | 10 / 2 per second               |
| `code`                      | `code.*` (except `code.outcome`, which draws from `memory`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | 60 / 10 per second              |
| `insights.query`            | `insights.query`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | 20 / 3 per second               |
| `assistant.ask`             | `assistant.ask` and the assistant's chat route                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | 10 / 1 per second               |
| `skill.delete`              | `skill.delete`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | 10 / 1 per minute               |
| `default`                   | everything else                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | 50 / 10 per second              |

Requests are classed as `production`, `interactive` or `bench` (token claim from
`loom mint-token --traffic-class`, else the namespace's registration, else the request's
hint); the response header `X-Loom-Traffic-Class` says which. Bench traffic gets its
own, smaller buckets (`LOOM_RATELIMIT_CLASS_FRACTIONS`) and lower ClickHouse priority,
so a benchmark cannot spend production's budget. Limits are enforced per replica; see
`LOOM_REPLICA_COUNT` in [failure and recovery](../architecture/failure-and-recovery.md).
`POST /v1/admin/ratelimit.set` with `{namespace|org, op_class, capacity, rate}` (or
`clear: true`) overrides a bucket. The override is stored in `loom.runtime_overrides`, and
every process adopts it within `LOOM_RUNTIME_OVERRIDES_REFRESH_SECONDS` (default 10); it
survives a restart. `POST /v1/admin/budget.set` stores latency-budget overrides the same
way. Bucket fill itself stays per host.

## Loom call observations

Each registered HTTP operation under `/v1/{op}` and each MCP `tools/call`
that passes the endpoint's checks and whose `id` is within
[its rule](../reference/mcp.md#errors) records one span with
`loom.call.root=true`. Its attributes:

| Attribute                                              | Meaning                                                                                |
| ------------------------------------------------------ | -------------------------------------------------------------------------------------- |
| `loom.call.transport`                                  | `http` or `mcp`                                                                        |
| `loom.call.origin`                                     | Declared `tool` or `hook`; `unknown` when absent or invalid; `worker` on a worker pass |
| `loom.call.caller_type`                                | Declared `agent`, `plugin`, `sdk` or `cli`; `worker` on a worker pass                  |
| `loom.call.outcome`                                    | `success`, `refusal`, `error` or `timeout`, the same on both transports                |
| `loom.call.hook_name`, `loom.call.hook_event`          | The plugin hook script and host event that made the call                               |
| `loom.call.client`                                     | Declared client, any identifier (the plugins send `claude-code` and `codex`)           |
| `loom.prompt.conversation_id`, `loom.prompt.prompt_id` | Supplied conversation and turn                                                         |
| `gen_ai.conversation.id`                               | The supplied conversation, under its OpenTelemetry GenAI name                          |
| `loom.prompt.tool_call_id`                             | Supplied tool-call correlation                                                         |
| `loom.benchmark.run_id`, `.case_id`, `.variant`        | Supplied evaluator correlation                                                         |

Origin and the supplied IDs are caller-declared. They grant no permissions and
never change a memory row's session, the tenant identity or capture consent. A
code call's trace and outcome rows store the declared conversation in their
`session_id` column and a client derived from the declared one in their
`client` column, and a trace row stores the declared origin in its `origin`
column, all as telemetry
([agent-use telemetry](../architecture/agent-use-telemetry.md)). A caller
cannot declare `worker`; the server sets it on its own worker passes, which
are not received calls. Use opaque IDs, never credentials or prompt text:
accepted IDs are exported as supplied. Over HTTP they are recorded before the
token is checked, so a refused HTTP call without a valid token carries them
too: count a benchmark's calls by its IDs together with `loom.org`. A call
made with a token whose org is `*` or empty has `loom.org` `-` until it is
admitted; the request span of an MCP batch keeps `-`.

HTTP callers send the fields as headers: `X-Loom-Call-Origin`,
`X-Loom-Caller-Type`, `X-Loom-Client`, `X-Loom-Hook-Name`, `X-Loom-Hook-Event`,
`X-Loom-Conversation-Id`, `X-Loom-Prompt-Id`, `X-Loom-Tool-Call-Id`,
`X-Loom-Benchmark-Run-Id`, `X-Loom-Benchmark-Case-Id` and
`X-Loom-Benchmark-Variant`. An identifier is at most 128 ASCII letters,
digits, `_`, `.`, `:` or `-`; an invalid one is dropped. MCP callers send the
snake-case fields in `params._meta.loom` (`origin` for the origin), which
take precedence over headers. The Claude Code and Codex plugins declare
`tool` for the agent's MCP calls and `hook` for their hooks.

Each call starts its own trace, because Langfuse erasure deletes whole traces
and one MCP batch can hold calls for several namespaces. The call span is no
span's child: it links to the span it runs under and to a supplied
`traceparent`, which Langfuse also gets as `loom_parent_trace_id` metadata. A
`traceparent` header parents the request span on both transports;
`params._meta.traceparent` parents none. The span a call runs under (the
request span, or the batch entry span in a batch) carries the same tenant
identity, so ClickStack's per-span erasure finds it, and is left out of
Langfuse. An MCP batch's request span carries only the token's org and
subject, since its calls can name different namespaces. An HTTP op's
`X-Trace-Id` names the call's trace, not the request span's.

Count calls with `loom.call.root=true`, one span per received attempt
(`SpanId`), not `ParentSpanId = ''`: the request span is a root too. Batch
wrappers (`mcp.batch.entry`), `/v1/me/*` routes and MCP methods other than
`tools/call` are not calls. Sampling and span filters still apply, so a
missing observation does not prove zero calls. `LOOM_OTEL_EXCLUDED_URLS` drops
request spans but not call spans. Builds that do not set `loom.call.root` are
not counted, so panels on it undercount while such a build still serves during
a rolling upgrade. A call's `loom.operation` is the op it resolves to, or for
a refusal the op its ledger row names. A call that resolves no op keeps its
tool label (`loom_op`, `loom_activate` or `tools/call`): `loom_activate`, an
unknown tool, or a call refused before its tool resolves, such as an
unsupported protocol version. A `loom_op` catalog read is `loom_op.help`.

A call span covers the call's gates, its handler and the rows written after it;
op budgets count from the outermost ASGI layer to the handler's return, less the
request's waits on model providers. The request span adds response serialization
and the request's tail writes, which is what a client waits for. Over HTTP the
call span opens before the token check. Over MCP it opens when the endpoint
dispatches a `tools/call` entry: a request the endpoint refuses before
dispatching its entries (`mcp_endpoint` in `server/transport/mcp.py`: the
bearer, the protocol header, the body, the batch size) records only its request
span, with its HTTP status. So does a `tools/call` with a request id outside its
rule, which is refused when it is dispatched and answers HTTP 200: it has no call
span (in a batch, only its entry span), no ledger row and no counter. A batch
entry whose answer the endpoint replaces
with "send this request individually" keeps the outcome of the call that ran. A
call that fails with `error` or `timeout` sets the span status to `Error`. A
`refusal` (bad input, auth, or capacity such as `OVERLOADED`) does not, so the
error-rate panel leaves out load shedding. Count refusals by
`loom.call.outcome`.

Provider and retrieval stages are children of the call span and keep their
own measured usage; missing usage or price stays unknown.

## Related

- [Troubleshooting](./troubleshooting.md): symptom-first runbooks for what these
  signals catch
- [Telemetry](../features/observability/telemetry.md): the metric and span catalogue
- [Cost and usage](../features/observability/cost-and-usage.md) and
  [audit](../features/observability/audit.md)
