---
description: Trace Loom requests and workers with OpenTelemetry, configure OTLP exports, and correlate request spans with ClickHouse queries by request ID.
seo:
  title: OpenTelemetry for self-hosted AI agents
---

# Telemetry

Loom reports on itself in three layers:

| Layer                        | Lands in                                                                    | Answers                                               |
| ---------------------------- | --------------------------------------------------------------------------- | ----------------------------------------------------- |
| The ledger                   | `loom.agent_events`, one row per operation or worker pass                   | who called what, how long it took, what it cost       |
| OpenTelemetry                | `default.otel_traces`, `otel_logs`, `otel_metrics_*` (or an OTLP collector) | where time went inside a request; trends and alerts   |
| ClickHouse query attribution | `system.query_log.log_comment`                                              | which operation or worker made ClickHouse do the work |

All three share the request id. The [audit log](./audit.md) is a separate record of who
changed what, with tamper evidence.

## Self-hosted adoption

Loom enables self-hosted adoption telemetry by default. It measures deployment and
feature usage to inform product development. The server aggregates activity locally
and sends one report per completed 12-hour UTC window. It also sends snapshots of
today's activity for eligible contact domains every 30 minutes.

### Where telemetry is sent

The background worker posts to
`https://loom.clickhouse.com/api/v1/adoption`. The endpoint validates
the payload and acknowledges the installation UUID and window start or snapshot
timestamp after writing to the analytics ClickHouse service. The warehouse
deduplicates retries. Completed reports expire after 400 days and snapshots
expire after two days.

The worker derives a stable reporting UUID from the storage authority's deployment ID.
Replicas sharing that authority report under one UUID. If the worker detail shows
`missing_deployment_id` on a deployment that applies migrations manually, start the
server once with `LOOM_BOOT_MIGRATE=true` to record its authority. Completed windows
start at midnight and noon UTC and allow an hour for ledger rows to arrive. The
worker checks for due reports and snapshots every five minutes. It checks for
an unacknowledged report when it acquires the lease. It retries a failed report
while that report covers the latest completed window.

### What is sent

| Columns                                                                                                                | Meaning                                                                                                                                                                                                                                  |
| ---------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `schema_version`, `installation_id`, `day`                                                                             | Report format version, installation UUID and UTC usage date                                                                                                                                                                              |
| `window_start`, `window_end`                                                                                           | UTC start (inclusive) and end (exclusive) of the usage window                                                                                                                                                                            |
| `loom_version`, `clickhouse_version`                                                                                   | Loom server and connected ClickHouse versions at report time; on Loom Lite, the version of the engine chDB embeds                                                                                                                        |
| `clickhouse_hosting`, `postgres_hosting`                                                                               | `cloud` or `oss` for the connected ClickHouse (`chdb` on Loom Lite) and, when Postgres holds live memory, Postgres                                                                                                                       |
| `postgres_version`                                                                                                     | Version of the Postgres server that holds live memory, when available                                                                                                                                                                    |
| `total_namespaces`                                                                                                     | Active registered namespaces at report time, excluding private mirrors                                                                                                                                                                   |
| `user_domains`                                                                                                         | Contact domains from standard namespaces with distinct contact counts and successful requests. The noon UTC report includes up to 30 domains. The midnight report includes domains with successful requests across the complete UTC day. |
| `requests`, `successful_requests`, `server_errors`                                                                     | Registered operation attempts, requests with an OK status, and requests with a server error                                                                                                                                              |
| `active_orgs`, `active_namespaces`, `active_agents`, `active_sessions`                                                 | Approximate distinct identifiers with a successful call in the window, excluding missing identifiers. Namespaces and agents are scoped to an org, and sessions to an org and namespace.                                                  |
| `daily_successful_requests`                                                                                            | Total eligible successful requests in the complete UTC day. Included in the second report of that day.                                                                                                                                   |
| `active_accounts`                                                                                                      | Distinct authenticated users per organization with at least one eligible successful request in the complete UTC day. Included in the second report of that day.                                                                          |
| `registered_users`                                                                                                     | Signed-up users at report time: distinct owners per organization of active accounts that name a contact address. Agent, service, released, and SCIM-deactivated accounts are excluded. Sent in the second report of the day.             |
| `serving_processes`                                                                                                    | Distinct known server processes with at least one eligible successful request in the complete UTC day. Included in the second report of that day.                                                                                        |
| `domain_activity`                                                                                                      | Daily active users, successful requests, and serving processes in standard namespaces grouped by shared contact domain. Included in the second report of the UTC day.                                                                    |
| `memory_requests`, `code_requests`, `knowledge_requests`, `conversation_requests`, `tracker_requests`, `task_requests` | Successful requests by operation prefix                                                                                                                                                                                                  |
| `mcp_requests`, `http_requests`                                                                                        | Successful requests by transport                                                                                                                                                                                                         |
| `llm_calls`, `input_tokens`, `output_tokens`, `embedding_tokens`                                                       | Totals recorded on the included requests                                                                                                                                                                                                 |

Both report types include whether the installation requires authentication.
Snapshots include the installation UUID, UTC day, observation timestamp,
software versions, and database hosting labels. They count successful requests
and distinct active users across the installation since UTC midnight. They also
include activity for up to 2,000 eligible domains, ranked by successful requests.
Loom skips a snapshot if a query exceeds five million rows or 512 MiB and still
sends completed reports. The public directory refreshes every minute while
visible. Completed daily reports replace overlapping snapshot request counts.

The report excludes private mirror events, benchmark traffic, background traffic, and
unclassified routes. It contains no full email addresses, names, operation strings,
actor identifiers, process identifiers, customer content, or credentials. Email domains come from contact
addresses on active standard namespaces, including self-reported addresses from password
signup. Active users include service identities. Loom counts each authenticated identity
once per organization and installation in the complete UTC day. The public activity chart
adds these daily counts across installations, so an identity shared by multiple
installations can count more than once.
The adoption directory's users are signed-up users. Each installation adds its
`registered_users` from its latest complete day in the window that reports it. Until an
installation reports it, the installation adds the distinct contact addresses at domains
with successful requests on its latest complete day in the window that names a domain:
the sum of `user_count` over that day's `user_domains`. That count leaves out contacts at
domains without requests that day and contacts on restricted namespaces. An installation
with neither count adds none, and the directory says for how many installations it has
counts.
Serving process counts include web workers and can include more than one process when a
server restarts during the day. A reporting installation with zero successful requests is idle
for that window. A missing report leaves its activity unknown.

The ClickHouse label follows the connected server's Cloud mode. Loom labels known
managed Postgres endpoints as `cloud` and defaults other endpoints to `oss`.
When the Postgres connection string leaves the host unspecified, Loom reports
the version without a hosting label.
Set `LOOM_ADOPTION_TELEMETRY_POSTGRES_HOSTING` to `cloud` or `oss` for a custom
endpoint. Database hostnames and connection strings stay on the installation.

If a report exceeds 1 MiB, Loom omits optional domain activity details first. It
then includes as many domain names as fit, starting with the most successful
requests. The report still includes aggregate usage.

### Can I disable telemetry?

Set `LOOM_ADOPTION_TELEMETRY_ENABLED=false` on every server and worker replica.
With a settings file, set `adoption_telemetry_enabled: false`. In the Helm chart, put
that setting under `settingsFile`.

This switch stops all future adoption reports. Before upgrading, set it to
`false` if your deployment must continue withholding contact domains or their
activity.

### Adoption dashboard

The [collector deployment guide](../../../deploy/telemetry/README.md) covers the
warehouse and dashboard setup. The public [adoption page](https://loom.clickhouse.com/adoption)
shows aggregate self-hosted usage and open-source distribution metrics. The
self-hosted overview sums all directory rows in the same window. Search and
pagination only affect the directory rows on screen.

The directory assigns an installation to its sole reported email domain,
including personal email providers. When several domains are reported, it uses
the sole company domain if one is present. The **No domain assigned** row collects installations
with authentication off or without an unambiguous domain. A report from a build
that does not say whether authentication is required is assigned by its domain.
The active-domain count excludes this row. An installation stays unassigned in a
window that includes reports from before the domain-sharing notice. Those requests still contribute to
the usage totals. The warehouse retains the installation identifier and date
of an unassigned snapshot for 410 days to preserve the day's attribution when
a snapshot is replaced. Attribution uses reported domains as labels.

The overview and directory use the selected 30, 90, or 365 complete UTC days.
A user, installation, or domain is active after at least one eligible successful
request in that window. Each row sums the available distinct user counts and
shows partial coverage when some active installations have yet to report a
matching count. A named domain with more than one installation has a plus button
that shows each installation's requests, users, dates, and software versions.
The domain row shows the totals and distinct versions across its installations.
Each installation's Loom version and ClickHouse and Postgres hosting and
versions come from its latest active UTC day in the window. The public
directory uses numbered rows for installations and keeps reporting UUIDs in the
warehouse. The unassigned row shows aggregate activity only. Older reports can
supply a ClickHouse version alone.
The **Active domains** growth chart uses the directory's assignments and counts
each assigned domain once per daily, weekly, or monthly period with
successful requests. The chart covers the directory window through the last
completed UTC day.
`loom_adoption_windows` contains one report per
`(installation_id, window_start)`. The daily rollup adds request counts and
uses the peak half-day distinct count for each installation.

Maintain enrollment records in the access-controlled `adoption_enrollments` table.
The `loom_adoption_enrollments` view reads the latest record per installation.
An enrolling operator can find the reporting UUID in the
`adoption_telemetry` worker's detail at `/v1/admin/workers.status`. The warehouse uses these
columns:

| Column                                | Meaning                                                                                                                               |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `installation_id` (String)            | The reporting UUID the operator provides at enrollment                                                                                |
| `company_id`, `company_name` (String) | Verified company account and display name when the operator opts in to attribution. Use empty strings for unattributed installations. |
| `is_internal` (UInt8)                 | 1 for internal or test installations                                                                                                  |
| `managed_stage` (UInt8)               | 0 for no request, 1 for requested, 2 for qualified, 3 for evaluating, 4 for committed                                                 |

Track the managed stage from pilot requests and conversations with the company. A company
can enroll several installations under one company ID. The Self-hosted tab shows
reporting coverage, deployment growth, activity, feature and transport usage,
model usage, installation size, versions, and retention. Growth, activity and period comparisons
use complete UTC days. Growth counts each installation once at its first
successful request in retained telemetry. Changes to coverage and report expiration
can change the observed total. Activity counts installations with a successful
request in each period and sums successful requests.
Installation size uses the median of the daily counts for active installations.
Lifecycle compares complete UTC weeks or months. Both the displayed period and
the previous period need adoption reports in every reporting window. An instance
is new when it first reaches the selected successful-request threshold in
retained telemetry. It is retained when it meets the threshold in consecutive
periods, reactivated when it returns after a break, and inactive when it qualified
in the previous period only. An installation that stops reporting can appear inactive.

Domain lifecycle applies the same definitions to successful requests attributed
to each reported domain, summed across installations. An instance can change
while its domain stays active. All qualifying domains count, including shared
email providers. The weekly threshold is seven thirtieths of the monthly threshold.
Net change is new plus reactivated minus newly inactive. The activity CSV
uses the average through the most recent completed day to project request volume
when every completed day in the current period has data.

The restricted `loom_adoption_top_domains_30d` view ranks the top 50 domains by
attributed successful requests and includes the number of active installations
and the sum of latest contact counts across installations. A contact reported
by several installations can contribute more than once. Enrollment records,
report-level contact counts, and pilot stages stay in the access-controlled warehouse.

## Open-source adoption

The Open source tab shows distribution metrics collected outside the Loom
server. The site fetches repository and release counts from GitHub and daily SDK
downloads from PyPI Stats, npm, and crates.io. Load registry history into
`oss_metrics`. The `loom_oss_metrics_daily` view returns one row per
`(day, source, artifact, metric)`. Use a UTC `Date` for `day`, `String` for
dimensions and `UInt64` for `value`. The collector snapshots GitHub stars and
forks daily.

| Source                                | Artifact                  | Metrics                                           |
| ------------------------------------- | ------------------------- | ------------------------------------------------- |
| GitHub repository API                 | `ClickHouse/loom`         | `stars`, `forks` snapshots                        |
| GitHub releases API                   | `ClickHouse/loom`         | `release_asset_downloads_total` snapshots         |
| Python Package Index download dataset | `clickhouse-loom`         | `sdk_downloads` per UTC day                       |
| npm downloads API                     | `@clickhouse/loom`        | `sdk_downloads` per UTC day                       |
| crates.io downloads API               | `clickhouse-loom`         | `sdk_downloads` per UTC day across crate versions |
| Container registry statistics         | `ghcr.io/clickhouse/loom` | `container_pulls_total` snapshots when available  |

For snapshot counters, use the date the source was read. For download increments,
use the date the registry reports. Leave missing observations absent. Package
downloads and container pulls count distribution activity, including automated
builds and retries. Self-hosted reports measure activity after installation.

## The ledger

`loom.agent_events` has one row per operation: `operation`, the identity columns (`org`,
`namespace`, `agent`, `user_id`, `session_id`, `run_id`), `request_id`, `trace_id`,
`latency_ms`, `success`, `error_code`, the token counts, `upstream_cost_usd`, `model`,
`llm_calls`, `consumer`, `traffic_class`, `subject`, `build_commit`, `instance`,
`instance_label`, and an `args` map of bounded, redacted request and output fields. Worker
passes write rows with `kind='worker'`. [Cost and usage](./cost-and-usage.md) is built on
this table.

A string in a row that UTF-8 cannot encode is stored with `?` in place of what cannot be
encoded. The same holds for `loom.events`, `loom.memory_usage_events`,
`loom.memory_drops`, `loom.memory_exposures` and `loom.policy_decisions`.

Successful `code.*` answers also carry numeric content counts in `args`:

| Ledger key                                                                                                  | Meaning                                                                                            |
| ----------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `out_source_bodies`                                                                                         | Nonempty definition bodies, including `related.definitions` on grep answers                        |
| `out_source_windows`                                                                                        | Nonempty source windows in `code.read` replies                                                     |
| `out_source_chars`                                                                                          | Characters in returned definition bodies and `code.read` source windows                            |
| `out_elided_bodies`                                                                                         | Rows with `body_elided=true`, including an empty body                                              |
| `out_lesson_rows`, `out_lesson_chars`                                                                       | Returned lesson rows and their excerpt character count                                             |
| `out_lesson_fresh`, `out_lesson_moved`, `out_lesson_changed`, `out_lesson_unresolved`, `out_lesson_missing` | Lesson counts by code-link state                                                                   |
| `out_lesson_unclassified`                                                                                   | Lessons with an absent or unrecognized code-link state                                             |
| `out_lesson_rows_omitted`                                                                                   | Omitted lessons when the response discloses `lessons_left_out`                                     |
| `out_grep_match_lines`                                                                                      | Lines in the primary `code.grep` match list, including zero for an empty list                      |
| `out_grep_related_lines`                                                                                    | Lines in the separate `related.matches` list when a missing call expression returns related source |

The same counts appear on the active span as `loom.response.code.<name>`, without
the `out_` prefix, in both trace exporters. No source text, excerpts, paths or memory
keys are added to spans. Counts describe the handler result before transport rendering;
they do not prove that a client displayed or used it. Source counts exclude grep hit
lines and examples. A repeated lesson counts on every answer that carries it.
Characters are Unicode code points, not bytes or provider tokens. These counts have
no effect on retrieval limits or response content.

`response_tokens` estimates the serialized handler result as JSON characters divided
by four. It measures a different quantity from source or lesson characters and can
differ from the MCP-rendered response size. Neither measure is a provider invoice.
A zero lesson count does not distinguish a disabled read, no matches, an inaccessible
scope or an enrichment failure; use the request arguments and enrichment span as well.

A successful `context.pack` row carries the size of its pack in `args`:

| Ledger key          | Meaning                                                                                                                         |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `out_pack_tokens`   | The pack as returned, in tokens: the answer's `tokens_estimate`, with the sections served on top of the budget                  |
| `out_pack_sections` | Each section's own estimate as `name=tokens` pairs, largest first, bounded at 400 characters (a pair the bound cut ends in `…`) |

A section's figure is taken before the whole pack is cut to its budget, so on a truncated
pack the sections can sum to more than `out_pack_tokens`. The keys hold numbers and
section names, never a section's text, citations or keys. A row marked private holds
neither key. `POST /v1/admin/events.tail` answers them on each row as `pack_tokens` (an
integer) and `pack_sections` (a map of section name to tokens, without a pair the bound
cut); both are `null` on a row of another operation and on a pack row that holds no size.
The dashboard's Flow page shows the median `out_pack_tokens` of an agent's packs in a
namespace over seven days.

Code spans record exclusive stage milliseconds in `out_stage_ms` when the request
has no response stage partition. The ledger includes spans after the retrieval
handler's trace snapshot, including inline lesson reads. Concurrent spans can
overlap. Use `latency_ms` for the elapsed request and read each stage as its own
measurement. These ledger timings work with the trace exporter disabled.

Each request row also carries its service-level columns:

- `transport`: `http` or `mcp`.
- `slo_class`: `code`, `search`, `admin`, then `write` for any other op that is not
  read-only, else `read`.
- `status_class`: `ok`; `client` for a 4xx refusal or a retried idempotency key still
  running; `server` otherwise.
- `budget_ms`: the `latency_ms` the request was allowed: its latency budget plus its gates'
  own waits and its provider waits (see below), so `latency_ms > budget_ms` exactly when its
  Loom time is over budget. A budget of 0 (an override that forces violations) makes every
  successful request slow.

A request's `latency_ms` is its end-to-end time: it runs from the outermost ASGI layer,
where the server first holds the request, to the handler's return, and middleware, the body
read, the gates and the handler all count. Its budget judges its Loom time: `latency_ms`
less its waits on model providers (embedders, LLMs, rerankers and a namespace's classifier):
the time at least one of its model calls was in flight, so calls that overlap count once.
The local embedder runs in Loom's own process, so its inference is Loom time. An assistant
answer's provider waits include those of its tool calls, each a request of its own. The
ledger row carries the wait as `out_provider_wait_ms`, absent when the request waited on no
provider. A gate's wait that depends on the caller or the namespace rather than on the op is
added to its budget, so it does not count against the op: the MCP rate tier's retry sleep,
the restricted-access audit row, the first-write namespace registration, the history
policy's reads and, for a call that sends an idempotency key, the claim and the replay read.
A `budget.violated` row carries the request's end-to-end `elapsed_ms`, its Loom time
`loom_ms`, the `budget_ms` its Loom time was judged by (its gates' waits added) and
`overage_ratio`, `loom_ms / budget_ms`. In an MCP batch the first `tools/call` or
`prompts/get` entry carries the time before the batch, and each later one is timed from the
end of the one before it. A refusal before the handler is recorded at 0 ms. The wait before
the outermost layer, while the event loop is busy, is `loom.event_loop.lag_ms`.

A call that names no org or namespace is recorded under the ones the gate admitted it
against (a code op's default is the deployment's code namespace), so the row is that
tenant's: its SLIs, the cost rollup, `subject_last_seen` and the history policy's counts
all see it there. A call that names no org and is refused before the gate is recorded
under the token's org (`-` for an org-wide token or with auth off), so `cost.summary`,
the connected-agents view and `subject_last_seen` count it in that org too. A refused call
in a deleting or deleted org names no org, so its deletion finds no row of it ([deleting an
org](../../architecture/cells.md#deleting-an-org)). The row of a call that did not succeed
takes an identity field or `memory_key` only as a string within the field's bound, and a row
that does not take an identity field the call sent holds no `memory_key` and no argument of
the call ([after the handler](../../architecture/system-overview.md#http)).

What counts against the server:

- A write refused because its history policy could not be evaluated.
- A refusal made because a read the check needed failed (a grant, a subject's aliases, a
  service account's or a delegated token's creator, a namespace classification). A
  request whose own answer was refused or hidden that way (an id lookup's `found=False`,
  a 403 or 404 from a handler's own check, an org-wide rollup emptied whole) is `server`
  even when it succeeded on the wire, with an empty `error_code` then.
- Not a namespace left out of an answer that is whole without it: one Loom adds on its
  own (code links, grounding, repository documents, a trunk, a tracker enriching a code
  answer whose item the caller did not name), an entry a listing the caller did not
  scope or a default pick leaves out, or an owner check on a task whose poster is
  admitted anyway. Those keep the request `ok`.

Refusals before a call is admitted:

- MCP writes a row for a call it refuses before dispatch (an org or namespace the token
  may not use, an op kept off MCP, a write on a read-only connection), as HTTP does for
  its refusals. The caller is not bound yet, so that row carries the token's org (or the
  org the call named, when the token may act in it), subject and consumer, `-` for the
  rest and no arguments.
- On either transport, a refusal naming an org the token may not act in is recorded in
  the token's org, never the named one.
- A refusal recorded before the call is classified carries the token's `traffic_class`
  claim, or '' without one.
- Within one MCP batch, a caller's refusal before a handler runs is recorded once per
  operation, code, org and status class, and a server fault at most ten times; the rows not written
  count in `loom.ledger.batch_repeats` (a caller's) or
  `loom.ledger.dropped{reason="batch_repeat"}` (a server fault's, lost server errors).
  An idempotency refusal (after the rate limiter) and a handler's failure always have
  their own row.

A refreshable materialized view folds the ledger into `loom_telemetry.sli_minute` once a
minute (requests, server and client errors, rate-limited requests, which are among the
client errors, successes whose Loom time was over budget, latency quantiles of the
end-to-end `latency_ms`, kept 400 days), for SLO panels and `ops.incidents` to read without
scanning the ledger. It resumes from when ClickHouse took each row (`ingested_at`), not from
the row's `ts`, so a row whose flush was delayed is still counted once, in the minute of its
`ts`; a row is folded at least 70 seconds (up to about 130) after ClickHouse took it, which
leaves its insert that long to commit. A refresh writes one part, so a failed refresh leaves
nothing for its retry to fold twice or skip. A ledger part that commits more than 70 seconds
after ClickHouse stamped its rows is never folded; `loom.sli.rollup_missed_rows` counts such
rows over the last day, and refolding the rollup
([ClickHouse](../../architecture/clickhouse.md)) recovers them. Rows with no SLO class (the
`/v1/me/*` routes, and MCP calls that name no registered op, such as `initialize`) are left
out. A minute can arrive as several rows until they merge, so a reader groups by its keys
with `sum()` for the counts and `quantilesTDigestMerge(0.5, 0.95, 0.99)(latency)` for the
latencies. Each refresh also writes a row with every key empty and every count 0, where the
next refresh resumes: a reader filters `slo_class != ''`. To leave out test traffic, filter
`traffic_class NOT IN ('bench', 'background')`: a refusal recorded before the call is
classified has an empty class.

The emitter is batched and never fails a request; a crash can lose the unflushed queue.

Every process that writes rows names its launcher. The compose files set
`LOOM_DEPLOYMENT=1` and label services `deploy:web`, `deploy:workers` or `deploy:dev`. Any
other process (`make server`, a test server) must set
`LOOM_INSTANCE_LABEL=<who>:<what>:<port>` or it refuses to boot; `loom serve` defaults to
`cli:serve:<port>`. This keeps the deployment's rows apart from anything else on the same
ClickHouse.

## Traces and logs

- **Traces.** Spans go to `default.otel_traces` (or the OTLP endpoint), tagged
  `loom.org`, `loom.namespace`, `loom.agent`, `loom.operation`, `loom.request_id` and
  `enduser.id`. Health polls open no span (`LOOM_OTEL_EXCLUDED_URLS`, default
  `/v1/health`). Every HTTP response carries `X-Request-Id` (the client's, when it sends
  one of 1 to 64 letters, digits, `.`, `_` or `-`) and `X-Trace-Id`. Spans never carry query text.
- **Calls.** Each HTTP op and MCP tool call is a root span with `loom.call.root=true`
  and its origin, transport and outcome under `loom.call.*`; supplied correlation IDs
  are `loom.prompt.*` and `loom.benchmark.*`. An HTTP op's `X-Trace-Id` names that call's
  trace. See [Loom call observations](../../operations/monitoring.md#loom-call-observations).
- **Model calls.** Each LLM and embedding call is its own span, `llm.<stage>` or
  `embed.provider`, with the OpenTelemetry GenAI attributes: `gen_ai.provider.name`,
  `gen_ai.operation.name` (`chat` or `embeddings`), `gen_ai.request.model`,
  `gen_ai.usage.input_tokens` and `output_tokens`, the provider prompt-cache share in
  `gen_ai.usage.cache_read.input_tokens` and `cache_creation.input_tokens` (both part
  of `input_tokens`), and `gen_ai.usage.cost` from Loom's price table. The leg that made
  the call is `loom.llm.stage`. Tokens served by Loom's own embedding cache are
  `loom.embed.cached_tokens`, apart from the billed input. HyperDX's LLM view and
  Langfuse read these keys as they are.
- **Logs.** `docker logs loom-server` and `docker logs loom-workers`, and the OTel log
  export to `default.otel_logs`. `LOOM_LOG_FORMAT=json` for a log pipeline,
  `LOOM_LOG_LEVEL` for verbosity. The boot log names the resolved providers and each
  applied migration; the supervisor logs every failed pass and the `DEGRADED` line.
- **Langfuse.** With `LOOM_LANGFUSE_URL` and `LOOM_LANGFUSE_ADMIN_TOKEN` set, the span
  tree is also forwarded to Langfuse as a second span processor, sampled and filtered. See
  [Langfuse](../integrations/langfuse.md).

`init_otel` does not start under pytest, so tests never write into a deployment's
observability tables. `LOOM_OTEL_ENABLED=false` turns emission off.

### Exporters

| Setting                                           | Default       | Effect                                                                                                                                                                                                                                                       |
| ------------------------------------------------- | ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `LOOM_OTEL_EXPORTER`                              | `""`          | `ch` writes straight into the `default.otel_*` tables on Loom's own ClickHouse service; `otlp` ships to a collector; empty = `otlp` when an endpoint is set, else `ch`                                                                                       |
| `LOOM_OTEL_EXPORTER_OTLP_ENDPOINT`                | `""`          | OTLP/HTTP collector base URL (`/v1/traces` and `/v1/metrics` are appended)                                                                                                                                                                                   |
| `LOOM_OTEL_EXPORTER_OTLP_HEADERS`                 | `""`          | comma-separated `K=V` headers, e.g. `Authorization=Bearer <token>`                                                                                                                                                                                           |
| `LOOM_OTEL_SERVICE_NAME`, `LOOM_OTEL_ENVIRONMENT` | `loom`, `dev` | `service.name` and `deployment.environment.name` on every span, log and metric; the Helm chart sets the service name to `<fullname>.<namespace>` or its `otelServiceName`, the release's Prometheus job `loom/<name>` ([alerts](../../operations/alerts.md)) |
| `LOOM_OTEL_METRICS_EXPORT_INTERVAL_S`             | `60`          | metric export cadence; spans keep their own 3-second batch delay                                                                                                                                                                                             |
| `LOOM_OTEL_METRICS_DELTA_TEMPORALITY`             | `false`       | delta instead of cumulative counters and histograms; the stock dashboards read cumulative rows, so flip them together                                                                                                                                        |
| `LOOM_OTEL_GAUGE_HEARTBEAT_S`                     | `0`           | `ch` exporter only: write a gauge point only on change or after this many seconds; 0 = every export (gauge tiles fill gaps with 0). OTLP exports every point                                                                                                 |
| `LOOM_OTEL_CENSUS_SCOPE`                          | `leader`      | who takes the whole-table censuses: only the supervisor-lease holder, or every process (costly)                                                                                                                                                              |

The `ch` exporter writes the tables ClickStack/HyperDX reads, so the stock stack has
dashboards with no collector. See [ClickStack](../integrations/clickstack.md) and
`deploy/hyperdx_dashboards.md`.

The `ch` exporter stores a string in a span, a log line or a metric point that UTF-8 cannot
encode with `?` in place of what cannot be encoded.

## Metrics

Metrics are exported every `LOOM_OTEL_METRICS_EXPORT_INTERVAL_S`. With the `ch` exporter
they are written into `default.otel_metrics_sum`, `default.otel_metrics_histogram` and
`default.otel_metrics_gauge`; with `otlp` they go to the collector's `/v1/metrics`.
Dashboard definitions are in `deploy/dashboards/` and
`deploy/hyperdx_dashboards.md`.

Labels come from a closed set (operation, worker, bounded enums). No metric carries a tenant
or caller-reported label: no org, namespace, trust, consumer, process id, key, user id,
session id or query text, so a metric row holds no name of a tenant and the series count
does not grow with tenants; `tests/unit/test_domain_metrics.py` enforces that. A namespace's
own figures are on its search spans (`loom.namespace`) and in `loom.agent_events`. A model
label (`loom.llm.fallback`, `loom.llm.response_cache`) names a model the pricing table lists
or the deployment's `LOOM_LLM_MODEL` / `LOOM_LLM_FALLBACK_MODEL`, and reads `unlisted` for
any other, since a request can name a model.

Gauges that need a table scan are computed by the workers-lease holder: the integrity
invariants and embed backlog from a walk over every org, one bounded step every
`LOOM_OTEL_INVARIANTS_STEP_S` (30 s), each step one slice of an org's memory keys or a range
of its namespaces; the invariants read the greater of the last walk's count and the running
one, and the embed backlog the last walk's
([monitoring](../../operations/monitoring.md#integrity-invariants)).

### Requests and cost

| Metric                          | Type      | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| ------------------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `loom.requests`                 | counter   | requests, one per ledger row `loom_telemetry.sli_minute` counts (a marked request, a row with no SLO class and a row of a mirror's or a code store's namespace are not), by `loom.operation`, `loom.transport` (`http`, `mcp`), `loom.slo_class` and `loom.status_class` (`ok`, `client`, `server`), and `loom.over_budget`: `true` for an `ok` request whose `latency_ms` passed its `budget_ms` (the requests `sli_minute` counts `slow`), else `false`                                                                                                                                                          |
| `loom.request.duration`         | histogram | request wall time, ms, by `loom.operation`, `loom.transport`, `loom.slo_class` and `loom.status_class`; a refusal before dispatch is recorded at 0 ms, so read latency at `loom.status_class="ok"`                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `loom.request.errors`           | counter   | requests whose status class is not `ok`, by `loom.error_code` (the code MCP answers the failure under; empty for a success answered as if refused because a read failed), `loom.transport` and `loom.status_class`; a code per operation is in `sli_minute`                                                                                                                                                                                                                                                                                                                                                        |
| `loom.cost.usd`                 | counter   | upstream provider spend attributed to an operation                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `loom.tokens`                   | counter   | tokens by `kind` (`embed`, `llm_input`, `llm_output`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `loom.ops.paid_errors`          | counter   | failed requests that had already spent upstream, by `loom.operation`; the code is on the ledger row                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `loom.llm.fallback`             | counter   | LLM calls answered by `LOOM_LLM_FALLBACK_MODEL`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `loom.llm.response_cache`       | counter   | exact-prompt LLM cache lookups by outcome                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `loom.memory.build.tokens`      | counter   | LLM tokens spent building memory, by stage and direction                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `loom.memory.extraction_yield`  | histogram | prompt tokens per memory written, by `messages` range                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `loom.extract.cost_per_row_usd` | histogram | USD per memory row written by one extraction                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `loom.auth.refusals`            | counter   | requests refused for their bearer token (none, one that failed verification, or one that could not be checked yet; also a mint by a token ClickHouse says is revoked), by `reason` (`missing`, `malformed`, `expired`, `revoked`, `invalid`, `unavailable`) and `loom.transport` (`http`, `mcp`, or `scim` for a SCIM request whose provider token is missing, malformed or wrong), and `loom.surface`: `op` for a request whose verified twin writes a row `loom.requests` counts (the op endpoint, the assistant's answers, each `tools/call` of an MCP POST), `other` for the rest; none reaches the SLI rollup |
| `loom.process.refusals`         | counter   | requests a process answered 503 before any route ran, by `loom.error_code` (`AUTH_UNAVAILABLE` for a cell or process the cell state gates, `CONFIG_DRIFT`, `MODEL_CHANGE_IN_PROGRESS`, `GATEWAY_REQUIRED`, `PROCESS_STOPPING`), `loom.transport` (`http` for `/v1/*`, `mcp`, `other`) and `loom.surface` (`op` for a POST naming an op, the assistant's answers and every MCP POST); no ledger row is written                                                                                                                                                                                                      |

### Usage meter

The [billing](../../operations/billing.md) record's gaps, per process; the meter's alerts
are in [alerts](../../operations/alerts.md).

| Metric                                  | Type    | Meaning                                                                                                                                                                               |
| --------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.meter.unlanded_s`                 | gauge   | age, seconds, of this process's oldest usage-meter increment no flush to `loom.usage_meter` has landed; 0 when all have                                                               |
| `loom.meter.lost_total`                 | counter | usage-meter increments the process could not land, by `reason`: `final_flush` (its last flush failed or ran out of time), `dropped_day` (its clock went back to a day it had dropped) |
| `loom.meter.unattributed_cost_nano_usd` | counter | model spend, nano-USD, billed to no org, by `reason`: `system` (the deployment's own calls), `no_org` (a call made for no org), `other_org` (a token acting outside its own org)      |
| `loom.meter.unmetered_requests`         | counter | requests answered `ok` that the meter does not bill, by `reason`: `no_admission`, `org_mismatch`, `other_org`, `answer_token`, `replay`                                               |

### Agent trusts

A workload trust registered with `--agent-claim` makes a namespace for each agent on its
first exchange, up to `--max-agents` ([bots and CI](../../operations/sso.md#bots-and-ci)).
The trust gauges are deployment totals, computed by the workers-lease holder every five
minutes; the drill-down query in
[monitoring](../../operations/monitoring.md#agent-trusts-surging) names the trusts behind
them.

| Metric                              | Type    | Meaning                                                                                                                                                                         |
| ----------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.auth.agents_provisioned`      | counter | first exchanges of trusts' agents, by `outcome`: `made` (its namespace was made) or `at_cap` (refused: the trust has made `--max-agents`)                                       |
| `loom.signup.orgs_created`          | counter | orgs a verified self-service sign-up created, with no attributes                                                                                                                |
| `loom.signin.jit_orgs_created`      | counter | personal orgs a first platform sign-in created under `oidc_jit_org_mode=personal`, with no attributes                                                                           |
| `loom.identity_index.posts_skipped` | counter | posts to the router's email-to-org index that failed and were left to the daily reconcile, with no attributes                                                                   |
| `loom.auth.trust_agents`            | gauge   | live agents of every active trust (a released one does not count), as the caps count them                                                                                       |
| `loom.auth.trusts`                  | gauge   | active trusts with an agent claim                                                                                                                                               |
| `loom.auth.trusts_at_cap`           | gauge   | active trusts that have made their `--max-agents`: every new agent of one is refused                                                                                            |
| `loom.auth.trusts_surging`          | gauge   | active trusts that made `LOOM_OTEL_TRUST_SURGE_AGENTS` (50) or more agents in the last `LOOM_OTEL_TRUST_SURGE_WINDOW_S` (600 s): a leaked issuer key or a runaway control plane |

### Org deletion

The `org_delete` worker sets both gauges at the end of each pass
([deleting an org](../../architecture/cells.md#deleting-an-org)), with no attributes.

| Metric                         | Type  | Meaning                                                                                                                    |
| ------------------------------ | ----- | -------------------------------------------------------------------------------------------------------------------------- |
| `loom.org_delete.waiting_orgs` | gauge | orgs due for the ClickHouse delete past the 1,000 one pass names, left for the next pass                                   |
| `loom.org_delete.stuck`        | gauge | deletions whose count still found rows after three rounds; each is named in a log line, and `loom org erase` runs it again |

### Org sign-in connections and token issuers

Under the Postgres authority each process sets these gauges whenever it reads the set of
orgs with an enabled sign-in connection
([security](../../architecture/security.md#an-orgs-own-sign-in-connection)) or an enabled
end-user token issuer of their own
([security](../../architecture/security.md#an-orgs-own-end-user-issuers)), with no
attributes.

| Metric                          | Type  | Meaning                                                                             |
| ------------------------------- | ----- | ----------------------------------------------------------------------------------- |
| `loom.org_identity.sso_orgs`    | gauge | orgs with an enabled sign-in connection, at the process's last read                 |
| `loom.org_identity.issuer_orgs` | gauge | orgs with an enabled end-user token issuer of their own, at the process's last read |

### Session protection

A request to an op that reads session content, sent without the session-protection
declaration, takes its process's kept `enabled` answer when the proof that decided it was
started for a request less than 5 seconds earlier ([the session
rule](../../architecture/document-sources.md#the-session-rule)); otherwise it waits for a
proof, which requests that wait at the same time share. With
`LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED` off, a declared request waits for no proof and
records nothing. A process with it on runs `ensure` at startup and on its heartbeat. A
request to such an op, declared or not, takes the kept `ensure` answer on the same terms;
otherwise it runs `ensure`.

| Metric                                  | Type      | Meaning                                                                                                              |
| --------------------------------------- | --------- | -------------------------------------------------------------------------------------------------------------------- |
| `loom.knowledge.session_proof.duration` | histogram | seconds one proof spent in each stage it reached, by `stage`, `outcome` and `proof`; one sample per stage            |
| `loom.knowledge.session_proof.members`  | histogram | requests the proof was started for that still waited when it decided, by `outcome` and `proof`; one sample per proof |
| `loom.knowledge.session_proof.kept`     | counter   | requests that took the kept answer, by `outcome` (that answer) and `proof`                                           |

- `stage`: `gate_wait` (the wait for one of the process's four proof slots, which only
  proofs hold), `channel_open` (taking the coordination session's connection: an idle
  one, or a new one, on which the driver sends its start-up statements and the proof
  none) and `statements` (everything after, from the statement that creates the session
  to a refused proof's cleanup of its own key).
- `outcome`: `absent` (its requests are admitted), `set` (the latch is set: a 409 for a
  request, the confirmed write for `ensure`), `unreadable` (the proof passed its
  deadline or met a store too busy to run a statement) and `unavailable` (every other
  refusal). A request answered `unreadable` or `unavailable` waits for one more proof
  while it has time left, and answers 503 or 409 by the last proof it waited for. A
  cancelled proof reached no decision and records nothing. `kept` counts only `absent`
  and `set`: a refusal is never kept.
- `proof`: `enabled` (the check requests wait for) or `ensure` (a process writing the
  latch and confirming it, which enters two sessions and adds them up).

`members` counts the requests the proof was started for that still waited when it
decided. A request that stopped waiting first, at its own 5-second deadline or because
its client disconnected, is not counted, so a proof that outlived every request records
a 0. The proofs a process runs are the count of this histogram. A request that takes the
kept answer is in no sample, so a drop in `members` is not a drop in traffic. Those
requests are counted by `loom.knowledge.session_proof.kept`.

The 5-second deadline bounds a proof's `channel_open` and `statements`, the cleanup
aside. The wait for a proof's first slot is outside it: a group of requests waits for a
slot for as long as one of them has time left, so a high `gate_wait` is a process whose
four slots are held by slow proofs. One wait counts inside the deadline and in
`gate_wait`: an `ensure` proof's wait for the slot of its second session. A high
`channel_open` or `statements` is a busy ClickHouse, since a proof's statements go
out on its session's own connection and wait for no pooled one. At most once a minute
per process, `statements` also counts one read of the migration ledger, which waits up
to `LOOM_CH_POOL_WAIT_MS` for a pooled connection: the first statement to find the
pending-migration set a minute old makes it, and that statement may be a proof's. Under
`ensure`, `statements` also counts the latch write between its two sessions, which does
wait for a pooled connection.

### Retrieval quality

These catch a search that is fast and wrong, which HTTP metrics cannot see.

| Metric                                  | Type      | Meaning                                                                                                                                                                                         |
| --------------------------------------- | --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.search.results`                   | histogram | results per search; a drift toward 0 is silent breakage                                                                                                                                         |
| `loom.search.top_similarity`            | histogram | cosine of the best hit; the most diagnostic retrieval signal (re-baseline after an embedder change)                                                                                             |
| `loom.search.confidence`                | histogram | the response's `retrieval_confidence`                                                                                                                                                           |
| `loom.search.abstain`                   | counter   | searches that abstained, by `reason`                                                                                                                                                            |
| `loom.search.plane_hits`                | counter   | hits per retrieval plane                                                                                                                                                                        |
| `loom.search.assist`                    | counter   | optional assists engaged (HyDE, rerank, iterative judge), by `kind`                                                                                                                             |
| `loom.search.judged_relevance`          | histogram | an independent LLM judge's rating of sampled searches (`LOOM_RETRIEVAL_JUDGE_SAMPLE_RATE`, default 0)                                                                                           |
| `loom.search.judge_verdict`             | counter   | the judge's verdicts by category                                                                                                                                                                |
| `loom.search.bm25_stats_failures`       | counter   | BM25 corpus-statistics reads that failed open (the lexical leg ran unweighted), by plane and error                                                                                              |
| `loom.search.session_truncated`         | counter   | session searches whose words matched more turns than `LOOM_CONVERSATION_SEARCH_MAX_CANDIDATES`, by `source`                                                                                     |
| `loom.search.session_hits`              | counter   | session search hits served, by `source` and `match` (`lexical`, `semantic`, `both`)                                                                                                             |
| `loom.knowledge.lexical_tie_group`      | counter   | ranked lexical pages of `knowledge.search`, by `resolution`: how ties at the page's cut were ordered                                                                                            |
| `loom.knowledge.keys_tie_group`         | counter   | ranked exact-key pages of `knowledge.search`, by `resolution`: how ties at the page's cut were ordered                                                                                          |
| `loom.knowledge.lexical_rank`           | counter   | namespaces the lexical leg of `knowledge.search` ranked, by `method`: `postings` or `text`                                                                                                      |
| `loom.knowledge.lexical_page_short`     | counter   | lexical pages of `knowledge.search` returned short: the postings ranked more ids without a row than one search reads                                                                            |
| `loom.memory.search.enumeration_shaped` | counter   | searches phrased to enumerate stored records as a class; a signal, not a refusal                                                                                                                |
| `loom.memory.graph.support_rereads`     | counter   | hops, path frontiers, `facts.list` pages, `facts.related` reads and the entity tests of `namespace.summary` and `memory.outline` read a second time under the support test, by `loom.operation` |

- `resolution` of `loom.knowledge.lexical_tie_group`: `none` (the page's cut split no
  group of chunks of one score), `rows` (the group's rows were read and ordered by exact
  distance) and `shortlist` (the group ran past twice the page, and one statement took
  its nearest: [rank, then read rows](../../architecture/clickhouse.md#rank-then-read-rows)).
  A rising share of `shortlist` means many chunks tie: one text stored many times, or
  chunks of one length that hold the query's words equally often.
- `resolution` of `loom.knowledge.keys_tie_group`: the same three values for the
  exact-key leg, whose chunks tie when they hold equally many of the query's keys. A
  rising share of `shortlist` means one key is held by more chunks than twice the leg's
  page: a table or a setting that many extracted files name.
- `method` of `loom.knowledge.lexical_rank`: `postings` (the namespace's postings are
  complete, and the ranking read the stored counts of the query's words) and `text`
  (the ranking split the chunks' text: the namespace's postings are still being
  written, it holds fewer chunk rows than live chunks with a vector, its state or its
  counts could not be read, or the search reads a past time). One search
  adds one for each namespace it ranked. A share of `text` that does not fall means
  namespaces stay `filling`:
  [`loom.knowledge.chunk_terms.namespaces`](#backlogs-and-process-state) says how many.
- `loom.knowledge.lexical_page_short` rises when a namespace holds many postings whose
  chunks are gone or stored under another embedding model: a search read five windows
  of ranked ids and found fewer rows than the page asked for. The postings fill removes
  the postings of deleted chunks at its next check
  ([postings](../../architecture/clickhouse.md#postings)).

### Memory writes

| Metric                                         | Type      | Meaning                                                                                                                                                                                                                                                                                     |
| ---------------------------------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.memory.writes`                           | counter   | write outcomes: created, updated, merged, duplicate, conflicted, rejected, blacklisted, too_large, …                                                                                                                                                                                        |
| `loom.memory.drops`                            | counter   | items the ingest pipeline dropped or truncated, by `stage` and `reason` (rows in `loom.memory_drops`); at stage `instruction_file`, memories left out of an answer because the request's repository instruction file carries them (no row)                                                  |
| `loom.memory.instruction_plans`                | counter   | `memory.instructions_plan` answers by `outcome`: `added`, `changed` (edits without an addition), `counted` (`count_only`), or the reason nothing was added (`no_namespace`, `not_readable`, `no_repo_tagged_memories`, `none_eligible`, `no_room`, `only_close`, `all_stated`)              |
| `loom.knowledge.anchoring`                     | counter   | document writes by anchoring `outcome`: `parsed` (the text parsed, its parse record and anchor rows written), `restamped` (the parse record already described the text: nothing inserted), `deleted` (its rows tombstoned) or `deferred` (the document was stored and its anchors were not) |
| `loom.knowledge.anchoring_ms`                  | histogram | the wall time anchoring held a write's claim, by `outcome`: the wave of documents it was planned and inserted with (one document for a single write)                                                                                                                                        |
| `loom.knowledge.anchoring_rows`                | counter   | parse records and anchor rows document writes inserted, by `outcome`                                                                                                                                                                                                                        |
| `loom.knowledge.anchor_marks_raised`           | counter   | parts of stale-section marks opened: code an anchor names moved, changed or went away                                                                                                                                                                                                       |
| `loom.knowledge.anchor_marks_cleared`          | counter   | parts of stale-section marks closed, by `how` (`text_changed`, `section_removed`, `document_deleted`, `moved`, …)                                                                                                                                                                           |
| `loom.knowledge.hidden_passages_marked`        | counter   | hidden passages document writes stored as an ingest, a source sync or an instance import marked them (not those a write of the same text keeps), by `reason` and `excluded` (false for a hidden slide or sheet, which reads serve labelled)                                                 |
| `loom.knowledge.hidden_reads`                  | counter   | reads that served hidden passages to a person who asked with `include_hidden`, by `op`                                                                                                                                                                                                      |
| `loom.knowledge.hidden_spans_stale`            | counter   | reads whose stored hidden spans did not verify against the text they read, by `op`: the stored text was served, or the file hook printed its pointer; it stays 0 unless an older build wrote other text over the spans or parsed the text with its passages in                              |
| `loom.knowledge.person_only_refusals`          | counter   | person-only acts refused, by `act` (`protection`, `prefixes`, `include_hidden`, `hidden_visible`, `policy`, `draft`, `rules`) and `why`: `agent`, or `mcp` for a call not over HTTP                                                                                                         |
| `loom.knowledge.hidden_recheck`                | counter   | hidden-text recheck runs (`knowledge.ingest recheck_hidden`), by `outcome`: `checked` (no chunk written), `reflagged` (chunks copied or cut again), `text_changed`, `conflict`, `failed`, `cancelled`, `retried` (the job runs again) or `published` (the row landed, a later step failed)  |
| `loom.knowledge.turn_map.writes`               | counter   | turn maps written beside a stored meeting or chat document, by `outcome`: `written`, or `deferred` when the map insert failed after the document's row (the document then reads `section`); `deferred` above 1% of writes is a defect to investigate                                        |
| `loom.memory.attribute_tagged`                 | counter   | rows labelled `attribute:<class>` at write time                                                                                                                                                                                                                                             |
| `loom.policy.decisions`                        | counter   | history-policy gate decisions                                                                                                                                                                                                                                                               |
| `loom.procedure.runs`, `loom.procedure.evolve` | counter   | procedure runs by outcome; `procedure.evolve` results                                                                                                                                                                                                                                       |

`loom drops --namespace NS [--hours 24]` prints the drop counts by stage and reason. An
extraction that fails outright is not a drop: `set_from_messages` answers 502
`EXTRACTION_FAILED`, and partial failures come back in the response's `pipeline_errors`.

### Run coordination

| Metric                     | Type    | Meaning                                                                                                                                                                                                                                                                                                             |
| -------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.run.progress.parts`  | counter | the parts of `run.progress` calls, by `part` (`state`, `check`, `commit`, `pr`) and `accepted` (`true` or `false`); a rising share not applied means clients report on runs that are closed, not theirs or without a repository, or checks past a run's limit                                                       |
| `loom.run.active.rows`     | counter | the runs `run.active` answers, by `state` and `tier` (`full`: a run of a namespace the caller reads; `presence`: only the presence of a run of another namespace); how many runs the boards and orchestrators polling the fleet see waiting or stuck                                                                |
| `loom.run.intent.overlaps` | counter | the overlaps `run.intent` answered, by `kind` (`same_path`, `same_symbol`, `radius`) and `tier` (`full`: the other run shown in full; `presence`: its presence only; `hidden`: only the caller's own path or symbol); an overlap the caller may not see at all is never counted                                     |
| `loom.run.links.resolved`  | counter | the pending run commits the `code_pr_history` worker resolved, by `source` (`explicit`, `trailer`, `branch`, `sha`, `direct`); none while runs report commits means the resolver is failing                                                                                                                         |
| `loom.code_why.verdict`    | counter | the `code.why` answers, by `verdict` (`found`, `no_readable_run`, `unknown`) and `hidden_linked` (`true` when a run linked to the lines was left out for the caller; never in the answer); a high share of `no_readable_run` with `hidden_linked` means runs sit in namespaces their readers' teammates cannot read |
| `loom.question.events`     | counter | question events, by `event` (`asked`, `settled`, `answered`, `dismissed`, `expired_read`, `poll_inbox_miss`) and `answered_via` on `answered`; a rising `poll_inbox_miss` means clients poll without the `inbox` the ask answered, and each such poll reads every task of the org                                   |

### Backlogs and process state

A level is expected to be non-zero and to drain.

| Metric                                                                                      | Type      | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| ------------------------------------------------------------------------------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.embed.pending`                                                                        | gauge     | live memories that get an embedding and have no vector yet, so search does not find them; episodic, profile and `high` memories never get one and do not count                                                                                                                                                                                                                                                                                                                                                                                    |
| `loom.vectors.stored_rows`                                                                  | gauge     | rows in the active parts of `loom.memory_embeddings`, unmerged versions and tombstoned rows included: what a brute-force scan reads, from the parts' metadata                                                                                                                                                                                                                                                                                                                                                                                     |
| `loom.vector_index.searches_total`, `adds_total`, `reads_indexed_ratio`                     | gauge     | vector-index use on the probed replica: searches served against build cost paid, and the share of recent vector reads that opened the index                                                                                                                                                                                                                                                                                                                                                                                                       |
| `loom.vector_index.builds`                                                                  | counter   | vector index builds begun again from an empty partition, by `index` (the index table) and `reason`: a reset's `set`, `erasure` or `reembed`; `worn` (a key held twice, or dead rows past the bound); `purge` (a purge request newer than the build's start); `stale` (another model or width, or a process below the index's migration since the build began)                                                                                                                                                                                     |
| `loom.knowledge.chunk_terms.filled`, `missing`, `orphans_removed`                           | counter   | the [postings fill](../../architecture/clickhouse.md#postings): chunks whose postings it wrote; those among them that a check of a complete namespace found without postings, which stays 0 unless a write skipped the view; and document versions whose postings it removed once their chunks were gone                                                                                                                                                                                                                                          |
| `loom.knowledge.chunk_terms.namespaces`                                                     | gauge     | namespaces that hold document chunks, by the `state` of their postings: `complete`, `filling`, or `none` for one the fill has not reached; `filling` drains                                                                                                                                                                                                                                                                                                                                                                                       |
| `loom.vector_index.failed_builds_total`                                                     | gauge     | vector index builds this process wrote as failed since it started, by `index` and `reason`: `cache_too_small` (the ready graphs and this one would fill more than 80% of ClickHouse's `vector_similarity_index_cache_size`) or `recall_check_failed`; each reason of an index whose worker ran a pass here starts at 0                                                                                                                                                                                                                            |
| `loom.vector_index.document_reads`, `document_cache_misses`                                 | gauge     | document searches that read `loom.chunk_vectors` in the last 10 minutes, and the vector index cache misses they took, by `replica` (the ClickHouse server; census probe, on the workers-lease holder, over every replica of `LOOM_CH_CLUSTER`)                                                                                                                                                                                                                                                                                                    |
| `loom.process.open_fds`, `loom.process.fd_limit`                                            | gauge     | open descriptors and the soft limit per process (the `service.instance.id` resource attribute); a rising line is a leak                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `loom.admission.in_use`, `loom.admission.refused_total`                                     | gauge     | what each process admission pool holds (`pool`), and the requests each refused with 429 `SERVER_BUSY` (`tenant_reserve` when the pool had room and its tenant reserve refused the org) or, for a body larger than its pool less the tenant reserve, 413 (`reason`, cumulative); per process, see [process admission](../../architecture/failure-and-recovery.md#process-admission)                                                                                                                                                                |
| `loom.event_loop.lag_ms`                                                                    | gauge     | the longest a timer on the server process's event loop ran late since the last export, from a task that sleeps 100 ms at a time: the wait a request sees before its time starts, and the delay every awaited step pays on resume; per process, exported where metrics are on                                                                                                                                                                                                                                                                      |
| `loom.host.disk.free_bytes`, `loom.host.disk.total_bytes`                                   | gauge     | bytes free and total on the disk that holds `var/`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `loom.ch.mutations_pending`                                                                 | gauge     | unfinished ClickHouse mutations                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `loom.ch.table.active_parts`, `wide_parts`, `patch_parts`, `bytes_on_disk`, `rows_per_mark` | gauge     | per table (`loom.table`) for the housekept tables                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `loom.memory_embeddings.patch_parts`                                                        | gauge     | patch parts on `loom.memory_embeddings`; non-zero switches off the quantized-codes read                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `loom.ch.view_refresh.scheduled`, `loom.ch.view_refresh.age_s`                              | gauge     | per refreshable view (`loom.view`, bare in `loom`, else with its database: `loom_telemetry.sli_minute_refresh`): 1 while scheduled without error; seconds since its last success                                                                                                                                                                                                                                                                                                                                                                  |
| `loom.sli.rollup_lag_s`                                                                     | gauge     | seconds `loom_telemetry.sli_minute`'s mark trailed now at the last storage probe (every five minutes, on the workers-lease holder): about 70 to 130 while current; more is a rollup catching up, whose newest minutes read empty                                                                                                                                                                                                                                                                                                                  |
| `loom.sli.rollup_missed_rows`                                                               | gauge     | ledger request rows of the last day whose insert committed after the rollup's mark had passed them, so `sli_minute` never counts them (storage probe, every five minutes, on the workers-lease holder); `LoomSliRollupMissedRows` fires while it reads above its low of the last 30 minutes                                                                                                                                                                                                                                                       |
| `loom.cost.rollup_missed_rows`                                                              | gauge     | ledger rows the cost rollup will never count: rows of the last two days whose insert committed after their month's mark had passed them, and rows taken in the last day dated before the two months it folds (storage probe, every five minutes, on the workers-lease holder); they are missing from `cost.summary` and the dashboards, not from budgets, which read `loom.agent_spend_hourly`                                                                                                                                                    |
| `loom.budget.rollup_missed_usd`                                                             | gauge     | paid ledger spend, in USD, of the three hours before `loom.agent_spend_hourly`'s mark whose insert committed after the mark had passed it, so the cost caps never count it (storage probe, every five minutes, on the workers-lease holder); above 0 the caps undercount                                                                                                                                                                                                                                                                          |
| `loom.budget.backoff_served_total`                                                          | counter   | fail-open cost checks answered from a namespace's older spend read because its last read failed ([each process's read](../../architecture/cost-budgets.md#each-processs-read))                                                                                                                                                                                                                                                                                                                                                                    |
| `loom.budget.unverified_total`                                                              | counter   | fail-open cost checks that went ahead uncapped with no spend read                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `loom.audit.checkpoint_lag_windows`                                                         | gauge     | hourly audit windows not yet sealed into the checkpoint chain ([audit log](./audit.md#checkpoint-lag))                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `loom.audit.verify_lag_seconds`                                                             | gauge     | seconds since the oldest audit window the verifier has yet to verify, from its progress row ([audit log](./audit.md#verify-lag))                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `loom.knowledge.purge.lag_s`                                                                | gauge     | seconds since the oldest document removed for privacy and not yet purged left every read, as the `knowledge_document_purge` pass last read it, aged since; 0 with none. Exported as `loom_knowledge_purge_lag_s_seconds`, which `LoomDocumentPurgeBehind` and `LoomDocumentPurgeStalled` read ([decision lineage](../../architecture/decision-lineage.md#purge))                                                                                                                                                                                  |
| `loom.knowledge.purge`                                                                      | counter   | documents a `knowledge_document_purge` batch handled, by `outcome`: `purged` (their residue read clean) or `left` (rows remain, tried again next pass)                                                                                                                                                                                                                                                                                                                                                                                            |
| `loom.decision.cascade`                                                                     | counter   | mined decisions the `decision_cascade` pass acted on after their document left every read or came back, by `action`: `retired`, `deleted` (purged after a privacy removal), `kept` (a person stood behind it), `restored` ([the cascade](../../architecture/decision-lineage.md#the-cascade))                                                                                                                                                                                                                                                     |
| `loom.decision.cascade.lag_s`                                                               | gauge     | seconds the decision cascade is behind: the oldest of a document that left every read while a decision mined from it is still served unjudged, a namespace left with work since, and a namespace no pass reached since its last visit; as the `decision_cascade` pass last read it, aged since; 0 with none                                                                                                                                                                                                                                       |
| `loom.decision.purge.lag_s`                                                                 | gauge     | seconds the oldest mined decision removed for privacy has waited for its purge since it left every read, as the `decision_cascade` pass last read it, aged since; 0 with none                                                                                                                                                                                                                                                                                                                                                                     |
| `loom.langfuse.breaker`                                                                     | gauge     | Langfuse score breaker: 0 closed, 1 half-open, 2 open (scores dropped; span export is not affected)                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `loom.health.problems`                                                                      | gauge     | 1 per open `/v1/health` problem on this process, by `code` and `severity` (`provider` for `provider_failing`), except those `/v1/health` finds with a ClickHouse read (`otel_erasure_index`); a resolved problem stops reporting, so an alert reads a window of at least `LOOM_OTEL_GAUGE_HEARTBEAT_S` plus one `LOOM_OTEL_METRICS_EXPORT_INTERVAL_S` (two intervals without a heartbeat): with the `ch` exporter and a heartbeat, an unchanged value is written at the first export after each heartbeat                                         |
| `loom.ledger.dropped`                                                                       | counter   | ledger rows this process lost since it started, by `reason` (`queue_full`, `flush_failed`, and `batch_repeat`: server faults an MCP batch did not write past its ten rows); the SLIs undercount by as much                                                                                                                                                                                                                                                                                                                                        |
| `loom.ledger.batch_repeats`                                                                 | counter   | a caller's refusal rows an MCP batch did not write again (each is ledgered once per batch); the caller's doing, not a loss                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `loom.cache.evictions`                                                                      | counter   | entries a process cache's cap dropped while a request could still be served from them (unexpired, and used within the entry's freshness), by `cache`; a count that keeps rising names a cache whose cap is below this process's working set: compare it with the miss read's volume in `system.query_log`, then raise the cache's own size setting where it has one (such as `LOOM_EMBEDDING_CACHE_SIZE`) or else its entry in `LOOM_PROCESS_CACHE_ENTRIES`, and restart unless that setting is live (each cache reads that map when it is built) |
| `loom.audit.dropped`                                                                        | counter   | rows of the [fail-open](./audit.md#limits-and-failure-modes) audit writes whose insert raised since this process started, by `event_type`: the operation succeeded and its row is missing unless the insert landed before it raised, so the count is an upper bound; for `memory.auto_supersede` it counts failed attempts, as the projection repair writes that record later; a series starts at the first counted row of its event type                                                                                                         |
| `loom.worker.passes`                                                                        | counter   | passes by `worker` and `outcome`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `loom.worker.pass_duration_ms`                                                              | histogram | pass wall time                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `loom.worker.consecutive_failures`                                                          | gauge     | current failure streak per worker; `LoomWorkerFailing` fires at 3                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `loom.worker.partial_failures`                                                              | gauge     | failures the last pass survived                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `loom.repair.walk_age_seconds`                                                              | gauge     | seconds since the current [repair walk](../../architecture/memory-architecture.md#repair-walks) over `loom.memory` began, per `worker`; grows past a walk's usual length when it stalls                                                                                                                                                                                                                                                                                                                                                           |
| `loom.erasure.compaction_overdue_seconds`                                                   | gauge     | seconds past `LOOM_ERASURE_COMPACTION_INTERVAL_HOURS` since the start of the last [compaction pass](../memory/retention-and-erasure.md#the-compaction-pass) that left no table masked, 0 while on time, from the lease holder; `LoomErasureCompactionBehind` fires past two hours                                                                                                                                                                                                                                                                 |

### Postgres publication pipeline

Under `LOOM_STORAGE_AUTHORITY=postgres`: how long a write takes to become searchable, and
what ClickHouse is still owed (`loom.ch.inserts` counts under either authority) ([pipeline SLOs](../../operations/monitoring.md#pipeline-slos)).

| Metric                                                                           | Type      | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                |
| -------------------------------------------------------------------------------- | --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.pg.search_wait_ms`                                                         | histogram | time a read waited at the barrier for ClickHouse to hold the namespace's writes, by `loom.operation` (the op the request invoked), `outcome` (`passed`, or `deadline` when it reached its deadline, `LOOM_PG_PROJECTION_WAIT_MS` or what a re-entrant pass had left: the op answers 503 `PROJECTION_BEHIND`, a report that may skip the projection reads on) and `loom.traffic_class`; only reads that found it behind |
| `loom.pg.projection_lag_ms`                                                      | histogram | from a revision's commit transaction's start to its delivery clearing its last search target, on Postgres's clock, by `path` (flush, redelivered): the document landed, or a redelivery found the revision no longer served (redacted, or its key moved on) and settled it unsent                                                                                                                                      |
| `loom.pg.backlog`                                                                | gauge     | deliveries owed by `source` (memory, audit_outbox, knowledge) and `state` (pending, parked), each counted up to `LOOM_PG_BACKLOG_COUNT_CAP`; memory's pending ones are those a search waits for                                                                                                                                                                                                                        |
| `loom.pg.oldest_pending_age_s`                                                   | gauge     | age of the oldest pending delivery by `source`: memory's from its commit transaction's start and knowledge's from its source's latest commit, each among the first `LOOM_PG_BACKLOG_COUNT_CAP` by lease; the audit outbox's in seconds past due, over every row past due                                                                                                                                               |
| `loom.pg.backlog_reading_age_s`                                                  | gauge     | seconds since each source's backlog was read, while the reading is fresh; the backlog gauges stop after two export periods without one                                                                                                                                                                                                                                                                                 |
| `loom.pg.publish_confirm_ms`                                                     | histogram | on a replicated ClickHouse, from a publication lane's acknowledged send to every replica showing it (`outcome` confirmed), or to `LOOM_PG_PUBLISH_CONFIRM_BUDGET_MS`, where its clear leaves unconfirmed markers (`outcome` marked)                                                                                                                                                                                    |
| `loom.pg.publish_confirm_budget_total`                                           | counter   | lane sends cleared with unconfirmed markers at the confirm budget                                                                                                                                                                                                                                                                                                                                                      |
| `loom.pg.unconfirmed_markers`, `loom.pg.unconfirmed_oldest_age_s`                | gauge     | the unconfirmed markers the lanes' last sweeps read (at most 1,000 a lane) and the age of the oldest, over the lanes whose reading is fresh ([confirmed publication](../../architecture/storage-authority.md#confirmed-publication))                                                                                                                                                                                   |
| `loom.pg.isolated_deliveries`                                                    | gauge     | memory deliveries owed that are sent alone (isolated), from the last delivery pass, counted up to `LOOM_PG_BACKLOG_COUNT_CAP`                                                                                                                                                                                                                                                                                          |
| `loom.pg.publish_lane_unheld_s`, `loom.pg.sync_standbys_dropped`                 | gauge     | from each process's lane check, each second: how long a publication lane slot has had no live row (0 when each has one), and 1 when `synchronous_standby_names` is empty under `LOOM_PG_DURABILITY=synchronous`                                                                                                                                                                                                        |
| `loom.pg.journal_ahead_s`, `loom.pg.journal_past_horizon_s`                      | gauge     | from each pass of the memory journal's partition worker, as its adds left the partitions: seconds until the first hour with no partition, and seconds the oldest partition's hour ended past the horizon (negative inside it)                                                                                                                                                                                          |
| `loom.pg.sweep_backlog_age_s`, `loom.pg.sweep_rescan_age_s`                      | gauge     | by `table`, for each retention sweep: seconds since the first row it would delete became deletable (0 for none), and since its last completed walk from the head of its index ([retention sweeps](../../operations/monitoring.md#retention-sweeps))                                                                                                                                                                    |
| `loom.pg.table.dead_tuples`, `dead_tuple_ratio`, `vacuum_age_seconds`, `xid_age` | gauge     | by `table`, a swept table's vacuum statistics, read first in each retention pass                                                                                                                                                                                                                                                                                                                                       |
| `loom.pg.database.xid_age`, `mxid_age`, `oldest_xmin_age`, `catalog_xmin_age`    | gauge     | the database's transaction id and multixact ages, what holds its xmin horizon by `holder` (backend, replication_slot, prepared_xact) and a replication slot's `catalog_xmin` age                                                                                                                                                                                                                                       |
| `loom.pg.database.oldest_snapshot_age_s`                                         | gauge     | seconds each `holder` (backend, replication_slot, prepared_xact) has held the oldest snapshot it keeps the vacuum horizon at, read first in each retention pass ([retention sweeps](../../operations/monitoring.md#retention-sweeps))                                                                                                                                                                                  |
| `loom.pg.sweep_reading_age_s`, `loom.pg.stats_reading_age_s`                     | gauge     | seconds since a table's sweep backlog (by `table`) and a retention worker's statistics (by `worker`) were read, however old; the gauges above stop after two export periods without a reading                                                                                                                                                                                                                          |
| `loom.ch.inserts`, `loom.ch.insert_rows`                                         | counter   | the memory write path's inserts of memory rows and search documents and the audit writers' inserts, and their rows, by `table`; `memory` and `memory_embeddings` inserts are committed, a part each, and `audit_log` ones are batched by default (`LOOM_CH_BATCHED_INSERTS`)                                                                                                                                           |

The backlog is read by the delivery workers, first in each pass, and exported by the process
that runs them (the workers child by default, else the workers-lease holder). Several processes
may export at once (`LOOM_BACKGROUND_WORKERS=on`, a lease handover), each the deployment's whole
backlog: aggregate these gauges with `max`, not `sum`.

### Integrity invariants

Each should read 0 forever, except five, and a non-zero value of any other is a defect that
has already happened and will not drain. `loom.integrity.graph_facts_unlinked` is what the
last `graph_relink` pass linked and keyed, and reads 0 on the pass after; a link the pass
left without a key is a line of the worker's log, not a count of the gauge.
`divergent_entities` reads above 0 until the entity extractor's heal copies the entities
onto the search documents a write could not see yet. `tombstone_status_drift`,
`active_past_valid_to` and `orphan_graph_namespaces` read above 0 on ordinary data: an
expired memory's tombstone keeps its status, nothing retires a row past its `valid_to`, and
deleted memories and documents keep their entity edges.
`loom.integrity.census_walk_seconds` (unit `s`) is how long the census's last walk over
every org took ([monitoring](../../operations/monitoring.md#integrity-invariants)).

| Metric                                                          | A non-zero value means                                                                                                                                                              | Repair                                                                          |
| --------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| `loom.integrity.divergent_entities`                             | entities differ between `loom.memory` and `loom.memory_embeddings` for a memory                                                                                                     | the `entity_extractor` worker's heal, every `LOOM_ENTITY_HEAL_INTERVAL_SECONDS` |
| `loom.integrity.orphan_vectors`                                 | embedded vectors whose memory row is gone                                                                                                                                           | `orphan_vector_reconcile` worker                                                |
| `loom.integrity.orphan_graph_namespaces`                        | namespaces with entity edges but no live memory or knowledge                                                                                                                        | none: `loom erasure-re-verify --org ORG --orphan-graph` lists them              |
| `loom.integrity.live_ns_unregistered`, `live_rows_unregistered` | live memory in namespaces with no `loom.namespaces` row                                                                                                                             | register the namespace                                                          |
| `loom.integrity.dim0_with_vector`                               | rows with a vector but `embedding_dim = 0`, invisible to search                                                                                                                     | `loom integrity-repair --apply`                                                 |
| `loom.integrity.tombstone_status_drift`                         | rows with `tombstoned_at` set and another status                                                                                                                                    | none: `loom integrity-repair` lists the rows                                    |
| `loom.integrity.active_past_valid_to`                           | active rows past their own `valid_to`                                                                                                                                               | none: `loom integrity-repair` lists the rows                                    |
| `loom.integrity.high_with_embedding`                            | high-sensitivity rows that still have a live embedding row                                                                                                                          | `loom sensitivity-sweep --apply`                                                |
| `loom.integrity.graph_facts_unlinked`                           | graph facts the last `graph_relink` pass found with no row link at their memory's current value, and linked, plus the row links it found without their memory's sort key, and keyed | none: the next pass reads 0                                                     |

### Code plane

Fleet counts over the entries this deployment indexes itself, never which entry: a gauge
names its unit (`{entry}`, `{org}`, `{repository}`) and carries `tier`, so a ratio of two
of them, or a rise, is what the code-index rules read
([alerts](../../operations/alerts.md)). `code.status` and `code.repos` give one entry's
figures. Every count exports its zeros for each tier the deployment runs. A tier counts only
while its worker is enabled, and no lag count is exported while the `code_ingest` worker is
off, since only its passes count lags on a schedule. A failing tier run from cron or by
`code.refresh` with its worker off is in the `code_tier_failing` problem, not here.

| Metric                                                                      | Type               | Meaning                                                                                                                                                                                                                      |
| --------------------------------------------------------------------------- | ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `loom.code.tier_entries`, `loom.code.tier_orgs`                             | gauge              | entries running each tier (every local entry runs `fetch` and `ingest`; a compiler tier counts the entries holding its health record), and their distinct orgs                                                               |
| `loom.code.tiers_behind`                                                    | gauge              | entries whose tier trails the fetched tip by more than `LOOM_CODE_STALE_AFTER_COMMITS`, as the ingest pass counted at the end of its last pass over the entry                                                                |
| `loom.code.tiers_measured`                                                  | gauge              | entries whose lag is known: counted against the entry's current fetched tip, fetched within two ingest passes (interval plus deadline each); a watermark that moved since reads 0                                            |
| `loom.code.tiers_unmeasured`                                                | gauge              | entries running the tier whose lag is not known; an entry failing with a kind its tenant owns counts in neither this nor `tiers_behind`                                                                                      |
| `loom.code.tiers_behind_orgs`, `loom.code.tiers_unmeasured_orgs`            | gauge              | distinct orgs with an entry behind, or unmeasured                                                                                                                                                                            |
| `loom.code.tiers_failing`                                                   | gauge              | entries the `code_tier_failing` health problem reports, by `tier`, error `kind`, `owner` (`tenant`, `operator` or `shared`, from the kind) and `severity`                                                                    |
| `loom.code.tiers_failing_orgs`                                              | gauge              | distinct orgs with an `operator` or `shared` failing entry                                                                                                                                                                   |
| `loom.code.tier_sweep_seconds`                                              | gauge              | seconds one sweep of a compiler tier takes on this process: the last runs of its entries, summed, by `tier` and `scope` (`all`, or `active` for the entries that ran in 7 days)                                              |
| `loom.code.mirror_bytes`                                                    | gauge              | bytes used on the disk a workers pod keeps its git mirrors on, in Postgres mode: `all`, the total, and by `heir` the share the pod that would take its entries were it lost would hold (the used bytes split by mirror size) |
| `loom.code.mirror_disk_bytes`                                               | gauge              | the size of the disk a workers pod keeps its git mirrors on, in Postgres mode                                                                                                                                                |
| `loom.code.entries_with_stale_files`                                        | gauge              | entries whose stale paths outnumber what one reconcile pass heals (`LOOM_CODE_RECONCILE_HEAL_PER_PASS`)                                                                                                                      |
| `loom.memory.code_link_repos_behind`, `loom.memory.code_link_repos`         | gauge              | repositories whose memory links have trailed their indexed head for longer than a link pass may take, and the repositories the link pass follows                                                                             |
| `loom.knowledge.anchor_repos_behind`, `loom.knowledge.anchor_repos_failing` | gauge              | repositories whose document anchors have trailed their indexed head for longer than an anchor pass may take, and repositories whose last anchor pass failed                                                                  |
| `loom.knowledge.anchor_mark_lag_p95_seconds`                                | gauge              | 95th percentile of the seconds from the index reaching a commit to the marks it raised, over this process's last 512                                                                                                         |
| `loom.code.repos_config_errors`                                             | gauge              | unusable entries in `LOOM_CODE_REPOS_JSON` (0 = parsed clean)                                                                                                                                                                |
| `loom.code.outcome`, `loom.code.shunt`, `loom.code.shunt_tokens_saved`      | counter            | client-reported outcomes; coding-agent shunt decisions and tokens kept out of context                                                                                                                                        |
| `loom.code.hook_events`                                                     | counter            | events a code hook posted to `code.hook_events`, by `client`, `decision` and `reason`: a stored event under its decision, a dropped one under `dropped` with the drop reason                                                 |
| `loom.code.ask_cache`, `ask_cache_saved_ms`, `ask_cache_saved_usd`          | counter            | `code.ask` answer-cache outcomes and what hits saved                                                                                                                                                                         |
| `loom.tracker.sections`, `loom.tracker.section_ms`                          | counter, histogram | `tracker.answer` sections by template and status; read time                                                                                                                                                                  |

See [code index freshness](../code-index/freshness.md) for what a lag means to a caller,
and [monitoring](../../operations/monitoring.md#what-to-alert-on) for the alert rules over
these counts.

### Alerts and starting queries

The alerts to raise on these metrics are in
[monitoring](../../operations/monitoring.md#what-to-alert-on): each is a rule of the Helm
chart, with its runbook, or a [Watch](../../operations/monitoring.md#watch) row that says
why it has none.

With HyperDX, an empty result is read as 0, so a minimum-sample guard must return a value
inside the healthy range rather than no rows.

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

## Query attribution in ClickHouse

Every ClickHouse query carries a `log_comment` setting naming its issuer: `<operation>
<request_id>` for a request, `worker.<name>` for a worker pass, `cli.<command>` for a CLI
command, else `untagged:<module>.<function>`. The tag table, the `query_id` join and the
statement digest are in [ClickHouse: query attribution](../../architecture/clickhouse.md#query-attribution).

```sql
-- one request end to end
SELECT * FROM loom.agent_events WHERE request_id = '<id>';
SELECT query_duration_ms, read_bytes, log_comment
FROM system.query_log
WHERE type = 'QueryFinish' AND log_comment LIKE '% <id>%';
```

## Not telemetry: the `observe.*` operations

`observe.record` and `observe.crystallize` belong to the memory plane. They capture an
agent's tool calls:

- `observe.record` stores one tool call (tool name, input, output, file paths, error) as an
  episodic, non-searchable memory row keyed `obs:<session_id>:<sha8>`, with no LLM call and
  no synchronous embedding. A tool call that is Loom itself or a harness meta tool is
  stored without content (`skipped_reason: "self_referential"`), and so is one whose
  content matches a blacklist pattern (`skipped_reason: "blacklisted"`).
- `observe.crystallize` is the session-end flush: it marks the session's pending
  observations ready for extraction. It queues; it runs no LLM.

Distilling observations needs the `observe_extract` worker (off by default,
`LOOM_OBSERVE_EXTRACT_ENABLED`). With it off, observations are stored and never extracted.

See [conversations and sessions](../conversations-and-sessions.md) for how the coding
agent plugins use them.

`ui.vitals` serves the dashboard: it records one page's web vitals on its own ledger row.

## Related

- [Monitoring](../../operations/monitoring.md): health checks, dashboards and the
  operator's daily view.
- [Troubleshooting](../../operations/troubleshooting.md).
- [Cost and usage](./cost-and-usage.md) and [audit log](./audit.md).
- [ClickStack](../integrations/clickstack.md) and [Langfuse](../integrations/langfuse.md).
- [Workers reference](../../reference/workers.md) and
  [configuration reference](../../reference/configuration.md#observability).
