# Administer every cell

`loom cell each` applies one supported administration command to every registered cell and
records confirmed outcomes in a private local file. Run it from the operator's machine with
access to the router and each cell's public HTTPS origin. It needs no local Postgres or
ClickHouse connection, server profile, or root signing secret.

Every cell must be serving and enforced. A cell closed to placements remains a target. An
attaching cell, unsupported server, changed deployment, missing key or incomplete automation
registration refuses the run, and the command names a cell that is not serving or has no
automation bot. A cell serves once its attach finishes ([attaching a cell](cell-attach.md));
a cell that never attaches blocks every run until `loom cell remove`, run with that cell's
own settings, takes it out of the directory ([cell
control](cell-control.md#clear-a-registered-unattached-cells-state)).

## Prepare credentials

Each cell has two distinct key-proof platform-admin bots: one for automation and one for
recovery. Their names and public key thumbprints are registered in the directory. Keep their
private keys separate. The automation bot accepts exactly its approved public key and has no
alternate workload trust. This restriction lets the cell match a short-lived access token's
bot to the one approved key without inventing an assertion key claim in the token.

Register both purposes only after each bot has its own approved key and platform-admin
grant. On the configured cell operator profile, run `loom cell automation --cell CELL
--automation-bot NAME --automation-thumbprint THUMBPRINT --automation-key PRIVATE_FILE
--recovery-bot NAME --recovery-thumbprint THUMBPRINT --recovery-key PRIVATE_FILE`. The
command holds the cell's control lock and runs every check that needs no network first: its
arguments, the cell's public origin, both private key files and any `--ca-file` bundle. Only
then does it claim the cell's current directory registration, which rotates the control
generation, and prove both keys through the cell's public authentication and
bot-registration endpoints before writing the public pair. Neither private key is sent to
the router. A prepared later cell can provision before its attach begins, while it holds no
placements. Its local first row and both accepted fingerprints must match the registration,
and its local mode row must hold `recording` or `enforced` (a later cell reads as enforced
with either), with distinct published main and probe origins and a serving, enforced first
cell. Incomplete preparation refuses; provisioning changes nothing but the control
generation, the public pair and their audit rows. The fleet administration command still
requires every cell serving and enforced. Until the cell's attach finishes, every read of
the recorded pair refuses: the cell's own administration read answers 503 and the operator
point read 409 `CELL_NOT_READY`, so the pair shows only in the command's answer and the
directory's `administration` audit row.

Create a private credential manifest with these fields:

| Field               | Value                                                                         |
| ------------------- | ----------------------------------------------------------------------------- |
| `version`           | `1`                                                                           |
| `router_token_file` | Absolute path to the private router operator-token file                       |
| `keys`              | One entry per target, with `cell`, `deployment_id` and an absolute `key_file` |
| `ca_file`           | Optional absolute path to an explicit CA certificate bundle                   |

The manifest, token and key files must be regular files owned by the current user, with
private permissions and private containing directories. Symlinks and unsafe writable
ancestors refuse. The command does not change permissions or use ambient server credentials.
It reads each automation key at use, derives its public thumbprint, and refuses a mismatch
before signing. It never tries a recovery key.

Use the router's exact HTTPS origin for `--router`. Redirects and ambient HTTP proxies are
disabled. The operator token goes only to the router; assertions and cell tokens go only to
the cell's exact public origin. Normal CA and hostname verification applies. For private
PKI, configure the cell server's operating-system CA trust for its router connection. The
server uses the normal TLS trust store, including `SSL_CERT_FILE` when the operator supplies
it, while ignoring ambient HTTP proxies. The manifest's `ca_file` controls the command's
router and cell connections; it does not change the server's trust store. Over `https`
neither side disables certificate or hostname verification. The server reads its
administration pair from `LOOM_CELL_ROUTER_URL`, the base URL its other router calls use.
With an `http` value the cell's router credential travels in clear text and the router's
answer naming the automation bot is unauthenticated: use `http` only on a network path to
the router you trust.

## Run a supported command

Set `ROUTER`, `CREDENTIALS` and `STATE` to the trusted router origin, private manifest path
and a fresh private outcome-file path, then run:

```bash
loom cell each --router "$ROUTER" --credentials "$CREDENTIALS" --state "$STATE" -- settings list
```

The supported command families are closed:

| Family         | Actions                                                 |
| -------------- | ------------------------------------------------------- |
| `settings`     | `list`, `set`, `reset`, `history` for live settings     |
| `signing-key`  | `list`, `rotate`, `retire`                              |
| `revoke-token` | One exact global subject                                |
| `ratelimit`    | Namespace-name limit, shared across orgs with that name |
| `budget`       | Operation budget or consumer multiplier                 |
| `blacklist`    | Global `add`, `list`                                    |

Tenant policy, org-limit sweeps, arbitrary commands and native store operations are not
supported. Use `loom cell each --help` for coordinator options. A server lacking the
capability contract or requested action refuses before business work; the command does not
fall back to an older API.

Each action calls the code that `loom settings`, `loom signing-key`, `loom revoke-token`,
`/v1/admin/budget.set`, `/v1/admin/ratelimit.set` and `blacklist.add` call, with the same
checks. The cell runs it inside one bounded context: a thirty-second deadline for the whole
action, a two-second limit on each ClickHouse statement that sets no limit of its own, and
fixed memory, rows-read and result ceilings on each ClickHouse read. Inserts, the audits
included, get only the time limit. Postgres statements keep the cell's statement timeout. A
read that hits a ceiling fails the action rather than returning part of an answer. The
answer is capped at 2 MiB.

Long text is shortened only in what an action answers, never in what it reads or stores.
`blacklist global list` shows the first 512 characters of each reason and 256 of each
author, and sets `reason_truncated` or `created_by_truncated` when it shortened one.
`settings list` shows the first 512 characters of a longer text value and sets
`value_truncated`; `settings history` shows the first 2048 characters of a longer value's
JSON and sets `value_truncated` or `previous_truncated`.

A cell refuses before its started audit, with no business work, when the bot or cell cannot
be verified or an argument is invalid: an unknown, secret or startup-only setting, a value
the setting refuses, a change or reset that `loom settings` would refuse on that cell with
the overrides stored at the check (such as `assistant_provider=local` with no
`assistant_model`, or a reset of a setting with no override), an unknown rate-limit class
or operation, a subject no token carries, a regex that does not compile or would take the
cell's global regexes past their RE2 instruction budget, or a signing-key retire or
rotation that `loom signing-key` would refuse on that cell (such as a key it does not hold,
retiring its last signer, or rotating sooner than its refresh allows). Any failure after
the started audit, a deadline or ceiling included, answers as unsettled. A subject
revocation that is recorded but does not finish is unsettled too; running
`loom revoke-token` again on that cell finishes it.

The command runs one cell at a time and stops at the first cell that does not complete,
whether its outcome is a known no-action refusal or unsettled; `--resume` continues from
that cell. A run starts no new cell when less than one action's time is left of its hour; it
then stops and says so, leaves that cell pending, and `--resume` continues it. A cell whose
checks before the action end with less than that time left, for any reason, also stays
pending under the same message. It reads the directory before the run, again for each
target, and once after all attempts. Exit zero requires every target to have a confirmed
completion and the final identities to match. Directory drift discovered at the end fails
the run while retaining the completed history.

## Resume confirmed failures

Use the existing state file without supplying another command:

```bash
loom cell each --router "$ROUTER" --credentials "$CREDENTIALS" --resume "$STATE"
```

Completed cells are not repeated. Confirmed pre-business refusals can be attempted again
with fresh credentials. The original command and router binding cannot change. New cells
require complete key coverage and are appended only while existing target identities remain
unchanged. Removed or replaced targets refuse continuation.

A target's identity includes its deployment, origin, state, control generation,
configuration fingerprints and automation and recovery public identities, so any change to a
saved target refuses resume. A routine cell control command such as `loom cell update` is
such a change, and so is re-provisioning the automation or recovery key with
`loom cell automation`: each control claim rotates the control generation. A router
credential rotation with `loom cell credential` changes none of them. A new `--state` run
repeats the command on every cell, completed ones included: a second signing-key rotation,
or a second global blacklist pattern with the same text. To finish the remaining cells
instead, read the outcome file: each cell's entry under `outcomes` has `status` `completed`
or not. Run the same change on each cell that has not completed through that cell's own
administration: the `loom settings`, `loom signing-key` and `loom revoke-token` commands, or
`/v1/admin/budget.set`, `/v1/admin/ratelimit.set` and `blacklist.add` with that cell's
platform-admin token.

`dispatching` and `UNSETTLED` indicate that a mutation may have reached a cell without a
confirmed response. Resume stops before credential or network access. Preserve the state,
then check that cell's audit log and the state the command changes before any new run; do
not edit away uncertainty or automatically replay the command. Action correlation is not
idempotency, and an HTTP error alone does not prove no action ran.

## Read the outcome file

Each cell's entry under `outcomes` has a `status` and, for a cell that did not complete, a
`code`. These codes are written by `loom cell each` to its own file; they are not server
error codes.

| `status`          | `code`               | Meaning                                                                                                                |
| ----------------- | -------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `pending`         | empty                | Not attempted yet.                                                                                                     |
| `completed`       | empty                | The cell confirmed the action.                                                                                         |
| `known-no-action` | `PREFLIGHT_REFUSED`  | A check before the action failed: the router point read, the bot token, its remaining lifetime or the capability read. |
| `known-no-action` | `RATE_LIMITED`       | A call before the action got HTTP 429. Resume later.                                                                   |
| `known-no-action` | `READ_INCOMPLETE`    | A read was sent but not confirmed. A read changes nothing, so resume repeats it.                                       |
| `known-no-action` | a cell refusal code  | The cell refused before running the action; the code is the cell's, in upper case.                                     |
| `dispatching`     | empty                | The action may have been sent; the run stopped before recording an answer.                                             |
| `UNSETTLED`       | `COMPLETION_UNKNOWN` | A mutation was sent and its completion is not confirmed.                                                               |

The cell refusal codes are `AUTOMATION_REQUIRED`, `BROWSER_REFUSED`, `SECURITY_UNAVAILABLE`,
`SHORT_TOKEN_REQUIRED`, `CELL_UNAVAILABLE`, `CELL_IDENTITY_CHANGED`,
`AUTOMATION_UNPROVISIONED`, `AUTOMATION_IDENTITY_CHANGED`, `AUTOMATION_KEY_CHANGED`,
`AUTOMATION_REVOKED` and `INVALID_ARGUMENTS`. `BROWSER_REFUSED` is a request a web page
could have sent: a cross-site `Origin` or `Sec-Fetch-Site`, or a remote call with
authentication off. `SECURITY_UNAVAILABLE` is a bot or cell that could not be verified, and
`CELL_UNAVAILABLE` a cell whose identity is not live, or a store or audit failure after
verification and before the started audit is confirmed; both answer 503 and can be retried.
`AUTOMATION_UNPROVISIONED` answers 409 when the cell cannot read its automation bot from the
router, and no retry passes until the cause is fixed: run `loom cell automation` when the
router names no automation bot for the cell, fix the cell's router URL and credential
configuration, or replace a stale cell credential with `loom cell credential`. A
`known-no-action` cell is attempted again on resume; `dispatching` and `UNSETTLED` stop
resume as described above.

Keep outcome files private. They contain public target identities, command arguments,
completion hashes and result digests, with no access token or private key. Command arguments
can still contain sensitive setting values or blacklist text. Preserve the file and its
sibling lock location for the lifetime of the run.

## Size a hosted cell's admission

A cell serving thousands of orgs on many processes needs other admission figures than the
single-org default. Set the live ones on every cell with `loom cell each ... -- settings
set`; the others go in each cell's deployment configuration.

| Setting                           | Hosted value | Why                                                                                                                                                                                                                         |
| --------------------------------- | ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_RATELIMIT_SUBJECT_FRACTION` | `0.5`        | Live. One credential never spends more than half its org's rate budget. The default 1.0 keeps a single-tenant deployment's one busy token uncapped.                                                                         |
| `LOOM_RATELIMIT_SHARED`           | `on`         | Every process, a single-worker pod included, keeps its buckets in the shared table, so the in-process 10,000-bucket bound never applies.                                                                                    |
| `LOOM_RATELIMIT_SHARED_SLOTS`     | `1048576`    | Thousands of orgs × op classes × credentials exceed the default 16,384 slots. 32 MiB per host; the per-process memo stays at 10,000 keys. Every process of a host must agree, so change it with a full restart of the host. |
| `LOOM_TENANT_MAX_CONCURRENT_HELD` | sized below  | Live. One org's held calls across the cell.                                                                                                                                                                                 |
| `LOOM_MAX_IN_FLIGHT_HELD`         | sized below  | Live. Every org's held calls in one process.                                                                                                                                                                                |

Each held call (a `task.pull` or `task.updates` long-poll, a `task.watch` stream) re-reads
ClickHouse every 2 s while it waits. Size the two held figures against the reads per second
the cell's ClickHouse service absorbs:

- one org's held re-reads are at most the larger of `LOOM_TENANT_MAX_CONCURRENT_HELD` and
  the process count, over 2, per second, since each process lets an org hold at least one
  call; set it to the reads per second one org may cause, times 2 (a value below the process
  count still allows processes / 2);
- every org's are at most `LOOM_MAX_IN_FLIGHT_HELD` × processes / 2 per second; at 320
  processes the default 1024 allows about 164,000, so lower it, or the process count, to
  what the service absorbs.

A long-poll past either figure waits as an ordinary request and is never refused, so
lowering them moves waiting agents into the request pools rather than failing them.

An org's request share per process is never below `LOOM_TENANT_MIN_IN_FLIGHT_PER_PROCESS`
(16), so across a large cell one org can have up to 16 × processes requests in flight;
its org and credential rate buckets bound how fast it sends them.

### Set one org's request cap

`POST /v1/admin/tenant_inflight.set` with `{"org": "acme", "per_process": 4}` holds one org
to its own request cap on every process of the cell, in place of the share above;
`{"org": "acme", "clear": true}` removes it. `per_process` is 1 to 100,000. Each process
holds it to its request pool less the [tenant
reserve](../architecture/failure-and-recovery.md#tenant-reserve) (384 of 512 at
`LOOM_TENANT_POOL_RESERVE` 0.25), and the answer's `applied` is the cap the answering
process applies. With the reserve at 0, a cap at or above `LOOM_MAX_IN_FLIGHT_REQUESTS`
(512) lets the org fill a process's request pool and leaves the other orgs on that process
with 429 `SERVER_BUSY`. Run it on the cell that holds the org, with that cell's
platform-admin token: a cell refuses an org it does not hold. Without `LOOM_CELL`, send it
to the deployment with a platform-admin token; every web worker of every replica adopts it.
The route stores the cap in `loom.runtime_overrides`, applies it in the process that
answered, and every other process adopts it within `LOOM_RUNTIME_OVERRIDES_REFRESH_SECONDS`
(10 s). An org that exists only as a token claim takes a cap too. The held share is not
overridden: it bounds the org's load on the shared ClickHouse. A refused write answers 409
`OVERRIDE_NOT_STORED` and no process changes.

During a rolling upgrade a server of the previous release answers 404 and keeps the share
for the org, so set the cap once every server runs the new release. Moving an org to
another cell or importing it does not carry its cap: set it again there.

### Size a cell's search scan slots

Under the Postgres authority every ClickHouse read of an org's memory, document and
conversation searches runs under one of its scan slots, counted across the cell in
`loom.org_scan_slots` ([search cost per
tenant](../architecture/failure-and-recovery.md#search-cost-per-tenant)). The cell overlay
(`deploy/helm/loom/values-cell.yaml`) sets them for a cell under that authority; all are
live.

| Setting                               | Cell value | Why                                                                                                                                  |
| ------------------------------------- | ---------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `LOOM_MEMORY_SEARCH_ORG_VECTOR_SLOTS` | `8`        | An org's own slots, enough for an org at several times the cell's average search rate.                                               |
| `LOOM_MEMORY_SEARCH_CELL_POOL_SLOTS`  | `30`       | The slots every org past its own 8 shares; an org within its own is never refused because another holds the pool.                    |
| `LOOM_MEMORY_SEARCH_SLOT_LINGER_MS`   | `25`       | A search's statements that start within 25 ms of each other share one claim, so a search sends one or two claims, not one a run.     |
| `LOOM_MEMORY_SEARCH_SLOT_STATEMENTS`  | `2`        | Statements of one request that run at once under its slot.                                                                           |
| `LOOM_MEMORY_SEARCH_SCAN_MAX_THREADS` | `2`        | `max_threads` of each of them. A deployment whose searches read several namespaces at once takes 1 thread with 4 statements instead. |

A slot then runs at most 2 statements of 2 threads, so one org runs at most (8 + 30) × 4 =
152 ClickHouse threads, whatever the size of the namespaces it searches, and every org past
its own slots at most the pool's 30 × 4 = 120 together. Size the cell's ClickHouse for its
peak plus those 120 threads, at the busy share its peak is sized at, until a load test with
the pool held shows that a quiet org's searches keep their latency without the headroom.
Pinned this way, a search runs longer than an unpinned one and no longer fits the 200 ms
budget of a full-precision search at any namespace size, so measure its latency on the cell
with these values.

### Check a cell's scan slots under load

`scripts/gates/scan_slots_check.py` watches a cell under load and judges the bound above.
Run it during the load test that decides whether the cell keeps the headroom for the pool's
threads, a load that holds the whole pool:

- other orgs hold the cell's ClickHouse at the busy share its peak is sized at;
- two or three orgs search from every pod at their org's rate, together enough to hold every
  pool row, then one of them bursts from idle. They send every shape of search: the default,
  the `balanced` recipe, identifier-like queries, `namespace_scope: "all_mine"` over four or
  more namespaces and questions a search splits into sub-queries, over namespaces of about
  100,000 rows written as conversation windows, with `knowledge.search` beside. Give each
  shape a token of its own, so the check reports it apart, and point it at namespaces
  without mirrored sources, so (e) records it;
- an org within its own slots sends `memory.search` and `memory.set`.

The load driver measures what the check cannot see: that the quiet org is never refused and
its search and set latencies stay within their targets, and the latency of the pinned
`knowledge.search`. While the load runs:

```bash
uv run python -P -m scripts.gates.scan_slots_check --org <busy org> --org <busy org> --minutes 10
```

Run it from a clone at the deployed version with the deployment's `LOOM_*` environment; it
sends only reads. It reads the slot settings the cell serves, live overrides included, and
fails at once when they bound no org's threads. It samples `system.processes` and the pool
once a second for `--minutes` (1 to 60), waits a minute so every statement that ran in that
window has ended inside its hold and been logged, then reads `system.query_log` over the
window. It reads each system table on every replica of `LOOM_CH_CLUSTER`, and every replica
must answer. A counted statement is one whose `log_comment` ends with `scan_slot`. Private
work, such as a search over mirrored sources, logs the mark alone and, like work outside a
request, no request id. Its statements count in (b) and in the pin of (d). (d) reads the
permits by request, so it leaves them out there and says how many. (e) records no shape of a
caller with such statements, since that caller's requests' figures would miss them, and
gives the caller's statements and their CPU instead.

| Check                                    | What it reads                                                                                                                                                                                | Pass line                                                                                                                                              |
| ---------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| (a) each org's ClickHouse CPU            | the CPU (`UserTimeMicroseconds` and `SystemTimeMicroseconds`) of every statement of the org in `system.query_log`, by the org its `quota_key` names, spread over the time it ran             | at most the org's threads (152 at the cell values) in busy vCPU, in every 10 s                                                                         |
| (b) each org's threads                   | the `max_threads` of the org's counted statements in `system.processes`, summed over every replica each runs on                                                                              | at most the org's threads at once                                                                                                                      |
| (c) pool rows held                       | the pool's held rows in `loom.org_scan_slots`, with the orgs holding them                                                                                                                    | at most `LOOM_MEMORY_SEARCH_CELL_POOL_SLOTS`; a load that never held a pool row does not measure it                                                    |
| (d) the pin and the permits              | the `max_threads` of every counted statement that ended in the window, on each replica it ran on, and each request's counted statements running at once in `system.processes`, by request id | every one at `LOOM_MEMORY_SEARCH_SCAN_MAX_THREADS` or below and none unpinned, and at most `LOOM_MEMORY_SEARCH_SLOT_STATEMENTS` of one request at once |
| (e) the CPU a held slot-second, by shape | for each operation and caller, its requests' counted CPU over the time they held a slot: while a counted statement ran, and the linger after each                                            | none: recorded                                                                                                                                         |

`--org` names the orgs whose CPU and threads are judged and whose shapes are reported; by
default every org is. Name the busy orgs: the bound is on an org's searches, and an org
whose own writes or worker reads take more CPU than its threads would fail (a) without
breaking it. The tool exits 0 when every check passed or was recorded, 1 when one failed or
the settings bound no org's threads, and 2 when one could not be measured: no statement of a
named org in the window, a read that failed or a deployment not under the Postgres
authority. A pass with the pool held shows that the cell keeps a quiet org's latency without
the headroom for the pool's threads.

## Size a cell's web tier

Under the Postgres authority a cell's web pods and their Postgres connections come from
`deploy/helm/loom/values-cell-postgres.yaml`, the last of the cell's overlays ([a multi-org
deployment](clickhouse-cloud.md#a-multi-org-deployment)). A ClickHouse-only deployment keeps
the chart's.

| Value                                                                        | Cell value        | Why                                                                                                                                                      |
| ---------------------------------------------------------------------------- | ----------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `webWorkers`                                                                 | `2`               | Two processes a pod, at the chart's 1-CPU request and 2-CPU limit.                                                                                       |
| `autoscaling.targetCPUUtilizationPercentage`                                 | `30`              | 30% of the pod's request over its 2 processes keeps each main thread at most 15% busy, so a get waits little behind another call's work.                 |
| `autoscaling.maxReplicas`                                                    | `211`             | The processes the cell's peak needs at that share, two to a pod.                                                                                         |
| `strategy.rollingUpdate.maxSurge`                                            | `12%`             | A rollout holds 1.25 times the pods: the surge beside them, and as many old ones still exiting.                                                          |
| `postgres.poolMaxSize`, `postgres.dedicatedMax`, `postgres.dedicatedLongMax` | `2, 1, 1`         | 7 connections a web process, with the tenant reserve's 2 and the retirement proof.                                                                       |
| `postgres.connectionBudget`                                                  | `3743`            | 1.25 × 422 processes × 7 + 50 for the workers pods, a hook Job, the workers election's session and operator commands, under a `max_connections` of 4000. |
| `cache.volume`, `cache.sizeLimit`                                            | `emptyDir`, `2Gi` | A web pod clones no git mirror in a cell, so its cache needs no volume of its own.                                                                       |

One web Deployment serves every op and `/mcp`. An MCP tool call reaches the server as one
`POST /mcp`, so a get sent through MCP runs on the same processes as a search, and the busy
share, not a pool of its own, keeps its wait short. The processes a cell needs at its peak
of 1,736 requests a second are 1,736 × the CPU a request at the mix, in seconds, over 0.15:
the release check ([web CPU a call](../benchmarks/running.md#web-cpu-a-call)) prints that
CPU, and the overlay sizes for 421 processes ([memory at
scale](../benchmarks/results.md#memory-at-scale)). When a release's check measures more,
raise `maxReplicas` to the processes over 2 and the budget by the formula, within what
`max_connections` leaves; the chart refuses a budget below what a rollout can open
([connection budget](postgres.md#on-kubernetes)).

A web process has one short session: a call that needs it while another call holds it waits
`LOOM_PG_ACQUIRE_WAIT_MS`, then answers 503 `OVERLOADED`.

A rollout takes 9 steps of 26 pods, each a pod's startup plus the 100 s grace period, so run
`helm upgrade --wait` with a `--timeout` of 30 minutes or more ([upgrades and
scaling](kubernetes.md#upgrades-and-scaling)). A publish replaces every web pod at once, so
it holds twice the pods, which the budget holds at 131 pods, with the analytics export on or
off. Lower `autoscaling.maxReplicas` to 131 in an upgrade of its own at a quiet hour,
publish once the HPA has scaled down, then raise it again.

## Size a hosted cell's re-embedding

The embedding worker fills every search document stored without its vectors (a stub). At the
defaults a pass embeds 100 stubs, up to 200 texts with their key texts, in one call per org,
and the next pass starts 5 s later: at most about 20 stubs a second, days for a backlog of
millions. Under the Postgres authority the cell overlay
(`deploy/helm/loom/values-cell.yaml`) sets larger passes. Change the live ones below on
every cell with `loom cell each ... -- settings set`; the workers read the interval when
they start.

| Setting                                  | Cell value | Why                                                                                                                                                                                                                                                   |
| ---------------------------------------- | ---------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_EMBEDDING_WORKER_BATCH_SIZE`       | `4000`     | Live. Stubs one pass embeds: up to 8,000 texts with their key texts. The pass holds their vectors, about 100 KB a text at 3,072 dimensions (0.8 GB), and each response it reads adds up to about 200 MB while it is parsed: about 1.6 GB at its peak. |
| `LOOM_EMBEDDING_WORKER_CONCURRENCY`      | `4`        | Live. Four calls in flight, each for one org's stubs; an org with more than a quarter of the pass's stubs is cut into parts of that size. An OpenAI call sends requests of up to 2,000 texts and 300,000 tokens one after another.                    |
| `LOOM_EMBEDDING_WORKER_INTERVAL_SECONDS` | `0`        | A pass that embedded stubs starts the next at once; one that found nothing still waits `LOOM_EMBEDDING_WORKER_IDLE_INTERVAL_SECONDS` (30 s).                                                                                                          |

A pass starts no call in the second half of its deadline (60 s at interval 0) and cuts the
calls still running at three quarters of it. It writes what its calls found by then: a
stub's vectors, or the stub's own error, which spends one of its five embedding attempts.
It leaves the other stubs, their attempts unspent, to the next pass, and counts them in its
`deferred` outcome (`workers.status`). Size the provider key's rate limit for four calls at
once: past it, a request refused with 429 is retried `LOOM_EMBEDDING_RETRY_ATTEMPTS` times,
and a call that still fails is split down to its stubs, each failed stub spending one of
its five embedding attempts.
