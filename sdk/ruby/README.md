# Loom Ruby client

A Ruby client for [ClickHouse Loom](https://loom.clickhouse.com/docs/). Every operation
the server serves is a method, generated from the server's registry
(`client.memory.set(...)`, `client.task.create(...)`), so a new operation reaches the gem
by regeneration alone. It depends on the standard library only (`net/http` and `json`)
and needs Ruby 3.1 or later.

The gem is named `clickhouse-loom`. Build and install it from a checkout:

```bash
cd sdk/ruby && gem build clickhouse-loom.gemspec && gem install clickhouse-loom-*.gem
```

## Example

Against a
[single-user install](https://github.com/ClickHouse/loom/blob/main/docs/getting-started/quickstart.md)
on this machine (`http://localhost:7777`, org `dev`, namespace `local`, no token):

```ruby
require "clickhouse/loom"

loom = ClickHouse::Loom::Client.new(org: "dev", namespace: "local", agent: "assistant")
loom.memory.set(memory_key: "deploy_window", value: "Deploys run Tue and Thu only.")
puts loom.memory.get(memory_key: "deploy_window")["value"]   # Deploys run Tue and Thu only.
puts loom.memory.search(query: "when do we deploy?")["results"].first["memory_key"]
loom.memory.delete(memory_key: "deploy_window")
```

`Loom` is the short name of `ClickHouse::Loom` (`Loom::Client`, `Loom.configure`) unless
your application already defines a `Loom` of its own.

## Configuration

Set the defaults once, in a Rails initializer for example:

```ruby
Loom.configure do |c|
  c.base_url = "https://loom.example.com"
  c.api_key = ENV.fetch("LOOM_API_KEY")
  c.org = "acme"
  c.namespace = "support"
  c.agent = "rails-app"
end

client = Loom::Client.new                    # takes every default above
client = Loom::Client.new(namespace: "user-42") # an argument wins over the configured value
```

| Setting                                            | Default                                                                                         |
| -------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| `base_url`                                         | `LOOM_BASE_URL`, else `http://localhost:7777`                                                   |
| `api_key`                                          | `LOOM_API_KEY`, else `~/.loom/token`; with none, no `Authorization` header                      |
| `token_provider`                                   | None; see [Tokens](#tokens)                                                                     |
| `org`, `namespace`, `agent`                        | Left out of the body when blank, so the server's defaults apply                                 |
| `open_timeout`, `read_timeout`                     | 10 and 60 seconds                                                                               |
| `retry_policy`                                     | `{ max_attempts: 3, backoff: 0.25, ... }` (see [Retries](#retries))                             |
| `rate_limit_max_wait`                              | 15 seconds of waiting out `429` answers per call; `0` raises the first `429`                    |
| `logger`, `log_level`                              | No logging; see [Logging](#logging)                                                             |
| `session_protection`, `declare_session_protection` | None and `false`; arguments of `Client.new` only; see [Session protection](#session-protection) |

An argument to `Client.new` wins over `Loom.configure`, which wins over the environment.

### Tokens

Instead of a fixed `api_key`, a `token_provider` hands over the token for each request:
any object with `token(refused)`, or a Proc. After a `401` the client asks it once more,
passing the token the server refused, and sends the call again with the new one. A
provider with nothing fresher returns the refused token, and the `401` is raised. An
empty token sends no `Authorization` header, and a provider that responds to `origin`
is only used with a client for that origin.

```ruby
client = Loom::Client.new(token_provider: ->(refused) { MyVault.loom_token(renew: !refused.nil?) })
```

The credential, first found wins: `token_provider:`, `api_key:`, the configured
`token_provider`, the configured `api_key`, `LOOM_API_KEY`, then the first line of
`~/.loom/token` (what `loom mint-token --save` writes). Passing both `api_key:` and
`token_provider:` raises `ArgumentError`. A stored `loom login` session is not read yet.

### Session protection

A deployment with mirrored sources on answers a session-content operation only to a
client that declares session protection. `declare_session_protection: true` sends the
`X-Loom-Session-Protection: v1` header with every request, each attempt of a resent call
and every call of a `with_run` copy included. The header is a promise that text of a
private source reaches nothing the client sends later on its own
([the session rule](https://github.com/ClickHouse/loom/blob/main/docs/architecture/document-sources.md#the-session-rule)).
The store keeps that promise, so the option without a store raises `ArgumentError` from
`Client.new`, and a store alone sends no header. Both are arguments of `Client.new` only.

The store is an object of your application with `read` and `mark`: one per conversation,
given to every client of that conversation. `read` returns `:clean` or `:protected`, and
raises for a missing, damaged or unreadable state: it never answers `:clean` for a state
it did not find. `mark` returns only after the protected state is durably stored, and the
state never moves back to clean. Neither method calls a client that holds the store.

```ruby
# The state is one column of the application's own conversations table.
class ConversationProtection
  def initialize(conversation_id)
    @conversation_id = conversation_id
  end

  def read
    # find raises when the row is missing, and only a stored false is clean: a state
    # that was not found is never clean.
    Conversation.find(@conversation_id).loom_protected == false ? :clean : :protected
  end

  def mark
    # Written outside any open transaction, on its own connection or after the commit:
    # a mark that rolls back protects nothing.
    Conversation.find(@conversation_id).update!(loom_protected: true)
  end
end

client = Loom::Client.new(session_protection: ConversationProtection.new(conversation.id),
                          declare_session_protection: true)
```

With a store, the client reads every answer before it returns it:

- An answer that carries `mirrored: true` marks the store before it is returned. It is
  withheld, with `Loom::SessionProtectionUnavailable`, when the store does not then read
  `:protected`.
- An answer the client cannot check is withheld the same way, marks the store and is not
  resent: a body that is not one JSON object, a body that is not UTF-8 or starts with a
  byte order mark, an empty body with a status other than 204 or 304, a mark that is not
  a Boolean, an answer cut off after its head, one whose arrays and objects nest more
  than 512 deep, and one past the limits of the check (10,000 nodes, 4 MiB of text
  blocks). The store stays marked afterwards, so a session-content call the application
  sends on its own stays refused for that conversation.
- A call the application sends on its own, from a callback, a background job or a hook,
  passes `request_options: { automatic_capture: true }` (or `automatic_capture: true` to
  `client.call`). For an operation of `Loom::Generated::SESSION_CONTENT_OPS`, or one this
  version of the gem does not know, it raises `Loom::AutomaticCaptureSuppressed` once the
  store reads anything but `:clean`, and `Loom::SessionProtectionUnavailable` on a client
  with no store; nothing is sent. Calls without the option go on.

The two classes are not `Loom::Error` and carry no text of an answer.

With or without a store, the client reads an answer whose arrays and objects nest up to
512 deep, and reads an escape for half of a surrogate pair as U+FFFD. The depth is
bounded while the answer is parsed, so every value of a key written twice counts. A
number of any length is read, and an integer keeps every digit.

## Calls

`client.<group>.<method>(**fields)` posts `/v1/<group>.<rest>`: the group is the op name's
first segment and the method is the rest with `.` turned into `_`, as in the Python SDK
(`tracker.source.add` is `client.tracker.source_add`). A method that would shadow a method
every Ruby object has takes a trailing underscore (`memory.inspect` is
`client.memory.inspect_`). Each method returns the decoded JSON answer as a Hash.

The client carries `knowledge.source.live` and the `knowledge.source.worker_*` methods. A
deployment with mirrored sources on answers those methods `denied`, and refuses a
session-content operation such as `memory.set` with 409 `SESSION_PROTECTION_REQUIRED`,
unless the client declares [session protection](#session-protection).

- The fields are keywords. The bound `org`, `namespace` and `agent` are sent with every
  call, and a keyword of the same name overrides one for that call:
  `client.memory.set(memory_key: "k", value: "v", namespace: "user-42")`.
- A keyword the op does not take raises `ArgumentError` before anything is sent, with the
  nearest field name. A `nil` keyword is left out; to send an explicit `null`, pass a Hash
  body first: `client.memory.set({ "ttl_seconds" => nil }, memory_key: "k", value: "v")`.
- An argument is sent when its Arrays and Hashes nest up to 256 inside one another. A
  deeper one, or one that holds itself, raises `ArgumentError` before anything is sent;
  `client.call` and the memory shorthands do the same.
- `request_options:` takes `idempotency_key:` (your own key, for a job that may run twice),
  `retry_policy:` (fields set over the client's policy for this call) and
  `automatic_capture:` (the application sends this call on its own; see
  [Session protection](#session-protection)).
- `Loom::Generated::OPS` holds every op's spec: idempotency, read-only, role, maturity,
  its fields and the required ones. `client.call("some.op", { ... })` calls an op this
  version of the gem does not know yet.

`client.search` with no argument is the `search.*` group (`client.search.query(...)`).

### Runs

`client.with_run(run_id)` returns a copy of the client that sends the `X-Loom-Run-Id`
header on every call it makes, each attempt of a resent call included, so Loom lists what
the run read. The header adds nothing to a call's body and filters no read: a `run_id` in
the body of `memory.search` returns only the run's own rows. The copy shares the client's
settings; the client itself stays unlabelled.

```ruby
run = client.run.begin(goal: "triage issue 1234")
labelled = client.with_run(run["run_id"])
hits = labelled.memory.search(query: "deploy window")
labelled.run.complete(run_id: run["run_id"], status: "completed")
```

The id is stripped. An id that is then empty, or that holds a character outside printable
ASCII, sends no header: the calls run unlabelled, and none fails because of the label.

### Pagination

`client.paginate` walks a cursor-paginated op (`knowledge.list`, `conversation.list`,
`audit.list`, `code.search`) and returns a lazy `Enumerator` of its rows, as `paginate` does
in the TypeScript SDK. The block fetches one page for the cursor it is given (`nil` for the
first page):

```ruby
docs = client.paginate { |cursor| client.knowledge.list(limit: 50, cursor: cursor) }
docs.first(200)   # fetches only the pages it needs
docs.each { |doc| puts doc["source_uri"] }
```

A page's rows are its `rows`, else its `results`. Reading stops when a page has no
`next_cursor`, hands back the cursor it was fetched with, or after `max_pages:` pages.

### Memory shorthands

The typed memory calls of the first version of the gem remain:

| Call                                                     | Answers                                                                                               |
| -------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `set(key, value, memory_type: nil, tags: nil)`           | `memory_id`, `version`, `content_sha256`, `status`, `noop`                                            |
| `get(key)`                                               | `found`, `memory_id`, `value`, `memory_type`, `version`, `tags`                                       |
| `search(query, top_k: nil, memory_type: nil, tags: nil)` | `results`: hits with `memory_key`, `content_excerpt`, `similarity`; `degraded`: one note per fallback |
| `delete(key)`                                            | `found`, `tombstoned`, `version`                                                                      |

`value` is plain text or any Hash, Array or scalar. A missing key is not an error: `get`
answers with `found` false.

The shorthands take only the keywords shown. Every other field goes through the group
method, the past-time fields (`known_as_of`, `as_of`, `as_of_basis`, `stated_dates_only`,
`version`) and the review fields (`reviewed_only`, `include_proposed`, `proposed`,
`citations`) among them. The group method returns the answer as a Hash:

```ruby
out = client.memory.search(query: "deploy window", known_as_of: "2030-01-01T09:00:00Z", reviewed_only: true)
out["results"]
out["degraded"]
```

`client.call("memory.search", { ... })` sends the same fields by name.

## Retries

The retry and idempotency rules of the TypeScript and Python SDKs:

- An op the server deduplicates (idempotent and not read-only, such as `memory.set`) gets
  an `Idempotency-Key`, and every resend of the call repeats it, with the same
  `X-Request-Id`.
- A connection that failed before the request went out is resent.
- `408` and `5xx` answers are resent for an op the registry marks idempotent; any other op
  only on a `408` or a refusal the server made before running it (`AUTH_UNAVAILABLE`). An
  error the server classes `configuration`, and the codes the SDKs never resend, are not.
- A timeout or an answer cut off after sending is resent only for an op the server
  deduplicates (`retry_timeouts: :idempotent`; `:never` and `:always` change that).
- The server's `Retry-After` (seconds or an HTTP-date) or `detail.retry_after_s` replaces
  the backoff when it is at most `max_retry_after` (60) seconds.
- A `429` is pacing, not a retry: the call waits out `Retry-After` for at most
  `rate_limit_max_wait` seconds, then raises `Loom::RateLimited`. A missing, zero or past
  `Retry-After` (or one over 60 s) is waited as 1 s, and a shorter one as at least 0.1 s, so
  every resend spends some of that budget.

| `retry_policy` field      | Default                                                     |
| ------------------------- | ----------------------------------------------------------- |
| `max_attempts`            | 3, the first included; 1 disables retries                   |
| `backoff`, `backoff_max`  | 0.25 s doubled per attempt, at most 5 s                     |
| `backoff_jitter`          | 0.5: each sleep is `delay * (1 - jitter/2 + rand * jitter)` |
| `statuses`                | `408` and `500` to `599`                                    |
| `retry_connection_errors` | `true`                                                      |
| `retry_timeouts`          | `:idempotent`                                               |
| `respect_retry_after`     | `true`, up to `max_retry_after` (60 s)                      |
| `total_backoff_budget`    | unbounded seconds of sleep per call                         |

Not carried over yet: pacing on the `X-RateLimit-*` headers before a `429` arrives, a
per-call timeout, and a stored `loom login` session (`~/.loom/credentials`).

The client does not follow redirects, so a memory body and token never go to another
origin: a `3xx` answer raises a `Loom::Error`.

## Logging

Logging is off unless the client is given a logger: any object with `debug`, `info`,
`warn` and `error`, such as a `::Logger` or `Rails.logger`. The lines and levels are the
TypeScript and Python SDKs':

```ruby
Loom.configure do |c|
  c.logger = Rails.logger
  c.log_level = :info # :debug, :info, :warn, :error or :off; default LOOM_LOG_LEVEL, else :warn
end
```

| Level   | What is logged                                                                                            |
| ------- | --------------------------------------------------------------------------------------------------------- |
| `info`  | One line per completed call: `memory.get 200 12 ms attempts=1 rid=...`                                    |
| `warn`  | Each retry (`memory.get attempt 1/3 503 OVERLOADED; retrying in 250 ms ...`) and 429 wait                 |
| `error` | The failure a call raises: `memory.get failed after 30 ms: ResourceNotFound RESOURCE_NOT_FOUND (404) ...` |
| `debug` | Each request: the URL, the attempt, the body size and the headers                                         |

`LOOM_LOG_LEVEL` takes the same names as the server and the Python SDK (`warning`,
`critical`, ...); a value it can't read is logged as a warning and `:warn` applies. The
API key never reaches the logger: credential headers (`Authorization`, `X-Api-Key`,
cookies) show only their scheme and last four characters, and any bearer token in a line
is rewritten the same way (`Loom::Logging.redact_headers`, `Loom::Logging.redact_text`).

## Errors

A non-2xx answer raises a `Loom::Error` carrying the server's `code`, its `category`
(`input`, `auth`, `capacity`, `dependency`, `configuration` or `internal`), whether
resending can succeed (`retryable?`), the wait it asked for in seconds (`retry_after`),
the `request_id`, the HTTP `status` and the whole `detail`. Each server code has its own
subclass, generated from the server's code list (`PINNED_CONFLICT` raises
`Loom::PinnedConflict`, `RATE_LIMITED` raises `Loom::RateLimited`); a code this version
does not know raises `Loom::Error` itself. Match on the class or the `code`, never on the
message:

```ruby
begin
  client.memory.set(memory_key: "deploy_window", value: "Mondays")
rescue Loom::PinnedConflict => e
  client.memory.update(memory_key: "deploy_window", value: "Mondays") # keeps the pin
rescue Loom::RateLimited => e
  sleep(e.retry_after || 1)
end
```

A call that gets no complete answer raises an `Error` with the code `NETWORK`, and a 2xx
answer that is not a JSON object one with `INVALID_RESPONSE`; neither is marked retryable,
since the call may have run. The codes and what to do about each are in the
[errors reference](https://github.com/ClickHouse/loom/blob/main/docs/reference/errors.md).

## Generated files

`lib/clickhouse/loom/generated/ops.rb` and `errors.rb` are written by
`python scripts/codegen/sdk_rb_gen.py` from the server's registry and error codes; never
edit them by hand. `python scripts/codegen/sdk_rb_gen.py --check` (in `make lint` and the
unit suite) fails when they are stale.

## Tests

```bash
cd sdk/ruby && bundle install && bundle exec rake test
```

The tests run against a local fake server and need no running Loom. The session
protection vector test reads `sdk/testdata/session_protection_vectors.json`, so the tests
run from a checkout that holds `sdk/testdata/`.
