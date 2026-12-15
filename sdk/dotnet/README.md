# Loom .NET client

A minimal client for Loom's memory ops: `memory.set`, `memory.get`, `memory.search` and
`memory.delete`. It is the first step towards a full .NET SDK; the Python and TypeScript SDKs
cover every op.

The client holds no knowledge operation. A deployment with mirrored sources on refuses the
session-content calls (`memory.set` and `memory.search`) of a client that sends no declaration
with 409 `SESSION_PROTECTION_REQUIRED`. A client built with a store and the declaration sends it
([session protection](#session-protection)).

Requires .NET 8. Dependencies: `HttpClient` and `System.Text.Json`, both part of .NET.

## Example

Against a single-user install on this machine (`http://localhost:7777`, `dev/local`, no token):

```csharp
using ClickHouse.Loom;

using var loom = new LoomClient(new LoomClientOptions { BaseUrl = "http://localhost:7777", Org = "dev", Namespace = "local", Agent = "dotnet-demo" });
await loom.SetAsync("seat_pref", "Prefers an aisle seat on long flights.");
Console.WriteLine((await loom.GetAsync("seat_pref")).Value);
foreach (var hit in (await loom.SearchAsync("which seat should I book?", 5)).Hits) Console.WriteLine(hit.MemoryKey);
await loom.DeleteAsync("seat_pref");
```

For a team server, set `Token` and your org and namespace, or call
`LoomClient.FromEnvironment(org, ns, agent)` to read `LOOM_BASE_URL` and `LOOM_API_KEY`. A
`BaseUrl` or `Token` left unset falls back to its variable.

A key that holds nothing is not an error: `GetAsync` returns a result whose `Found` is false.

`GetAsync(key, knownAsOf, asOf)` reads what the key held at another time: `knownAsOf` is
the record time, `asOf` the date in the world, and either may be null. The answer's `Raw`
carries the `verdict` and the `coverage` block
([past-time reads](../../docs/features/memory/past-time-reads.md)). An answer without the
block throws `LoomException` with code `PAST_TIME_NOT_ANSWERED`: the server that answered
did not read the time field and served today's state, as an older build does during a
rolling upgrade.

`CallAsync(op, input)` reaches any op by name, for the ops this client has no typed
method for: `input` is a dictionary of the op's input fields and the answer is its JSON
object.

Each method takes an optional dictionary of the op's other input fields (`tags`, `memory_type`,
`user_id`, `session_id`, …), named as
[the operations reference](../../docs/reference/operations/memory.md) names them, and a
`CancellationToken`. Each result keeps the whole response as `Raw`.

The client reads an answer whose arrays and objects nest up to 512 inside one another, with or
without a [session protection](#session-protection) store. A deeper answer is not read. Without a
store, a 2xx one throws `LoomException` with code `BAD_RESPONSE`, and an error throws
`LoomException` with an empty `Code` and the start of the body as its message. With a store it is
withheld. `Deserialize<T>()` on a returned element uses the serializer's own `MaxDepth`, 64 unless
the caller passes options.

The client sends `value` and each other input field when its arrays and objects nest up to 256
inside one another, whether it is a list, a dictionary, a type of your own, a `JsonElement` or a
`JsonNode`. A deeper one, or one that holds itself, throws `ArgumentException` naming the field
before anything is sent.

## Runs

`loom.WithRun(runId)` returns a client that sends the `X-Loom-Run-Id` header on every call it
makes, so Loom lists what the run read. The header adds nothing to a call's body and filters no
read. The returned client shares the original's `HttpClient` and settings and does not own the
`HttpClient`: disposing it closes nothing, and it sends until that `HttpClient` is disposed. The
original stays unlabelled.

The client has no run methods: the application opens the run with `POST /v1/run.begin`, which
answers the `run_id`, and closes it with `POST /v1/run.complete`
([run operations](../../docs/reference/operations/run.md)).

```csharp
using System.Net.Http.Json;
using System.Text.Json;

using var http = new HttpClient { BaseAddress = new Uri("http://localhost:7777") };
var begun = await http.PostAsJsonAsync("/v1/run.begin", new { org = "dev", @namespace = "local", agent = "dotnet-demo", goal = "book a flight" });
var runId = (await begun.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("run_id").GetString();

using var labelled = loom.WithRun(runId);
await labelled.SearchAsync("which seat should I book?", 5); // listed under the run

await http.PostAsJsonAsync("/v1/run.complete", new { org = "dev", @namespace = "local", run_id = runId, status = "completed" });
```

The id is trimmed with `Trim()`. An id that is then empty, or that holds a character outside
printable ASCII, sends no header: the calls run unlabelled, and none fails because of the label.

## Session protection

`DeclareSessionProtection = true` sends `X-Loom-Session-Protection: v1` with every request, a
`WithRun` copy's included. The header is a promise: text of a mirrored source reaches nothing the
application sends later on its own
([the session rule](../../docs/architecture/document-sources.md#the-session-rule)). The store
keeps the promise, so the option without a store throws `InvalidOperationException` from the
constructor, and a store alone sends no header.

The application owns the store, an `ISessionProtectionStore`, and gives the same one to every
client of one logical conversation; the client ships none and calls it without a lock, also from
calls that run at the same time. `ReadAsync` throws for a missing, damaged or unreadable state and
never answers `Clean` for a state it did not find. `MarkAsync` completes only after the protected
state is durably stored and succeeds on a state that is already protected: the client calls it
for every flagged answer and for every answer it cannot check.

A store over a table of the application, as a class in a file of its own; `IConversationTable`
stands for the application's own data access:

```csharp
using ClickHouse.Loom;

sealed class ConversationStore(IConversationTable table, string conversationId) : ISessionProtectionStore
{
    public async Task<SessionProtectionState> ReadAsync()
    {
        // A missing row throws: a state that was not found is never Clean.
        var row = await table.FindAsync(conversationId) ?? throw new InvalidOperationException("no state for this conversation");
        return row.Protected ? SessionProtectionState.Protected : SessionProtectionState.Clean;
    }

    // Completes after the update is committed.
    public Task MarkAsync() => table.SetProtectedAsync(conversationId);
}
```

The client of one conversation, built with that store and the declaration; `table` is the
application's `IConversationTable` and `conversationId` names the conversation:

```csharp
using var loom = new LoomClient(new LoomClientOptions
{
    BaseUrl = "http://localhost:7777",
    Org = "dev",
    Namespace = "local",
    Agent = "dotnet-demo",
    SessionProtection = new ConversationStore(table, conversationId),
    DeclareSessionProtection = true,
});
```

With a store:

- An answer that carries `mirrored: true` marks the store before it is returned, and is withheld
  when the mark cannot be confirmed.
- An answer the client cannot check is withheld and marks the store: a body that is not one JSON
  object, one that is not UTF-8 or starts with a byte order mark, one whose arrays and objects
  nest more than 512 deep, one that did not arrive whole, and an answer that is not HTTP. A number
  of any length is read, and an unpaired surrogate escape is read as U+FFFD.
- An `HttpClient` passed to the constructor keeps its `MaxResponseContentBufferSize`: an answer
  over that limit is withheld and marks the store.
- What the application sends on its own (a framework callback, a scheduled job, a hook) goes
  through `loom.WithAutomaticCapture()`. Every call of that client throws
  `AutomaticCaptureSuppressedException` and sends nothing in three cases: the store reads
  anything but `Clean`; the store cannot be read, at this call or at an earlier one of this
  client or a copy of it; this client or a copy of it marked the store or withheld an answer
  before, whatever the store reads then. Calls of the plain client go on.
- The client waits for the store no longer than the call's `Timeout`. A call of the automatic
  client whose store read outlasts it throws `LoomException` with code `TIMEOUT` and sends
  nothing, and the next call reads the store again.

A withheld answer throws `SessionProtectionUnavailableException`. It and
`AutomaticCaptureSuppressedException` are not `LoomException` and carry no text of an answer. With
a store, a call cancelled or timed out after its answer began to arrive throws
`SessionProtectionUnavailableException` and marks the store.

## Errors

A non-2xx answer throws `LoomException`; with a store, one the client cannot check throws
`SessionProtectionUnavailableException` and marks the store
([session protection](#session-protection)). Match on `Code` (`NOT_FOUND`, `RATE_LIMITED`, …), not
on the message. `Category` says whose move it is (`input`, `auth`, `capacity`, `dependency`,
`configuration`, `internal`) and `Retryable` whether resending can succeed later, after
`RetryAfterSeconds` when set. When the body names neither, both follow the HTTP status, as
[the errors reference](../../docs/reference/errors.md) describes. A call that got no answer has
`Status` 0 and is a retryable `dependency` error: code `UNREACHABLE` when the server could not be
reached, `TIMEOUT` when the call ran past `Timeout` (30 s by default). Cancelling through your own
`CancellationToken` throws `OperationCanceledException`, as elsewhere in .NET.

```csharp
try
{
    await loom.GetAsync("seat_pref");
}
catch (LoomException e) when (e.Code == "RATE_LIMITED")
{
    // wait e.RetryAfterSeconds
}
```

## Redirects

The `HttpClient` the client creates does not follow redirects: a 3xx answer throws a
`LoomException`, so a memory write is never sent on to another address. With a store, a 3xx
answer the client cannot check throws `SessionProtectionUnavailableException` and marks the store
([session protection](#session-protection)). An `HttpClient` you pass
to the constructor keeps its own settings. .NET's default handler follows a 307 or 308 and sends
the body again; set `AllowAutoRedirect = false` on its handler for the same behavior.

## Tests

The tests use a stubbed `HttpMessageHandler` and local sockets; they need no running Loom. The
session protection vector test reads `sdk/testdata/` of this repository, so the test project
builds from a checkout that holds it.

```bash
cd sdk/dotnet
dotnet test
```
