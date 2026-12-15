using System.Globalization;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace ClickHouse.Loom;

/// <summary>
/// A minimal Loom client for the memory ops: <c>memory.set</c>, <c>memory.get</c>,
/// <c>memory.search</c> and <c>memory.delete</c>.
/// </summary>
/// <remarks>
/// Every op is <c>POST {BaseUrl}/v1/{op}</c> with a JSON body and, when a token is set,
/// <c>Authorization: Bearer {token}</c>. The identity (org, namespace, agent) is bound once and
/// stamped on every call. A non-2xx answer throws <see cref="LoomException"/>; with a
/// <see cref="LoomClientOptions.SessionProtection"/> store, an answer the client cannot check
/// throws <see cref="SessionProtectionUnavailableException"/> and marks the store. Any other op is
/// reached through <see cref="CallAsync"/>.
/// </remarks>
public sealed class LoomClient : IDisposable
{
    /// <summary>The <see cref="LoomException.Code"/> of an answer for another time that carries no coverage.</summary>
    public const string PastTimeNotAnswered = "PAST_TIME_NOT_ANSWERED";

    internal const string UserAgent = "loom-dotnet/0.1.0";

    // Each op whose answer carries the coverage block, with the request fields that ask it for another time.
    // The block is `coverage`, and `history_coverage` on knowledge.get, whose `coverage` says how much of
    // the text was returned.
    private static readonly Dictionary<string, string[]> PastTimeOps = new()
    {
        ["memory.get"] = new[] { "known_as_of", "as_of", "version" },
        ["memory.get_by_id"] = new[] { "known_as_of", "as_of" },
        ["memory.bulk_get"] = new[] { "known_as_of", "as_of" },
        ["memory.list"] = new[] { "known_as_of", "as_of" },
        ["memory.search"] = new[] { "known_as_of", "as_of" },
        ["memory.ask"] = new[] { "known_as_of", "as_of" },
        ["search.query"] = new[] { "known_as_of", "as_of" },
        ["namespace.history_coverage"] = new[] { "known_as_of", "as_of" },
        ["namespace.guide_get"] = new[] { "known_as_of" },
        ["skill.get"] = new[] { "known_as_of" },
        ["knowledge.get"] = new[] { "known_as_of", "revision" },
        ["knowledge.search"] = new[] { "known_as_of" },
        ["memory.record.query"] = new[] { "known_as_of", "as_of" },
        ["memory.definitions.list"] = new[] { "known_as_of" },
        ["facts.list"] = new[] { "as_of" },
        ["facts.related"] = new[] { "as_of" },
        ["facts.traverse"] = new[] { "as_of" },
        ["facts.path"] = new[] { "as_of" },
    };

    private readonly string _baseUrl;
    private readonly string? _token;
    private readonly string _org;
    private readonly string _namespace;
    private readonly string _agent;
    private readonly TimeSpan _timeout;
    private readonly HttpClient _http;
    private readonly bool _ownsHttp;
    // Sent as X-Loom-Run-Id on every call; null sends no header.
    private readonly string? _runLabel;
    // The latch over the application's store, shared by every copy of this client; null without a store.
    private readonly SessionProtectionLatch? _protection;
    // Sends X-Loom-Session-Protection on every call; true only with a store.
    private readonly bool _declareProtection;
    // A WithAutomaticCapture client: each call is refused once the store does not read clean.
    private readonly bool _automatic;

    private LoomClient(LoomClient parent, string? runLabel, bool automatic)
    {
        _baseUrl = parent._baseUrl;
        _token = parent._token;
        _org = parent._org;
        _namespace = parent._namespace;
        _agent = parent._agent;
        _timeout = parent._timeout;
        _http = parent._http;
        // The HttpClient stays its owner's: disposing a bound client leaves the connections open.
        _ownsHttp = false;
        _runLabel = runLabel;
        _protection = parent._protection;
        _declareProtection = parent._declareProtection;
        _automatic = automatic;
    }

    /// <param name="options">The server, the token and the identity.</param>
    /// <param name="httpClient">
    /// A preconfigured client (proxy, TLS, handler); its own redirect setting and its
    /// <see cref="HttpClient.MaxResponseContentBufferSize"/> apply, with a store too, where an answer
    /// over that limit is withheld. Without one, the client makes its own, which does not follow
    /// redirects.
    /// </param>
    public LoomClient(LoomClientOptions options, HttpClient? httpClient = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (options.DeclareSessionProtection && options.SessionProtection is null)
        {
            // The declaration is a promise only a store can keep: no client is built without one.
            throw new InvalidOperationException("DeclareSessionProtection needs a SessionProtection store");
        }
        var baseUrl = options.BaseUrl ?? Environment.GetEnvironmentVariable("LOOM_BASE_URL");
        if (string.IsNullOrWhiteSpace(baseUrl))
        {
            throw new ArgumentException("BaseUrl is required (or set LOOM_BASE_URL)", nameof(options));
        }
        if (options.Timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "Timeout must be positive");
        }
        _baseUrl = baseUrl.TrimEnd('/');
        var token = options.Token ?? Environment.GetEnvironmentVariable("LOOM_API_KEY");
        _token = string.IsNullOrWhiteSpace(token) ? null : token;
        _org = Required(options.Org, nameof(options.Org));
        _namespace = Required(options.Namespace, nameof(options.Namespace));
        _agent = Required(options.Agent, nameof(options.Agent));
        _timeout = options.Timeout;
        _ownsHttp = httpClient is null;
        _http = httpClient ?? new HttpClient(
            // A followed 307 or 308 would resend a memory write, value and all, to wherever it points.
            new SocketsHttpHandler { AllowAutoRedirect = false, ConnectTimeout = TimeSpan.FromSeconds(10) })
        {
            // Each call's own deadline is the options' Timeout, which may exceed HttpClient's 100 s default.
            Timeout = System.Threading.Timeout.InfiniteTimeSpan,
        };
        _protection = options.SessionProtection is null ? null : new SessionProtectionLatch(options.SessionProtection);
        _declareProtection = options.DeclareSessionProtection;
    }

    /// <summary>A client from <c>LOOM_BASE_URL</c> and <c>LOOM_API_KEY</c>, with the identity given.</summary>
    public static LoomClient FromEnvironment(string org, string @namespace, string agent) =>
        new(new LoomClientOptions { Org = org, Namespace = @namespace, Agent = agent });

    /// <summary>
    /// A client that labels every call it makes with a run: each request carries
    /// <c>X-Loom-Run-Id</c>, and the server lists the call under that run.
    /// </summary>
    /// <remarks>
    /// The label adds nothing to a call's body, so a read is not filtered by it. The returned client
    /// shares this client's <see cref="HttpClient"/> and settings and does not own the
    /// <see cref="HttpClient"/>: disposing it closes nothing, and it sends until that
    /// <see cref="HttpClient"/> is disposed. This client stays unlabelled. The returned client shares
    /// this client's session protection too: its store, its declaration and whether it is a
    /// <see cref="WithAutomaticCapture"/> client.
    /// </remarks>
    /// <param name="runId">
    /// The run, trimmed with <see cref="string.Trim()"/>. An id that is then empty, or that holds a
    /// character outside printable ASCII, cannot be a header value: the returned client sends no
    /// header and its calls are made unlabelled.
    /// </param>
    public LoomClient WithRun(string? runId) => new(this, RunLabel(runId), _automatic);

    /// <summary>
    /// A client for what the application sends on its own (a framework callback, a scheduled job, a
    /// hook), not what an agent chose. Each of its calls throws
    /// <see cref="AutomaticCaptureSuppressedException"/> and sends nothing when the store reads
    /// anything but <see cref="SessionProtectionState.Clean"/>, when the store cannot be read, at
    /// this call or at an earlier one of this client or a copy of it, and after this client or a
    /// copy of it marked the store or withheld an answer, whatever the store reads then.
    /// </summary>
    /// <remarks>
    /// A store read that outlasts <see cref="LoomClientOptions.Timeout"/> throws
    /// <see cref="LoomException"/> with code <c>TIMEOUT</c>, sends nothing, and the next call reads
    /// the store again. The returned client shares this client's <see cref="HttpClient"/>, settings,
    /// run label, declaration and store, and does not own the <see cref="HttpClient"/>. A client
    /// without a <see cref="LoomClientOptions.SessionProtection"/> store throws
    /// <see cref="InvalidOperationException"/>: nothing could say that the session is clean.
    /// </remarks>
    public LoomClient WithAutomaticCapture() => _protection is null
        ? throw new InvalidOperationException("WithAutomaticCapture needs a SessionProtection store")
        : new LoomClient(this, _runLabel, automatic: true);

    private static string? RunLabel(string? runId)
    {
        var label = (runId ?? "").Trim();
        return label.Length > 0 && label.All(c => c is >= ' ' and <= '~') ? label : null;
    }

    /// <summary>Save a fact under <paramref name="memoryKey"/>; a key that holds a row gains a new version.</summary>
    /// <param name="memoryKey">The key.</param>
    /// <param name="value">
    /// Text, or anything System.Text.Json serializes whose arrays and objects nest at most 256 inside
    /// one another. A deeper value, or one that holds itself, throws <see cref="ArgumentException"/>
    /// and nothing is sent.
    /// </param>
    /// <param name="extra">
    /// The op's other input fields (<c>tags</c>, <c>memory_type</c>, <c>user_id</c>, ...), named as
    /// docs/reference/operations/memory.md names them. Each field is bounded as <paramref name="value"/> is.
    /// </param>
    /// <param name="cancellationToken">Cancels the call.</param>
    public async Task<SetResult> SetAsync(
        string memoryKey,
        object value,
        IReadOnlyDictionary<string, object?>? extra = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(memoryKey);
        ArgumentNullException.ThrowIfNull(value);
        var body = Body(extra);
        body["memory_key"] = memoryKey;
        body["value"] = Argument(value, nameof(value));
        return SetResult.From(await PostAsync("memory.set", body, cancellationToken).ConfigureAwait(false));
    }

    /// <summary>Read one memory by its exact key; a key that holds nothing answers <c>Found</c> false.</summary>
    public async Task<GetResult> GetAsync(
        string memoryKey,
        IReadOnlyDictionary<string, object?>? extra = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(memoryKey);
        var body = Body(extra);
        body["memory_key"] = memoryKey;
        return GetResult.From(await PostAsync("memory.get", body, cancellationToken).ConfigureAwait(false));
    }

    /// <summary>
    /// Read what <paramref name="memoryKey"/> held at another time. The answer's <c>Raw</c> carries the
    /// <c>verdict</c> and the <c>coverage</c> block. An answer without the block throws
    /// <see cref="LoomException"/> with code <see cref="PastTimeNotAnswered"/>: that server served today's state.
    /// </summary>
    /// <param name="memoryKey">The key.</param>
    /// <param name="knownAsOf">The record time: what a read at that instant would have returned.</param>
    /// <param name="asOf">The world time: what held on that date. One of the two is required.</param>
    /// <param name="cancellationToken">Cancels the call.</param>
    public Task<GetResult> GetAsync(
        string memoryKey,
        DateTimeOffset? knownAsOf,
        DateTimeOffset? asOf,
        CancellationToken cancellationToken = default)
    {
        if (knownAsOf is null && asOf is null)
        {
            throw new ArgumentException("knownAsOf or asOf is required", nameof(knownAsOf));
        }
        var extra = new Dictionary<string, object?>();
        if (knownAsOf is not null)
        {
            extra["known_as_of"] = Instant(knownAsOf.Value);
        }
        if (asOf is not null)
        {
            extra["as_of"] = Instant(asOf.Value);
        }
        return GetAsync(memoryKey, extra, cancellationToken);
    }

    /// <summary>
    /// Call any op by name over the bound identity; the answer is the op's JSON object. This is how to
    /// reach an op this client has no typed method for.
    /// </summary>
    /// <param name="op">The op's name, for example <c>memory.list</c>.</param>
    /// <param name="input">
    /// The op's input fields, named as its page under docs/reference/operations/ names them. The arrays
    /// and objects of each nest at most 256 inside one another: a deeper field, or one that holds itself,
    /// throws <see cref="ArgumentException"/> from this call and nothing is sent.
    /// </param>
    /// <param name="cancellationToken">Cancels the call.</param>
    public Task<JsonElement> CallAsync(
        string op,
        IReadOnlyDictionary<string, object?>? input = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(op);
        return PostAsync(op, Body(input), cancellationToken);
    }

    /// <summary>Semantic search over the namespace's memories; at most <paramref name="topK"/> hits.</summary>
    public async Task<SearchResult> SearchAsync(
        string query,
        int topK,
        IReadOnlyDictionary<string, object?>? extra = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        var body = Body(extra);
        body["query"] = query;
        body["top_k"] = topK;
        return SearchResult.From(await PostAsync("memory.search", body, cancellationToken).ConfigureAwait(false));
    }

    /// <summary>Tombstone a memory by key (recoverable from the dashboard for 14 days).</summary>
    public async Task<DeleteResult> DeleteAsync(
        string memoryKey,
        IReadOnlyDictionary<string, object?>? extra = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(memoryKey);
        var body = Body(extra);
        body["memory_key"] = memoryKey;
        return DeleteResult.From(await PostAsync("memory.delete", body, cancellationToken).ConfigureAwait(false));
    }

    /// <summary>Disposes the <see cref="HttpClient"/> this client made; one passed in stays the caller's.</summary>
    public void Dispose()
    {
        if (_ownsHttp)
        {
            _http.Dispose();
        }
    }

    private JsonObject Body(IReadOnlyDictionary<string, object?>? extra)
    {
        var body = new JsonObject { ["org"] = _org, ["namespace"] = _namespace, ["agent"] = _agent };
        foreach (var (name, value) in extra ?? new Dictionary<string, object?>())
        {
            body[name] = Argument(value, name);
        }
        return body;
    }

    // One input field as the JSON it is sent as. The serializer writes it and the parse counts its
    // arrays and objects, so one bound holds for every kind of value. A field past the bound, or one
    // that holds itself, is the caller's argument error, thrown before a request exists; its message
    // quotes neither the value nor the serializer's path through it.
    private static JsonNode? Argument(object? value, string field)
    {
        try
        {
            return JsonNode.Parse(JsonSerializer.SerializeToUtf8Bytes(value, Json.Serializer), documentOptions: Json.WriteDocument);
        }
        catch (JsonException e)
        {
            throw new ArgumentException(
                $"The argument is not serializable as JSON (arrays and objects nest at most {Json.WriteDepthLimit} deep)", field, e);
        }
    }

    private async Task<JsonElement> PostAsync(string op, JsonObject body, CancellationToken cancellationToken)
    {
        var requestId = Guid.NewGuid().ToString();
        using var request = new HttpRequestMessage(HttpMethod.Post, $"{_baseUrl}/v1/{op}")
        {
            Content = new StringContent(body.ToJsonString(), Encoding.UTF8, "application/json"),
        };
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        request.Headers.UserAgent.ParseAdd(UserAgent);
        request.Headers.Add("X-Request-Id", requestId);
        if (_token is not null)
        {
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", _token);
        }
        if (_runLabel is not null)
        {
            request.Headers.Add("X-Loom-Run-Id", _runLabel);
        }
        if (_declareProtection)
        {
            request.Headers.Add("X-Loom-Session-Protection", "v1");
        }

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(_timeout);
        int status;
        var text = "";
        byte[] bytes = [];
        string requestIdEchoed;
        double? retryAfter;
        try
        {
            if (_automatic && await _protection!.ProtectedAsync(deadline.Token).ConfigureAwait(false))
            {
                throw new AutomaticCaptureSuppressedException();
            }
            // With a store the call returns at the head, so a body that fails is told from a call that got no answer.
            var completion = _protection is null ? HttpCompletionOption.ResponseContentRead : HttpCompletionOption.ResponseHeadersRead;
            using var response = await _http.SendAsync(request, completion, deadline.Token).ConfigureAwait(false);
            status = (int)response.StatusCode;
            if (_protection is null)
            {
                text = await response.Content.ReadAsStringAsync(deadline.Token).ConfigureAwait(false);
            }
            else
            {
                try
                {
                    // The body is read after the head, under the call's token and the HttpClient's
                    // limit: the token ends the read on its connection, and a body over the limit
                    // fails it. The wait ends at the deadline for a content that does not read its token.
                    var held = new AnswerBuffer(_http.MaxResponseContentBufferSize);
                    await SessionProtectionLatch.Watched(response.Content.CopyToAsync(held, deadline.Token))
                        .WaitAsync(deadline.Token).ConfigureAwait(false);
                    // The bytes as they came: the check decodes them itself.
                    bytes = held.ToArray();
                }
                catch (Exception)
                {
                    // An answer that did not arrive whole cannot be checked: it is withheld, and the
                    // exception of the read, which can quote the body, stays here.
                    await _protection.MarkAsync(deadline.Token).ConfigureAwait(false);
                    throw new SessionProtectionUnavailableException();
                }
            }
            requestIdEchoed = response.Headers.TryGetValues("X-Request-Id", out var ids) ? ids.First() : requestId;
            retryAfter = response.Headers.RetryAfter?.Delta?.TotalSeconds;
        }
        catch (Exception e) when (_protection is not null && NotHttp(e))
        {
            // An answer that is not HTTP cannot be checked: it is withheld, and the exception, which
            // quotes the line received, stays here, also when a timeout or a cancellation wraps it.
            await _protection.MarkAsync(deadline.Token).ConfigureAwait(false);
            throw new SessionProtectionUnavailableException();
        }
        catch (OperationCanceledException e) when (!cancellationToken.IsCancellationRequested)
        {
            // The deadline, or a passed-in HttpClient's own Timeout; the caller's own cancellation propagates.
            throw NoAnswer(op, "TIMEOUT", $"timed out after {_timeout}", requestId, e);
        }
        catch (HttpRequestException e)
        {
            throw NoAnswer(op, "UNREACHABLE", "no answer: " + e.Message, requestId, e);
        }

        // With a store the answer is checked before any of it reaches the caller, an error's detail included.
        var parsed = _protection is null
            ? Parse(text)
            : await _protection.ObserveAsync(bytes, status, deadline.Token).ConfigureAwait(false);
        if (status is < 200 or > 299)
        {
            if (parsed is null && text.Length > 0)
            {
                var excerpt = text.Length > 200 ? text[..200] : text;
                parsed = JsonSerializer.SerializeToElement(new Dictionary<string, string> { ["detail"] = excerpt });
            }
            throw LoomException.FromResponse(op, status, parsed, requestIdEchoed, retryAfter);
        }
        if (parsed is not { ValueKind: JsonValueKind.Object } answer)
        {
            throw new LoomException(
                op, status, "BAD_RESPONSE", $"{op}: the answer is not a JSON object", "internal", false, null,
                requestIdEchoed, null, null);
        }
        RequireCoverage(op, body, answer, requestIdEchoed);
        return answer;
    }

    // Throws when the request asked the op for another time and the answer has no coverage block: a
    // server that did not read the time field served today's state.
    private static void RequireCoverage(string op, JsonObject body, JsonElement answer, string requestId)
    {
        if (!PastTimeOps.TryGetValue(op, out var fields))
        {
            return;
        }
        var sent = fields.Where(field => body[field] is not null).ToList();
        var covered = op == "knowledge.get"
            ? answer.TryGetProperty("history_coverage", out var history) && history.ValueKind != JsonValueKind.Null
            : answer.TryGetProperty("coverage", out var block) && block.ValueKind != JsonValueKind.Null;
        if (sent.Count == 0 || covered)
        {
            return;
        }
        var message = $"{op} was sent {string.Join(", ", sent)} and its answer carries no coverage: the server "
            + "that answered did not read the time field and served today's state. Send the request again; "
            + "during a rolling upgrade an older build answers this way.";
        throw new LoomException(op, 200, PastTimeNotAnswered, message, "dependency", true, null, requestId, null, null);
    }

    private static string Instant(DateTimeOffset at) =>
        at.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.ffffff'Z'", CultureInfo.InvariantCulture);

    // Whether an exception, or one it wraps at any depth, says that the answer is not HTTP.
    private static bool NotHttp(Exception? e)
    {
        for (; e is not null; e = e.InnerException)
        {
            if (e is HttpRequestException { HttpRequestError: HttpRequestError.InvalidResponse }
                || (e is AggregateException several && several.InnerExceptions.Any(NotHttp)))
            {
                return true;
            }
        }
        return false;
    }

    private static LoomException NoAnswer(string op, string code, string message, string requestId, Exception inner) =>
        new(op, 0, code, $"{op}: {message}", "dependency", true, null, requestId, null, inner);

    private static JsonElement? Parse(string text)
    {
        if (text.Length == 0)
        {
            return null;
        }
        try
        {
            using var doc = JsonDocument.Parse(text, Json.Document);
            return doc.RootElement.Clone();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static string Required(string? value, string name) =>
        string.IsNullOrWhiteSpace(value) ? throw new ArgumentException($"{name} is required", name) : value;
}
